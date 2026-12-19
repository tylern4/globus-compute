from __future__ import annotations

import json
import logging
import os
import pathlib
import platform
import pwd
import queue
import re
import signal
import socket
import sys
import threading
import time
import typing as t
import uuid
from concurrent.futures import Future
from dataclasses import dataclass
from datetime import datetime
from urllib.parse import urlparse

import setproctitle
from cachetools import TTLCache
from cryptography.fernet import Fernet
from globus_compute_common.messagepack import pack
from globus_compute_common.messagepack.message_types import EPStatusReport
from globus_compute_endpoint import __version__
from globus_compute_endpoint.endpoint.config.config import MINIMUM_HEARTBEAT
from globus_compute_endpoint.endpoint.config.utils import (
    load_user_config_schema,
    load_user_config_template,
)
from globus_compute_endpoint.endpoint.endpoint import Endpoint
from globus_compute_endpoint.endpoint.kubernetes_backend.config import (
    KubernetesEndpointConfig,
)
from globus_compute_endpoint.endpoint.kubernetes_backend.controller import (
    KubernetesPodController,
)
from globus_compute_endpoint.endpoint.kubernetes_backend.identity_mapper import (
    KubernetesIdentityMapper,
    KubernetesIdentityMappingError,
    KubernetesMappedIdentity,
)
from globus_compute_endpoint.endpoint.kubernetes_backend.records import (
    KubernetesOwnershipError,
    KubernetesResourceConflict,
    KubernetesStartIntent,
    KubernetesStartRequest,
    ManagedEndpointRecord,
    PodEvent,
    PodStartResult,
    PodState,
    ResourceKey,
)
from globus_compute_endpoint.endpoint.kubernetes_backend.template import (
    render_kubernetes_user_config,
)
from globus_compute_endpoint.endpoint.rabbit_mq import (
    CommandQueueSubscriber,
    ResultPublisher,
)
from globus_compute_endpoint.endpoint.utils import (
    _redact_url_creds,
    update_url_port,
)
from globus_compute_endpoint.exceptions import MessageSystemExit

if t.TYPE_CHECKING:
    from pika.spec import BasicProperties

log = logging.getLogger(__name__)

_DEFAULT_AMQP_PORTS = {"amqp": 5672, "amqps": 5671}
_REVIVAL_MAX_ATTEMPTS = 30


def _url_authority(url: object) -> tuple[str, str, int] | None:
    if not isinstance(url, str):
        return None
    try:
        parsed = urlparse(url)
        scheme = parsed.scheme.lower()
        host = parsed.hostname
        if scheme not in _DEFAULT_AMQP_PORTS or not host:
            return None
        port = parsed.port if parsed.port is not None else _DEFAULT_AMQP_PORTS[scheme]
    except (ValueError, TypeError, AttributeError):
        return None
    return scheme, host.lower(), port


def _format_timestamp(value: int) -> str:
    try:
        return datetime.fromtimestamp(value).strftime("%c")
    except (OverflowError, OSError, ValueError):
        return "invalid timestamp"


def send_endpoint_startup_failure_to_amqp(amqp_creds: dict, msg: str | None = None):
    """Bounded single-attempt failure publisher for the parent event loop."""
    import pika

    if msg is None:
        msg = "General or unknown failure starting user endpoint"

    q_info = amqp_creds["heartbeat_queue_info"]
    publish_kw = q_info["queue_publish_kwargs"]
    urlp = pika.URLParameters(q_info["connection_url"])
    urlp.connection_attempts = 1
    urlp.retry_delay = 0
    urlp.socket_timeout = 2.0
    urlp.stack_timeout = 3.0
    urlp.blocked_connection_timeout = 2.0
    status_report = EPStatusReport(
        endpoint_id=amqp_creds["endpoint_id"],
        global_state={"error": msg, "heartbeat_period": 3},
        task_statuses={},
    )
    payload = pack(status_report)
    with pika.BlockingConnection(urlp) as mq_conn:
        with mq_conn.channel() as mq_chan:
            mq_chan.basic_publish(
                exchange=publish_kw["exchange"],
                routing_key=publish_kw["routing_key"],
                body=payload,
                mandatory=True,
            )


@dataclass
class _PendingRevival:
    intent: KubernetesStartIntent
    deadline: float
    attempts: int = 0


class InvalidCommandError(Exception):
    pass


class InvalidUserError(Exception):
    pass


class KubernetesEndpoint:
    """AMQP-facing parent for Kubernetes user endpoints.

    The parent owns command-protocol validation, identity mapping, duplicate and
    grace bookkeeping, heartbeats, and failure notices.  All Kubernetes API,
    Pod, and Secret details live behind :class:`KubernetesPodController`.
    """

    def __init__(
        self,
        conf_dir: pathlib.Path,
        endpoint_uuid: str | None,
        config: KubernetesEndpointConfig,
        reg_info: dict,
    ):
        log.debug("Kubernetes Endpoint initialization")
        if not isinstance(config, KubernetesEndpointConfig):
            raise TypeError("config must be a KubernetesEndpointConfig")

        self.conf_dir = conf_dir
        self._config = config
        self._time_to_stop = False
        self._started = False

        if not config.identity_mapping_config_path:
            msg = (
                "Kubernetes endpoints require `identity_mapping_config_path`;"
                " refusing to start without an authorization mapping."
            )
            log.error(msg)
            raise MessageSystemExit(os.EX_CONFIG, msg)

        try:
            self._identity_mapper = KubernetesIdentityMapper(
                config.identity_mapping_config_path
            )
        except KubernetesIdentityMappingError as e:
            msg = f"Unable to load Kubernetes identity mapping: {e}"
            log.error(msg)
            raise MessageSystemExit(os.EX_CONFIG, msg) from e

        self.user_config_template_path = Endpoint.user_config_template_path(
            self.conf_dir, self._config
        )
        self.user_config_schema_path = Endpoint.user_config_schema_path(
            self.conf_dir, self._config
        )
        try:
            self._user_config_template = load_user_config_template(
                self.user_config_template_path
            )
            self._user_config_schema = load_user_config_schema(
                self.user_config_schema_path
            )
        except Exception as e:
            msg = (
                "Unable to load user configuration template or schema"
                f" ({type(e).__name__})"
            )
            log.error(msg)
            raise MessageSystemExit(os.EX_CONFIG, msg) from e

        upstream_ep_uuid = reg_info.get("endpoint_id")
        if endpoint_uuid and upstream_ep_uuid != endpoint_uuid:
            msg = (
                "Unexpected response from server: mismatched endpoint id."
                f"\n  Expected: {endpoint_uuid}, received: {upstream_ep_uuid}"
            )
            log.error(msg)
            raise MessageSystemExit(os.EX_SOFTWARE, msg)
        if not upstream_ep_uuid:
            msg = "Registration response did not include an endpoint id"
            log.error(msg)
            raise MessageSystemExit(os.EX_SOFTWARE, msg)

        try:
            self._endpoint_uuid = uuid.UUID(str(upstream_ep_uuid))
            self._endpoint_uuid_str = str(self._endpoint_uuid)
        except (ValueError, AttributeError, TypeError) as e:
            msg = "Registration response contained an invalid endpoint id"
            log.error(msg)
            raise MessageSystemExit(os.EX_SOFTWARE, msg) from e

        try:
            cq_info = reg_info["command_queue_info"]
            _ = cq_info["connection_url"], cq_info["queue"]
            hbq_info = reg_info["heartbeat_queue_info"]
            _ = hbq_info["connection_url"], hbq_info["queue"]
            _ = hbq_info["queue_publish_kwargs"]
        except Exception as e:
            log.debug("Registration information: %s", _redact_url_creds(repr(reg_info)))
            msg = (
                "Invalid or unexpected registration data structure:"
                f" ({type(e).__name__}) {e}"
            )
            log.error(msg)
            raise MessageSystemExit(os.EX_SOFTWARE, msg) from e

        if config.amqp_port:
            cq_info["connection_url"] = update_url_port(
                cq_info["connection_url"], config.amqp_port
            )

        self._heartbeat_broker = _url_authority(hbq_info["connection_url"])

        log.debug("Registration information: %s", _redact_url_creds(repr(reg_info)))

        json_file = conf_dir / "endpoint.json"
        json_file.write_text(json.dumps({"endpoint_id": self._endpoint_uuid_str}))
        log.debug("Registration info written to %s", json_file)

        ptitle = (
            f"Globus Compute Endpoint *({self._endpoint_uuid_str}, {conf_dir.name})"
        )
        if config.environment:
            ptitle += f" - {config.environment}"
        ptitle += f" [{setproctitle.getproctitle()}]"
        setproctitle.setproctitle(ptitle)

        self._heartbeat_period = max(MINIMUM_HEARTBEAT, config.heartbeat_period)
        self._poll_interval_s = config.kubernetes.poll_interval_s
        self._command_queue: queue.SimpleQueue[tuple[int, BasicProperties, bytes]] = (
            queue.SimpleQueue()
        )
        self._command_stop_event = threading.Event()
        self._command = CommandQueueSubscriber(
            queue_info=cq_info,
            command_queue=self._command_queue,
            stop_event=self._command_stop_event,
            thread_name="CQS",
        )
        self._heartbeat_publisher = ResultPublisher(cred_fn=lambda: hbq_info)

        self._controller = KubernetesPodController(
            config.kubernetes, self._endpoint_uuid_str
        )
        self._managed: dict[ResourceKey, ManagedEndpointRecord] = {}
        self._ep_name_keys: dict[str, ResourceKey] = {}
        # Endpoint names remain bound to a Globus identity for the lifetime of
        # this parent process so the same name cannot be reused cross-identity.
        self._ep_name_identities: dict[str, str] = {}
        self._cached_intents: TTLCache[ResourceKey, KubernetesStartIntent] = TTLCache(
            maxsize=32768, ttl=config.mu_child_ep_grace_period_s
        )
        self._pending_revivals: dict[ResourceKey, _PendingRevival] = {}

        self._valid_method_name_re = re.compile(r"^cmd_[A-Za-z][0-9A-Za-z_]{0,99}$")
        self._max_command_skew_s = 180

    @staticmethod
    def get_metadata(ep_dir: pathlib.Path, config: KubernetesEndpointConfig) -> dict:
        user_config_template = load_user_config_template(
            Endpoint.user_config_template_path(ep_dir, config)
        )
        user_config_schema = load_user_config_schema(
            Endpoint.user_config_schema_path(ep_dir, config)
        )
        return {
            "endpoint_version": __version__,
            "python_version": platform.python_version(),
            "hostname": socket.getfqdn(),
            "local_user": pwd.getpwuid(os.getuid()).pw_name,
            "endpoint_config": config.source_content,
            "user_config_template": user_config_template,
            "user_config_schema": user_config_schema,
        }

    def request_shutdown(self, sig_num=None, curr_stack_frame=None):
        self._time_to_stop = True

    def _install_signal_handlers(self):
        signal.signal(signal.SIGTERM, self.request_shutdown)
        signal.signal(signal.SIGINT, self.request_shutdown)
        signal.signal(signal.SIGQUIT, self.request_shutdown)

    def send_heartbeat(self, shutting_down: bool = False):
        if not self._heartbeat_publisher.is_alive():
            _w = RuntimeWarning("Heartbeat requested, but publisher is not running")
            f: Future[None] = Future()
            f.set_exception(_w)
            return f

        def _heart_publish_done(pub_fut):
            e = f.exception()
            if e:
                log.error(
                    "Failed to send heartbeat to web-services -- (%s) %s",
                    type(e).__name__,
                    e,
                )

        global_state = {"heartbeat_period": self._heartbeat_period}
        if shutting_down:
            global_state["heartbeat_period"] = 0

        message = EPStatusReport(
            endpoint_id=self._endpoint_uuid,
            global_state=global_state,
            task_statuses={},
        )
        f = self._heartbeat_publisher.publish(pack(message))
        f.add_done_callback(_heart_publish_done)
        return f

    def start(self):
        log.info(
            "\n\n========== Kubernetes Endpoint begins: %s", self._endpoint_uuid_str
        )

        msg_out = None
        if sys.stdout.isatty():
            msg_out = sys.stdout
        elif sys.stderr.isatty():
            msg_out = sys.stderr

        if msg_out:
            hc, hl, r = "\033[?25l", "\033[104m", "\033[m"
            pld = f"{hl}{self._endpoint_uuid_str}{r}"
            print(f"{hc}        >>> Endpoint ID: {pld} <<<", file=msg_out)

        self._install_signal_handlers()
        self._started = True
        self._command.start()
        self._heartbeat_publisher.start()

        try:
            self._event_loop()
        except Exception:
            log.exception("Unhandled exception; shutting down Kubernetes endpoint")

        ptitle = f"[shutdown in progress] {setproctitle.getproctitle()}"
        setproctitle.setproctitle(ptitle)
        self._command_stop_event.set()

        try:
            f = self.send_heartbeat(shutting_down=True)
            f.result(10)
        except Exception as e:
            log.warning(
                "Unable to send final heartbeat -- (%s) %s", type(e).__name__, e
            )

        self._heartbeat_publisher.stop(block=False)

        try:
            for key in list(self._managed) + list(self._pending_revivals):
                try:
                    self._controller.stop(key, tolerate_errors=True)
                except Exception:
                    log.debug(
                        "Unable to delete Kubernetes resources for %s",
                        key.ep_name,
                        exc_info=True,
                    )
            self._controller.delete_all(tolerate_errors=True)
        except Exception as e:
            log.warning(
                "Unable to delete all Kubernetes resources -- (%s) %s",
                type(e).__name__,
                e,
            )

        self._managed.clear()
        self._pending_revivals.clear()
        self._ep_name_keys.clear()
        self._ep_name_identities.clear()
        self._cached_intents.clear()

        self._command.join(5)
        self._heartbeat_publisher.join(5)

        log.info(
            "Shutdown complete.\n---------- Kubernetes Endpoint ends: %s\n\n",
            self._endpoint_uuid_str,
        )
        if msg_out:
            print("\033[?25h", end="", file=msg_out)

    def _event_loop(self):
        last_heartbeat = 0.0
        last_poll = 0.0
        while not self._time_to_stop:
            now = time.monotonic()
            if now - last_heartbeat >= self._heartbeat_period:
                self.send_heartbeat()
                last_heartbeat = now

            if now - last_poll >= self._poll_interval_s:
                try:
                    self._poll_backend()
                except Exception:
                    log.exception("Unable to poll Kubernetes backend")
                last_poll = now

            try:
                d_tag, props, body = self._command_queue.get(timeout=1.0)
                self._command.ack(d_tag)
                if props.headers and props.headers.get("debug", False):
                    log.warning(
                        "Command debug requested:"
                        f"\n  Delivery Tag: {d_tag}"
                        f"\n  Content Type: {props.content_type}"
                        f"\n  Timestamp: {props.timestamp}"
                    )
            except queue.Empty:
                if self._command_stop_event.is_set():
                    self._time_to_stop = True
                if sys.stderr.isatty():
                    time_fmt = time.strftime("%c")
                    print(f"  ----> {time_fmt}\r", end="", flush=True, file=sys.stderr)
                continue

            self._handle_command(props, body)

    def _handle_command(self, props, body: bytes) -> None:
        try:
            if props.content_type != "application/json":
                raise ValueError("Invalid message type; expecting JSON")
            server_cmd_ts = int(props.timestamp)
            cmd_msg = json.loads(body)
            if not isinstance(cmd_msg, dict):
                raise ValueError("Command body must be a JSON object")
            command = cmd_msg.get("command")
            command_args = cmd_msg.get("args", [])
            command_kwargs = cmd_msg.get("kwargs", {})
        except Exception as e:
            log.error(
                "Unable to deserialize Globus Compute services command.  (%s) %s",
                type(e).__name__,
                e,
            )
            return

        now = round(time.time())
        if abs(now - server_cmd_ts) > self._max_command_skew_s:
            server_pp_ts = _format_timestamp(server_cmd_ts)
            endp_pp_ts = _format_timestamp(now)
            msg = (
                "Ignoring command from server"
                "\nCommand too old or skew between system clocks is too large."
                f"\n  Command timestamp:  {server_cmd_ts} ({server_pp_ts})"
                f"\n  Endpoint timestamp: {now} ({endp_pp_ts})"
            )
            log.warning(msg)
            self._send_failure_notice(command_kwargs, msg=msg)
            return

        try:
            identity_set = cmd_msg["globus_identity_set"]
            effective_identity = cmd_msg["globus_effective_identity"]
            globus_username = cmd_msg["globus_username"]
        except Exception as e:
            msg = f"Invalid server command.  ({type(e).__name__}) {e}"
            log.error(msg)
            self._send_failure_notice(command_kwargs, msg=msg)
            return

        identity_for_log = (
            f"\n  Globus effective identity: {effective_identity}"
            f"\n  Globus username: {globus_username}"
        )

        try:
            mapped_identity = self._identity_mapper.map_identities(identity_set)
        except KubernetesIdentityMappingError as e:
            msg = (
                "Identity failed to map to a Kubernetes pod user."
                f"  ({type(e).__name__}) {e}{identity_for_log}"
            )
            log.error(msg)
            self._send_failure_notice(
                command_kwargs, msg=msg, user_ident=identity_for_log
            )
            return
        except Exception as e:
            msg = "Unhandled error attempting to map to a Kubernetes pod user."
            log.debug(msg + identity_for_log, exc_info=e)
            log.error("%s  (%s) %s%s", msg, type(e).__name__, e, identity_for_log)
            self._send_failure_notice(
                command_kwargs,
                msg=f"{msg}{identity_for_log}",
                user_ident=identity_for_log,
            )
            return

        try:
            if not (
                isinstance(command, str) and self._valid_method_name_re.match(command)
            ):
                raise InvalidCommandError(f"Unknown or invalid command: {command}")

            command_func = getattr(self, command, None)
            if not callable(command_func):
                raise InvalidCommandError(f"Unknown or invalid command: {command}")

            command_func(mapped_identity, command_args, command_kwargs)
            log.info(
                "Command processed for '%s' (Globus effective identity: %s).",
                mapped_identity.globus_identity,
                effective_identity,
            )
        except (InvalidCommandError, InvalidUserError) as e:
            log.error("(%s) %s%s", type(e).__name__, e, identity_for_log)
            msg = (
                f"({type(e).__name__}) unexpected error; this is due to either an"
                " endpoint misconfiguration or a programming error.  If you are able"
                " to recreate this error message at will, consider reaching out to the"
                " endpoint administrator or the Globus Compute team."
            )
            self._send_failure_notice(
                command_kwargs, msg=msg, user_ident=identity_for_log
            )
        except Exception:
            # Do not log kwargs: they contain AMQP credentials.
            log.exception("Unable to execute command: %s%s", command, identity_for_log)
            self._send_failure_notice(command_kwargs, user_ident=identity_for_log)

    def _send_failure_notice(
        self,
        kwargs: dict,
        msg: str | None = None,
        user_ident: str = "",
    ) -> None:
        """Publish a startup failure in-process; never fork or exit."""
        amqp_creds = kwargs.get("amqp_creds") if isinstance(kwargs, dict) else None
        if not isinstance(amqp_creds, dict):
            log.error("Unable to send startup failure notice: missing AMQP credentials")
            return
        hbq_info = amqp_creds.get("heartbeat_queue_info")
        if not isinstance(hbq_info, dict):
            log.warning("Skipping failure notice: malformed AMQP queue info")
            return
        broker = _url_authority(hbq_info.get("connection_url"))
        if broker is None or broker != self._heartbeat_broker:
            log.warning("Skipping failure notice: untrusted AMQP broker")
            return
        publish_kw = hbq_info.get("queue_publish_kwargs")
        if (
            not isinstance(publish_kw, dict)
            or not isinstance(publish_kw.get("exchange"), str)
            or not isinstance(publish_kw.get("routing_key"), str)
        ):
            log.warning("Skipping failure notice: malformed publish settings")
            return
        endpoint_id = amqp_creds.get("endpoint_id")
        if not isinstance(endpoint_id, (str, uuid.UUID)) or not endpoint_id:
            log.warning("Skipping failure notice: missing endpoint id")
            return
        try:
            send_endpoint_startup_failure_to_amqp(amqp_creds, msg=msg)
        except Exception as e:
            # Do not log traceback/exception text that may echo an AMQP URL
            # with embedded credentials.
            log.warning(
                "Unable to send user endpoint start up failure (%s) %s",
                type(e).__name__,
                _redact_url_creds(str(e)),
            )
        if user_ident:
            log.debug("Failure notice context:%s", user_ident)

    def cmd_start_endpoint(
        self,
        identity: KubernetesMappedIdentity,
        args: list[str] | None,
        kwargs: dict | None,
    ) -> None:
        if args is None:
            args = []
        if not isinstance(args, list):
            raise InvalidCommandError("Command args must be a list")
        if kwargs is None:
            kwargs = {}
        if not isinstance(kwargs, dict):
            raise InvalidCommandError("Command kwargs must be a mapping")

        ep_name = kwargs.get("name")
        if not isinstance(ep_name, str) or not ep_name:
            raise InvalidCommandError("Missing endpoint name")
        try:
            Endpoint.validate_endpoint_name(ep_name)
        except ValueError as e:
            raise InvalidCommandError(f"Invalid endpoint name: {e}") from e
        if ep_name.startswith("-"):
            raise InvalidCommandError(
                "Invalid endpoint name: leading '-' is not allowed for a Pod command"
            )

        amqp_creds = kwargs.get("amqp_creds")
        if not isinstance(amqp_creds, dict):
            raise InvalidCommandError("Missing AMQP credentials")
        uep_uuid_raw = amqp_creds.get("endpoint_id")
        try:
            uep_uuid = str(uuid.UUID(str(uep_uuid_raw)))
        except (ValueError, AttributeError, TypeError) as e:
            raise InvalidCommandError("Missing or invalid user endpoint id") from e

        user_opts = kwargs.get("user_opts") or {}
        if not isinstance(user_opts, dict):
            raise InvalidCommandError("user_opts must be a mapping")
        user_runtime = kwargs.get("user_runtime") or {}
        if not isinstance(user_runtime, dict):
            raise InvalidCommandError("user_runtime must be a mapping")

        key = ResourceKey(
            parent_endpoint_id=self._endpoint_uuid_str,
            globus_identity=identity.globus_identity,
            uid=identity.poduser.uid,
            gid=identity.poduser.gid,
            endpoint_uuid=uep_uuid,
            ep_name=ep_name,
        )

        bound_identity = self._ep_name_identities.get(ep_name)
        if bound_identity is not None and bound_identity != key.globus_identity:
            raise InvalidUserError(
                "Endpoint name is already bound to a different identity"
            )
        existing_key = self._ep_name_keys.get(ep_name)
        if existing_key is not None and existing_key != key:
            raise InvalidUserError(
                "Endpoint name is already bound to a different identity or pod user"
            )

        intent = KubernetesStartIntent(
            key=key,
            ep_name=ep_name,
            identity=identity,
            user_opts=dict(user_opts),
            user_runtime=dict(user_runtime),
            amqp_creds=amqp_creds,
        )

        if key in self._pending_revivals:
            self._pending_revivals[key].intent = intent
            self._cached_intents[key] = intent
            log.info(
                "User endpoint %s is waiting for its previous Pod deletion;"
                " updated pending start request",
                ep_name,
            )
            return

        if key in self._managed:
            log.info(
                "User endpoint %s is already active; refreshing credentials and"
                " caching start request for clean-exit grace",
                ep_name,
            )
            request = self._build_start_request(
                intent, enckey=self._managed[key].enckey
            )
            result = self._controller.update(request)
            self._managed[key].state = result.state
            self._cached_intents[key] = intent
            return

        request = self._build_start_request(intent)
        result = self._controller.start(request)
        self._managed[key] = self._record_from_result(intent, result, request.enckey)
        self._ep_name_keys[ep_name] = key
        self._ep_name_identities[ep_name] = key.globus_identity
        log.info("Started Kubernetes user endpoint %s (%s)", ep_name, result.pod_name)

    def _build_start_request(
        self, intent: KubernetesStartIntent, enckey: str | None = None
    ) -> KubernetesStartRequest:
        try:
            config_yaml = render_kubernetes_user_config(
                self._config,
                self._user_config_template,
                self.user_config_template_path,
                intent.identity,
                ep_name=intent.ep_name,
                home_path=self._config.kubernetes.home_path,
                work_path=self._config.kubernetes.work_path,
                tmp_path=self._config.kubernetes.tmp_path,
                user_config_schema=self._user_config_schema,
                user_opts=intent.user_opts,
                user_runtime=intent.user_runtime,
            )
        except Exception as e:
            log.debug(
                "Unable to render user configuration for %s", intent.ep_name, exc_info=e
            )
            raise InvalidUserError(
                "Unable to render the user endpoint configuration; contact the"
                " endpoint administrator"
            ) from e

        if enckey is None:
            enckey = Fernet.generate_key().decode()
        ep_info = {
            "globus_matched_identity": intent.identity.globus_identity,
            "parent_endpoint_id": self._endpoint_uuid_str,
        }
        return KubernetesStartRequest(
            key=intent.key,
            ep_name=intent.ep_name,
            identity=intent.identity,
            config_yaml=config_yaml,
            amqp_creds=intent.amqp_creds,
            enckey=enckey,
            allowed_functions=self._config.allowed_functions,
            ep_info=ep_info,
        )

    def _record_from_result(
        self,
        intent: KubernetesStartIntent,
        result: PodStartResult,
        enckey: str,
    ) -> ManagedEndpointRecord:
        return ManagedEndpointRecord(
            key=intent.key,
            ep_name=intent.ep_name,
            identity=intent.identity,
            state=result.state,
            pod_name=result.pod_name,
            secret_name=result.secret_name,
            created_at=time.monotonic(),
            enckey=enckey,
        )

    def _poll_backend(self) -> None:
        events = self._controller.poll()
        for event in events:
            self._handle_pod_event(event)
        self._reconcile_revivals()

    def _handle_pod_event(self, event: PodEvent) -> None:
        record = self._managed.get(event.key)
        if record is None:
            if event.is_terminal and event.owned:
                try:
                    self._controller.stop(event.key, tolerate_errors=True)
                except Exception:
                    log.debug(
                        "Unable to clean up unmanaged terminal Pod %s",
                        event.pod_name,
                        exc_info=True,
                    )
            return

        if not event.is_terminal:
            record.state = event.state
            return

        self._managed.pop(event.key, None)
        if self._ep_name_keys.get(record.ep_name) == event.key:
            self._ep_name_keys.pop(record.ep_name, None)

        if event.owned:
            try:
                self._controller.stop(event.key, tolerate_errors=True)
            except Exception:
                log.warning(
                    "Unable to clean up terminal Kubernetes resources for %s (%s)",
                    record.ep_name,
                    type(event).__name__,
                )

        clean_exit = event.owned and (
            event.state == PodState.SUCCEEDED or event.is_clean_exit
        )
        if clean_exit:
            if self._time_to_stop:
                self._cached_intents.pop(event.key, None)
                log.info(
                    "User endpoint %s exited cleanly during shutdown", record.ep_name
                )
                return
            intent = self._cached_intents.get(event.key)
            if intent is not None:
                self._schedule_revival(intent)
            else:
                log.info(
                    "User endpoint %s exited cleanly; no cached start request remains",
                    record.ep_name,
                )
            return

        self._cached_intents.pop(event.key, None)
        if event.state == PodState.MISSING:
            log.warning(
                "User endpoint Pod for %s disappeared; not reviving", record.ep_name
            )
            return
        if not event.owned:
            log.warning(
                "User endpoint Pod for %s did not match its managed binding;"
                " leaving foreign resources untouched",
                record.ep_name,
            )
            return

        log.warning(
            "User endpoint %s stopped without a clean exit (exit code: %s, reason: %s);"
            " not reviving",
            record.ep_name,
            event.exit_code,
            event.reason,
        )

    def _schedule_revival(self, intent: KubernetesStartIntent) -> None:
        window = max(
            float(self._config.kubernetes.pod_delete_grace_period_s),
            float(self._config.kubernetes.poll_interval_s),
            1.0,
        )
        self._pending_revivals[intent.key] = _PendingRevival(
            intent=intent, deadline=time.monotonic() + window
        )
        log.info(
            "User endpoint %s stopped within grace period; waiting for Pod"
            " deletion before starting a new instance",
            intent.ep_name,
        )

    def _reconcile_revivals(self) -> None:
        if not self._pending_revivals:
            return
        now = time.monotonic()
        for key, pending in list(self._pending_revivals.items()):
            if now >= pending.deadline or pending.attempts >= _REVIVAL_MAX_ATTEMPTS:
                self._pending_revivals.pop(key, None)
                self._cached_intents.pop(key, None)
                log.warning(
                    "Timed out waiting for Pod deletion before reviving %s",
                    pending.intent.ep_name,
                )
                self._send_failure_notice(
                    {"amqp_creds": pending.intent.amqp_creds},
                    msg="Unable to restart user endpoint after a clean exit",
                )
                continue
            pending.attempts += 1
            self._revive(pending.intent)

    def _revive(self, intent: KubernetesStartIntent) -> None:
        try:
            request = self._build_start_request(intent)
            result = self._controller.start(request)
        except KubernetesOwnershipError:
            self._fail_revival(intent)
            return
        except KubernetesResourceConflict:
            log.debug(
                "User endpoint %s Pod is still being deleted; retrying on a later poll",
                intent.ep_name,
            )
            return
        except Exception:
            self._fail_revival(intent, exc_info=True)
            return
        self._managed[intent.key] = self._record_from_result(
            intent, result, request.enckey
        )
        self._ep_name_keys[intent.ep_name] = intent.key
        self._ep_name_identities[intent.ep_name] = intent.key.globus_identity
        self._pending_revivals.pop(intent.key, None)
        self._cached_intents.pop(intent.key, None)
        log.info(
            "User endpoint %s stopped within grace period; started a new instance",
            intent.ep_name,
        )

    def _fail_revival(
        self, intent: KubernetesStartIntent, *, exc_info: bool = False
    ) -> None:
        self._pending_revivals.pop(intent.key, None)
        self._cached_intents.pop(intent.key, None)
        if exc_info:
            log.exception("Unable to revive user endpoint %s", intent.ep_name)
        else:
            log.error("Unable to revive user endpoint %s", intent.ep_name)
        self._send_failure_notice(
            {"amqp_creds": intent.amqp_creds},
            msg="Unable to restart user endpoint after a clean exit",
        )
