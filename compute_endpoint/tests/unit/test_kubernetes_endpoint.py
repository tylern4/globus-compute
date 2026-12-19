from __future__ import annotations

import json
import os
import pathlib
import pwd
import uuid
from concurrent.futures import Future
from types import SimpleNamespace
from unittest import mock

import pytest
from globus_compute_common.messagepack import unpack
from globus_compute_endpoint.endpoint import kubernetes_endpoint as ke_mod
from globus_compute_endpoint.endpoint.config import CoreEndpointConfig
from globus_compute_endpoint.endpoint.kubernetes_backend.config import (
    KubernetesEndpointConfig,
)
from globus_compute_endpoint.endpoint.kubernetes_backend.controller import (
    KubernetesPodController,
)
from globus_compute_endpoint.endpoint.kubernetes_backend.records import (
    KubernetesAPIError,
    KubernetesOwnershipError,
    PodEvent,
    PodStartResult,
    PodState,
    ResourceKey,
)
from globus_compute_endpoint.endpoint.kubernetes_endpoint import (
    KubernetesEndpoint,
)
from globus_compute_endpoint.endpoint.utils import make_credential_provider
from globus_compute_endpoint.exceptions import MessageSystemExit
from tests.unit.test_kubernetes_controller import (
    FakeCoreV1Api,
    pod_phase,
)

IDENTITY_A = str(uuid.UUID(int=101))
IDENTITY_B = str(uuid.UUID(int=102))
POD_UID_A = 10001
POD_GID_A = 10001
POD_GROUPS_A = (20001,)
POD_UID_B = 10002
POD_GID_B = 10002

DEFAULT_TEMPLATE = (
    "heartbeat_period: {{ heartbeat_period | default(10) }}\n"
    'matched_identity: "{{ _GC.mapped_identity.globus.id }}"\n'
    "engine:\n"
    "  type: ThreadPoolEngine\n"
    "  max_workers: 1\n"
)

DEFAULT_IDMAP = {
    "version": 1,
    "mappings": [
        {
            "globus_identity": IDENTITY_A,
            "poduser": {
                "uid": POD_UID_A,
                "gid": POD_GID_A,
                "supplemental_groups": list(POD_GROUPS_A),
            },
        },
        {
            "globus_identity": IDENTITY_B,
            "poduser": {"uid": POD_UID_B, "gid": POD_GID_B},
        },
    ],
}


class RecordingSubscriber:
    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.started = False
        self.acked: list[int] = []
        self._stop_event = kwargs.get("stop_event")

    def start(self):
        self.started = True

    def ack(self, tag):
        self.acked.append(tag)

    def join(self, timeout=None):
        pass


class RecordingPublisher:
    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.alive = False
        self.started = False
        self.stopped = False
        self.messages: list[bytes] = []

    def is_alive(self):
        return self.alive

    def start(self):
        self.started = True
        self.alive = True

    def publish(self, message: bytes) -> Future:
        self.messages.append(message)
        fut: Future[None] = Future()
        fut.set_result(None)
        return fut

    def stop(self, block=True, timeout=5):
        self.stopped = True
        self.alive = False

    def join(self, timeout=None):
        pass


class FakeController:
    def __init__(
        self,
        settings,
        parent_endpoint_id=None,
        *,
        start_error: Exception | None = None,
        update_error: Exception | None = None,
        stop_error: Exception | None = None,
        fail_start_after: int | None = None,
        poll_events: list[list[PodEvent]] | None = None,
    ):
        self.settings = settings
        self.parent_endpoint_id = parent_endpoint_id
        self.start_error = start_error
        self.update_error = update_error
        self.stop_error = stop_error
        self.fail_start_after = fail_start_after
        self.poll_events = list(poll_events or [])
        self.start_calls: list = []
        self.update_calls: list = []
        self.stop_calls: list[tuple[ResourceKey, bool]] = []
        self.delete_all_calls: list[bool] = []

    def _result(self, request, *, created: bool, updated: bool) -> PodStartResult:
        return PodStartResult(
            key=request.key,
            pod_name=request.key.pod_name(self.settings.name_prefix),
            secret_name=request.key.secret_name(self.settings.name_prefix),
            state=PodState.PENDING,
            created=created,
            updated=updated,
        )

    def start(self, request):
        self.start_calls.append(request)
        if self.start_error is not None and (
            self.fail_start_after is None
            or len(self.start_calls) > self.fail_start_after
        ):
            raise self.start_error
        return self._result(request, created=True, updated=False)

    def update(self, request):
        self.update_calls.append(request)
        if self.update_error is not None:
            raise self.update_error
        return self._result(request, created=False, updated=True)

    def poll(self):
        if self.poll_events:
            return self.poll_events.pop(0)
        return []

    def stop(self, key, *, tolerate_errors=False):
        self.stop_calls.append((key, tolerate_errors))
        if self.stop_error is not None:
            raise self.stop_error

    def delete_all(self, *, tolerate_errors=True):
        self.delete_all_calls.append(tolerate_errors)


def make_amqp_creds(uep_uuid: str, *, tag: str = "creds") -> dict:
    return {
        "endpoint_id": uep_uuid,
        "heartbeat_queue_info": {
            "connection_url": f"amqp://user:{tag}@example.invalid:443",
            "queue": "heartbeat",
            "queue_publish_kwargs": {
                "exchange": "exchange",
                "routing_key": "rk",
            },
        },
    }


def make_start_kwargs(
    *,
    name: str = "alice-ep",
    uep_uuid: str | None = None,
    amqp_creds: dict | None = None,
    user_opts: dict | None = None,
    user_runtime: dict | None = None,
    tag: str = "creds",
) -> dict:
    uep_uuid = uep_uuid or str(uuid.UUID(int=777))
    if amqp_creds is None:
        amqp_creds = make_amqp_creds(uep_uuid, tag=tag)
    return {
        "name": name,
        "user_opts": ({"heartbeat_period": 12} if user_opts is None else user_opts),
        "user_runtime": (
            {"python": {"version_tuple": [3, 12, 4]}}
            if user_runtime is None
            else user_runtime
        ),
        "amqp_creds": amqp_creds,
    }


def make_command_body(
    *,
    identity_set: list | None = None,
    effective_identity: str | None = None,
    username: str = "alice@example.org",
    command: str = "cmd_start_endpoint",
    args: list | None = None,
    kwargs: dict | None = None,
) -> dict:
    if identity_set is None:
        identity_set = [{"sub": IDENTITY_A, "email": "alice@example.org"}]
    return {
        "globus_identity_set": identity_set,
        "globus_effective_identity": (
            IDENTITY_A if effective_identity is None else effective_identity
        ),
        "globus_username": username,
        "command": command,
        "args": [] if args is None else args,
        "kwargs": make_start_kwargs() if kwargs is None else kwargs,
    }


def make_props(
    *,
    content_type: str = "application/json",
    timestamp: int | None = None,
    headers: dict | None = None,
):
    return SimpleNamespace(
        content_type=content_type,
        timestamp=round(__import__("time").time()) if timestamp is None else timestamp,
        headers={} if headers is None else headers,
    )


def dispatch(ep: KubernetesEndpoint, body, **prop_kwargs) -> None:
    if isinstance(body, (bytes, bytearray)):
        raw = bytes(body)
    else:
        raw = json.dumps(body).encode()
    ep._handle_command(make_props(**prop_kwargs), raw)


@pytest.fixture
def notices(monkeypatch):
    calls: list[tuple[dict, str | None]] = []

    def fake_send(amqp_creds, msg=None):
        calls.append((amqp_creds, msg))

    monkeypatch.setattr(ke_mod, "send_endpoint_startup_failure_to_amqp", fake_send)
    return calls


@pytest.fixture
def endpoint_factory(tmp_path, monkeypatch, notices):
    monkeypatch.setattr(ke_mod.setproctitle, "setproctitle", mock.Mock())
    monkeypatch.setattr(ke_mod, "CommandQueueSubscriber", RecordingSubscriber)
    monkeypatch.setattr(ke_mod, "ResultPublisher", RecordingPublisher)
    monkeypatch.setattr(ke_mod, "KubernetesPodController", FakeController)
    counter = 0

    def factory(
        *,
        kubernetes: dict | None = None,
        config_kwargs: dict | None = None,
        reg_info: dict | None = None,
        endpoint_uuid: str | None = None,
        template_text: str = DEFAULT_TEMPLATE,
        idmap: object = DEFAULT_IDMAP,
        raw_idmap: str | None = None,
        conf_dir: pathlib.Path | None = None,
    ):
        nonlocal counter
        counter += 1
        if conf_dir is None:
            conf_dir = tmp_path / f"ep-{counter}"
            conf_dir.mkdir(parents=True, exist_ok=True)
        if not (conf_dir / "user_config_template.yaml.j2").exists():
            (conf_dir / "user_config_template.yaml.j2").write_text(template_text)
        idmap_path = conf_dir / "idmap.json"
        if raw_idmap is not None:
            idmap_path.write_text(raw_idmap)
        else:
            idmap_path.write_text(json.dumps(idmap))

        settings = {
            "namespace": "spin",
            "image": "registry.nersc.gov/gc/uep:1",
            "poll_interval_s": 0.001,
            "pod_start_timeout_s": 60,
            "name_prefix": "gc-uep",
            **(kubernetes or {}),
        }
        merged_config = {
            "identity_mapping_config_path": str(idmap_path),
            "heartbeat_period": 30,
            "mu_child_ep_grace_period_s": 30,
            "kubernetes": settings,
            **(config_kwargs or {}),
        }
        config = KubernetesEndpointConfig(**merged_config)
        if config.source_content is None:
            config.source_content = "endpoint_manager: kubernetes\n"

        ep_uuid = endpoint_uuid or str(uuid.UUID(int=555))
        if reg_info is None:
            reg_info = {
                "endpoint_id": ep_uuid,
                "command_queue_info": {
                    "connection_url": "amqp://user:pass@example.invalid:443/",
                    "queue": "commands",
                },
                "heartbeat_queue_info": {
                    "connection_url": "amqp://user:pass@example.invalid:443/",
                    "queue": "heartbeats",
                    "queue_publish_kwargs": {
                        "exchange": "exchange",
                        "routing_key": "rk",
                    },
                },
            }
        ep = KubernetesEndpoint(conf_dir, ep_uuid, config, reg_info)
        ep._controller = FakeController(config.kubernetes)
        return ep

    return factory


def install_real_controller(ep: KubernetesEndpoint, fake_api, *, clock=None):
    kwargs = {"core_api": fake_api}
    if clock is not None:
        kwargs["clock"] = clock
    controller = KubernetesPodController(
        ep._config.kubernetes,
        ep._endpoint_uuid_str,
        **kwargs,
    )
    ep._controller = controller
    return controller


# -- construction and metadata ------------------------------------------


def test_constructor_writes_endpoint_json(endpoint_factory):
    ep = endpoint_factory()
    assert json.loads((ep.conf_dir / "endpoint.json").read_text()) == {
        "endpoint_id": ep._endpoint_uuid_str
    }
    assert ep._config.kubernetes.namespace == "spin"
    assert ep._command.start and not ep._command.started
    assert ep._heartbeat_publisher.kwargs["cred_fn"]()["queue"] == "heartbeats"


def test_constructor_rejects_non_kubernetes_config(tmp_path, notices):
    with pytest.raises(TypeError, match="KubernetesEndpointConfig"):
        KubernetesEndpoint(
            tmp_path,
            str(uuid.uuid4()),
            CoreEndpointConfig(),
            {},
        )


def test_constructor_requires_identity_mapping_file(tmp_path, notices):
    with pytest.raises(MessageSystemExit) as exc_info:
        config = KubernetesEndpointConfig(kubernetes={"image": "img"})
        reg_info = {"endpoint_id": str(uuid.uuid4())}
        KubernetesEndpoint(tmp_path, None, config, reg_info)
    assert exc_info.value.code == os.EX_CONFIG


def test_constructor_fails_closed_on_invalid_identity_mapping(endpoint_factory):
    with pytest.raises(MessageSystemExit) as exc_info:
        endpoint_factory(raw_idmap='{"version": 2, "mappings": []}')
    assert exc_info.value.code == os.EX_CONFIG


@pytest.mark.parametrize(
    "reg_info_mutation",
    (
        lambda info, ep_uuid: info.update(endpoint_id=str(uuid.UUID(int=999))),
        lambda info, ep_uuid: info.update(endpoint_id="not-a-uuid"),
        lambda info, ep_uuid: info.pop("endpoint_id"),
        lambda info, ep_uuid: info.pop("heartbeat_queue_info"),
        lambda info, ep_uuid: info["heartbeat_queue_info"].pop("queue_publish_kwargs"),
        lambda info, ep_uuid: info.pop("command_queue_info"),
    ),
)
def test_constructor_rejects_invalid_registration_data(
    endpoint_factory, reg_info_mutation
):
    ep_uuid = str(uuid.UUID(int=555))
    reg_info = {
        "endpoint_id": ep_uuid,
        "command_queue_info": {
            "connection_url": "amqp://example.invalid:443/",
            "queue": "commands",
        },
        "heartbeat_queue_info": {
            "connection_url": "amqp://example.invalid:443/",
            "queue": "heartbeats",
            "queue_publish_kwargs": {"exchange": "ex", "routing_key": "rk"},
        },
    }
    reg_info_mutation(reg_info, ep_uuid)
    with pytest.raises(MessageSystemExit) as exc_info:
        endpoint_factory(reg_info=reg_info, endpoint_uuid=ep_uuid)
    assert exc_info.value.code == os.EX_SOFTWARE


def test_constructor_accepts_missing_expected_endpoint_uuid(endpoint_factory):
    ep_uuid = str(uuid.UUID(int=555))
    ep = endpoint_factory(endpoint_uuid=None)
    assert ep._endpoint_uuid_str == ep_uuid


def test_constructor_applies_amqp_port_override(endpoint_factory):
    ep = endpoint_factory(config_kwargs={"amqp_port": 5679})
    assert ep._command.kwargs["queue_info"]["connection_url"].endswith(":5679/")


def test_constructor_fails_when_template_cannot_be_loaded(endpoint_factory, tmp_path):
    conf_dir = tmp_path / "missing-template"
    conf_dir.mkdir()
    (conf_dir / "user_config_template.yaml.j2").write_text("")
    # Factory creates missing template if absent, so delete after creation via
    # direct construction path.
    ep = endpoint_factory(conf_dir=conf_dir)
    (conf_dir / "user_config_template.yaml.j2").unlink()
    (conf_dir / "user_config_template.yaml").unlink(missing_ok=True)
    with pytest.raises(MessageSystemExit) as exc_info:
        KubernetesEndpoint(
            conf_dir,
            ep._endpoint_uuid_str,
            ep._config,
            {
                "endpoint_id": ep._endpoint_uuid_str,
                "command_queue_info": ep._command.kwargs["queue_info"],
                "heartbeat_queue_info": ep._heartbeat_publisher.kwargs["cred_fn"](),
            },
        )
    assert exc_info.value.code == os.EX_CONFIG


def test_get_metadata(endpoint_factory, monkeypatch):
    ep = endpoint_factory()
    monkeypatch.setattr(
        "pwd.getpwuid",
        lambda uid: pwd.struct_passwd(("meta-user", "", 1, 1, "", "/", "/bin/sh")),
    )
    metadata = KubernetesEndpoint.get_metadata(ep.conf_dir, ep._config)
    assert (
        metadata["endpoint_version"]
        == __import__("globus_compute_endpoint").__version__
    )
    assert metadata["local_user"] == "meta-user"
    assert metadata["endpoint_config"] == ep._config.source_content
    assert metadata["user_config_template"] == DEFAULT_TEMPLATE
    assert metadata["user_config_schema"] is None
    assert metadata["hostname"]
    assert metadata["python_version"]


# -- command protocol validation and authentication --------------------


def test_invalid_content_type_or_json_ignored(endpoint_factory, notices):
    ep = endpoint_factory()
    dispatch(ep, make_command_body(), content_type="text/plain")
    dispatch(ep, b"{not json")
    dispatch(ep, json.dumps(["not", "a", "mapping"]).encode())
    assert ep._controller.start_calls == []
    assert notices == []


@pytest.mark.parametrize("offset", (-500, 500))
def test_stale_or_future_command_is_ignored_with_failure_notice(
    endpoint_factory, notices, offset
):
    ep = endpoint_factory()
    kwargs = make_start_kwargs(tag="fresh")
    dispatch(
        ep,
        make_command_body(kwargs=kwargs),
        timestamp=round(__import__("time").time()) + offset,
    )
    assert ep._controller.start_calls == []
    assert len(notices) == 1
    assert notices[0][0] == kwargs["amqp_creds"]
    assert "skew" in (notices[0][1] or "").lower()


@pytest.mark.parametrize(
    "timestamp,notice_count",
    ((10**30, 1), (-(10**30), 1), ("not-a-number", 0), (None, 0)),
)
def test_extreme_or_malformed_timestamp_returns_without_lifecycle_change(
    endpoint_factory, notices, timestamp, notice_count
):
    ep = endpoint_factory()
    ep.request_shutdown = mock.Mock()

    props = make_props()
    props.timestamp = timestamp
    ep._handle_command(props, json.dumps(make_command_body()).encode())

    assert ep._controller.start_calls == []
    assert ep._controller.stop_calls == []
    assert ep._controller.delete_all_calls == []
    ep.request_shutdown.assert_not_called()
    assert len(notices) == notice_count


@pytest.mark.parametrize(
    "body_mutation",
    (
        lambda body: body.pop("globus_identity_set"),
        lambda body: body.pop("globus_effective_identity"),
        lambda body: body.pop("globus_username"),
    ),
)
def test_missing_identity_fields_rejected(endpoint_factory, notices, body_mutation):
    ep = endpoint_factory()
    body = make_command_body()
    kwargs = body["kwargs"]
    body_mutation(body)
    dispatch(ep, body)
    assert ep._controller.start_calls == []
    assert len(notices) == 1
    assert notices[0][0] == kwargs["amqp_creds"]


@pytest.mark.parametrize(
    "identity_set",
    (
        [],
        [{"sub": str(uuid.uuid4())}],
        [{"sub": "not-a-uuid"}],
        [None],
        "not-a-list",
        [{"sub": IDENTITY_A}, {"sub": IDENTITY_A.upper(), "email": "x@y"}],
    ),
)
def test_unmapped_or_malformed_identity_set_rejected(
    endpoint_factory, notices, identity_set
):
    ep = endpoint_factory()
    body = make_command_body(identity_set=identity_set)
    dispatch(ep, body)
    assert ep._controller.start_calls == []
    assert len(notices) == 1
    assert notices[0][0] == body["kwargs"]["amqp_creds"]


@pytest.mark.parametrize("command", ("cmd_evil", "rm -rf /", "", None, 123))
def test_unknown_or_invalid_command_rejected(endpoint_factory, notices, command):
    ep = endpoint_factory()
    body = make_command_body(command=command)
    dispatch(ep, body)
    assert ep._controller.start_calls == []
    assert len(notices) == 1


@pytest.mark.parametrize(
    "kwargs_mutation",
    (
        lambda kw: kw.pop("name"),
        lambda kw: kw.update(name="bad/name"),
        lambda kw: kw.update(name="-leading-dash"),
        lambda kw: kw["amqp_creds"].update(endpoint_id="not-a-uuid"),
        lambda kw: kw.update(user_opts="not-a-dict"),
        lambda kw: kw.update(user_runtime="not-a-dict"),
        lambda kw: kw.update(user_opts={"mapped_identity": {"uid": 0}}),
    ),
)
def test_invalid_start_endpoint_arguments_rejected(
    endpoint_factory, notices, kwargs_mutation
):
    ep = endpoint_factory()
    kwargs = make_start_kwargs()
    kwargs_mutation(kwargs)
    dispatch(ep, make_command_body(kwargs=kwargs))
    assert ep._controller.start_calls == []
    assert len(notices) == 1


def test_missing_or_malformed_amqp_creds_rejected_without_notice(
    endpoint_factory, notices
):
    for mutation in (
        lambda kw: kw.pop("amqp_creds"),
        lambda kw: kw.update(amqp_creds="not-a-dict"),
        lambda kw: kw.update(amqp_creds=None),
    ):
        ep = endpoint_factory()
        kwargs = make_start_kwargs()
        mutation(kwargs)
        dispatch(ep, make_command_body(kwargs=kwargs))
        assert ep._controller.start_calls == []
    assert notices == []


def test_start_endpoint_bad_args_or_kwargs_shape_rejected(endpoint_factory, notices):
    ep = endpoint_factory()
    kwargs = make_start_kwargs()
    dispatch(ep, make_command_body(args="not-a-list", kwargs=kwargs))
    assert ep._controller.start_calls == []
    assert len(notices) == 1

    dispatch(ep, make_command_body(kwargs="not-a-dict"))
    assert ep._controller.start_calls == []
    assert len(notices) == 1


def test_start_endpoint_happy_path_builds_complete_request(endpoint_factory, notices):
    allowed = [str(uuid.UUID(int=900))]
    ep = endpoint_factory(config_kwargs={"allowed_functions": allowed})
    uep_uuid = str(uuid.UUID(int=777))
    creds = make_amqp_creds(uep_uuid, tag="first")
    kwargs = make_start_kwargs(uep_uuid=uep_uuid, amqp_creds=creds)

    dispatch(ep, make_command_body(kwargs=kwargs))

    assert len(ep._controller.start_calls) == 1
    request = ep._controller.start_calls[0]
    assert request.key == ResourceKey(
        parent_endpoint_id=ep._endpoint_uuid_str,
        globus_identity=IDENTITY_A,
        uid=POD_UID_A,
        gid=POD_GID_A,
        endpoint_uuid=uep_uuid,
        ep_name="alice-ep",
    )
    assert request.identity.globus_identity == IDENTITY_A
    assert request.identity.poduser.uid == POD_UID_A
    assert request.identity.poduser.gid == POD_GID_A
    assert request.identity.poduser.supplemental_groups == POD_GROUPS_A
    assert request.ep_name == "alice-ep"
    assert request.amqp_creds == creds
    assert request.allowed_functions == tuple(allowed)
    assert request.ep_info == {
        "globus_matched_identity": IDENTITY_A,
        "parent_endpoint_id": ep._endpoint_uuid_str,
    }
    assert request.enckey
    assert request.config_yaml.strip()
    assert IDENTITY_A in request.config_yaml
    assert "heartbeat_period: 12" in request.config_yaml
    assert notices == []
    assert list(ep._managed) == [request.key]
    assert ep._ep_name_keys == {"alice-ep": request.key}
    assert ep._ep_name_identities == {"alice-ep": IDENTITY_A}
    assert ep._cached_intents == {}


def test_start_endpoint_does_not_use_nss_or_host_groups(
    endpoint_factory, notices, monkeypatch
):
    def _forbidden(*args, **kwargs):
        raise AssertionError("NSS/host group lookup is forbidden")

    monkeypatch.setattr("pwd.getpwnam", _forbidden)
    monkeypatch.setattr("pwd.getpwuid", _forbidden)
    monkeypatch.setattr("os.getgrouplist", _forbidden)
    monkeypatch.setattr("os.getgroups", _forbidden)

    ep = endpoint_factory()
    dispatch(ep, make_command_body())
    assert len(ep._controller.start_calls) == 1
    assert notices == []


def test_start_endpoint_rendering_failure_sends_notice(
    endpoint_factory, notices, caplog
):
    ep = endpoint_factory(
        template_text=(
            "engine:\n  type: GlobusMPIEngine\n  provider:\n    type: LocalProvider\n"
        )
    )
    with caplog.at_level("ERROR"):
        dispatch(ep, make_command_body())
    assert ep._controller.start_calls == []
    assert len(notices) == 1
    assert "unexpected error" in (notices[0][1] or "")
    assert "Unable to render" in caplog.text


def test_failure_notice_is_in_process_without_fork_or_exit(
    endpoint_factory, notices, monkeypatch
):
    def _forbidden_fork():
        raise AssertionError("failure notices must not fork")

    monkeypatch.setattr(os, "fork", _forbidden_fork)
    ep = endpoint_factory()
    body = make_command_body(identity_set=[{"sub": str(uuid.uuid4())}])
    dispatch(ep, body)  # must not raise SystemExit or call fork
    assert len(notices) == 1


@pytest.mark.parametrize(
    "connection_url,expected_notices",
    (
        (None, 1),
        ("amqps://user:creds@example.invalid:443", 0),
        ("amqp://user:creds@other.invalid:443", 0),
        ("amqp://user:creds@example.invalid:444", 0),
        ("not a URL", 0),
    ),
)
def test_failure_notice_requires_registered_broker(
    endpoint_factory, notices, connection_url, expected_notices
):
    ep = endpoint_factory()
    kwargs = make_start_kwargs()
    if connection_url is not None:
        kwargs["amqp_creds"]["heartbeat_queue_info"]["connection_url"] = connection_url
    body = make_command_body(identity_set=[{"sub": str(uuid.uuid4())}], kwargs=kwargs)

    dispatch(ep, body)

    assert ep._controller.start_calls == []
    assert len(notices) == expected_notices


def test_failure_notice_publication_error_is_swallowed(endpoint_factory, monkeypatch):
    def _boom(*args, **kwargs):
        raise RuntimeError("broker unavailable")

    monkeypatch.setattr(ke_mod, "send_endpoint_startup_failure_to_amqp", _boom)
    ep = endpoint_factory()
    body = make_command_body(identity_set=[{"sub": str(uuid.uuid4())}])
    dispatch(ep, body)  # must not propagate
    assert ep._controller.start_calls == []


def test_controller_start_failure_reported_and_not_managed(endpoint_factory, notices):
    ep = endpoint_factory()
    ep._controller.start_error = KubernetesAPIError(
        "Kubernetes create Pod failed (Fake) [HTTP 500]"
    )
    dispatch(ep, make_command_body())
    assert len(ep._controller.start_calls) == 1
    assert len(ep._controller.update_calls) == 0
    assert ep._managed == {}
    assert ep._ep_name_keys == {}
    assert len(notices) == 1


def test_duplicate_start_updates_credentials_without_new_pod(endpoint_factory, notices):
    ep = endpoint_factory()
    uep_uuid = str(uuid.UUID(int=777))
    first_creds = make_amqp_creds(uep_uuid, tag="first")
    second_creds = make_amqp_creds(uep_uuid, tag="second")
    first_kwargs = make_start_kwargs(
        uep_uuid=uep_uuid,
        amqp_creds=first_creds,
        user_opts={"heartbeat_period": 11},
    )
    second_kwargs = make_start_kwargs(
        uep_uuid=uep_uuid,
        amqp_creds=second_creds,
        user_opts={"heartbeat_period": 22},
    )

    dispatch(ep, make_command_body(kwargs=first_kwargs))
    dispatch(ep, make_command_body(kwargs=second_kwargs))

    assert len(ep._controller.start_calls) == 1
    assert len(ep._controller.update_calls) == 1
    assert ep._controller.update_calls[0].key == ep._controller.start_calls[0].key
    assert ep._controller.update_calls[0].amqp_creds == second_creds
    assert ep._controller.update_calls[0].config_yaml != (
        ep._controller.start_calls[0].config_yaml
    )
    assert len(ep._managed) == 1
    key = ep._controller.start_calls[0].key
    cached = ep._cached_intents[key]
    assert cached.amqp_creds == second_creds
    assert cached.user_opts == {"heartbeat_period": 22}
    assert notices == []


def test_duplicate_start_reuses_key_for_existing_credential_provider(
    endpoint_factory, notices, tmp_path
):
    ep = endpoint_factory()
    fake_api = FakeCoreV1Api()
    install_real_controller(ep, fake_api)
    uep_uuid = str(uuid.UUID(int=777))

    dispatch(
        ep,
        make_command_body(
            kwargs=make_start_kwargs(
                uep_uuid=uep_uuid,
                amqp_creds=make_amqp_creds(uep_uuid, tag="first"),
            )
        ),
    )
    key = next(iter(ep._managed))
    settings = ep._config.kubernetes
    secret_key = (settings.namespace, key.secret_name(settings.name_prefix))
    first_secret = fake_api.secrets[secret_key]
    original_key = json.loads(first_secret["stringData"]["bootstrap.json"])["enckey"]
    cred_path = tmp_path / "credentials.enc"
    credential_provider = make_credential_provider(
        None, original_key.encode(), cred_path=cred_path
    )
    second_creds = make_amqp_creds(uep_uuid, tag="second")

    dispatch(
        ep,
        make_command_body(
            kwargs=make_start_kwargs(
                uep_uuid=uep_uuid,
                amqp_creds=second_creds,
                user_opts={"heartbeat_period": 22},
            )
        ),
    )

    secret = fake_api.secrets[secret_key]
    cred_path.write_text(secret["stringData"]["credentials.enc"])
    assert credential_provider() == {"amqp_creds": second_creds}
    assert ep._managed[key].enckey == original_key
    assert original_key not in repr(ep._managed[key])
    assert notices == []


@pytest.mark.parametrize("variant", ("different-uep-uuid", "different-identity"))
def test_duplicate_endpoint_name_with_different_binding_rejected(
    endpoint_factory, notices, variant, caplog
):
    ep = endpoint_factory()
    uep_uuid = str(uuid.UUID(int=777))
    dispatch(
        ep,
        make_command_body(kwargs=make_start_kwargs(uep_uuid=uep_uuid)),
    )
    if variant == "different-uep-uuid":
        second_body = make_command_body(
            kwargs=make_start_kwargs(uep_uuid=str(uuid.UUID(int=778)))
        )
    else:
        second_body = make_command_body(
            identity_set=[{"sub": IDENTITY_B}],
            effective_identity=IDENTITY_B,
            kwargs=make_start_kwargs(uep_uuid=uep_uuid),
        )
    with caplog.at_level("ERROR"):
        dispatch(ep, second_body)

    assert len(ep._controller.start_calls) == 1
    assert ep._controller.update_calls == []
    assert len(ep._managed) == 1
    assert len(notices) == 1
    assert "unexpected error" in (notices[0][1] or "")
    assert "already bound" in caplog.text


def test_duplicate_start_update_ownership_error_reported(endpoint_factory, notices):
    ep = endpoint_factory()
    dispatch(ep, make_command_body())
    key = next(iter(ep._managed))
    ep._controller.update_error = KubernetesOwnershipError("tampered Pod")
    dispatch(ep, make_command_body())
    assert len(ep._controller.update_calls) == 1
    assert list(ep._managed) == [key]
    assert ep._cached_intents == {}
    assert len(notices) == 1


# -- polling, cleanup, revival, shutdown ------------------------------


def test_poll_backend_keeps_pending_running_and_deleting_active(
    endpoint_factory, notices
):
    ep = endpoint_factory()
    fake_api = FakeCoreV1Api()
    controller = install_real_controller(ep, fake_api)
    dispatch(ep, make_command_body())
    key = next(iter(ep._managed))
    pod_name = key.pod_name(ep._config.kubernetes.name_prefix)

    ep._poll_backend()
    assert ep._managed[key].state == PodState.PENDING
    assert key in ep._ep_name_keys.values()

    pod_phase(fake_api, ep._config.kubernetes.namespace, pod_name, "Running")
    ep._poll_backend()
    assert ep._managed[key].state == PodState.RUNNING

    fake_api.pods[(ep._config.kubernetes.namespace, pod_name)]["metadata"][
        "deletionTimestamp"
    ] = "2026-01-01T00:00:00Z"
    ep._poll_backend()
    assert ep._managed[key].state == PodState.DELETING
    assert key in ep._managed
    assert key in controller.managed_keys()


class DeferredDeleteFakeCoreV1Api(FakeCoreV1Api):
    def __init__(self, deletions_remaining):
        super().__init__()
        self.deletions_remaining = deletions_remaining
        self.deletion_pending = False

    def delete_namespaced_pod(
        self,
        name,
        namespace,
        grace_period_seconds=None,
        propagation_policy=None,
    ):
        if not self.deletions_remaining:
            return super().delete_namespaced_pod(
                name,
                namespace,
                grace_period_seconds=grace_period_seconds,
                propagation_policy=propagation_policy,
            )
        self.deletion_pending = True
        self.calls.append(
            (
                "delete_pod",
                namespace,
                name,
                grace_period_seconds,
                propagation_policy,
            )
        )
        return self.pods[(namespace, name)]

    def read_namespaced_pod(self, name, namespace):
        if self.deletion_pending:
            if self.deletions_remaining:
                self.deletions_remaining -= 1
            else:
                self.pods.pop((namespace, name), None)
                self.deletion_pending = False
        return super().read_namespaced_pod(name, namespace)


def test_revival_waits_for_asynchronous_pod_deletion(endpoint_factory, notices):
    ep = endpoint_factory()
    fake_api = DeferredDeleteFakeCoreV1Api(deletions_remaining=1)
    install_real_controller(ep, fake_api)
    dispatch(ep, make_command_body())
    key = next(iter(ep._managed))
    settings = ep._config.kubernetes
    dispatch(ep, make_command_body(kwargs=make_start_kwargs(tag="cached")))
    pod_phase(
        fake_api,
        settings.namespace,
        key.pod_name(settings.name_prefix),
        "Succeeded",
        exit_code=0,
    )

    ep._poll_backend()

    assert key in ep._pending_revivals
    assert key in ep._cached_intents
    assert ep._managed == {}
    assert len(fake_api.names_for_op("create_pod")) == 1

    ep._poll_backend()

    assert ep._pending_revivals == {}
    assert key not in ep._cached_intents
    assert list(ep._managed) == [key]
    assert len(fake_api.names_for_op("create_pod")) == 2
    assert notices == []


def test_pending_revival_has_bounded_timeout(endpoint_factory, notices):
    ep = endpoint_factory()
    fake_api = DeferredDeleteFakeCoreV1Api(deletions_remaining=100)
    install_real_controller(ep, fake_api)
    dispatch(ep, make_command_body())
    key = next(iter(ep._managed))
    settings = ep._config.kubernetes
    dispatch(ep, make_command_body())
    pod_phase(
        fake_api,
        settings.namespace,
        key.pod_name(settings.name_prefix),
        "Succeeded",
        exit_code=0,
    )
    ep._poll_backend()
    assert key in ep._pending_revivals

    ep._pending_revivals[key].deadline = 0
    ep._reconcile_revivals()

    assert ep._pending_revivals == {}
    assert key not in ep._cached_intents
    assert ep._managed == {}
    assert len(fake_api.names_for_op("create_pod")) == 1
    assert len(notices) == 1
    assert "restart" in (notices[0][1] or "").lower()


def test_clean_exit_with_cached_intent_revives_once(endpoint_factory, notices):
    ep = endpoint_factory()
    fake_api = FakeCoreV1Api()
    install_real_controller(ep, fake_api)
    uep_uuid = str(uuid.UUID(int=777))
    dispatch(
        ep,
        make_command_body(kwargs=make_start_kwargs(uep_uuid=uep_uuid, tag="first")),
    )
    key = next(iter(ep._managed))
    settings = ep._config.kubernetes
    pod_name = key.pod_name(settings.name_prefix)
    secret_name = key.secret_name(settings.name_prefix)
    old_pod_rv = fake_api.pods[(settings.namespace, pod_name)]["metadata"][
        "resourceVersion"
    ]
    dispatch(
        ep,
        make_command_body(kwargs=make_start_kwargs(uep_uuid=uep_uuid, tag="second")),
    )
    assert key in ep._cached_intents

    pod_phase(
        fake_api,
        settings.namespace,
        pod_name,
        "Succeeded",
        exit_code=0,
        reason="Completed",
    )
    ep._poll_backend()

    assert (settings.namespace, pod_name) in fake_api.pods
    assert (settings.namespace, secret_name) in fake_api.secrets
    assert (
        fake_api.pods[(settings.namespace, pod_name)]["metadata"]["resourceVersion"]
        != old_pod_rv
    )
    assert list(ep._managed) == [key]
    assert key not in ep._cached_intents
    assert ep._ep_name_keys == {"alice-ep": key}

    # The revived instance has no new cached intent, so a second clean exit
    # is not revived (mirrors CoreEndpoint's one-shot cache behavior).
    pod_phase(
        fake_api,
        settings.namespace,
        pod_name,
        "Succeeded",
        exit_code=0,
        reason="Completed",
    )
    ep._poll_backend()
    assert (settings.namespace, pod_name) not in fake_api.pods
    assert (settings.namespace, secret_name) not in fake_api.secrets
    assert ep._managed == {}
    assert ep._ep_name_keys == {}


def test_clean_exit_without_cached_intent_does_not_revive(endpoint_factory, notices):
    ep = endpoint_factory()
    fake_api = FakeCoreV1Api()
    install_real_controller(ep, fake_api)
    dispatch(ep, make_command_body())
    key = next(iter(ep._managed))
    settings = ep._config.kubernetes
    pod_name = key.pod_name(settings.name_prefix)
    secret_name = key.secret_name(settings.name_prefix)
    pod_phase(
        fake_api,
        settings.namespace,
        pod_name,
        "Succeeded",
        exit_code=0,
        reason="Completed",
    )

    ep._poll_backend()

    assert (settings.namespace, pod_name) not in fake_api.pods
    assert (settings.namespace, secret_name) not in fake_api.secrets
    assert ep._managed == {}
    assert notices == []


@pytest.mark.parametrize(
    "phase,exit_code,reason",
    (
        ("Failed", 3, "Error"),
        ("Failed", None, "Error"),
    ),
)
def test_failed_exit_with_cached_intent_is_not_revived(
    endpoint_factory, notices, phase, exit_code, reason
):
    ep = endpoint_factory()
    fake_api = FakeCoreV1Api()
    install_real_controller(ep, fake_api)
    dispatch(ep, make_command_body())
    key = next(iter(ep._managed))
    settings = ep._config.kubernetes
    pod_name = key.pod_name(settings.name_prefix)
    secret_name = key.secret_name(settings.name_prefix)
    dispatch(ep, make_command_body(kwargs=make_start_kwargs(tag="rotate")))
    assert key in ep._cached_intents

    pod_phase(
        fake_api,
        settings.namespace,
        pod_name,
        phase,
        exit_code=exit_code,
        reason=reason,
    )
    ep._poll_backend()

    assert (settings.namespace, pod_name) not in fake_api.pods
    assert (settings.namespace, secret_name) not in fake_api.secrets
    assert ep._managed == {}
    assert ep._ep_name_keys == {}
    assert notices == []


def test_failed_phase_with_exit_code_zero_is_clean_and_revives(
    endpoint_factory, notices
):
    ep = endpoint_factory()
    fake_api = FakeCoreV1Api()
    install_real_controller(ep, fake_api)
    dispatch(ep, make_command_body())
    key = next(iter(ep._managed))
    settings = ep._config.kubernetes
    pod_name = key.pod_name(settings.name_prefix)
    dispatch(ep, make_command_body())
    assert key in ep._cached_intents

    pod_phase(
        fake_api,
        settings.namespace,
        pod_name,
        "Failed",
        exit_code=0,
        reason="Completed",
    )
    ep._poll_backend()

    assert (settings.namespace, pod_name) in fake_api.pods
    assert key in ep._managed
    assert key not in ep._cached_intents


def test_startup_timeout_is_failed_and_not_revived(endpoint_factory, notices):
    ep = endpoint_factory()
    fake_api = FakeCoreV1Api()
    now = [100.0]
    install_real_controller(ep, fake_api, clock=lambda: now[0])
    dispatch(ep, make_command_body())
    key = next(iter(ep._managed))
    settings = ep._config.kubernetes
    pod_name = key.pod_name(settings.name_prefix)
    secret_name = key.secret_name(settings.name_prefix)
    dispatch(ep, make_command_body())
    assert key in ep._cached_intents
    pod_phase(fake_api, settings.namespace, pod_name, "Pending")

    now[0] += settings.pod_start_timeout_s + 1
    ep._poll_backend()

    assert (settings.namespace, pod_name) not in fake_api.pods
    assert (settings.namespace, secret_name) not in fake_api.secrets
    assert ep._managed == {}
    assert ep._ep_name_keys == {}
    assert notices == []


def test_missing_pod_removes_binding_without_revival(endpoint_factory, notices):
    ep = endpoint_factory()
    fake_api = FakeCoreV1Api()
    install_real_controller(ep, fake_api)
    dispatch(ep, make_command_body())
    key = next(iter(ep._managed))
    settings = ep._config.kubernetes
    pod_name = key.pod_name(settings.name_prefix)
    secret_name = key.secret_name(settings.name_prefix)
    dispatch(ep, make_command_body())
    assert key in ep._cached_intents
    fake_api.pods.pop((settings.namespace, pod_name))

    ep._poll_backend()

    assert (settings.namespace, pod_name) not in fake_api.pods
    assert (settings.namespace, secret_name) not in fake_api.secrets
    assert ep._managed == {}
    assert ep._ep_name_keys == {}
    assert notices == []


def test_ownership_mismatch_leaves_foreign_resources_untouched(
    endpoint_factory, notices
):
    ep = endpoint_factory()
    fake_api = FakeCoreV1Api()
    install_real_controller(ep, fake_api)
    dispatch(ep, make_command_body())
    key = next(iter(ep._managed))
    settings = ep._config.kubernetes
    pod_name = key.pod_name(settings.name_prefix)
    secret_name = key.secret_name(settings.name_prefix)
    dispatch(ep, make_command_body())
    fake_api.pods[(settings.namespace, pod_name)]["metadata"]["labels"][
        "globus-compute.io/uid"
    ] = "99999"

    ep._poll_backend()

    assert (settings.namespace, pod_name) in fake_api.pods
    assert (settings.namespace, secret_name) in fake_api.secrets
    assert ep._managed == {}
    assert ep._ep_name_keys == {}
    assert key not in ep._cached_intents
    assert notices == []


def test_shutdown_suppresses_clean_exit_revival(endpoint_factory, notices):
    ep = endpoint_factory()
    fake_api = FakeCoreV1Api()
    install_real_controller(ep, fake_api)
    dispatch(ep, make_command_body())
    key = next(iter(ep._managed))
    settings = ep._config.kubernetes
    pod_name = key.pod_name(settings.name_prefix)
    dispatch(ep, make_command_body())
    assert key in ep._cached_intents
    pod_phase(
        fake_api,
        settings.namespace,
        pod_name,
        "Succeeded",
        exit_code=0,
        reason="Completed",
    )
    ep._time_to_stop = True

    ep._poll_backend()

    assert (settings.namespace, pod_name) not in fake_api.pods
    assert (settings.namespace, key.secret_name(settings.name_prefix)) not in (
        fake_api.secrets
    )
    assert ep._managed == {}
    assert notices == []


def test_revive_failure_sends_failure_notice(endpoint_factory, notices):
    ep = endpoint_factory()
    ep._controller.start_error = KubernetesAPIError("Kubernetes create Pod failed")
    ep._controller.fail_start_after = 1
    dispatch(ep, make_command_body())
    key = next(iter(ep._managed))
    dispatch(ep, make_command_body())
    assert key in ep._cached_intents
    amqp_creds = make_amqp_creds(str(uuid.UUID(int=777)))
    ep._controller.poll_events.append(
        [
            PodEvent(
                key=key,
                pod_name=key.pod_name(ep._config.kubernetes.name_prefix),
                secret_name=key.secret_name(ep._config.kubernetes.name_prefix),
                state=PodState.SUCCEEDED,
                exit_code=0,
                reason="Completed",
            )
        ]
    )

    ep._poll_backend()

    assert ep._managed == {}
    assert ep._ep_name_keys == {}
    assert len(ep._controller.start_calls) == 2
    assert len(notices) == 1
    assert notices[0][0] == amqp_creds
    assert "restart" in (notices[0][1] or "").lower()


def test_terminal_event_for_unmanaged_owned_pod_is_cleaned_up(
    endpoint_factory, notices
):
    ep = endpoint_factory()
    key = ResourceKey(
        parent_endpoint_id=ep._endpoint_uuid_str,
        globus_identity=IDENTITY_A,
        uid=POD_UID_A,
        gid=POD_GID_A,
        endpoint_uuid=str(uuid.UUID(int=777)),
        ep_name="orphan",
    )
    event = PodEvent(
        key=key,
        pod_name=key.pod_name(ep._config.kubernetes.name_prefix),
        secret_name=key.secret_name(ep._config.kubernetes.name_prefix),
        state=PodState.SUCCEEDED,
        exit_code=0,
    )
    ep._handle_pod_event(event)
    assert ep._controller.stop_calls == [(key, True)]

    ep._controller.stop_calls.clear()
    event = PodEvent(
        key=key,
        pod_name=event.pod_name,
        secret_name=event.secret_name,
        state=PodState.SUCCEEDED,
        exit_code=0,
        owned=False,
    )
    ep._handle_pod_event(event)
    assert ep._controller.stop_calls == []


def test_request_shutdown_sets_stop_flag(endpoint_factory):
    ep = endpoint_factory()
    assert ep._time_to_stop is False
    ep.request_shutdown()
    assert ep._time_to_stop is True
    ep.request_shutdown(15, None)
    assert ep._time_to_stop is True


def test_send_heartbeat_publishes_status_and_dead_publisher_fails(
    endpoint_factory,
):
    ep = endpoint_factory()
    ep._heartbeat_publisher.start()
    future = ep.send_heartbeat()
    assert future.result(timeout=1) is None
    assert len(ep._heartbeat_publisher.messages) == 1
    message = unpack(ep._heartbeat_publisher.messages[0])
    assert str(message.endpoint_id) == ep._endpoint_uuid_str
    assert message.global_state["heartbeat_period"] == ep._heartbeat_period

    ep.send_heartbeat(shutting_down=True)
    message = unpack(ep._heartbeat_publisher.messages[-1])
    assert message.global_state["heartbeat_period"] == 0

    ep._heartbeat_publisher.alive = False
    dead_future = ep.send_heartbeat()
    with pytest.raises(RuntimeWarning):
        dead_future.result(timeout=1)


def test_start_event_loop_cleanup_deletes_resources_and_stops_threads(
    endpoint_factory, notices, reset_signals
):
    ep = endpoint_factory()
    fake_api = FakeCoreV1Api()
    install_real_controller(ep, fake_api)
    dispatch(ep, make_command_body())
    key = next(iter(ep._managed))
    dispatch(ep, make_command_body())
    assert key in ep._cached_intents

    def _stop_soon():
        ep.request_shutdown()

    ep._event_loop = _stop_soon
    ep.start()

    settings = ep._config.kubernetes
    assert ep._command.started
    assert ep._heartbeat_publisher.started
    assert ep._heartbeat_publisher.stopped
    assert ep._command_stop_event.is_set()
    assert (settings.namespace, key.pod_name(settings.name_prefix)) not in fake_api.pods
    assert (settings.namespace, key.secret_name(settings.name_prefix)) not in (
        fake_api.secrets
    )
    assert ep._managed == {}
    assert ep._ep_name_keys == {}
    assert ep._ep_name_identities == {}
    assert ep._cached_intents == {}
    messages = [unpack(m) for m in ep._heartbeat_publisher.messages]
    assert any(m.global_state.get("heartbeat_period") == 0 for m in messages)


def test_cross_identity_endpoint_name_reuse_rejected_after_exit(
    endpoint_factory, notices, caplog
):
    ep = endpoint_factory()
    dispatch(ep, make_command_body())
    key = next(iter(ep._managed))
    settings = ep._config.kubernetes
    ep._handle_pod_event(
        PodEvent(
            key=key,
            pod_name=key.pod_name(settings.name_prefix),
            secret_name=key.secret_name(settings.name_prefix),
            state=PodState.SUCCEEDED,
            exit_code=0,
        )
    )
    assert ep._managed == {}

    second_body = make_command_body(
        identity_set=[{"sub": IDENTITY_B}],
        effective_identity=IDENTITY_B,
    )
    with caplog.at_level("ERROR"):
        dispatch(ep, second_body)

    assert len(ep._controller.start_calls) == 1
    assert ep._managed == {}
    assert len(notices) == 1
    assert "already bound" in caplog.text


def test_same_identity_endpoint_name_reuse_after_exit_allowed(
    endpoint_factory, notices
):
    ep = endpoint_factory()
    uep_uuid_1 = str(uuid.UUID(int=777))
    uep_uuid_2 = str(uuid.UUID(int=778))
    dispatch(ep, make_command_body(kwargs=make_start_kwargs(uep_uuid=uep_uuid_1)))
    first_key = next(iter(ep._managed))
    settings = ep._config.kubernetes
    ep._handle_pod_event(
        PodEvent(
            key=first_key,
            pod_name=first_key.pod_name(settings.name_prefix),
            secret_name=first_key.secret_name(settings.name_prefix),
            state=PodState.SUCCEEDED,
            exit_code=0,
        )
    )

    dispatch(ep, make_command_body(kwargs=make_start_kwargs(uep_uuid=uep_uuid_2)))

    assert len(ep._controller.start_calls) == 2
    assert len(ep._managed) == 1
    assert next(iter(ep._managed)).endpoint_uuid == uep_uuid_2
    assert ep._ep_name_identities == {"alice-ep": IDENTITY_A}
    assert notices == []


def test_foreign_clean_exit_event_does_not_revive(endpoint_factory, notices):
    ep = endpoint_factory()
    dispatch(ep, make_command_body())
    key = next(iter(ep._managed))
    dispatch(ep, make_command_body(kwargs=make_start_kwargs(tag="cached")))
    assert key in ep._cached_intents
    settings = ep._config.kubernetes

    ep._handle_pod_event(
        PodEvent(
            key=key,
            pod_name=key.pod_name(settings.name_prefix),
            secret_name=key.secret_name(settings.name_prefix),
            state=PodState.SUCCEEDED,
            exit_code=0,
            owned=False,
        )
    )

    assert len(ep._controller.start_calls) == 1
    assert ep._managed == {}
    assert key not in ep._cached_intents
    assert notices == []


def test_command_processing_does_not_log_amqp_credentials(
    endpoint_factory, notices, caplog
):
    ep = endpoint_factory()
    secret_password = "sup3r-secret-amqp-password"
    secret_token = "token-secret-value"
    uep_uuid = str(uuid.UUID(int=777))
    creds = make_amqp_creds(uep_uuid, tag="secret")
    creds["heartbeat_queue_info"]["connection_url"] = (
        f"amqp://user:{secret_password}@example.invalid:443"
    )
    creds["secret_token"] = secret_token
    kwargs = make_start_kwargs(uep_uuid=uep_uuid, amqp_creds=creds)
    caplog.clear()

    with caplog.at_level("DEBUG"):
        dispatch(ep, make_command_body(kwargs=kwargs))
        bad_kwargs = make_start_kwargs(uep_uuid=uep_uuid, amqp_creds=creds)
        bad_kwargs["user_opts"] = {"mapped_identity": {"uid": 0}}
        dispatch(ep, make_command_body(kwargs=bad_kwargs))

    assert secret_password not in caplog.text
    assert secret_token not in caplog.text
    assert len(notices) == 1


def test_unexpected_identity_mapper_error_sends_notice(
    endpoint_factory, notices, monkeypatch
):
    ep = endpoint_factory()

    def _boom(_identity_set):
        raise RuntimeError("mapper exploded")

    monkeypatch.setattr(ep._identity_mapper, "map_identities", _boom)
    body = make_command_body()
    dispatch(ep, body)

    assert ep._controller.start_calls == []
    assert len(notices) == 1
    assert notices[0][0] == body["kwargs"]["amqp_creds"]
    assert "Unhandled error" in (notices[0][1] or "")


def test_shutdown_tolerates_controller_stop_errors(
    endpoint_factory, notices, reset_signals
):
    ep = endpoint_factory()
    dispatch(ep, make_command_body())
    ep._controller.stop_error = RuntimeError("delete failed")
    ep._event_loop = lambda: ep.request_shutdown()

    ep.start()

    assert ep._managed == {}
    assert ep._ep_name_keys == {}
    assert ep._ep_name_identities == {}
    assert ep._controller.delete_all_calls == [True]
    assert ep._heartbeat_publisher.stopped


def test_image_pull_secrets_are_applied_only_from_admin_settings(
    endpoint_factory, notices
):
    ep = endpoint_factory(
        kubernetes={"image_pull_secrets": ["spin-pull-a", "spin-pull-b"]}
    )
    fake_api = FakeCoreV1Api()
    install_real_controller(ep, fake_api)
    kwargs = make_start_kwargs(
        user_opts={"image_pull_secrets": ["user-forged"]},
        tag="pull",
    )
    dispatch(ep, make_command_body(kwargs=kwargs))
    key = next(iter(ep._managed))
    settings = ep._config.kubernetes
    pod = fake_api.pods[(settings.namespace, key.pod_name(settings.name_prefix))]
    assert pod["spec"]["imagePullSecrets"] == [
        {"name": "spin-pull-a"},
        {"name": "spin-pull-b"},
    ]
    assert "user-forged" not in json.dumps(pod)
