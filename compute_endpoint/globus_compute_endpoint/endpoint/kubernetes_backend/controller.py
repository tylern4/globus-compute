from __future__ import annotations

import logging
import time
import typing as t
import uuid
from dataclasses import dataclass

from .bootstrap import SECRET_MOUNT_PATH
from .config import KubernetesSettings
from .pod import (
    BOOTSTRAP_SECRET_MODE,
    BOOTSTRAP_VOLUME_NAME,
    CONTAINER_NAME,
    HOME_VOLUME_NAME,
    TMP_VOLUME_NAME,
    WORK_VOLUME_NAME,
    build_pod_manifest,
    build_secret_manifest,
    pod_command,
    pod_environment,
    pod_identity_matches,
    secret_identity_matches,
)
from .records import (
    KubernetesAPIError,
    KubernetesBackendError,
    KubernetesOwnershipError,
    KubernetesResourceConflict,
    KubernetesStartRequest,
    KubernetesUnavailable,
    PodEvent,
    PodStartResult,
    PodState,
    ResourceKey,
)

log = logging.getLogger(__name__)


def _get(obj: t.Any, name: str) -> t.Any:
    if isinstance(obj, dict):
        return obj.get(name)
    return getattr(obj, name, None)


def _get_any(obj: t.Any, *names: str) -> t.Any:
    """Read the first matching key/attribute across API camel and Python snake case."""
    if obj is None:
        return None
    if isinstance(obj, dict):
        for name in names:
            if name in obj:
                return obj[name]
        return None
    for name in names:
        if hasattr(obj, name):
            return getattr(obj, name)
    return None


def _env_matches(actual: t.Any, expected: list[dict]) -> bool:
    if not isinstance(actual, list) or len(actual) != len(expected):
        return False
    for got, want in zip(actual, expected):
        if _get_any(got, "name") != want["name"]:
            return False
        if _get_any(got, "value") != want["value"]:
            return False
        if _get_any(got, "valueFrom", "value_from") is not None:
            return False
    return True


def _resource_version(resource: t.Any) -> t.Any:
    metadata = _get(resource, "metadata")
    return _get_any(metadata, "resourceVersion", "resource_version")


def _status_code(exc: BaseException) -> int | None:
    status = getattr(exc, "status", None)
    if isinstance(status, int):
        return status
    code = getattr(exc, "code", None)
    if isinstance(code, int):
        return code
    return None


def _is_not_found(exc: BaseException) -> bool:
    return _status_code(exc) == 404


def _is_conflict(exc: BaseException) -> bool:
    return _status_code(exc) == 409


@dataclass
class _ManagedInfo:
    key: ResourceKey
    pod_name: str
    secret_name: str
    created_at: float
    supplemental_groups: tuple[int, ...] = ()
    state: PodState = PodState.PENDING


class KubernetesPodController:
    """Synchronous, single-replica controller for direct Pod/Secret management.

    The parent endpoint owns AMQP and identity validation.  This class owns every
    Kubernetes API interaction and every Pod/Secret field.  It intentionally does
    not adopt resources created by an earlier controller process: deterministic
    names plus strict label/spec checks make collisions visible instead of
    silently trusting them.
    """

    def __init__(
        self,
        settings: KubernetesSettings,
        parent_endpoint_id: str,
        *,
        core_api: t.Any | None = None,
        clock: t.Callable[[], float] = time.monotonic,
    ):
        self.settings = settings
        try:
            self.parent_endpoint_id = str(uuid.UUID(str(parent_endpoint_id)))
        except (ValueError, AttributeError, TypeError) as e:
            raise ValueError("parent_endpoint_id must be a UUID") from e
        self._clock = clock
        self._managed: dict[ResourceKey, _ManagedInfo] = {}
        if core_api is not None:
            self._core_api = core_api
            return

        try:
            from kubernetes import client as k8s_client
            from kubernetes import config as k8s_config
        except ImportError as e:
            raise KubernetesUnavailable(
                "The optional 'kubernetes' package is required for the Kubernetes"
                " endpoint manager.  Install the 'kubernetes' extra."
            ) from e

        try:
            if self.settings.kubeconfig_path:
                k8s_config.load_kube_config(
                    config_file=self.settings.kubeconfig_path,
                    context=self.settings.kube_context,
                )
            else:
                k8s_config.load_incluster_config()
            self._core_api = k8s_client.CoreV1Api()
        except Exception as e:
            raise KubernetesUnavailable(
                f"Unable to configure the Kubernetes client ({type(e).__name__})"
            ) from e

    # -- public lifecycle ----------------------------------------------

    def start(self, request: KubernetesStartRequest) -> PodStartResult:
        """Create or refresh the Secret and create the Pod."""
        if request.key in self._managed:
            return self.update(request)

        key = request.key
        supplemental_groups = request.identity.poduser.supplemental_groups
        pod_name = key.pod_name(self.settings.name_prefix)
        secret_name = key.secret_name(self.settings.name_prefix)

        # Check for an orphan before touching the Secret.  A prototype
        # controller does not adopt resources from a prior controller process.
        existing_pod = self._read_pod(key)
        if existing_pod is not None:
            if not self._pod_is_owned(existing_pod, key, supplemental_groups):
                raise KubernetesOwnershipError(
                    "Existing Pod does not match the managed binding"
                )
            raise KubernetesResourceConflict(
                "A managed Pod already exists but was not created by this"
                " controller instance; refusing seamless adoption"
            )

        secret_manifest = build_secret_manifest(request, self.settings)
        pod_manifest = build_pod_manifest(request, self.settings)
        secret_created = self._create_secret(secret_manifest, key)

        try:
            self._create_pod(pod_manifest, key, supplemental_groups)
        except Exception:
            # Do not leave a credential Secret behind when this call created it
            # and the Pod could not be created.  Best-effort cleanup; the
            # original error is what matters.
            if secret_created:
                try:
                    self._delete_secret(key, tolerate_errors=True)
                except Exception:  # pragma: no cover - defensive
                    log.debug("Unable to clean up Secret after Pod creation failure")
            raise

        info = _ManagedInfo(
            key=key,
            pod_name=pod_name,
            secret_name=secret_name,
            created_at=self._clock(),
            supplemental_groups=supplemental_groups,
        )
        self._managed[key] = info
        log.info("Created Kubernetes user endpoint Pod %s", pod_name)
        return PodStartResult(
            key=key,
            pod_name=pod_name,
            secret_name=secret_name,
            state=PodState.PENDING,
            created=True,
            updated=secret_created is False,
        )

    def update(self, request: KubernetesStartRequest) -> PodStartResult:
        """Refresh credentials for an existing binding without recreating a Pod."""
        key = request.key
        info = self._managed.get(key)
        if info is None:
            return self.start(request)

        supplemental_groups = request.identity.poduser.supplemental_groups
        pod = self._read_pod(key)
        if pod is not None:
            # Verify the Pod before touching its Secret: a duplicate start must
            # never rotate credentials for a foreign or tampered Pod.
            self._verify_pod(pod, key, supplemental_groups)

        # Build both manifests before any write so a construction failure can
        # never leave a newly created or rotated Secret orphaned.
        secret_manifest = build_secret_manifest(request, self.settings)
        pod_manifest = (
            build_pod_manifest(request, self.settings) if pod is None else None
        )
        secret_created = self._replace_or_create_secret(secret_manifest, key)

        if pod is None:
            # An explicit duplicate start is allowed to recreate a missing Pod.
            # This is not automatic failed-exit revival.
            assert pod_manifest is not None
            try:
                self._create_pod(pod_manifest, key, supplemental_groups)
            except Exception:
                if secret_created:
                    try:
                        self._delete_secret(key, tolerate_errors=True)
                    except Exception:  # pragma: no cover - defensive
                        log.debug(
                            "Unable to clean up Secret after Pod creation failure"
                        )
                raise
            info.state = PodState.PENDING
            info.created_at = self._clock()
            info.supplemental_groups = supplemental_groups
            log.info("Recreated missing Kubernetes user endpoint Pod %s", info.pod_name)
            return PodStartResult(
                key=key,
                pod_name=info.pod_name,
                secret_name=info.secret_name,
                state=PodState.PENDING,
                created=True,
                updated=True,
            )

        state = self._pod_state(pod)
        info.state = state
        log.info(
            "Refreshed credentials for Kubernetes user endpoint Pod %s",
            info.pod_name,
        )
        return PodStartResult(
            key=key,
            pod_name=info.pod_name,
            secret_name=info.secret_name,
            state=state,
            created=False,
            updated=True,
        )

    def poll(self) -> list[PodEvent]:
        """Return state changes for every managed Pod.

        Terminal events are returned once.  The caller remains responsible for
        calling :meth:`stop` to delete the resources and for deciding whether a
        clean exit should be revived.
        """
        if not self._managed:
            return []
        events: list[PodEvent] = []
        for key, info in list(self._managed.items()):
            try:
                pod = self._read_pod(key)
            except KubernetesBackendError as e:
                events.append(
                    PodEvent(
                        key=key,
                        pod_name=info.pod_name,
                        secret_name=info.secret_name,
                        state=PodState.UNKNOWN,
                        reason="APIError",
                        message=str(e),
                    )
                )
                continue

            if pod is None:
                self._managed.pop(key, None)
                events.append(
                    PodEvent(
                        key=key,
                        pod_name=info.pod_name,
                        secret_name=info.secret_name,
                        state=PodState.MISSING,
                        reason="NotFound",
                    )
                )
                continue

            if not self._pod_is_owned(pod, key, info.supplemental_groups):
                self._managed.pop(key, None)
                events.append(
                    PodEvent(
                        key=key,
                        pod_name=info.pod_name,
                        secret_name=info.secret_name,
                        state=PodState.FAILED,
                        reason="OwnershipMismatch",
                        message="Existing Pod does not match the managed binding",
                        owned=False,
                    )
                )
                continue

            state = self._pod_state(pod)
            info.state = state

            if state == PodState.PENDING:
                elapsed = self._clock() - info.created_at
                if elapsed > self.settings.pod_start_timeout_s:
                    self._managed.pop(key, None)
                    events.append(
                        PodEvent(
                            key=key,
                            pod_name=info.pod_name,
                            secret_name=info.secret_name,
                            state=PodState.FAILED,
                            reason="StartupTimeout",
                            message="Pod did not leave Pending within the timeout",
                        )
                    )
                    continue

            if state in (PodState.SUCCEEDED, PodState.FAILED):
                self._managed.pop(key, None)
                exit_code, reason, message = self._termination_details(pod)
                events.append(
                    PodEvent(
                        key=key,
                        pod_name=info.pod_name,
                        secret_name=info.secret_name,
                        state=state,
                        exit_code=exit_code,
                        reason=reason,
                        message=message,
                    )
                )
                continue

            events.append(
                PodEvent(
                    key=key,
                    pod_name=info.pod_name,
                    secret_name=info.secret_name,
                    state=state,
                )
            )
        return events

    def stop(self, key: ResourceKey, *, tolerate_errors: bool = False) -> None:
        """Delete the managed Pod and Secret, tolerating NotFound."""
        info = self._managed.get(key)
        supplemental_groups = info.supplemental_groups if info is not None else None
        errors: list[Exception] = []
        try:
            self._delete_pod(key, supplemental_groups)
        except Exception as e:
            if not tolerate_errors:
                raise
            errors.append(e)
            log.warning(
                "Unable to delete Kubernetes Pod %s (%s)",
                key.pod_name(self.settings.name_prefix),
                type(e).__name__,
            )
        try:
            self._delete_secret(key)
        except Exception as e:
            if not tolerate_errors:
                raise
            errors.append(e)
            log.warning(
                "Unable to delete Kubernetes Secret %s (%s)",
                key.secret_name(self.settings.name_prefix),
                type(e).__name__,
            )
        self._managed.pop(key, None)
        if errors and not tolerate_errors:  # pragma: no cover - defensive
            raise errors[0]

    def delete_all(self, *, tolerate_errors: bool = True) -> None:
        """Delete every Pod/Secret this controller instance knows about."""
        for key in list(self._managed):
            try:
                self.stop(key, tolerate_errors=tolerate_errors)
            except Exception as e:
                if not tolerate_errors:
                    raise
                log.warning(
                    "Unable to delete Kubernetes resources for %s (%s)",
                    key.ep_name,
                    type(e).__name__,
                )

    def managed_keys(self) -> tuple[ResourceKey, ...]:
        return tuple(self._managed)

    # -- Secret helpers -------------------------------------------------

    def _create_secret(self, manifest: dict, key: ResourceKey) -> bool:
        api = self._core_api
        try:
            api.create_namespaced_secret(
                namespace=self.settings.namespace,
                body=manifest,
            )
            return True
        except Exception as e:
            if not _is_conflict(e):
                raise self._api_error("create Secret", e) from e
            existing = self._read_secret(key)
            if existing is None:
                raise self._api_error("create Secret (conflict)", e) from e
            self._verify_secret(existing, key)
            self._replace_secret(manifest, key, existing)
            return False

    def _replace_or_create_secret(self, manifest: dict, key: ResourceKey) -> bool:
        existing = self._read_secret(key)
        if existing is None:
            return self._create_secret(manifest, key)
        self._verify_secret(existing, key)
        self._replace_secret(manifest, key, existing)
        return False

    def _replace_secret(
        self, manifest: dict, key: ResourceKey, existing: t.Any
    ) -> None:
        api = self._core_api
        body = dict(manifest)
        metadata = dict(body.get("metadata") or {})
        resource_version = _resource_version(existing)
        if resource_version:
            metadata["resourceVersion"] = resource_version
        body["metadata"] = metadata

        last_exc: Exception | None = None
        for attempt in range(2):
            try:
                api.replace_namespaced_secret(
                    name=key.secret_name(self.settings.name_prefix),
                    namespace=self.settings.namespace,
                    body=body,
                )
                return
            except Exception as e:
                last_exc = e
                if not _is_conflict(e) or attempt:
                    break
                # A resourceVersion race: re-read and try once more.
                existing = self._read_secret(key)
                if existing is None:
                    break
                self._verify_secret(existing, key)
                resource_version = _resource_version(existing)
                if resource_version:
                    body["metadata"]["resourceVersion"] = resource_version
        assert last_exc is not None
        raise self._api_error("replace Secret", last_exc) from last_exc

    def _read_secret(self, key: ResourceKey) -> t.Any | None:
        api = self._core_api
        try:
            return api.read_namespaced_secret(
                name=key.secret_name(self.settings.name_prefix),
                namespace=self.settings.namespace,
            )
        except Exception as e:
            if _is_not_found(e):
                return None
            raise self._api_error("read Secret", e) from e

    def _verify_secret(self, secret: t.Any, key: ResourceKey) -> None:
        if not secret_identity_matches(secret, key, self.settings):
            raise KubernetesOwnershipError(
                "Existing Secret does not match the managed binding"
            )
        secret_type = _get(secret, "type")
        if secret_type not in (None, "Opaque"):
            raise KubernetesOwnershipError("Existing Secret has an unexpected type")

    def _delete_secret(
        self, key: ResourceKey, *, tolerate_errors: bool = False
    ) -> None:
        api = self._core_api
        name = key.secret_name(self.settings.name_prefix)
        try:
            existing = self._read_secret(key)
            if existing is None:
                return
            self._verify_secret(existing, key)
            api.delete_namespaced_secret(name=name, namespace=self.settings.namespace)
        except KubernetesBackendError as e:
            if tolerate_errors:
                log.debug("Unable to delete Secret %s (%s)", name, type(e).__name__)
                return
            raise
        except Exception as e:
            if _is_not_found(e):
                return
            wrapped = self._api_error("delete Secret", e)
            if tolerate_errors:
                log.debug(
                    "Unable to delete Secret %s (%s)", name, type(wrapped).__name__
                )
                return
            raise wrapped from e

    # -- Pod helpers ----------------------------------------------------

    def _create_pod(
        self,
        manifest: dict,
        key: ResourceKey,
        supplemental_groups: tuple[int, ...],
    ) -> None:
        api = self._core_api
        try:
            api.create_namespaced_pod(
                namespace=self.settings.namespace,
                body=manifest,
            )
        except Exception as e:
            if not _is_conflict(e):
                raise self._api_error("create Pod", e) from e
            existing = self._read_pod(key)
            if existing is None:
                raise self._api_error("create Pod (conflict)", e) from e
            if not self._pod_is_owned(existing, key, supplemental_groups):
                raise KubernetesOwnershipError(
                    "Existing Pod does not match the managed binding"
                ) from e
            # Prototype policy: no seamless adoption of a Pod from a previous
            # controller process.  A duplicate start in this process uses
            # update(), so reaching this path means an orphan or a race.
            raise KubernetesResourceConflict(
                "A managed Pod already exists but was not created by this"
                " controller instance; refusing seamless adoption"
            ) from e

    def _read_pod(self, key: ResourceKey) -> t.Any | None:
        api = self._core_api
        try:
            return api.read_namespaced_pod(
                name=key.pod_name(self.settings.name_prefix),
                namespace=self.settings.namespace,
            )
        except Exception as e:
            if _is_not_found(e):
                return None
            raise self._api_error("read Pod", e) from e

    def _pod_is_owned(
        self,
        pod: t.Any,
        key: ResourceKey,
        supplemental_groups: tuple[int, ...] | None = None,
    ) -> bool:
        if not pod_identity_matches(pod, key, self.settings):
            return False

        metadata = _get(pod, "metadata")
        if _get_any(metadata, "name") != key.pod_name(self.settings.name_prefix):
            return False
        if _get_any(metadata, "namespace") != self.settings.namespace:
            return False

        spec = _get(pod, "spec")
        if spec is None:
            return False
        if _get_any(spec, "restartPolicy", "restart_policy") != "Never":
            return False
        actual_pull_secrets = (
            _get_any(spec, "imagePullSecrets", "image_pull_secrets") or []
        )
        pull_secret_names: list[str] = []
        for ref in actual_pull_secrets:
            name = _get_any(ref, "name")
            if not isinstance(name, str):
                return False
            pull_secret_names.append(name)
        if pull_secret_names != list(self.settings.image_pull_secrets):
            return False
        for camel, snake in (
            ("automountServiceAccountToken", "automount_service_account_token"),
            ("enableServiceLinks", "enable_service_links"),
            ("shareProcessNamespace", "share_process_namespace"),
        ):
            if _get_any(spec, camel, snake) is not False:
                return False
        for camel, snake in (
            ("hostNetwork", "host_network"),
            ("hostPID", "host_pid"),
            ("hostIPC", "host_ipc"),
        ):
            if _get_any(spec, camel, snake) is True:
                return False
        for camel, snake in (
            ("serviceAccountName", "service_account_name"),
            ("serviceAccount", "service_account"),
        ):
            account = _get_any(spec, camel, snake)
            if account not in (None, "", "default"):
                return False

        pod_security = _get_any(spec, "securityContext", "security_context")
        if pod_security is None:
            return False
        if _get_any(pod_security, "runAsUser", "run_as_user") != key.uid:
            return False
        if _get_any(pod_security, "runAsGroup", "run_as_group") != key.gid:
            return False
        if _get_any(pod_security, "runAsNonRoot", "run_as_non_root") is not True:
            return False
        if _get_any(pod_security, "fsGroup", "fs_group") != key.gid:
            return False
        if supplemental_groups is not None:
            actual_groups = (
                _get_any(pod_security, "supplementalGroups", "supplemental_groups")
                or []
            )
            if list(actual_groups) != list(supplemental_groups):
                return False
        pod_seccomp = _get_any(pod_security, "seccompProfile", "seccomp_profile")
        if _get_any(pod_seccomp, "type") != "RuntimeDefault":
            return False

        containers = _get_any(spec, "containers", "containers") or []
        if len(containers) != 1:
            return False
        container = containers[0]
        if _get_any(container, "name") != CONTAINER_NAME:
            return False
        if _get_any(container, "image") != self.settings.image:
            return False
        if (
            _get_any(container, "imagePullPolicy", "image_pull_policy")
            != self.settings.image_pull_policy
        ):
            return False
        if list(_get_any(container, "command") or []) != pod_command(key.ep_name):
            return False
        if _get_any(container, "args") not in (None, []):
            return False
        if _get_any(container, "workingDir", "working_dir") != self.settings.work_path:
            return False
        if not _env_matches(
            _get_any(container, "env"), pod_environment(key, self.settings)
        ):
            return False
        if _get_any(container, "envFrom", "env_from") not in (None, []):
            return False
        if _get_any(container, "ports") not in (None, []):
            return False
        container_security = _get_any(container, "securityContext", "security_context")
        if container_security is None:
            return False
        if _get_any(container_security, "runAsUser", "run_as_user") != key.uid:
            return False
        if _get_any(container_security, "runAsGroup", "run_as_group") != key.gid:
            return False
        if _get_any(container_security, "runAsNonRoot", "run_as_non_root") is not True:
            return False
        if (
            _get_any(
                container_security,
                "allowPrivilegeEscalation",
                "allow_privilege_escalation",
            )
            is not False
        ):
            return False
        if (
            _get_any(
                container_security,
                "readOnlyRootFilesystem",
                "read_only_root_filesystem",
            )
            is not True
        ):
            return False
        if _get_any(container_security, "privileged", "privileged") is True:
            return False
        container_seccomp = _get_any(
            container_security, "seccompProfile", "seccomp_profile"
        )
        if _get_any(container_seccomp, "type") != "RuntimeDefault":
            return False
        capabilities = _get_any(container_security, "capabilities", "capabilities")
        if capabilities is None:
            return False
        if _get_any(capabilities, "add") not in (None, []):
            return False
        drop = _get_any(capabilities, "drop", "drop") or []
        if list(drop) != ["ALL"]:
            return False

        volumes = _get_any(spec, "volumes", "volumes") or []
        volumes_by_name: dict[str, t.Any] = {}
        for volume in volumes:
            name = _get_any(volume, "name")
            if not isinstance(name, str) or name in volumes_by_name:
                return False
            if _get_any(volume, "hostPath", "host_path") is not None:
                return False
            volumes_by_name[name] = volume
        if set(volumes_by_name) != {
            BOOTSTRAP_VOLUME_NAME,
            HOME_VOLUME_NAME,
            WORK_VOLUME_NAME,
            TMP_VOLUME_NAME,
        }:
            return False
        bootstrap_volume = volumes_by_name[BOOTSTRAP_VOLUME_NAME]
        bootstrap_source = _get_any(bootstrap_volume, "secret")
        if bootstrap_source is None:
            return False
        if _get_any(bootstrap_source, "secretName", "secret_name") != key.secret_name(
            self.settings.name_prefix
        ):
            return False
        if (
            _get_any(bootstrap_source, "defaultMode", "default_mode")
            != BOOTSTRAP_SECRET_MODE
        ):
            return False
        if _get_any(bootstrap_source, "optional") is not False:
            return False
        for name in (HOME_VOLUME_NAME, WORK_VOLUME_NAME, TMP_VOLUME_NAME):
            volume = volumes_by_name[name]
            if _get_any(volume, "emptyDir", "empty_dir") is None:
                return False
            if _get_any(volume, "secret") is not None:
                return False

        volume_mounts = _get_any(container, "volumeMounts", "volume_mounts") or []
        mounts_by_name: dict[str, t.Any] = {}
        for mount in volume_mounts:
            name = _get_any(mount, "name")
            if not isinstance(name, str) or name in mounts_by_name:
                return False
            if _get_any(mount, "subPath", "sub_path") not in (None, ""):
                return False
            if _get_any(mount, "subPathExpr", "sub_path_expr") not in (None, ""):
                return False
            mounts_by_name[name] = mount
        if set(mounts_by_name) != {
            BOOTSTRAP_VOLUME_NAME,
            HOME_VOLUME_NAME,
            WORK_VOLUME_NAME,
            TMP_VOLUME_NAME,
        }:
            return False
        bootstrap_mount = mounts_by_name[BOOTSTRAP_VOLUME_NAME]
        if _get_any(bootstrap_mount, "mountPath", "mount_path") != SECRET_MOUNT_PATH:
            return False
        if _get_any(bootstrap_mount, "readOnly", "read_only") is not True:
            return False
        expected_mounts = {
            HOME_VOLUME_NAME: self.settings.home_path,
            WORK_VOLUME_NAME: self.settings.work_path,
            TMP_VOLUME_NAME: self.settings.tmp_path,
        }
        for name, expected_path in expected_mounts.items():
            mount = mounts_by_name[name]
            if _get_any(mount, "mountPath", "mount_path") != expected_path:
                return False
            if _get_any(mount, "readOnly", "read_only") is True:
                return False
        return True

    def _verify_pod(
        self,
        pod: t.Any,
        key: ResourceKey,
        supplemental_groups: tuple[int, ...] | None = None,
    ) -> None:
        if not self._pod_is_owned(pod, key, supplemental_groups):
            raise KubernetesOwnershipError(
                "Existing Pod does not match the managed binding"
            )

    def _delete_pod(
        self,
        key: ResourceKey,
        supplemental_groups: tuple[int, ...] | None = None,
    ) -> None:
        api = self._core_api
        name = key.pod_name(self.settings.name_prefix)
        try:
            existing = self._read_pod(key)
            if existing is None:
                return
            self._verify_pod(existing, key, supplemental_groups)
            api.delete_namespaced_pod(
                name=name,
                namespace=self.settings.namespace,
                grace_period_seconds=self.settings.pod_delete_grace_period_s,
                propagation_policy="Background",
            )
        except KubernetesBackendError:
            raise
        except Exception as e:
            if _is_not_found(e):
                return
            raise self._api_error("delete Pod", e) from e

    # -- status helpers -------------------------------------------------

    def _pod_state(self, pod: t.Any) -> PodState:
        metadata = _get(pod, "metadata")
        if _get_any(metadata, "deletionTimestamp", "deletion_timestamp") is not None:
            return PodState.DELETING
        status = _get(pod, "status")
        phase = _get(status, "phase")
        if not isinstance(phase, str):
            return PodState.UNKNOWN
        try:
            return PodState(phase)
        except ValueError:
            return PodState.UNKNOWN

    def _termination_details(
        self, pod: t.Any
    ) -> tuple[int | None, str | None, str | None]:
        status = _get(pod, "status")
        statuses = _get(status, "containerStatuses")
        if statuses is None:
            statuses = _get_any(status, "containerStatuses", "container_statuses") or []
        if not statuses:
            return None, None, None
        container_status = statuses[0]
        state = _get(container_status, "state")
        terminated = _get(state, "terminated")
        if terminated is None:
            last_state = _get(container_status, "lastState")
            terminated = _get(last_state, "terminated")
        if terminated is None:
            return None, _get(container_status, "reason"), None
        exit_code = _get_any(terminated, "exitCode", "exit_code")
        reason = _get_any(terminated, "reason", "reason")
        message = _get_any(terminated, "message", "message")
        if isinstance(exit_code, bool) or not isinstance(exit_code, int):
            exit_code = None
        return exit_code, reason, message

    def _api_error(self, operation: str, exc: Exception) -> KubernetesAPIError:
        status = _status_code(exc)
        suffix = f" [HTTP {status}]" if status is not None else ""
        return KubernetesAPIError(
            f"Kubernetes {operation} failed ({type(exc).__name__}){suffix}"
        )
