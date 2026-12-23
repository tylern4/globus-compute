from __future__ import annotations

import logging
import time
import typing as t

from kubernetes import client as k8s_client
from kubernetes import config as k8s_config

from .config import KubernetesSettings
from .pod import build_pod_manifest, build_secret_manifest
from .records import (
    KubernetesBackendError,
    KubernetesResourceConflict,
    KubernetesStartRequest,
    PodEvent,
    PodState,
    ResourceKey,
)

log = logging.getLogger(__name__)

_API_REQUEST_TIMEOUT = (3.0, 5.0)
_MANAGED_POD_LABEL_SELECTOR = (
    "app.kubernetes.io/managed-by=globus-compute,"
    "app.kubernetes.io/component=user-endpoint"
)
_FATAL_STARTUP_WAITING_REASONS = frozenset(
    {
        "CreateContainerConfigError",
        "CreateContainerError",
        "ErrImagePull",
        "ImagePullBackOff",
        "InvalidImageName",
    }
)


class KubernetesPodController:
    """Synchronous, single-replica controller for direct Pod/Secret management.

    The parent validates commands and maps identities. This controller creates the
    resources and trusts the Kubernetes API and its own in-memory resource keys.
    It does not adopt Pods left by an earlier manager process.
    """

    def __init__(
        self,
        settings: KubernetesSettings,
        *,
        core_api: t.Any | None = None,
        clock: t.Callable[[], float] = time.monotonic,
    ):
        self.settings = settings
        self._clock = clock
        self._created_at: dict[ResourceKey, float] = {}
        self._observed_running: set[ResourceKey] = set()
        if core_api is not None:
            self._core_api = core_api
            return

        try:
            if settings.kubeconfig_path:
                k8s_config.load_kube_config(
                    config_file=settings.kubeconfig_path,
                    context=settings.kube_context,
                )
            else:
                k8s_config.load_incluster_config()
            self._core_api = k8s_client.CoreV1Api()
        except Exception as e:
            raise KubernetesBackendError(
                f"Unable to configure the Kubernetes client ({type(e).__name__})"
            ) from e

    def start(self, request: KubernetesStartRequest) -> None:
        key = request.key
        existing_pod = self._read_pod(key)
        if existing_pod is not None:
            if not self._is_managed_terminal_pod(existing_pod):
                raise KubernetesResourceConflict(
                    "A Pod with this resource key already exists; refusing adoption"
                )
            self._delete_pod(key, grace_period_seconds=0)
            if self._read_pod(key) is not None:
                raise KubernetesResourceConflict(
                    "An existing managed Pod with this resource key is still"
                    " being deleted"
                )

        secret_manifest = build_secret_manifest(request, self.settings)
        pod_manifest = build_pod_manifest(request, self.settings)
        self._upsert_secret(secret_manifest, key)
        try:
            self._create_pod(pod_manifest)
        except Exception:
            self._delete_secret(key)
            raise

        self._observed_running.discard(key)
        self._created_at[key] = self._clock()
        log.info(
            "Created Kubernetes user endpoint Pod %s",
            key.pod_name(self.settings.name_prefix),
        )

    def update(self, request: KubernetesStartRequest) -> None:
        """Refresh credentials without recreating a running Pod."""
        key = request.key
        secret_manifest = build_secret_manifest(request, self.settings)
        self._upsert_secret(secret_manifest, key)
        log.info(
            "Refreshed credentials for Kubernetes Pod %s",
            key.pod_name(self.settings.name_prefix),
        )

    def poll(self) -> list[PodEvent]:
        if not self._created_at:
            return []

        try:
            pods = self._list_pods()
        except KubernetesBackendError:
            log.warning("Unable to poll Kubernetes user endpoint Pods")
            return []

        pods_by_name = {
            name: pod
            for pod in pods
            if (name := (pod.get("metadata") or {}).get("name"))
        }
        events: list[PodEvent] = []
        for key, created_at in list(self._created_at.items()):
            pod = pods_by_name.get(key.pod_name(self.settings.name_prefix))
            if pod is None:
                startup_failure = (
                    None
                    if key in self._observed_running
                    else "User endpoint Pod disappeared before startup completed"
                )
                self._created_at.pop(key, None)
                self._observed_running.discard(key)
                events.append(
                    PodEvent(
                        key=key,
                        state=PodState.MISSING,
                        startup_failure=startup_failure,
                    )
                )
                continue

            state = self._pod_state(pod)
            startup_failure = None
            if state == PodState.PENDING:
                waiting_reason = self._fatal_waiting_reason(pod)
                if waiting_reason is not None:
                    startup_failure = (
                        f"User endpoint container could not start ({waiting_reason})"
                    )
                elif self._clock() - created_at > self.settings.pod_start_timeout_s:
                    startup_failure = (
                        "User endpoint container did not start within the configured"
                        " Pod start timeout"
                    )

            if startup_failure is not None:
                self._created_at.pop(key, None)
                self._observed_running.discard(key)
                events.append(
                    PodEvent(
                        key=key,
                        state=PodState.FAILED,
                        startup_failure=startup_failure,
                    )
                )
                continue

            if state == PodState.RUNNING:
                self._observed_running.add(key)

            if state in (PodState.SUCCEEDED, PodState.FAILED):
                self._created_at.pop(key, None)
                self._observed_running.discard(key)
                events.append(
                    PodEvent(
                        key=key,
                        state=state,
                        exit_code=self._termination_exit_code(pod),
                    )
                )
        return events

    def stop(self, key: ResourceKey) -> None:
        try:
            self._delete_pod(key)
        finally:
            self._delete_secret(key)
            self._created_at.pop(key, None)
            self._observed_running.discard(key)

    def _upsert_secret(self, manifest: dict, key: ResourceKey) -> None:
        try:
            existing = self._read_secret(key)
            if existing is None:
                self._core_api.create_namespaced_secret(
                    namespace=self.settings.namespace,
                    body=manifest,
                    _request_timeout=_API_REQUEST_TIMEOUT,
                )
                return

            body = dict(manifest)
            metadata = dict(body["metadata"])
            resource_version = existing["metadata"].get("resource_version")
            if resource_version:
                metadata["resourceVersion"] = resource_version
            body["metadata"] = metadata
            self._core_api.replace_namespaced_secret(
                name=key.secret_name(self.settings.name_prefix),
                namespace=self.settings.namespace,
                body=body,
                _request_timeout=_API_REQUEST_TIMEOUT,
            )
        except KubernetesBackendError:
            raise
        except Exception as e:
            raise self._api_error("create or replace Secret", e) from e

    def _read_secret(self, key: ResourceKey) -> dict | None:
        try:
            secret = self._core_api.read_namespaced_secret(
                name=key.secret_name(self.settings.name_prefix),
                namespace=self.settings.namespace,
                _request_timeout=_API_REQUEST_TIMEOUT,
            )
            return secret.to_dict()
        except Exception as e:
            if getattr(e, "status", None) == 404:
                return None
            raise self._api_error("read Secret", e) from e

    def _delete_secret(self, key: ResourceKey) -> None:
        name = key.secret_name(self.settings.name_prefix)
        try:
            self._core_api.delete_namespaced_secret(
                name=name,
                namespace=self.settings.namespace,
                _request_timeout=_API_REQUEST_TIMEOUT,
            )
        except Exception as e:
            if getattr(e, "status", None) != 404:
                log.warning("Unable to delete Secret %s (%s)", name, type(e).__name__)

    def _create_pod(self, manifest: dict) -> None:
        try:
            self._core_api.create_namespaced_pod(
                namespace=self.settings.namespace,
                body=manifest,
                _request_timeout=_API_REQUEST_TIMEOUT,
            )
        except Exception as e:
            if getattr(e, "status", None) == 409:
                raise KubernetesResourceConflict(
                    "A Pod with this resource key already exists; refusing adoption"
                ) from e
            raise self._api_error("create Pod", e) from e

    def _read_pod(self, key: ResourceKey) -> dict | None:
        try:
            pod = self._core_api.read_namespaced_pod(
                name=key.pod_name(self.settings.name_prefix),
                namespace=self.settings.namespace,
                _request_timeout=_API_REQUEST_TIMEOUT,
            )
            return pod.to_dict()
        except Exception as e:
            if getattr(e, "status", None) == 404:
                return None
            raise self._api_error("read Pod", e) from e

    def _list_pods(self) -> list[dict]:
        try:
            response = self._core_api.list_namespaced_pod(
                namespace=self.settings.namespace,
                label_selector=_MANAGED_POD_LABEL_SELECTOR,
                _request_timeout=_API_REQUEST_TIMEOUT,
            )
            return response.to_dict().get("items") or []
        except Exception as e:
            raise self._api_error("list Pods", e) from e

    def _delete_pod(
        self, key: ResourceKey, *, grace_period_seconds: int | None = None
    ) -> None:
        name = key.pod_name(self.settings.name_prefix)
        grace_period = (
            self.settings.pod_delete_grace_period_s
            if grace_period_seconds is None
            else grace_period_seconds
        )
        try:
            self._core_api.delete_namespaced_pod(
                name=name,
                namespace=self.settings.namespace,
                grace_period_seconds=grace_period,
                propagation_policy="Background",
                _request_timeout=_API_REQUEST_TIMEOUT,
            )
        except Exception as e:
            if getattr(e, "status", None) != 404:
                log.warning("Unable to delete Pod %s (%s)", name, type(e).__name__)

    @classmethod
    def _is_managed_terminal_pod(cls, pod: dict) -> bool:
        labels = (pod.get("metadata") or {}).get("labels") or {}
        return (
            labels.get("app.kubernetes.io/managed-by") == "globus-compute"
            and labels.get("app.kubernetes.io/component") == "user-endpoint"
            and cls._pod_state(pod) in (PodState.SUCCEEDED, PodState.FAILED)
        )

    @staticmethod
    def _fatal_waiting_reason(pod: dict) -> str | None:
        statuses = (pod.get("status") or {}).get("container_statuses") or []
        if not statuses:
            return None
        waiting = (statuses[0].get("state") or {}).get("waiting") or {}
        reason = waiting.get("reason")
        return reason if reason in _FATAL_STARTUP_WAITING_REASONS else None

    @staticmethod
    def _pod_state(pod: dict) -> PodState:
        metadata = pod.get("metadata") or {}
        if metadata.get("deletion_timestamp") is not None:
            return PodState.DELETING
        phase = (pod.get("status") or {}).get("phase")
        try:
            return PodState(phase)
        except ValueError:
            return PodState.UNKNOWN

    @staticmethod
    def _termination_exit_code(pod: dict) -> int | None:
        statuses = (pod.get("status") or {}).get("container_statuses") or []
        if not statuses:
            return None
        container_status = statuses[0]
        terminated = (container_status.get("state") or {}).get("terminated")
        if terminated is None:
            terminated = (container_status.get("last_state") or {}).get("terminated")
        return terminated.get("exit_code") if terminated is not None else None

    @staticmethod
    def _api_error(operation: str, exc: Exception) -> KubernetesBackendError:
        status = getattr(exc, "status", None)
        suffix = f" [HTTP {status}]" if status is not None else ""
        return KubernetesBackendError(
            f"Kubernetes {operation} failed ({type(exc).__name__}){suffix}"
        )
