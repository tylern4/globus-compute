from __future__ import annotations

import logging
import time
import typing as t

from kubernetes import client as k8s_client
from kubernetes import config as k8s_config

from .config import KubernetesSettings
from .pod import build_pod_manifest, build_secret_manifest
from .records import (
    KubernetesAPIError,
    KubernetesBackendError,
    KubernetesResourceConflict,
    KubernetesStartRequest,
    KubernetesUnavailable,
    PodEvent,
    PodState,
    ResourceKey,
)

log = logging.getLogger(__name__)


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
            raise KubernetesUnavailable(
                f"Unable to configure the Kubernetes client ({type(e).__name__})"
            ) from e

    def start(self, request: KubernetesStartRequest) -> None:
        if request.key in self._created_at:
            return self.update(request)

        key = request.key
        if self._read_pod(key) is not None:
            raise KubernetesResourceConflict(
                "A Pod with this resource key already exists; refusing adoption"
            )

        secret_manifest = build_secret_manifest(request, self.settings)
        pod_manifest = build_pod_manifest(request, self.settings)
        self._upsert_secret(secret_manifest, key)
        try:
            self._create_pod(pod_manifest)
        except Exception:
            self._delete_secret(key)
            raise

        self._created_at[key] = self._clock()
        log.info(
            "Created Kubernetes user endpoint Pod %s",
            key.pod_name(self.settings.name_prefix),
        )

    def update(self, request: KubernetesStartRequest) -> None:
        """Refresh credentials without recreating a running Pod."""
        key = request.key
        if key not in self._created_at:
            return self.start(request)

        pod = self._read_pod(key)
        secret_manifest = build_secret_manifest(request, self.settings)
        pod_manifest = build_pod_manifest(request, self.settings)
        self._upsert_secret(secret_manifest, key)

        if pod is None:
            try:
                self._create_pod(pod_manifest)
            except Exception:
                self._delete_secret(key)
                raise
            self._created_at[key] = self._clock()
            log.info(
                "Recreated missing Kubernetes user endpoint Pod %s",
                key.pod_name(self.settings.name_prefix),
            )
            return

        log.info(
            "Refreshed credentials for Kubernetes Pod %s",
            key.pod_name(self.settings.name_prefix),
        )

    def poll(self) -> list[PodEvent]:
        events: list[PodEvent] = []
        for key, created_at in list(self._created_at.items()):
            try:
                pod = self._read_pod(key)
            except KubernetesBackendError as e:
                events.append(
                    PodEvent(
                        key=key,
                        state=PodState.UNKNOWN,
                        reason="APIError",
                        message=str(e),
                    )
                )
                continue

            if pod is None:
                self._created_at.pop(key, None)
                events.append(
                    PodEvent(key=key, state=PodState.MISSING, reason="NotFound")
                )
                continue

            state = self._pod_state(pod)
            if (
                state == PodState.PENDING
                and self._clock() - created_at > self.settings.pod_start_timeout_s
            ):
                self._created_at.pop(key, None)
                events.append(
                    PodEvent(
                        key=key,
                        state=PodState.FAILED,
                        reason="StartupTimeout",
                        message="Pod did not leave Pending within the timeout",
                    )
                )
                continue

            if state in (PodState.SUCCEEDED, PodState.FAILED):
                self._created_at.pop(key, None)
                exit_code, reason, message = self._termination_details(pod)
                events.append(
                    PodEvent(
                        key=key,
                        state=state,
                        exit_code=exit_code,
                        reason=reason,
                        message=message,
                    )
                )
            else:
                events.append(PodEvent(key=key, state=state))
        return events

    def stop(self, key: ResourceKey) -> None:
        try:
            self._delete_pod(key)
        finally:
            self._delete_secret(key)
            self._created_at.pop(key, None)

    def _upsert_secret(self, manifest: dict, key: ResourceKey) -> None:
        try:
            existing = self._read_secret(key)
            if existing is None:
                self._core_api.create_namespaced_secret(
                    namespace=self.settings.namespace,
                    body=manifest,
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
                name=name, namespace=self.settings.namespace
            )
        except Exception as e:
            if getattr(e, "status", None) != 404:
                log.warning("Unable to delete Secret %s (%s)", name, type(e).__name__)

    def _create_pod(self, manifest: dict) -> None:
        try:
            self._core_api.create_namespaced_pod(
                namespace=self.settings.namespace,
                body=manifest,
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
            )
            return pod.to_dict()
        except Exception as e:
            if getattr(e, "status", None) == 404:
                return None
            raise self._api_error("read Pod", e) from e

    def _delete_pod(self, key: ResourceKey) -> None:
        name = key.pod_name(self.settings.name_prefix)
        try:
            self._core_api.delete_namespaced_pod(
                name=name,
                namespace=self.settings.namespace,
                grace_period_seconds=self.settings.pod_delete_grace_period_s,
                propagation_policy="Background",
            )
        except Exception as e:
            if getattr(e, "status", None) != 404:
                log.warning("Unable to delete Pod %s (%s)", name, type(e).__name__)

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
    def _termination_details(
        pod: dict,
    ) -> tuple[int | None, str | None, str | None]:
        statuses = (pod.get("status") or {}).get("container_statuses") or []
        if not statuses:
            return None, None, None
        container_status = statuses[0]
        terminated = (container_status.get("state") or {}).get("terminated")
        if terminated is None:
            terminated = (container_status.get("last_state") or {}).get("terminated")
        if terminated is None:
            return None, container_status.get("reason"), None
        return (
            terminated.get("exit_code"),
            terminated.get("reason"),
            terminated.get("message"),
        )

    @staticmethod
    def _api_error(operation: str, exc: Exception) -> KubernetesAPIError:
        status = getattr(exc, "status", None)
        suffix = f" [HTTP {status}]" if status is not None else ""
        return KubernetesAPIError(
            f"Kubernetes {operation} failed ({type(exc).__name__}){suffix}"
        )
