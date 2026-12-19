from __future__ import annotations

import typing as t

from globus_compute_endpoint.endpoint.config import CoreEndpointConfig
from pydantic import BaseModel, ConfigDict, Field, validate_call


class KubernetesResources(BaseModel):
    """Closed resource-request/limit settings for a user endpoint container."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    cpu_request: str | None = None
    cpu_limit: str | None = None
    memory_request: str | None = None
    memory_limit: str | None = None


class KubernetesSettings(BaseModel):
    """Administrator-controlled Pod settings.

    This is a deliberately closed schema.  In particular there is no way to
    specify arbitrary Pod fragments, service accounts, host paths, capabilities,
    or Secret references.  Identity mapping output and user options never feed
    into this object.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    namespace: str = "default"
    image: str = Field(min_length=1)
    image_pull_policy: t.Literal["Always", "IfNotPresent", "Never"] = "IfNotPresent"
    # Administrator-only references to pre-existing image pull Secrets in the
    # target namespace.  Identity output and user options never reach this field.
    image_pull_secrets: list[str] = Field(default_factory=list)

    # Deterministic resource names use this prefix plus a hash.
    name_prefix: str = "gc-uep"

    # Explicit writable locations.  All are backed by emptyDir volumes; the
    # container root filesystem remains read-only.
    home_path: str = "/home/poduser"
    work_path: str = "/work"
    tmp_path: str = "/tmp"

    resources: KubernetesResources = Field(default_factory=KubernetesResources)

    # Timeouts are controller-side, not Pod activeDeadlineSeconds, so a long
    # running user endpoint is never killed just for being busy.
    pod_start_timeout_s: float = Field(default=300.0, gt=0)
    pod_delete_grace_period_s: int = Field(default=30, ge=0)
    pod_termination_grace_period_s: int = Field(default=30, ge=0)
    poll_interval_s: float = Field(default=2.0, gt=0)

    # Local-development escape hatch.  In-cluster configuration is used when
    # this is unset.
    kubeconfig_path: str | None = None
    kube_context: str | None = None

    # Optional administrator metadata.  Managed keys overwrite these when
    # manifests are built.
    pod_labels: dict[str, str] = Field(default_factory=dict)
    pod_annotations: dict[str, str] = Field(default_factory=dict)


class KubernetesEndpointConfig(CoreEndpointConfig):
    """Core endpoint configuration for the Kubernetes lifecycle.

    The top-level ``kubernetes`` mapping is parsed into :class:`KubernetesSettings`.
    A bare ``KubernetesSettings`` instance is also accepted so callers can build a
    config programmatically.
    """

    endpoint_manager: str = "kubernetes"

    @validate_call
    def __init__(
        self,
        *,
        kubernetes: KubernetesSettings | t.Mapping[str, t.Any] | None = None,
        endpoint_manager: str | None = None,
        **kwargs,
    ):
        if endpoint_manager not in (None, "kubernetes"):
            raise ValueError(
                "KubernetesEndpointConfig requires endpoint_manager='kubernetes'"
            )

        super().__init__(**kwargs)

        if isinstance(kubernetes, KubernetesSettings):
            settings = kubernetes
        elif kubernetes is None:
            settings = KubernetesSettings()
        elif isinstance(kubernetes, t.Mapping):
            settings = KubernetesSettings(**dict(kubernetes))
        else:  # pragma: no cover - validate_call should prevent this
            raise TypeError("kubernetes must be a mapping or KubernetesSettings")

        self.kubernetes = settings
        self.endpoint_manager = "kubernetes"

        if self.high_assurance:
            raise ValueError("high_assurance is not supported by Kubernetes endpoints")
        if self.audit_log_path:
            raise ValueError("audit_log_path is not supported by Kubernetes endpoints")
        if self.pam.enable:
            raise ValueError("PAM is not supported by Kubernetes endpoints")
