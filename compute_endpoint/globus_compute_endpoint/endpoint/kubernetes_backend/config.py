from __future__ import annotations

import posixpath
import typing as t

from globus_compute_endpoint.endpoint.config import CoreEndpointConfig
from pydantic import BaseModel, ConfigDict, Field, model_validator, validate_call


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

    namespace: str = Field(default="default", min_length=1)
    image: str = Field(min_length=1)
    image_pull_policy: t.Literal["Always", "IfNotPresent", "Never"] = "IfNotPresent"
    # Administrator-only references to pre-existing image pull Secrets in the
    # target namespace.  Identity output and user options never reach this field.
    image_pull_secrets: list[t.Annotated[str, Field(min_length=1)]] = Field(
        default_factory=list
    )

    # ResourceKey.secret_name appends "-sec-" and a 32-character digest. A
    # 26-character prefix keeps the whole RFC 1123 label within 63 characters.
    name_prefix: str = Field(
        default="gc-uep",
        min_length=1,
        max_length=26,
        pattern=r"^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$",
    )

    # Explicit writable locations.  All are backed by emptyDir volumes; the
    # container root filesystem remains read-only.
    home_path: str = "/home/poduser"
    work_path: str = "/work"
    tmp_path: str = "/tmp"

    @model_validator(mode="after")
    def validate_writable_paths(self) -> KubernetesSettings:
        paths = []
        for path in (self.home_path, self.work_path, self.tmp_path):
            normalized = posixpath.normpath(path)
            if normalized.startswith("/"):
                normalized = "/" + normalized.lstrip("/")
            paths.append(normalized)
        if any(not path.startswith("/") or not path.strip("/") for path in paths):
            raise ValueError("Writable paths must be absolute and must not be /")
        if len(set(paths)) != len(paths):
            raise ValueError("Writable paths must be distinct")
        return self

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

        settings = (
            kubernetes
            if isinstance(kubernetes, KubernetesSettings)
            else KubernetesSettings(**dict(kubernetes or {}))
        )

        self.kubernetes = settings
        self.endpoint_manager = "kubernetes"

        if self.high_assurance:
            raise ValueError("high_assurance is not supported by Kubernetes endpoints")
        if self.audit_log_path:
            raise ValueError("audit_log_path is not supported by Kubernetes endpoints")
        if self.pam.enable:
            raise ValueError("PAM is not supported by Kubernetes endpoints")
