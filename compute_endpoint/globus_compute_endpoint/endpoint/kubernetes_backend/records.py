from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from enum import Enum

from .identity_mapper import KubernetesMappedIdentity


class KubernetesBackendError(RuntimeError):
    """A user endpoint lifecycle operation failed."""


class KubernetesResourceConflict(KubernetesBackendError):
    """A resource name is already occupied; this prototype does not adopt it."""


@dataclass(frozen=True)
class ResourceKey:
    """Stable identity and naming key shared by a Pod and its Secret."""

    parent_endpoint_id: str
    globus_identity: str
    uid: int
    gid: int
    endpoint_uuid: str
    ep_name: str

    @property
    def digest(self) -> str:
        canonical = json.dumps(
            [
                self.parent_endpoint_id,
                self.globus_identity,
                self.uid,
                self.gid,
                self.endpoint_uuid,
                self.ep_name,
            ],
            separators=(",", ":"),
        )
        return hashlib.sha256(canonical.encode()).hexdigest()[:32]

    def pod_name(self, prefix: str = "gc-uep") -> str:
        return f"{prefix}-{self.digest}"

    def secret_name(self, prefix: str = "gc-uep") -> str:
        return f"{prefix}-sec-{self.digest}"

    def labels(self) -> dict[str, str]:
        return {
            "app.kubernetes.io/name": "globus-compute-endpoint",
            "app.kubernetes.io/managed-by": "globus-compute",
            "app.kubernetes.io/component": "user-endpoint",
        }

    def annotations(self) -> dict[str, str]:
        return {"globus-compute.io/endpoint-name": self.ep_name}


class PodState(str, Enum):
    PENDING = "Pending"
    RUNNING = "Running"
    SUCCEEDED = "Succeeded"
    FAILED = "Failed"
    UNKNOWN = "Unknown"
    MISSING = "Missing"
    DELETING = "Deleting"


@dataclass(frozen=True)
class PodEvent:
    key: ResourceKey
    state: PodState
    exit_code: int | None = None
    # Static or allowlisted text only; never a raw Kubernetes status message.
    startup_failure: str | None = None

    @property
    def is_terminal(self) -> bool:
        return self.state in (PodState.SUCCEEDED, PodState.FAILED, PodState.MISSING)

    @property
    def is_clean_exit(self) -> bool:
        return self.state == PodState.SUCCEEDED or (
            self.state == PodState.FAILED and self.exit_code == 0
        )


@dataclass(frozen=True)
class KubernetesStartRequest:
    key: ResourceKey
    identity: KubernetesMappedIdentity
    config_yaml: str
    amqp_creds: dict
    enckey: str
    allowed_functions: tuple[str, ...] | None = None
    ep_info: dict = field(default_factory=dict)

    def __repr__(self) -> str:
        # Keep credentials, their key, and rendered configuration out of logs.
        return f"{type(self).__name__}(key={self.key!r})"


@dataclass(frozen=True)
class KubernetesStartIntent:
    """Cached command arguments used for one clean-exit revival."""

    key: ResourceKey
    identity: KubernetesMappedIdentity
    user_opts: dict
    user_runtime: dict
    amqp_creds: dict

    def __repr__(self) -> str:
        return f"{type(self).__name__}(key={self.key!r})"
