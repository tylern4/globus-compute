from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass, field
from enum import Enum

from .identity_mapper import KubernetesMappedIdentity

# Label keys are deliberately stable; the controller uses them as its ownership
# contract.  Do not change these without a migration plan for existing Pods.
APP_NAME_LABEL = "app.kubernetes.io/name"
APP_NAME_VALUE = "globus-compute-endpoint"
MANAGED_BY_LABEL = "app.kubernetes.io/managed-by"
MANAGED_BY_VALUE = "globus-compute"
COMPONENT_LABEL = "app.kubernetes.io/component"
COMPONENT_VALUE = "user-endpoint"
PARENT_ENDPOINT_LABEL = "globus-compute.io/parent-endpoint"
UEP_ID_LABEL = "globus-compute.io/uep-id"
IDENTITY_LABEL = "globus-compute.io/identity"
UID_LABEL = "globus-compute.io/uid"
GID_LABEL = "globus-compute.io/gid"
RESOURCE_KEY_LABEL = "globus-compute.io/resource-key"
EP_NAME_HASH_LABEL = "globus-compute.io/endpoint-name-hash"
SECRET_PURPOSE_LABEL = "globus-compute.io/secret-purpose"
SECRET_PURPOSE_VALUE = "user-endpoint-bootstrap"

EP_NAME_ANNOTATION = "globus-compute.io/endpoint-name"


class KubernetesBackendError(Exception):
    """Base class for Kubernetes backend failures."""


class KubernetesUnavailable(KubernetesBackendError):
    """The optional Kubernetes client dependency or configuration is unavailable."""


class KubernetesAPIError(KubernetesBackendError):
    """An unexpected Kubernetes API call failed."""


class KubernetesResourceConflict(KubernetesBackendError):
    """An existing resource is bound to a different identity or owner."""


class KubernetesOwnershipError(KubernetesResourceConflict):
    """An existing resource is not owned by this controller instance."""


class PodState(str, Enum):
    PENDING = "Pending"
    RUNNING = "Running"
    SUCCEEDED = "Succeeded"
    FAILED = "Failed"
    UNKNOWN = "Unknown"
    DELETING = "Deleting"
    MISSING = "Missing"


_TERMINAL_STATES = frozenset({PodState.SUCCEEDED, PodState.FAILED, PodState.MISSING})


@dataclass(frozen=True)
class ResourceKey:
    """Complete binding for one managed Pod/Secret pair.

    Every field is part of the deterministic name hash and is checked before any
    existing resource is updated or deleted.
    """

    parent_endpoint_id: str
    globus_identity: str
    uid: int
    gid: int
    endpoint_uuid: str
    ep_name: str

    def __post_init__(self):
        for name in ("parent_endpoint_id", "endpoint_uuid", "globus_identity"):
            value = getattr(self, name)
            try:
                canonical = str(uuid.UUID(str(value)))
            except (ValueError, AttributeError, TypeError) as e:
                raise ValueError(f"{name} must be a UUID") from e
            object.__setattr__(self, name, canonical)
        if isinstance(self.uid, bool) or not isinstance(self.uid, int) or self.uid <= 0:
            raise ValueError("uid must be a positive integer")
        if isinstance(self.gid, bool) or not isinstance(self.gid, int) or self.gid <= 0:
            raise ValueError("gid must be a positive integer")
        if not isinstance(self.ep_name, str) or not self.ep_name:
            raise ValueError("ep_name must be a non-empty string")

    @classmethod
    def from_request(cls, request: KubernetesStartRequest) -> ResourceKey:
        return cls(
            parent_endpoint_id=request.key.parent_endpoint_id,
            globus_identity=request.identity.globus_identity,
            uid=request.identity.poduser.uid,
            gid=request.identity.poduser.gid,
            endpoint_uuid=request.endpoint_uuid,
            ep_name=request.ep_name,
        )

    @property
    def digest(self) -> str:
        payload = json.dumps(
            [
                self.parent_endpoint_id,
                self.globus_identity,
                self.uid,
                self.gid,
                self.endpoint_uuid,
                self.ep_name,
            ],
            separators=(",", ":"),
            ensure_ascii=True,
        ).encode()
        return hashlib.sha256(payload).hexdigest()[:32]

    def pod_name(self, prefix: str = "gc-uep") -> str:
        return f"{prefix}-{self.digest}"

    def secret_name(self, prefix: str = "gc-uep") -> str:
        return f"{prefix}-sec-{self.digest}"

    def labels(self, prefix: str = "gc-uep") -> dict[str, str]:
        return {
            APP_NAME_LABEL: APP_NAME_VALUE,
            MANAGED_BY_LABEL: MANAGED_BY_VALUE,
            COMPONENT_LABEL: COMPONENT_VALUE,
            PARENT_ENDPOINT_LABEL: self.parent_endpoint_id,
            UEP_ID_LABEL: self.endpoint_uuid,
            IDENTITY_LABEL: self.globus_identity,
            UID_LABEL: str(self.uid),
            GID_LABEL: str(self.gid),
            RESOURCE_KEY_LABEL: self.digest,
            EP_NAME_HASH_LABEL: hashlib.sha256(self.ep_name.encode()).hexdigest()[:32],
        }

    def annotations(self) -> dict[str, str]:
        return {
            PARENT_ENDPOINT_LABEL: self.parent_endpoint_id,
            UEP_ID_LABEL: self.endpoint_uuid,
            IDENTITY_LABEL: self.globus_identity,
            EP_NAME_ANNOTATION: self.ep_name,
        }

    def __str__(self) -> str:
        return (
            f"{self.ep_name} (uep={self.endpoint_uuid}, identity="
            f"{self.globus_identity}, uid={self.uid}, gid={self.gid})"
        )


@dataclass(frozen=True)
class KubernetesStartRequest:
    """A complete, validated request to start or update one user endpoint.

    This is a backend record, not a Kubernetes API object.  The controller is
    responsible for turning it into a Secret and Pod.
    """

    key: ResourceKey
    ep_name: str
    identity: KubernetesMappedIdentity
    config_yaml: str
    amqp_creds: dict
    enckey: str
    allowed_functions: tuple[str, ...] | None = None
    ep_info: dict = field(default_factory=dict)

    def __post_init__(self):
        if self.key.globus_identity != self.identity.globus_identity:
            raise ValueError("request key identity does not match mapped identity")
        if self.key.uid != self.identity.poduser.uid:
            raise ValueError("request key uid does not match mapped uid")
        if self.key.gid != self.identity.poduser.gid:
            raise ValueError("request key gid does not match mapped gid")
        if self.key.ep_name != self.ep_name:
            raise ValueError("request key endpoint name does not match request")
        if not isinstance(self.config_yaml, str) or not self.config_yaml.strip():
            raise ValueError("config_yaml must be a non-empty string")
        if not isinstance(self.amqp_creds, dict):
            raise ValueError("amqp_creds must be a dictionary")
        if not isinstance(self.enckey, str) or not self.enckey:
            raise ValueError("enckey must be a non-empty string")
        if not isinstance(self.ep_info, dict):
            raise ValueError("ep_info must be a dictionary")

    @property
    def endpoint_uuid(self) -> str:
        return self.key.endpoint_uuid

    def __repr__(self) -> str:
        # Never include amqp_creds, enckey, or rendered config in logs.
        return (
            f"{type(self).__name__}(key={self.key!r}, "
            f"allowed_functions={self.allowed_functions!r})"
        )


@dataclass(frozen=True)
class KubernetesStartIntent:
    """Cached command intent used for one clean-exit revival.

    The intent is re-rendered and re-encrypted on revival, mirroring the POSIX
    CoreEndpoint's cached start arguments.
    """

    key: ResourceKey
    ep_name: str
    identity: KubernetesMappedIdentity
    user_opts: dict
    user_runtime: dict
    amqp_creds: dict

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}(key={self.key!r}, "
            f"user_opts_keys={sorted(self.user_opts)!r})"
        )


@dataclass
class ManagedEndpointRecord:
    """Backend-neutral parent bookkeeping for one active user endpoint."""

    key: ResourceKey
    ep_name: str
    identity: KubernetesMappedIdentity
    state: PodState
    pod_name: str
    secret_name: str
    created_at: float
    enckey: str = field(repr=False)


@dataclass(frozen=True)
class PodEvent:
    """Terminal or state-change event reported by the controller poll."""

    key: ResourceKey
    pod_name: str
    secret_name: str
    state: PodState
    exit_code: int | None = None
    reason: str | None = None
    message: str | None = None
    owned: bool = True

    @property
    def is_terminal(self) -> bool:
        return self.state in _TERMINAL_STATES

    @property
    def is_clean_exit(self) -> bool:
        return self.state == PodState.SUCCEEDED or (
            self.state == PodState.FAILED and self.exit_code == 0
        )


@dataclass(frozen=True)
class PodStartResult:
    key: ResourceKey
    pod_name: str
    secret_name: str
    state: PodState
    created: bool
    updated: bool
