from __future__ import annotations

import typing as t

from .bootstrap import BOOTSTRAP_PATH, SECRET_MOUNT_PATH, build_secret_string_data
from .config import KubernetesSettings
from .records import (
    SECRET_PURPOSE_LABEL,
    SECRET_PURPOSE_VALUE,
    KubernetesStartRequest,
    ResourceKey,
)

POD_BOOTSTRAP_MODULE = (
    "globus_compute_endpoint.endpoint.kubernetes_backend.pod_bootstrap"
)
CONTAINER_NAME = "user-endpoint"
BOOTSTRAP_VOLUME_NAME = "bootstrap"
HOME_VOLUME_NAME = "home"
WORK_VOLUME_NAME = "work"
TMP_VOLUME_NAME = "tmp"
BOOTSTRAP_SECRET_MODE = 0o440


def pod_command(ep_name: str) -> list[str]:
    """Return the exact fixed container command for a user endpoint Pod."""
    return [
        "python",
        "-m",
        POD_BOOTSTRAP_MODULE,
        "--endpoint-name",
        ep_name,
        "--bootstrap-file",
        BOOTSTRAP_PATH,
    ]


def managed_labels(key: ResourceKey, settings: KubernetesSettings) -> dict[str, str]:
    labels = dict(settings.pod_labels)
    labels.update(key.labels(settings.name_prefix))
    return labels


def managed_annotations(
    key: ResourceKey, settings: KubernetesSettings
) -> dict[str, str]:
    annotations = dict(settings.pod_annotations)
    annotations.update(key.annotations())
    return annotations


def _resource_requirements(settings: KubernetesSettings) -> dict:
    requests: dict[str, str] = {}
    limits: dict[str, str] = {}
    resources = settings.resources
    if resources.cpu_request is not None:
        requests["cpu"] = resources.cpu_request
    if resources.memory_request is not None:
        requests["memory"] = resources.memory_request
    if resources.cpu_limit is not None:
        limits["cpu"] = resources.cpu_limit
    if resources.memory_limit is not None:
        limits["memory"] = resources.memory_limit

    result: dict[str, t.Any] = {}
    if requests:
        result["requests"] = requests
    if limits:
        result["limits"] = limits
    return result


def build_secret_manifest(
    request: KubernetesStartRequest,
    settings: KubernetesSettings,
) -> dict:
    """Build the bootstrap Secret as a plain API-client body."""
    key = request.key
    metadata: dict[str, t.Any] = {
        "name": key.secret_name(settings.name_prefix),
        "namespace": settings.namespace,
        "labels": managed_labels(key, settings),
        "annotations": managed_annotations(key, settings),
    }
    labels = metadata["labels"]
    labels[SECRET_PURPOSE_LABEL] = SECRET_PURPOSE_VALUE

    return {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": metadata,
        "type": "Opaque",
        "stringData": build_secret_string_data(request),
    }


def pod_environment(key: ResourceKey, settings: KubernetesSettings) -> list[dict]:
    """Return the exact, credential-free container environment."""
    return [
        {"name": "HOME", "value": settings.home_path},
        {"name": "USER", "value": f"poduser-{key.uid}"},
        {"name": "TMPDIR", "value": settings.tmp_path},
        {
            "name": "PATH",
            "value": "/usr/local/bin:/usr/bin:/bin",
        },
        {
            "name": "GLOBUS_COMPUTE_ENDPOINT_NAME",
            "value": key.ep_name,
        },
        {"name": "PYTHONUNBUFFERED", "value": "1"},
    ]


def build_pod_manifest(
    request: KubernetesStartRequest,
    settings: KubernetesSettings,
) -> dict:
    """Build the hardened user endpoint Pod as a plain API-client body.

    Everything that selects the image, namespace, paths, resources, and security
    context comes from administrator-controlled ``KubernetesSettings`` or the
    validated numeric identity.  ``request.config_yaml`` only travels inside the
    Secret; it never feeds this manifest.
    """
    key = request.key
    poduser = request.identity.poduser
    labels = managed_labels(key, settings)
    annotations = managed_annotations(key, settings)

    env = pod_environment(key, settings)

    container_security_context = {
        "runAsUser": poduser.uid,
        "runAsGroup": poduser.gid,
        "runAsNonRoot": True,
        "allowPrivilegeEscalation": False,
        "readOnlyRootFilesystem": True,
        "privileged": False,
        "capabilities": {"drop": ["ALL"]},
        "seccompProfile": {"type": "RuntimeDefault"},
    }

    pod_security_context = {
        "runAsUser": poduser.uid,
        "runAsGroup": poduser.gid,
        "runAsNonRoot": True,
        "fsGroup": poduser.gid,
        "fsGroupChangePolicy": "OnRootMismatch",
        "supplementalGroups": list(poduser.supplemental_groups),
        "seccompProfile": {"type": "RuntimeDefault"},
    }

    container: dict[str, t.Any] = {
        "name": CONTAINER_NAME,
        "image": settings.image,
        "imagePullPolicy": settings.image_pull_policy,
        "command": pod_command(request.ep_name),
        "workingDir": settings.work_path,
        "env": env,
        "securityContext": container_security_context,
        "volumeMounts": [
            {
                "name": BOOTSTRAP_VOLUME_NAME,
                "mountPath": SECRET_MOUNT_PATH,
                "readOnly": True,
            },
            {"name": HOME_VOLUME_NAME, "mountPath": settings.home_path},
            {"name": WORK_VOLUME_NAME, "mountPath": settings.work_path},
            {"name": TMP_VOLUME_NAME, "mountPath": settings.tmp_path},
        ],
        "stdin": False,
        "stdinOnce": False,
        "tty": False,
    }
    resources = _resource_requirements(settings)
    if resources:
        container["resources"] = resources

    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": key.pod_name(settings.name_prefix),
            "namespace": settings.namespace,
            "labels": labels,
            "annotations": annotations,
        },
        "spec": {
            "restartPolicy": "Never",
            "automountServiceAccountToken": False,
            "enableServiceLinks": False,
            "hostNetwork": False,
            "hostPID": False,
            "hostIPC": False,
            "shareProcessNamespace": False,
            "terminationGracePeriodSeconds": settings.pod_termination_grace_period_s,
            "securityContext": pod_security_context,
            "containers": [container],
            "volumes": [
                {
                    "name": BOOTSTRAP_VOLUME_NAME,
                    "secret": {
                        "secretName": key.secret_name(settings.name_prefix),
                        "defaultMode": BOOTSTRAP_SECRET_MODE,
                        "optional": False,
                    },
                },
                {"name": HOME_VOLUME_NAME, "emptyDir": {}},
                {"name": WORK_VOLUME_NAME, "emptyDir": {}},
                {"name": TMP_VOLUME_NAME, "emptyDir": {}},
            ],
            **(
                {
                    "imagePullSecrets": [
                        {"name": name} for name in settings.image_pull_secrets
                    ]
                }
                if settings.image_pull_secrets
                else {}
            ),
        },
    }


def _metadata_identity_matches(
    resource: t.Any, key: ResourceKey, settings: KubernetesSettings, expected_name: str
) -> bool:
    metadata = _get(resource, "metadata")
    if metadata is None:
        return False
    if _get(metadata, "name") != expected_name:
        return False
    if _get(metadata, "namespace") != settings.namespace:
        return False
    labels = _get(metadata, "labels") or {}
    expected = key.labels(settings.name_prefix)
    for label, value in expected.items():
        if labels.get(label) != value:
            return False
    return True


def pod_identity_matches(
    pod: t.Any, key: ResourceKey, settings: KubernetesSettings
) -> bool:
    """Return True only when an existing Pod carries the exact binding metadata.

    This is intentionally strict and compares every binding component, not just
    the resource name.  Names are deterministic, so a name collision is a
    security event, not an invitation to adopt the Pod.
    """
    return _metadata_identity_matches(
        pod, key, settings, key.pod_name(settings.name_prefix)
    )


def secret_identity_matches(
    secret: t.Any, key: ResourceKey, settings: KubernetesSettings
) -> bool:
    if not _metadata_identity_matches(
        secret, key, settings, key.secret_name(settings.name_prefix)
    ):
        return False
    metadata = _get(secret, "metadata")
    labels = _get(metadata, "labels") or {}
    return labels.get(SECRET_PURPOSE_LABEL) == SECRET_PURPOSE_VALUE


def _get(obj: t.Any, name: str) -> t.Any:
    if isinstance(obj, dict):
        return obj.get(name)
    return getattr(obj, name, None)
