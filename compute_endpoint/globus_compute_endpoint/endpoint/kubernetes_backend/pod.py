from __future__ import annotations

import typing as t

from .bootstrap import SECRET_MOUNT_PATH, build_secret_string_data
from .config import KubernetesSettings
from .records import KubernetesStartRequest


def build_secret_manifest(
    request: KubernetesStartRequest,
    settings: KubernetesSettings,
) -> dict:
    """Build the bootstrap Secret as a plain API-client body."""
    key = request.key
    metadata: dict[str, t.Any] = {
        "name": key.secret_name(settings.name_prefix),
        "namespace": settings.namespace,
        "labels": key.labels(),
        "annotations": key.annotations(),
    }

    return {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": metadata,
        "type": "Opaque",
        "stringData": build_secret_string_data(request),
    }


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
    labels = key.labels()
    annotations = key.annotations()

    env = [
        {"name": "HOME", "value": settings.home_path},
        {"name": "USER", "value": f"poduser-{key.uid}"},
        {"name": "TMPDIR", "value": settings.tmp_path},
        {"name": "PATH", "value": "/usr/local/bin:/usr/bin:/bin"},
        {"name": "PYTHONUNBUFFERED", "value": "1"},
    ]

    container_security_context = {
        "allowPrivilegeEscalation": False,
        "readOnlyRootFilesystem": True,
        "capabilities": {"drop": ["ALL"]},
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
        "name": "user-endpoint",
        "image": settings.image,
        "imagePullPolicy": settings.image_pull_policy,
        "command": [
            "python",
            "-m",
            "globus_compute_endpoint.endpoint.kubernetes_backend.pod_bootstrap",
            "--endpoint-name",
            key.ep_name,
        ],
        "workingDir": settings.work_path,
        "env": env,
        "securityContext": container_security_context,
        "volumeMounts": [
            {
                "name": "bootstrap",
                "mountPath": SECRET_MOUNT_PATH,
                "readOnly": True,
            },
            {"name": "home", "mountPath": settings.home_path},
            {"name": "work", "mountPath": settings.work_path},
            {"name": "tmp", "mountPath": settings.tmp_path},
        ],
    }
    requests: dict[str, str] = {}
    limits: dict[str, str] = {}
    if settings.resources.cpu_request is not None:
        requests["cpu"] = settings.resources.cpu_request
    if settings.resources.memory_request is not None:
        requests["memory"] = settings.resources.memory_request
    if settings.resources.cpu_limit is not None:
        limits["cpu"] = settings.resources.cpu_limit
    if settings.resources.memory_limit is not None:
        limits["memory"] = settings.resources.memory_limit

    resources: dict[str, t.Any] = {}
    if requests:
        resources["requests"] = requests
    if limits:
        resources["limits"] = limits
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
            "terminationGracePeriodSeconds": settings.pod_termination_grace_period_s,
            "securityContext": pod_security_context,
            "containers": [container],
            "volumes": [
                {
                    "name": "bootstrap",
                    "secret": {
                        "secretName": key.secret_name(settings.name_prefix),
                        "defaultMode": 0o440,
                        "optional": False,
                    },
                },
                {"name": "home", "emptyDir": {}},
                {"name": "work", "emptyDir": {}},
                {"name": "tmp", "emptyDir": {}},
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
