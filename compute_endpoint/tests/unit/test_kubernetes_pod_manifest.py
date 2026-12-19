from __future__ import annotations

import copy
import json
import uuid

import pytest
from cryptography.fernet import Fernet
from globus_compute_endpoint.endpoint.kubernetes_backend.bootstrap import (
    BOOTSTRAP_FILE,
    BOOTSTRAP_PATH,
    CREDENTIALS_FILE,
    CREDENTIALS_PATH,
    build_bootstrap_payload,
    build_credentials_payload,
    build_secret_string_data,
)
from globus_compute_endpoint.endpoint.kubernetes_backend.config import (
    KubernetesResources,
    KubernetesSettings,
)
from globus_compute_endpoint.endpoint.kubernetes_backend.identity_mapper import (
    KubernetesMappedIdentity,
    PodUser,
)
from globus_compute_endpoint.endpoint.kubernetes_backend.pod import (
    BOOTSTRAP_SECRET_MODE,
    build_pod_manifest,
    build_secret_manifest,
    pod_command,
    pod_identity_matches,
    secret_identity_matches,
)
from globus_compute_endpoint.endpoint.kubernetes_backend.records import (
    APP_NAME_LABEL,
    APP_NAME_VALUE,
    IDENTITY_LABEL,
    MANAGED_BY_LABEL,
    MANAGED_BY_VALUE,
    PARENT_ENDPOINT_LABEL,
    RESOURCE_KEY_LABEL,
    SECRET_PURPOSE_LABEL,
    SECRET_PURPOSE_VALUE,
    UEP_ID_LABEL,
    KubernetesStartRequest,
    ResourceKey,
)


@pytest.fixture
def mapped_identity():
    return KubernetesMappedIdentity(
        globus_identity=str(uuid.UUID(int=111)),
        poduser=PodUser(uid=12345, gid=23456, supplemental_groups=(34567, 45678)),
    )


@pytest.fixture
def resource_key(mapped_identity):
    return ResourceKey(
        parent_endpoint_id=str(uuid.UUID(int=1)),
        globus_identity=mapped_identity.globus_identity,
        uid=mapped_identity.poduser.uid,
        gid=mapped_identity.poduser.gid,
        endpoint_uuid=str(uuid.UUID(int=2)),
        ep_name="alice-ep",
    )


@pytest.fixture
def start_request(mapped_identity, resource_key):
    config_yaml = (
        "engine:\n  type: ThreadPoolEngine\n  provider:\n    type: LocalProvider\n"
    )
    return KubernetesStartRequest(
        key=resource_key,
        ep_name=resource_key.ep_name,
        identity=mapped_identity,
        config_yaml=config_yaml,
        amqp_creds={
            "endpoint_id": resource_key.endpoint_uuid,
            "heartbeat_queue_info": {
                "connection_url": "amqp://user:secret@example.invalid:443",
                "queue": "heartbeat",
                "queue_publish_kwargs": {
                    "exchange": "ex",
                    "routing_key": "rk",
                },
            },
        },
        enckey=Fernet.generate_key().decode(),
        allowed_functions=("function-a", "function-b"),
        ep_info={
            "globus_matched_identity": mapped_identity.globus_identity,
            "parent_endpoint_id": resource_key.parent_endpoint_id,
        },
    )


@pytest.fixture
def settings():
    return KubernetesSettings(
        namespace="spin",
        image="registry.nersc.gov/globus/uep:prototype",
        image_pull_policy="IfNotPresent",
        name_prefix="uep",
        resources=KubernetesResources(
            cpu_request="100m",
            cpu_limit="1",
            memory_request="128Mi",
            memory_limit="1Gi",
        ),
        pod_labels={"site": "spin"},
        pod_annotations={"example.org/owner": "admin"},
    )


def test_bootstrap_payload_is_closed_and_excludes_credentials(start_request):
    payload = json.loads(build_bootstrap_payload(start_request))

    assert set(payload) == {
        "config",
        "ep_info",
        "allowed_functions",
        "cred_path",
        "enckey",
    }
    assert payload["config"] == start_request.config_yaml
    assert payload["ep_info"] == start_request.ep_info
    assert payload["allowed_functions"] == ["function-a", "function-b"]
    assert payload["cred_path"] == CREDENTIALS_PATH
    assert payload["cred_path"] == "/var/run/globus-compute/credentials.enc"
    assert payload["enckey"] == start_request.enckey
    assert "amqp_creds" not in payload
    assert "secret" not in json.dumps(payload).lower()


def test_bootstrap_omits_allowed_functions_when_unset(start_request):
    request = copy.copy(start_request)
    object.__setattr__(request, "allowed_functions", None)
    payload = json.loads(build_bootstrap_payload(request))
    assert "allowed_functions" not in payload
    assert set(payload) == {"config", "ep_info", "cred_path", "enckey"}


def test_credentials_payload_is_fernet_encrypted_amqp_creds(start_request):
    token = build_credentials_payload(start_request.amqp_creds, start_request.enckey)
    assert isinstance(token, str)
    assert "secret" not in token
    assert "heartbeat" not in token

    decrypted = Fernet(start_request.enckey).decrypt(token.encode())
    assert json.loads(decrypted) == {"amqp_creds": start_request.amqp_creds}


def test_secret_string_data_contains_exact_keys(start_request):
    data = build_secret_string_data(start_request)
    assert set(data) == {BOOTSTRAP_FILE, CREDENTIALS_FILE}
    assert BOOTSTRAP_FILE == "bootstrap.json"
    assert CREDENTIALS_FILE == "credentials.enc"
    assert "amqp_creds" not in json.loads(data[BOOTSTRAP_FILE])
    decrypted = Fernet(start_request.enckey).decrypt(data[CREDENTIALS_FILE].encode())
    assert json.loads(decrypted) == {"amqp_creds": start_request.amqp_creds}


def test_secret_manifest_is_managed_opaque_secret(start_request, settings):
    manifest = build_secret_manifest(start_request, settings)
    key = start_request.key

    assert manifest["apiVersion"] == "v1"
    assert manifest["kind"] == "Secret"
    assert manifest["type"] == "Opaque"
    metadata = manifest["metadata"]
    assert metadata["name"] == key.secret_name(settings.name_prefix)
    assert metadata["namespace"] == "spin"
    assert metadata["labels"][MANAGED_BY_LABEL] == MANAGED_BY_VALUE
    assert metadata["labels"][SECRET_PURPOSE_LABEL] == SECRET_PURPOSE_VALUE
    assert metadata["labels"][PARENT_ENDPOINT_LABEL] == key.parent_endpoint_id
    assert metadata["labels"][UEP_ID_LABEL] == key.endpoint_uuid
    assert metadata["labels"][IDENTITY_LABEL] == key.globus_identity
    assert metadata["labels"][RESOURCE_KEY_LABEL] == key.digest
    assert metadata["labels"]["site"] == "spin"
    assert metadata["annotations"]["example.org/owner"] == "admin"
    assert set(manifest["stringData"]) == {"bootstrap.json", "credentials.enc"}
    assert secret_identity_matches(manifest, key, settings)


def test_pod_manifest_exact_bootstrap_command(start_request, settings):
    pod = build_pod_manifest(start_request, settings)
    container = pod["spec"]["containers"][0]

    assert container["command"] == [
        "python",
        "-m",
        "globus_compute_endpoint.endpoint.kubernetes_backend.pod_bootstrap",
        "--endpoint-name",
        "alice-ep",
        "--bootstrap-file",
        "/var/run/globus-compute/bootstrap.json",
    ]
    assert container["command"] == pod_command("alice-ep")
    assert container["command"][-1] == BOOTSTRAP_PATH
    assert " ".join(container["command"]) == (
        "python -m globus_compute_endpoint.endpoint.kubernetes_backend.pod_bootstrap"
        " --endpoint-name alice-ep"
        " --bootstrap-file /var/run/globus-compute/bootstrap.json"
    )


def test_pod_manifest_hardening(start_request, settings):
    pod = build_pod_manifest(start_request, settings)
    spec = pod["spec"]
    container = spec["containers"][0]
    pod_security = spec["securityContext"]
    container_security = container["securityContext"]
    poduser = start_request.identity.poduser

    assert spec["restartPolicy"] == "Never"
    assert spec["automountServiceAccountToken"] is False
    assert spec["enableServiceLinks"] is False
    assert spec["hostNetwork"] is False
    assert spec["hostPID"] is False
    assert spec["hostIPC"] is False
    assert spec["shareProcessNamespace"] is False

    assert pod_security["runAsUser"] == poduser.uid
    assert pod_security["runAsGroup"] == poduser.gid
    assert pod_security["runAsNonRoot"] is True
    assert pod_security["fsGroup"] == poduser.gid
    assert pod_security["supplementalGroups"] == list(poduser.supplemental_groups)
    assert pod_security["seccompProfile"] == {"type": "RuntimeDefault"}

    assert container_security["runAsUser"] == poduser.uid
    assert container_security["runAsGroup"] == poduser.gid
    assert container_security["runAsNonRoot"] is True
    assert container_security["allowPrivilegeEscalation"] is False
    assert container_security["readOnlyRootFilesystem"] is True
    assert container_security["privileged"] is False
    assert container_security["capabilities"] == {"drop": ["ALL"]}
    assert "add" not in container_security["capabilities"]
    assert "NET_BIND_SERVICE" not in json.dumps(container_security)
    assert container_security["seccompProfile"] == {"type": "RuntimeDefault"}

    volumes = {volume["name"]: volume for volume in spec["volumes"]}
    assert set(volumes) == {"bootstrap", "home", "work", "tmp"}
    assert volumes["bootstrap"]["secret"] == {
        "secretName": start_request.key.secret_name(settings.name_prefix),
        "defaultMode": BOOTSTRAP_SECRET_MODE,
        "optional": False,
    }
    assert volumes["home"]["emptyDir"] == {}
    assert volumes["work"]["emptyDir"] == {}
    assert volumes["tmp"]["emptyDir"] == {}
    assert "hostPath" not in json.dumps(spec)
    assert "serviceAccountToken" not in json.dumps(spec)
    assert "projected" not in json.dumps(spec)

    mounts = {mount["name"]: mount for mount in container["volumeMounts"]}
    assert mounts["bootstrap"] == {
        "name": "bootstrap",
        "mountPath": "/var/run/globus-compute",
        "readOnly": True,
    }
    assert mounts["home"]["mountPath"] == settings.home_path
    assert mounts["work"]["mountPath"] == settings.work_path
    assert mounts["tmp"]["mountPath"] == settings.tmp_path

    # The rendered user config only lives in the Secret; it must not leak into
    # the Pod manifest or environment.
    assert start_request.config_yaml not in json.dumps(pod)
    assert "amqp_creds" not in json.dumps(pod)
    assert start_request.enckey not in json.dumps(pod)
    assert "secret" not in {env["name"] for env in container["env"]}


def test_pod_manifest_resources_and_labels(start_request, settings):
    pod = build_pod_manifest(start_request, settings)
    container = pod["spec"]["containers"][0]
    metadata = pod["metadata"]

    assert container["resources"] == {
        "requests": {"cpu": "100m", "memory": "128Mi"},
        "limits": {"cpu": "1", "memory": "1Gi"},
    }
    assert container["image"] == settings.image
    assert container["imagePullPolicy"] == settings.image_pull_policy
    assert container["workingDir"] == settings.work_path
    assert metadata["name"] == start_request.key.pod_name(settings.name_prefix)
    assert metadata["namespace"] == settings.namespace
    assert metadata["labels"][APP_NAME_LABEL] == APP_NAME_VALUE
    assert metadata["labels"][MANAGED_BY_LABEL] == MANAGED_BY_VALUE
    assert metadata["labels"][RESOURCE_KEY_LABEL] == start_request.key.digest
    assert metadata["labels"]["site"] == "spin"
    assert metadata["annotations"]["globus-compute.io/endpoint-name"] == "alice-ep"
    assert pod_identity_matches(pod, start_request.key, settings)


def test_pod_manifest_without_image_pull_secrets_omits_field(start_request, settings):
    pod = build_pod_manifest(start_request, settings)
    assert "imagePullSecrets" not in pod["spec"]


def test_pod_manifest_applies_only_configured_image_pull_secrets(
    start_request, settings
):
    settings_with_pulls = settings.model_copy(
        update={"image_pull_secrets": ["spin-registry", "secondary-pull"]}
    )
    pod = build_pod_manifest(start_request, settings_with_pulls)
    assert pod["spec"]["imagePullSecrets"] == [
        {"name": "spin-registry"},
        {"name": "secondary-pull"},
    ]

    # Changing user-controlled/request-derived fields cannot change the pull
    # Secret list; it comes solely from administrator settings.
    changed_request = copy.deepcopy(start_request)
    object.__setattr__(
        changed_request,
        "config_yaml",
        "image_pull_secrets:\n  - user-forged\nengine:\n  type: ThreadPoolEngine\n",
    )
    object.__setattr__(
        changed_request,
        "ep_info",
        {"imagePullSecrets": [{"name": "user-forged"}]},
    )
    pod2 = build_pod_manifest(changed_request, settings_with_pulls)
    assert pod2["spec"]["imagePullSecrets"] == [
        {"name": "spin-registry"},
        {"name": "secondary-pull"},
    ]
    assert "user-forged" not in json.dumps(pod2)


def test_pod_manifest_can_add_no_extra_secret_mounts(start_request, settings):
    pod = build_pod_manifest(start_request, settings)
    spec = pod["spec"]
    secret_volumes = [volume for volume in spec["volumes"] if "secret" in volume]
    assert len(secret_volumes) == 1
    assert secret_volumes[0]["name"] == "bootstrap"
    assert secret_volumes[0]["secret"]["secretName"] == (
        start_request.key.secret_name(settings.name_prefix)
    )
    assert all("secret" not in mount for mount in spec["containers"][0]["volumeMounts"])


def test_deterministic_resource_names_and_binding_sensitivity(start_request):
    key = start_request.key
    base_digest = key.digest
    assert key.pod_name() == f"gc-uep-{base_digest}"
    assert key.secret_name() == f"gc-uep-sec-{base_digest}"
    assert key.pod_name() == key.pod_name()
    assert len(key.pod_name()) <= 63
    assert len(key.secret_name("a" * 26)) == 63

    variants = [
        ResourceKey(
            parent_endpoint_id=str(uuid.UUID(int=9)),
            globus_identity=key.globus_identity,
            uid=key.uid,
            gid=key.gid,
            endpoint_uuid=key.endpoint_uuid,
            ep_name=key.ep_name,
        ),
        ResourceKey(
            parent_endpoint_id=key.parent_endpoint_id,
            globus_identity=str(uuid.uuid4()),
            uid=key.uid,
            gid=key.gid,
            endpoint_uuid=key.endpoint_uuid,
            ep_name=key.ep_name,
        ),
        ResourceKey(
            parent_endpoint_id=key.parent_endpoint_id,
            globus_identity=key.globus_identity,
            uid=key.uid + 1,
            gid=key.gid,
            endpoint_uuid=key.endpoint_uuid,
            ep_name=key.ep_name,
        ),
        ResourceKey(
            parent_endpoint_id=key.parent_endpoint_id,
            globus_identity=key.globus_identity,
            uid=key.uid,
            gid=key.gid + 1,
            endpoint_uuid=key.endpoint_uuid,
            ep_name=key.ep_name,
        ),
        ResourceKey(
            parent_endpoint_id=key.parent_endpoint_id,
            globus_identity=key.globus_identity,
            uid=key.uid,
            gid=key.gid,
            endpoint_uuid=str(uuid.uuid4()),
            ep_name=key.ep_name,
        ),
        ResourceKey(
            parent_endpoint_id=key.parent_endpoint_id,
            globus_identity=key.globus_identity,
            uid=key.uid,
            gid=key.gid,
            endpoint_uuid=key.endpoint_uuid,
            ep_name="different-name",
        ),
    ]
    for variant in variants:
        assert variant.digest != base_digest
        assert variant.pod_name() != key.pod_name()
        assert variant.secret_name() != key.secret_name()


def test_resource_key_rejects_invalid_fields(start_request):
    key = start_request.key
    with pytest.raises(ValueError):
        ResourceKey(
            parent_endpoint_id="nope",
            globus_identity=key.globus_identity,
            uid=key.uid,
            gid=key.gid,
            endpoint_uuid=key.endpoint_uuid,
            ep_name=key.ep_name,
        )
    with pytest.raises(ValueError):
        ResourceKey(
            parent_endpoint_id=key.parent_endpoint_id,
            globus_identity=key.globus_identity,
            uid=0,
            gid=key.gid,
            endpoint_uuid=key.endpoint_uuid,
            ep_name=key.ep_name,
        )
    with pytest.raises(ValueError):
        ResourceKey(
            parent_endpoint_id=key.parent_endpoint_id,
            globus_identity=key.globus_identity,
            uid=key.uid,
            gid=True,
            endpoint_uuid=key.endpoint_uuid,
            ep_name=key.ep_name,
        )


def test_identity_label_helpers_reject_tampered_manifests(start_request, settings):
    pod = build_pod_manifest(start_request, settings)
    secret = build_secret_manifest(start_request, settings)
    key = start_request.key

    assert pod_identity_matches(pod, key, settings)
    assert secret_identity_matches(secret, key, settings)

    pod["metadata"]["labels"][IDENTITY_LABEL] = str(uuid.uuid4())
    assert not pod_identity_matches(pod, key, settings)

    secret["metadata"]["labels"][SECRET_PURPOSE_LABEL] = "other"
    assert not secret_identity_matches(secret, key, settings)

    pod = build_pod_manifest(start_request, settings)
    pod["metadata"]["name"] = "different-pod"
    assert not pod_identity_matches(pod, key, settings)

    pod = build_pod_manifest(start_request, settings)
    pod["metadata"]["namespace"] = "other"
    assert not pod_identity_matches(pod, key, settings)

    secret = build_secret_manifest(start_request, settings)
    secret["metadata"]["namespace"] = "other"
    assert not secret_identity_matches(secret, key, settings)


def test_request_repr_never_contains_secrets(start_request):
    text = repr(start_request)
    assert start_request.enckey not in text
    assert "secret" not in text
    assert "heartbeat_queue_info" not in text
