from __future__ import annotations

import copy
import json
import uuid
from collections import defaultdict

import pytest
from cryptography.fernet import Fernet
from globus_compute_endpoint.endpoint.kubernetes_backend.bootstrap import (
    BOOTSTRAP_FILE,
    CREDENTIALS_FILE,
)
from globus_compute_endpoint.endpoint.kubernetes_backend.config import (
    KubernetesSettings,
)
from globus_compute_endpoint.endpoint.kubernetes_backend.controller import (
    KubernetesPodController,
)
from globus_compute_endpoint.endpoint.kubernetes_backend.identity_mapper import (
    KubernetesMappedIdentity,
    PodUser,
)
from globus_compute_endpoint.endpoint.kubernetes_backend.pod import build_pod_manifest
from globus_compute_endpoint.endpoint.kubernetes_backend.records import (
    KubernetesAPIError,
    KubernetesOwnershipError,
    KubernetesResourceConflict,
    KubernetesStartRequest,
    PodState,
    ResourceKey,
)
from kubernetes import client as k8s_client


class FakeApiException(Exception):
    def __init__(self, status: int, reason: str = "fake"):
        self.status = status
        self.reason = reason
        super().__init__(f"HTTP {status}: {reason}")


class FakeCoreV1Api:
    """Minimal synchronous stand-in for namespaced CoreV1 API calls."""

    def __init__(self):
        self.pods: dict[tuple[str, str], dict] = {}
        self.secrets: dict[tuple[str, str], dict] = {}
        self.calls: list[tuple] = []
        self.fail_next: dict[str, list[Exception]] = defaultdict(list)
        self.resource_version = 0

    def _maybe_fail(self, op: str) -> None:
        if self.fail_next[op]:
            raise self.fail_next[op].pop(0)

    def _next_rv(self) -> str:
        self.resource_version += 1
        return str(self.resource_version)

    def _store(self, store: dict, namespace: str, body: dict, *, create: bool):
        metadata = dict(body.get("metadata") or {})
        name = metadata["name"]
        key = (namespace, name)
        if create and key in store:
            raise FakeApiException(409, "AlreadyExists")
        if not create:
            existing = store.get(key)
            if existing is None:
                raise FakeApiException(404, "NotFound")
            expected = existing.get("metadata", {}).get("resourceVersion")
            supplied = metadata.get("resourceVersion")
            if expected is not None and supplied != expected:
                raise FakeApiException(409, "Conflict")
        metadata["namespace"] = namespace
        metadata["resourceVersion"] = self._next_rv()
        body = copy.deepcopy(body)
        body["metadata"] = metadata
        store[key] = body
        return copy.deepcopy(body)

    def _read(self, store: dict, namespace: str, name: str):
        value = store.get((namespace, name))
        if value is None:
            raise FakeApiException(404, "NotFound")
        if isinstance(value, (k8s_client.V1Pod, k8s_client.V1Secret)):
            return copy.deepcopy(value)
        model = k8s_client.V1Pod if store is self.pods else k8s_client.V1Secret
        return model.from_dict(copy.deepcopy(value))

    def create_namespaced_secret(self, namespace, body):
        self.calls.append(("create_secret", namespace, copy.deepcopy(body)))
        self._maybe_fail("create_secret")
        return self._store(self.secrets, namespace, body, create=True)

    def read_namespaced_secret(self, name, namespace):
        self.calls.append(("read_secret", namespace, name))
        self._maybe_fail("read_secret")
        return self._read(self.secrets, namespace, name)

    def replace_namespaced_secret(self, name, namespace, body):
        self.calls.append(("replace_secret", namespace, name, copy.deepcopy(body)))
        self._maybe_fail("replace_secret")
        return self._store(self.secrets, namespace, body, create=False)

    def delete_namespaced_secret(self, name, namespace):
        self.calls.append(("delete_secret", namespace, name))
        self._maybe_fail("delete_secret")
        key = (namespace, name)
        if key not in self.secrets:
            raise FakeApiException(404, "NotFound")
        return self.secrets.pop(key)

    def create_namespaced_pod(self, namespace, body):
        self.calls.append(("create_pod", namespace, copy.deepcopy(body)))
        self._maybe_fail("create_pod")
        pod = self._store(self.pods, namespace, body, create=True)
        if "status" not in pod:
            pod["status"] = {"phase": "Pending"}
            self.pods[(namespace, body["metadata"]["name"])] = copy.deepcopy(pod)
        return pod

    def read_namespaced_pod(self, name, namespace):
        self.calls.append(("read_pod", namespace, name))
        self._maybe_fail("read_pod")
        return self._read(self.pods, namespace, name)

    def delete_namespaced_pod(
        self,
        name,
        namespace,
        grace_period_seconds=None,
        propagation_policy=None,
    ):
        self.calls.append(
            (
                "delete_pod",
                namespace,
                name,
                grace_period_seconds,
                propagation_policy,
            )
        )
        self._maybe_fail("delete_pod")
        key = (namespace, name)
        if key not in self.pods:
            raise FakeApiException(404, "NotFound")
        return self.pods.pop(key)

    def names_for_op(self, op: str) -> list[tuple]:
        return [call for call in self.calls if call[0] == op]


@pytest.fixture
def fake_api():
    return FakeCoreV1Api()


@pytest.fixture
def settings():
    return KubernetesSettings(
        namespace="spin",
        image="registry.nersc.gov/gc/uep:1",
        name_prefix="uep",
        pod_start_timeout_s=10,
        pod_delete_grace_period_s=7,
        image_pull_secrets=["pull-a", "pull-b"],
    )


@pytest.fixture
def mapped_identity():
    return KubernetesMappedIdentity(
        globus_identity=str(uuid.uuid4()),
        poduser=PodUser(uid=12345, gid=23456, supplemental_groups=(34567,)),
    )


@pytest.fixture
def controller(settings, fake_api):
    return KubernetesPodController(
        settings,
        str(uuid.UUID(int=1)),
        core_api=fake_api,
        clock=lambda: 100.0,
    )


def make_key(mapped_identity, *, parent=None, ep_name="alice-ep", uep_uuid=None):
    return ResourceKey(
        parent_endpoint_id=parent or str(uuid.UUID(int=1)),
        globus_identity=mapped_identity.globus_identity,
        uid=mapped_identity.poduser.uid,
        gid=mapped_identity.poduser.gid,
        endpoint_uuid=uep_uuid or str(uuid.UUID(int=2)),
        ep_name=ep_name,
    )


def make_request(
    mapped_identity,
    key,
    *,
    tag="first",
    allowed_functions=None,
):
    return KubernetesStartRequest(
        key=key,
        ep_name=key.ep_name,
        identity=mapped_identity,
        config_yaml=(
            "engine:\n  type: ThreadPoolEngine\n  provider:\n    type: LocalProvider\n"
        ),
        amqp_creds={
            "endpoint_id": key.endpoint_uuid,
            "tag": tag,
            "heartbeat_queue_info": {
                "connection_url": f"amqp://user:{tag}-secret@example.invalid",
                "queue": "hb",
                "queue_publish_kwargs": {"exchange": "ex", "routing_key": "rk"},
            },
        },
        enckey=Fernet.generate_key().decode(),
        allowed_functions=allowed_functions,
        ep_info={"tag": tag},
    )


def pod_phase(
    fake_api,
    namespace,
    pod_name,
    phase,
    *,
    exit_code=None,
    reason=None,
    message=None,
):
    pod = fake_api.pods[(namespace, pod_name)]
    pod["status"] = {"phase": phase}
    if exit_code is not None or reason is not None or message is not None:
        terminated = {}
        if exit_code is not None:
            terminated["exitCode"] = exit_code
        else:
            # The client model requires this field; clear it below to exercise
            # the controller's defensive handling of an incomplete status.
            terminated["exitCode"] = 0
        if reason is not None:
            terminated["reason"] = reason
        if message is not None:
            terminated["message"] = message
        pod["status"]["containerStatuses"] = [
            {
                "name": "user-endpoint",
                "state": {"terminated": terminated},
                "image": pod["spec"]["containers"][0]["image"],
                "imageID": "test-image-id",
                "ready": False,
                "restartCount": 0,
            }
        ]
        if exit_code is None:
            model = k8s_client.V1Pod.from_dict(pod)
            terminated = model.status.container_statuses[0].state.terminated
            terminated.__dict__["exit_code"] = None
            fake_api.pods[(namespace, pod_name)] = model


def decrypt_secret(secret: dict, key_name: str) -> dict:
    bootstrap = json.loads(secret["stringData"][BOOTSTRAP_FILE])
    token = secret["stringData"][CREDENTIALS_FILE]
    return json.loads(Fernet(bootstrap["enckey"]).decrypt(token.encode()))


def test_real_v1pod_is_accepted_through_lifecycle(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key, tag="first")
    controller.start(request)
    pod_name = key.pod_name(settings.name_prefix)

    manifest = build_pod_manifest(request, settings)
    manifest["status"] = {"phase": "Pending"}
    real_pod = k8s_client.V1Pod.from_dict(manifest)
    # The API omits these false fields; the Python client then returns None.
    real_pod.spec.host_network = None
    real_pod.spec.host_pid = None
    real_pod.spec.host_ipc = None
    fake_api.pods[(settings.namespace, pod_name)] = real_pod

    assert controller._pod_is_owned(
        real_pod.to_dict(), key, mapped_identity.poduser.supplemental_groups
    )
    events = controller.poll()
    assert [event.state for event in events] == [PodState.PENDING]

    result = controller.update(make_request(mapped_identity, key, tag="second"))
    assert result.updated is True
    assert not result.created

    controller.stop(key)
    assert (settings.namespace, pod_name) not in fake_api.pods
    assert (settings.namespace, key.secret_name(settings.name_prefix)) not in (
        fake_api.secrets
    )


@pytest.mark.parametrize("field", ("value", "valueFrom"))
def test_real_v1pod_rejects_environment_tampering(
    controller, settings, mapped_identity, field
):
    key = make_key(mapped_identity)
    manifest = build_pod_manifest(make_request(mapped_identity, key), settings)
    env = manifest["spec"]["containers"][0]["env"][0]
    if field == "value":
        env["value"] = "tampered"
    else:
        env["valueFrom"] = {"fieldRef": {"fieldPath": "metadata.name"}}

    real_pod = k8s_client.V1Pod.from_dict(manifest)

    assert not controller._pod_is_owned(
        real_pod.to_dict(), key, mapped_identity.poduser.supplemental_groups
    )


def test_start_creates_secret_then_pod(controller, fake_api, settings, mapped_identity):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)

    result = controller.start(request)

    assert result.key == key
    assert result.pod_name == key.pod_name(settings.name_prefix)
    assert result.secret_name == key.secret_name(settings.name_prefix)
    assert result.state == PodState.PENDING
    assert result.created is True
    assert result.updated is False
    assert [call[0] for call in fake_api.calls][:2] == [
        "read_pod",
        "create_secret",
    ]
    assert fake_api.names_for_op("create_pod")
    secret = fake_api.secrets[(settings.namespace, result.secret_name)]
    pod = fake_api.pods[(settings.namespace, result.pod_name)]
    assert json.loads(secret["stringData"][BOOTSTRAP_FILE])["ep_info"] == {
        "tag": "first"
    }
    assert decrypt_secret(secret, BOOTSTRAP_FILE) == {"amqp_creds": request.amqp_creds}
    assert pod["spec"]["imagePullSecrets"] == [
        {"name": "pull-a"},
        {"name": "pull-b"},
    ]
    assert pod["spec"]["containers"][0]["securityContext"]["runAsUser"] == 12345
    assert controller.managed_keys() == (key,)


def test_start_refuses_orphan_pod_without_adoption(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    first_controller = KubernetesPodController(
        settings,
        controller.parent_endpoint_id,
        core_api=fake_api,
        clock=lambda: 100.0,
    )
    first_controller.start(request)
    create_secret_count = len(fake_api.names_for_op("create_secret"))

    second_controller = KubernetesPodController(
        settings,
        controller.parent_endpoint_id,
        core_api=fake_api,
        clock=lambda: 100.0,
    )
    with pytest.raises(KubernetesResourceConflict, match="adoption"):
        second_controller.start(request)

    assert len(fake_api.names_for_op("create_secret")) == create_secret_count
    assert second_controller.managed_keys() == ()


def test_start_rejects_foreign_pod_with_wrong_binding(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    pod_name = key.pod_name(settings.name_prefix)
    foreign_pod = build_pod_manifest(request, settings)
    foreign_pod["metadata"]["labels"] = {"globus-compute.io/identity": "foreign"}
    fake_api.pods[(settings.namespace, pod_name)] = foreign_pod

    with pytest.raises(KubernetesOwnershipError):
        controller.start(request)
    assert not fake_api.names_for_op("create_secret")
    assert not fake_api.names_for_op("create_pod")
    assert (settings.namespace, pod_name) in fake_api.pods
    assert controller.managed_keys() == ()


def test_start_reuses_existing_matching_secret_after_verification(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    secret_name = key.secret_name(settings.name_prefix)
    fake_api.secrets[(settings.namespace, secret_name)] = {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {
            "name": secret_name,
            "namespace": settings.namespace,
            "labels": {
                **key.labels(settings.name_prefix),
                "globus-compute.io/secret-purpose": "user-endpoint-bootstrap",
            },
            "resourceVersion": "77",
        },
        "type": "Opaque",
        "stringData": {
            BOOTSTRAP_FILE: "old",
            CREDENTIALS_FILE: "old",
        },
    }

    result = controller.start(request)

    assert result.created is True
    assert result.updated is True
    replaces = fake_api.names_for_op("replace_secret")
    assert replaces
    assert replaces[0][3]["metadata"]["resourceVersion"] == "77"
    secret = fake_api.secrets[(settings.namespace, secret_name)]
    assert decrypt_secret(secret, BOOTSTRAP_FILE) == {"amqp_creds": request.amqp_creds}


def test_start_rejects_existing_secret_with_different_binding(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    secret_name = key.secret_name(settings.name_prefix)
    fake_api.secrets[(settings.namespace, secret_name)] = {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {
            "name": secret_name,
            "namespace": settings.namespace,
            "labels": {"globus-compute.io/identity": "foreign"},
            "resourceVersion": "1",
        },
        "type": "Opaque",
        "stringData": {},
    }

    with pytest.raises(KubernetesOwnershipError):
        controller.start(request)
    assert not fake_api.names_for_op("create_pod")


def test_start_rejects_foreign_secret_type(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    secret_name = key.secret_name(settings.name_prefix)
    fake_api.secrets[(settings.namespace, secret_name)] = {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {
            "name": secret_name,
            "namespace": settings.namespace,
            "labels": {
                **key.labels(settings.name_prefix),
                "globus-compute.io/secret-purpose": "user-endpoint-bootstrap",
            },
            "resourceVersion": "1",
        },
        "type": "kubernetes.io/tls",
        "stringData": {},
    }

    with pytest.raises(KubernetesOwnershipError, match="type"):
        controller.start(request)


def test_update_refreshes_secret_without_recreating_pod(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request1 = make_request(mapped_identity, key, tag="first")
    request2 = make_request(mapped_identity, key, tag="second")
    secret_name = key.secret_name(settings.name_prefix)
    pod_name = key.pod_name(settings.name_prefix)

    controller.start(request1)
    pod_before = copy.deepcopy(fake_api.pods[(settings.namespace, pod_name)])
    original_rv = fake_api.secrets[(settings.namespace, secret_name)]["metadata"][
        "resourceVersion"
    ]

    result = controller.update(request2)

    assert result.created is False
    assert result.updated is True
    assert result.state == PodState.PENDING
    assert len(fake_api.names_for_op("create_pod")) == 1
    assert (
        fake_api.secrets[(settings.namespace, secret_name)]["metadata"][
            "resourceVersion"
        ]
        != original_rv
    )
    assert fake_api.pods[(settings.namespace, pod_name)] == pod_before
    replaced = fake_api.names_for_op("replace_secret")[-1]
    assert replaced[3]["metadata"]["resourceVersion"] == original_rv
    assert decrypt_secret(
        fake_api.secrets[(settings.namespace, secret_name)], BOOTSTRAP_FILE
    ) == {"amqp_creds": request2.amqp_creds}


def test_update_does_not_rotate_secret_for_tampered_pod(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request1 = make_request(mapped_identity, key, tag="first")
    request2 = make_request(mapped_identity, key, tag="second")
    controller.start(request1)
    pod_name = key.pod_name(settings.name_prefix)
    secret_name = key.secret_name(settings.name_prefix)
    fake_api.pods[(settings.namespace, pod_name)]["spec"]["securityContext"][
        "runAsUser"
    ] = 1
    secret_before = copy.deepcopy(fake_api.secrets[(settings.namespace, secret_name)])

    with pytest.raises(KubernetesOwnershipError):
        controller.update(request2)

    assert not fake_api.names_for_op("replace_secret")
    assert fake_api.secrets[(settings.namespace, secret_name)] == secret_before
    assert key in controller.managed_keys()


def test_update_recreates_missing_pod_explicitly(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    controller.start(request)
    pod_name = key.pod_name(settings.name_prefix)
    fake_api.pods.pop((settings.namespace, pod_name))

    result = controller.update(request)

    assert result.created is True
    assert result.updated is True
    assert result.state == PodState.PENDING
    assert len(fake_api.names_for_op("create_pod")) == 2
    assert (settings.namespace, pod_name) in fake_api.pods


def test_update_manifest_failure_does_not_touch_existing_secret(
    controller, fake_api, settings, mapped_identity, monkeypatch
):
    key = make_key(mapped_identity)
    controller.start(make_request(mapped_identity, key, tag="first"))
    secret_name = key.secret_name(settings.name_prefix)
    secret_before = copy.deepcopy(fake_api.secrets[(settings.namespace, secret_name)])
    fake_api.pods.pop((settings.namespace, key.pod_name(settings.name_prefix)))

    def _boom(*args, **kwargs):
        raise ValueError("cannot build pod")

    monkeypatch.setattr(
        "globus_compute_endpoint.endpoint.kubernetes_backend.controller"
        ".build_pod_manifest",
        _boom,
    )
    with pytest.raises(ValueError, match="cannot build pod"):
        controller.update(make_request(mapped_identity, key, tag="second"))

    assert fake_api.secrets[(settings.namespace, secret_name)] == secret_before
    assert len(fake_api.names_for_op("create_secret")) == 1
    assert not fake_api.names_for_op("replace_secret")
    assert key in controller.managed_keys()


def test_update_manifest_failure_does_not_create_secret(
    controller, fake_api, settings, mapped_identity, monkeypatch
):
    key = make_key(mapped_identity)
    controller.start(make_request(mapped_identity, key, tag="first"))
    secret_name = key.secret_name(settings.name_prefix)
    fake_api.pods.pop((settings.namespace, key.pod_name(settings.name_prefix)))
    fake_api.secrets.pop((settings.namespace, secret_name))

    def _boom(*args, **kwargs):
        raise ValueError("cannot build pod")

    monkeypatch.setattr(
        "globus_compute_endpoint.endpoint.kubernetes_backend.controller"
        ".build_pod_manifest",
        _boom,
    )
    with pytest.raises(ValueError, match="cannot build pod"):
        controller.update(make_request(mapped_identity, key, tag="second"))

    assert (settings.namespace, secret_name) not in fake_api.secrets
    assert len(fake_api.names_for_op("create_secret")) == 1
    assert key in controller.managed_keys()


def test_update_missing_pod_creation_failure_cleans_up_new_secret(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    controller.start(make_request(mapped_identity, key, tag="first"))
    pod_name = key.pod_name(settings.name_prefix)
    secret_name = key.secret_name(settings.name_prefix)
    fake_api.pods.pop((settings.namespace, pod_name))
    fake_api.secrets.pop((settings.namespace, secret_name))
    fake_api.fail_next["create_pod"].append(FakeApiException(500, "boom"))

    with pytest.raises(KubernetesAPIError):
        controller.update(make_request(mapped_identity, key, tag="second"))

    assert (settings.namespace, pod_name) not in fake_api.pods
    assert (settings.namespace, secret_name) not in fake_api.secrets
    assert len(fake_api.names_for_op("delete_secret")) == 1
    assert key in controller.managed_keys()


def test_update_accepts_pending_pod_as_active(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    controller.start(request)
    assert key in controller.managed_keys()
    pod_phase(
        fake_api, settings.namespace, key.pod_name(settings.name_prefix), "Pending"
    )

    result = controller.update(make_request(mapped_identity, key, tag="next"))

    assert result.state == PodState.PENDING
    assert result.created is False
    assert key in controller.managed_keys()


def test_poll_reports_pending_running_and_deleting(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    controller.start(request)
    pod_name = key.pod_name(settings.name_prefix)

    events = controller.poll()
    assert len(events) == 1
    assert events[0].state == PodState.PENDING
    assert not events[0].is_terminal

    pod_phase(fake_api, settings.namespace, pod_name, "Running")
    events = controller.poll()
    assert events[0].state == PodState.RUNNING

    fake_api.pods[(settings.namespace, pod_name)]["metadata"]["deletionTimestamp"] = (
        "2026-01-01T00:00:00Z"
    )
    events = controller.poll()
    assert events[0].state == PodState.DELETING
    assert key in controller.managed_keys()


def test_poll_startup_timeout_fails_and_stops_managing(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    controller._clock = lambda: 0.0
    controller.start(request)
    pod_name = key.pod_name(settings.name_prefix)
    pod_phase(fake_api, settings.namespace, pod_name, "Pending")

    controller._clock = lambda: 11.0
    events = controller.poll()

    assert len(events) == 1
    assert events[0].state == PodState.FAILED
    assert events[0].reason == "StartupTimeout"
    assert events[0].is_terminal
    assert not events[0].is_clean_exit
    assert key not in controller.managed_keys()


@pytest.mark.parametrize(
    "phase,exit_code,expected_clean",
    (
        ("Succeeded", 0, True),
        ("Failed", 0, True),
        ("Failed", 3, False),
        ("Failed", None, False),
    ),
)
def test_poll_terminal_events_and_clean_exit_classification(
    controller,
    fake_api,
    settings,
    mapped_identity,
    phase,
    exit_code,
    expected_clean,
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    controller.start(request)
    pod_name = key.pod_name(settings.name_prefix)
    pod_phase(
        fake_api,
        settings.namespace,
        pod_name,
        phase,
        exit_code=exit_code,
        reason="Completed" if exit_code == 0 else "Error",
        message="done",
    )

    events = controller.poll()

    assert len(events) == 1
    event = events[0]
    assert event.state == PodState(phase)
    assert event.exit_code == exit_code
    assert event.reason == ("Completed" if exit_code == 0 else "Error")
    assert event.message == "done"
    assert event.is_terminal
    assert event.is_clean_exit is expected_clean
    assert key not in controller.managed_keys()
    assert controller.poll() == []


def test_poll_missing_pod_is_terminal_missing_event(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    controller.start(make_request(mapped_identity, key))
    fake_api.pods.pop((settings.namespace, key.pod_name(settings.name_prefix)))

    events = controller.poll()

    assert len(events) == 1
    assert events[0].state == PodState.MISSING
    assert events[0].reason == "NotFound"
    assert events[0].is_terminal
    assert key not in controller.managed_keys()


def test_poll_ownership_mismatch_is_not_owned_and_not_deleted(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    controller.start(make_request(mapped_identity, key))
    pod_name = key.pod_name(settings.name_prefix)
    pod = fake_api.pods[(settings.namespace, pod_name)]
    pod["metadata"]["labels"]["globus-compute.io/uid"] = "99999"

    events = controller.poll()

    assert len(events) == 1
    assert events[0].state == PodState.FAILED
    assert events[0].reason == "OwnershipMismatch"
    assert events[0].owned is False
    assert key not in controller.managed_keys()
    assert (settings.namespace, pod_name) in fake_api.pods


@pytest.mark.parametrize(
    "mutate",
    (
        lambda pod: pod["spec"]["securityContext"].update({"runAsUser": 1}),
        lambda pod: pod["spec"]["containers"][0]["securityContext"].update(
            {"allowPrivilegeEscalation": True}
        ),
        lambda pod: pod["spec"]["containers"][0]["securityContext"].update(
            {"capabilities": {"drop": ["NET_RAW"]}}
        ),
        lambda pod: pod["spec"].update({"automountServiceAccountToken": True}),
        lambda pod: pod["spec"]["volumes"].append(
            {"name": "host", "hostPath": {"path": "/"}}
        ),
        lambda pod: pod["spec"]["containers"][0]["volumeMounts"].append(
            {"name": "extra", "mountPath": "/extra"}
        ),
        lambda pod: pod["spec"].update(
            {"imagePullSecrets": [{"name": "forged-pull-secret"}]}
        ),
        lambda pod: pod["metadata"].update({"namespace": "other"}),
        lambda pod: pod["spec"]["volumes"][0]["secret"].update(
            {"secretName": "other-secret"}
        ),
        lambda pod: pod["spec"]["containers"][0]["securityContext"].update(
            {"readOnlyRootFilesystem": False}
        ),
        lambda pod: pod["spec"]["securityContext"].update(
            {"supplementalGroups": [999]}
        ),
        lambda pod: pod["spec"]["containers"][0]["securityContext"][
            "capabilities"
        ].update({"add": ["NET_BIND_SERVICE"]}),
        lambda pod: pod["spec"]["containers"][0]["env"].append(
            {"name": "FORGED", "value": "yes"}
        ),
        lambda pod: pod["spec"]["containers"][0].update(
            {"envFrom": [{"secretRef": {"name": "other"}}]}
        ),
        lambda pod: pod["spec"]["containers"][0].update(
            {"args": ["--evil"], "workingDir": "/tmp"}
        ),
        lambda pod: pod["spec"]["containers"][0].update({"imagePullPolicy": "Always"}),
        lambda pod: pod["spec"]["containers"][0].update(
            {"ports": [{"containerPort": 8080}]}
        ),
        lambda pod: pod["spec"]["containers"][0]["volumeMounts"][0].update(
            {"subPath": "bootstrap.json"}
        ),
        lambda pod: pod["spec"]["containers"][0]["volumeMounts"][1].update(
            {"readOnly": True}
        ),
        lambda pod: pod["spec"].update({"serviceAccountName": "privileged"}),
    ),
)
def test_poll_rejects_tampered_pod_security(
    controller, fake_api, settings, mapped_identity, mutate
):
    key = make_key(mapped_identity)
    controller.start(make_request(mapped_identity, key))
    pod = fake_api.pods[(settings.namespace, key.pod_name(settings.name_prefix))]
    mutate(pod)

    events = controller.poll()

    assert len(events) == 1
    assert events[0].owned is False
    assert events[0].reason == "OwnershipMismatch"
    assert key not in controller.managed_keys()


def test_poll_api_error_keeps_binding_and_reports_unknown(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    controller.start(make_request(mapped_identity, key))
    fake_api.fail_next["read_pod"].append(FakeApiException(500, "boom"))

    events = controller.poll()

    assert len(events) == 1
    assert events[0].state == PodState.UNKNOWN
    assert events[0].reason == "APIError"
    assert not events[0].is_terminal
    assert key in controller.managed_keys()

    events = controller.poll()
    assert events[0].state == PodState.PENDING


def test_poll_with_no_managed_work_does_not_touch_client(settings, fake_api):
    controller = KubernetesPodController(
        settings,
        str(uuid.UUID(int=1)),
        core_api=fake_api,
    )
    assert controller.poll() == []
    assert fake_api.calls == []


def test_stop_deletes_pod_and_secret_and_tolerates_not_found(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    controller.start(request)
    pod_name = key.pod_name(settings.name_prefix)
    secret_name = key.secret_name(settings.name_prefix)

    controller.stop(key)
    assert (settings.namespace, pod_name) not in fake_api.pods
    assert (settings.namespace, secret_name) not in fake_api.secrets
    assert key not in controller.managed_keys()

    # Already gone: second stop must not raise on NotFound.
    controller.stop(key)
    delete_pod_calls = fake_api.names_for_op("delete_pod")
    assert len(delete_pod_calls) == 1
    assert delete_pod_calls[0][3] == settings.pod_delete_grace_period_s
    assert delete_pod_calls[0][4] == "Background"


def test_stop_does_not_delete_foreign_pod_or_secret(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    controller.start(request)
    pod_name = key.pod_name(settings.name_prefix)
    secret_name = key.secret_name(settings.name_prefix)
    fake_api.pods[(settings.namespace, pod_name)]["metadata"]["labels"][
        "globus-compute.io/identity"
    ] = "foreign"
    fake_api.secrets[(settings.namespace, secret_name)]["metadata"]["labels"][
        "globus-compute.io/identity"
    ] = "foreign"

    with pytest.raises(KubernetesOwnershipError):
        controller.stop(key)

    assert (settings.namespace, pod_name) in fake_api.pods
    assert (settings.namespace, secret_name) in fake_api.secrets


def test_stop_wraps_delete_api_errors(controller, fake_api, settings, mapped_identity):
    key = make_key(mapped_identity)
    controller.start(make_request(mapped_identity, key))
    fake_api.fail_next["delete_pod"].append(FakeApiException(500, "boom"))

    with pytest.raises(KubernetesAPIError, match="delete Pod"):
        controller.stop(key)

    assert key in controller.managed_keys()


def test_stop_wraps_delete_secret_api_errors(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    controller.start(make_request(mapped_identity, key))
    fake_api.fail_next["delete_secret"].append(FakeApiException(500, "boom"))

    with pytest.raises(KubernetesAPIError, match="delete Secret"):
        controller.stop(key)

    assert key in controller.managed_keys()


def test_stop_tolerate_errors_logs_and_continues_cleanup(
    controller, fake_api, settings, mapped_identity, caplog
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    controller.start(request)
    pod_name = key.pod_name(settings.name_prefix)
    secret_name = key.secret_name(settings.name_prefix)
    fake_api.fail_next["delete_pod"].append(FakeApiException(500, "boom"))

    controller.stop(key, tolerate_errors=True)

    assert (settings.namespace, pod_name) in fake_api.pods
    assert (settings.namespace, secret_name) not in fake_api.secrets
    assert key not in controller.managed_keys()


def test_delete_all_removes_all_managed_resources(
    controller, fake_api, settings, mapped_identity
):
    keys = []
    for ep_name in ("ep-a", "ep-b"):
        key = make_key(mapped_identity, ep_name=ep_name)
        keys.append(key)
        controller.start(make_request(mapped_identity, key, tag=ep_name))

    controller.delete_all()

    assert controller.managed_keys() == ()
    for key in keys:
        assert (
            settings.namespace,
            key.pod_name(settings.name_prefix),
        ) not in fake_api.pods
        assert (
            settings.namespace,
            key.secret_name(settings.name_prefix),
        ) not in fake_api.secrets


def test_start_cleans_up_new_secret_when_pod_creation_fails(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    fake_api.fail_next["create_pod"].append(FakeApiException(500, "boom"))

    with pytest.raises(KubernetesAPIError):
        controller.start(request)

    assert not fake_api.secrets
    assert key not in controller.managed_keys()


def test_start_keeps_preexisting_matching_secret_when_pod_creation_fails(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    secret_name = key.secret_name(settings.name_prefix)
    fake_api.secrets[(settings.namespace, secret_name)] = {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {
            "name": secret_name,
            "namespace": settings.namespace,
            "labels": {
                **key.labels(settings.name_prefix),
                "globus-compute.io/secret-purpose": "user-endpoint-bootstrap",
            },
            "resourceVersion": "1",
        },
        "type": "Opaque",
        "stringData": {BOOTSTRAP_FILE: "old", CREDENTIALS_FILE: "old"},
    }
    fake_api.fail_next["create_pod"].append(FakeApiException(500, "boom"))

    with pytest.raises(KubernetesAPIError):
        controller.start(request)

    assert (settings.namespace, secret_name) in fake_api.secrets
    assert key not in controller.managed_keys()


def test_replace_secret_retries_once_on_resource_version_conflict(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key, tag="first")
    controller.start(request)
    fake_api.fail_next["replace_secret"].append(FakeApiException(409, "Conflict"))
    retry_request = make_request(mapped_identity, key, tag="retry")

    result = controller.update(retry_request)

    assert result.updated is True
    assert len(fake_api.names_for_op("replace_secret")) == 2
    assert decrypt_secret(
        fake_api.secrets[(settings.namespace, key.secret_name(settings.name_prefix))],
        BOOTSTRAP_FILE,
    ) == {"amqp_creds": retry_request.amqp_creds}


def test_api_errors_are_wrapped_without_leaking_response_body(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    fake_api.fail_next["create_secret"].append(
        FakeApiException(500, "super secret response details")
    )

    with pytest.raises(KubernetesAPIError) as exc_info:
        controller.start(request)

    text = str(exc_info.value)
    assert "super secret response details" not in text
    assert "create Secret" in text
    assert "HTTP 500" in text
    assert type(exc_info.value).__name__ == "KubernetesAPIError"
