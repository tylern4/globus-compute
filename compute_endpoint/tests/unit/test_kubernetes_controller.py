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
from globus_compute_endpoint.endpoint.kubernetes_backend.records import (
    KubernetesAPIError,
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
            # an incomplete status returned by the Kubernetes client.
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


def decrypt_secret(secret: dict) -> dict:
    bootstrap = json.loads(secret["stringData"][BOOTSTRAP_FILE])
    token = secret["stringData"][CREDENTIALS_FILE]
    return json.loads(Fernet(bootstrap["enckey"]).decrypt(token.encode()))


def test_start_creates_secret_then_pod(controller, fake_api, settings, mapped_identity):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)

    controller.start(request)

    pod_name = key.pod_name(settings.name_prefix)
    secret_name = key.secret_name(settings.name_prefix)
    assert [call[0] for call in fake_api.calls][:3] == [
        "read_pod",
        "read_secret",
        "create_secret",
    ]
    secret = fake_api.secrets[(settings.namespace, secret_name)]
    assert json.loads(secret["stringData"][BOOTSTRAP_FILE])["ep_info"] == {
        "tag": "first"
    }
    assert decrypt_secret(secret) == {"amqp_creds": request.amqp_creds}
    pod = fake_api.pods[(settings.namespace, pod_name)]
    assert pod["spec"]["imagePullSecrets"] == [{"name": "pull-a"}, {"name": "pull-b"}]
    assert pod["spec"]["containers"][0]["securityContext"]["runAsUser"] == 12345


def test_start_refuses_orphan_without_touching_secret(
    controller, fake_api, settings, mapped_identity
):
    request = make_request(mapped_identity, make_key(mapped_identity))
    KubernetesPodController(settings, core_api=fake_api).start(request)

    with pytest.raises(KubernetesResourceConflict, match="adoption"):
        controller.start(request)

    assert len(fake_api.names_for_op("create_secret")) == 1
    assert len(fake_api.names_for_op("replace_secret")) == 0


def test_update_replaces_secret_without_recreating_pod(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    controller.start(make_request(mapped_identity, key, tag="first"))
    pod_before = copy.deepcopy(
        fake_api.pods[(settings.namespace, key.pod_name(settings.name_prefix))]
    )

    controller.update(make_request(mapped_identity, key, tag="second"))

    assert len(fake_api.names_for_op("create_pod")) == 1
    assert (
        fake_api.pods[(settings.namespace, key.pod_name(settings.name_prefix))]
        == pod_before
    )
    secret = fake_api.secrets[
        (settings.namespace, key.secret_name(settings.name_prefix))
    ]
    assert decrypt_secret(secret)["amqp_creds"]["tag"] == "second"


def test_update_recreates_missing_pod_and_cleans_up_failed_start(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    controller.start(request)
    fake_api.pods.pop((settings.namespace, key.pod_name(settings.name_prefix)))
    controller.update(request)
    assert len(fake_api.names_for_op("create_pod")) == 2

    fake_api.pods.pop((settings.namespace, key.pod_name(settings.name_prefix)))
    fake_api.fail_next["create_pod"].append(FakeApiException(500, "boom"))
    with pytest.raises(KubernetesAPIError, match="create Pod"):
        controller.update(request)
    assert (
        settings.namespace,
        key.secret_name(settings.name_prefix),
    ) not in fake_api.secrets


def test_start_cleans_up_secret_when_pod_creation_fails(
    controller, fake_api, settings, mapped_identity
):
    fake_api.fail_next["create_pod"].append(FakeApiException(500, "boom"))
    request = make_request(mapped_identity, make_key(mapped_identity))
    with pytest.raises(KubernetesAPIError):
        controller.start(request)
    assert fake_api.pods == {}
    assert fake_api.secrets == {}


def test_poll_phases_and_terminal_details(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    pod_name = key.pod_name(settings.name_prefix)
    controller.start(make_request(mapped_identity, key))

    for phase in (PodState.PENDING, PodState.RUNNING, PodState.DELETING):
        pod_phase(fake_api, settings.namespace, pod_name, phase.value)
        if phase == PodState.DELETING:
            fake_api.pods[(settings.namespace, pod_name)]["metadata"][
                "deletionTimestamp"
            ] = "2026-01-01T00:00:00Z"
        assert controller.poll()[0].state == phase

    fake_api.pods[(settings.namespace, pod_name)]["metadata"].pop("deletionTimestamp")
    pod_phase(
        fake_api,
        settings.namespace,
        pod_name,
        "Failed",
        exit_code=3,
        reason="Error",
        message="failed",
    )
    event = controller.poll()[0]
    assert (event.state, event.exit_code, event.reason, event.message) == (
        PodState.FAILED,
        3,
        "Error",
        "failed",
    )
    assert event.is_terminal and not event.is_clean_exit
    assert controller.poll() == []


def test_poll_recognizes_succeeded_and_zero_exit_as_clean(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    controller.start(make_request(mapped_identity, key))
    pod_phase(
        fake_api, settings.namespace, key.pod_name(settings.name_prefix), "Succeeded"
    )
    assert controller.poll()[0].is_clean_exit
    controller.stop(key)

    controller.start(make_request(mapped_identity, key))
    pod_phase(
        fake_api,
        settings.namespace,
        key.pod_name(settings.name_prefix),
        "Failed",
        exit_code=0,
    )
    assert controller.poll()[0].is_clean_exit


def test_poll_missing_and_api_error(controller, fake_api, settings, mapped_identity):
    key = make_key(mapped_identity)
    controller.start(make_request(mapped_identity, key))
    fake_api.fail_next["read_pod"].append(FakeApiException(500, "boom"))
    assert controller.poll()[0].state == PodState.UNKNOWN

    fake_api.pods.pop((settings.namespace, key.pod_name(settings.name_prefix)))
    event = controller.poll()[0]
    assert event.state == PodState.MISSING and event.is_terminal
    assert controller.poll() == []


def test_poll_startup_timeout(controller, fake_api, settings, mapped_identity):
    key = make_key(mapped_identity)
    controller._clock = lambda: 0.0
    controller.start(make_request(mapped_identity, key))
    controller._clock = lambda: 11.0
    event = controller.poll()[0]
    assert event.state == PodState.FAILED
    assert event.reason == "StartupTimeout"


def test_stop_deletes_resources_and_tolerates_failures(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    controller.start(make_request(mapped_identity, key))
    controller.stop(key)
    assert fake_api.pods == {}
    assert fake_api.secrets == {}

    controller.start(make_request(mapped_identity, key))
    fake_api.fail_next["delete_pod"].append(FakeApiException(500, "boom"))
    fake_api.fail_next["delete_secret"].append(FakeApiException(500, "boom"))
    controller.stop(key)
    assert key.pod_name(settings.name_prefix) in {name for _, name in fake_api.pods}
    assert controller._created_at == {}


def test_api_errors_do_not_expose_response_body(
    controller, fake_api, settings, mapped_identity
):
    fake_api.fail_next["read_pod"].append(FakeApiException(500, "credentials in body"))
    with pytest.raises(KubernetesAPIError) as exc_info:
        controller.start(make_request(mapped_identity, make_key(mapped_identity)))
    assert "HTTP 500" in str(exc_info.value)
    assert "credentials in body" not in str(exc_info.value)
