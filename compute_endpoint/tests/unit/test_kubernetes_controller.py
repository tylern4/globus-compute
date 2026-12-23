from __future__ import annotations

import copy
import json
import uuid
from collections import defaultdict
from unittest import mock

import pytest
from cryptography.fernet import Fernet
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
    KubernetesBackendError,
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
        self.request_timeouts: list[tuple[str, object]] = []
        self.resource_version = 0

    def _record_timeout(self, op: str, timeout: object) -> None:
        self.request_timeouts.append((op, timeout))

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

    def create_namespaced_secret(self, namespace, body, _request_timeout=None):
        self.calls.append(("create_secret", namespace, copy.deepcopy(body)))
        self._record_timeout("create_secret", _request_timeout)
        self._maybe_fail("create_secret")
        return self._store(self.secrets, namespace, body, create=True)

    def read_namespaced_secret(self, name, namespace, _request_timeout=None):
        self.calls.append(("read_secret", namespace, name))
        self._record_timeout("read_secret", _request_timeout)
        self._maybe_fail("read_secret")
        return self._read(self.secrets, namespace, name)

    def replace_namespaced_secret(self, name, namespace, body, _request_timeout=None):
        self.calls.append(("replace_secret", namespace, name, copy.deepcopy(body)))
        self._record_timeout("replace_secret", _request_timeout)
        self._maybe_fail("replace_secret")
        return self._store(self.secrets, namespace, body, create=False)

    def delete_namespaced_secret(self, name, namespace, _request_timeout=None):
        self.calls.append(("delete_secret", namespace, name))
        self._record_timeout("delete_secret", _request_timeout)
        self._maybe_fail("delete_secret")
        key = (namespace, name)
        if key not in self.secrets:
            raise FakeApiException(404, "NotFound")
        return self.secrets.pop(key)

    def create_namespaced_pod(self, namespace, body, _request_timeout=None):
        self.calls.append(("create_pod", namespace, copy.deepcopy(body)))
        self._record_timeout("create_pod", _request_timeout)
        self._maybe_fail("create_pod")
        pod = self._store(self.pods, namespace, body, create=True)
        if "status" not in pod:
            pod["status"] = {"phase": "Pending"}
            self.pods[(namespace, body["metadata"]["name"])] = copy.deepcopy(pod)
        return pod

    def read_namespaced_pod(self, name, namespace, _request_timeout=None):
        self.calls.append(("read_pod", namespace, name))
        self._record_timeout("read_pod", _request_timeout)
        self._maybe_fail("read_pod")
        return self._read(self.pods, namespace, name)

    def list_namespaced_pod(
        self, namespace, label_selector=None, _request_timeout=None
    ):
        self.calls.append(("list_pods", namespace, label_selector))
        self._record_timeout("list_pods", _request_timeout)
        self._maybe_fail("list_pods")
        selector = dict(item.split("=", 1) for item in label_selector.split(","))
        items = []
        for pod_namespace, name in self.pods:
            if pod_namespace != namespace:
                continue
            pod = self._read(self.pods, namespace, name)
            labels = pod.metadata.labels or {}
            if all(labels.get(key) == value for key, value in selector.items()):
                items.append(pod)
        return k8s_client.V1PodList(items=items)

    def delete_namespaced_pod(
        self,
        name,
        namespace,
        grace_period_seconds=None,
        propagation_policy=None,
        _request_timeout=None,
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
        self._record_timeout("delete_pod", _request_timeout)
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


def pod_phase(fake_api, namespace, pod_name, phase, *, exit_code=None):
    pod = fake_api.pods[(namespace, pod_name)]
    pod["status"] = {"phase": phase}
    if exit_code is not None:
        terminated = {"exitCode": exit_code}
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


def pod_waiting(fake_api, namespace, pod_name, reason, message):
    pod = fake_api.pods[(namespace, pod_name)]
    pod["status"] = {
        "phase": "Pending",
        "containerStatuses": [
            {
                "name": "user-endpoint",
                "state": {"waiting": {"reason": reason, "message": message}},
                "image": pod["spec"]["containers"][0]["image"],
                "imageID": "",
                "ready": False,
                "restartCount": 0,
            }
        ],
    }


def decrypt_secret(secret: dict) -> dict:
    bootstrap = json.loads(secret["stringData"]["bootstrap.json"])
    token = secret["stringData"]["credentials.enc"]
    return json.loads(Fernet(bootstrap["enckey"]).decrypt(token.encode()))


def test_controller_uses_incluster_config_without_kubeconfig(settings):
    module = "globus_compute_endpoint.endpoint.kubernetes_backend.controller"
    with (
        mock.patch(f"{module}.k8s_config.load_incluster_config") as load_config,
        mock.patch(f"{module}.k8s_client.CoreV1Api") as core_api,
    ):
        controller = KubernetesPodController(settings)

    load_config.assert_called_once_with()
    core_api.assert_called_once_with()
    assert controller._core_api is core_api.return_value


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
    assert json.loads(secret["stringData"]["bootstrap.json"])["ep_info"] == {
        "tag": "first"
    }
    assert decrypt_secret(secret) == {"amqp_creds": request.amqp_creds}
    pod = fake_api.pods[(settings.namespace, pod_name)]
    assert pod["spec"]["imagePullSecrets"] == [{"name": "pull-a"}, {"name": "pull-b"}]
    assert (
        fake_api.pods[(settings.namespace, pod_name)]["spec"]["securityContext"][
            "runAsUser"
        ]
        == 12345
    )


def test_start_refuses_orphan_without_touching_secret(
    controller, fake_api, settings, mapped_identity
):
    request = make_request(mapped_identity, make_key(mapped_identity))
    KubernetesPodController(settings, core_api=fake_api).start(request)

    with pytest.raises(KubernetesResourceConflict, match="adoption"):
        controller.start(request)

    assert len(fake_api.names_for_op("create_secret")) == 1
    assert len(fake_api.names_for_op("replace_secret")) == 0


@pytest.mark.parametrize("phase", ("Pending", "Running"))
def test_start_refuses_managed_live_pod_without_cleanup(
    controller, fake_api, settings, mapped_identity, phase
):
    request = make_request(mapped_identity, make_key(mapped_identity))
    KubernetesPodController(settings, core_api=fake_api).start(request)
    pod_name = request.key.pod_name(settings.name_prefix)
    pod_phase(fake_api, settings.namespace, pod_name, phase)
    secret_before = copy.deepcopy(
        fake_api.secrets[
            (settings.namespace, request.key.secret_name(settings.name_prefix))
        ]
    )

    with pytest.raises(KubernetesResourceConflict, match="adoption"):
        controller.start(request)

    assert len(fake_api.names_for_op("delete_pod")) == 0
    assert len(fake_api.names_for_op("create_pod")) == 1
    assert (
        fake_api.secrets[
            (settings.namespace, request.key.secret_name(settings.name_prefix))
        ]
        == secret_before
    )


@pytest.mark.parametrize("phase", ("Succeeded", "Failed"))
def test_start_replaces_managed_terminal_pod(
    controller, fake_api, settings, mapped_identity, phase
):
    request = make_request(mapped_identity, make_key(mapped_identity))
    KubernetesPodController(settings, core_api=fake_api).start(request)
    pod_phase(
        fake_api,
        settings.namespace,
        request.key.pod_name(settings.name_prefix),
        phase,
    )

    controller.start(request)

    delete_calls = fake_api.names_for_op("delete_pod")
    assert len(delete_calls) == 1
    assert delete_calls[0][3] == 0
    assert len(fake_api.names_for_op("replace_secret")) == 1
    assert len(fake_api.names_for_op("create_pod")) == 2
    assert request.key in controller._created_at


def test_start_does_not_delete_unmanaged_terminal_pod(
    controller, fake_api, settings, mapped_identity
):
    request = make_request(mapped_identity, make_key(mapped_identity))
    KubernetesPodController(settings, core_api=fake_api).start(request)
    pod_name = request.key.pod_name(settings.name_prefix)
    pod = fake_api.pods[(settings.namespace, pod_name)]
    pod["metadata"]["labels"]["app.kubernetes.io/managed-by"] = "another-controller"
    pod_phase(fake_api, settings.namespace, pod_name, "Succeeded")
    secret_key = (settings.namespace, request.key.secret_name(settings.name_prefix))
    secret_before = copy.deepcopy(fake_api.secrets[secret_key])

    with pytest.raises(KubernetesResourceConflict, match="adoption"):
        controller.start(request)

    assert len(fake_api.names_for_op("delete_pod")) == 0
    assert len(fake_api.names_for_op("create_pod")) == 1
    assert fake_api.secrets[secret_key] == secret_before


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


def test_start_cleans_up_secret_when_pod_creation_fails(
    controller, fake_api, settings, mapped_identity
):
    fake_api.fail_next["create_pod"].append(FakeApiException(500, "boom"))
    request = make_request(mapped_identity, make_key(mapped_identity))
    with pytest.raises(KubernetesBackendError):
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
        assert controller.poll() == []

    fake_api.pods[(settings.namespace, pod_name)]["metadata"].pop("deletionTimestamp")
    pod_phase(fake_api, settings.namespace, pod_name, "Failed", exit_code=3)
    event = controller.poll()[0]
    assert (event.state, event.exit_code) == (PodState.FAILED, 3)
    assert event.is_terminal and not event.is_clean_exit
    assert key not in controller._observed_running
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


def test_poll_missing_and_api_error(
    controller, fake_api, settings, mapped_identity, caplog
):
    key = make_key(mapped_identity)
    controller.start(make_request(mapped_identity, key))
    fake_api.fail_next["list_pods"].append(FakeApiException(500, "boom"))
    assert controller.poll() == []
    assert key in controller._created_at
    assert "Unable to poll Kubernetes user endpoint Pods" in caplog.text

    fake_api.pods.pop((settings.namespace, key.pod_name(settings.name_prefix)))
    event = controller.poll()[0]
    assert event.state == PodState.MISSING and event.is_terminal
    assert event.startup_failure == (
        "User endpoint Pod disappeared before startup completed"
    )
    assert key not in controller._observed_running
    assert controller.poll() == []


def test_poll_missing_after_running_has_no_startup_failure_and_cleans_tracking(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    pod_name = key.pod_name(settings.name_prefix)
    controller.start(make_request(mapped_identity, key))
    pod_phase(fake_api, settings.namespace, pod_name, "Running")
    assert controller.poll() == []
    assert key in controller._observed_running

    fake_api.pods.pop((settings.namespace, pod_name))
    event = controller.poll()[0]

    assert event.state == PodState.MISSING and event.is_terminal
    assert event.startup_failure is None
    assert key not in controller._observed_running
    assert controller.poll() == []


def test_poll_allows_redacted_startup_timeout(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    controller._clock = lambda: 0.0
    controller.start(make_request(mapped_identity, key))
    controller._clock = lambda: 11.0
    event = controller.poll()[0]
    assert event.state == PodState.FAILED
    assert event.startup_failure is not None
    assert "timeout" in event.startup_failure


@pytest.mark.parametrize(
    "reason",
    (
        "CreateContainerConfigError",
        "CreateContainerError",
        "ErrImagePull",
        "ImagePullBackOff",
        "InvalidImageName",
    ),
)
def test_poll_reports_fatal_waiting_reason_without_kubernetes_message(
    controller, fake_api, settings, mapped_identity, reason
):
    key = make_key(mapped_identity)
    controller.start(make_request(mapped_identity, key))
    sensitive_message = "/private/bootstrap.json contained super-secret-data"
    pod_waiting(
        fake_api,
        settings.namespace,
        key.pod_name(settings.name_prefix),
        reason,
        sensitive_message,
    )

    event = controller.poll()[0]

    assert event.state == PodState.FAILED
    assert event.startup_failure is not None
    assert reason in event.startup_failure
    assert sensitive_message not in event.startup_failure


def test_poll_uses_one_label_selected_list_without_adopting_other_pods(
    controller, fake_api, settings, mapped_identity
):
    tracked_key = make_key(mapped_identity)
    controller.start(make_request(mapped_identity, tracked_key))
    untracked_key = make_key(mapped_identity, uep_uuid=str(uuid.UUID(int=99)))
    KubernetesPodController(settings, core_api=fake_api).start(
        make_request(mapped_identity, untracked_key)
    )
    pod_phase(
        fake_api,
        settings.namespace,
        untracked_key.pod_name(settings.name_prefix),
        "Failed",
        exit_code=9,
    )
    fake_api.calls.clear()

    events = controller.poll()

    assert events == []
    assert [call[0] for call in fake_api.calls] == ["list_pods"]
    assert fake_api.calls[0][2] == (
        "app.kubernetes.io/managed-by=globus-compute,"
        "app.kubernetes.io/component=user-endpoint"
    )
    assert untracked_key.pod_name(settings.name_prefix) in {
        name for _, name in fake_api.pods
    }


def test_all_api_requests_have_bounded_timeouts(controller, fake_api, mapped_identity):
    key = make_key(mapped_identity)
    request = make_request(mapped_identity, key)
    controller.start(request)
    controller.update(request)
    controller.poll()
    controller.stop(key)

    assert {op for op, _ in fake_api.request_timeouts} == {
        "create_pod",
        "create_secret",
        "delete_pod",
        "delete_secret",
        "list_pods",
        "read_pod",
        "read_secret",
        "replace_secret",
    }
    assert all(timeout == (3.0, 5.0) for _, timeout in fake_api.request_timeouts)


def test_stop_deletes_resources_and_tolerates_failures(
    controller, fake_api, settings, mapped_identity
):
    key = make_key(mapped_identity)
    controller.start(make_request(mapped_identity, key))
    controller.stop(key)
    assert fake_api.pods == {}
    assert fake_api.secrets == {}
    assert fake_api.names_for_op("delete_pod")[0][3] == (
        settings.pod_delete_grace_period_s
    )

    controller.start(make_request(mapped_identity, key))
    pod_phase(
        fake_api, settings.namespace, key.pod_name(settings.name_prefix), "Running"
    )
    assert controller.poll() == []
    assert key in controller._observed_running
    fake_api.fail_next["delete_pod"].append(FakeApiException(500, "boom"))
    fake_api.fail_next["delete_secret"].append(FakeApiException(500, "boom"))
    controller.stop(key)
    assert key.pod_name(settings.name_prefix) in {name for _, name in fake_api.pods}
    assert controller._created_at == {}
    assert controller._observed_running == set()


def test_api_errors_do_not_expose_response_body(
    controller, fake_api, settings, mapped_identity
):
    fake_api.fail_next["read_pod"].append(FakeApiException(500, "credentials in body"))
    with pytest.raises(KubernetesBackendError) as exc_info:
        controller.start(make_request(mapped_identity, make_key(mapped_identity)))
    assert "HTTP 500" in str(exc_info.value)
    assert "credentials in body" not in str(exc_info.value)
