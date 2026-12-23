from __future__ import annotations

import pathlib

import pytest
from globus_compute_endpoint.endpoint.config import PamConfiguration
from globus_compute_endpoint.endpoint.config.utils import load_config_yaml
from globus_compute_endpoint.endpoint.kubernetes_backend.config import (
    KubernetesEndpointConfig,
    KubernetesResources,
    KubernetesSettings,
)
from pydantic import ValidationError


def _write_identity_mapping(tmp_path: pathlib.Path) -> pathlib.Path:
    path = tmp_path / "idmap.json"
    path.write_text('{"version": 1, "mappings": []}')
    return path


def _config_kwargs(base_dir: pathlib.Path, **kubernetes) -> dict:
    settings = {"image": "registry.example.org/gc/uep:1", **kubernetes}
    return {
        "kubernetes": settings,
        "identity_mapping_config_path": str(_write_identity_mapping(base_dir)),
    }


def test_config_parses_top_level_kubernetes_mapping(tmp_path):
    config = KubernetesEndpointConfig(
        **_config_kwargs(
            tmp_path,
            namespace="spin",
            image_pull_policy="Always",
            image_pull_secrets=["spin-registry", "spin-registry", "other.reg.example"],
            name_prefix="uep",
            home_path="/home/poduser",
            work_path="/work",
            tmp_path="/tmp",
            resources={"cpu_request": "100m", "memory_limit": "1Gi"},
            pod_start_timeout_s=120,
            pod_delete_grace_period_s=5,
            pod_termination_grace_period_s=10,
            poll_interval_s=0.5,
        )
    )

    assert isinstance(config, KubernetesEndpointConfig)
    assert config.endpoint_manager == "kubernetes"
    assert isinstance(config.kubernetes, KubernetesSettings)
    assert config.kubernetes.namespace == "spin"
    assert config.kubernetes.image == "registry.example.org/gc/uep:1"
    assert config.kubernetes.image_pull_policy == "Always"
    assert config.kubernetes.image_pull_secrets == [
        "spin-registry",
        "spin-registry",
        "other.reg.example",
    ]
    assert config.kubernetes.name_prefix == "uep"
    assert config.kubernetes.home_path == "/home/poduser"
    assert config.kubernetes.work_path == "/work"
    assert config.kubernetes.tmp_path == "/tmp"
    assert config.kubernetes.resources == KubernetesResources(
        cpu_request="100m", memory_limit="1Gi"
    )
    assert config.kubernetes.pod_start_timeout_s == 120
    assert config.kubernetes.pod_delete_grace_period_s == 5
    assert config.kubernetes.pod_termination_grace_period_s == 10
    assert config.kubernetes.poll_interval_s == 0.5


def test_load_config_yaml_selects_kubernetes_endpoint_config(tmp_path):
    idmap_path = _write_identity_mapping(tmp_path)
    yaml_text = (
        "endpoint_manager: kubernetes\n"
        f"identity_mapping_config_path: {idmap_path}\n"
        "kubernetes:\n"
        "  namespace: spin\n"
        "  image: registry.example.org/gc/uep:1\n"
        "  image_pull_secrets:\n"
        "    - pull-a\n"
        "    - pull-a\n"
    )

    config = load_config_yaml(yaml_text)

    assert isinstance(config, KubernetesEndpointConfig)
    assert config.endpoint_manager == "kubernetes"
    assert config.kubernetes.namespace == "spin"
    assert config.kubernetes.image_pull_secrets == ["pull-a", "pull-a"]
    assert config.source_content == yaml_text


def test_config_accepts_settings_instance_and_rejects_endpoint_manager_mismatch(
    tmp_path,
):
    settings = KubernetesSettings(image="registry.example.org/gc/uep:1")
    config = KubernetesEndpointConfig(
        kubernetes=settings,
        endpoint_manager="kubernetes",
        identity_mapping_config_path=str(_write_identity_mapping(tmp_path)),
    )
    assert config.kubernetes is settings

    with pytest.raises(ValueError, match="endpoint_manager='kubernetes'"):
        KubernetesEndpointConfig(
            **{
                **_config_kwargs(tmp_path),
                "endpoint_manager": "posix",
            }
        )


def test_config_requires_nonempty_kubernetes_image():
    with pytest.raises(ValidationError):
        KubernetesEndpointConfig(kubernetes={})
    with pytest.raises(ValidationError):
        KubernetesSettings(image="")


def test_config_rejects_unknown_kubernetes_settings():
    with pytest.raises(ValidationError):
        KubernetesSettings(image="img", arbitrary_pod_fragment={"hostPath": "/"})


def test_config_rejects_unknown_resource_settings():
    with pytest.raises(ValidationError):
        KubernetesResources(cpu_request="100m", gpu_request="1")


def test_config_rejects_non_list_image_pull_secrets():
    with pytest.raises(ValidationError):
        KubernetesSettings(image="img", image_pull_secrets="regcred")


@pytest.mark.parametrize(
    "kwargs",
    (
        {"namespace": ""},
        {"image_pull_secrets": [""]},
        {"name_prefix": ""},
        {"name_prefix": "a" * 27},
        {"name_prefix": "Uppercase"},
        {"name_prefix": "under_score"},
        {"name_prefix": "-leading"},
        {"name_prefix": "trailing-"},
    ),
)
def test_config_rejects_invalid_kubernetes_names(kwargs):
    with pytest.raises(ValidationError):
        KubernetesSettings(image="img", **kwargs)


def test_config_accepts_longest_resource_name_prefix():
    settings = KubernetesSettings(image="img", name_prefix="a" * 26)
    assert len(settings.name_prefix) == 26


@pytest.mark.parametrize(
    "kwargs",
    (
        {"home_path": "home/poduser"},
        {"work_path": ""},
        {"tmp_path": "/"},
        {"tmp_path": "//"},
        {"tmp_path": "///"},
        {"tmp_path": "/./"},
        {"tmp_path": "/home/.."},
        {"home_path": "/shared", "work_path": "/shared"},
        {"home_path": "/shared/", "work_path": "/shared"},
        {"home_path": "//shared", "work_path": "/shared"},
        {"home_path": "/shared/.", "work_path": "/shared"},
        {"home_path": "/tmp/../shared", "work_path": "/shared"},
        {"work_path": "/shared", "tmp_path": "/shared"},
        {"home_path": "/shared", "tmp_path": "/shared"},
    ),
)
def test_config_rejects_invalid_or_colliding_writable_paths(kwargs):
    with pytest.raises(ValidationError):
        KubernetesSettings(image="img", **kwargs)


def test_config_accepts_distinct_normalized_writable_paths():
    settings = KubernetesSettings(
        image="img",
        home_path="/home/poduser/",
        work_path="/work/engine",
        tmp_path="/scratch/../tmp",
    )
    assert settings.home_path == "/home/poduser/"
    assert settings.work_path == "/work/engine"
    assert settings.tmp_path == "/scratch/../tmp"


@pytest.mark.parametrize(
    "field,value",
    (
        ("pod_start_timeout_s", 0),
        ("poll_interval_s", 0),
        ("pod_delete_grace_period_s", -1),
        ("pod_termination_grace_period_s", -1),
    ),
)
def test_config_validates_timeouts(field, value):
    with pytest.raises(ValidationError):
        KubernetesSettings(**{"image": "img", field: value})


@pytest.mark.parametrize(
    "kwargs",
    (
        {"high_assurance": True},
        {"audit_log_path": "/tmp/audit"},
        {"pam": PamConfiguration(enable=True, service_name="login")},
    ),
)
def test_config_rejects_unsupported_parent_features(tmp_path, kwargs):
    with pytest.raises(ValueError):
        KubernetesEndpointConfig(**{**_config_kwargs(tmp_path), **kwargs})
