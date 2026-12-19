from __future__ import annotations

import uuid

import jinja2
import pytest
import yaml
from globus_compute_endpoint.endpoint.kubernetes_backend.config import (
    KubernetesEndpointConfig,
)
from globus_compute_endpoint.endpoint.kubernetes_backend.identity_mapper import (
    KubernetesMappedIdentity,
    PodUser,
)
from globus_compute_endpoint.endpoint.kubernetes_backend.template import (
    render_kubernetes_user_config,
)


@pytest.fixture
def parent_config(tmp_path):
    idmap = tmp_path / "idmap.json"
    idmap.write_text('{"version": 1, "mappings": []}')
    return KubernetesEndpointConfig(
        kubernetes={"image": "registry.example.org/gc/uep:1"},
        identity_mapping_config_path=str(idmap),
    )


@pytest.fixture
def template_path(tmp_path):
    path = tmp_path / "user_config_template.yaml.j2"
    path.write_text(
        "heartbeat_period: 10\n"
        "engine:\n"
        "  type: GlobusComputeEngine\n"
        "  provider:\n"
        "    type: LocalProvider\n"
        "    max_blocks: 1\n"
    )
    return path


@pytest.fixture
def mapped_identity():
    return KubernetesMappedIdentity(
        globus_identity=str(uuid.UUID(int=42)),
        poduser=PodUser(uid=12345, gid=23456, supplemental_groups=(45678, 34567)),
    )


def _render(
    parent_config,
    template_path,
    mapped_identity,
    *,
    template_text=None,
    user_opts=None,
    user_runtime=None,
    user_config_schema=None,
    home_path="/home/poduser",
    work_path="/work",
    tmp_path="/tmp",
):
    template = template_text or template_path.read_text()
    return render_kubernetes_user_config(
        parent_config,
        template,
        template_path,
        mapped_identity,
        ep_name="alice-ep",
        home_path=home_path,
        work_path=work_path,
        tmp_path=tmp_path,
        user_config_schema=user_config_schema,
        user_opts=user_opts,
        user_runtime=user_runtime,
    )


def test_renders_local_engine_config(parent_config, template_path, mapped_identity):
    rendered = _render(parent_config, template_path, mapped_identity)
    parsed = yaml.safe_load(rendered)
    assert parsed["heartbeat_period"] == 10
    assert parsed["engine"]["type"] == "GlobusComputeEngine"
    assert parsed["engine"]["provider"]["type"] == "LocalProvider"


@pytest.mark.parametrize(
    "engine_yaml",
    (
        "engine:\n  type: ThreadPoolEngine\n  max_workers: 2\n",
        "engine:\n  type: ProcessPoolEngine\n  max_workers: 2\n",
        "engine:\n  type: GlobusComputeEngine\n  provider:\n    type: LocalProvider\n",
    ),
)
def test_accepts_local_engines(
    parent_config, template_path, mapped_identity, engine_yaml
):
    rendered = _render(
        parent_config, template_path, mapped_identity, template_text=engine_yaml
    )
    assert yaml.safe_load(rendered)["engine"]["type"] in {
        "ThreadPoolEngine",
        "ProcessPoolEngine",
        "GlobusComputeEngine",
    }


@pytest.mark.parametrize(
    "engine_yaml",
    (
        "heartbeat_period: 10\n",
        "engine: not-a-mapping\n",
        "engine:\n  type: GlobusMPIEngine\n  provider:\n    type: LocalProvider\n",
        "engine:\n  type: GlobusComputeEngine\n",
        "engine:\n  type: GlobusComputeEngine\n  provider:\n    type: SlurmProvider\n",
        (
            "engine:\n  type: GlobusComputeEngine\n"
            "  provider:\n    type: KubernetesProvider\n"
        ),
        "engine:\n  type: ThreadPoolEngine\n  provider:\n    type: LocalProvider\n",
        "engine:\n  type: ProcessPoolEngine\n  provider:\n    type: LocalProvider\n",
    ),
)
def test_rejects_non_local_or_malformed_engine(
    parent_config, template_path, mapped_identity, engine_yaml
):
    with pytest.raises(ValueError):
        _render(
            parent_config, template_path, mapped_identity, template_text=engine_yaml
        )


@pytest.mark.parametrize(
    "key",
    ("high_assurance", "audit_log_path", "pam", "kubernetes"),
)
def test_rejects_unsupported_top_level_rendered_settings(
    parent_config, template_path, mapped_identity, key
):
    template_text = f"{key}: true\nengine:\n  type: ThreadPoolEngine\n"
    with pytest.raises(ValueError, match="may not contain"):
        _render(
            parent_config, template_path, mapped_identity, template_text=template_text
        )


def test_template_exposes_typed_mapped_identity_without_nss(
    parent_config, template_path, mapped_identity, monkeypatch
):
    def _forbidden(*args, **kwargs):
        raise AssertionError("NSS lookup must not be used for Kubernetes identity")

    monkeypatch.setattr("pwd.getpwnam", _forbidden)
    monkeypatch.setattr("pwd.getpwuid", _forbidden)
    monkeypatch.setattr("os.getgrouplist", _forbidden)
    monkeypatch.setattr("os.getgroups", _forbidden)

    template_text = (
        "matched: {{ _GC.mapped_identity.globus.id }}\n"
        "local:\n"
        "  uname: {{ _GC.mapped_identity.local.uname }}\n"
        "  uid: {{ _GC.mapped_identity.local.uid }}\n"
        "  gid: {{ _GC.mapped_identity.local.gid }}\n"
        "  groups: {{ _GC.mapped_identity.local.groups | join(',') }}\n"
        "  dir: {{ _GC.mapped_identity.local.dir }}\n"
        "template_home: {{ _GC.env.HOME }}\n"
        "template_user: {{ _GC.env.USER }}\n"
        "template_tmp: {{ _GC.env.TMPDIR }}\n"
        "engine:\n"
        "  type: ThreadPoolEngine\n"
    )
    rendered = _render(
        parent_config, template_path, mapped_identity, template_text=template_text
    )
    parsed = yaml.safe_load(rendered)
    assert parsed["matched"] == mapped_identity.globus_identity
    assert parsed["local"] == {
        "uname": "poduser-12345",
        "uid": 12345,
        "gid": 23456,
        "groups": "23456,34567,45678",
        "dir": "/home/poduser",
    }
    assert parsed["template_home"] == "/home/poduser"
    assert parsed["template_user"] == "poduser-12345"
    assert parsed["template_tmp"] == "/tmp"


def test_template_environment_is_restricted(
    parent_config, template_path, mapped_identity, monkeypatch
):
    monkeypatch.setenv("SECRET_PARENT_ENV", "must-not-leak")
    template_text = (
        "leak: {{ _GC.env.SECRET_PARENT_ENV }}\nengine:\n  type: ThreadPoolEngine\n"
    )
    with pytest.raises(jinja2.exceptions.UndefinedError):
        _render(
            parent_config, template_path, mapped_identity, template_text=template_text
        )


def test_user_opts_and_runtime_are_available_and_sanitized(
    parent_config, template_path, mapped_identity
):
    template_text = (
        "heartbeat_period: {{ heartbeat_period }}\n"
        "endpoint_setup: {{ endpoint_setup }}\n"
        "python: {{ _GC.user_runtime.python.version_tuple | join('.') }}\n"
        "engine:\n"
        "  type: ThreadPoolEngine\n"
    )
    rendered = _render(
        parent_config,
        template_path,
        mapped_identity,
        template_text=template_text,
        user_opts={"heartbeat_period": 17, "endpoint_setup": "echo hi"},
        user_runtime={"python": {"version_tuple": [3, 12, 4]}},
    )
    parsed = yaml.safe_load(rendered)
    assert parsed["heartbeat_period"] == 17
    assert parsed["endpoint_setup"] == "echo hi"
    assert parsed["python"] == "3.12.4"


def test_rejects_reserved_user_opt(parent_config, template_path, mapped_identity):
    with pytest.raises(ValueError, match="reserved"):
        _render(
            parent_config,
            template_path,
            mapped_identity,
            user_opts={"mapped_identity": {"local": {"uid": 0}}},
        )


def test_user_opt_schema_validation(parent_config, template_path, mapped_identity):
    schema = {
        "type": "object",
        "properties": {"heartbeat_period": {"type": "integer", "minimum": 1}},
        "additionalProperties": False,
    }
    with pytest.raises(Exception):
        _render(
            parent_config,
            template_path,
            mapped_identity,
            user_config_schema=schema,
            user_opts={"heartbeat_period": "not-an-int"},
        )
    with pytest.raises(Exception):
        _render(
            parent_config,
            template_path,
            mapped_identity,
            user_config_schema=schema,
            user_opts={"unexpected": 1},
        )


@pytest.mark.parametrize(
    "path_yaml,allowed",
    (
        ("paths:\n  endpoint_dir: /work/ep\n", True),
        ("paths:\n  endpoint_dir: relative/ep\n", True),
        ("paths:\n  endpoint_dir: /tmp/ep\n", True),
        ("paths:\n  endpoint_dir: /home/poduser/ep\n", True),
        ("paths:\n  endpoint_dir: /etc/globus\n", False),
        ("paths:\n  endpoint_dir: /tmp/../etc/passwd\n", False),
        ("paths:\n  endpoint_dir: 123\n", False),
        ("paths: not-a-mapping\n", False),
    ),
)
def test_rendered_paths_are_confined_to_writable_roots(
    parent_config, template_path, mapped_identity, path_yaml, allowed
):
    template_text = f"{path_yaml}engine:\n  type: ThreadPoolEngine\n"
    if allowed:
        parsed = yaml.safe_load(
            _render(
                parent_config,
                template_path,
                mapped_identity,
                template_text=template_text,
            )
        )
        assert parsed["engine"]["type"] == "ThreadPoolEngine"
    else:
        with pytest.raises(ValueError):
            _render(
                parent_config,
                template_path,
                mapped_identity,
                template_text=template_text,
            )


def test_template_can_extend_sibling_files(
    parent_config, template_path, mapped_identity
):
    (template_path.parent / "base.j2").write_text(
        "engine:\n  type: ThreadPoolEngine\n{% block extra %}{% endblock %}\n"
    )
    rendered = _render(
        parent_config,
        template_path,
        mapped_identity,
        template_text="{% extends 'base.j2' %}\n"
        "{% block extra %}heartbeat_period: 9{% endblock %}\n",
    )
    parsed = yaml.safe_load(rendered)
    assert parsed["heartbeat_period"] == 9
    assert parsed["engine"]["type"] == "ThreadPoolEngine"
