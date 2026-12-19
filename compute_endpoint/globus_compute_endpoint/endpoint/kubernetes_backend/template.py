from __future__ import annotations

import pathlib

import jinja2
from globus_compute_endpoint.endpoint.config import CoreEndpointConfig
from globus_compute_endpoint.endpoint.config.utils import (
    DeprecatedTemplateVar,
    _sanitize_user_json,
    _shell_escape_filter,
    _validate_user_opts,
)
from jinja2.sandbox import SandboxedEnvironment

from .identity_mapper import KubernetesMappedIdentity


def _mapped_identity_payload(
    identity: KubernetesMappedIdentity, *, home_path: str
) -> dict:
    user = identity.poduser
    return {
        "local": {
            "uname": f"poduser-{user.uid}",
            "uid": user.uid,
            "gid": user.gid,
            "groups": list(user.groups),
            "gecos": "",
            "dir": home_path,
            "shell": "/bin/sh",
        },
        "globus": {"id": identity.globus_identity},
    }


def render_kubernetes_user_config(
    parent_config: CoreEndpointConfig,
    user_config_template: str,
    user_config_template_path: pathlib.Path,
    mapped_identity: KubernetesMappedIdentity,
    *,
    ep_name: str,
    home_path: str,
    tmp_path: str,
    user_config_schema: dict | None = None,
    user_opts: dict | None = None,
    user_runtime: dict | None = None,
) -> str:
    """Render user options through the existing template helpers, without NSS."""
    _user_opts = user_opts or {}
    _validate_user_opts(_user_opts, user_config_schema)
    _user_opts = _sanitize_user_json(_user_opts)
    mapped = _mapped_identity_payload(mapped_identity, home_path=home_path)
    env = {
        "GLOBUS_COMPUTE_ENDPOINT_NAME": ep_name,
        "HOME": home_path,
        "USER": f"poduser-{mapped_identity.poduser.uid}",
        "TMPDIR": tmp_path,
    }
    values = {
        "parent_config": parent_config,
        "mapped_identity": mapped,
        "user_runtime": _sanitize_user_json(user_runtime or {}),
        "env": env,
    }
    payload = _user_opts | {
        "_GC": values,
        "parent_config": DeprecatedTemplateVar("parent_config", parent_config),
        "mapped_identity": DeprecatedTemplateVar("mapped_identity", mapped),
        "user_runtime": DeprecatedTemplateVar("user_runtime", values["user_runtime"]),
    }
    environment = SandboxedEnvironment(
        undefined=jinja2.StrictUndefined,
        loader=jinja2.FileSystemLoader(user_config_template_path.parent),
    )
    environment.filters["shell_escape"] = _shell_escape_filter
    template = environment.from_string(user_config_template)
    return template.render(**payload)
