from __future__ import annotations

import logging
import os
import pathlib

import yaml
from globus_compute_endpoint.endpoint.config import CoreEndpointConfig
from globus_compute_endpoint.endpoint.config.utils import (
    DeprecatedTemplateVar,
    _sanitize_user_json,
    _shell_escape_filter,
    _validate_user_opts,
)

from .identity_mapper import KubernetesMappedIdentity

log = logging.getLogger(__name__)

_LOCAL_ENGINE_TYPES = frozenset(
    {"GlobusComputeEngine", "ProcessPoolEngine", "ThreadPoolEngine"}
)
_REJECTED_TOP_LEVEL_KEYS = frozenset(
    {"high_assurance", "audit_log_path", "pam", "kubernetes"}
)


def _mapped_identity_payload(
    identity: KubernetesMappedIdentity,
    *,
    home_path: str,
) -> dict:
    """Build the same shape as config.utils._parse_mapped_identity, without NSS.

    Existing templates commonly use ``mapped_identity.local.uid``,
    ``mapped_identity.local.gid``, and ``mapped_identity.globus.id``.  We keep
    those names stable, but every value comes from the typed Kubernetes mapping.
    """
    poduser = identity.poduser
    return {
        "local": {
            "uname": f"poduser-{poduser.uid}",
            "uid": poduser.uid,
            "gid": poduser.gid,
            "gecos": "",
            "shell": "/bin/sh",
            "dir": home_path,
            "groups": list(poduser.groups),
        },
        "globus": {"id": identity.globus_identity},
    }


def _validate_rendered_user_config(
    rendered: str,
    *,
    home_path: str,
    work_path: str,
    tmp_path: str,
) -> dict:
    try:
        config = yaml.safe_load(rendered)
    except yaml.YAMLError as e:
        raise ValueError("Rendered user configuration is not valid YAML") from e
    if not isinstance(config, dict):
        raise ValueError("Rendered user configuration must be a YAML mapping")

    rejected = set(config).intersection(_REJECTED_TOP_LEVEL_KEYS)
    if rejected:
        raise ValueError(
            "Rendered user configuration may not contain:"
            f" {', '.join(sorted(rejected))}"
        )

    engine = config.get("engine")
    if not isinstance(engine, dict):
        raise ValueError("Rendered user configuration requires an engine mapping")
    engine_type = engine.get("type")
    if engine_type not in _LOCAL_ENGINE_TYPES:
        raise ValueError(
            f"Kubernetes user endpoints require a local engine; got {engine_type!r}"
        )

    provider = engine.get("provider")
    if engine_type == "GlobusComputeEngine":
        if not isinstance(provider, dict) or provider.get("type") != "LocalProvider":
            raise ValueError(
                f"GlobusComputeEngine requires a LocalProvider; got {provider!r}"
            )
    elif provider is not None:
        raise ValueError(
            f"Kubernetes user endpoint engine {engine_type!r} may not set a provider"
        )

    paths = config.get("paths")
    if paths is not None:
        if not isinstance(paths, dict):
            raise ValueError("Rendered user configuration paths must be a mapping")
        roots = [
            pathlib.PurePosixPath(home_path),
            pathlib.PurePosixPath(work_path),
            pathlib.PurePosixPath(tmp_path),
        ]
        for key, value in paths.items():
            if value is None:
                continue
            if not isinstance(value, (str, os.PathLike)):
                raise ValueError(f"paths.{key} must be a path string")
            p = pathlib.PurePosixPath(str(value))
            if ".." in p.parts:
                raise ValueError(f"paths.{key} may not contain '..'")
            if p.is_absolute() and not any(
                p == root or p.is_relative_to(root) for root in roots
            ):
                raise ValueError(
                    f"paths.{key} must be under a writable Pod path"
                    f" ({', '.join(map(str, roots))})"
                )

    return config


def render_kubernetes_user_config(
    parent_config: CoreEndpointConfig,
    user_config_template: str,
    user_config_template_path: pathlib.Path,
    mapped_identity: KubernetesMappedIdentity,
    *,
    ep_name: str,
    home_path: str,
    work_path: str,
    tmp_path: str,
    user_config_schema: dict | None = None,
    user_opts: dict | None = None,
    user_runtime: dict | None = None,
) -> str:
    """Render the local-engine UEP YAML for a Pod.

    This mirrors ``config.utils.render_config_user_template`` but deliberately
    avoids ``pwd`` and ``os.getgrouplist``: the Kubernetes identity is already a
    typed numeric pod user.  Only the UEP configuration is rendered; no value
    from this function is used to construct the Pod.
    """
    import jinja2
    from jinja2.sandbox import SandboxedEnvironment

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
    R = {
        "parent_config": parent_config,
        "mapped_identity": mapped,
        "user_runtime": _sanitize_user_json(user_runtime or {}),
        "env": env,
    }
    reserved_template_vars = {
        "_GC": R,
        "parent_config": DeprecatedTemplateVar("parent_config", R["parent_config"]),
        "mapped_identity": DeprecatedTemplateVar(
            "mapped_identity", R["mapped_identity"]
        ),
        "user_runtime": DeprecatedTemplateVar("user_runtime", R["user_runtime"]),
    }
    render_payload = _user_opts | reserved_template_vars

    template_dir = user_config_template_path.parent
    try:
        list(template_dir.iterdir())
    except PermissionError:
        loader = None
        log.debug(
            "Controller cannot list template directory %s; Jinja extends/include/"
            "import tags will not be supported",
            template_dir,
        )
    else:
        loader = jinja2.FileSystemLoader(template_dir)

    environment = SandboxedEnvironment(undefined=jinja2.StrictUndefined, loader=loader)
    environment.filters["shell_escape"] = _shell_escape_filter
    template = environment.from_string(user_config_template)
    try:
        rendered = template.render(**render_payload)
    except jinja2.exceptions.UndefinedError as e:
        log.debug("Missing required user option: %s", e)
        raise
    except jinja2.exceptions.SecurityError as e:
        log.debug("Template tried accessing insecure code: %s", e)
        raise

    _validate_rendered_user_config(
        rendered,
        home_path=home_path,
        work_path=work_path,
        tmp_path=tmp_path,
    )
    return rendered
