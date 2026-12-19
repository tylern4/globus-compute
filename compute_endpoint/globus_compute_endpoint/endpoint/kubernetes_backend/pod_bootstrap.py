from __future__ import annotations

import argparse
import json
import os
import sys

_REQUIRED_BOOTSTRAP_FIELDS = {
    "config": str,
    "ep_info": dict,
    "cred_path": str,
    "enckey": str,
}


def _validate_bootstrap(bootstrap: object) -> None:
    if not isinstance(bootstrap, dict):
        raise ValueError("Bootstrap file must contain a JSON object")

    for field, expected_type in _REQUIRED_BOOTSTRAP_FIELDS.items():
        if field not in bootstrap:
            raise ValueError(f"Bootstrap file is missing required field: {field}")
        value = bootstrap[field]
        if not isinstance(value, expected_type):
            raise ValueError(f"Bootstrap field has an invalid type: {field}")
        if expected_type is str and not value:
            raise ValueError(f"Bootstrap field must not be empty: {field}")

    allowed_functions = bootstrap.get("allowed_functions")
    if allowed_functions is not None and (
        not isinstance(allowed_functions, list)
        or not all(isinstance(fn, str) for fn in allowed_functions)
    ):
        raise ValueError("Bootstrap field must be a list of strings: allowed_functions")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Replace this process with a Globus Compute user endpoint"
    )
    parser.add_argument("--endpoint-name", required=True)
    parser.add_argument("--bootstrap-file", required=True)
    args = parser.parse_args(argv)

    if not args.endpoint_name:
        parser.error("--endpoint-name must not be empty")

    try:
        with open(args.bootstrap_file, "r", encoding="utf-8") as bootstrap_file:
            try:
                bootstrap = json.load(bootstrap_file)
            except (json.JSONDecodeError, UnicodeDecodeError):
                raise ValueError(
                    "Bootstrap file must contain valid UTF-8 JSON"
                ) from None
            _validate_bootstrap(bootstrap)

            # Validation consumes the shared file offset. Rewind before handing the
            # JSON document to the user endpoint as its stdin.
            bootstrap_file.seek(0)
            os.dup2(bootstrap_file.fileno(), 0)

        env = os.environ.copy()
        env["GLOBUS_COMPUTE_ENDPOINT_NAME"] = args.endpoint_name
        endpoint_argv = [
            "globus-compute-endpoint",
            "_start-user-endpoint",
            args.endpoint_name,
        ]
        os.execvpe(endpoint_argv[0], args=endpoint_argv, env=env)
    except (OSError, ValueError) as exc:
        print(f"Pod bootstrap failed: {exc}", file=sys.stderr)
        return 1

    return 0  # only reachable when execvpe is mocked


if __name__ == "__main__":
    raise SystemExit(main())
