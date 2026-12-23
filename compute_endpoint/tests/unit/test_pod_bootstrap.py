import json
import os
import sys
from unittest import mock

from globus_compute_endpoint.endpoint.kubernetes_backend import pod_bootstrap


def test_bootstrap_replaces_process_with_endpoint_stdin_and_env(tmp_path):
    data = {
        "config": "engine: test",
        "ep_info": {"posix_ppid": 123},
        "cred_path": str(tmp_path / "credentials"),
        "enckey": "encryption-key",
        "allowed_functions": ["function-id"],
    }
    bootstrap_path = tmp_path / "bootstrap.json"
    bootstrap_path.write_text(json.dumps(data), encoding="utf-8")
    bootstrap_path.chmod(0o400)
    home_path = tmp_path / "home"
    home_path.mkdir()
    endpoint_dir = home_path / ".globus_compute" / "test-endpoint"

    saved_stdin = os.dup(0)
    try:
        with (
            mock.patch.dict(
                os.environ,
                {"GLOBUS_COMPUTE_ENDPOINT_NAME": "old-name", "HOME": str(home_path)},
            ),
            mock.patch.object(pod_bootstrap, "BOOTSTRAP_PATH", str(bootstrap_path)),
            mock.patch.object(pod_bootstrap.os, "execv") as mock_exec,
        ):
            result = pod_bootstrap.main(["--endpoint-name", "test-endpoint"])

            assert result is None
            assert endpoint_dir.is_dir()
            assert endpoint_dir.stat().st_mode & 0o777 == 0o700
            mock_exec.assert_called_once_with(
                sys.executable,
                [
                    sys.executable,
                    "-m",
                    "globus_compute_endpoint.cli",
                    "_start-user-endpoint",
                    "--log-to-console",
                    "--no-color",
                    "test-endpoint",
                ],
            )
            assert os.environ["GLOBUS_COMPUTE_ENDPOINT_NAME"] == "test-endpoint"

        with os.fdopen(os.dup(0), "r", encoding="utf-8") as stdin:
            assert json.load(stdin) == data
    finally:
        os.dup2(saved_stdin, 0)
        os.close(saved_stdin)
