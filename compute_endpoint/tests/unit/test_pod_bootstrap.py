import json
import os
from unittest import mock

import pytest
from globus_compute_endpoint.endpoint.kubernetes_backend import pod_bootstrap


@pytest.fixture
def bootstrap_data(tmp_path):
    data = {
        "config": "engine: test",
        "ep_info": {"posix_ppid": 123},
        "cred_path": str(tmp_path / "credentials"),
        "enckey": "encryption-key",
        "allowed_functions": ["function-id"],
    }
    bootstrap_path = tmp_path / "bootstrap.json"
    bootstrap_path.write_text(json.dumps(data), encoding="utf-8")
    return data, bootstrap_path


def test_bootstrap_replaces_process_with_endpoint_stdin_and_env(bootstrap_data):
    data, bootstrap_path = bootstrap_data
    bootstrap_path.chmod(0o400)
    saved_stdin = os.dup(0)
    try:
        with (
            mock.patch.dict(os.environ, {"GLOBUS_COMPUTE_ENDPOINT_NAME": "old-name"}),
            mock.patch.object(pod_bootstrap.os, "execvpe") as mock_exec,
        ):
            result = pod_bootstrap.main(
                [
                    "--endpoint-name",
                    "test-endpoint",
                    "--bootstrap-file",
                    str(bootstrap_path),
                ]
            )

        assert result == 0
        mock_exec.assert_called_once()
        args, kwargs = mock_exec.call_args
        assert args == ("globus-compute-endpoint",)
        assert kwargs["args"] == [
            "globus-compute-endpoint",
            "_start-user-endpoint",
            "test-endpoint",
        ]
        assert kwargs["env"]["GLOBUS_COMPUTE_ENDPOINT_NAME"] == "test-endpoint"
        assert kwargs["env"] is not os.environ

        with os.fdopen(os.dup(0), "r", encoding="utf-8") as stdin:
            assert json.load(stdin) == data
    finally:
        os.dup2(saved_stdin, 0)
        os.close(saved_stdin)


@pytest.mark.parametrize("missing_field", ("config", "ep_info", "cred_path", "enckey"))
def test_bootstrap_rejects_missing_required_fields(
    bootstrap_data, missing_field, capsys
):
    data, bootstrap_path = bootstrap_data
    config_secret = "configuration-secret"
    data["config"] = config_secret
    del data[missing_field]
    bootstrap_path.write_text(json.dumps(data), encoding="utf-8")

    with mock.patch.object(pod_bootstrap.os, "execvpe") as mock_exec:
        result = pod_bootstrap.main(
            [
                "--endpoint-name",
                "test-endpoint",
                "--bootstrap-file",
                str(bootstrap_path),
            ]
        )

    assert result == 1
    mock_exec.assert_not_called()
    error = capsys.readouterr().err
    assert missing_field in error
    assert config_secret not in error


@pytest.mark.parametrize("invalid_json", ("not JSON", "[]"))
def test_bootstrap_rejects_invalid_json_documents(bootstrap_data, invalid_json, capsys):
    _data, bootstrap_path = bootstrap_data
    bootstrap_path.write_text(invalid_json, encoding="utf-8")

    with mock.patch.object(pod_bootstrap.os, "execvpe") as mock_exec:
        result = pod_bootstrap.main(
            [
                "--endpoint-name",
                "test-endpoint",
                "--bootstrap-file",
                str(bootstrap_path),
            ]
        )

    assert result == 1
    mock_exec.assert_not_called()
    assert "Bootstrap" in capsys.readouterr().err


@pytest.mark.parametrize("allowed_functions", ("function-id", [123]))
def test_bootstrap_rejects_invalid_allowed_functions(
    bootstrap_data, allowed_functions, capsys
):
    data, bootstrap_path = bootstrap_data
    data["allowed_functions"] = allowed_functions
    bootstrap_path.write_text(json.dumps(data), encoding="utf-8")

    result = pod_bootstrap.main(
        [
            "--endpoint-name",
            "test-endpoint",
            "--bootstrap-file",
            str(bootstrap_path),
        ]
    )

    assert result == 1
    assert "allowed_functions" in capsys.readouterr().err
