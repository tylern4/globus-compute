import json
import os
from unittest import mock

import pytest
from cryptography.fernet import Fernet
from globus_compute_endpoint.endpoint.utils import make_credential_provider


def _write_credentials(path, key, credentials):
    path.write_bytes(Fernet(key).encrypt(json.dumps(credentials).encode()))


def test_credential_path_rereads_after_atomic_replacement(tmp_path):
    key = Fernet.generate_key()
    cred_path = tmp_path / "credentials"
    first = {"amqp_creds": {"version": "first"}}
    second = {"amqp_creds": {"version": "second"}}
    _write_credentials(cred_path, key, first)

    credential_provider = make_credential_provider(None, key, cred_path=cred_path)
    assert credential_provider() == first

    replacement = tmp_path / "replacement"
    _write_credentials(replacement, key, second)
    os.replace(replacement, cred_path)

    assert credential_provider() == second


@pytest.mark.parametrize(
    "cred_fd,reg_info",
    (
        (123, None),
        (None, {"amqp_creds": {"version": "static"}}),
        (123, {"amqp_creds": {"version": "static"}}),
    ),
)
def test_credential_path_rejects_other_sources(tmp_path, cred_fd, reg_info):
    with pytest.raises(ValueError, match="cannot be combined"):
        make_credential_provider(
            cred_fd,
            Fernet.generate_key(),
            reg_info,
            cred_path=tmp_path / "credentials",
        )


def test_credential_path_requires_key(tmp_path):
    with pytest.raises(ValueError, match="encryption key"):
        make_credential_provider(None, None, cred_path=tmp_path / "credentials")


def test_credential_path_retry_is_bounded_and_redacted(tmp_path, capsys):
    key = Fernet.generate_key()
    cred_path = tmp_path / "credentials"
    secret_url = "amqp://user:secret@example.invalid/private"
    cred_path.write_bytes(Fernet(key).encrypt(secret_url.encode()))
    credential_provider = make_credential_provider(None, key, cred_path=cred_path)

    with (
        mock.patch("globus_compute_endpoint.endpoint.utils.time.sleep") as mock_sleep,
        pytest.raises(json.JSONDecodeError),
    ):
        credential_provider()

    assert mock_sleep.call_count == 1
    assert secret_url not in capsys.readouterr().err


def test_existing_static_caller_is_unchanged():
    reg_info = {"endpoint_id": "endpoint-id"}

    credential_provider = make_credential_provider(None, None, reg_info)

    assert credential_provider() == {"amqp_creds": reg_info}
