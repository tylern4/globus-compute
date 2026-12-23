import json
import os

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


def test_credential_path_rejects_conflicting_sources(tmp_path):
    with pytest.raises(ValueError, match="mutually exclusive"):
        make_credential_provider(
            0, Fernet.generate_key(), cred_path=tmp_path / "absent"
        )


@pytest.mark.parametrize("key", (None, "", b""))
def test_credential_path_requires_key_at_construction(tmp_path, key):
    with pytest.raises(ValueError, match="Missing required encryption key"):
        make_credential_provider(None, key, cred_path=tmp_path / "absent")


def test_credential_path_rejects_invalid_key_at_construction(tmp_path):
    with pytest.raises(ValueError):
        make_credential_provider(None, "invalid-key", cred_path=tmp_path / "absent")


def test_credential_path_rejects_empty_decrypted_credentials(tmp_path):
    key = Fernet.generate_key()
    cred_path = tmp_path / "credentials"
    _write_credentials(cred_path, key, {})
    credential_provider = make_credential_provider(None, key, cred_path=cred_path)

    with pytest.raises(ValueError, match="Credentials empty"):
        credential_provider()
