import json
import os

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


def test_existing_static_caller_is_unchanged():
    reg_info = {"endpoint_id": "endpoint-id"}

    credential_provider = make_credential_provider(None, None, reg_info)

    assert credential_provider() == {"amqp_creds": reg_info}
