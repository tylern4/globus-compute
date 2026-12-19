from __future__ import annotations

import json
import typing as t

from cryptography.fernet import Fernet

from .records import KubernetesStartRequest

# Fixed in the Pod command and in the bootstrap file; these paths are not
# configurable because changing them independently would break the contract
# between the Secret volume, the bootstrap process, and the credential provider.
SECRET_MOUNT_PATH = "/var/run/globus-compute"
BOOTSTRAP_FILE = "bootstrap.json"
CREDENTIALS_FILE = "credentials.enc"
BOOTSTRAP_PATH = f"{SECRET_MOUNT_PATH}/{BOOTSTRAP_FILE}"
CREDENTIALS_PATH = f"{SECRET_MOUNT_PATH}/{CREDENTIALS_FILE}"

# AMQP credentials travel only in the Fernet-encrypted credentials.enc entry.


def build_bootstrap_payload(request: KubernetesStartRequest) -> str:
    """Return the bootstrap.json content for a validated start request."""
    payload: dict[str, t.Any] = {
        "config": request.config_yaml,
        "ep_info": request.ep_info,
        "cred_path": CREDENTIALS_PATH,
        "enckey": request.enckey,
    }
    if request.allowed_functions is not None:
        payload["allowed_functions"] = list(request.allowed_functions)

    return json.dumps(payload, separators=(",", ":"), sort_keys=True)


def build_credentials_payload(amqp_creds: dict, enckey: str) -> str:
    """Return the Fernet-encrypted credentials.enc content.

    The plaintext is exactly ``{"amqp_creds": ...}``.  The ciphertext is ASCII
    because Fernet tokens are URL-safe base64.
    """
    plaintext = json.dumps(
        {"amqp_creds": amqp_creds}, separators=(",", ":"), sort_keys=True
    ).encode()
    token = Fernet(enckey).encrypt(plaintext)
    return token.decode("ascii")


def build_secret_string_data(request: KubernetesStartRequest) -> dict[str, str]:
    """Return the Secret ``stringData`` mapping for one user endpoint."""
    return {
        BOOTSTRAP_FILE: build_bootstrap_payload(request),
        CREDENTIALS_FILE: build_credentials_payload(request.amqp_creds, request.enckey),
    }
