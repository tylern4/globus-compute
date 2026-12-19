from __future__ import annotations

import json
import typing as t

from cryptography.fernet import Fernet

from .records import KubernetesStartRequest

# Fixed in the Pod command and in the bootstrap file; these paths are not
# configurable because changing them independently would break the contract
# between the Secret volume, the bootstrap process, and the credential provider.
SECRET_MOUNT_PATH = "/var/run/globus-compute"
BOOTSTRAP_PATH = f"{SECRET_MOUNT_PATH}/bootstrap.json"
CREDENTIALS_PATH = f"{SECRET_MOUNT_PATH}/credentials.enc"

# AMQP credentials travel only in the Fernet-encrypted credentials.enc entry.


def build_secret_string_data(request: KubernetesStartRequest) -> dict[str, str]:
    """Return the Secret ``stringData`` mapping for one user endpoint."""
    payload: dict[str, t.Any] = {
        "config": request.config_yaml,
        "ep_info": request.ep_info,
        "cred_path": CREDENTIALS_PATH,
        "enckey": request.enckey,
    }
    if request.allowed_functions is not None:
        payload["allowed_functions"] = list(request.allowed_functions)

    plaintext = json.dumps(
        {"amqp_creds": request.amqp_creds}, separators=(",", ":"), sort_keys=True
    ).encode()
    token = Fernet(request.enckey).encrypt(plaintext)
    return {
        "bootstrap.json": json.dumps(payload, separators=(",", ":"), sort_keys=True),
        "credentials.enc": token.decode("ascii"),
    }
