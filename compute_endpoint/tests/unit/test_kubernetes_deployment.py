from __future__ import annotations

import pathlib
import uuid

import yaml
from globus_compute_endpoint.endpoint.kubernetes_backend.records import ResourceKey


def test_user_endpoint_matches_rendered_networkpolicy_selector():
    deploy_dir = (
        pathlib.Path(__file__).parents[3]
        / "deploy"
        / "kubernetes"
        / "base"
        / "networkpolicy.yaml"
    )
    policies = {
        doc["metadata"]["name"]: doc
        for doc in yaml.safe_load_all(deploy_dir.read_text())
    }
    key = ResourceKey(
        parent_endpoint_id=str(uuid.uuid4()),
        globus_identity=str(uuid.uuid4()),
        uid=12345,
        gid=12345,
        endpoint_uuid=str(uuid.uuid4()),
        ep_name="example",
    )

    labels = key.labels()
    deny_selector = policies["globus-compute-default-deny"]["spec"]["podSelector"]
    egress_selector = policies["globus-compute-user-endpoint-egress"]["spec"][
        "podSelector"
    ]["matchLabels"]

    assert deny_selector == {}
    assert egress_selector.items() <= labels.items()
