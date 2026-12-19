from __future__ import annotations

import json

import pytest
from globus_compute_endpoint.endpoint.kubernetes_backend.identity_mapper import (
    KubernetesIdentityMapper,
    KubernetesIdentityMappingError,
    PodUser,
)

IDENTITY = "11111111-1111-1111-1111-111111111111"


def make_mapper(tmp_path, mappings):
    path = tmp_path / "idmap.json"
    path.write_text(json.dumps({"version": 1, "mappings": mappings}))
    return KubernetesIdentityMapper(path)


def test_explicit_mapping_uses_typed_numeric_poduser(tmp_path):
    mapper = make_mapper(
        tmp_path,
        [
            {
                "globus_identity": IDENTITY,
                "poduser": {
                    "uid": 1000,
                    "gid": 2000,
                    "supplemental_groups": [4000, 3000],
                },
            }
        ],
    )
    mapped = mapper.map_identities([{"sub": IDENTITY.upper()}])
    assert mapped.globus_identity == IDENTITY
    assert mapped.poduser == PodUser(1000, 2000, (3000, 4000))
    assert mapped.poduser.groups == (2000, 3000, 4000)


def test_explicit_mapping_canonicalizes_configured_uuid(tmp_path):
    identity = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    entry = {
        "globus_identity": identity.upper(),
        "poduser": {"uid": 1000, "gid": 1000},
    }
    mapper = make_mapper(tmp_path, [entry])
    assert mapper.map_identities([{"sub": identity}]).globus_identity == identity

    other = dict(entry)
    other["globus_identity"] = identity
    other["poduser"] = {"uid": 2000, "gid": 2000}
    mapper = make_mapper(tmp_path, [entry, other])
    with pytest.raises(KubernetesIdentityMappingError, match="ambiguous"):
        mapper.map_identities([{"sub": identity}])


def test_regex_mapping_requires_all_attributes_to_fullmatch(tmp_path):
    mapper = make_mapper(
        tmp_path,
        [
            {
                "match": {"email": r".*@example\.org", "username": r"alice\d+"},
                "poduser": {"uid": 1000, "gid": 2000},
            }
        ],
    )
    identity = {
        "sub": IDENTITY,
        "email": "alice@example.org",
        "username": "alice42",
    }
    assert mapper.map_identities([identity]).poduser.uid == 1000

    for changes in (
        {"email": "alice@example.org.evil"},
        {"username": "alice"},
        {"username": None},
    ):
        with pytest.raises(KubernetesIdentityMappingError, match="No identity"):
            mapper.map_identities([identity | changes])


@pytest.mark.parametrize(
    "identity_set",
    ([], [{"sub": "not-a-uuid"}], [None], [{"email": "alice@example.org"}]),
)
def test_malformed_or_unmatched_incoming_identity_fails_closed(tmp_path, identity_set):
    mapper = make_mapper(
        tmp_path,
        [
            {
                "globus_identity": IDENTITY,
                "poduser": {"uid": 1000, "gid": 1000},
            }
        ],
    )
    with pytest.raises(KubernetesIdentityMappingError):
        mapper.map_identities(identity_set)


def test_multiple_globus_identities_are_ambiguous(tmp_path):
    other = "22222222-2222-2222-2222-222222222222"
    mapper = make_mapper(
        tmp_path,
        [
            {
                "match": {"email": r".*@example\.org"},
                "poduser": {"uid": 1000, "gid": 1000},
            }
        ],
    )
    with pytest.raises(KubernetesIdentityMappingError, match="ambiguous"):
        mapper.map_identities(
            [
                {"sub": IDENTITY, "email": "a@example.org"},
                {"sub": other, "email": "b@example.org"},
            ]
        )


def test_multiple_podusers_are_ambiguous_but_repeated_match_is_not(tmp_path):
    mapping = {
        "match": {"email": r".*@example\.org"},
        "poduser": {"uid": 1000, "gid": 1000},
    }
    mapper = make_mapper(tmp_path, [mapping, mapping])
    assert (
        mapper.map_identities([{"sub": IDENTITY, "email": "a@example.org"}]).poduser.uid
        == 1000
    )

    ambiguous = dict(mapping)
    ambiguous["poduser"] = {"uid": 2000, "gid": 2000}
    mapper = make_mapper(tmp_path, [mapping, ambiguous])
    with pytest.raises(KubernetesIdentityMappingError, match="ambiguous"):
        mapper.map_identities([{"sub": IDENTITY, "email": "a@example.org"}])
