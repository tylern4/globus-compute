from __future__ import annotations

import json
import pathlib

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


@pytest.mark.parametrize(
    "entry",
    (
        {"poduser": {"uid": 1000, "gid": 1000}},
        {"globus_identity": None, "poduser": {"uid": 1000, "gid": 1000}},
        {"match": {}, "poduser": {"uid": 1000, "gid": 1000}},
        {"globus_id": IDENTITY, "poduser": {"uid": 1000, "gid": 1000}},
        {
            "matches": {"email": ".*@example.org"},
            "poduser": {"uid": 1000, "gid": 1000},
        },
        {
            "globus_identity": IDENTITY,
            "unexpected": True,
            "poduser": {"uid": 1000, "gid": 1000},
        },
        {
            "globus_identity": IDENTITY,
            "poduser": {"uid": 1000, "gid": 1000, "name": "root"},
        },
    ),
)
def test_mapping_entries_require_criteria_and_closed_keys(tmp_path, entry):
    with pytest.raises(KubernetesIdentityMappingError, match="Unable to load"):
        make_mapper(tmp_path, [entry])


@pytest.mark.parametrize(
    "raw",
    (
        {"version": 0, "mappings": []},
        {"version": True, "mappings": []},
        {"version": 1, "mappings": [], "extra": {}},
        {"mappings": []},
        {"version": 1, "mappings": {}},
        {"version": 1, "mappings": [None]},
    ),
)
def test_invalid_root_and_mapping_shapes_fail_closed(tmp_path, raw):
    path = tmp_path / "idmap.json"
    path.write_text(json.dumps(raw))
    with pytest.raises(KubernetesIdentityMappingError, match="Unable to load"):
        KubernetesIdentityMapper(path)


@pytest.mark.parametrize(
    "poduser",
    (
        {"uid": 0, "gid": 1000},
        {"uid": 1000, "gid": 0},
        {"uid": -1, "gid": 1000},
        {"uid": 1000, "gid": -1},
        {"uid": True, "gid": 1000},
        {"uid": 1000, "gid": False},
        {"uid": "1000", "gid": 1000},
        {"gid": 1000},
        {"uid": 1000, "gid": 1000, "supplemental_groups": [0]},
        {"uid": 1000, "gid": 1000, "supplemental_groups": [-1]},
        {"uid": 1000, "gid": 1000, "supplemental_groups": [True]},
        {"uid": 1000, "gid": 1000, "supplemental_groups": 1000},
    ),
)
def test_poduser_ids_are_strict_positive_integers(tmp_path, poduser):
    with pytest.raises(KubernetesIdentityMappingError, match="Unable to load"):
        make_mapper(tmp_path, [{"globus_identity": IDENTITY, "poduser": poduser}])


@pytest.mark.parametrize(
    "contents",
    (
        "not json",
        json.dumps(
            {
                "version": 1,
                "mappings": [
                    {
                        "globus_identity": "not-a-uuid",
                        "poduser": {"uid": 1000, "gid": 1000},
                    }
                ],
            }
        ),
        json.dumps(
            {
                "version": 1,
                "mappings": [
                    {
                        "match": {"email": "[unterminated"},
                        "poduser": {"uid": 1000, "gid": 1000},
                    }
                ],
            }
        ),
        json.dumps(
            {
                "version": 1,
                "mappings": [
                    {
                        "globus_identity": IDENTITY,
                        "match": [],
                        "poduser": {"uid": 1000, "gid": 1000},
                    }
                ],
            }
        ),
    ),
)
def test_json_uuid_regex_and_match_parse_errors_are_wrapped(tmp_path, contents):
    path = tmp_path / "idmap.json"
    path.write_text(contents)
    with pytest.raises(KubernetesIdentityMappingError, match="Unable to load"):
        KubernetesIdentityMapper(path)


def test_mapping_read_errors_are_wrapped(tmp_path, monkeypatch):
    path = tmp_path / "idmap.json"
    path.write_text('{"version": 1, "mappings": []}')

    def fail_read(self, *args, **kwargs):
        raise PermissionError("read denied")

    monkeypatch.setattr(pathlib.Path, "read_text", fail_read)
    with pytest.raises(KubernetesIdentityMappingError, match="Unable to load") as exc:
        KubernetesIdentityMapper(path)
    assert isinstance(exc.value.__cause__, PermissionError)


def test_missing_mapping_file_is_wrapped(tmp_path):
    with pytest.raises(KubernetesIdentityMappingError, match="Unable to load"):
        KubernetesIdentityMapper(tmp_path / "missing.json")


def _explicit_document(uid):
    return {
        "version": 1,
        "mappings": [
            {
                "globus_identity": IDENTITY,
                "poduser": {"uid": uid, "gid": 1000},
            }
        ],
    }


def test_in_place_identity_mapping_reload(tmp_path):
    mapper = make_mapper(
        tmp_path,
        [{"globus_identity": IDENTITY, "poduser": {"uid": 1000, "gid": 1000}}],
    )
    assert mapper.map_identities([{"sub": IDENTITY}]).poduser.uid == 1000

    mapper.config_path.write_text(json.dumps(_explicit_document(20000)))
    assert mapper.map_identities([{"sub": IDENTITY}]).poduser.uid == 20000


def test_atomic_identity_mapping_reload(tmp_path):
    mapper = make_mapper(
        tmp_path,
        [{"globus_identity": IDENTITY, "poduser": {"uid": 1000, "gid": 1000}}],
    )
    replacement = tmp_path / "idmap-next.json"
    replacement.write_text(json.dumps(_explicit_document(2000)))
    replacement.replace(mapper.config_path)

    assert mapper.map_identities([{"sub": IDENTITY}]).poduser.uid == 2000


def test_bad_reload_fails_closed_until_valid_config_returns(tmp_path):
    mapper = make_mapper(
        tmp_path,
        [{"globus_identity": IDENTITY, "poduser": {"uid": 1000, "gid": 1000}}],
    )
    bad = {
        "version": 1,
        "mappings": [{"globus_id": IDENTITY, "poduser": {"uid": 2000, "gid": 1000}}],
    }
    mapper.config_path.write_text(json.dumps(bad))
    for _ in range(2):
        with pytest.raises(KubernetesIdentityMappingError, match="Unable to load"):
            mapper.map_identities([{"sub": IDENTITY}])

    replacement = tmp_path / "idmap-next.json"
    replacement.write_text(json.dumps(_explicit_document(3000)))
    replacement.replace(mapper.config_path)
    assert mapper.map_identities([{"sub": IDENTITY}]).poduser.uid == 3000


def test_disappearing_mapping_file_fails_closed(tmp_path):
    mapper = make_mapper(
        tmp_path,
        [{"globus_identity": IDENTITY, "poduser": {"uid": 1000, "gid": 1000}}],
    )
    mapper.config_path.unlink()
    with pytest.raises(KubernetesIdentityMappingError, match="Unable to stat"):
        mapper.map_identities([{"sub": IDENTITY}])
