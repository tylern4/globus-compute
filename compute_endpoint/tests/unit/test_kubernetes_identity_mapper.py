from __future__ import annotations

import json
import pathlib
import uuid

import pytest
from globus_compute_endpoint.endpoint.kubernetes_backend.identity_mapper import (
    KUBERNETES_IDENTITY_MAPPING_VERSION,
    KubernetesIdentityMapper,
    KubernetesIdentityMappingError,
    KubernetesMappedIdentity,
    PodUser,
)


def _write_mapping(tmp_path: pathlib.Path, payload: object) -> pathlib.Path:
    path = tmp_path / "kubernetes_idmap.json"
    if isinstance(payload, str):
        path.write_text(payload)
    else:
        path.write_text(json.dumps(payload))
    return path


def _doc(mappings: list, version: int = 1) -> dict:
    return {"version": version, "mappings": mappings}


def _identity(sub: str, **extra) -> dict:
    return {"sub": sub, **extra}


def test_maps_explicit_globus_identity_and_poduser(tmp_path):
    ident = str(uuid.uuid4())
    path = _write_mapping(
        tmp_path,
        _doc(
            [
                {
                    "globus_identity": ident.upper(),
                    "poduser": {
                        "uid": 12345,
                        "gid": 12345,
                        "supplemental_groups": [54321, 11111],
                    },
                }
            ]
        ),
    )

    mapper = KubernetesIdentityMapper(path)
    assert mapper.version == KUBERNETES_IDENTITY_MAPPING_VERSION
    assert len(mapper.mappings) == 1

    mapped = mapper.map_identities(
        [_identity(str(uuid.UUID(ident)).upper()), _identity(str(uuid.uuid4()))]
    )

    assert mapped == KubernetesMappedIdentity(
        globus_identity=ident,
        poduser=PodUser(uid=12345, gid=12345, supplemental_groups=(11111, 54321)),
    )
    assert mapped.poduser.groups == (11111, 12345, 54321)


def test_maps_regex_match_over_identity_attributes(tmp_path):
    ident = str(uuid.uuid4())
    path = _write_mapping(
        tmp_path,
        _doc(
            [
                {
                    "match": {
                        "email": r".*@example\.org",
                        "username": r"alice\d+",
                    },
                    "poduser": {"uid": 1001, "gid": 1002},
                }
            ]
        ),
    )
    mapper = KubernetesIdentityMapper(path)

    mapped = mapper.map_identities(
        [
            _identity(
                ident,
                email="alice@example.org",
                username="alice42",
            )
        ]
    )
    assert mapped.globus_identity == ident
    assert mapped.poduser == PodUser(uid=1001, gid=1002)


def test_match_requires_fullmatch_and_all_attributes(tmp_path):
    ident = str(uuid.uuid4())
    path = _write_mapping(
        tmp_path,
        _doc(
            [
                {
                    "match": {"email": r".*@example\.org", "name": "Alice"},
                    "poduser": {"uid": 1001, "gid": 1001},
                }
            ]
        ),
    )
    mapper = KubernetesIdentityMapper(path)

    with pytest.raises(KubernetesIdentityMappingError, match="No Kubernetes"):
        mapper.map_identities(
            [_identity(ident, email="x@example.org.evil", name="Alice")]
        )
    with pytest.raises(KubernetesIdentityMappingError, match="No Kubernetes"):
        mapper.map_identities(
            [_identity(ident, email="x@example.org", name="Alice Smith")]
        )


def test_mapping_requires_explicit_identity_or_match(tmp_path):
    path = _write_mapping(
        tmp_path,
        _doc([{"poduser": {"uid": 1000, "gid": 1000}}]),
    )
    with pytest.raises(
        KubernetesIdentityMappingError, match="requires globus_identity or match"
    ):
        KubernetesIdentityMapper(path)


@pytest.mark.parametrize(
    "document",
    (
        {"version": 1},
        {
            "version": 2,
            "mappings": [
                {"globus_identity": str(uuid.uuid4()), "poduser": {"uid": 1, "gid": 1}}
            ],
        },
        {
            "version": "1",
            "mappings": [
                {"globus_identity": str(uuid.uuid4()), "poduser": {"uid": 1, "gid": 1}}
            ],
        },
        {
            "version": True,
            "mappings": [
                {"globus_identity": str(uuid.uuid4()), "poduser": {"uid": 1, "gid": 1}}
            ],
        },
        {"version": 1, "mappings": []},
        {"version": 1, "mappings": "not-a-list"},
        {"version": 1, "mappings": [], "extra": 1},
        {"mappings": []},
    ),
)
def test_rejects_invalid_top_level_document(tmp_path, document):
    path = _write_mapping(tmp_path, document)
    with pytest.raises(KubernetesIdentityMappingError):
        KubernetesIdentityMapper(path)


@pytest.mark.parametrize(
    "mapping",
    (
        {
            "globus_identity": str(uuid.uuid4()),
            "poduser": {"uid": 1, "gid": 1},
            "extra": 1,
        },
        {"globus_identity": "not-a-uuid", "poduser": {"uid": 1, "gid": 1}},
        {"globus_identity": 123, "poduser": {"uid": 1, "gid": 1}},
        {"globus_identity": str(uuid.uuid4())},
        {"globus_identity": str(uuid.uuid4()), "poduser": {"uid": 1}},
        {
            "globus_identity": str(uuid.uuid4()),
            "poduser": {"uid": 1, "gid": 1, "extra": 1},
        },
        {"globus_identity": str(uuid.uuid4()), "poduser": {"uid": 0, "gid": 1}},
        {"globus_identity": str(uuid.uuid4()), "poduser": {"uid": 1, "gid": -1}},
        {"globus_identity": str(uuid.uuid4()), "poduser": {"uid": True, "gid": 1}},
        {"globus_identity": str(uuid.uuid4()), "poduser": {"uid": "1000", "gid": 1}},
        {
            "globus_identity": str(uuid.uuid4()),
            "poduser": {"uid": 1, "gid": 1, "supplemental_groups": "1"},
        },
        {
            "globus_identity": str(uuid.uuid4()),
            "poduser": {"uid": 1, "gid": 1, "supplemental_groups": [1, 1]},
        },
        {
            "globus_identity": str(uuid.uuid4()),
            "poduser": {"uid": 1, "gid": 1, "supplemental_groups": [0]},
        },
        {"globus_identity": str(uuid.uuid4()), "poduser": {"uid": 2**31, "gid": 1}},
        {"match": {}, "poduser": {"uid": 1, "gid": 1}},
        {
            "globus_identity": None,
            "match": {"email": ".*"},
            "poduser": {"uid": 1, "gid": 1},
        },
        {"match": None, "poduser": {"uid": 1, "gid": 1}},
        {
            "globus_identity": str(uuid.uuid4()),
            "match": None,
            "poduser": {"uid": 1, "gid": 1},
        },
        {"match": {"invalid": "x"}, "poduser": {"uid": 1, "gid": 1}},
        {"match": {"email": ""}, "poduser": {"uid": 1, "gid": 1}},
        {"match": {"email": "["}, "poduser": {"uid": 1, "gid": 1}},
        {"match": {"email": 123}, "poduser": {"uid": 1, "gid": 1}},
    ),
)
def test_rejects_invalid_mapping_entries(tmp_path, mapping):
    path = _write_mapping(tmp_path, _doc([mapping]))
    with pytest.raises(KubernetesIdentityMappingError):
        KubernetesIdentityMapper(path)


def test_rejects_duplicate_explicit_identity_entries(tmp_path):
    ident = str(uuid.uuid4())
    path = _write_mapping(
        tmp_path,
        _doc(
            [
                {"globus_identity": ident, "poduser": {"uid": 1, "gid": 1}},
                {"globus_identity": ident, "poduser": {"uid": 2, "gid": 2}},
            ]
        ),
    )
    with pytest.raises(
        KubernetesIdentityMappingError, match="duplicate globus_identity"
    ):
        KubernetesIdentityMapper(path)


def test_rejects_missing_invalid_and_non_mapping_identity_sets(tmp_path):
    ident = str(uuid.uuid4())
    path = _write_mapping(
        tmp_path,
        _doc([{"globus_identity": ident, "poduser": {"uid": 1, "gid": 1}}]),
    )
    mapper = KubernetesIdentityMapper(path)

    for identity_set in (
        [],
        "not-a-list",
        123,
        [None],
        [{}],
        [{"sub": "not-a-uuid"}],
        [{"sub": ident}, {"sub": ident.upper(), "email": "different@example.org"}],
    ):
        with pytest.raises(KubernetesIdentityMappingError):
            mapper.map_identities(identity_set)  # type: ignore[arg-type]


def test_deduplicates_identical_identity_entries(tmp_path):
    ident = str(uuid.uuid4())
    path = _write_mapping(
        tmp_path,
        _doc([{"globus_identity": ident, "poduser": {"uid": 1, "gid": 1}}]),
    )
    mapper = KubernetesIdentityMapper(path)
    mapped = mapper.map_identities([_identity(ident), _identity(ident.upper())])
    assert mapped.globus_identity == ident


def test_rejects_ambiguous_multiple_matched_globus_identities(tmp_path):
    a, b = str(uuid.uuid4()), str(uuid.uuid4())
    path = _write_mapping(
        tmp_path,
        _doc(
            [
                {
                    "match": {"email": r".*@example\.org"},
                    "poduser": {"uid": 1, "gid": 1},
                },
            ]
        ),
    )
    mapper = KubernetesIdentityMapper(path)
    with pytest.raises(
        KubernetesIdentityMappingError, match="multiple Globus identities"
    ):
        mapper.map_identities(
            [
                _identity(a, email="a@example.org"),
                _identity(b, email="b@example.org"),
            ]
        )


def test_rejects_ambiguous_multiple_podusers_for_one_identity(tmp_path):
    ident = str(uuid.uuid4())
    path = _write_mapping(
        tmp_path,
        _doc(
            [
                {
                    "match": {"email": r".*@example\.org"},
                    "poduser": {"uid": 1, "gid": 1},
                },
                {
                    "match": {"email": r".*@example\.org"},
                    "poduser": {"uid": 2, "gid": 2},
                },
            ]
        ),
    )
    mapper = KubernetesIdentityMapper(path)
    with pytest.raises(KubernetesIdentityMappingError, match="multiple pod users"):
        mapper.map_identities([_identity(ident, email="a@example.org")])


def test_same_poduser_from_overlapping_entries_is_accepted(tmp_path):
    ident = str(uuid.uuid4())
    path = _write_mapping(
        tmp_path,
        _doc(
            [
                {
                    "match": {"email": r".*@example\.org"},
                    "poduser": {"uid": 7, "gid": 7},
                },
                {
                    "globus_identity": ident,
                    "match": {"username": r"alice"},
                    "poduser": {"uid": 7, "gid": 7},
                },
            ]
        ),
    )
    mapper = KubernetesIdentityMapper(path)
    mapped = mapper.map_identities(
        [_identity(ident, email="alice@example.org", username="alice")]
    )
    assert mapped.poduser == PodUser(uid=7, gid=7)


def test_rejects_invalid_json_missing_file_and_unknown_match_attribute(tmp_path):
    bad_json = _write_mapping(tmp_path, "{not json")
    with pytest.raises(KubernetesIdentityMappingError, match="not valid JSON"):
        KubernetesIdentityMapper(bad_json)

    with pytest.raises(KubernetesIdentityMappingError, match="not found"):
        KubernetesIdentityMapper(tmp_path / "missing.json")

    unknown_attr = _write_mapping(
        tmp_path,
        _doc(
            [
                {
                    "match": {"unexpected_attribute": "x"},
                    "poduser": {"uid": 1, "gid": 1},
                }
            ]
        ),
    )
    with pytest.raises(KubernetesIdentityMappingError, match="unexpected key"):
        KubernetesIdentityMapper(unknown_attr)


@pytest.mark.parametrize(
    "supplemental_groups",
    (
        [1, 1],
        "12",
        [0],
        [-5],
        [True],
        [2**31],
        ["1"],
    ),
)
def test_poduser_validates_direct_construction(supplemental_groups):
    with pytest.raises(KubernetesIdentityMappingError):
        PodUser(uid=1, gid=1, supplemental_groups=supplemental_groups)


def test_poduser_normalizes_supplemental_groups_to_sorted_tuple():
    user = PodUser(uid=1, gid=2, supplemental_groups=[5, 3, 4])
    assert user.supplemental_groups == (3, 4, 5)
    assert user.groups == (2, 3, 4, 5)


def test_mapped_identity_requires_uuid():
    with pytest.raises(KubernetesIdentityMappingError):
        KubernetesMappedIdentity(
            globus_identity="not-a-uuid",
            poduser=PodUser(uid=1, gid=1),
        )
