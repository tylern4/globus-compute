from __future__ import annotations

import json
import pathlib
import re
import typing as t
import uuid
from collections import abc
from dataclasses import dataclass

# Version of the static Kubernetes identity-mapping file format.  This is
# intentionally separate from the Globus POSIX identity-mapping format: the
# Kubernetes mapper must never consult NSS/pwd or host groups.
KUBERNETES_IDENTITY_MAPPING_VERSION = 1

_TOP_LEVEL_KEYS = frozenset({"version", "mappings"})
_MAPPING_KEYS = frozenset({"globus_identity", "match", "poduser"})
_PODUSER_KEYS = frozenset({"uid", "gid", "supplemental_groups"})
_MATCH_ATTRIBUTES = frozenset(
    {
        "sub",
        "username",
        "email",
        "name",
        "organization",
        "identity_provider",
        "identity_provider_display_name",
    }
)

_MAX_ID = 2**31 - 1


class KubernetesIdentityMappingError(ValueError):
    """Raised when a Kubernetes identity mapping cannot be loaded or applied."""


@dataclass(frozen=True)
class PodUser:
    """Numeric identity for the user endpoint container.

    This deliberately contains no ``pwd`` record and no host group lookup.
    """

    uid: int
    gid: int
    supplemental_groups: tuple[int, ...] = ()

    def __post_init__(self):
        _validate_id(self.uid, "uid")
        _validate_id(self.gid, "gid")
        if isinstance(self.supplemental_groups, (str, bytes)):
            raise KubernetesIdentityMappingError(
                "supplemental_groups must be an iterable of integers"
            )
        try:
            groups = tuple(self.supplemental_groups)
        except TypeError as e:
            raise KubernetesIdentityMappingError(
                "supplemental_groups must be an iterable of integers"
            ) from e
        for group in groups:
            _validate_id(group, "supplemental group")
        if len(set(groups)) != len(groups):
            raise KubernetesIdentityMappingError(
                "supplemental_groups contains duplicates"
            )
        object.__setattr__(self, "supplemental_groups", tuple(sorted(groups)))

    @property
    def groups(self) -> tuple[int, ...]:
        """All groups, including the primary GID, in deterministic order."""
        return tuple(sorted({self.gid, *self.supplemental_groups}))


@dataclass(frozen=True)
class KubernetesMappedIdentity:
    """Result of a successful Kubernetes identity mapping."""

    globus_identity: str
    poduser: PodUser

    def __post_init__(self):
        if not isinstance(self.globus_identity, str):
            raise KubernetesIdentityMappingError("globus identity must be a string")
        try:
            canonical = str(uuid.UUID(self.globus_identity))
        except (ValueError, AttributeError, TypeError) as e:
            raise KubernetesIdentityMappingError(
                "globus identity must be a UUID"
            ) from e
        object.__setattr__(self, "globus_identity", canonical)


def _validate_id(value: t.Any, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise KubernetesIdentityMappingError(f"{field_name} must be an integer")
    if value <= 0:
        raise KubernetesIdentityMappingError(f"{field_name} must be non-zero")
    if value > _MAX_ID:
        raise KubernetesIdentityMappingError(f"{field_name} is too large")
    return value


@dataclass(frozen=True)
class _MappingEntry:
    globus_identity: str | None
    match_patterns: tuple[tuple[str, re.Pattern[str]], ...]
    poduser: PodUser

    def matches(self, identity: t.Mapping[str, t.Any]) -> bool:
        sub = identity["sub"]
        if self.globus_identity is not None and sub != self.globus_identity:
            return False
        for attr, pattern in self.match_patterns:
            value = identity.get(attr)
            if not isinstance(value, str) or pattern.fullmatch(value) is None:
                return False
        return True


def _require_closed_keys(
    value: abc.Mapping[str, t.Any], allowed: frozenset[str], where: str
) -> None:
    if not isinstance(value, abc.Mapping):
        raise KubernetesIdentityMappingError(f"{where} must be a mapping")
    unexpected = set(value) - allowed
    if unexpected:
        raise KubernetesIdentityMappingError(
            f"{where} contains unexpected key(s): {', '.join(sorted(unexpected))}"
        )


def _parse_poduser(raw: t.Any, index: int) -> PodUser:
    where = f"mappings[{index}].poduser"
    _require_closed_keys(raw, _PODUSER_KEYS, where)
    if "uid" not in raw or "gid" not in raw:
        raise KubernetesIdentityMappingError(f"{where} requires uid and gid")
    uid = _validate_id(raw["uid"], f"{where}.uid")
    gid = _validate_id(raw["gid"], f"{where}.gid")
    groups_raw = raw.get("supplemental_groups", [])
    if not isinstance(groups_raw, (list, tuple)):
        raise KubernetesIdentityMappingError(
            f"{where}.supplemental_groups must be a list"
        )
    groups: list[int] = []
    for group in groups_raw:
        groups.append(_validate_id(group, f"{where}.supplemental_groups"))
    if len(set(groups)) != len(groups):
        raise KubernetesIdentityMappingError(
            f"{where}.supplemental_groups contains duplicates"
        )
    return PodUser(uid=uid, gid=gid, supplemental_groups=tuple(sorted(groups)))


def _parse_entry(raw: t.Any, index: int) -> _MappingEntry:
    where = f"mappings[{index}]"
    _require_closed_keys(raw, _MAPPING_KEYS, where)
    if "poduser" not in raw:
        raise KubernetesIdentityMappingError(f"{where} requires poduser")

    globus_identity = None
    if "globus_identity" in raw:
        globus_identity = raw["globus_identity"]
        if not isinstance(globus_identity, str):
            raise KubernetesIdentityMappingError(
                f"{where}.globus_identity must be a UUID string"
            )
        try:
            globus_identity = str(uuid.UUID(globus_identity))
        except (ValueError, AttributeError, TypeError) as e:
            raise KubernetesIdentityMappingError(
                f"{where}.globus_identity must be a UUID string"
            ) from e

    patterns: list[tuple[str, re.Pattern[str]]] = []
    if "match" in raw:
        match_raw = raw["match"]
        _require_closed_keys(match_raw, _MATCH_ATTRIBUTES, f"{where}.match")
        if not match_raw:
            raise KubernetesIdentityMappingError(
                f"{where}.match must contain at least one attribute"
            )
        for attr, pattern_text in match_raw.items():
            if not isinstance(pattern_text, str) or not pattern_text:
                raise KubernetesIdentityMappingError(
                    f"{where}.match.{attr} must be a non-empty regex string"
                )
            try:
                patterns.append((attr, re.compile(pattern_text)))
            except re.error as e:
                raise KubernetesIdentityMappingError(
                    f"{where}.match.{attr} is not a valid regular expression"
                ) from e

    if globus_identity is None and not patterns:
        raise KubernetesIdentityMappingError(
            f"{where} requires globus_identity or match"
        )

    return _MappingEntry(
        globus_identity=globus_identity,
        match_patterns=tuple(patterns),
        poduser=_parse_poduser(raw["poduser"], index),
    )


class KubernetesIdentityMapper:
    """Load and apply the versioned static Kubernetes identity mapping.

    Example file::

        {
          "version": 1,
          "mappings": [
            {
              "globus_identity": "11111111-1111-1111-1111-111111111111",
              "poduser": {
                "uid": 12345,
                "gid": 12345,
                "supplemental_groups": [54321]
              }
            },
            {
              "match": {"email": ".*@example\\.org"},
              "poduser": {"uid": 12346, "gid": 12346}
            }
          ]
        }

    Matching is fail-closed: exactly one submitted Globus identity must match,
    and that identity must resolve to exactly one pod user.  This class is
    static for the prototype; it does not watch the file for changes.
    """

    def __init__(self, config_path: str | pathlib.Path):
        self.config_path = pathlib.Path(config_path)
        self.version = KUBERNETES_IDENTITY_MAPPING_VERSION
        self._mappings: tuple[_MappingEntry, ...] = ()
        self.load()

    def load(self) -> None:
        try:
            raw = json.loads(self.config_path.read_text())
        except FileNotFoundError as e:
            raise KubernetesIdentityMappingError(
                f"Kubernetes identity mapping file not found ({self.config_path})"
            ) from e
        except OSError as e:
            raise KubernetesIdentityMappingError(
                f"Unable to read Kubernetes identity mapping file ({type(e).__name__})"
            ) from e
        except json.JSONDecodeError as e:
            raise KubernetesIdentityMappingError(
                "Kubernetes identity mapping file is not valid JSON"
            ) from e

        _require_closed_keys(raw, _TOP_LEVEL_KEYS, "Kubernetes identity mapping")
        version = raw.get("version")
        if (
            isinstance(version, bool)
            or not isinstance(version, int)
            or version != KUBERNETES_IDENTITY_MAPPING_VERSION
        ):
            raise KubernetesIdentityMappingError(
                "Kubernetes identity mapping version must be"
                f" {KUBERNETES_IDENTITY_MAPPING_VERSION}"
            )

        mappings_raw = raw.get("mappings")
        if not isinstance(mappings_raw, list) or not mappings_raw:
            raise KubernetesIdentityMappingError(
                "Kubernetes identity mapping requires a non-empty mappings list"
            )
        parsed = tuple(
            _parse_entry(entry, index) for index, entry in enumerate(mappings_raw)
        )
        explicit_identities = [
            entry.globus_identity
            for entry in parsed
            if entry.globus_identity is not None
        ]
        if len(set(explicit_identities)) != len(explicit_identities):
            raise KubernetesIdentityMappingError(
                "Kubernetes identity mapping contains duplicate globus_identity entries"
            )
        self._mappings = parsed

    @property
    def mappings(self) -> tuple[_MappingEntry, ...]:
        return self._mappings

    def map_identities(
        self, identity_set: t.Iterable[t.Mapping[str, t.Any]]
    ) -> KubernetesMappedIdentity:
        """Map a submitted identity set to one Kubernetes pod user.

        :raises KubernetesIdentityMappingError: if the identity set is malformed,
            no mapping matches, or the result is ambiguous.
        """
        if isinstance(identity_set, (str, bytes)) or not isinstance(
            identity_set, abc.Iterable
        ):
            raise KubernetesIdentityMappingError(
                "identity_set must be an iterable of identity mappings"
            )

        identities: dict[str, abc.Mapping[str, t.Any]] = {}
        for index, identity in enumerate(identity_set):
            if not isinstance(identity, abc.Mapping):
                raise KubernetesIdentityMappingError(
                    f"identity_set[{index}] must be a mapping"
                )
            sub = identity.get("sub")
            if not isinstance(sub, str) or not sub:
                raise KubernetesIdentityMappingError(
                    f"identity_set[{index}] is missing a string sub"
                )
            try:
                canonical = str(uuid.UUID(sub))
            except (ValueError, AttributeError, TypeError) as e:
                raise KubernetesIdentityMappingError(
                    f"identity_set[{index}].sub must be a UUID"
                ) from e
            normalized = {**identity, "sub": canonical}
            existing = identities.get(canonical)
            if existing is not None and dict(existing) != normalized:
                raise KubernetesIdentityMappingError(
                    f"identity_set contains conflicting entries for {canonical}"
                )
            identities[canonical] = normalized

        matches: list[tuple[str, PodUser]] = []
        for entry in self._mappings:
            for sub, identity in identities.items():
                if entry.matches(identity):
                    matches.append((sub, entry.poduser))

        if not matches:
            raise KubernetesIdentityMappingError(
                "No Kubernetes identity mapping matched the submitted identity set"
            )

        matched_subs = {sub for sub, _ in matches}
        if len(matched_subs) != 1:
            raise KubernetesIdentityMappingError(
                "Identity set matched multiple Globus identities; refusing to choose"
            )

        matched_podusers = {poduser for _, poduser in matches}
        if len(matched_podusers) != 1:
            raise KubernetesIdentityMappingError(
                "Globus identity matched multiple pod users; refusing to choose"
            )

        return KubernetesMappedIdentity(
            globus_identity=next(iter(matched_subs)),
            poduser=next(iter(matched_podusers)),
        )
