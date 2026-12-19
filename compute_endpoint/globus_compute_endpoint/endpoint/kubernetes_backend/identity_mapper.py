from __future__ import annotations

import json
import pathlib
import re
import typing as t
import uuid
from collections import abc
from dataclasses import dataclass


class KubernetesIdentityMappingError(ValueError):
    """The incoming identity set does not identify exactly one configured user."""


@dataclass(frozen=True)
class PodUser:
    """Numeric Pod identity; no host account or NSS lookups are involved."""

    uid: int
    gid: int
    supplemental_groups: tuple[int, ...] = ()

    @property
    def groups(self) -> tuple[int, ...]:
        return tuple(sorted({self.gid, *self.supplemental_groups}))


@dataclass(frozen=True)
class KubernetesMappedIdentity:
    globus_identity: str
    poduser: PodUser


@dataclass(frozen=True)
class _MappingEntry:
    globus_identity: str | None
    match_patterns: tuple[tuple[str, re.Pattern[str]], ...]
    poduser: PodUser

    def matches(self, identity: abc.Mapping[str, t.Any]) -> bool:
        if self.globus_identity not in (None, identity["sub"]):
            return False
        return all(
            isinstance(identity.get(attr), str)
            and pattern.fullmatch(identity[attr]) is not None
            for attr, pattern in self.match_patterns
        )


class KubernetesIdentityMapper:
    """Match submitted identity data to the administrator's static pod users."""

    def __init__(self, config_path: str | pathlib.Path):
        self.config_path = pathlib.Path(config_path)
        try:
            raw = json.loads(self.config_path.read_text())
        except FileNotFoundError as e:
            raise KubernetesIdentityMappingError(
                f"Kubernetes identity mapping file not found ({self.config_path})"
            ) from e
        self._mappings = tuple(
            _MappingEntry(
                globus_identity=(
                    str(uuid.UUID(entry["globus_identity"]))
                    if entry.get("globus_identity") is not None
                    else None
                ),
                match_patterns=tuple(
                    (attr, re.compile(pattern))
                    for attr, pattern in entry.get("match", {}).items()
                ),
                poduser=PodUser(
                    uid=entry["poduser"]["uid"],
                    gid=entry["poduser"]["gid"],
                    supplemental_groups=tuple(
                        sorted(entry["poduser"].get("supplemental_groups", []))
                    ),
                ),
            )
            for entry in raw["mappings"]
        )

    def map_identities(
        self, identity_set: t.Iterable[t.Mapping[str, t.Any]]
    ) -> KubernetesMappedIdentity:
        """Only the server-supplied identity set needs validation here."""
        identities: dict[str, abc.Mapping[str, t.Any]] = {}
        for identity in identity_set:
            if not isinstance(identity, abc.Mapping):
                raise KubernetesIdentityMappingError("Identity must be a mapping")
            sub = identity.get("sub")
            if not isinstance(sub, str):
                raise KubernetesIdentityMappingError("Identity is missing a string sub")
            try:
                canonical = str(uuid.UUID(sub))
            except ValueError as e:
                raise KubernetesIdentityMappingError(
                    "Identity sub must be a UUID"
                ) from e
            normalized = {**identity, "sub": canonical}
            existing = identities.get(canonical)
            if existing is not None and existing != normalized:
                raise KubernetesIdentityMappingError(
                    "Conflicting entries for the same identity"
                )
            identities[canonical] = normalized

        matches = [
            (sub, entry.poduser)
            for entry in self._mappings
            for sub, identity in identities.items()
            if entry.matches(identity)
        ]
        if not matches:
            raise KubernetesIdentityMappingError("No identity mapping matched")
        subjects = {sub for sub, _ in matches}
        podusers = {poduser for _, poduser in matches}
        if len(subjects) != 1 or len(podusers) != 1:
            raise KubernetesIdentityMappingError("Identity mapping is ambiguous")
        return KubernetesMappedIdentity(subjects.pop(), podusers.pop())
