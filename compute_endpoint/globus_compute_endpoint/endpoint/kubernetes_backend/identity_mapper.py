from __future__ import annotations

import json
import os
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
        self._config_signature, self._mappings = self._load_configuration()

    @staticmethod
    def _stat_signature(stat: os.stat_result) -> tuple[int, int, int]:
        return stat.st_ino, stat.st_mtime_ns, stat.st_size

    @staticmethod
    def _parse_mappings(raw: t.Any) -> tuple[_MappingEntry, ...]:
        if not isinstance(raw, abc.Mapping) or set(raw) != {"version", "mappings"}:
            raise ValueError("Root must contain only version and mappings")
        if type(raw["version"]) is not int or raw["version"] != 1:
            raise ValueError("Identity mapping version must be 1")
        if not isinstance(raw["mappings"], list):
            raise ValueError("Identity mappings must be a list")

        mappings = []
        for index, entry in enumerate(raw["mappings"]):
            if not isinstance(entry, abc.Mapping):
                raise ValueError(f"Mapping {index} must be an object")
            if set(entry) - {"globus_identity", "match", "poduser"}:
                raise ValueError(f"Mapping {index} contains unknown keys")

            globus_identity = entry.get("globus_identity")
            match = entry.get("match", {})
            if globus_identity is None and not match:
                raise ValueError(f"Mapping {index} has no identity criteria")
            if globus_identity is not None:
                if not isinstance(globus_identity, str):
                    raise ValueError(f"Mapping {index} identity must be a UUID string")
                globus_identity = str(uuid.UUID(globus_identity))
            if not isinstance(match, abc.Mapping) or not all(
                isinstance(pattern, str) for pattern in match.values()
            ):
                raise ValueError(f"Mapping {index} match must contain string patterns")

            poduser = entry.get("poduser")
            if not isinstance(poduser, abc.Mapping):
                raise ValueError(f"Mapping {index} poduser must be an object")
            if set(poduser) - {"uid", "gid", "supplemental_groups"}:
                raise ValueError(f"Mapping {index} poduser contains unknown keys")
            groups = poduser.get("supplemental_groups", [])
            if not isinstance(groups, list):
                raise ValueError(f"Mapping {index} supplemental_groups must be a list")
            for name, value in (
                ("uid", poduser.get("uid")),
                ("gid", poduser.get("gid")),
                *(("supplemental_groups", group) for group in groups),
            ):
                if type(value) is not int or value <= 0:
                    raise ValueError(
                        f"Mapping {index} {name} must be a positive integer"
                    )

            mappings.append(
                _MappingEntry(
                    globus_identity=globus_identity,
                    match_patterns=tuple(
                        (attr, re.compile(pattern)) for attr, pattern in match.items()
                    ),
                    poduser=PodUser(
                        uid=poduser["uid"],
                        gid=poduser["gid"],
                        supplemental_groups=tuple(sorted(groups)),
                    ),
                )
            )
        return tuple(mappings)

    def _load_configuration(
        self,
    ) -> tuple[tuple[int, int, int], tuple[_MappingEntry, ...]]:
        try:
            before = self._stat_signature(self.config_path.stat())
            raw = json.loads(self.config_path.read_text())
            after = self._stat_signature(self.config_path.stat())
            if before != after:
                raise OSError("Identity mapping changed while it was being read")
            return after, self._parse_mappings(raw)
        except Exception as e:
            raise KubernetesIdentityMappingError(
                f"Unable to load Kubernetes identity mapping ({self.config_path}): "
                f"{type(e).__name__}: {e}"
            ) from e

    def _reload_if_changed(self) -> None:
        try:
            signature = self._stat_signature(self.config_path.stat())
        except OSError as e:
            raise KubernetesIdentityMappingError(
                f"Unable to stat Kubernetes identity mapping ({self.config_path})"
            ) from e
        if signature != self._config_signature:
            # A bad reload fails closed. Retain the old values only so a later valid
            # replacement can be loaded; never authorize against stale configuration.
            signature, mappings = self._load_configuration()
            self._config_signature, self._mappings = signature, mappings

    def map_identities(
        self, identity_set: t.Iterable[t.Mapping[str, t.Any]]
    ) -> KubernetesMappedIdentity:
        """Only the server-supplied identity set needs validation here."""
        self._reload_if_changed()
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
