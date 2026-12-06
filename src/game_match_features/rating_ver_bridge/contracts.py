"""Data contracts for cross-season rating migration and optimistic schema locking."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class OptimisticLockConflictError(RuntimeError):
    """Raised when a schema update carries an outdated revision number."""

    def __init__(self, season_id: str, expected_revision: int, actual_revision: int) -> None:
        self.season_id = season_id
        self.expected_revision = expected_revision
        self.actual_revision = actual_revision
        super().__init__(
            f"Optimistic lock conflict on season {season_id}: "
            f"expected revision {expected_revision}, actual revision {actual_revision}"
        )


@dataclass(frozen=True)
class SeasonSchemaSpec:
    """Versioned season feature schema metadata persisted in WAL registry."""

    season_id: str
    schema_version: str
    revision: int
    season_start: int
    season_end: int
    soft_reset_anchor_mmr: float
    carryover_weight: float
    feature_fields: tuple[str, ...]
    field_renames: dict[str, str]
    field_scales: dict[str, float]
    schema_digest: str = ""
    is_active: bool = False
    updated_ts: int = 0

    @classmethod
    def from_dict(cls, payload: dict[str, Any], is_active: bool = False, updated_ts: int = 0) -> SeasonSchemaSpec:
        return cls(
            season_id=str(payload["season_id"]),
            schema_version=str(payload["schema_version"]),
            revision=int(payload["revision"]),
            season_start=int(payload["season_start"]),
            season_end=int(payload["season_end"]),
            soft_reset_anchor_mmr=float(payload["soft_reset_anchor_mmr"]),
            carryover_weight=float(payload["carryover_weight"]),
            feature_fields=tuple(str(f) for f in payload["feature_fields"]),
            field_renames={str(k): str(v) for k, v in payload.get("field_renames", {}).items()},
            field_scales={str(k): float(v) for k, v in payload.get("field_scales", {}).items()},
            schema_digest=str(payload.get("schema_digest", "")),
            is_active=is_active,
            updated_ts=updated_ts,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "season_id": self.season_id,
            "schema_version": self.schema_version,
            "revision": self.revision,
            "season_start": self.season_start,
            "season_end": self.season_end,
            "soft_reset_anchor_mmr": self.soft_reset_anchor_mmr,
            "carryover_weight": self.carryover_weight,
            "feature_fields": list(self.feature_fields),
            "field_renames": dict(self.field_renames),
            "field_scales": dict(self.field_scales),
            "schema_digest": self.schema_digest,
            "is_active": self.is_active,
            "updated_ts": self.updated_ts,
        }


@dataclass(frozen=True)
class SchemaUpdateProposal:
    """Proposed update to an existing season schema protected by expected_revision."""

    season_id: str
    expected_revision: int
    soft_reset_anchor_mmr: float | None = None
    carryover_weight: float | None = None
    field_scales: dict[str, float] | None = None
    updated_ts: int = 0


@dataclass(frozen=True)
class SchemaCommitResult:
    """Structured result of an optimistic-lock schema update attempt."""

    committed: bool
    season_id: str
    previous_revision: int
    current_revision: int
    previous_digest: str
    current_digest: str
    cache_invalidated: bool
    conflict_reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "committed": self.committed,
            "season_id": self.season_id,
            "previous_revision": self.previous_revision,
            "current_revision": self.current_revision,
            "previous_digest": self.previous_digest,
            "current_digest": self.current_digest,
            "cache_invalidated": self.cache_invalidated,
            "conflict_reason": self.conflict_reason,
        }


@dataclass(frozen=True)
class MigratedFeatureSet:
    """Player feature dictionary aligned to the active target season schema."""

    player_id: str
    source_season_id: str
    source_schema_version: str
    target_season_id: str
    target_schema_version: str
    target_schema_digest: str
    migrated: bool
    mmr_before: float
    mmr_after: float
    aligned_features: dict[str, float]
    renamed_fields: tuple[str, ...]
    missing_fields: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "player_id": self.player_id,
            "source_season_id": self.source_season_id,
            "source_schema_version": self.source_schema_version,
            "target_season_id": self.target_season_id,
            "target_schema_version": self.target_schema_version,
            "target_schema_digest": self.target_schema_digest,
            "migrated": self.migrated,
            "mmr_before": self.mmr_before,
            "mmr_after": self.mmr_after,
            "aligned_features": dict(self.aligned_features),
            "renamed_fields": list(self.renamed_fields),
            "missing_fields": list(self.missing_fields),
        }
