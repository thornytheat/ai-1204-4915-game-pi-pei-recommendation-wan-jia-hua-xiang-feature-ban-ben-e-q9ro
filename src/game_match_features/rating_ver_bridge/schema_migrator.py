"""Cross-season rating soft-reset, schema versioning, CAS locking, and digest cache."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from typing import Any

from game_match_features.core.profile_wal_db import ProfileWalDatabase

from .contracts import (
    MigratedFeatureSet,
    OptimisticLockConflictError,
    SchemaCommitResult,
    SchemaUpdateProposal,
    SeasonSchemaSpec,
)


def compute_schema_digest(spec: SeasonSchemaSpec) -> str:
    """Compute a deterministic SHA-256 digest over schema semantics and revision."""
    canonical = {
        "season_id": spec.season_id,
        "schema_version": spec.schema_version,
        "revision": spec.revision,
        "season_start": spec.season_start,
        "season_end": spec.season_end,
        "soft_reset_anchor_mmr": round(spec.soft_reset_anchor_mmr, 6),
        "carryover_weight": round(spec.carryover_weight, 6),
        "feature_fields": list(spec.feature_fields),
        "field_renames": dict(sorted(spec.field_renames.items())),
        "field_scales": {k: round(v, 6) for k, v in sorted(spec.field_scales.items())},
    }
    raw = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


class SeasonSchemaMigrator:
    """Persists season schemas in WAL, enforces optimistic CAS writes, and migrates features."""

    def __init__(
        self,
        database: ProfileWalDatabase,
        min_mmr: float = 400.0,
        max_mmr: float = 4200.0,
    ) -> None:
        self._db = database
        self._min_mmr = float(min_mmr)
        self._max_mmr = float(max_mmr)
        self._mapping_cache: dict[tuple[str, str, str], dict[str, Any]] = {}
        self._cached_active_digest: str = ""
        self._cache_invalidation_count: int = 0

    @property
    def cache_invalidation_count(self) -> int:
        return self._cache_invalidation_count

    @property
    def cached_active_digest(self) -> str:
        return self._cached_active_digest

    def _invalidate_cache_if_digest_changed(self, new_digest: str) -> bool:
        """Purge cached schema mappings immediately when active schema digest changes."""
        if self._cached_active_digest and self._cached_active_digest != new_digest:
            self._mapping_cache.clear()
            self._cached_active_digest = new_digest
            self._cache_invalidation_count += 1
            return True
        self._cached_active_digest = new_digest
        return False

    def register_schema(self, spec: SeasonSchemaSpec, activate: bool = False) -> SeasonSchemaSpec:
        """Insert or initialize a season schema specification in SQLite WAL."""
        digest = compute_schema_digest(spec)
        stored = SeasonSchemaSpec(
            season_id=spec.season_id,
            schema_version=spec.schema_version,
            revision=spec.revision,
            season_start=spec.season_start,
            season_end=spec.season_end,
            soft_reset_anchor_mmr=spec.soft_reset_anchor_mmr,
            carryover_weight=spec.carryover_weight,
            feature_fields=spec.feature_fields,
            field_renames=dict(spec.field_renames),
            field_scales=dict(spec.field_scales),
            schema_digest=digest,
            is_active=activate or spec.is_active,
            updated_ts=spec.updated_ts,
        )
        with self._db.transaction() as conn:
            if stored.is_active:
                conn.execute("UPDATE season_schema_registry SET is_active = 0")
            conn.execute(
                """
                INSERT INTO season_schema_registry (
                    season_id, schema_version, revision, season_start, season_end,
                    soft_reset_anchor_mmr, carryover_weight, feature_fields_json,
                    field_renames_json, field_scales_json, schema_digest, is_active, updated_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(season_id) DO UPDATE SET
                    schema_version = excluded.schema_version,
                    revision = excluded.revision,
                    season_start = excluded.season_start,
                    season_end = excluded.season_end,
                    soft_reset_anchor_mmr = excluded.soft_reset_anchor_mmr,
                    carryover_weight = excluded.carryover_weight,
                    feature_fields_json = excluded.feature_fields_json,
                    field_renames_json = excluded.field_renames_json,
                    field_scales_json = excluded.field_scales_json,
                    schema_digest = excluded.schema_digest,
                    is_active = excluded.is_active,
                    updated_ts = excluded.updated_ts
                """,
                (
                    stored.season_id,
                    stored.schema_version,
                    stored.revision,
                    stored.season_start,
                    stored.season_end,
                    stored.soft_reset_anchor_mmr,
                    stored.carryover_weight,
                    json.dumps(list(stored.feature_fields)),
                    json.dumps(stored.field_renames, sort_keys=True),
                    json.dumps(stored.field_scales, sort_keys=True),
                    stored.schema_digest,
                    1 if stored.is_active else 0,
                    stored.updated_ts,
                ),
            )
        if stored.is_active:
            self._invalidate_cache_if_digest_changed(stored.schema_digest)
        return stored

    def commit_schema_update(
        self,
        proposal: SchemaUpdateProposal,
        raise_on_conflict: bool = False,
    ) -> SchemaCommitResult:
        """Apply a compare-and-swap (CAS) revision update guarded by optimistic lock."""
        with self._db.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM season_schema_registry WHERE season_id = ?",
                (proposal.season_id,),
            ).fetchone()
            if row is None:
                raise KeyError(f"Season schema not registered: {proposal.season_id}")

            current = self._row_to_spec(row)
            if current.revision != proposal.expected_revision:
                if raise_on_conflict:
                    raise OptimisticLockConflictError(
                        proposal.season_id, proposal.expected_revision, current.revision
                    )
                return SchemaCommitResult(
                    committed=False,
                    season_id=proposal.season_id,
                    previous_revision=current.revision,
                    current_revision=current.revision,
                    previous_digest=current.schema_digest,
                    current_digest=current.schema_digest,
                    cache_invalidated=False,
                    conflict_reason=(
                        f"stale_revision: expected={proposal.expected_revision}, "
                        f"actual={current.revision}"
                    ),
                )

            merged_scales = dict(current.field_scales)
            if proposal.field_scales:
                for key, val in proposal.field_scales.items():
                    merged_scales[str(key)] = float(val)

            next_anchor = (
                float(proposal.soft_reset_anchor_mmr)
                if proposal.soft_reset_anchor_mmr is not None
                else current.soft_reset_anchor_mmr
            )
            next_weight = (
                float(proposal.carryover_weight)
                if proposal.carryover_weight is not None
                else current.carryover_weight
            )
            if not (0.0 < next_weight <= 1.0):
                raise ValueError(f"carryover_weight must be in (0, 1], got {next_weight}")

            updated_spec = SeasonSchemaSpec(
                season_id=current.season_id,
                schema_version=current.schema_version,
                revision=current.revision + 1,
                season_start=current.season_start,
                season_end=current.season_end,
                soft_reset_anchor_mmr=next_anchor,
                carryover_weight=next_weight,
                feature_fields=current.feature_fields,
                field_renames=dict(current.field_renames),
                field_scales=merged_scales,
                is_active=current.is_active,
                updated_ts=proposal.updated_ts or current.updated_ts,
            )
            next_digest = compute_schema_digest(updated_spec)

            cursor = conn.execute(
                """
                UPDATE season_schema_registry
                SET revision = ?,
                    soft_reset_anchor_mmr = ?,
                    carryover_weight = ?,
                    field_scales_json = ?,
                    schema_digest = ?,
                    updated_ts = ?
                WHERE season_id = ? AND revision = ?
                """,
                (
                    updated_spec.revision,
                    updated_spec.soft_reset_anchor_mmr,
                    updated_spec.carryover_weight,
                    json.dumps(updated_spec.field_scales, sort_keys=True),
                    next_digest,
                    updated_spec.updated_ts,
                    proposal.season_id,
                    proposal.expected_revision,
                ),
            )
            if cursor.rowcount != 1:
                if raise_on_conflict:
                    raise OptimisticLockConflictError(
                        proposal.season_id, proposal.expected_revision, current.revision
                    )
                return SchemaCommitResult(
                    committed=False,
                    season_id=proposal.season_id,
                    previous_revision=current.revision,
                    current_revision=current.revision,
                    previous_digest=current.schema_digest,
                    current_digest=current.schema_digest,
                    cache_invalidated=False,
                    conflict_reason="concurrent_write_cas_mismatch",
                )

        invalidated = False
        if current.is_active:
            invalidated = self._invalidate_cache_if_digest_changed(next_digest)
        return SchemaCommitResult(
            committed=True,
            season_id=proposal.season_id,
            previous_revision=current.revision,
            current_revision=updated_spec.revision,
            previous_digest=current.schema_digest,
            current_digest=next_digest,
            cache_invalidated=invalidated,
        )

    def _row_to_spec(self, row: sqlite3.Row) -> SeasonSchemaSpec:
        return SeasonSchemaSpec(
            season_id=str(row["season_id"]),
            schema_version=str(row["schema_version"]),
            revision=int(row["revision"]),
            season_start=int(row["season_start"]),
            season_end=int(row["season_end"]),
            soft_reset_anchor_mmr=float(row["soft_reset_anchor_mmr"]),
            carryover_weight=float(row["carryover_weight"]),
            feature_fields=tuple(json.loads(row["feature_fields_json"])),
            field_renames={
                str(k): str(v) for k, v in json.loads(row["field_renames_json"]).items()
            },
            field_scales={
                str(k): float(v) for k, v in json.loads(row["field_scales_json"]).items()
            },
            schema_digest=str(row["schema_digest"]),
            is_active=bool(row["is_active"]),
            updated_ts=int(row["updated_ts"]),
        )

    def fetch_active_schema(self) -> SeasonSchemaSpec:
        """Load the active season schema from WAL and synchronize digest cache."""
        with self._db.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM season_schema_registry WHERE is_active = 1 LIMIT 1"
            ).fetchone()
            if row is None:
                row = conn.execute(
                    "SELECT * FROM season_schema_registry ORDER BY season_end DESC LIMIT 1"
                ).fetchone()
        if row is None:
            raise LookupError("No season schema registered in WAL registry")
        spec = self._row_to_spec(row)
        self._invalidate_cache_if_digest_changed(spec.schema_digest)
        return spec

    def fetch_schema(self, season_id: str) -> SeasonSchemaSpec | None:
        """Load a specific season schema by season_id."""
        with self._db.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM season_schema_registry WHERE season_id = ?",
                (season_id,),
            ).fetchone()
        return self._row_to_spec(row) if row is not None else None

    def fetch_all_schemas(self) -> list[SeasonSchemaSpec]:
        """List all registered season schemas sorted chronologically."""
        with self._db.transaction() as conn:
            rows = conn.execute(
                "SELECT * FROM season_schema_registry ORDER BY season_start ASC"
            ).fetchall()
        return [self._row_to_spec(row) for row in rows]

    def migrate_player_features(
        self,
        player_id: str,
        source_season_id: str,
        source_schema_version: str,
        raw_features: dict[str, float],
        target_schema: SeasonSchemaSpec,
    ) -> MigratedFeatureSet:
        """Map cross-season features to the target schema using digest-checked mapping cache."""
        self._invalidate_cache_if_digest_changed(target_schema.schema_digest)

        cache_key = (source_season_id, source_schema_version, target_schema.schema_digest)
        if cache_key not in self._mapping_cache:
            self._mapping_cache[cache_key] = {
                "renames": dict(target_schema.field_renames),
                "scales": dict(target_schema.field_scales),
                "anchor": target_schema.soft_reset_anchor_mmr,
                "carryover": target_schema.carryover_weight,
                "fields": target_schema.feature_fields,
            }
        plan = self._mapping_cache[cache_key]

        needs_migration = (
            source_season_id != target_schema.season_id
            or source_schema_version != target_schema.schema_version
        )
        mmr_before = float(raw_features.get("mmr_rating", plan["anchor"]))

        renamed: list[str] = []
        intermediate: dict[str, float] = {}
        for key, value in raw_features.items():
            if needs_migration and key in plan["renames"]:
                mapped_key = plan["renames"][key]
                intermediate[mapped_key] = float(value)
                renamed.append(f"{key}->{mapped_key}")
            else:
                intermediate[key] = float(value)

        if needs_migration:
            anchor = float(plan["anchor"])
            carryover = float(plan["carryover"])
            reset_mmr = anchor + carryover * (mmr_before - anchor)
            reset_mmr = max(self._min_mmr, min(self._max_mmr, reset_mmr))
            intermediate["mmr_rating"] = round(reset_mmr, 4)
            mmr_after = intermediate["mmr_rating"]
        else:
            mmr_after = mmr_before

        aligned: dict[str, float] = {}
        missing: list[str] = []
        for field_name in plan["fields"]:
            if field_name not in intermediate:
                missing.append(field_name)
                continue
            val = float(intermediate[field_name])
            if needs_migration and field_name != "mmr_rating":
                scale = float(plan["scales"].get(field_name, 1.0))
                val = round(val * scale, 6)
            aligned[field_name] = val

        return MigratedFeatureSet(
            player_id=player_id,
            source_season_id=source_season_id,
            source_schema_version=source_schema_version,
            target_season_id=target_schema.season_id,
            target_schema_version=target_schema.schema_version,
            target_schema_digest=target_schema.schema_digest,
            migrated=needs_migration,
            mmr_before=mmr_before,
            mmr_after=mmr_after,
            aligned_features=aligned,
            renamed_fields=tuple(sorted(renamed)),
            missing_fields=tuple(missing),
        )
