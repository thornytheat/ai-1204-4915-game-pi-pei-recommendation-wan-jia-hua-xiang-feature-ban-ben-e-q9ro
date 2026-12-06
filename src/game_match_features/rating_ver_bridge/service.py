"""Service facade for season schema management and cross-season rating migration."""

from __future__ import annotations

from typing import Any, Iterable

from game_match_features.core.profile_wal_db import ProfileWalDatabase

from .contracts import (
    MigratedFeatureSet,
    SchemaCommitResult,
    SchemaUpdateProposal,
    SeasonSchemaSpec,
)
from .schema_migrator import SeasonSchemaMigrator


class RatingVerBridgeService:
    """Manages active season schemas, optimistic updates, and player feature migrations."""

    def __init__(
        self,
        database: ProfileWalDatabase,
        min_mmr: float = 400.0,
        max_mmr: float = 4200.0,
    ) -> None:
        self._migrator = SeasonSchemaMigrator(
            database=database,
            min_mmr=min_mmr,
            max_mmr=max_mmr,
        )

    def bootstrap_schemas(
        self,
        raw_schemas: Iterable[dict[str, Any]],
        active_season_id: str,
        updated_ts: int = 0,
    ) -> list[SeasonSchemaSpec]:
        """Register a collection of season schemas and activate the chosen season."""
        registered: list[SeasonSchemaSpec] = []
        for raw in raw_schemas:
            spec = SeasonSchemaSpec.from_dict(
                raw,
                is_active=(str(raw["season_id"]) == active_season_id),
                updated_ts=updated_ts,
            )
            registered.append(self._migrator.register_schema(spec, activate=spec.is_active))
        return registered

    def get_active_schema(self) -> SeasonSchemaSpec:
        """Return the currently active season schema and sync cache digest."""
        return self._migrator.fetch_active_schema()

    def get_schema(self, season_id: str) -> SeasonSchemaSpec | None:
        """Retrieve a specific season schema by season_id."""
        return self._migrator.fetch_schema(season_id)

    def list_schemas(self) -> list[SeasonSchemaSpec]:
        """Return all registered season schemas."""
        return self._migrator.fetch_all_schemas()

    def update_schema_optimistic(
        self,
        proposal: SchemaUpdateProposal,
        raise_on_conflict: bool = False,
    ) -> SchemaCommitResult:
        """Update schema metadata with optimistic lock verification."""
        return self._migrator.commit_schema_update(
            proposal, raise_on_conflict=raise_on_conflict
        )

    def migrate_features(
        self,
        player_id: str,
        source_season_id: str,
        source_schema_version: str,
        raw_features: dict[str, float],
        target_schema: SeasonSchemaSpec | None = None,
    ) -> MigratedFeatureSet:
        """Migrate raw player features into the target (or currently active) season schema."""
        active = target_schema or self._migrator.fetch_active_schema()
        return self._migrator.migrate_player_features(
            player_id=player_id,
            source_season_id=source_season_id,
            source_schema_version=source_schema_version,
            raw_features=raw_features,
            target_schema=active,
        )

    def cache_diagnostics(self) -> dict[str, Any]:
        """Expose current mapping cache digest and invalidation counter."""
        return {
            "cached_active_digest": self._migrator.cached_active_digest,
            "cache_invalidation_count": self._migrator.cache_invalidation_count,
        }
