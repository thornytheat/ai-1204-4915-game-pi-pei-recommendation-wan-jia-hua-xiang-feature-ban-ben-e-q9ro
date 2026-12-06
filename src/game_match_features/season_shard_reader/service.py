"""Service layer for player stat shard ingestion and temporal season filtering."""

from __future__ import annotations

from typing import Any, Iterable

from game_match_features.core.profile_wal_db import ProfileWalDatabase

from .contracts import (
    PlayerShardPayload,
    SeasonWindowSpec,
    ValidatedShard,
    WindowFilterAudit,
)
from .window_loader import SeasonWindowLoader


class SeasonShardReaderService:
    """High-level entry point for validating, persisting, and querying player shards."""

    def __init__(self, database: ProfileWalDatabase) -> None:
        self._loader = SeasonWindowLoader(database)

    def ingest_raw_shards(
        self,
        raw_shards: Iterable[dict[str, Any]],
        season_windows: dict[str, SeasonWindowSpec],
        decision_ts: int,
    ) -> tuple[list[ValidatedShard], list[WindowFilterAudit]]:
        """Validate raw shard dictionaries against season windows and persist to WAL."""
        validated_list: list[ValidatedShard] = []
        audits: list[WindowFilterAudit] = []

        for raw in raw_shards:
            payload = PlayerShardPayload.from_dict(raw)
            if payload.season_id not in season_windows:
                raise KeyError(f"Unknown season_id for shard {payload.shard_id}: {payload.season_id}")
            window = season_windows[payload.season_id]
            validated, audit = self._loader.filter_shard(payload, window, decision_ts)
            validated_list.append(validated)
            audits.append(audit)

        self._loader.persist_shards(validated_list)
        return validated_list, audits

    def ingest_payloads(
        self,
        payloads: Iterable[PlayerShardPayload],
        season_windows: dict[str, SeasonWindowSpec],
        decision_ts: int,
    ) -> tuple[list[ValidatedShard], list[WindowFilterAudit]]:
        """Validate typed shard payloads against season windows and persist to WAL."""
        validated_list: list[ValidatedShard] = []
        audits: list[WindowFilterAudit] = []
        for payload in payloads:
            if payload.season_id not in season_windows:
                raise KeyError(f"Unknown season_id for shard {payload.shard_id}: {payload.season_id}")
            validated, audit = self._loader.filter_shard(
                payload, season_windows[payload.season_id], decision_ts
            )
            validated_list.append(validated)
            audits.append(audit)
        self._loader.persist_shards(validated_list)
        return validated_list, audits

    def get_player_shard(
        self, player_id: str, season_id: str | None = None
    ) -> ValidatedShard | None:
        """Retrieve the latest validated shard for a player."""
        return self._loader.fetch_latest_for_player(player_id, season_id=season_id)

    def get_latest_shards_by_players(
        self, player_ids: Iterable[str]
    ) -> dict[str, ValidatedShard]:
        """Resolve latest shard per requested player_id across seasons."""
        all_rows = self._loader.fetch_all_shards(player_ids=player_ids)
        latest: dict[str, ValidatedShard] = {}
        for shard in all_rows:
            if shard.player_id not in latest:
                latest[shard.player_id] = shard
        return latest

    def list_all_shards(self) -> list[ValidatedShard]:
        """List all persisted shards ordered by player and update timestamp."""
        return self._loader.fetch_all_shards()

    @staticmethod
    def summarize_audits(audits: Iterable[WindowFilterAudit]) -> dict[str, int]:
        """Aggregate temporal and season-boundary rejection statistics."""
        audit_list = list(audits)
        return {
            "shards_processed": len(audit_list),
            "matches_total": sum(a.total_matches for a in audit_list),
            "matches_accepted": sum(a.accepted_matches for a in audit_list),
            "rejected_before_start": sum(a.rejected_before_start for a in audit_list),
            "rejected_at_or_after_end": sum(a.rejected_at_or_after_end for a in audit_list),
            "rejected_future_leak": sum(a.rejected_future_leak for a in audit_list),
        }
