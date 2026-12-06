"""Season window boundary guard, future-match leak filter, and WAL shard store."""

from __future__ import annotations

import json
import sqlite3
from typing import Iterable

from game_match_features.core.profile_wal_db import ProfileWalDatabase

from .contracts import (
    MatchRecord,
    PlayerShardPayload,
    SeasonWindowSpec,
    ValidatedShard,
    WindowFilterAudit,
)


def is_in_half_open_season(match_ts: int, window: SeasonWindowSpec) -> bool:
    """Check strict half-open membership: season_start <= match_ts < season_end."""
    window.validate()
    return window.season_start <= match_ts < window.season_end


def is_future_match_leak(match_ts: int, decision_ts: int) -> bool:
    """Detect temporal leakage when a match occurs strictly after decision_ts."""
    return match_ts > decision_ts


class SeasonWindowLoader:
    """Filters incoming player shards for temporal/season validity and persists to WAL."""

    def __init__(self, database: ProfileWalDatabase) -> None:
        self._db = database

    def filter_shard(
        self,
        payload: PlayerShardPayload,
        window: SeasonWindowSpec,
        decision_ts: int,
    ) -> tuple[ValidatedShard, WindowFilterAudit]:
        """Apply half-open window [start, end) and anti-future-leak rules to a player shard."""
        window.validate()
        accepted: list[MatchRecord] = []
        rejected_before = 0
        rejected_after = 0
        rejected_future = 0
        dropped_ids: list[str] = []

        for rec in payload.matches:
            if is_future_match_leak(rec.match_ts, decision_ts):
                rejected_future += 1
                dropped_ids.append(rec.match_id)
                continue
            if rec.match_ts < window.season_start:
                rejected_before += 1
                dropped_ids.append(rec.match_id)
                continue
            if rec.match_ts >= window.season_end:
                rejected_after += 1
                dropped_ids.append(rec.match_id)
                continue
            accepted.append(rec)

        accepted.sort(key=lambda item: item.match_ts)
        sanitized_features = dict(payload.features)
        sanitized_mmr = list(payload.recent_mmr_series)

        # When leaked or out-of-window matches were stripped, re-anchor sensitive
        # summary statistics to the latest valid historical match if available.
        total_dropped = rejected_before + rejected_after + rejected_future
        if total_dropped > 0 and accepted:
            latest_valid = accepted[-1]
            sanitized_features["mmr_rating"] = float(latest_valid.mmr_after)
            if "kda_ratio" in sanitized_features:
                avg_kda = sum(m.kda for m in accepted) / len(accepted)
                sanitized_features["kda_ratio"] = round(avg_kda, 6)
            win_key = "win_rate_30" if "win_rate_30" in sanitized_features else "win_rate_20"
            if win_key in sanitized_features:
                valid_wr = sum(1 for m in accepted if m.win > 0) / len(accepted)
                # Blend conservatively to avoid overfitting to short valid tail while removing leak
                prev_wr = sanitized_features[win_key]
                sanitized_features[win_key] = round(0.5 * prev_wr + 0.5 * valid_wr, 6)
            valid_mmr_set = [m.mmr_after for m in accepted]
            if sanitized_mmr and max(sanitized_mmr) > max(valid_mmr_set) + 100.0:
                sanitized_mmr = [min(val, latest_valid.mmr_after) for val in sanitized_mmr]

        effective_updated_ts = min(payload.updated_ts, decision_ts)
        effective_match_count = max(len(accepted), payload.match_count - total_dropped)

        validated = ValidatedShard(
            shard_id=payload.shard_id,
            player_id=payload.player_id,
            season_id=payload.season_id,
            schema_version=payload.schema_version,
            tier=payload.tier,
            mode=payload.mode,
            updated_ts=effective_updated_ts,
            ttl_seconds=payload.ttl_seconds,
            match_count=effective_match_count,
            recent_mmr_series=tuple(sanitized_mmr),
            valid_matches=tuple(accepted),
            features=sanitized_features,
            rejected_future_count=rejected_future,
            rejected_window_count=rejected_before + rejected_after,
        )
        audit = WindowFilterAudit(
            shard_id=payload.shard_id,
            player_id=payload.player_id,
            season_id=payload.season_id,
            total_matches=len(payload.matches),
            accepted_matches=len(accepted),
            rejected_before_start=rejected_before,
            rejected_at_or_after_end=rejected_after,
            rejected_future_leak=rejected_future,
            dropped_match_ids=tuple(dropped_ids),
        )
        return validated, audit

    def persist_shards(self, shards: Iterable[ValidatedShard]) -> int:
        """Upsert validated shards into SQLite WAL storage."""
        written = 0
        with self._db.transaction() as conn:
            for shard in shards:
                conn.execute(
                    """
                    INSERT INTO player_stat_shards (
                        shard_id, player_id, season_id, schema_version,
                        tier, mode, updated_ts, ttl_seconds, match_count,
                        valid_matches_json, rejected_future_count, rejected_window_count,
                        recent_mmr_json, features_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(shard_id) DO UPDATE SET
                        player_id = excluded.player_id,
                        season_id = excluded.season_id,
                        schema_version = excluded.schema_version,
                        tier = excluded.tier,
                        mode = excluded.mode,
                        updated_ts = excluded.updated_ts,
                        ttl_seconds = excluded.ttl_seconds,
                        match_count = excluded.match_count,
                        valid_matches_json = excluded.valid_matches_json,
                        rejected_future_count = excluded.rejected_future_count,
                        rejected_window_count = excluded.rejected_window_count,
                        recent_mmr_json = excluded.recent_mmr_json,
                        features_json = excluded.features_json
                    """,
                    (
                        shard.shard_id,
                        shard.player_id,
                        shard.season_id,
                        shard.schema_version,
                        shard.tier,
                        shard.mode,
                        shard.updated_ts,
                        shard.ttl_seconds,
                        shard.match_count,
                        json.dumps([m.to_dict() for m in shard.valid_matches]),
                        shard.rejected_future_count,
                        shard.rejected_window_count,
                        json.dumps(list(shard.recent_mmr_series)),
                        json.dumps(shard.features, sort_keys=True),
                    ),
                )
                written += 1
        return written

    def _row_to_shard(self, row: sqlite3.Row) -> ValidatedShard:
        matches_raw = json.loads(row["valid_matches_json"])
        mmr_raw = json.loads(row["recent_mmr_json"])
        features_raw = json.loads(row["features_json"])
        return ValidatedShard(
            shard_id=str(row["shard_id"]),
            player_id=str(row["player_id"]),
            season_id=str(row["season_id"]),
            schema_version=str(row["schema_version"]),
            tier=str(row["tier"]),
            mode=str(row["mode"]),
            updated_ts=int(row["updated_ts"]),
            ttl_seconds=int(row["ttl_seconds"]),
            match_count=int(row["match_count"]),
            recent_mmr_series=tuple(float(v) for v in mmr_raw),
            valid_matches=tuple(MatchRecord.from_dict(item) for item in matches_raw),
            features={str(k): float(v) for k, v in features_raw.items()},
            rejected_future_count=int(row["rejected_future_count"]),
            rejected_window_count=int(row["rejected_window_count"]),
        )

    def fetch_latest_for_player(
        self, player_id: str, season_id: str | None = None
    ) -> ValidatedShard | None:
        """Fetch the most recent persisted shard for a player, optionally scoped by season."""
        with self._db.transaction() as conn:
            if season_id is not None:
                row = conn.execute(
                    """
                    SELECT * FROM player_stat_shards
                    WHERE player_id = ? AND season_id = ?
                    ORDER BY updated_ts DESC LIMIT 1
                    """,
                    (player_id, season_id),
                ).fetchone()
            else:
                row = conn.execute(
                    """
                    SELECT * FROM player_stat_shards
                    WHERE player_id = ?
                    ORDER BY updated_ts DESC LIMIT 1
                    """,
                    (player_id,),
                ).fetchone()
        return self._row_to_shard(row) if row is not None else None

    def fetch_all_shards(self, player_ids: Iterable[str] | None = None) -> list[ValidatedShard]:
        """Fetch all persisted shards, optionally restricted to specific player IDs."""
        with self._db.transaction() as conn:
            if player_ids is None:
                rows = conn.execute(
                    "SELECT * FROM player_stat_shards ORDER BY player_id ASC, updated_ts DESC"
                ).fetchall()
            else:
                id_list = [str(pid) for pid in player_ids]
                if not id_list:
                    return []
                placeholders = ",".join("?" for _ in id_list)
                rows = conn.execute(
                    f"""
                    SELECT * FROM player_stat_shards
                    WHERE player_id IN ({placeholders})
                    ORDER BY player_id ASC, updated_ts DESC
                    """,
                    id_list,
                ).fetchall()
        return [self._row_to_shard(row) for row in rows]
