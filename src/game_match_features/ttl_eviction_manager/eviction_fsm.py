"""TTL finite state machine and SQLite WAL eviction store."""

from __future__ import annotations

import sqlite3
from typing import Iterable

from game_match_features.core.profile_wal_db import ProfileWalDatabase
from game_match_features.season_shard_reader.contracts import ValidatedShard

from .contracts import (
    EvictionSweepReport,
    ShardTtlRecord,
    TtlLifecycleState,
    TtlPolicy,
)


ALLOWED_TRANSITIONS: dict[TtlLifecycleState, frozenset[TtlLifecycleState]] = {
    TtlLifecycleState.ACTIVE: frozenset(
        {
            TtlLifecycleState.ACTIVE,
            TtlLifecycleState.STALE_WARNING,
            TtlLifecycleState.EXPIRED,
            TtlLifecycleState.EVICTED,
        }
    ),
    TtlLifecycleState.STALE_WARNING: frozenset(
        {
            TtlLifecycleState.ACTIVE,
            TtlLifecycleState.STALE_WARNING,
            TtlLifecycleState.EXPIRED,
            TtlLifecycleState.EVICTED,
        }
    ),
    TtlLifecycleState.EXPIRED: frozenset(
        {
            TtlLifecycleState.EXPIRED,
            TtlLifecycleState.EVICTED,
            TtlLifecycleState.TOMBSTONED,
            TtlLifecycleState.ACTIVE,
        }
    ),
    TtlLifecycleState.EVICTED: frozenset(
        {
            TtlLifecycleState.EVICTED,
            TtlLifecycleState.TOMBSTONED,
            TtlLifecycleState.ACTIVE,
        }
    ),
    TtlLifecycleState.TOMBSTONED: frozenset({TtlLifecycleState.TOMBSTONED}),
}


class ShardTtlEvictionFsm:
    """Evaluates shard freshness, transitions TTL states, and persists evictions in WAL."""

    def __init__(self, database: ProfileWalDatabase, policy: TtlPolicy | None = None) -> None:
        self._db = database
        self._policy = policy or TtlPolicy()
        self._policy.validate()

    def compute_target_state(
        self,
        updated_ts: int,
        ttl_seconds: int,
        as_of_ts: int,
        current_state: TtlLifecycleState | None = None,
    ) -> tuple[TtlLifecycleState, int, int, str]:
        """Compute next TTL state from age, warning threshold, and grace window."""
        effective_ttl = ttl_seconds if ttl_seconds > 0 else self._policy.default_ttl_seconds
        expires_at = updated_ts + effective_ttl
        grace_until = expires_at + self._policy.grace_period_seconds
        warning_at = updated_ts + int(effective_ttl * self._policy.stale_warning_ratio)

        if current_state == TtlLifecycleState.TOMBSTONED:
            return TtlLifecycleState.TOMBSTONED, expires_at, grace_until, "tombstoned_permanent"

        if as_of_ts >= grace_until:
            return TtlLifecycleState.EVICTED, expires_at, grace_until, "ttl_grace_exceeded"
        if as_of_ts >= expires_at:
            return TtlLifecycleState.EXPIRED, expires_at, grace_until, "ttl_expired"
        if as_of_ts >= warning_at:
            return TtlLifecycleState.STALE_WARNING, expires_at, grace_until, "approaching_ttl"
        return TtlLifecycleState.ACTIVE, expires_at, grace_until, ""

    def register_and_evaluate(
        self,
        shards: Iterable[ValidatedShard],
        as_of_ts: int,
    ) -> EvictionSweepReport:
        """Evaluate a batch of shards, transition their TTL state, and persist to WAL."""
        records: list[ShardTtlRecord] = []
        evicted_ids: list[str] = []

        with self._db.transaction() as conn:
            for shard in shards:
                existing_row = conn.execute(
                    "SELECT * FROM shard_ttl_states WHERE shard_id = ?",
                    (shard.shard_id,),
                ).fetchone()
                prev_state = (
                    TtlLifecycleState(str(existing_row["state"]))
                    if existing_row is not None
                    else None
                )
                prev_updated_ts = int(existing_row["updated_ts"]) if existing_row is not None else -1

                # Fresh newer shard timestamp resets an evicted/expired record back to evaluated state
                if prev_state == TtlLifecycleState.TOMBSTONED and shard.updated_ts <= prev_updated_ts:
                    next_state = TtlLifecycleState.TOMBSTONED
                    expires_at = int(existing_row["expires_at"])
                    grace_until = int(existing_row["grace_until"])
                    reason = str(existing_row["eviction_reason"])
                else:
                    candidate_prev = (
                        None if shard.updated_ts > prev_updated_ts else prev_state
                    )
                    next_state, expires_at, grace_until, reason = self.compute_target_state(
                        updated_ts=shard.updated_ts,
                        ttl_seconds=shard.ttl_seconds,
                        as_of_ts=as_of_ts,
                        current_state=candidate_prev,
                    )
                    if candidate_prev is not None and next_state not in ALLOWED_TRANSITIONS[candidate_prev]:
                        raise ValueError(
                            f"Illegal TTL transition for {shard.shard_id}: "
                            f"{candidate_prev.value} -> {next_state.value}"
                        )

                record = ShardTtlRecord(
                    shard_id=shard.shard_id,
                    player_id=shard.player_id,
                    season_id=shard.season_id,
                    state=next_state,
                    updated_ts=shard.updated_ts,
                    expires_at=expires_at,
                    grace_until=grace_until,
                    last_transition_ts=as_of_ts,
                    eviction_reason=reason,
                )
                self._upsert_record(conn, record)
                records.append(record)
                if next_state in {TtlLifecycleState.EVICTED, TtlLifecycleState.TOMBSTONED}:
                    evicted_ids.append(record.shard_id)

        return self._build_report(as_of_ts, records, evicted_ids)

    def force_evict(
        self,
        shard_id: str,
        as_of_ts: int,
        reason: str,
        tombstone: bool = False,
    ) -> ShardTtlRecord:
        """Manually evict or tombstone a specific shard in WAL storage."""
        target_state = (
            TtlLifecycleState.TOMBSTONED if tombstone else TtlLifecycleState.EVICTED
        )
        with self._db.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM shard_ttl_states WHERE shard_id = ?",
                (shard_id,),
            ).fetchone()
            if row is None:
                raise KeyError(f"Shard TTL state not found: {shard_id}")
            current = self._row_to_record(row)
            if target_state == TtlLifecycleState.TOMBSTONED and current.state in {
                TtlLifecycleState.ACTIVE,
                TtlLifecycleState.STALE_WARNING,
            }:
                # Step through EVICTED semantically before tombstoning active shards
                intermediate = ShardTtlRecord(
                    shard_id=current.shard_id,
                    player_id=current.player_id,
                    season_id=current.season_id,
                    state=TtlLifecycleState.EVICTED,
                    updated_ts=current.updated_ts,
                    expires_at=current.expires_at,
                    grace_until=current.grace_until,
                    last_transition_ts=as_of_ts,
                    eviction_reason=reason,
                )
                self._upsert_record(conn, intermediate)

            updated = ShardTtlRecord(
                shard_id=current.shard_id,
                player_id=current.player_id,
                season_id=current.season_id,
                state=target_state,
                updated_ts=current.updated_ts,
                expires_at=current.expires_at,
                grace_until=current.grace_until,
                last_transition_ts=as_of_ts,
                eviction_reason=reason,
            )
            self._upsert_record(conn, updated)
            return updated

    def sweep_stored_shards(self, as_of_ts: int) -> EvictionSweepReport:
        """Sweep all persisted shard TTL states in WAL and advance expired shards."""
        records: list[ShardTtlRecord] = []
        evicted_ids: list[str] = []
        with self._db.transaction() as conn:
            rows = conn.execute(
                "SELECT * FROM shard_ttl_states ORDER BY shard_id ASC"
            ).fetchall()
            for row in rows:
                current = self._row_to_record(row)
                ttl_seconds = max(1, current.expires_at - current.updated_ts)
                next_state, expires_at, grace_until, reason = self.compute_target_state(
                    updated_ts=current.updated_ts,
                    ttl_seconds=ttl_seconds,
                    as_of_ts=as_of_ts,
                    current_state=current.state,
                )
                if current.state == TtlLifecycleState.EVICTED and as_of_ts >= grace_until + self._policy.grace_period_seconds:
                    next_state = TtlLifecycleState.TOMBSTONED
                    reason = "post_eviction_tombstone"
                updated = ShardTtlRecord(
                    shard_id=current.shard_id,
                    player_id=current.player_id,
                    season_id=current.season_id,
                    state=next_state,
                    updated_ts=current.updated_ts,
                    expires_at=expires_at,
                    grace_until=grace_until,
                    last_transition_ts=as_of_ts,
                    eviction_reason=reason or current.eviction_reason,
                )
                self._upsert_record(conn, updated)
                records.append(updated)
                if next_state in {TtlLifecycleState.EVICTED, TtlLifecycleState.TOMBSTONED}:
                    evicted_ids.append(updated.shard_id)
        return self._build_report(as_of_ts, records, evicted_ids)

    def fetch_state(self, shard_id: str) -> ShardTtlRecord | None:
        """Retrieve a single shard's persisted TTL record."""
        with self._db.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM shard_ttl_states WHERE shard_id = ?",
                (shard_id,),
            ).fetchone()
        return self._row_to_record(row) if row is not None else None

    def fetch_all_states(self) -> list[ShardTtlRecord]:
        """List all persisted shard TTL states."""
        with self._db.transaction() as conn:
            rows = conn.execute(
                "SELECT * FROM shard_ttl_states ORDER BY player_id ASC, shard_id ASC"
            ).fetchall()
        return [self._row_to_record(row) for row in rows]

    @staticmethod
    def _upsert_record(conn: sqlite3.Connection, record: ShardTtlRecord) -> None:
        conn.execute(
            """
            INSERT INTO shard_ttl_states (
                shard_id, player_id, season_id, state, updated_ts,
                expires_at, grace_until, last_transition_ts, eviction_reason
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(shard_id) DO UPDATE SET
                player_id = excluded.player_id,
                season_id = excluded.season_id,
                state = excluded.state,
                updated_ts = excluded.updated_ts,
                expires_at = excluded.expires_at,
                grace_until = excluded.grace_until,
                last_transition_ts = excluded.last_transition_ts,
                eviction_reason = excluded.eviction_reason
            """,
            (
                record.shard_id,
                record.player_id,
                record.season_id,
                record.state.value,
                record.updated_ts,
                record.expires_at,
                record.grace_until,
                record.last_transition_ts,
                record.eviction_reason,
            ),
        )

    @staticmethod
    def _row_to_record(row: sqlite3.Row) -> ShardTtlRecord:
        return ShardTtlRecord(
            shard_id=str(row["shard_id"]),
            player_id=str(row["player_id"]),
            season_id=str(row["season_id"]),
            state=TtlLifecycleState(str(row["state"])),
            updated_ts=int(row["updated_ts"]),
            expires_at=int(row["expires_at"]),
            grace_until=int(row["grace_until"]),
            last_transition_ts=int(row["last_transition_ts"]),
            eviction_reason=str(row["eviction_reason"]),
        )

    @staticmethod
    def _build_report(
        as_of_ts: int,
        records: list[ShardTtlRecord],
        evicted_ids: list[str],
    ) -> EvictionSweepReport:
        counts = {state: 0 for state in TtlLifecycleState}
        for rec in records:
            counts[rec.state] += 1
        return EvictionSweepReport(
            as_of_ts=as_of_ts,
            evaluated_count=len(records),
            active_count=counts[TtlLifecycleState.ACTIVE],
            warning_count=counts[TtlLifecycleState.STALE_WARNING],
            expired_count=counts[TtlLifecycleState.EXPIRED],
            evicted_count=counts[TtlLifecycleState.EVICTED],
            tombstoned_count=counts[TtlLifecycleState.TOMBSTONED],
            evicted_shard_ids=tuple(evicted_ids),
            records=tuple(records),
        )
