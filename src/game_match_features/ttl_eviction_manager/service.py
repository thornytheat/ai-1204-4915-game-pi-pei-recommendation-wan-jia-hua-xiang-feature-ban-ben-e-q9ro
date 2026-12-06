"""Service layer for shard TTL lifecycle tracking and active eviction."""

from __future__ import annotations

from typing import Iterable

from game_match_features.core.profile_wal_db import ProfileWalDatabase
from game_match_features.season_shard_reader.contracts import ValidatedShard

from .contracts import (
    EvictionSweepReport,
    ShardTtlRecord,
    TtlLifecycleState,
    TtlPolicy,
)
from .eviction_fsm import ShardTtlEvictionFsm


class TtlEvictionManagerService:
    """Coordinates TTL state evaluation, active eviction, and WAL lookup."""

    def __init__(
        self,
        database: ProfileWalDatabase,
        policy: TtlPolicy | None = None,
    ) -> None:
        self._fsm = ShardTtlEvictionFsm(database=database, policy=policy)

    def evaluate_shards(
        self,
        shards: Iterable[ValidatedShard],
        as_of_ts: int,
    ) -> EvictionSweepReport:
        """Evaluate TTL freshness for incoming shards and persist state transitions."""
        return self._fsm.register_and_evaluate(shards, as_of_ts=as_of_ts)

    def sweep_all(self, as_of_ts: int) -> EvictionSweepReport:
        """Sweep all tracked shards in WAL at the requested epoch."""
        return self._fsm.sweep_stored_shards(as_of_ts=as_of_ts)

    def evict_shard(
        self,
        shard_id: str,
        as_of_ts: int,
        reason: str = "manual_eviction",
        tombstone: bool = False,
    ) -> ShardTtlRecord:
        """Actively evict or tombstone a specific shard."""
        return self._fsm.force_evict(
            shard_id=shard_id,
            as_of_ts=as_of_ts,
            reason=reason,
            tombstone=tombstone,
        )

    def get_shard_ttl(self, shard_id: str) -> ShardTtlRecord | None:
        """Fetch persisted TTL state for one shard."""
        return self._fsm.fetch_state(shard_id)

    def map_states_by_player(self) -> dict[str, ShardTtlRecord]:
        """Return the latest TTL state record indexed by player_id."""
        records = self._fsm.fetch_all_states()
        by_player: dict[str, ShardTtlRecord] = {}
        for rec in records:
            existing = by_player.get(rec.player_id)
            if existing is None or rec.updated_ts >= existing.updated_ts:
                by_player[rec.player_id] = rec
        return by_player

    def list_evicted_players(self) -> list[str]:
        """Return player IDs whose shards are currently EXPIRED, EVICTED, or TOMBSTONED."""
        records = self._fsm.fetch_all_states()
        return sorted(
            {
                rec.player_id
                for rec in records
                if rec.state
                in {
                    TtlLifecycleState.EXPIRED,
                    TtlLifecycleState.EVICTED,
                    TtlLifecycleState.TOMBSTONED,
                }
            }
        )
