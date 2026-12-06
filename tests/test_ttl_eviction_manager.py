"""Dedicated unit tests for ttl_eviction_manager."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from game_match_features.core.profile_wal_db import ProfileWalDatabase
from game_match_features.season_shard_reader.contracts import ValidatedShard
from game_match_features.ttl_eviction_manager import (
    TtlEvictionManagerService,
    TtlLifecycleState,
    TtlPolicy,
)


def _make_shard(shard_id: str, player_id: str, updated_ts: int, ttl_seconds: int = 86400) -> ValidatedShard:
    return ValidatedShard(
        shard_id=shard_id,
        player_id=player_id,
        season_id="S2026_Q2",
        schema_version="v2",
        tier="GOLD",
        mode="RANKED_5V5",
        updated_ts=updated_ts,
        ttl_seconds=ttl_seconds,
        match_count=15,
        recent_mmr_series=(1600.0, 1615.0),
        valid_matches=(),
        features={"mmr_rating": 1615.0},
        rejected_future_count=0,
        rejected_window_count=0,
    )


class TestTtlEvictionManager(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = ProfileWalDatabase(Path(self._tmp.name) / "ttl.sqlite3")
        self.policy = TtlPolicy(
            default_ttl_seconds=1000,
            stale_warning_ratio=0.75,
            grace_period_seconds=200,
        )
        self.service = TtlEvictionManagerService(self.db, policy=self.policy)

    def tearDown(self) -> None:
        self.db.close()
        self._tmp.cleanup()

    def test_full_ttl_lifecycle_progression(self) -> None:
        """Shard transitions ACTIVE -> STALE_WARNING -> EXPIRED -> EVICTED -> TOMBSTONED over time."""
        shard = _make_shard("sh_1", "P1", updated_ts=10000, ttl_seconds=1000)

        rep_active = self.service.evaluate_shards([shard], as_of_ts=10500)
        self.assertEqual(rep_active.records[0].state, TtlLifecycleState.ACTIVE)
        self.assertTrue(rep_active.records[0].is_usable)

        rep_warn = self.service.sweep_all(as_of_ts=10800)
        self.assertEqual(rep_warn.records[0].state, TtlLifecycleState.STALE_WARNING)
        self.assertTrue(rep_warn.records[0].is_usable)

        rep_expired = self.service.sweep_all(as_of_ts=11050)
        self.assertEqual(rep_expired.records[0].state, TtlLifecycleState.EXPIRED)
        self.assertTrue(rep_expired.records[0].requires_fallback)

        rep_evicted = self.service.sweep_all(as_of_ts=11200)
        self.assertEqual(rep_evicted.records[0].state, TtlLifecycleState.EVICTED)
        self.assertIn("sh_1", rep_evicted.evicted_shard_ids)

        rep_tomb = self.service.sweep_all(as_of_ts=11500)
        self.assertEqual(rep_tomb.records[0].state, TtlLifecycleState.TOMBSTONED)

    def test_manual_force_evict_and_tombstone_persisted_in_wal(self) -> None:
        """Manual eviction updates WAL record and lists player as requiring fallback."""
        shard = _make_shard("sh_2", "P2", updated_ts=20000, ttl_seconds=1000)
        self.service.evaluate_shards([shard], as_of_ts=20100)

        evicted = self.service.evict_shard("sh_2", as_of_ts=20200, reason="season_rollover", tombstone=True)
        self.assertEqual(evicted.state, TtlLifecycleState.TOMBSTONED)
        self.assertEqual(evicted.eviction_reason, "season_rollover")

        persisted = self.service.get_shard_ttl("sh_2")
        self.assertIsNotNone(persisted)
        assert persisted is not None
        self.assertEqual(persisted.state, TtlLifecycleState.TOMBSTONED)
        self.assertIn("P2", self.service.list_evicted_players())

    def test_tombstoned_shard_ignores_stale_re_evaluation(self) -> None:
        """Tombstoned shard remains TOMBSTONED unless a strictly newer updated_ts arrives."""
        shard = _make_shard("sh_3", "P3", updated_ts=30000, ttl_seconds=1000)
        self.service.evaluate_shards([shard], as_of_ts=30100)
        self.service.evict_shard("sh_3", as_of_ts=30200, reason="corrupted_shard", tombstone=True)

        rep_same = self.service.evaluate_shards([shard], as_of_ts=30300)
        self.assertEqual(rep_same.records[0].state, TtlLifecycleState.TOMBSTONED)

    def test_fresh_shard_update_recovers_expired_record(self) -> None:
        """Re-ingesting a newer updated_ts recovers an EXPIRED shard back to ACTIVE."""
        old_shard = _make_shard("sh_4", "P4", updated_ts=10000, ttl_seconds=1000)
        self.service.evaluate_shards([old_shard], as_of_ts=11100)
        self.assertEqual(self.service.get_shard_ttl("sh_4").state, TtlLifecycleState.EXPIRED)

        refreshed = _make_shard("sh_4", "P4", updated_ts=11150, ttl_seconds=1000)
        rep = self.service.evaluate_shards([refreshed], as_of_ts=11200)
        self.assertEqual(rep.records[0].state, TtlLifecycleState.ACTIVE)

    def test_map_states_by_player_selects_latest_shard(self) -> None:
        """map_states_by_player maps each player_id to their newest TTL record."""
        s_old = _make_shard("sh_5a", "P5", updated_ts=10000, ttl_seconds=500)
        s_new = _make_shard("sh_5b", "P5", updated_ts=11000, ttl_seconds=1000)
        self.service.evaluate_shards([s_old, s_new], as_of_ts=11200)

        by_player = self.service.map_states_by_player()
        self.assertEqual(by_player["P5"].shard_id, "sh_5b")
        self.assertEqual(by_player["P5"].state, TtlLifecycleState.ACTIVE)

    def test_invalid_policy_and_unknown_shard_eviction_raise(self) -> None:
        """Invalid TTL policy parameters and missing shard eviction raise explicit errors."""
        with self.assertRaises(ValueError):
            TtlPolicy(default_ttl_seconds=0).validate()
        with self.assertRaises(ValueError):
            TtlPolicy(stale_warning_ratio=1.2).validate()
        with self.assertRaises(KeyError):
            self.service.evict_shard("sh_nonexistent", as_of_ts=1000)


if __name__ == "__main__":
    unittest.main()
