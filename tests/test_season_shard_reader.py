"""Dedicated unit tests for season_shard_reader."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from game_match_features.core.profile_wal_db import ProfileWalDatabase
from game_match_features.season_shard_reader import (
    MatchRecord,
    PlayerShardPayload,
    SeasonShardReaderService,
    SeasonWindowSpec,
)
from game_match_features.season_shard_reader.window_loader import (
    is_future_match_leak,
    is_in_half_open_season,
)


class TestSeasonShardReader(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "shards.sqlite3"
        self.db = ProfileWalDatabase(self.db_path)
        self.service = SeasonShardReaderService(self.db)
        self.window_s2 = SeasonWindowSpec(
            season_id="S2026_Q2",
            season_start=1775001600,
            season_end=1782864000,
        )

    def tearDown(self) -> None:
        self.db.close()
        self._tmp.cleanup()

    def test_half_open_season_window_boundaries(self) -> None:
        """[season_start, season_end) includes start and strictly excludes end."""
        self.assertTrue(is_in_half_open_season(1775001600, self.window_s2))
        self.assertTrue(is_in_half_open_season(1782863999, self.window_s2))
        self.assertFalse(is_in_half_open_season(1775001599, self.window_s2))
        self.assertFalse(is_in_half_open_season(1782864000, self.window_s2))

    def test_future_match_leak_filtered_and_features_reanchored(self) -> None:
        """Matches strictly after decision_ts are stripped and cannot leak MMR/KDA."""
        decision_ts = 1778200000
        self.assertTrue(is_future_match_leak(1778200001, decision_ts))
        self.assertFalse(is_future_match_leak(1778200000, decision_ts))

        payload = PlayerShardPayload(
            shard_id="sh_leak_1",
            player_id="P_LEAK",
            season_id="S2026_Q2",
            schema_version="v2",
            tier="DIAMOND",
            mode="RANKED_5V5",
            updated_ts=1778205000,
            ttl_seconds=86400,
            match_count=10,
            recent_mmr_series=(2200.0, 2240.0, 2490.0),
            matches=(
                MatchRecord("m_ok", 1778190000, 1, 3.5, 2240.0),
                MatchRecord("m_future", 1778203600, 1, 14.0, 2490.0),
                MatchRecord("m_end", 1782864000, 0, 1.0, 2100.0),
            ),
            features={
                "mmr_rating": 2490.0,
                "win_rate_30": 0.65,
                "kda_ratio": 9.8,
            },
        )
        validated_list, audits = self.service.ingest_payloads(
            [payload], {"S2026_Q2": self.window_s2}, decision_ts=decision_ts
        )
        shard = validated_list[0]
        audit = audits[0]

        self.assertEqual(audit.accepted_matches, 1)
        self.assertEqual(audit.rejected_future_leak, 2)
        self.assertEqual(shard.rejected_future_count, 2)
        self.assertEqual(shard.features["mmr_rating"], 2240.0)
        self.assertAlmostEqual(shard.features["kda_ratio"], 3.5, places=5)
        self.assertEqual(shard.updated_ts, decision_ts)

    def test_end_boundary_excluded_even_when_decision_ts_past_season_end(self) -> None:
        """match_ts == season_end is rejected as out-of-window when decision_ts > season_end."""
        decision_ts = 1783000000
        payload = PlayerShardPayload(
            shard_id="sh_boundary",
            player_id="P_BOUND",
            season_id="S2026_Q2",
            schema_version="v2",
            tier="GOLD",
            mode="RANKED_5V5",
            updated_ts=1782863990,
            ttl_seconds=86400,
            match_count=5,
            recent_mmr_series=(1600.0, 1615.0),
            matches=(
                MatchRecord("m_before", 1775001599, 1, 3.0, 1590.0),
                MatchRecord("m_start_ok", 1775001600, 1, 3.2, 1605.0),
                MatchRecord("m_end_bad", 1782864000, 1, 4.0, 1650.0),
            ),
            features={"mmr_rating": 1650.0, "kda_ratio": 3.4},
        )
        validated_list, audits = self.service.ingest_payloads(
            [payload], {"S2026_Q2": self.window_s2}, decision_ts=decision_ts
        )
        self.assertEqual(audits[0].rejected_before_start, 1)
        self.assertEqual(audits[0].rejected_at_or_after_end, 1)
        self.assertEqual(audits[0].accepted_matches, 1)
        self.assertEqual(validated_list[0].rejected_window_count, 2)
        self.assertEqual(validated_list[0].valid_matches[0].match_id, "m_start_ok")

    def test_wal_persistence_and_latest_shard_query(self) -> None:
        """Persisted shards survive WAL round-trip and return latest updated_ts per player."""
        self.assertEqual(self.db.query_journal_mode(), "wal")
        raw_shards = [
            {
                "shard_id": "sh_old",
                "player_id": "P200",
                "season_id": "S2026_Q2",
                "schema_version": "v2",
                "tier": "GOLD",
                "mode": "RANKED_5V5",
                "updated_ts": 1778000000,
                "ttl_seconds": 86400,
                "match_count": 12,
                "recent_mmr_series": [1600.0, 1610.0],
                "matches": [],
                "features": {"mmr_rating": 1610.0},
            },
            {
                "shard_id": "sh_new",
                "player_id": "P200",
                "season_id": "S2026_Q2",
                "schema_version": "v2",
                "tier": "PLATINUM",
                "mode": "RANKED_5V5",
                "updated_ts": 1778190000,
                "ttl_seconds": 86400,
                "match_count": 20,
                "recent_mmr_series": [1880.0, 1910.0],
                "matches": [],
                "features": {"mmr_rating": 1910.0},
            },
        ]
        self.service.ingest_raw_shards(
            raw_shards, {"S2026_Q2": self.window_s2}, decision_ts=1778200000
        )
        latest = self.service.get_player_shard("P200")
        self.assertIsNotNone(latest)
        assert latest is not None
        self.assertEqual(latest.shard_id, "sh_new")
        self.assertEqual(latest.tier, "PLATINUM")

        batch_map = self.service.get_latest_shards_by_players(["P200", "P_MISSING"])
        self.assertIn("P200", batch_map)
        self.assertNotIn("P_MISSING", batch_map)

    def test_invalid_season_window_and_unknown_season_rejected(self) -> None:
        """Invalid [start, end) where end <= start and unknown season_id raise explicit errors."""
        bad_window = SeasonWindowSpec("S_BAD", season_start=2000, season_end=2000)
        with self.assertRaises(ValueError):
            bad_window.validate()

        raw_unknown = [
            {
                "shard_id": "sh_u",
                "player_id": "P_U",
                "season_id": "S_UNKNOWN",
                "schema_version": "v2",
                "tier": "SILVER",
                "mode": "RANKED_5V5",
                "updated_ts": 1778100000,
                "ttl_seconds": 86400,
                "match_count": 4,
                "recent_mmr_series": [1300.0],
                "matches": [],
                "features": {"mmr_rating": 1300.0},
            }
        ]
        with self.assertRaises(KeyError):
            self.service.ingest_raw_shards(
                raw_unknown, {"S2026_Q2": self.window_s2}, decision_ts=1778200000
            )

    def test_summarize_audits_aggregates_counts(self) -> None:
        """Audit summary sums match acceptance and rejection counters across shards."""
        p1 = PlayerShardPayload(
            shard_id="sh_a1",
            player_id="P1",
            season_id="S2026_Q2",
            schema_version="v2",
            tier="SILVER",
            mode="RANKED_5V5",
            updated_ts=1778100000,
            ttl_seconds=86400,
            match_count=3,
            recent_mmr_series=(1320.0,),
            matches=(
                MatchRecord("m1", 1778000000, 1, 2.4, 1320.0),
                MatchRecord("m2", 1778500000, 1, 3.0, 1350.0),
            ),
            features={"mmr_rating": 1320.0},
        )
        _, audits = self.service.ingest_payloads(
            [p1], {"S2026_Q2": self.window_s2}, decision_ts=1778200000
        )
        summary = self.service.summarize_audits(audits)
        self.assertEqual(summary["shards_processed"], 1)
        self.assertEqual(summary["matches_total"], 2)
        self.assertEqual(summary["matches_accepted"], 1)
        self.assertEqual(summary["rejected_future_leak"], 1)


if __name__ == "__main__":
    unittest.main()
