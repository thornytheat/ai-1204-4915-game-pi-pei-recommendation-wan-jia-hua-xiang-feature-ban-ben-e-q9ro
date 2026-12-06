"""Dedicated unit tests for rating_ver_bridge."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from game_match_features.core.profile_wal_db import ProfileWalDatabase
from game_match_features.rating_ver_bridge import (
    OptimisticLockConflictError,
    RatingVerBridgeService,
    SchemaUpdateProposal,
)


SAMPLE_SCHEMAS_PATH = Path(__file__).resolve().parents[1] / "sample_data" / "season_schemas.json"


class TestRatingVerBridge(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = ProfileWalDatabase(Path(self._tmp.name) / "bridge.sqlite3")
        self.service = RatingVerBridgeService(self.db, min_mmr=400.0, max_mmr=4200.0)
        raw = json.loads(SAMPLE_SCHEMAS_PATH.read_text(encoding="utf-8"))["seasons"]
        self.service.bootstrap_schemas(raw, active_season_id="S2026_Q2", updated_ts=1778100000)

    def tearDown(self) -> None:
        self.db.close()
        self._tmp.cleanup()

    def test_cross_season_v1_to_v2_migration_and_soft_reset(self) -> None:
        """v1 shard features rename and scale cleanly with MMR soft-reset toward anchor."""
        migrated = self.service.migrate_features(
            player_id="P102",
            source_season_id="S2026_Q1",
            source_schema_version="v1",
            raw_features={
                "mmr_rating": 2000.0,
                "win_rate_20": 0.56,
                "kda_ratio": 3.50,
                "avg_damage_share": 0.24,
                "objective_participation": 0.60,
                "lane_cs_per_min": 7.0,
                "vision_score_per_min": 1.20,
                "recent_streak_score": 0.50,
            },
        )
        self.assertTrue(migrated.migrated)
        # Soft reset: 1500 + 0.65 * (2000 - 1500) = 1825.0
        self.assertAlmostEqual(migrated.mmr_after, 1825.0, places=4)
        self.assertEqual(migrated.aligned_features["mmr_rating"], 1825.0)
        self.assertIn("win_rate_30", migrated.aligned_features)
        self.assertAlmostEqual(migrated.aligned_features["damage_efficiency"], 0.24 * 1.05, places=6)
        self.assertEqual(migrated.missing_fields, ())
        self.assertIn("win_rate_20->win_rate_30", migrated.renamed_fields)

    def test_same_season_v2_passthrough_without_soft_reset(self) -> None:
        """Active season v2 shards preserve original MMR and feature values without rescaling."""
        raw_feats = {
            "mmr_rating": 2374.0,
            "win_rate_30": 0.58,
            "kda_ratio": 3.85,
            "damage_efficiency": 0.27,
            "objective_control": 0.64,
            "economy_cs_min": 7.8,
            "vision_index": 1.42,
            "momentum_index": 0.62,
        }
        migrated = self.service.migrate_features(
            player_id="P101",
            source_season_id="S2026_Q2",
            source_schema_version="v2",
            raw_features=raw_feats,
        )
        self.assertFalse(migrated.migrated)
        self.assertEqual(migrated.mmr_after, 2374.0)
        self.assertEqual(migrated.aligned_features["kda_ratio"], 3.85)

    def test_optimistic_lock_rejects_stale_revision_commit(self) -> None:
        """Stale expected_revision fails CAS check and preserves active revision."""
        before = self.service.get_active_schema()
        self.assertEqual(before.revision, 2)

        stale_proposal = SchemaUpdateProposal(
            season_id="S2026_Q2",
            expected_revision=1,
            carryover_weight=0.90,
            updated_ts=1778200000,
        )
        res = self.service.update_schema_optimistic(stale_proposal, raise_on_conflict=False)
        self.assertFalse(res.committed)
        self.assertIn("stale_revision", res.conflict_reason)
        self.assertEqual(res.current_revision, 2)

        with self.assertRaises(OptimisticLockConflictError):
            self.service.update_schema_optimistic(stale_proposal, raise_on_conflict=True)

        after = self.service.get_active_schema()
        self.assertEqual(after.carryover_weight, before.carryover_weight)

    def test_schema_update_invalidates_mapping_cache_on_digest_change(self) -> None:
        """Updating active schema parameters changes digest and purges cached mapping immediately."""
        # Populate mapping cache under revision 2
        v1_features = {
            "mmr_rating": 2100.0,
            "win_rate_20": 0.55,
            "kda_ratio": 3.0,
            "avg_damage_share": 0.22,
            "objective_participation": 0.55,
            "lane_cs_per_min": 6.5,
            "vision_score_per_min": 1.0,
            "recent_streak_score": 0.50,
        }
        first_mig = self.service.migrate_features("P_CACHE", "S2026_Q1", "v1", v1_features)
        diag_before = self.service.cache_diagnostics()
        self.assertAlmostEqual(first_mig.mmr_after, 1500.0 + 0.65 * 600.0, places=4)

        commit = self.service.update_schema_optimistic(
            SchemaUpdateProposal(
                season_id="S2026_Q2",
                expected_revision=2,
                soft_reset_anchor_mmr=1600.0,
                carryover_weight=0.50,
                updated_ts=1778201000,
            )
        )
        self.assertTrue(commit.committed)
        self.assertTrue(commit.cache_invalidated)
        self.assertNotEqual(commit.previous_digest, commit.current_digest)

        diag_after = self.service.cache_diagnostics()
        self.assertEqual(diag_after["cached_active_digest"], commit.current_digest)
        self.assertGreater(diag_after["cache_invalidation_count"], diag_before["cache_invalidation_count"])

        # Subsequent migration reflects new anchor=1600, carryover=0.50 -> 1850.0
        second_mig = self.service.migrate_features("P_CACHE", "S2026_Q1", "v1", v1_features)
        self.assertAlmostEqual(second_mig.mmr_after, 1850.0, places=4)

    def test_mmr_soft_reset_clamps_to_bounds(self) -> None:
        """Extreme raw MMR values are clamped to [min_mmr, max_mmr] during cross-season migration."""
        low_mig = self.service.migrate_features(
            "P_LOW", "S2026_Q1", "v1", {"mmr_rating": -1000.0}
        )
        high_mig = self.service.migrate_features(
            "P_HIGH", "S2026_Q1", "v1", {"mmr_rating": 9999.0}
        )
        self.assertEqual(low_mig.mmr_after, 400.0)
        self.assertEqual(high_mig.mmr_after, 4200.0)

    def test_invalid_carryover_weight_and_missing_fields_reported(self) -> None:
        """Invalid carryover weight raises ValueError and partial v1 shards record missing fields."""
        with self.assertRaises(ValueError):
            self.service.update_schema_optimistic(
                SchemaUpdateProposal(
                    season_id="S2026_Q2",
                    expected_revision=2,
                    carryover_weight=1.5,
                )
            )
        partial = self.service.migrate_features(
            "P_PARTIAL", "S2026_Q1", "v1", {"mmr_rating": 1700.0}
        )
        self.assertIn("win_rate_30", partial.missing_fields)
        self.assertEqual(len(self.service.list_schemas()), 2)


if __name__ == "__main__":
    unittest.main()
