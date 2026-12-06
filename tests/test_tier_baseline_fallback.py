"""Dedicated unit tests for tier_baseline_fallback."""

from __future__ import annotations

import json
import math
import unittest
from pathlib import Path

from game_match_features.rating_ver_bridge.contracts import SeasonSchemaSpec
from game_match_features.stale_stat_detector.contracts import (
    ShardHealthStatus,
    StatDiagnosticVerdict,
    WelfordStats,
)
from game_match_features.tier_baseline_fallback import (
    FallbackLevel,
    TierBaselineFallbackService,
    TierBaselineProfile,
)


BASELINES_PATH = Path(__file__).resolve().parents[1] / "sample_data" / "tier_fallback_baselines.json"


def _active_schema() -> SeasonSchemaSpec:
    return SeasonSchemaSpec(
        season_id="S2026_Q2",
        schema_version="v2",
        revision=2,
        season_start=1775001600,
        season_end=1782864000,
        soft_reset_anchor_mmr=1500.0,
        carryover_weight=0.65,
        feature_fields=(
            "mmr_rating",
            "win_rate_30",
            "kda_ratio",
            "damage_efficiency",
            "objective_control",
            "economy_cs_min",
            "vision_index",
            "momentum_index",
        ),
        field_renames={},
        field_scales={},
        schema_digest="digest_v2_001",
        is_active=True,
    )


class TestTierBaselineFallback(unittest.TestCase):
    def setUp(self) -> None:
        raw = json.loads(BASELINES_PATH.read_text(encoding="utf-8"))["baselines"]
        self.service = TierBaselineFallbackService.from_raw_baselines(raw)
        self.schema = _active_schema()

    def test_exact_tier_mode_baseline_selected(self) -> None:
        """Exact tier+mode match resolves at TIER_MODE level."""
        assign = self.service.resolve_for_player(
            player_id="P_TM",
            tier="DIAMOND",
            mode="RANKED_5V5",
            active_schema=self.schema,
            trigger_reason="cold_start",
        )
        self.assertEqual(assign.resolved_level, FallbackLevel.TIER_MODE)
        self.assertEqual(assign.resolved_bucket_key, "DIAMOND:RANKED_5V5")
        self.assertEqual(assign.features["mmr_rating"], 2300.0)

    def test_tier_level_fallback_when_mode_unseen(self) -> None:
        """Unseen mode under a known tier falls back cleanly to TIER baseline."""
        assign = self.service.resolve_for_player(
            player_id="P_TIER",
            tier="GOLD",
            mode="DUO_ARENA",
            active_schema=self.schema,
            trigger_reason="degenerate_constant",
        )
        self.assertEqual(assign.resolved_level, FallbackLevel.TIER)
        self.assertEqual(assign.resolved_bucket_key, "GOLD:*")
        self.assertEqual(assign.features["mmr_rating"], 1580.0)

    def test_global_fallback_when_tier_and_mode_unseen(self) -> None:
        """Unknown tier+mode falls back to GLOBAL baseline with all active schema fields populated."""
        assign = self.service.resolve_for_player(
            player_id="P_GLOB",
            tier="CHALLENGER",
            mode="TURBO_3V3",
            active_schema=self.schema,
            trigger_reason="cold_start_no_shard",
        )
        self.assertEqual(assign.resolved_level, FallbackLevel.GLOBAL)
        self.assertEqual(assign.resolved_bucket_key, "*:*")
        self.assertEqual(assign.features["mmr_rating"], 1500.0)
        self.assertEqual(set(assign.features.keys()), set(self.schema.feature_fields))

    def test_empty_positive_bucket_safe_metrics_no_nan_or_zerodiv(self) -> None:
        """Zero positive samples return finite zeros and explicit EMPTY_POSITIVE_BUCKET status."""
        metrics = self.service.evaluate_sparse_bucket(
            bucket_id="CHALLENGER_TURBO_3V3",
            labels=[0, 0, 0, 0, 0],
            scores=[0.85, 0.62, 0.41, 0.22, 0.05],
            threshold=0.5,
        )
        self.assertEqual(metrics.metric_status, "EMPTY_POSITIVE_BUCKET")
        self.assertEqual(metrics.positive_samples, 0)
        self.assertEqual(metrics.predicted_positives, 2)
        self.assertFalse(metrics.recall_defined)
        self.assertFalse(metrics.pr_auc_defined)
        self.assertTrue(math.isfinite(metrics.precision) and metrics.precision == 0.0)
        self.assertTrue(math.isfinite(metrics.recall) and metrics.recall == 0.0)
        self.assertTrue(math.isfinite(metrics.pr_auc) and metrics.pr_auc == 0.0)

        empty_metrics = self.service.evaluate_sparse_bucket("EMPTY", [], [])
        self.assertEqual(empty_metrics.metric_status, "EMPTY_BUCKET")

    def test_normal_bucket_metrics_precision_recall_pr_auc(self) -> None:
        """Non-empty positive bucket computes exact precision, recall, F1, and PR-AUC."""
        metrics = self.service.evaluate_sparse_bucket(
            bucket_id="DIAMOND_RANKED_5V5",
            labels=[1, 0, 1, 0],
            scores=[0.92, 0.70, 0.60, 0.20],
            threshold=0.5,
        )
        self.assertEqual(metrics.metric_status, "OK")
        self.assertTrue(metrics.recall_defined)
        self.assertTrue(metrics.pr_auc_defined)
        self.assertAlmostEqual(metrics.precision, 2.0 / 3.0, places=5)
        self.assertAlmostEqual(metrics.recall, 1.0, places=5)
        # Ranks of positives: rank 1 (1/1=1.0), rank 3 (2/3) -> AP = 5/6
        self.assertAlmostEqual(metrics.pr_auc, 5.0 / 6.0, places=5)

    def test_partial_season_mismatch_backfill_and_missing_global_rejected(self) -> None:
        """Partial valid fields are preserved on SEASON_MISMATCH_STALE and missing GLOBAL raises."""
        verdict = StatDiagnosticVerdict(
            shard_id="sh_pm",
            player_id="P_PM",
            status=ShardHealthStatus.SEASON_MISMATCH_STALE,
            needs_fallback=True,
            quarantined=False,
            welford_mmr=WelfordStats(3, 1700.0, 200.0, 66.6, 8.16, False),
            ood_energy_score=0.5,
            ood_confidence=0.92,
            max_feature_zscore=1.1,
            reasons=("missing_fields=vision_index",),
            active_schema_digest="digest_v2_001",
        )
        assign = self.service.resolve_for_player(
            player_id="P_PM",
            tier="GOLD",
            mode="RANKED_5V5",
            active_schema=self.schema,
            trigger_reason="missing_fields",
            verdict=verdict,
            partial_features={"mmr_rating": 1712.0, "win_rate_30": 0.57},
        )
        self.assertEqual(assign.features["mmr_rating"], 1712.0)
        self.assertEqual(assign.features["vision_index"], 1.02)

        with self.assertRaises(ValueError):
            TierBaselineFallbackService(
                [
                    TierBaselineProfile(
                        level=FallbackLevel.TIER,
                        tier="GOLD",
                        mode="*",
                        sample_size=100,
                        features={"mmr_rating": 1600.0},
                    )
                ]
            )


if __name__ == "__main__":
    unittest.main()
