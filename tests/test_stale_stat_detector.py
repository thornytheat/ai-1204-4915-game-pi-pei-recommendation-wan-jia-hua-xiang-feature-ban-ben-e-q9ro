"""Dedicated unit tests for stale_stat_detector."""

from __future__ import annotations

import math
import unittest

from game_match_features.rating_ver_bridge.contracts import (
    MigratedFeatureSet,
    SeasonSchemaSpec,
)
from game_match_features.season_shard_reader.contracts import ValidatedShard
from game_match_features.stale_stat_detector import (
    DetectorThresholds,
    ShardHealthStatus,
    StaleStatDetectorService,
)
from game_match_features.ttl_eviction_manager.contracts import (
    ShardTtlRecord,
    TtlLifecycleState,
)


def _schema() -> SeasonSchemaSpec:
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
        schema_digest="abc123digest0001",
        is_active=True,
    )


def _make_inputs(
    player_id: str,
    tier: str,
    mmr_series: tuple[float, ...],
    features: dict[str, float],
    missing_fields: tuple[str, ...] = (),
) -> tuple[ValidatedShard, MigratedFeatureSet]:
    shard = ValidatedShard(
        shard_id=f"sh_{player_id}",
        player_id=player_id,
        season_id="S2026_Q2",
        schema_version="v2",
        tier=tier,
        mode="RANKED_5V5",
        updated_ts=1778190000,
        ttl_seconds=86400,
        match_count=20,
        recent_mmr_series=mmr_series,
        valid_matches=(),
        features=features,
        rejected_future_count=0,
        rejected_window_count=0,
    )
    migrated = MigratedFeatureSet(
        player_id=player_id,
        source_season_id="S2026_Q2",
        source_schema_version="v2",
        target_season_id="S2026_Q2",
        target_schema_version="v2",
        target_schema_digest="abc123digest0001",
        migrated=False,
        mmr_before=float(features.get("mmr_rating", 1500.0)),
        mmr_after=float(features.get("mmr_rating", 1500.0)),
        aligned_features=features,
        renamed_fields=(),
        missing_fields=missing_fields,
    )
    return shard, migrated


class TestStaleStatDetector(unittest.TestCase):
    def setUp(self) -> None:
        self.service = StaleStatDetectorService(DetectorThresholds())
        self.active_schema = _schema()

    def test_welford_large_offset_precision_no_catastrophic_cancellation(self) -> None:
        """Welford variance stays accurate on 1e9 + small eps where E[X^2]-E[X]^2 fails."""
        offset = 1e9
        series = [offset + 1.0, offset + 2.0, offset + 3.0, offset + 4.0, offset + 5.0]
        stats = self.service.summarize_series(series)
        self.assertAlmostEqual(stats.variance, 2.0, places=9)
        self.assertAlmostEqual(stats.std, math.sqrt(2.0), places=9)
        self.assertFalse(stats.is_constant)

    def test_welford_constant_zero_variance_safe_standardization(self) -> None:
        """Constant 1e5+eps series produces finite zero z-scores and flags DEGENERATE_CONSTANT."""
        constant_series = (100000.0000001,) * 5
        z_vals, stats = self.service.standardize_series(constant_series)
        self.assertTrue(stats.is_constant)
        self.assertTrue(all(v == 0.0 and math.isfinite(v) for v in z_vals))

        shard, migrated = _make_inputs(
            "P_CONST",
            "GOLD",
            constant_series,
            {
                "mmr_rating": 1610.0,
                "win_rate_30": 0.50,
                "kda_ratio": 2.8,
                "damage_efficiency": 0.21,
                "objective_control": 0.50,
                "economy_cs_min": 6.2,
                "vision_index": 1.0,
                "momentum_index": 0.50,
            },
        )
        verdict = self.service.inspect_shard(shard, migrated, self.active_schema)
        self.assertEqual(verdict.status, ShardHealthStatus.DEGENERATE_CONSTANT)
        self.assertTrue(verdict.needs_fallback)
        self.assertFalse(verdict.quarantined)

    def test_temperature_calibrated_ood_quarantines_anomalous_cheater(self) -> None:
        """Abnormal winrate/KDA/tier-MMR divergence triggers OOD_QUARANTINED with low confidence."""
        shard, migrated = _make_inputs(
            "P_CHEAT",
            "BRONZE",
            (950.0, 1500.0, 2400.0, 3800.0),
            {
                "mmr_rating": 3820.0,
                "win_rate_30": 0.995,
                "kda_ratio": 29.5,
                "damage_efficiency": 0.72,
                "objective_control": 0.98,
                "economy_cs_min": 14.5,
                "vision_index": 0.05,
                "momentum_index": 0.99,
            },
        )
        verdict = self.service.inspect_shard(shard, migrated, self.active_schema)
        self.assertEqual(verdict.status, ShardHealthStatus.OOD_QUARANTINED)
        self.assertTrue(verdict.quarantined)
        self.assertFalse(verdict.needs_fallback)
        self.assertLess(verdict.ood_confidence, 0.25)
        self.assertGreater(verdict.ood_energy_score, 3.0)

    def test_healthy_shard_passes_with_high_in_distribution_confidence(self) -> None:
        """Normal Diamond profile passes with high calibrated confidence and FRESH status."""
        shard, migrated = _make_inputs(
            "P_OK",
            "DIAMOND",
            (2310.0, 2325.0, 2340.0, 2360.0),
            {
                "mmr_rating": 2360.0,
                "win_rate_30": 0.56,
                "kda_ratio": 3.60,
                "damage_efficiency": 0.26,
                "objective_control": 0.62,
                "economy_cs_min": 7.6,
                "vision_index": 1.38,
                "momentum_index": 0.58,
            },
        )
        verdict = self.service.inspect_shard(shard, migrated, self.active_schema)
        self.assertEqual(verdict.status, ShardHealthStatus.FRESH)
        self.assertFalse(verdict.needs_fallback)
        self.assertFalse(verdict.quarantined)
        self.assertGreater(verdict.ood_confidence, 0.75)

    def test_expired_ttl_record_flags_stale_ttl_fallback(self) -> None:
        """Shard with EXPIRED or EVICTED TTL state is flagged STALE_TTL for fallback."""
        shard, migrated = _make_inputs(
            "P_TTL",
            "PLATINUM",
            (1910.0, 1930.0, 1945.0),
            {
                "mmr_rating": 1945.0,
                "win_rate_30": 0.52,
                "kda_ratio": 3.1,
                "damage_efficiency": 0.23,
                "objective_control": 0.55,
                "economy_cs_min": 6.8,
                "vision_index": 1.15,
                "momentum_index": 0.51,
            },
        )
        ttl_rec = ShardTtlRecord(
            shard_id="sh_P_TTL",
            player_id="P_TTL",
            season_id="S2026_Q2",
            state=TtlLifecycleState.EVICTED,
            updated_ts=1778000000,
            expires_at=1778086400,
            grace_until=1778093600,
            last_transition_ts=1778200000,
            eviction_reason="ttl_grace_exceeded",
        )
        verdict = self.service.inspect_shard(shard, migrated, self.active_schema, ttl_record=ttl_rec)
        self.assertEqual(verdict.status, ShardHealthStatus.STALE_TTL)
        self.assertTrue(verdict.needs_fallback)

    def test_missing_schema_fields_trigger_season_mismatch_stale_and_summary(self) -> None:
        """Missing target schema fields flag SEASON_MISMATCH_STALE and summarize_verdicts counts accurately."""
        shard, migrated = _make_inputs(
            "P_MISS",
            "GOLD",
            (1600.0, 1620.0, 1640.0),
            {"mmr_rating": 1640.0, "win_rate_30": 0.51, "kda_ratio": 2.9},
            missing_fields=("vision_index", "momentum_index"),
        )
        verdicts = self.service.inspect_batch([(shard, migrated, None)], self.active_schema)
        self.assertEqual(verdicts["P_MISS"].status, ShardHealthStatus.SEASON_MISMATCH_STALE)
        summary = self.service.summarize_verdicts(verdicts.values())
        self.assertEqual(summary["SEASON_MISMATCH_STALE"], 1)
        self.assertEqual(summary["FRESH"], 0)


if __name__ == "__main__":
    unittest.main()
