"""Welford numerical stability guard and temperature-calibrated OOD detector."""

from __future__ import annotations

import math
from typing import Iterable

from game_match_features.rating_ver_bridge.contracts import (
    MigratedFeatureSet,
    SeasonSchemaSpec,
)
from game_match_features.season_shard_reader.contracts import ValidatedShard
from game_match_features.ttl_eviction_manager.contracts import ShardTtlRecord

from .contracts import (
    DetectorThresholds,
    ShardHealthStatus,
    StatDiagnosticVerdict,
    WelfordStats,
)


TIER_EXPECTED_DISTRIBUTIONS: dict[str, tuple[float, float]] = {
    "BRONZE": (950.0, 180.0),
    "SILVER": (1320.0, 180.0),
    "GOLD": (1620.0, 190.0),
    "PLATINUM": (1950.0, 200.0),
    "DIAMOND": (2320.0, 220.0),
    "MASTER": (2780.0, 260.0),
    "CHALLENGER": (3250.0, 320.0),
}

# Reference population (mean, std) for temperature-calibrated OOD energy scoring
POPULATION_REF_STATS: dict[str, tuple[float, float]] = {
    "win_rate_30": (0.51, 0.08),
    "kda_ratio": (3.10, 1.15),
    "damage_efficiency": (0.23, 0.055),
    "objective_control": (0.55, 0.12),
    "economy_cs_min": (6.70, 1.35),
    "vision_index": (1.15, 0.35),
    "momentum_index": (0.52, 0.14),
}


def compute_welford_stats(
    values: Iterable[float],
    constant_std_threshold: float = 1e-6,
) -> WelfordStats:
    """Compute numerically stable mean and population variance via Welford algorithm.

    Prevents catastrophic cancellation on large-offset series such as 1e5 + eps
    and detects zero-variance / constant degenerate inputs without division by zero.
    """
    count = 0
    mean = 0.0
    m2 = 0.0
    for raw in values:
        x = float(raw)
        if not math.isfinite(x):
            continue
        count += 1
        delta = x - mean
        mean += delta / count
        delta2 = x - mean
        m2 += delta * delta2

    if count == 0:
        return WelfordStats(
            count=0,
            mean=0.0,
            m2=0.0,
            variance=0.0,
            std=0.0,
            is_constant=True,
        )

    variance = max(0.0, m2 / count)
    std = math.sqrt(variance)
    is_constant = count >= 2 and std <= constant_std_threshold
    return WelfordStats(
        count=count,
        mean=mean,
        m2=m2,
        variance=variance,
        std=std,
        is_constant=is_constant,
    )


def safe_standardize_series(
    values: Iterable[float],
    min_variance_floor: float = 1e-9,
    constant_std_threshold: float = 1e-6,
) -> tuple[list[float], WelfordStats]:
    """Standardize a numeric sequence safely using Welford statistics without NaN/ZeroDivision."""
    seq = [float(v) for v in values]
    stats = compute_welford_stats(seq, constant_std_threshold=constant_std_threshold)
    if stats.count == 0 or stats.is_constant or stats.variance <= min_variance_floor:
        return [0.0 for _ in seq], stats
    denom = max(stats.std, math.sqrt(min_variance_floor))
    return [(val - stats.mean) / denom for val in seq], stats


class WelfordOodGuard:
    """Inspects player stat shards for TTL expiry, Welford degeneration, and OOD anomalies."""

    def __init__(self, thresholds: DetectorThresholds | None = None) -> None:
        self._thresholds = thresholds or DetectorThresholds()
        self._thresholds.validate()

    def score_temperature_calibrated_ood(
        self,
        tier: str,
        features: dict[str, float],
    ) -> tuple[float, float, float, list[str]]:
        """Evaluate OOD anomaly energy and temperature-calibrated in-distribution probability.

        Computes standardized z-deviations across tier MMR and performance dimensions,
        applies temperature scaling T > 0 to derive an anomaly energy score and
        calibrated confidence so abnormal smurf/cheater profiles are quarantined.
        """
        t_val = self._thresholds.ood_temperature
        tier_mean, tier_std = TIER_EXPECTED_DISTRIBUTIONS.get(tier.upper(), (1550.0, 350.0))

        z_scores: list[float] = []
        anomaly_reasons: list[str] = []

        mmr_val = float(features.get("mmr_rating", tier_mean))
        mmr_z = abs(mmr_val - tier_mean) / max(tier_std, 1.0)
        z_scores.append(mmr_z)
        if mmr_z > self._thresholds.ood_max_zscore:
            anomaly_reasons.append(f"tier_mmr_zscore={mmr_z:.2f}")

        for key, (ref_mean, ref_std) in POPULATION_REF_STATS.items():
            if key in features:
                val = float(features[key])
                if not math.isfinite(val):
                    z_scores.append(10.0)
                    anomaly_reasons.append(f"non_finite_{key}")
                    continue
                z_val = abs(val - ref_mean) / max(ref_std, 1e-6)
                z_scores.append(z_val)

        kda_val = float(features.get("kda_ratio", 2.5))
        if kda_val > self._thresholds.kda_upper_bound:
            anomaly_reasons.append(f"extreme_kda={kda_val:.2f}")

        winrate_val = float(features.get("win_rate_30", features.get("win_rate_20", 0.50)))
        if winrate_val < self._thresholds.winrate_min or winrate_val > self._thresholds.winrate_max:
            anomaly_reasons.append(f"extreme_winrate={winrate_val:.3f}")

        max_z = max(z_scores) if z_scores else 0.0
        rms_z = math.sqrt(sum(z * z for z in z_scores) / max(len(z_scores), 1))

        # Two-class calibrated logits: in-distribution vs OOD anomaly
        in_dist_logit = (self._thresholds.ood_energy_threshold - rms_z) * 1.4
        ood_logit = (rms_z - self._thresholds.ood_energy_threshold) * 1.4

        # Temperature-scaled log-sum-exp energy and in-distribution confidence
        scaled_in = in_dist_logit / t_val
        scaled_ood = ood_logit / t_val
        shift = max(scaled_in, scaled_ood)
        exp_in = math.exp(scaled_in - shift)
        exp_ood = math.exp(scaled_ood - shift)
        in_dist_prob = exp_in / (exp_in + exp_ood)

        # Positive anomaly energy grows monotonically with OOD divergence
        energy_score = round(rms_z / t_val + max(0.0, (max_z - self._thresholds.ood_max_zscore) * 0.5), 6)
        calibrated_conf = round(in_dist_prob, 6)
        return energy_score, calibrated_conf, round(max_z, 6), anomaly_reasons

    def diagnose_shard(
        self,
        shard: ValidatedShard,
        migrated: MigratedFeatureSet,
        active_schema: SeasonSchemaSpec,
        ttl_record: ShardTtlRecord | None,
    ) -> StatDiagnosticVerdict:
        """Produce a complete health verdict for a player's stat shard."""
        reasons: list[str] = []
        welford_mmr = compute_welford_stats(
            shard.recent_mmr_series,
            constant_std_threshold=self._thresholds.constant_std_threshold,
        )
        energy_score, ood_conf, max_z, ood_reasons = self.score_temperature_calibrated_ood(
            tier=shard.tier,
            features=migrated.aligned_features,
        )

        # Priority 1: OOD / cheater quarantine (never blindly fallback or pass into matchmaking)
        is_ood = (
            energy_score >= self._thresholds.ood_energy_threshold
            or max_z >= self._thresholds.ood_max_zscore * 1.35
            or (len(ood_reasons) >= 2 and ood_conf < 0.25)
        )
        if is_ood:
            reasons.extend(ood_reasons or [f"ood_energy={energy_score:.3f}"])
            return StatDiagnosticVerdict(
                shard_id=shard.shard_id,
                player_id=shard.player_id,
                status=ShardHealthStatus.OOD_QUARANTINED,
                needs_fallback=False,
                quarantined=True,
                welford_mmr=welford_mmr,
                ood_energy_score=energy_score,
                ood_confidence=ood_conf,
                max_feature_zscore=max_z,
                reasons=tuple(reasons),
                active_schema_digest=active_schema.schema_digest,
            )

        # Priority 2: TTL expired / evicted / tombstoned
        if ttl_record is not None and ttl_record.requires_fallback:
            reasons.append(f"ttl_state={ttl_record.state.value}")
            if ttl_record.eviction_reason:
                reasons.append(ttl_record.eviction_reason)
            return StatDiagnosticVerdict(
                shard_id=shard.shard_id,
                player_id=shard.player_id,
                status=ShardHealthStatus.STALE_TTL,
                needs_fallback=True,
                quarantined=False,
                welford_mmr=welford_mmr,
                ood_energy_score=energy_score,
                ood_confidence=ood_conf,
                max_feature_zscore=max_z,
                reasons=tuple(reasons),
                active_schema_digest=active_schema.schema_digest,
            )

        # Priority 3: Constant / zero-variance degenerate MMR series
        if (
            welford_mmr.count >= self._thresholds.min_samples_for_stability
            and welford_mmr.is_constant
        ):
            reasons.append(f"constant_mmr_std={welford_mmr.std:.3e}")
            return StatDiagnosticVerdict(
                shard_id=shard.shard_id,
                player_id=shard.player_id,
                status=ShardHealthStatus.DEGENERATE_CONSTANT,
                needs_fallback=True,
                quarantined=False,
                welford_mmr=welford_mmr,
                ood_energy_score=energy_score,
                ood_confidence=ood_conf,
                max_feature_zscore=max_z,
                reasons=tuple(reasons),
                active_schema_digest=active_schema.schema_digest,
            )

        # Priority 4: Missing required schema fields after migration
        if migrated.missing_fields:
            reasons.append("missing_fields=" + ",".join(migrated.missing_fields))
            return StatDiagnosticVerdict(
                shard_id=shard.shard_id,
                player_id=shard.player_id,
                status=ShardHealthStatus.SEASON_MISMATCH_STALE,
                needs_fallback=True,
                quarantined=False,
                welford_mmr=welford_mmr,
                ood_energy_score=energy_score,
                ood_confidence=ood_conf,
                max_feature_zscore=max_z,
                reasons=tuple(reasons),
                active_schema_digest=active_schema.schema_digest,
            )

        return StatDiagnosticVerdict(
            shard_id=shard.shard_id,
            player_id=shard.player_id,
            status=ShardHealthStatus.FRESH,
            needs_fallback=False,
            quarantined=False,
            welford_mmr=welford_mmr,
            ood_energy_score=energy_score,
            ood_confidence=ood_conf,
            max_feature_zscore=max_z,
            reasons=(),
            active_schema_digest=active_schema.schema_digest,
        )
