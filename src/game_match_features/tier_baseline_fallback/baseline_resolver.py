"""Multi-level tier baseline resolver and empty-positive-bucket safe evaluator."""

from __future__ import annotations

import math
from typing import Iterable, Sequence

from game_match_features.rating_ver_bridge.contracts import SeasonSchemaSpec
from game_match_features.stale_stat_detector.contracts import StatDiagnosticVerdict

from .contracts import (
    FallbackAssignment,
    FallbackLevel,
    SafeBucketMetrics,
    TierBaselineProfile,
)


class TierBaselineResolver:
    """Resolves tier+mode -> tier -> global fallbacks and computes sparse-safe bucket metrics."""

    def __init__(self, baselines: Iterable[TierBaselineProfile]) -> None:
        self._tier_mode_map: dict[tuple[str, str], TierBaselineProfile] = {}
        self._tier_map: dict[str, TierBaselineProfile] = {}
        self._global_profile: TierBaselineProfile | None = None

        for profile in baselines:
            if profile.level == FallbackLevel.TIER_MODE:
                self._tier_mode_map[(profile.tier, profile.mode)] = profile
            elif profile.level == FallbackLevel.TIER:
                self._tier_map[profile.tier] = profile
            elif profile.level == FallbackLevel.GLOBAL:
                self._global_profile = profile

        if self._global_profile is None:
            raise ValueError("A GLOBAL fallback baseline profile is mandatory")

    def select_baseline(self, tier: str, mode: str) -> tuple[TierBaselineProfile, str]:
        """Traverse fallback hierarchy: TIER_MODE -> TIER -> GLOBAL."""
        norm_tier = tier.upper()
        norm_mode = mode.upper()

        exact = self._tier_mode_map.get((norm_tier, norm_mode))
        if exact is not None:
            return exact, f"{norm_tier}:{norm_mode}"

        tier_only = self._tier_map.get(norm_tier)
        if tier_only is not None:
            return tier_only, f"{norm_tier}:*"

        assert self._global_profile is not None
        return self._global_profile, "*:*"

    def build_fallback(
        self,
        player_id: str,
        tier: str,
        mode: str,
        active_schema: SeasonSchemaSpec,
        trigger_reason: str,
        verdict: StatDiagnosticVerdict | None = None,
        partial_features: dict[str, float] | None = None,
    ) -> FallbackAssignment:
        """Construct an active-schema-aligned fallback feature payload for a player."""
        profile, bucket_key = self.select_baseline(tier, mode)
        aligned: dict[str, float] = {}
        keep_partial = (
            partial_features is not None
            and verdict is not None
            and verdict.status.value == "SEASON_MISMATCH_STALE"
        )

        for field_name in active_schema.feature_fields:
            if keep_partial and partial_features and field_name in partial_features:
                candidate = float(partial_features[field_name])
                if math.isfinite(candidate):
                    aligned[field_name] = candidate
                    continue
            if field_name in profile.features:
                aligned[field_name] = float(profile.features[field_name])
            elif self._global_profile is not None and field_name in self._global_profile.features:
                aligned[field_name] = float(self._global_profile.features[field_name])
            else:
                aligned[field_name] = 0.0

        return FallbackAssignment(
            player_id=player_id,
            requested_tier=tier.upper(),
            requested_mode=mode.upper(),
            resolved_level=profile.level,
            resolved_bucket_key=bucket_key,
            trigger_reason=trigger_reason,
            baseline_sample_size=profile.sample_size,
            schema_version=active_schema.schema_version,
            features=aligned,
        )

    @staticmethod
    def evaluate_bucket_metrics(
        bucket_id: str,
        labels: Sequence[int],
        scores: Sequence[float],
        threshold: float = 0.5,
    ) -> SafeBucketMetrics:
        """Evaluate precision/recall/F1/PR-AUC safely when positive_samples == 0."""
        if len(labels) != len(scores):
            raise ValueError(
                f"Length mismatch for bucket {bucket_id}: labels={len(labels)} vs scores={len(scores)}"
            )
        total = len(labels)
        if total == 0:
            return SafeBucketMetrics(
                bucket_id=bucket_id,
                total_samples=0,
                positive_samples=0,
                predicted_positives=0,
                metric_status="EMPTY_BUCKET",
                precision=0.0,
                recall=0.0,
                f1_score=0.0,
                pr_auc=0.0,
                recall_defined=False,
                pr_auc_defined=False,
            )

        pairs = [(1 if int(lbl) > 0 else 0, float(sc)) for lbl, sc in zip(labels, scores)]
        positives = sum(lbl for lbl, _ in pairs)
        pred_pos = sum(1 for _, sc in pairs if sc >= threshold)
        tp = sum(1 for lbl, sc in pairs if lbl == 1 and sc >= threshold)

        if positives == 0:
            return SafeBucketMetrics(
                bucket_id=bucket_id,
                total_samples=total,
                positive_samples=0,
                predicted_positives=pred_pos,
                metric_status="EMPTY_POSITIVE_BUCKET",
                precision=0.0,
                recall=0.0,
                f1_score=0.0,
                pr_auc=0.0,
                recall_defined=False,
                pr_auc_defined=False,
            )

        precision = tp / pred_pos if pred_pos > 0 else 0.0
        recall = tp / positives
        f1 = (2.0 * precision * recall / (precision + recall)) if (precision + recall) > 0.0 else 0.0

        # Stepwise average precision (PR-AUC) sorted descending by score
        ordered = sorted(pairs, key=lambda item: item[1], reverse=True)
        cum_tp = 0
        ap_sum = 0.0
        for rank, (lbl, _) in enumerate(ordered, start=1):
            if lbl == 1:
                cum_tp += 1
                ap_sum += cum_tp / rank
        pr_auc = ap_sum / positives

        return SafeBucketMetrics(
            bucket_id=bucket_id,
            total_samples=total,
            positive_samples=positives,
            predicted_positives=pred_pos,
            metric_status="OK",
            precision=round(precision, 6),
            recall=round(recall, 6),
            f1_score=round(f1, 6),
            pr_auc=round(pr_auc, 6),
            recall_defined=True,
            pr_auc_defined=True,
        )
