"""Service layer for multi-level tier baseline fallback and bucket evaluation."""

from __future__ import annotations

from typing import Any, Iterable, Sequence

from game_match_features.rating_ver_bridge.contracts import SeasonSchemaSpec
from game_match_features.stale_stat_detector.contracts import StatDiagnosticVerdict

from .baseline_resolver import TierBaselineResolver
from .contracts import (
    FallbackAssignment,
    FallbackLevel,
    SafeBucketMetrics,
    TierBaselineProfile,
)


class TierBaselineFallbackService:
    """Provides tier-aware fallback features for cold-start and degraded players."""

    def __init__(self, baselines: Iterable[TierBaselineProfile]) -> None:
        self._resolver = TierBaselineResolver(baselines)

    @classmethod
    def from_raw_baselines(cls, raw_items: Iterable[dict[str, Any]]) -> TierBaselineFallbackService:
        profiles = [TierBaselineProfile.from_dict(item) for item in raw_items]
        return cls(profiles)

    def resolve_for_player(
        self,
        player_id: str,
        tier: str,
        mode: str,
        active_schema: SeasonSchemaSpec,
        trigger_reason: str,
        verdict: StatDiagnosticVerdict | None = None,
        partial_features: dict[str, float] | None = None,
    ) -> FallbackAssignment:
        """Backfill a single player's feature payload using tier+mode -> tier -> global hierarchy."""
        return self._resolver.build_fallback(
            player_id=player_id,
            tier=tier,
            mode=mode,
            active_schema=active_schema,
            trigger_reason=trigger_reason,
            verdict=verdict,
            partial_features=partial_features,
        )

    def resolve_batch(
        self,
        requests: Iterable[dict[str, Any]],
        active_schema: SeasonSchemaSpec,
    ) -> dict[str, FallbackAssignment]:
        """Resolve fallback assignments for a batch of player requests."""
        assignments: dict[str, FallbackAssignment] = {}
        for req in requests:
            assignment = self._resolver.build_fallback(
                player_id=str(req["player_id"]),
                tier=str(req["tier"]),
                mode=str(req["mode"]),
                active_schema=active_schema,
                trigger_reason=str(req.get("trigger_reason", "cold_start")),
                verdict=req.get("verdict"),
                partial_features=req.get("partial_features"),
            )
            assignments[assignment.player_id] = assignment
        return assignments

    def evaluate_sparse_bucket(
        self,
        bucket_id: str,
        labels: Sequence[int],
        scores: Sequence[float],
        threshold: float = 0.5,
    ) -> SafeBucketMetrics:
        """Safely compute precision/recall/PR-AUC even on zero-positive buckets."""
        return self._resolver.evaluate_bucket_metrics(
            bucket_id=bucket_id,
            labels=labels,
            scores=scores,
            threshold=threshold,
        )

    @staticmethod
    def summarize_levels(assignments: Iterable[FallbackAssignment]) -> dict[str, int]:
        """Summarize fallback hits by hierarchy level."""
        counts = {level.value: 0 for level in FallbackLevel}
        for item in assignments:
            counts[item.resolved_level.value] += 1
        return counts
