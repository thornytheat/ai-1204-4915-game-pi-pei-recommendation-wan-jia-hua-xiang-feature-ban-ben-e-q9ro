"""Service facade for stale/degenerate shard detection and OOD quarantine."""

from __future__ import annotations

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
from .welford_ood_guard import (
    WelfordOodGuard,
    compute_welford_stats,
    safe_standardize_series,
)


class StaleStatDetectorService:
    """Evaluates player stat shards against stability, TTL, and OOD policies."""

    def __init__(self, thresholds: DetectorThresholds | None = None) -> None:
        self._thresholds = thresholds or DetectorThresholds()
        self._guard = WelfordOodGuard(self._thresholds)

    def inspect_shard(
        self,
        shard: ValidatedShard,
        migrated: MigratedFeatureSet,
        active_schema: SeasonSchemaSpec,
        ttl_record: ShardTtlRecord | None = None,
    ) -> StatDiagnosticVerdict:
        """Inspect a single shard and emit its diagnostic verdict."""
        return self._guard.diagnose_shard(
            shard=shard,
            migrated=migrated,
            active_schema=active_schema,
            ttl_record=ttl_record,
        )

    def inspect_batch(
        self,
        items: Iterable[tuple[ValidatedShard, MigratedFeatureSet, ShardTtlRecord | None]],
        active_schema: SeasonSchemaSpec,
    ) -> dict[str, StatDiagnosticVerdict]:
        """Inspect a collection of player shards and index verdicts by player_id."""
        verdicts: dict[str, StatDiagnosticVerdict] = {}
        for shard, migrated, ttl_record in items:
            verdict = self._guard.diagnose_shard(
                shard=shard,
                migrated=migrated,
                active_schema=active_schema,
                ttl_record=ttl_record,
            )
            verdicts[shard.player_id] = verdict
        return verdicts

    def standardize_series(self, values: Iterable[float]) -> tuple[list[float], WelfordStats]:
        """Standardize a numeric sequence using Welford stable variance."""
        return safe_standardize_series(
            values=values,
            min_variance_floor=self._thresholds.min_variance_floor,
            constant_std_threshold=self._thresholds.constant_std_threshold,
        )

    def summarize_series(self, values: Iterable[float]) -> WelfordStats:
        """Compute Welford running stats for an arbitrary numeric sequence."""
        return compute_welford_stats(
            values=values,
            constant_std_threshold=self._thresholds.constant_std_threshold,
        )

    @staticmethod
    def summarize_verdicts(verdicts: Iterable[StatDiagnosticVerdict]) -> dict[str, int]:
        """Count shards by diagnostic health status."""
        counts = {status.value: 0 for status in ShardHealthStatus}
        for verdict in verdicts:
            counts[verdict.status.value] += 1
        return counts
