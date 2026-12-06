"""Data contracts for multi-level tier baseline fallback and sparse bucket metrics."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class FallbackLevel(str, Enum):
    """Hierarchy level from which a player's fallback feature baseline was resolved."""

    TIER_MODE = "TIER_MODE"
    TIER = "TIER"
    GLOBAL = "GLOBAL"


@dataclass(frozen=True)
class TierBaselineProfile:
    """Reference baseline feature template for a tier/mode bucket."""

    level: FallbackLevel
    tier: str
    mode: str
    sample_size: int
    features: dict[str, float]

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> TierBaselineProfile:
        return cls(
            level=FallbackLevel(str(payload["level"]).upper()),
            tier=str(payload["tier"]).upper(),
            mode=str(payload["mode"]).upper(),
            sample_size=int(payload["sample_size"]),
            features={str(k): float(v) for k, v in payload["features"].items()},
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "level": self.level.value,
            "tier": self.tier,
            "mode": self.mode,
            "sample_size": self.sample_size,
            "features": dict(self.features),
        }


@dataclass(frozen=True)
class FallbackAssignment:
    """Resolved fallback feature set for a cold-start or degraded player."""

    player_id: str
    requested_tier: str
    requested_mode: str
    resolved_level: FallbackLevel
    resolved_bucket_key: str
    trigger_reason: str
    baseline_sample_size: int
    schema_version: str
    features: dict[str, float]

    def to_dict(self) -> dict[str, Any]:
        return {
            "player_id": self.player_id,
            "requested_tier": self.requested_tier,
            "requested_mode": self.requested_mode,
            "resolved_level": self.resolved_level.value,
            "resolved_bucket_key": self.resolved_bucket_key,
            "trigger_reason": self.trigger_reason,
            "baseline_sample_size": self.baseline_sample_size,
            "schema_version": self.schema_version,
            "features": dict(self.features),
        }


@dataclass(frozen=True)
class SafeBucketMetrics:
    """Safe evaluation metrics for sparse or zero-positive matchmaking buckets."""

    bucket_id: str
    total_samples: int
    positive_samples: int
    predicted_positives: int
    metric_status: str
    precision: float
    recall: float
    f1_score: float
    pr_auc: float
    recall_defined: bool
    pr_auc_defined: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "bucket_id": self.bucket_id,
            "total_samples": self.total_samples,
            "positive_samples": self.positive_samples,
            "predicted_positives": self.predicted_positives,
            "metric_status": self.metric_status,
            "precision": self.precision,
            "recall": self.recall,
            "f1_score": self.f1_score,
            "pr_auc": self.pr_auc,
            "recall_defined": self.recall_defined,
            "pr_auc_defined": self.pr_auc_defined,
        }
