"""Data contracts for Welford degenerate stat detection and temperature-calibrated OOD gating."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class ShardHealthStatus(str, Enum):
    """Diagnostic disposition assigned to a player stat shard."""

    FRESH = "FRESH"
    STALE_TTL = "STALE_TTL"
    DEGENERATE_CONSTANT = "DEGENERATE_CONSTANT"
    OOD_QUARANTINED = "OOD_QUARANTINED"
    SEASON_MISMATCH_STALE = "SEASON_MISMATCH_STALE"


@dataclass(frozen=True)
class WelfordStats:
    """Numerically stable single-pass Welford summary statistics."""

    count: int
    mean: float
    m2: float
    variance: float
    std: float
    is_constant: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "count": self.count,
            "mean": self.mean,
            "m2": self.m2,
            "variance": self.variance,
            "std": self.std,
            "is_constant": self.is_constant,
        }


@dataclass(frozen=True)
class DetectorThresholds:
    """Thresholds for Welford stability and temperature-calibrated OOD rejection."""

    min_variance_floor: float = 1e-9
    constant_std_threshold: float = 1e-6
    min_samples_for_stability: int = 3
    ood_temperature: float = 1.35
    ood_energy_threshold: float = 3.25
    ood_max_zscore: float = 4.5
    kda_upper_bound: float = 18.0
    winrate_min: float = 0.02
    winrate_max: float = 0.98

    def validate(self) -> None:
        if self.ood_temperature <= 0.0:
            raise ValueError("ood_temperature must be strictly positive")
        if self.min_variance_floor <= 0.0:
            raise ValueError("min_variance_floor must be strictly positive")
        if self.constant_std_threshold < 0.0:
            raise ValueError("constant_std_threshold must be non-negative")


@dataclass(frozen=True)
class StatDiagnosticVerdict:
    """Full health verdict for a player shard consumed by fallback and composer modules."""

    shard_id: str
    player_id: str
    status: ShardHealthStatus
    needs_fallback: bool
    quarantined: bool
    welford_mmr: WelfordStats
    ood_energy_score: float
    ood_confidence: float
    max_feature_zscore: float
    reasons: tuple[str, ...]
    active_schema_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "shard_id": self.shard_id,
            "player_id": self.player_id,
            "status": self.status.value,
            "needs_fallback": self.needs_fallback,
            "quarantined": self.quarantined,
            "welford_mmr": self.welford_mmr.to_dict(),
            "ood_energy_score": self.ood_energy_score,
            "ood_confidence": self.ood_confidence,
            "max_feature_zscore": self.max_feature_zscore,
            "reasons": list(self.reasons),
            "active_schema_digest": self.active_schema_digest,
        }
