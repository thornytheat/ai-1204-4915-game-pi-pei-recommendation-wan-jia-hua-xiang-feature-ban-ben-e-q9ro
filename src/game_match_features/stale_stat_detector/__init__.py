"""Public facade for the stale_stat_detector module."""

from .contracts import (
    DetectorThresholds,
    ShardHealthStatus,
    StatDiagnosticVerdict,
    WelfordStats,
)
from .service import StaleStatDetectorService

__all__ = [
    "DetectorThresholds",
    "ShardHealthStatus",
    "StaleStatDetectorService",
    "StatDiagnosticVerdict",
    "WelfordStats",
]
