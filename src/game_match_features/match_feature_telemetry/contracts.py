"""Data contracts for cross-module matchmaking telemetry ledger and atomic JSON export."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ShardConservationCheck:
    """Exact conservation check: requested == fresh_composed + fallback_composed + ood_quarantined."""

    requested_count: int
    fresh_composed_count: int
    fallback_composed_count: int
    ood_quarantined_count: int
    accounted_count: int
    delta: int
    is_conserved: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "requested_count": self.requested_count,
            "fresh_composed_count": self.fresh_composed_count,
            "fallback_composed_count": self.fallback_composed_count,
            "ood_quarantined_count": self.ood_quarantined_count,
            "accounted_count": self.accounted_count,
            "delta": self.delta,
            "is_conserved": self.is_conserved,
        }


@dataclass(frozen=True)
class TelemetryLedgerEntry:
    """Persisted ledger record for one lobby feature composition run."""

    run_id: str
    lobby_id: str
    season_id: str
    schema_digest: str
    recorded_ts: int
    requested_count: int
    fresh_composed_count: int
    fallback_composed_count: int
    ood_quarantined_count: int
    ttl_evicted_count: int
    fallback_rate: float
    conservation: ShardConservationCheck
    summary: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "lobby_id": self.lobby_id,
            "season_id": self.season_id,
            "schema_digest": self.schema_digest,
            "recorded_ts": self.recorded_ts,
            "requested_count": self.requested_count,
            "fresh_composed_count": self.fresh_composed_count,
            "fallback_composed_count": self.fallback_composed_count,
            "ood_quarantined_count": self.ood_quarantined_count,
            "ttl_evicted_count": self.ttl_evicted_count,
            "fallback_rate": self.fallback_rate,
            "conservation": self.conservation.to_dict(),
            "summary": dict(self.summary),
        }


@dataclass(frozen=True)
class AtomicExportReceipt:
    """Metadata confirming atomic JSON export completion on disk."""

    run_id: str
    export_path: str
    bytes_written: int
    sha256_hex: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "export_path": self.export_path,
            "bytes_written": self.bytes_written,
            "sha256_hex": self.sha256_hex,
        }
