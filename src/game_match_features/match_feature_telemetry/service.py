"""Service layer for matchmaking feature telemetry persistence and atomic JSON export."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from game_match_features.core.profile_wal_db import ProfileWalDatabase
from game_match_features.lobby_profile_composer.contracts import LobbyBatchResult
from game_match_features.stale_stat_detector.contracts import StatDiagnosticVerdict
from game_match_features.tier_baseline_fallback.contracts import FallbackAssignment
from game_match_features.ttl_eviction_manager.contracts import EvictionSweepReport

from .contracts import (
    AtomicExportReceipt,
    TelemetryLedgerEntry,
)
from .ledger_exporter import TelemetryLedgerExporter


class MatchFeatureTelemetryService:
    """Records cross-module season compatibility & fallback telemetry and exports atomic JSON."""

    def __init__(self, database: ProfileWalDatabase) -> None:
        self._exporter = TelemetryLedgerExporter(database)

    def record_run(
        self,
        run_id: str,
        recorded_ts: int,
        batch_result: LobbyBatchResult,
        eviction_report: EvictionSweepReport | None = None,
        verdicts: dict[str, StatDiagnosticVerdict] | None = None,
        fallback_assignments: dict[str, FallbackAssignment] | None = None,
        extra_metadata: dict[str, Any] | None = None,
    ) -> TelemetryLedgerEntry:
        """Build, verify conservation, and persist a telemetry ledger entry to SQLite WAL."""
        entry = self._exporter.build_ledger_entry(
            run_id=run_id,
            recorded_ts=recorded_ts,
            batch_result=batch_result,
            eviction_report=eviction_report,
            verdicts=verdicts,
            fallback_assignments=fallback_assignments,
            extra_metadata=extra_metadata,
        )
        return self._exporter.persist_entry(entry)

    def export_run_atomic(
        self,
        entry: TelemetryLedgerEntry,
        output_path: str | Path,
    ) -> AtomicExportReceipt:
        """Write a ledger entry to disk atomically via fsync + os.replace."""
        return self._exporter.export_entry_atomic(entry, output_path)

    def get_run(self, run_id: str) -> TelemetryLedgerEntry | None:
        """Fetch one persisted telemetry ledger run."""
        return self._exporter.fetch_entry(run_id)

    def list_runs(self, limit: int = 20) -> list[TelemetryLedgerEntry]:
        """List recent telemetry runs from SQLite WAL."""
        return self._exporter.fetch_recent_entries(limit=limit)

    def aggregate_overview(self, limit: int = 50) -> dict[str, Any]:
        """Compute rolling aggregate compatibility, fallback, and quarantine statistics."""
        entries = self._exporter.fetch_recent_entries(limit=limit)
        total_req = sum(e.requested_count for e in entries)
        total_fresh = sum(e.fresh_composed_count for e in entries)
        total_fb = sum(e.fallback_composed_count for e in entries)
        total_ood = sum(e.ood_quarantined_count for e in entries)
        total_ttl = sum(e.ttl_evicted_count for e in entries)
        all_conserved = all(e.conservation.is_conserved for e in entries)
        return {
            "runs_counted": len(entries),
            "total_requested": total_req,
            "total_fresh_composed": total_fresh,
            "total_fallback_composed": total_fb,
            "total_ood_quarantined": total_ood,
            "total_ttl_evicted": total_ttl,
            "overall_fallback_rate": round(total_fb / total_req, 6) if total_req > 0 else 0.0,
            "overall_ood_rate": round(total_ood / total_req, 6) if total_req > 0 else 0.0,
            "all_runs_conserved": all_conserved,
        }
