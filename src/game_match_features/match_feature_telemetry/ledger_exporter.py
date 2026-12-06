"""SQLite WAL telemetry ledger store, conservation verifier, and atomic JSON exporter."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
from pathlib import Path
from typing import Any

from game_match_features.core.profile_wal_db import ProfileWalDatabase
from game_match_features.lobby_profile_composer.contracts import LobbyBatchResult
from game_match_features.stale_stat_detector.contracts import (
    ShardHealthStatus,
    StatDiagnosticVerdict,
)
from game_match_features.tier_baseline_fallback.contracts import (
    FallbackAssignment,
    FallbackLevel,
)
from game_match_features.ttl_eviction_manager.contracts import EvictionSweepReport

from .contracts import (
    AtomicExportReceipt,
    ShardConservationCheck,
    TelemetryLedgerEntry,
)


def verify_shard_conservation(
    requested_count: int,
    fresh_composed_count: int,
    fallback_composed_count: int,
    ood_quarantined_count: int,
) -> ShardConservationCheck:
    """Verify requested == fresh_composed + fallback_composed + ood_quarantined."""
    accounted = fresh_composed_count + fallback_composed_count + ood_quarantined_count
    delta = requested_count - accounted
    return ShardConservationCheck(
        requested_count=requested_count,
        fresh_composed_count=fresh_composed_count,
        fallback_composed_count=fallback_composed_count,
        ood_quarantined_count=ood_quarantined_count,
        accounted_count=accounted,
        delta=delta,
        is_conserved=(delta == 0),
    )


class TelemetryLedgerExporter:
    """Persists matchmaking feature telemetry runs in WAL and writes atomic JSON snapshots."""

    def __init__(self, database: ProfileWalDatabase) -> None:
        self._db = database

    def build_ledger_entry(
        self,
        run_id: str,
        recorded_ts: int,
        batch_result: LobbyBatchResult,
        eviction_report: EvictionSweepReport | None = None,
        verdicts: dict[str, StatDiagnosticVerdict] | None = None,
        fallback_assignments: dict[str, FallbackAssignment] | None = None,
        extra_metadata: dict[str, Any] | None = None,
    ) -> TelemetryLedgerEntry:
        """Assemble a telemetry ledger entry with exact conservation and cross-module breakdowns."""
        conservation = verify_shard_conservation(
            requested_count=batch_result.requested_count,
            fresh_composed_count=batch_result.fresh_composed_count,
            fallback_composed_count=batch_result.fallback_composed_count,
            ood_quarantined_count=batch_result.ood_quarantined_count,
        )
        fallback_rate = (
            round(batch_result.fallback_composed_count / batch_result.requested_count, 6)
            if batch_result.requested_count > 0
            else 0.0
        )
        ttl_evicted_count = (
            eviction_report.expired_count
            + eviction_report.evicted_count
            + eviction_report.tombstoned_count
            if eviction_report is not None
            else 0
        )

        verdict_breakdown = {status.value: 0 for status in ShardHealthStatus}
        if verdicts:
            for item in verdicts.values():
                verdict_breakdown[item.status.value] += 1

        fallback_levels = {level.value: 0 for level in FallbackLevel}
        if fallback_assignments:
            for assign in fallback_assignments.values():
                fallback_levels[assign.resolved_level.value] += 1

        summary: dict[str, Any] = {
            "schema_version": batch_result.schema_version,
            "padded_slot_count": batch_result.padded_slot_count,
            "effective_batch_size": batch_result.effective_batch_size,
            "cache_invalidations": batch_result.cache_invalidations,
            "quarantined_players": list(batch_result.quarantined_players),
            "verdict_breakdown": verdict_breakdown,
            "fallback_level_breakdown": fallback_levels,
            "ttl_sweep": (
                {
                    "evaluated_count": eviction_report.evaluated_count,
                    "active_count": eviction_report.active_count,
                    "warning_count": eviction_report.warning_count,
                    "expired_count": eviction_report.expired_count,
                    "evicted_count": eviction_report.evicted_count,
                    "tombstoned_count": eviction_report.tombstoned_count,
                }
                if eviction_report is not None
                else None
            ),
        }
        if extra_metadata:
            summary["extra"] = dict(extra_metadata)

        return TelemetryLedgerEntry(
            run_id=run_id,
            lobby_id=batch_result.lobby_id,
            season_id=batch_result.season_id,
            schema_digest=batch_result.schema_digest,
            recorded_ts=recorded_ts,
            requested_count=batch_result.requested_count,
            fresh_composed_count=batch_result.fresh_composed_count,
            fallback_composed_count=batch_result.fallback_composed_count,
            ood_quarantined_count=batch_result.ood_quarantined_count,
            ttl_evicted_count=ttl_evicted_count,
            fallback_rate=fallback_rate,
            conservation=conservation,
            summary=summary,
        )

    def persist_entry(self, entry: TelemetryLedgerEntry) -> TelemetryLedgerEntry:
        """Persist a telemetry ledger entry into SQLite WAL."""
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO telemetry_ledger_runs (
                    run_id, lobby_id, season_id, schema_digest, recorded_ts,
                    requested_count, fresh_composed_count, fallback_composed_count,
                    ood_quarantined_count, ttl_evicted_count, fallback_rate,
                    conservation_valid, summary_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id) DO UPDATE SET
                    lobby_id = excluded.lobby_id,
                    season_id = excluded.season_id,
                    schema_digest = excluded.schema_digest,
                    recorded_ts = excluded.recorded_ts,
                    requested_count = excluded.requested_count,
                    fresh_composed_count = excluded.fresh_composed_count,
                    fallback_composed_count = excluded.fallback_composed_count,
                    ood_quarantined_count = excluded.ood_quarantined_count,
                    ttl_evicted_count = excluded.ttl_evicted_count,
                    fallback_rate = excluded.fallback_rate,
                    conservation_valid = excluded.conservation_valid,
                    summary_json = excluded.summary_json
                """,
                (
                    entry.run_id,
                    entry.lobby_id,
                    entry.season_id,
                    entry.schema_digest,
                    entry.recorded_ts,
                    entry.requested_count,
                    entry.fresh_composed_count,
                    entry.fallback_composed_count,
                    entry.ood_quarantined_count,
                    entry.ttl_evicted_count,
                    entry.fallback_rate,
                    1 if entry.conservation.is_conserved else 0,
                    json.dumps(entry.summary, sort_keys=True, ensure_ascii=False),
                ),
            )
        return entry

    def fetch_recent_entries(self, limit: int = 20) -> list[TelemetryLedgerEntry]:
        """Load recent ledger runs ordered newest first."""
        with self._db.transaction() as conn:
            rows = conn.execute(
                """
                SELECT * FROM telemetry_ledger_runs
                ORDER BY recorded_ts DESC, run_id DESC
                LIMIT ?
                """,
                (int(limit),),
            ).fetchall()
        return [self._row_to_entry(row) for row in rows]

    def fetch_entry(self, run_id: str) -> TelemetryLedgerEntry | None:
        """Load one telemetry ledger entry by run_id."""
        with self._db.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM telemetry_ledger_runs WHERE run_id = ?",
                (run_id,),
            ).fetchone()
        return self._row_to_entry(row) if row is not None else None

    @staticmethod
    def _row_to_entry(row: sqlite3.Row) -> TelemetryLedgerEntry:
        req = int(row["requested_count"])
        fresh = int(row["fresh_composed_count"])
        fb = int(row["fallback_composed_count"])
        ood = int(row["ood_quarantined_count"])
        conservation = verify_shard_conservation(req, fresh, fb, ood)
        return TelemetryLedgerEntry(
            run_id=str(row["run_id"]),
            lobby_id=str(row["lobby_id"]),
            season_id=str(row["season_id"]),
            schema_digest=str(row["schema_digest"]),
            recorded_ts=int(row["recorded_ts"]),
            requested_count=req,
            fresh_composed_count=fresh,
            fallback_composed_count=fb,
            ood_quarantined_count=ood,
            ttl_evicted_count=int(row["ttl_evicted_count"]),
            fallback_rate=float(row["fallback_rate"]),
            conservation=conservation,
            summary=json.loads(row["summary_json"]),
        )

    @staticmethod
    def export_entry_atomic(
        entry: TelemetryLedgerEntry,
        target_path: str | Path,
    ) -> AtomicExportReceipt:
        """Atomically serialize a telemetry ledger entry to JSON using temp-file + fsync + os.replace."""
        destination = Path(target_path)
        destination.parent.mkdir(parents=True, exist_ok=True)
        payload_bytes = (
            json.dumps(entry.to_dict(), indent=2, sort_keys=True, ensure_ascii=False) + "\n"
        ).encode("utf-8")
        digest_hex = hashlib.sha256(payload_bytes).hexdigest()

        tmp_fd, tmp_name = tempfile.mkstemp(
            prefix=f".{destination.name}.",
            suffix=".tmp",
            dir=str(destination.parent),
        )
        try:
            with os.fdopen(tmp_fd, "wb") as handle:
                handle.write(payload_bytes)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, destination)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise

        return AtomicExportReceipt(
            run_id=entry.run_id,
            export_path=str(destination),
            bytes_written=len(payload_bytes),
            sha256_hex=digest_hex,
        )
