"""Dedicated unit tests for match_feature_telemetry."""

from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from game_match_features.core.profile_wal_db import ProfileWalDatabase
from game_match_features.lobby_profile_composer.contracts import (
    ComposedPlayerFeaturePack,
    LobbyBatchResult,
)
from game_match_features.match_feature_telemetry import MatchFeatureTelemetryService
from game_match_features.match_feature_telemetry.ledger_exporter import (
    verify_shard_conservation,
)
from game_match_features.ttl_eviction_manager.contracts import EvictionSweepReport


def _make_batch(
    lobby_id: str,
    requested: int,
    fresh: int,
    fallback: int,
    ood: int,
) -> LobbyBatchResult:
    pack = ComposedPlayerFeaturePack(
        player_id="P1",
        tier="GOLD",
        mode="RANKED_5V5",
        source_kind="FRESH",
        fallback_level="",
        diagnostic_status="FRESH",
        schema_version="v2",
        schema_digest="digest_001",
        normalized_vector=(0.1,) * 8,
        matchmaking_score=0.62,
        cache_hit=False,
    )
    return LobbyBatchResult(
        lobby_id=lobby_id,
        season_id="S2026_Q2",
        schema_version="v2",
        schema_digest="digest_001",
        requested_count=requested,
        fresh_composed_count=fresh,
        fallback_composed_count=fallback,
        ood_quarantined_count=ood,
        padded_slot_count=2,
        effective_batch_size=requested - ood + 2,
        cache_invalidations=0,
        packs=(pack,),
        quarantined_players=("P_OOD",) if ood > 0 else (),
    )


class TestMatchFeatureTelemetry(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db = ProfileWalDatabase(self.root / "telemetry.sqlite3")
        self.service = MatchFeatureTelemetryService(self.db)

    def tearDown(self) -> None:
        self.db.close()
        self._tmp.cleanup()

    def test_exact_shard_conservation_valid_and_invalid(self) -> None:
        """verify_shard_conservation catches any discrepancy between requested and accounted."""
        ok = verify_shard_conservation(requested_count=6, fresh_composed_count=3, fallback_composed_count=2, ood_quarantined_count=1)
        self.assertTrue(ok.is_conserved)
        self.assertEqual(ok.delta, 0)

        bad = verify_shard_conservation(requested_count=6, fresh_composed_count=3, fallback_composed_count=1, ood_quarantined_count=1)
        self.assertFalse(bad.is_conserved)
        self.assertEqual(bad.delta, 1)

    def test_record_and_fetch_run_persisted_in_wal(self) -> None:
        """Recorded telemetry ledger run persists to WAL with exact counts and fallback rate."""
        eviction = EvictionSweepReport(
            as_of_ts=1778200000,
            evaluated_count=4,
            active_count=2,
            warning_count=1,
            expired_count=0,
            evicted_count=1,
            tombstoned_count=0,
            evicted_shard_ids=("sh_ev1",),
            records=(),
        )
        batch = _make_batch("L_WAL_1", requested=5, fresh=2, fallback=2, ood=1)
        entry = self.service.record_run(
            run_id="run_wal_1",
            recorded_ts=1778200000,
            batch_result=batch,
            eviction_report=eviction,
        )
        self.assertTrue(entry.conservation.is_conserved)
        self.assertAlmostEqual(entry.fallback_rate, 0.4, places=6)
        self.assertEqual(entry.ttl_evicted_count, 1)

        loaded = self.service.get_run("run_wal_1")
        self.assertIsNotNone(loaded)
        assert loaded is not None
        self.assertEqual(loaded.lobby_id, "L_WAL_1")
        self.assertEqual(loaded.ood_quarantined_count, 1)

    def test_atomic_json_export_integrity_and_no_temp_leftover(self) -> None:
        """Atomic JSON export writes valid UTF-8 JSON matching SHA-256 and leaves no .tmp artifacts."""
        batch = _make_batch("L_EXP", requested=4, fresh=3, fallback=1, ood=0)
        entry = self.service.record_run("run_exp_1", 1778200100, batch)
        target = self.root / "exports" / "run_exp_1.json"

        receipt = self.service.export_run_atomic(entry, target)
        self.assertTrue(target.is_file())
        raw_bytes = target.read_bytes()
        self.assertEqual(receipt.bytes_written, len(raw_bytes))
        self.assertEqual(receipt.sha256_hex, hashlib.sha256(raw_bytes).hexdigest())

        parsed = json.loads(raw_bytes.decode("utf-8"))
        self.assertEqual(parsed["run_id"], "run_exp_1")
        self.assertTrue(parsed["conservation"]["is_conserved"])

        leftovers = list(target.parent.glob("*.tmp"))
        self.assertEqual(leftovers, [])

    def test_atomic_export_overwrite_is_idempotent(self) -> None:
        """Re-exporting to an existing path atomically replaces the file cleanly."""
        b1 = _make_batch("L_OW", requested=4, fresh=4, fallback=0, ood=0)
        b2 = _make_batch("L_OW", requested=4, fresh=2, fallback=2, ood=0)
        e1 = self.service.record_run("run_ow", 1778200100, b1)
        target = self.root / "exports" / "same.json"
        r1 = self.service.export_run_atomic(e1, target)

        e2 = self.service.record_run("run_ow", 1778200200, b2)
        r2 = self.service.export_run_atomic(e2, target)
        self.assertNotEqual(r1.sha256_hex, r2.sha256_hex)
        parsed = json.loads(target.read_text(encoding="utf-8"))
        self.assertEqual(parsed["fallback_composed_count"], 2)

    def test_aggregate_overview_across_multiple_runs(self) -> None:
        """aggregate_overview rolls up totals and fallback/OOD rates across stored runs."""
        self.service.record_run("r1", 1778200100, _make_batch("L1", 5, 4, 1, 0))
        self.service.record_run("r2", 1778200200, _make_batch("L2", 5, 2, 2, 1))

        overview = self.service.aggregate_overview(limit=10)
        self.assertEqual(overview["runs_counted"], 2)
        self.assertEqual(overview["total_requested"], 10)
        self.assertEqual(overview["total_fresh_composed"], 6)
        self.assertEqual(overview["total_fallback_composed"], 3)
        self.assertEqual(overview["total_ood_quarantined"], 1)
        self.assertAlmostEqual(overview["overall_fallback_rate"], 0.3, places=6)
        self.assertTrue(overview["all_runs_conserved"])

    def test_list_runs_returns_descending_order_and_missing_returns_none(self) -> None:
        """list_runs orders newest recorded_ts first and get_run returns None when absent."""
        self.service.record_run("r_old", 1778100000, _make_batch("L_OLD", 2, 2, 0, 0))
        self.service.record_run("r_new", 1778200000, _make_batch("L_NEW", 2, 1, 1, 0))

        runs = self.service.list_runs(limit=5)
        self.assertEqual([r.run_id for r in runs], ["r_new", "r_old"])
        self.assertIsNone(self.service.get_run("does_not_exist"))


if __name__ == "__main__":
    unittest.main()
