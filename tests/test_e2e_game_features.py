"""End-to-end integration tests covering full pipeline, CLI commands, and HTTP API dispatch."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from game_match_features.api import ApiRuntimeState, dispatch
from game_match_features.cli import run_cli


SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"


class TestE2EGameFeatures(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "e2e.sqlite3"
        self.export_dir = self.root / "exports"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_cli_demo_end_to_end_and_conservation(self) -> None:
        """CLI demo runs all 7 modules, migrates v1->v2, backfills cold-start, and conserves shards."""
        out = run_cli(
            [
                "--db-path",
                str(self.db_path),
                "--export-dir",
                str(self.export_dir),
                "demo",
            ]
        )
        self.assertEqual(out["mode"], "demo")
        res = out["result"]
        batch = res["batch_result"]
        self.assertEqual(batch["requested_count"], 6)
        self.assertEqual(batch["fresh_composed_count"], 5)
        self.assertEqual(batch["fallback_composed_count"], 1)
        self.assertEqual(batch["ood_quarantined_count"], 0)
        self.assertTrue(res["migrations"]["P102"]["migrated"])
        self.assertIn("P106_NEW", res["fallbacks"])
        self.assertTrue(res["batch_invariance"]["all_invariant"])
        self.assertTrue(res["telemetry_entry"]["conservation"]["is_conserved"])
        self.assertTrue(Path(res["export_receipt"]["export_path"]).is_file())

    def test_cli_degraded_exercises_all_fault_modes(self) -> None:
        """CLI degraded validates optimistic conflict, future leak, TTL eviction, Welford, OOD, sparse bucket, and cache invalidation."""
        out = run_cli(
            [
                "--db-path",
                str(self.db_path),
                "--export-dir",
                str(self.export_dir),
                "degraded",
            ]
        )
        self.assertEqual(out["mode"], "degraded")
        self.assertFalse(out["stale_optimistic_commit"]["committed"])
        self.assertTrue(out["live_schema_bump_commit"]["committed"])
        self.assertGreaterEqual(out["composer_cache_after_bump"]["cache_invalidations"], 1)
        self.assertEqual(out["empty_positive_bucket_metrics"]["metric_status"], "EMPTY_POSITIVE_BUCKET")

        res = out["result"]
        self.assertGreaterEqual(res["window_audit_summary"]["rejected_future_leak"], 1)
        self.assertEqual(res["verdicts"]["D202"]["status"], "STALE_TTL")
        self.assertEqual(res["verdicts"]["D203"]["status"], "DEGENERATE_CONSTANT")
        self.assertEqual(res["verdicts"]["D204"]["status"], "OOD_QUARANTINED")
        self.assertEqual(res["fallbacks"]["D205_COLD"]["resolved_level"], "GLOBAL")
        self.assertTrue(res["batch_invariance"]["all_invariant"])
        self.assertTrue(res["telemetry_entry"]["conservation"]["is_conserved"])

    def test_cli_migrate_compose_and_telemetry_subcommands(self) -> None:
        """CLI migrate, compose, and telemetry commands emit valid structured dicts."""
        mig = run_cli(["--db-path", str(self.db_path), "migrate", "--player-id", "P102"])
        self.assertEqual(mig["command"], "migrate")
        self.assertTrue(mig["migrated"]["migrated"])

        comp = run_cli(["--db-path", str(self.db_path), "compose", "--pad-size", "10"])
        self.assertEqual(comp["command"], "compose")
        self.assertEqual(comp["result"]["batch_result"]["effective_batch_size"], 10)

        tel = run_cli(["--db-path", str(self.db_path), "telemetry", "--limit", "5"])
        self.assertEqual(tel["command"], "telemetry")
        self.assertGreaterEqual(tel["overview"]["runs_counted"], 1)
        self.assertTrue(tel["overview"]["all_runs_conserved"])

    def test_http_dispatch_healthz_routes_and_schema_optimistic_update(self) -> None:
        """HTTP dispatch handles /healthz, /routes, /api/schemas, and optimistic 409/200 updates."""
        state = ApiRuntimeState(db_path=self.db_path, export_dir=self.export_dir)
        try:
            code, health = dispatch("GET", "/healthz", None, state=state)
            self.assertEqual(code, 200)
            self.assertEqual(health["status"], "ok")
            self.assertEqual(health["journal_mode"], "wal")

            code, routes = dispatch("GET", "/routes", None, state=state)
            self.assertEqual(code, 200)
            self.assertGreaterEqual(len(routes["routes"]), 8)

            code_stale, stale_resp = dispatch(
                "POST",
                "/api/schemas/update",
                {"season_id": "S2026_Q2", "expected_revision": 1, "carryover_weight": 0.8},
                state=state,
            )
            self.assertEqual(code_stale, 409)
            self.assertFalse(stale_resp["commit"]["committed"])

            code_ok, ok_resp = dispatch(
                "POST",
                "/api/schemas/update",
                {"season_id": "S2026_Q2", "expected_revision": 2, "carryover_weight": 0.60},
                state=state,
            )
            self.assertEqual(code_ok, 200)
            self.assertTrue(ok_resp["commit"]["committed"])
            self.assertTrue(ok_resp["commit"]["cache_invalidated"])
        finally:
            state.close()

    def test_http_dispatch_lobby_compose_ttl_sweep_and_telemetry(self) -> None:
        """HTTP dispatch composes a lobby, sweeps TTL, and returns persisted telemetry."""
        state = ApiRuntimeState(db_path=self.db_path, export_dir=self.export_dir)
        try:
            shards_doc = json.loads((SAMPLE_DIR / "player_match_shards.json").read_text(encoding="utf-8"))
            lobby_doc = json.loads((SAMPLE_DIR / "lobby_ttl_requests.json").read_text(encoding="utf-8"))
            payload = {
                "lobby_id": lobby_doc["lobby_id"],
                "as_of_ts": lobby_doc["as_of_ts"],
                "shards": shards_doc["shards"],
                "requested_players": lobby_doc["requested_players"],
                "batch_padding_target": 8,
            }
            code, resp = dispatch("POST", "/api/lobby/compose", payload, state=state)
            self.assertEqual(code, 200)
            self.assertTrue(resp["telemetry_entry"]["conservation"]["is_conserved"])

            code_sweep, sweep = dispatch(
                "POST", "/api/ttl/sweep", {"as_of_ts": 1778400000}, state=state
            )
            self.assertEqual(code_sweep, 200)
            self.assertGreater(sweep["sweep_report"]["evicted_count"], 0)

            code_runs, runs = dispatch("GET", "/api/telemetry/runs?limit=5", None, state=state)
            self.assertEqual(code_runs, 200)
            self.assertEqual(runs["count"], 1)

            code_404, err = dispatch("GET", "/api/nonexistent", None, state=state)
            self.assertEqual(code_404, 404)
            self.assertEqual(err["error"], "not_found")
        finally:
            state.close()

    def test_cli_revocation_scenario_end_to_end(self) -> None:
        """CLI revocation: receipts issued, revoked shards gated, boundary adjudicated."""
        out = run_cli(
            [
                "--db-path",
                str(self.db_path),
                "--export-dir",
                str(self.export_dir),
                "revocation",
            ]
        )
        self.assertEqual(out["mode"], "revocation")

        revocation = out["revocation"]
        self.assertEqual(revocation["revoked_schema_version"], "v2")
        self.assertEqual(revocation["replacement_schema_version"], "v2.1")
        self.assertEqual(
            revocation["boundary_ts"],
            revocation["revoked_at"] + revocation["dispatch_grace_seconds"],
        )

        # Shard gate: quarantine during revocation, adopt replacement, reject late arrival.
        gate_decisions = [v["decision"] for v in out["shard_gate_demo_verdicts"]]
        self.assertEqual(
            gate_decisions,
            ["QUARANTINED_REVOKED_VERSION", "ADOPTED", "REJECTED_LATE_ARRIVAL"],
        )
        adoption = out["p103_adoption"]
        self.assertEqual(adoption["schema_version"], "v2.1")
        self.assertEqual(adoption["shard_id"], "sh_p103_v21")
        self.assertEqual(adoption["adopted_after_revocation"], 1)

        # Boundary adjudication: one bounded release, one in-place recompose, no re-queue.
        report = out["boundary_report"]
        self.assertEqual(report["pending_total"], 2)
        self.assertEqual(report["released_as_is_count"], 1)
        self.assertEqual(report["recomposed_in_place_count"], 1)
        self.assertEqual(report["requeued_count"], 0)

        snapshot = out["receipts_snapshot"]
        locked = snapshot["LOBBY_REV_LOCKED"]
        self.assertEqual(len(locked), 1)
        self.assertEqual(locked[0]["status"], "PENDING")
        self.assertEqual(locked[0]["boundary_disposition"], "RELEASE_AS_IS")
        self.assertEqual(locked[0]["schema_version"], "v2")

        pending = snapshot["LOBBY_REV_PENDING"]
        self.assertEqual(len(pending), 2)
        old, new = pending
        self.assertEqual(old["status"], "SUPERSEDED")
        self.assertEqual(old["schema_version"], "v2")
        self.assertEqual(new["status"], "PENDING")
        self.assertEqual(new["schema_version"], "v2.1")
        self.assertEqual(new["schema_digest"], revocation["replacement_schema_digest"])
        self.assertEqual(new["matched_ts"], old["matched_ts"])  # queue position preserved
        self.assertEqual(new["attempt_no"], old["attempt_no"] + 1)
        self.assertEqual(new["supersedes_receipt_id"], old["receipt_id"])

        sent = snapshot["LOBBY_REV_SENT"]
        self.assertEqual(len(sent), 1)
        self.assertEqual(sent[0]["status"], "SENT")
        self.assertEqual(sent[0]["schema_version"], "v2")  # sent receipt stays as-is
        self.assertEqual(sent[0]["boundary_disposition"], "")

    def test_http_dispatch_revocation_register_adjudicate_and_receipts(self) -> None:
        """HTTP dispatch registers a revocation, adjudicates pending lobbies, lists receipts."""
        state = ApiRuntimeState(db_path=self.db_path, export_dir=self.export_dir)
        try:
            shards_doc = json.loads((SAMPLE_DIR / "player_match_shards.json").read_text(encoding="utf-8"))
            lobby_doc = json.loads((SAMPLE_DIR / "lobby_ttl_requests.json").read_text(encoding="utf-8"))
            as_of_ts = int(lobby_doc["as_of_ts"])

            compose_payload = {
                "lobby_id": "LOBBY_HTTP_REV",
                "as_of_ts": as_of_ts,
                "shards": shards_doc["shards"],
                "requested_players": lobby_doc["requested_players"],
                "batch_padding_target": 8,
                "dispatch_lock_ts": as_of_ts + 120,
            }
            code, composed = dispatch("POST", "/api/lobby/compose", compose_payload, state=state)
            self.assertEqual(code, 200)
            receipt = composed["match_receipt"]
            self.assertEqual(receipt["status"], "PENDING")
            revoked_digest = receipt["schema_digest"]

            code_reg, reg = dispatch(
                "POST",
                "/api/revocations/register",
                {
                    "revocation_id": "revoke_http_v2",
                    "season_id": "S2026_Q2",
                    "revoked_schema_version": "v2",
                    "revoked_schema_digest": revoked_digest,
                    "revoked_at": as_of_ts + 100,
                    "dispatch_grace_seconds": 300,
                    "reason": "http boundary test",
                },
                state=state,
            )
            self.assertEqual(code_reg, 200)
            self.assertEqual(reg["revocation"]["boundary_ts"], as_of_ts + 400)

            code_adj, adj = dispatch(
                "POST",
                "/api/revocations/adjudicate",
                {"revocation_id": "revoke_http_v2", "adjudicated_ts": as_of_ts + 500},
                state=state,
            )
            self.assertEqual(code_adj, 200)
            report = adj["boundary_report"]
            self.assertEqual(report["pending_total"], 1)
            self.assertEqual(report["released_as_is_count"], 1)
            self.assertEqual(report["requeued_count"], 0)

            code_list, listed = dispatch(
                "GET", "/api/receipts?lobby_id=LOBBY_HTTP_REV", None, state=state
            )
            self.assertEqual(code_list, 200)
            self.assertEqual(listed["count"], 1)
            self.assertEqual(
                listed["receipts"][0]["boundary_disposition"], "RELEASE_AS_IS"
            )
            self.assertEqual(listed["receipts"][0]["status"], "PENDING")
        finally:
            state.close()


if __name__ == "__main__":
    unittest.main()
