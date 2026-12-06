"""Stdlib ThreadingHTTPServer API and pure dispatch router for game_match_features."""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from game_match_features.cli import GameFeatureOrchestrator
from game_match_features.rating_ver_bridge.contracts import SchemaUpdateProposal
from game_match_features.revocation_receipt_guard.contracts import FeatureVersionRevocation
from game_match_features.season_shard_reader.contracts import SeasonWindowSpec


ROUTE_TABLE: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "summary": "Liveness and WAL database journal check"},
    {"method": "GET", "path": "/routes", "summary": "List available HTTP endpoints"},
    {"method": "GET", "path": "/api/schemas", "summary": "List registered season feature schemas"},
    {
        "method": "POST",
        "path": "/api/schemas/update",
        "summary": "Optimistic-lock schema update with cache digest invalidation",
    },
    {
        "method": "POST",
        "path": "/api/shards/ingest",
        "summary": "Ingest player stat shards with window and future-leak filtering",
    },
    {
        "method": "POST",
        "path": "/api/ttl/sweep",
        "summary": "Sweep shard TTL lifecycle states at target epoch",
    },
    {
        "method": "POST",
        "path": "/api/lobby/compose",
        "summary": "Compose matchmaking lobby feature packs with fallback and OOD quarantine",
    },
    {
        "method": "POST",
        "path": "/api/revocations/register",
        "summary": "Register a feature-version revocation with replacement and boundary grace",
    },
    {
        "method": "POST",
        "path": "/api/revocations/adjudicate",
        "summary": "Adjudicate pending lobbies at the revocation effective boundary",
    },
    {
        "method": "GET",
        "path": "/api/receipts",
        "summary": "List match feature receipts issued at the lobby matchmaking entry",
    },
    {
        "method": "GET",
        "path": "/api/telemetry/runs",
        "summary": "Fetch recent persisted telemetry ledger runs",
    },
    {
        "method": "GET",
        "path": "/api/telemetry/overview",
        "summary": "Aggregate fallback, OOD quarantine, and conservation summary",
    },
    {
        "method": "POST",
        "path": "/api/demo/run",
        "summary": "Execute built-in demo or degraded scenario end-to-end",
    },
]


class ApiRuntimeState:
    """Holds initialized orchestrator and export directory for HTTP API handling."""

    def __init__(
        self,
        db_path: str | Path = ":memory:",
        export_dir: str | Path | None = None,
        policy_path: str | Path | None = None,
    ) -> None:
        self._tmp_export: tempfile.TemporaryDirectory[str] | None = None
        if export_dir is None:
            self._tmp_export = tempfile.TemporaryDirectory(prefix="gmf_api_exports_")
            self.export_dir = Path(self._tmp_export.name)
        else:
            self.export_dir = Path(export_dir)
            self.export_dir.mkdir(parents=True, exist_ok=True)
        self.orchestrator = GameFeatureOrchestrator(
            db_path=db_path,
            policy_path=policy_path,
        )
        self.orchestrator.bootstrap_default_schemas()

    def close(self) -> None:
        self.orchestrator.database.close()
        if self._tmp_export is not None:
            self._tmp_export.cleanup()
            self._tmp_export = None


_DEFAULT_STATE: ApiRuntimeState | None = None


def _get_default_state() -> ApiRuntimeState:
    global _DEFAULT_STATE
    if _DEFAULT_STATE is None:
        db_path = os.environ.get("GMF_DB_PATH", ":memory:")
        export_env = os.environ.get("GMF_EXPORT_DIR")
        policy_env = os.environ.get("GMF_POLICY_PATH")
        _DEFAULT_STATE = ApiRuntimeState(
            db_path=db_path,
            export_dir=export_env,
            policy_path=policy_env,
        )
    return _DEFAULT_STATE


def dispatch(
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
    state: ApiRuntimeState | None = None,
) -> tuple[int, dict[str, Any]]:
    """Pure HTTP route dispatcher returning (status_code, response_dict)."""
    runtime = state if state is not None else _get_default_state()
    orch = runtime.orchestrator
    verb = method.upper().strip()
    parsed = urlparse(path)
    route = parsed.path.rstrip("/") or "/"
    query = parse_qs(parsed.query)
    body = payload if isinstance(payload, dict) else {}

    try:
        if verb == "GET" and route == "/healthz":
            active = orch.rating_bridge.get_active_schema()
            return HTTPStatus.OK.value, {
                "status": "ok",
                "service": "game_match_features",
                "journal_mode": orch.database.query_journal_mode(),
                "active_season_id": active.season_id,
                "active_schema_digest": active.schema_digest,
            }

        if verb == "GET" and route == "/routes":
            return HTTPStatus.OK.value, {
                "service": "game_match_features",
                "routes": ROUTE_TABLE,
            }

        if verb == "GET" and route == "/api/schemas":
            schemas = [spec.to_dict() for spec in orch.rating_bridge.list_schemas()]
            return HTTPStatus.OK.value, {
                "active_schema": orch.rating_bridge.get_active_schema().to_dict(),
                "schemas": schemas,
            }

        if verb == "POST" and route == "/api/schemas/update":
            proposal = SchemaUpdateProposal(
                season_id=str(body["season_id"]),
                expected_revision=int(body["expected_revision"]),
                soft_reset_anchor_mmr=(
                    float(body["soft_reset_anchor_mmr"])
                    if "soft_reset_anchor_mmr" in body and body["soft_reset_anchor_mmr"] is not None
                    else None
                ),
                carryover_weight=(
                    float(body["carryover_weight"])
                    if "carryover_weight" in body and body["carryover_weight"] is not None
                    else None
                ),
                field_scales=body.get("field_scales"),
                updated_ts=int(body.get("updated_ts", 0)),
            )
            commit = orch.rating_bridge.update_schema_optimistic(proposal, raise_on_conflict=False)
            status_code = HTTPStatus.OK.value if commit.committed else HTTPStatus.CONFLICT.value
            return status_code, {"commit": commit.to_dict()}

        if verb == "POST" and route == "/api/shards/ingest":
            decision_ts = int(body["decision_ts"])
            raw_shards = list(body.get("shards", []))
            windows = {
                spec.season_id: SeasonWindowSpec(
                    season_id=spec.season_id,
                    season_start=spec.season_start,
                    season_end=spec.season_end,
                )
                for spec in orch.rating_bridge.list_schemas()
            }
            validated, audits = orch.shard_reader.ingest_raw_shards(
                raw_shards=raw_shards,
                season_windows=windows,
                decision_ts=decision_ts,
            )
            return HTTPStatus.OK.value, {
                "ingested_count": len(validated),
                "audit_summary": orch.shard_reader.summarize_audits(audits),
                "audits": [a.to_dict() for a in audits],
            }

        if verb == "POST" and route == "/api/ttl/sweep":
            as_of_ts = int(body["as_of_ts"])
            report = orch.ttl_manager.sweep_all(as_of_ts=as_of_ts)
            return HTTPStatus.OK.value, {"sweep_report": report.to_dict()}

        if verb == "POST" and route == "/api/lobby/compose":
            lobby_id = str(body["lobby_id"])
            as_of_ts = int(body["as_of_ts"])
            raw_shards = list(body.get("shards", []))
            requested_players = list(body["requested_players"])
            pad_size = int(body.get("batch_padding_target", 8))
            dispatch_lock_ts = (
                int(body["dispatch_lock_ts"]) if "dispatch_lock_ts" in body else None
            )
            result = orch.execute_lobby_pipeline(
                lobby_id=lobby_id,
                as_of_ts=as_of_ts,
                raw_shards=raw_shards,
                requested_players=requested_players,
                pad_to_batch_size=pad_size,
                export_dir=runtime.export_dir,
                extra_metadata={"source": "http_api"},
                dispatch_lock_ts=dispatch_lock_ts,
            )
            return HTTPStatus.OK.value, result

        if verb == "POST" and route == "/api/revocations/register":
            revocation = orch.receipt_guard.register_revocation(
                FeatureVersionRevocation(
                    revocation_id=str(body["revocation_id"]),
                    season_id=str(body["season_id"]),
                    revoked_schema_version=str(body["revoked_schema_version"]),
                    revoked_schema_digest=str(body["revoked_schema_digest"]),
                    replacement_schema_version=str(body.get("replacement_schema_version", "")),
                    replacement_schema_digest=str(body.get("replacement_schema_digest", "")),
                    revoked_at=int(body["revoked_at"]),
                    dispatch_grace_seconds=int(body.get("dispatch_grace_seconds", 0)),
                    reason=str(body.get("reason", "")),
                    recorded_ts=int(body.get("recorded_ts", body["revoked_at"])),
                )
            )
            return HTTPStatus.OK.value, {"revocation": revocation.to_dict()}

        if verb == "POST" and route == "/api/revocations/adjudicate":
            report = orch.adjudicate_revocation(
                revocation_id=str(body["revocation_id"]),
                adjudicated_ts=int(body["adjudicated_ts"]),
                pad_to_batch_size=int(body.get("batch_padding_target", 8)),
            )
            return HTTPStatus.OK.value, {"boundary_report": report.to_dict()}

        if verb == "GET" and route == "/api/receipts":
            lobby_id = query.get("lobby_id", [None])[0]
            receipts = orch.receipt_guard.list_receipts(lobby_id=lobby_id)
            return HTTPStatus.OK.value, {
                "receipts": [receipt.to_dict() for receipt in receipts],
                "count": len(receipts),
            }

        if verb == "GET" and route == "/api/telemetry/runs":
            limit = int(query.get("limit", ["20"])[0])
            runs = [entry.to_dict() for entry in orch.telemetry.list_runs(limit=limit)]
            return HTTPStatus.OK.value, {"runs": runs, "count": len(runs)}

        if verb == "GET" and route == "/api/telemetry/overview":
            limit = int(query.get("limit", ["50"])[0])
            return HTTPStatus.OK.value, {"overview": orch.telemetry.aggregate_overview(limit=limit)}

        if verb == "POST" and route == "/api/demo/run":
            mode = str(body.get("mode", "demo")).lower()
            if mode == "degraded":
                return HTTPStatus.OK.value, orch.run_degraded(export_dir=runtime.export_dir)
            return HTTPStatus.OK.value, orch.run_demo(export_dir=runtime.export_dir)

        return HTTPStatus.NOT_FOUND.value, {
            "error": "not_found",
            "method": verb,
            "path": route,
        }
    except (KeyError, ValueError, TypeError) as exc:
        return HTTPStatus.BAD_REQUEST.value, {
            "error": "invalid_request",
            "detail": str(exc),
        }
    except Exception as exc:
        return HTTPStatus.INTERNAL_SERVER_ERROR.value, {
            "error": "internal_error",
            "detail": str(exc),
        }


def make_handler(runtime_state: ApiRuntimeState) -> type[BaseHTTPRequestHandler]:
    """Bind an ApiRuntimeState instance to a BaseHTTPRequestHandler subclass."""

    class MatchFeatureRequestHandler(BaseHTTPRequestHandler):
        def _send_json(self, status_code: int, body: dict[str, Any]) -> None:
            encoded = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:
            code, resp = dispatch("GET", self.path, None, state=runtime_state)
            self._send_json(code, resp)

        def do_POST(self) -> None:
            content_len = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(content_len) if content_len > 0 else b"{}"
            try:
                parsed_body = json.loads(raw_body.decode("utf-8")) if raw_body else {}
            except json.JSONDecodeError as exc:
                self._send_json(
                    HTTPStatus.BAD_REQUEST.value,
                    {"error": "invalid_json", "detail": str(exc)},
                )
                return
            code, resp = dispatch("POST", self.path, parsed_body, state=runtime_state)
            self._send_json(code, resp)

        def log_message(self, format: str, *args: Any) -> None:
            return

    return MatchFeatureRequestHandler


def create_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    state: ApiRuntimeState | None = None,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer wired to the pure dispatch router."""
    runtime = state if state is not None else _get_default_state()
    handler_cls = make_handler(runtime)
    return ThreadingHTTPServer((host, port), handler_cls)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run game_match_features HTTP API server")
    parser.add_argument("--host", default=os.environ.get("GMF_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("GMF_PORT", "8000")))
    parser.add_argument("--db-path", default=os.environ.get("GMF_DB_PATH", "./runtime_data/game_match_features.sqlite3"))
    parser.add_argument("--export-dir", default=os.environ.get("GMF_EXPORT_DIR", "./runtime_data/exports"))
    args = parser.parse_args(argv)

    runtime = ApiRuntimeState(db_path=args.db_path, export_dir=args.export_dir)
    server = create_server(host=args.host, port=args.port, state=runtime)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        runtime.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
