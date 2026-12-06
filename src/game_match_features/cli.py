"""CLI entrypoint and end-to-end pipeline orchestrator for game_match_features."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

from game_match_features.core.profile_wal_db import (
    ProfileWalDatabase,
    load_policy_config,
)
from game_match_features.lobby_profile_composer.contracts import ComposerConfig
from game_match_features.lobby_profile_composer.service import (
    LobbyProfileComposerService,
)
from game_match_features.match_feature_telemetry.service import (
    MatchFeatureTelemetryService,
)
from game_match_features.rating_ver_bridge.contracts import SchemaUpdateProposal
from game_match_features.rating_ver_bridge.service import RatingVerBridgeService
from game_match_features.season_shard_reader.contracts import SeasonWindowSpec
from game_match_features.season_shard_reader.service import SeasonShardReaderService
from game_match_features.stale_stat_detector.contracts import DetectorThresholds
from game_match_features.stale_stat_detector.service import StaleStatDetectorService
from game_match_features.tier_baseline_fallback.service import (
    TierBaselineFallbackService,
)
from game_match_features.ttl_eviction_manager.contracts import TtlPolicy
from game_match_features.ttl_eviction_manager.service import TtlEvictionManagerService


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SAMPLE_DIR = PROJECT_ROOT / "sample_data"


def _load_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object in {path}")
    return data


class GameFeatureOrchestrator:
    """Wires all seven domain services over a shared SQLite WAL database."""

    def __init__(
        self,
        db_path: str | Path,
        policy_path: str | Path | None = None,
        sample_dir: str | Path | None = None,
    ) -> None:
        self.sample_dir = Path(sample_dir) if sample_dir is not None else DEFAULT_SAMPLE_DIR
        self.policy = load_policy_config(policy_path)
        self.database = ProfileWalDatabase(db_path)

        reset_cfg = self.policy.get("season_reset", {})
        stale_cfg = self.policy.get("stale_detection", {})
        comp_cfg = self.policy.get("composer_policy", {})
        wr_bounds = stale_cfg.get("winrate_bounds", [0.02, 0.98])

        self.shard_reader = SeasonShardReaderService(self.database)
        self.rating_bridge = RatingVerBridgeService(
            database=self.database,
            min_mmr=float(reset_cfg.get("min_mmr", 400.0)),
            max_mmr=float(reset_cfg.get("max_mmr", 4200.0)),
        )
        self.ttl_manager = TtlEvictionManagerService(
            database=self.database,
            policy=TtlPolicy(
                default_ttl_seconds=int(self.policy.get("default_ttl_seconds", 86400)),
                stale_warning_ratio=float(self.policy.get("stale_warning_ratio", 0.75)),
                grace_period_seconds=int(self.policy.get("grace_period_seconds", 7200)),
            ),
        )
        self.stale_detector = StaleStatDetectorService(
            thresholds=DetectorThresholds(
                min_variance_floor=float(stale_cfg.get("min_variance_floor", 1e-9)),
                constant_std_threshold=float(stale_cfg.get("constant_std_threshold", 1e-6)),
                min_samples_for_stability=int(stale_cfg.get("min_samples_for_stability", 3)),
                ood_temperature=float(stale_cfg.get("ood_temperature", 1.35)),
                ood_energy_threshold=float(stale_cfg.get("ood_energy_threshold", 3.25)),
                ood_max_zscore=float(stale_cfg.get("ood_max_zscore", 4.5)),
                kda_upper_bound=float(stale_cfg.get("kda_upper_bound", 18.0)),
                winrate_min=float(wr_bounds[0]),
                winrate_max=float(wr_bounds[1]),
            )
        )
        baseline_doc = _load_json(self.sample_dir / "tier_fallback_baselines.json")
        self.fallback_service = TierBaselineFallbackService.from_raw_baselines(
            baseline_doc["baselines"]
        )
        self.composer = LobbyProfileComposerService(
            config=ComposerConfig(
                feature_dim=int(comp_cfg.get("feature_dim", 8)),
                max_batch_size=int(comp_cfg.get("max_batch_size", 32)),
                pad_value=float(comp_cfg.get("pad_value", -9999.0)),
                score_weights=tuple(
                    float(w)
                    for w in comp_cfg.get(
                        "score_weights", (0.34, 0.18, 0.16, 0.12, 0.08, 0.05, 0.04, 0.03)
                    )
                ),
            ),
            rating_bridge=self.rating_bridge,
        )
        self.telemetry = MatchFeatureTelemetryService(self.database)

    def bootstrap_default_schemas(self, updated_ts: int = 1778200000) -> dict[str, SeasonWindowSpec]:
        schema_doc = _load_json(self.sample_dir / "season_schemas.json")
        active_season = str(self.policy.get("active_season_id", "S2026_Q2"))
        specs = self.rating_bridge.bootstrap_schemas(
            schema_doc["seasons"],
            active_season_id=active_season,
            updated_ts=updated_ts,
        )
        return {
            spec.season_id: SeasonWindowSpec(
                season_id=spec.season_id,
                season_start=spec.season_start,
                season_end=spec.season_end,
            )
            for spec in specs
        }

    def execute_lobby_pipeline(
        self,
        lobby_id: str,
        as_of_ts: int,
        raw_shards: list[dict[str, Any]],
        requested_players: list[dict[str, Any]],
        pad_to_batch_size: int = 8,
        export_dir: str | Path | None = None,
        extra_metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Run full 7-module pipeline from shard ingestion to conserved telemetry export."""
        windows = self.bootstrap_default_schemas(updated_ts=as_of_ts)
        active_schema = self.rating_bridge.get_active_schema()

        validated_shards, window_audits = self.shard_reader.ingest_raw_shards(
            raw_shards=raw_shards,
            season_windows=windows,
            decision_ts=as_of_ts,
        )
        eviction_report = self.ttl_manager.evaluate_shards(validated_shards, as_of_ts=as_of_ts)
        ttl_by_player = self.ttl_manager.map_states_by_player()
        shards_by_player = self.shard_reader.get_latest_shards_by_players(
            [str(p["player_id"]) for p in requested_players]
        )

        migrated_by_player = {}
        verdicts_by_player = {}
        fallbacks_by_player = {}

        for req in requested_players:
            pid = str(req["player_id"])
            tier = str(req["tier"]).upper()
            mode = str(req["mode"]).upper()
            shard = shards_by_player.get(pid)
            if shard is None:
                fallbacks_by_player[pid] = self.fallback_service.resolve_for_player(
                    player_id=pid,
                    tier=tier,
                    mode=mode,
                    active_schema=active_schema,
                    trigger_reason="cold_start_no_shard",
                )
                continue

            migrated = self.rating_bridge.migrate_features(
                player_id=pid,
                source_season_id=shard.season_id,
                source_schema_version=shard.schema_version,
                raw_features=shard.features,
                target_schema=active_schema,
            )
            migrated_by_player[pid] = migrated

            verdict = self.stale_detector.inspect_shard(
                shard=shard,
                migrated=migrated,
                active_schema=active_schema,
                ttl_record=ttl_by_player.get(pid),
            )
            verdicts_by_player[pid] = verdict

            if verdict.needs_fallback:
                fallbacks_by_player[pid] = self.fallback_service.resolve_for_player(
                    player_id=pid,
                    tier=tier,
                    mode=mode,
                    active_schema=active_schema,
                    trigger_reason=",".join(verdict.reasons) or verdict.status.value,
                    verdict=verdict,
                    partial_features=migrated.aligned_features,
                )

        player_inputs = self.composer.assemble_player_inputs(
            requested_players=requested_players,
            migrated_by_player=migrated_by_player,
            verdicts_by_player=verdicts_by_player,
            fallbacks_by_player=fallbacks_by_player,
        )
        batch_result = self.composer.compose_lobby_batch(
            lobby_id=lobby_id,
            players=player_inputs,
            active_schema=active_schema,
            pad_to_batch_size=pad_to_batch_size,
            use_cache=True,
        )
        invariance_checks = self.composer.check_batch_invariance(
            players=player_inputs,
            active_schema=active_schema,
            padded_batch_size=pad_to_batch_size,
        )

        run_id = f"run_{lobby_id}_{as_of_ts}"
        ledger_entry = self.telemetry.record_run(
            run_id=run_id,
            recorded_ts=as_of_ts,
            batch_result=batch_result,
            eviction_report=eviction_report,
            verdicts=verdicts_by_player,
            fallback_assignments=fallbacks_by_player,
            extra_metadata=extra_metadata,
        )

        export_receipt = None
        if export_dir is not None:
            export_path = Path(export_dir) / f"{run_id}.json"
            export_receipt = self.telemetry.export_run_atomic(ledger_entry, export_path).to_dict()

        return {
            "lobby_id": lobby_id,
            "active_schema": active_schema.to_dict(),
            "window_audit_summary": self.shard_reader.summarize_audits(window_audits),
            "ttl_eviction_report": eviction_report.to_dict(),
            "migrations": {k: v.to_dict() for k, v in migrated_by_player.items()},
            "verdicts": {k: v.to_dict() for k, v in verdicts_by_player.items()},
            "fallbacks": {k: v.to_dict() for k, v in fallbacks_by_player.items()},
            "batch_result": batch_result.to_dict(),
            "batch_invariance": {
                "all_invariant": all(c.is_invariant for c in invariance_checks),
                "checks": [c.to_dict() for c in invariance_checks],
            },
            "telemetry_entry": ledger_entry.to_dict(),
            "export_receipt": export_receipt,
        }

    def run_demo(self, export_dir: str | Path | None = None) -> dict[str, Any]:
        """Run the healthy end-to-end demo scenario using sample_data."""
        shards_doc = _load_json(self.sample_dir / "player_match_shards.json")
        lobby_doc = _load_json(self.sample_dir / "lobby_ttl_requests.json")
        result = self.execute_lobby_pipeline(
            lobby_id=str(lobby_doc["lobby_id"]),
            as_of_ts=int(lobby_doc["as_of_ts"]),
            raw_shards=list(shards_doc["shards"]),
            requested_players=list(lobby_doc["requested_players"]),
            pad_to_batch_size=int(lobby_doc.get("batch_padding_target", 8)),
            export_dir=export_dir,
            extra_metadata={"scenario": "demo"},
        )
        return {"mode": "demo", "result": result}

    def run_degraded(self, export_dir: str | Path | None = None) -> dict[str, Any]:
        """Run the degraded fault-injection scenario exercising all 8 engineering traps."""
        degraded_doc = _load_json(self.sample_dir / "degraded_lobby_batch.json")
        as_of_ts = int(degraded_doc["as_of_ts"])
        self.bootstrap_default_schemas(updated_ts=as_of_ts)

        stale_cfg = degraded_doc["stale_schema_commit"]
        stale_commit = self.rating_bridge.update_schema_optimistic(
            SchemaUpdateProposal(
                season_id=str(stale_cfg["season_id"]),
                expected_revision=int(stale_cfg["expected_revision"]),
                carryover_weight=float(stale_cfg["proposed_carryover_weight"]),
                soft_reset_anchor_mmr=float(stale_cfg["proposed_anchor_mmr"]),
                updated_ts=as_of_ts,
            ),
            raise_on_conflict=False,
        )

        pipeline_out = self.execute_lobby_pipeline(
            lobby_id=str(degraded_doc["lobby_id"]),
            as_of_ts=as_of_ts,
            raw_shards=list(degraded_doc["shards"]),
            requested_players=list(degraded_doc["requested_players"]),
            pad_to_batch_size=int(degraded_doc.get("batch_padding_target", 6)),
            export_dir=export_dir,
            extra_metadata={"scenario": "degraded"},
        )

        # Demonstrate live season schema revision bump triggering composer cache invalidation
        active = self.rating_bridge.get_active_schema()
        live_commit = self.rating_bridge.update_schema_optimistic(
            SchemaUpdateProposal(
                season_id=active.season_id,
                expected_revision=active.revision,
                carryover_weight=0.62,
                updated_ts=as_of_ts + 10,
            ),
            raise_on_conflict=False,
        )
        refreshed_schema = self.rating_bridge.get_active_schema()
        self.composer.compose_lobby_batch(
            lobby_id=f"{degraded_doc['lobby_id']}_post_bump",
            players=[],
            active_schema=refreshed_schema,
            pad_to_batch_size=1,
            use_cache=True,
        )

        bucket_eval_raw = degraded_doc["empty_positive_bucket_eval"]
        sparse_metrics = self.fallback_service.evaluate_sparse_bucket(
            bucket_id=str(bucket_eval_raw["bucket_id"]),
            labels=list(bucket_eval_raw["labels"]),
            scores=list(bucket_eval_raw["scores"]),
        )

        return {
            "mode": "degraded",
            "stale_optimistic_commit": stale_commit.to_dict(),
            "live_schema_bump_commit": live_commit.to_dict(),
            "composer_cache_after_bump": self.composer.cache_status(),
            "empty_positive_bucket_metrics": sparse_metrics.to_dict(),
            "result": pipeline_out,
        }


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="game_match_features",
        description="Game matchmaking player feature versioning and fallback CLI",
    )
    parser.add_argument("--db-path", default="", help="Path to SQLite WAL file (default: temporary)")
    parser.add_argument("--export-dir", default="", help="Directory for atomic JSON telemetry export")
    parser.add_argument("--policy-path", default="", help="Optional custom policy JSON path")

    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("demo", help="Run normal matchmaking feature composition demo")
    subparsers.add_parser("degraded", help="Run degraded fault-injection scenario")

    migrate_cmd = subparsers.add_parser("migrate", help="Migrate a player shard to active season")
    migrate_cmd.add_argument("--player-id", default="P102", help="Player ID from sample shards")
    migrate_cmd.add_argument("--target-season", default="S2026_Q2", help="Target season ID")

    compose_cmd = subparsers.add_parser("compose", help="Compose lobby feature batch")
    compose_cmd.add_argument("--lobby-file", default="", help="Custom lobby request JSON path")
    compose_cmd.add_argument("--pad-size", type=int, default=8, help="Dynamic batch padding size")

    telemetry_cmd = subparsers.add_parser("telemetry", help="Query telemetry ledger overview")
    telemetry_cmd.add_argument("--limit", type=int, default=10, help="Max runs to list")

    return parser


def run_cli(argv: list[str] | None = None) -> dict[str, Any]:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    tmp_dir_obj = None
    if args.db_path:
        db_path = Path(args.db_path)
    else:
        env_db = os.environ.get("GMF_DB_PATH", "")
        if env_db:
            db_path = Path(env_db)
        else:
            tmp_dir_obj = tempfile.TemporaryDirectory(prefix="gmf_cli_")
            db_path = Path(tmp_dir_obj.name) / "gmf.sqlite3"

    export_dir: Path | None = None
    if args.export_dir:
        export_dir = Path(args.export_dir)
    elif tmp_dir_obj is not None:
        export_dir = Path(tmp_dir_obj.name) / "exports"

    policy_path = Path(args.policy_path) if args.policy_path else None
    orchestrator = GameFeatureOrchestrator(db_path=db_path, policy_path=policy_path)

    try:
        if args.command == "demo":
            return orchestrator.run_demo(export_dir=export_dir)

        if args.command == "degraded":
            return orchestrator.run_degraded(export_dir=export_dir)

        if args.command == "migrate":
            windows = orchestrator.bootstrap_default_schemas()
            shards_doc = _load_json(orchestrator.sample_dir / "player_match_shards.json")
            orchestrator.shard_reader.ingest_raw_shards(
                shards_doc["shards"], windows, decision_ts=int(shards_doc["decision_ts"])
            )
            shard = orchestrator.shard_reader.get_player_shard(args.player_id)
            if shard is None:
                raise LookupError(f"Player shard not found: {args.player_id}")
            target = orchestrator.rating_bridge.get_schema(args.target_season)
            if target is None:
                raise LookupError(f"Target season schema not found: {args.target_season}")
            migrated = orchestrator.rating_bridge.migrate_features(
                player_id=shard.player_id,
                source_season_id=shard.season_id,
                source_schema_version=shard.schema_version,
                raw_features=shard.features,
                target_schema=target,
            )
            return {"command": "migrate", "migrated": migrated.to_dict()}

        if args.command == "compose":
            shards_doc = _load_json(orchestrator.sample_dir / "player_match_shards.json")
            lobby_path = (
                Path(args.lobby_file)
                if args.lobby_file
                else orchestrator.sample_dir / "lobby_ttl_requests.json"
            )
            lobby_doc = _load_json(lobby_path)
            out = orchestrator.execute_lobby_pipeline(
                lobby_id=str(lobby_doc["lobby_id"]),
                as_of_ts=int(lobby_doc["as_of_ts"]),
                raw_shards=list(shards_doc["shards"]),
                requested_players=list(lobby_doc["requested_players"]),
                pad_to_batch_size=int(args.pad_size),
                export_dir=export_dir,
                extra_metadata={"command": "compose"},
            )
            return {"command": "compose", "result": out}

        if args.command == "telemetry":
            if not orchestrator.telemetry.list_runs(limit=1):
                orchestrator.run_demo(export_dir=export_dir)
            runs = [entry.to_dict() for entry in orchestrator.telemetry.list_runs(limit=args.limit)]
            overview = orchestrator.telemetry.aggregate_overview(limit=args.limit)
            return {"command": "telemetry", "overview": overview, "runs": runs}

        raise ValueError(f"Unsupported command: {args.command}")
    finally:
        orchestrator.database.close()
        if tmp_dir_obj is not None:
            tmp_dir_obj.cleanup()


def main(argv: list[str] | None = None) -> int:
    output = run_cli(argv)
    print(json.dumps(output, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
