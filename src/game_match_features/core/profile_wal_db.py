"""SQLite WAL storage engine and policy configuration loader."""

from __future__ import annotations

import contextlib
import json
import sqlite3
import threading
from pathlib import Path
from typing import Any, Iterator


DEFAULT_POLICY_PATH = (
    Path(__file__).resolve().parents[3] / "configs" / "season_feature_policy.json"
)


def load_policy_config(policy_path: str | Path | None = None) -> dict[str, Any]:
    """Load the season feature policy JSON file."""
    target = Path(policy_path) if policy_path is not None else DEFAULT_POLICY_PATH
    with target.open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"Policy configuration must be a JSON object: {target}")
    return data


class ProfileWalDatabase:
    """Thread-safe SQLite WAL database wrapper for player profile state."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = str(db_path)
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._shared_memory_conn: sqlite3.Connection | None = None
        if self.db_path == ":memory:":
            self._shared_memory_conn = self._open_connection()
        self.initialize_schema()

    def _open_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=15.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON;")
        if self.db_path != ":memory:":
            conn.execute("PRAGMA journal_mode = WAL;")
            conn.execute("PRAGMA synchronous = NORMAL;")
        conn.execute("PRAGMA busy_timeout = 5000;")
        return conn

    @contextlib.contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Yield a SQLite connection inside a serialized transaction."""
        with self._lock:
            if self._shared_memory_conn is not None:
                conn = self._shared_memory_conn
                try:
                    yield conn
                    conn.commit()
                except Exception:
                    conn.rollback()
                    raise
            else:
                conn = self._open_connection()
                try:
                    yield conn
                    conn.commit()
                except Exception:
                    conn.rollback()
                    raise
                finally:
                    conn.close()

    def query_journal_mode(self) -> str:
        """Return the active SQLite journal mode."""
        with self.transaction() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else "unknown"

    def initialize_schema(self) -> None:
        """Create all domain tables if they do not yet exist."""
        ddl_statements = (
            """
            CREATE TABLE IF NOT EXISTS player_stat_shards (
                shard_id TEXT PRIMARY KEY,
                player_id TEXT NOT NULL,
                season_id TEXT NOT NULL,
                schema_version TEXT NOT NULL,
                tier TEXT NOT NULL,
                mode TEXT NOT NULL,
                updated_ts INTEGER NOT NULL,
                ttl_seconds INTEGER NOT NULL,
                match_count INTEGER NOT NULL,
                valid_matches_json TEXT NOT NULL,
                rejected_future_count INTEGER NOT NULL,
                rejected_window_count INTEGER NOT NULL,
                recent_mmr_json TEXT NOT NULL,
                features_json TEXT NOT NULL
            )
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_shards_player_season
            ON player_stat_shards (player_id, season_id, updated_ts DESC)
            """,
            """
            CREATE TABLE IF NOT EXISTS season_schema_registry (
                season_id TEXT PRIMARY KEY,
                schema_version TEXT NOT NULL,
                revision INTEGER NOT NULL,
                season_start INTEGER NOT NULL,
                season_end INTEGER NOT NULL,
                soft_reset_anchor_mmr REAL NOT NULL,
                carryover_weight REAL NOT NULL,
                feature_fields_json TEXT NOT NULL,
                field_renames_json TEXT NOT NULL,
                field_scales_json TEXT NOT NULL,
                schema_digest TEXT NOT NULL,
                is_active INTEGER NOT NULL DEFAULT 0,
                updated_ts INTEGER NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS shard_ttl_states (
                shard_id TEXT PRIMARY KEY,
                player_id TEXT NOT NULL,
                season_id TEXT NOT NULL,
                state TEXT NOT NULL,
                updated_ts INTEGER NOT NULL,
                expires_at INTEGER NOT NULL,
                grace_until INTEGER NOT NULL,
                last_transition_ts INTEGER NOT NULL,
                eviction_reason TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS telemetry_ledger_runs (
                run_id TEXT PRIMARY KEY,
                lobby_id TEXT NOT NULL,
                season_id TEXT NOT NULL,
                schema_digest TEXT NOT NULL,
                recorded_ts INTEGER NOT NULL,
                requested_count INTEGER NOT NULL,
                fresh_composed_count INTEGER NOT NULL,
                fallback_composed_count INTEGER NOT NULL,
                ood_quarantined_count INTEGER NOT NULL,
                ttl_evicted_count INTEGER NOT NULL,
                fallback_rate REAL NOT NULL,
                conservation_valid INTEGER NOT NULL,
                summary_json TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS feature_version_revocations (
                revocation_id TEXT PRIMARY KEY,
                season_id TEXT NOT NULL,
                revoked_schema_version TEXT NOT NULL,
                revoked_schema_digest TEXT NOT NULL,
                replacement_schema_version TEXT NOT NULL,
                replacement_schema_digest TEXT NOT NULL,
                revoked_at INTEGER NOT NULL,
                dispatch_grace_seconds INTEGER NOT NULL,
                reason TEXT NOT NULL,
                recorded_ts INTEGER NOT NULL
            )
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_revocations_season_version
            ON feature_version_revocations (season_id, revoked_schema_version, revoked_at DESC)
            """,
            """
            CREATE TABLE IF NOT EXISTS match_feature_receipts (
                receipt_id TEXT PRIMARY KEY,
                lobby_id TEXT NOT NULL,
                season_id TEXT NOT NULL,
                schema_version TEXT NOT NULL,
                schema_digest TEXT NOT NULL,
                feature_bundle_digest TEXT NOT NULL,
                player_count INTEGER NOT NULL,
                lineup_json TEXT NOT NULL,
                status TEXT NOT NULL,
                matched_ts INTEGER NOT NULL,
                dispatch_lock_ts INTEGER NOT NULL,
                attempt_no INTEGER NOT NULL,
                supersedes_receipt_id TEXT NOT NULL DEFAULT '',
                boundary_disposition TEXT NOT NULL DEFAULT '',
                boundary_reason TEXT NOT NULL DEFAULT '',
                sent_ts INTEGER,
                created_ts INTEGER NOT NULL,
                updated_ts INTEGER NOT NULL
            )
            """,
            """
            CREATE INDEX IF NOT EXISTS idx_receipts_season_digest_status
            ON match_feature_receipts (season_id, schema_digest, status)
            """,
            """
            CREATE TABLE IF NOT EXISTS revocation_shard_gate_log (
                gate_event_id TEXT PRIMARY KEY,
                shard_id TEXT NOT NULL,
                player_id TEXT NOT NULL,
                season_id TEXT NOT NULL,
                schema_version TEXT NOT NULL,
                shard_updated_ts INTEGER NOT NULL,
                arrival_ts INTEGER NOT NULL,
                decision TEXT NOT NULL,
                reason TEXT NOT NULL,
                revocation_id TEXT NOT NULL DEFAULT '',
                decided_ts INTEGER NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS player_version_adoptions (
                player_id TEXT NOT NULL,
                season_id TEXT NOT NULL,
                schema_version TEXT NOT NULL,
                shard_id TEXT NOT NULL,
                adopted_ts INTEGER NOT NULL,
                adopted_after_revocation INTEGER NOT NULL,
                PRIMARY KEY (player_id, season_id)
            )
            """,
        )
        with self.transaction() as conn:
            for ddl in ddl_statements:
                conn.execute(ddl)

    def close(self) -> None:
        """Close persistent in-memory connection if held."""
        with self._lock:
            if self._shared_memory_conn is not None:
                self._shared_memory_conn.close()
                self._shared_memory_conn = None
