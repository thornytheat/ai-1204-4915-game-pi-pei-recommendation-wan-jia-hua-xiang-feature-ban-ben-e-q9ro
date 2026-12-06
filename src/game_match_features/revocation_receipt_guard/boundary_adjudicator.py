"""Revocation registry, shard adoption gate, immutable receipt ledger, and boundary adjudicator."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from typing import Any, Callable, Iterable

from game_match_features.core.profile_wal_db import ProfileWalDatabase
from game_match_features.lobby_profile_composer.contracts import LobbyBatchResult

from .contracts import (
    BoundaryDisposition,
    FeatureVersionRevocation,
    LineupEntry,
    LobbyBoundaryDecision,
    MatchFeatureReceipt,
    MixedFeatureVersionError,
    ReceiptConflictError,
    ReceiptStatus,
    RevocationBoundaryReport,
    SentReceiptImmutableError,
    ShardGateDecision,
    ShardGateVerdict,
)


def compute_feature_bundle_digest(batch: LobbyBatchResult) -> str:
    """Deterministic digest over composed packs proving single-version consistency."""
    canonical = {
        "lobby_id": batch.lobby_id,
        "season_id": batch.season_id,
        "schema_version": batch.schema_version,
        "schema_digest": batch.schema_digest,
        "packs": [
            {
                "player_id": pack.player_id,
                "schema_version": pack.schema_version,
                "schema_digest": pack.schema_digest,
                "normalized_vector": list(pack.normalized_vector),
                "matchmaking_score": pack.matchmaking_score,
                "source_kind": pack.source_kind,
            }
            for pack in batch.packs
        ],
        "quarantined_players": sorted(batch.quarantined_players),
    }
    raw = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def verify_single_feature_version(batch: LobbyBatchResult) -> None:
    """Reject any batch whose packs span more than one feature version or digest.

    A receipt must be computed against exactly one feature version; features from
    before and after a revocation may never be mixed into the same receipt.
    """
    pack_digests = {pack.schema_digest for pack in batch.packs}
    pack_versions = {pack.schema_version for pack in batch.packs}

    digests = set(pack_digests)
    if batch.schema_digest:
        digests.add(batch.schema_digest)
    if len(digests) > 1:
        raise MixedFeatureVersionError(
            f"Lobby {batch.lobby_id} mixes feature digests {sorted(digests)}; "
            "one receipt must be computed under exactly one feature version"
        )

    versions = set(pack_versions)
    if batch.schema_version:
        versions.add(batch.schema_version)
    if len(versions) > 1:
        raise MixedFeatureVersionError(
            f"Lobby {batch.lobby_id} mixes schema versions {sorted(versions)}; "
            "one receipt must be computed under exactly one feature version"
        )


def make_receipt_id(lobby_id: str, schema_digest: str, attempt_no: int) -> str:
    """Deterministic receipt identity per lobby, feature digest, and attempt."""
    return f"rcpt_{lobby_id}_{schema_digest}_{attempt_no}"


# Recompute callback: given the superseded receipt and the active revocation,
# produce a fresh batch composed under the replacement feature version.
RecomposeFn = Callable[[MatchFeatureReceipt, FeatureVersionRevocation], LobbyBatchResult]


class RevocationReceiptGuard:
    """WAL-backed revocation registry, shard gate, receipt ledger, and adjudicator."""

    def __init__(self, database: ProfileWalDatabase) -> None:
        self._db = database

    # ------------------------------------------------------------------
    # Revocation registry
    # ------------------------------------------------------------------
    def register_revocation(self, revocation: FeatureVersionRevocation) -> FeatureVersionRevocation:
        """Register a feature-version revocation; idempotent for identical payloads."""
        revocation.validate()
        existing = self.fetch_revocation(revocation.revocation_id)
        if existing is not None:
            if existing.to_dict() == revocation.to_dict():
                return existing
            raise ValueError(
                f"Revocation {revocation.revocation_id} already registered with different payload"
            )
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO feature_version_revocations (
                    revocation_id, season_id, revoked_schema_version, revoked_schema_digest,
                    replacement_schema_version, replacement_schema_digest,
                    revoked_at, dispatch_grace_seconds, reason, recorded_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    revocation.revocation_id,
                    revocation.season_id,
                    revocation.revoked_schema_version,
                    revocation.revoked_schema_digest,
                    revocation.replacement_schema_version,
                    revocation.replacement_schema_digest,
                    revocation.revoked_at,
                    revocation.dispatch_grace_seconds,
                    revocation.reason,
                    revocation.recorded_ts,
                ),
            )
        return revocation

    def fetch_revocation(self, revocation_id: str) -> FeatureVersionRevocation | None:
        with self._db.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM feature_version_revocations WHERE revocation_id = ?",
                (revocation_id,),
            ).fetchone()
        return self._row_to_revocation(row) if row is not None else None

    def list_revocations(self, season_id: str | None = None) -> list[FeatureVersionRevocation]:
        with self._db.transaction() as conn:
            if season_id is not None:
                rows = conn.execute(
                    """
                    SELECT * FROM feature_version_revocations
                    WHERE season_id = ? ORDER BY revoked_at ASC, revocation_id ASC
                    """,
                    (season_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM feature_version_revocations
                    ORDER BY revoked_at ASC, revocation_id ASC
                    """
                ).fetchall()
        return [self._row_to_revocation(row) for row in rows]

    def _find_revocation_for_version(
        self, season_id: str, schema_version: str
    ) -> FeatureVersionRevocation | None:
        """Latest revocation that revoked the given feature version of a season."""
        with self._db.transaction() as conn:
            row = conn.execute(
                """
                SELECT * FROM feature_version_revocations
                WHERE season_id = ? AND revoked_schema_version = ?
                ORDER BY revoked_at DESC, revocation_id DESC LIMIT 1
                """,
                (season_id, schema_version),
            ).fetchone()
        return self._row_to_revocation(row) if row is not None else None

    @staticmethod
    def _row_to_revocation(row: sqlite3.Row) -> FeatureVersionRevocation:
        return FeatureVersionRevocation(
            revocation_id=str(row["revocation_id"]),
            season_id=str(row["season_id"]),
            revoked_schema_version=str(row["revoked_schema_version"]),
            revoked_schema_digest=str(row["revoked_schema_digest"]),
            replacement_schema_version=str(row["replacement_schema_version"]),
            replacement_schema_digest=str(row["replacement_schema_digest"]),
            revoked_at=int(row["revoked_at"]),
            dispatch_grace_seconds=int(row["dispatch_grace_seconds"]),
            reason=str(row["reason"]),
            recorded_ts=int(row["recorded_ts"]),
        )

    # ------------------------------------------------------------------
    # Shard adoption gate
    # ------------------------------------------------------------------
    def gate_incoming_shard(
        self,
        *,
        shard_id: str,
        player_id: str,
        season_id: str,
        schema_version: str,
        shard_updated_ts: int,
        arrival_ts: int,
    ) -> ShardGateVerdict:
        """Decide whether an incoming shard may be adopted into the player profile.

        Revoked-version shards arriving once the revocation is in effect are never
        merged into the old-version profile; late-arriving revoked-version shards
        never displace records adopted after the revocation.
        """
        gate_event_id = f"gate_{shard_id}_{arrival_ts}"
        existing = self._fetch_gate_verdict(gate_event_id)
        if existing is not None:
            return existing

        revocation = self._find_revocation_for_version(season_id, schema_version)
        decision = ShardGateDecision.ADOPTED
        revocation_id = ""
        reason = "no_revocation_for_version"

        if revocation is not None:
            revocation_id = revocation.revocation_id
            if arrival_ts >= revocation.revoked_at:
                adoption = self._fetch_adoption(player_id, season_id)
                if adoption is not None and adoption["adopted_after_revocation"]:
                    decision = ShardGateDecision.REJECTED_LATE_ARRIVAL
                    reason = (
                        f"late shard of revoked version {schema_version} arrived at "
                        f"{arrival_ts} after revocation {revocation.revocation_id} took effect "
                        f"(revoked_at={revocation.revoked_at}); player {player_id} already has a "
                        f"post-revocation adopted record which late shards must not displace"
                    )
                else:
                    decision = ShardGateDecision.QUARANTINED_REVOKED_VERSION
                    reason = (
                        f"shard of revoked version {schema_version} arrived at {arrival_ts} "
                        f"during revocation {revocation.revocation_id} "
                        f"(revoked_at={revocation.revoked_at}); not merged into old-version profile"
                    )
            else:
                reason = "arrived_before_revocation_effective"

        verdict = ShardGateVerdict(
            gate_event_id=gate_event_id,
            shard_id=shard_id,
            player_id=player_id,
            season_id=season_id,
            schema_version=schema_version,
            shard_updated_ts=int(shard_updated_ts),
            arrival_ts=int(arrival_ts),
            decision=decision,
            reason=reason,
            revocation_id=revocation_id,
            decided_ts=int(arrival_ts),
        )
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO revocation_shard_gate_log (
                    gate_event_id, shard_id, player_id, season_id, schema_version,
                    shard_updated_ts, arrival_ts, decision, reason, revocation_id, decided_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    verdict.gate_event_id,
                    verdict.shard_id,
                    verdict.player_id,
                    verdict.season_id,
                    verdict.schema_version,
                    verdict.shard_updated_ts,
                    verdict.arrival_ts,
                    verdict.decision.value,
                    verdict.reason,
                    verdict.revocation_id,
                    verdict.decided_ts,
                ),
            )
            if verdict.adopted:
                self._record_adoption_locked(
                    conn,
                    player_id=player_id,
                    season_id=season_id,
                    schema_version=schema_version,
                    shard_id=shard_id,
                    adopted_ts=int(arrival_ts),
                )
        return verdict

    def _fetch_gate_verdict(self, gate_event_id: str) -> ShardGateVerdict | None:
        with self._db.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM revocation_shard_gate_log WHERE gate_event_id = ?",
                (gate_event_id,),
            ).fetchone()
        return self._row_to_gate_verdict(row) if row is not None else None

    @staticmethod
    def _row_to_gate_verdict(row: sqlite3.Row) -> ShardGateVerdict:
        return ShardGateVerdict(
            gate_event_id=str(row["gate_event_id"]),
            shard_id=str(row["shard_id"]),
            player_id=str(row["player_id"]),
            season_id=str(row["season_id"]),
            schema_version=str(row["schema_version"]),
            shard_updated_ts=int(row["shard_updated_ts"]),
            arrival_ts=int(row["arrival_ts"]),
            decision=ShardGateDecision(str(row["decision"])),
            reason=str(row["reason"]),
            revocation_id=str(row["revocation_id"]),
            decided_ts=int(row["decided_ts"]),
        )

    def list_gate_verdicts(self, player_id: str | None = None) -> list[ShardGateVerdict]:
        with self._db.transaction() as conn:
            if player_id is not None:
                rows = conn.execute(
                    """
                    SELECT * FROM revocation_shard_gate_log
                    WHERE player_id = ? ORDER BY arrival_ts ASC, gate_event_id ASC
                    """,
                    (player_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM revocation_shard_gate_log
                    ORDER BY arrival_ts ASC, gate_event_id ASC
                    """
                ).fetchall()
        return [self._row_to_gate_verdict(row) for row in rows]

    def _fetch_adoption(self, player_id: str, season_id: str) -> dict[str, Any] | None:
        with self._db.transaction() as conn:
            row = conn.execute(
                """
                SELECT * FROM player_version_adoptions
                WHERE player_id = ? AND season_id = ?
                """,
                (player_id, season_id),
            ).fetchone()
        if row is None:
            return None
        return {
            "player_id": str(row["player_id"]),
            "season_id": str(row["season_id"]),
            "schema_version": str(row["schema_version"]),
            "shard_id": str(row["shard_id"]),
            "adopted_ts": int(row["adopted_ts"]),
            "adopted_after_revocation": bool(row["adopted_after_revocation"]),
        }

    def fetch_adoption(self, player_id: str, season_id: str) -> dict[str, Any] | None:
        """Public read of the currently adopted profile record for a player."""
        return self._fetch_adoption(player_id, season_id)

    def _record_adoption_locked(
        self,
        conn: sqlite3.Connection,
        *,
        player_id: str,
        season_id: str,
        schema_version: str,
        shard_id: str,
        adopted_ts: int,
    ) -> None:
        """Upsert the adopted record; post-revocation adoptions are sticky.

        A post-revocation adopted record (flag=1) is never replaced by a
        pre-revocation adoption (flag=0), so late shards cannot displace it.
        Runs on the caller's connection to stay inside the outer transaction.
        """
        rev_row = conn.execute(
            """
            SELECT revoked_at FROM feature_version_revocations
            WHERE season_id = ?
            ORDER BY revoked_at DESC, revocation_id DESC LIMIT 1
            """,
            (season_id,),
        ).fetchone()
        after_revocation = (
            1 if (rev_row is not None and adopted_ts >= int(rev_row["revoked_at"])) else 0
        )
        row = conn.execute(
            """
            SELECT * FROM player_version_adoptions
            WHERE player_id = ? AND season_id = ?
            """,
            (player_id, season_id),
        ).fetchone()
        if row is not None:
            old_after = int(row["adopted_after_revocation"])
            old_ts = int(row["adopted_ts"])
            if old_after and not after_revocation:
                return  # sticky: never downgrade a post-revocation adoption
            if old_after == after_revocation and adopted_ts <= old_ts:
                return  # keep the newer adoption
        conn.execute(
            """
            INSERT INTO player_version_adoptions (
                player_id, season_id, schema_version, shard_id,
                adopted_ts, adopted_after_revocation
            ) VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(player_id, season_id) DO UPDATE SET
                schema_version = excluded.schema_version,
                shard_id = excluded.shard_id,
                adopted_ts = excluded.adopted_ts,
                adopted_after_revocation = excluded.adopted_after_revocation
            """,
            (player_id, season_id, schema_version, shard_id, adopted_ts, after_revocation),
        )

    # ------------------------------------------------------------------
    # Match feature receipt ledger
    # ------------------------------------------------------------------
    def issue_receipt(
        self,
        *,
        batch: LobbyBatchResult,
        matched_ts: int,
        dispatch_lock_ts: int,
        now_ts: int,
        lineup: Iterable[dict[str, Any] | LineupEntry] = (),
        attempt_no: int = 1,
        supersedes_receipt_id: str = "",
    ) -> MatchFeatureReceipt:
        """Issue the lobby entry's match feature receipt for one composed batch.

        Idempotent: retrying with identical content returns the stored receipt;
        a receipt already sent with an invitation is always returned as-is and
        is never overwritten by retries or recomputation.
        """
        verify_single_feature_version(batch)
        bundle_digest = compute_feature_bundle_digest(batch)
        receipt_id = make_receipt_id(batch.lobby_id, batch.schema_digest, attempt_no)
        lineup_entries = tuple(
            entry if isinstance(entry, LineupEntry) else LineupEntry.from_dict(entry)
            for entry in lineup
        )

        existing = self.fetch_receipt(receipt_id)
        if existing is not None:
            if existing.feature_bundle_digest == bundle_digest:
                return existing  # idempotent retry with identical content
            if existing.status == ReceiptStatus.SENT:
                return existing  # sent receipts stay as-is; recomputation cannot overwrite
            raise ReceiptConflictError(
                f"Receipt {receipt_id} already exists with different content; "
                "pending receipts may only be replaced via boundary adjudication"
            )

        receipt = MatchFeatureReceipt(
            receipt_id=receipt_id,
            lobby_id=batch.lobby_id,
            season_id=batch.season_id,
            schema_version=batch.schema_version,
            schema_digest=batch.schema_digest,
            feature_bundle_digest=bundle_digest,
            player_count=batch.requested_count,
            lineup=lineup_entries,
            status=ReceiptStatus.PENDING,
            matched_ts=int(matched_ts),
            dispatch_lock_ts=int(dispatch_lock_ts),
            attempt_no=int(attempt_no),
            supersedes_receipt_id=supersedes_receipt_id,
            boundary_disposition="",
            boundary_reason="",
            sent_ts=None,
            created_ts=int(now_ts),
            updated_ts=int(now_ts),
        )
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO match_feature_receipts (
                    receipt_id, lobby_id, season_id, schema_version, schema_digest,
                    feature_bundle_digest, player_count, lineup_json, status,
                    matched_ts, dispatch_lock_ts, attempt_no, supersedes_receipt_id,
                    boundary_disposition, boundary_reason, sent_ts, created_ts, updated_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    receipt.receipt_id,
                    receipt.lobby_id,
                    receipt.season_id,
                    receipt.schema_version,
                    receipt.schema_digest,
                    receipt.feature_bundle_digest,
                    receipt.player_count,
                    json.dumps([e.to_dict() for e in receipt.lineup], sort_keys=True),
                    receipt.status.value,
                    receipt.matched_ts,
                    receipt.dispatch_lock_ts,
                    receipt.attempt_no,
                    receipt.supersedes_receipt_id,
                    receipt.boundary_disposition,
                    receipt.boundary_reason,
                    None,
                    receipt.created_ts,
                    receipt.updated_ts,
                ),
            )
        return receipt

    def mark_receipt_sent(self, receipt_id: str, sent_ts: int) -> MatchFeatureReceipt:
        """Transition a PENDING receipt to SENT; the first send wins and freezes it."""
        receipt = self.fetch_receipt(receipt_id)
        if receipt is None:
            raise KeyError(f"Receipt not found: {receipt_id}")
        if receipt.status == ReceiptStatus.SENT:
            return receipt  # idempotent: keep the original send timestamp
        if receipt.status != ReceiptStatus.PENDING:
            raise ValueError(
                f"Receipt {receipt_id} is {receipt.status.value}; only PENDING receipts can be sent"
            )
        with self._db.transaction() as conn:
            cursor = conn.execute(
                """
                UPDATE match_feature_receipts
                SET status = ?, sent_ts = ?, updated_ts = ?
                WHERE receipt_id = ? AND status = ?
                """,
                (ReceiptStatus.SENT.value, int(sent_ts), int(sent_ts), receipt_id, ReceiptStatus.PENDING.value),
            )
            if cursor.rowcount != 1:
                raise ReceiptConflictError(
                    f"Concurrent status transition while sending receipt {receipt_id}"
                )
        sent = self.fetch_receipt(receipt_id)
        assert sent is not None
        return sent

    def supersede_receipt(
        self,
        receipt_id: str,
        *,
        batch: LobbyBatchResult,
        dispatch_lock_ts: int,
        now_ts: int,
        boundary_disposition: str = "",
        boundary_reason: str = "",
    ) -> MatchFeatureReceipt:
        """Atomically supersede a PENDING receipt with a recomposed successor.

        The successor keeps the original matched_ts (queue position preserved)
        and increments attempt_no. Sent receipts can never be superseded.
        """
        old = self.fetch_receipt(receipt_id)
        if old is None:
            raise KeyError(f"Receipt not found: {receipt_id}")
        if old.status == ReceiptStatus.SENT:
            raise SentReceiptImmutableError(
                f"Receipt {receipt_id} was already sent with its invitation and stays immutable"
            )
        if old.status != ReceiptStatus.PENDING:
            successor = self._fetch_successor(receipt_id)
            if successor is not None:
                return successor  # idempotent replay of an earlier adjudication
            raise ReceiptConflictError(
                f"Receipt {receipt_id} is {old.status.value} and has no successor to replay"
            )

        verify_single_feature_version(batch)
        bundle_digest = compute_feature_bundle_digest(batch)
        new_receipt_id = make_receipt_id(batch.lobby_id, batch.schema_digest, old.attempt_no + 1)
        successor = MatchFeatureReceipt(
            receipt_id=new_receipt_id,
            lobby_id=old.lobby_id,
            season_id=batch.season_id,
            schema_version=batch.schema_version,
            schema_digest=batch.schema_digest,
            feature_bundle_digest=bundle_digest,
            player_count=batch.requested_count,
            lineup=old.lineup,
            status=ReceiptStatus.PENDING,
            matched_ts=old.matched_ts,  # queue position preserved: no re-queue
            dispatch_lock_ts=int(dispatch_lock_ts),
            attempt_no=old.attempt_no + 1,
            supersedes_receipt_id=old.receipt_id,
            boundary_disposition=boundary_disposition,
            boundary_reason=boundary_reason,
            sent_ts=None,
            created_ts=int(now_ts),
            updated_ts=int(now_ts),
        )
        with self._db.transaction() as conn:
            cursor = conn.execute(
                """
                UPDATE match_feature_receipts
                SET status = ?, updated_ts = ?
                WHERE receipt_id = ? AND status = ?
                """,
                (ReceiptStatus.SUPERSEDED.value, int(now_ts), receipt_id, ReceiptStatus.PENDING.value),
            )
            if cursor.rowcount != 1:
                raise ReceiptConflictError(
                    f"Concurrent status transition while superseding receipt {receipt_id}"
                )
            conn.execute(
                """
                INSERT INTO match_feature_receipts (
                    receipt_id, lobby_id, season_id, schema_version, schema_digest,
                    feature_bundle_digest, player_count, lineup_json, status,
                    matched_ts, dispatch_lock_ts, attempt_no, supersedes_receipt_id,
                    boundary_disposition, boundary_reason, sent_ts, created_ts, updated_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    successor.receipt_id,
                    successor.lobby_id,
                    successor.season_id,
                    successor.schema_version,
                    successor.schema_digest,
                    successor.feature_bundle_digest,
                    successor.player_count,
                    json.dumps([e.to_dict() for e in successor.lineup], sort_keys=True),
                    successor.status.value,
                    successor.matched_ts,
                    successor.dispatch_lock_ts,
                    successor.attempt_no,
                    successor.supersedes_receipt_id,
                    successor.boundary_disposition,
                    successor.boundary_reason,
                    None,
                    successor.created_ts,
                    successor.updated_ts,
                ),
            )
        return successor

    def fetch_receipt(self, receipt_id: str) -> MatchFeatureReceipt | None:
        with self._db.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM match_feature_receipts WHERE receipt_id = ?",
                (receipt_id,),
            ).fetchone()
        return self._row_to_receipt(row) if row is not None else None

    def list_receipts(
        self,
        lobby_id: str | None = None,
        status: ReceiptStatus | None = None,
    ) -> list[MatchFeatureReceipt]:
        clauses: list[str] = []
        params: list[Any] = []
        if lobby_id is not None:
            clauses.append("lobby_id = ?")
            params.append(lobby_id)
        if status is not None:
            clauses.append("status = ?")
            params.append(status.value)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._db.transaction() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM match_feature_receipts
                {where}
                ORDER BY matched_ts ASC, lobby_id ASC, attempt_no ASC
                """,
                params,
            ).fetchall()
        return [self._row_to_receipt(row) for row in rows]

    def _fetch_successor(self, receipt_id: str) -> MatchFeatureReceipt | None:
        with self._db.transaction() as conn:
            row = conn.execute(
                """
                SELECT * FROM match_feature_receipts
                WHERE supersedes_receipt_id = ?
                ORDER BY attempt_no DESC LIMIT 1
                """,
                (receipt_id,),
            ).fetchone()
        return self._row_to_receipt(row) if row is not None else None

    def _fetch_pending_for_digest(
        self, season_id: str, schema_digest: str
    ) -> list[MatchFeatureReceipt]:
        with self._db.transaction() as conn:
            rows = conn.execute(
                """
                SELECT * FROM match_feature_receipts
                WHERE season_id = ? AND schema_digest = ? AND status = ?
                ORDER BY matched_ts ASC, lobby_id ASC, receipt_id ASC
                """,
                (season_id, schema_digest, ReceiptStatus.PENDING.value),
            ).fetchall()
        return [self._row_to_receipt(row) for row in rows]

    @staticmethod
    def _row_to_receipt(row: sqlite3.Row) -> MatchFeatureReceipt:
        lineup_raw = json.loads(row["lineup_json"])
        sent_raw = row["sent_ts"]
        return MatchFeatureReceipt(
            receipt_id=str(row["receipt_id"]),
            lobby_id=str(row["lobby_id"]),
            season_id=str(row["season_id"]),
            schema_version=str(row["schema_version"]),
            schema_digest=str(row["schema_digest"]),
            feature_bundle_digest=str(row["feature_bundle_digest"]),
            player_count=int(row["player_count"]),
            lineup=tuple(LineupEntry.from_dict(item) for item in lineup_raw),
            status=ReceiptStatus(str(row["status"])),
            matched_ts=int(row["matched_ts"]),
            dispatch_lock_ts=int(row["dispatch_lock_ts"]),
            attempt_no=int(row["attempt_no"]),
            supersedes_receipt_id=str(row["supersedes_receipt_id"]),
            boundary_disposition=str(row["boundary_disposition"]),
            boundary_reason=str(row["boundary_reason"]),
            sent_ts=int(sent_raw) if sent_raw is not None else None,
            created_ts=int(row["created_ts"]),
            updated_ts=int(row["updated_ts"]),
        )

    # ------------------------------------------------------------------
    # Boundary adjudication
    # ------------------------------------------------------------------
    def adjudicate_pending_lobbies(
        self,
        *,
        revocation_id: str,
        adjudicated_ts: int,
        recompose_fn: RecomposeFn | None = None,
        recompose_dispatch_lock_ts: int | None = None,
    ) -> RevocationBoundaryReport:
        """Adjudicate the effective boundary for pre-revocation, unsent lobbies.

        Neither a batch-wide switch (which would re-queue waiting players) nor a
        blind release of every pending receipt (which would let the erroneous
        version into matches): each pending lobby is decided on its own dispatch
        lock relative to the boundary ``revoked_at + dispatch_grace_seconds``.

        - dispatch locked at or before the boundary -> RELEASE_AS_IS (bounded release)
        - otherwise, with a replacement version -> RECOMPOSE_IN_PLACE (queue kept)
        - otherwise -> REQUEUE (last-resort fallback)
        """
        revocation = self.fetch_revocation(revocation_id)
        if revocation is None:
            raise KeyError(f"Revocation not registered: {revocation_id}")
        boundary_ts = revocation.boundary_ts
        pending = self._fetch_pending_for_digest(
            revocation.season_id, revocation.revoked_schema_digest
        )

        decisions: list[LobbyBoundaryDecision] = []
        released = recomposed = requeued = 0

        for receipt in pending:
            locked_before_boundary = (
                receipt.matched_ts <= revocation.revoked_at
                and receipt.dispatch_lock_ts <= boundary_ts
            )
            if locked_before_boundary:
                disposition = BoundaryDisposition.RELEASE_AS_IS
                reason = (
                    f"dispatch_lock_ts={receipt.dispatch_lock_ts} <= boundary_ts={boundary_ts}: "
                    "invitation dispatch locked before the revocation boundary; "
                    "released as-is under bounded exception"
                )
                self._annotate_boundary(
                    receipt.receipt_id, disposition.value, reason, adjudicated_ts
                )
                released += 1
                decisions.append(
                    LobbyBoundaryDecision(
                        lobby_id=receipt.lobby_id,
                        receipt_id=receipt.receipt_id,
                        disposition=disposition,
                        reason=reason,
                        boundary_ts=boundary_ts,
                        dispatch_lock_ts=receipt.dispatch_lock_ts,
                        queue_preserved=True,
                        superseded_by="",
                    )
                )
                continue

            if revocation.has_replacement and recompose_fn is not None:
                new_batch = recompose_fn(receipt, revocation)
                if new_batch.schema_digest != revocation.replacement_schema_digest:
                    raise MixedFeatureVersionError(
                        f"Recomposed lobby {receipt.lobby_id} produced digest "
                        f"{new_batch.schema_digest}, expected replacement "
                        f"{revocation.replacement_schema_digest}; refusing to mix "
                        "pre- and post-revocation features in one receipt"
                    )
                disposition = BoundaryDisposition.RECOMPOSE_IN_PLACE
                reason = (
                    f"dispatch_lock_ts={receipt.dispatch_lock_ts} > boundary_ts={boundary_ts}: "
                    "recomposed in place under replacement version "
                    f"{revocation.replacement_schema_version}; queue position preserved"
                )
                successor = self.supersede_receipt(
                    receipt.receipt_id,
                    batch=new_batch,
                    dispatch_lock_ts=(
                        recompose_dispatch_lock_ts
                        if recompose_dispatch_lock_ts is not None
                        else receipt.dispatch_lock_ts
                    ),
                    now_ts=adjudicated_ts,
                    boundary_disposition=disposition.value,
                    boundary_reason=reason,
                )
                recomposed += 1
                decisions.append(
                    LobbyBoundaryDecision(
                        lobby_id=receipt.lobby_id,
                        receipt_id=receipt.receipt_id,
                        disposition=disposition,
                        reason=reason,
                        boundary_ts=boundary_ts,
                        dispatch_lock_ts=receipt.dispatch_lock_ts,
                        queue_preserved=True,
                        superseded_by=successor.receipt_id,
                    )
                )
                continue

            disposition = BoundaryDisposition.REQUEUE
            reason = (
                "no replacement version or recompute channel available; "
                "players must re-queue instead of receiving the revoked version"
            )
            self._transition_to_requeued(
                receipt.receipt_id, disposition.value, reason, adjudicated_ts
            )
            requeued += 1
            decisions.append(
                LobbyBoundaryDecision(
                    lobby_id=receipt.lobby_id,
                    receipt_id=receipt.receipt_id,
                    disposition=disposition,
                    reason=reason,
                    boundary_ts=boundary_ts,
                    dispatch_lock_ts=receipt.dispatch_lock_ts,
                    queue_preserved=False,
                    superseded_by="",
                )
            )

        return RevocationBoundaryReport(
            revocation_id=revocation.revocation_id,
            season_id=revocation.season_id,
            revoked_schema_digest=revocation.revoked_schema_digest,
            replacement_schema_digest=revocation.replacement_schema_digest,
            boundary_ts=boundary_ts,
            adjudicated_ts=int(adjudicated_ts),
            pending_total=len(pending),
            released_as_is_count=released,
            recomposed_in_place_count=recomposed,
            requeued_count=requeued,
            decisions=tuple(decisions),
        )

    def _annotate_boundary(
        self, receipt_id: str, disposition: str, reason: str, now_ts: int
    ) -> None:
        with self._db.transaction() as conn:
            cursor = conn.execute(
                """
                UPDATE match_feature_receipts
                SET boundary_disposition = ?, boundary_reason = ?, updated_ts = ?
                WHERE receipt_id = ? AND status = ?
                """,
                (disposition, reason, int(now_ts), receipt_id, ReceiptStatus.PENDING.value),
            )
            if cursor.rowcount != 1:
                raise ReceiptConflictError(
                    f"Concurrent status transition while annotating receipt {receipt_id}"
                )

    def _transition_to_requeued(
        self, receipt_id: str, disposition: str, reason: str, now_ts: int
    ) -> None:
        with self._db.transaction() as conn:
            cursor = conn.execute(
                """
                UPDATE match_feature_receipts
                SET status = ?, boundary_disposition = ?, boundary_reason = ?, updated_ts = ?
                WHERE receipt_id = ? AND status = ?
                """,
                (
                    ReceiptStatus.REQUEUED.value,
                    disposition,
                    reason,
                    int(now_ts),
                    receipt_id,
                    ReceiptStatus.PENDING.value,
                ),
            )
            if cursor.rowcount != 1:
                raise ReceiptConflictError(
                    f"Concurrent status transition while requeueing receipt {receipt_id}"
                )
