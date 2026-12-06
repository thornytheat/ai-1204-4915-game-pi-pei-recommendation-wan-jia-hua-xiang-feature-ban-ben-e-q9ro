"""Service facade for feature-version revocation receipts and boundary adjudication."""

from __future__ import annotations

from typing import Any, Iterable

from game_match_features.core.profile_wal_db import ProfileWalDatabase
from game_match_features.lobby_profile_composer.contracts import LobbyBatchResult

from .boundary_adjudicator import RecomposeFn, RevocationReceiptGuard
from .contracts import (
    FeatureVersionRevocation,
    MatchFeatureReceipt,
    ReceiptStatus,
    RevocationBoundaryReport,
    ShardGateVerdict,
)


class RevocationReceiptGuardService:
    """Lobby entry guard: revocation registry, shard gate, immutable receipts, adjudication."""

    def __init__(self, database: ProfileWalDatabase) -> None:
        self._guard = RevocationReceiptGuard(database)

    def register_revocation(self, revocation: FeatureVersionRevocation) -> FeatureVersionRevocation:
        """Register a feature-version revocation with its replacement and boundary grace."""
        return self._guard.register_revocation(revocation)

    def get_revocation(self, revocation_id: str) -> FeatureVersionRevocation | None:
        """Fetch one registered revocation by id."""
        return self._guard.fetch_revocation(revocation_id)

    def list_revocations(self, season_id: str | None = None) -> list[FeatureVersionRevocation]:
        """List registered revocations, optionally scoped to one season."""
        return self._guard.list_revocations(season_id=season_id)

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
        """Gate an incoming shard: revoked-version shards never merge into old profiles."""
        return self._guard.gate_incoming_shard(
            shard_id=shard_id,
            player_id=player_id,
            season_id=season_id,
            schema_version=schema_version,
            shard_updated_ts=shard_updated_ts,
            arrival_ts=arrival_ts,
        )

    def list_gate_verdicts(self, player_id: str | None = None) -> list[ShardGateVerdict]:
        """List auditable shard gate verdicts, optionally scoped to one player."""
        return self._guard.list_gate_verdicts(player_id=player_id)

    def get_adoption(self, player_id: str, season_id: str) -> dict[str, Any] | None:
        """Read the currently adopted profile record for a player in a season."""
        return self._guard.fetch_adoption(player_id, season_id)

    def issue_receipt(
        self,
        *,
        batch: LobbyBatchResult,
        matched_ts: int,
        dispatch_lock_ts: int,
        now_ts: int,
        lineup: Iterable[dict[str, Any]] = (),
    ) -> MatchFeatureReceipt:
        """Issue a single-feature-version receipt for one composed lobby batch."""
        return self._guard.issue_receipt(
            batch=batch,
            matched_ts=matched_ts,
            dispatch_lock_ts=dispatch_lock_ts,
            now_ts=now_ts,
            lineup=lineup,
        )

    def mark_receipt_sent(self, receipt_id: str, sent_ts: int) -> MatchFeatureReceipt:
        """Freeze a pending receipt as sent with its invitation."""
        return self._guard.mark_receipt_sent(receipt_id, sent_ts)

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
        """Atomically replace a pending receipt with a recomposed successor."""
        return self._guard.supersede_receipt(
            receipt_id,
            batch=batch,
            dispatch_lock_ts=dispatch_lock_ts,
            now_ts=now_ts,
            boundary_disposition=boundary_disposition,
            boundary_reason=boundary_reason,
        )

    def get_receipt(self, receipt_id: str) -> MatchFeatureReceipt | None:
        """Fetch one receipt by id."""
        return self._guard.fetch_receipt(receipt_id)

    def list_receipts(
        self,
        lobby_id: str | None = None,
        status: ReceiptStatus | None = None,
    ) -> list[MatchFeatureReceipt]:
        """List receipts, optionally scoped by lobby and/or lifecycle status."""
        return self._guard.list_receipts(lobby_id=lobby_id, status=status)

    def adjudicate_pending_lobbies(
        self,
        *,
        revocation_id: str,
        adjudicated_ts: int,
        recompose_fn: RecomposeFn | None = None,
        recompose_dispatch_lock_ts: int | None = None,
    ) -> RevocationBoundaryReport:
        """Adjudicate the effective boundary for pre-revocation, unsent lobbies."""
        return self._guard.adjudicate_pending_lobbies(
            revocation_id=revocation_id,
            adjudicated_ts=adjudicated_ts,
            recompose_fn=recompose_fn,
            recompose_dispatch_lock_ts=recompose_dispatch_lock_ts,
        )
