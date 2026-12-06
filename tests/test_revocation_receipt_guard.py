"""Dedicated unit tests for revocation_receipt_guard (M8)."""

from __future__ import annotations

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from game_match_features.core.profile_wal_db import ProfileWalDatabase
from game_match_features.lobby_profile_composer.contracts import (
    ComposedPlayerFeaturePack,
    LobbyBatchResult,
)
from game_match_features.revocation_receipt_guard import (
    BoundaryDisposition,
    FeatureVersionRevocation,
    MixedFeatureVersionError,
    ReceiptConflictError,
    ReceiptStatus,
    RevocationReceiptGuardService,
    SentReceiptImmutableError,
    ShardGateDecision,
    make_receipt_id,
)


def _make_pack(
    player_id: str,
    digest: str = "dg_v2",
    version: str = "v2",
    score: float = 0.5,
) -> ComposedPlayerFeaturePack:
    return ComposedPlayerFeaturePack(
        player_id=player_id,
        tier="GOLD",
        mode="RANKED_5V5",
        source_kind="FRESH",
        fallback_level="",
        diagnostic_status="FRESH",
        schema_version=version,
        schema_digest=digest,
        normalized_vector=(0.1, 0.2, 0.3),
        matchmaking_score=score,
        cache_hit=False,
    )


def _make_batch(
    lobby_id: str,
    digest: str = "dg_v2",
    version: str = "v2",
    players: tuple[str, ...] = ("P1",),
    season_id: str = "S2026_Q2",
    score: float = 0.5,
) -> LobbyBatchResult:
    packs = tuple(_make_pack(pid, digest, version, score) for pid in players)
    return LobbyBatchResult(
        lobby_id=lobby_id,
        season_id=season_id,
        schema_version=version,
        schema_digest=digest,
        requested_count=len(players),
        fresh_composed_count=len(players),
        fallback_composed_count=0,
        ood_quarantined_count=0,
        padded_slot_count=0,
        effective_batch_size=len(players),
        cache_invalidations=0,
        packs=packs,
        quarantined_players=(),
    )


def _make_revocation(
    revocation_id: str = "rev_v2",
    revoked_at: int = 1000,
    grace: int = 100,
    replacement_version: str = "v2.1",
    replacement_digest: str = "dg_v21",
) -> FeatureVersionRevocation:
    return FeatureVersionRevocation(
        revocation_id=revocation_id,
        season_id="S2026_Q2",
        revoked_schema_version="v2",
        revoked_schema_digest="dg_v2",
        replacement_schema_version=replacement_version,
        replacement_schema_digest=replacement_digest,
        revoked_at=revoked_at,
        dispatch_grace_seconds=grace,
        reason="unit_test_revocation",
        recorded_ts=revoked_at,
    )


class TestRevocationReceiptGuard(unittest.TestCase):
    def setUp(self) -> None:
        self.db = ProfileWalDatabase(":memory:")
        self.service = RevocationReceiptGuardService(self.db)

    def tearDown(self) -> None:
        self.db.close()

    # ------------------------------------------------------------------
    # R1: lobby entry hands out match feature receipts
    # ------------------------------------------------------------------
    def test_issue_receipt_binds_single_feature_version(self) -> None:
        """Receipt is bound to exactly one schema version/digest with a stable bundle digest."""
        batch = _make_batch("L1", players=("P1", "P2"))
        lineup = [
            {"player_id": "P1", "tier": "gold", "mode": "ranked_5v5"},
            {"player_id": "P2", "tier": "GOLD", "mode": "RANKED_5V5"},
        ]
        receipt = self.service.issue_receipt(
            batch=batch, matched_ts=900, dispatch_lock_ts=1200, now_ts=900, lineup=lineup
        )
        self.assertEqual(receipt.receipt_id, make_receipt_id("L1", "dg_v2", 1))
        self.assertEqual(receipt.schema_version, "v2")
        self.assertEqual(receipt.schema_digest, "dg_v2")
        self.assertEqual(receipt.status, ReceiptStatus.PENDING)
        self.assertEqual(len(receipt.feature_bundle_digest), 16)
        self.assertEqual(receipt.lineup[0].tier, "GOLD")
        self.assertEqual(receipt.player_count, 2)

        # Idempotent retry with identical content returns the stored receipt.
        again = self.service.issue_receipt(
            batch=batch, matched_ts=900, dispatch_lock_ts=1200, now_ts=901, lineup=lineup
        )
        self.assertEqual(again.receipt_id, receipt.receipt_id)
        self.assertEqual(again.created_ts, 900)
        self.assertEqual(len(self.service.list_receipts(lobby_id="L1")), 1)

    def test_pending_receipt_rejects_conflicting_recompute(self) -> None:
        """A pending receipt id reused with different content raises a conflict."""
        self.service.issue_receipt(
            batch=_make_batch("L1"), matched_ts=900, dispatch_lock_ts=1200, now_ts=900
        )
        with self.assertRaises(ReceiptConflictError):
            self.service.issue_receipt(
                batch=_make_batch("L1", score=0.9),
                matched_ts=900,
                dispatch_lock_ts=1200,
                now_ts=950,
            )

    # ------------------------------------------------------------------
    # R2: one receipt = one feature version, never mixed
    # ------------------------------------------------------------------
    def test_mixed_feature_version_batch_rejected(self) -> None:
        """Batches mixing pre/post-revocation digests or versions are refused."""
        mixed_digests = LobbyBatchResult(
            lobby_id="L_MIX",
            season_id="S2026_Q2",
            schema_version="v2",
            schema_digest="dg_v2",
            requested_count=2,
            fresh_composed_count=2,
            fallback_composed_count=0,
            ood_quarantined_count=0,
            padded_slot_count=0,
            effective_batch_size=2,
            cache_invalidations=0,
            packs=(
                _make_pack("P1", "dg_v2", "v2"),
                _make_pack("P2", "dg_v21", "v2.1"),
            ),
            quarantined_players=(),
        )
        with self.assertRaises(MixedFeatureVersionError):
            self.service.issue_receipt(
                batch=mixed_digests, matched_ts=900, dispatch_lock_ts=1200, now_ts=900
            )

        mixed_versions = _make_batch("L_MIX2")
        mixed_versions = replace(
            mixed_versions,
            packs=(
                _make_pack("P1", "dg_v2", "v2"),
                _make_pack("P2", "dg_v2", "v2.1"),
            ),
        )
        with self.assertRaises(MixedFeatureVersionError):
            self.service.issue_receipt(
                batch=mixed_versions, matched_ts=900, dispatch_lock_ts=1200, now_ts=900
            )

    # ------------------------------------------------------------------
    # R3: sent receipts stay immutable
    # ------------------------------------------------------------------
    def test_sent_receipt_immutable_to_retry_and_recompute(self) -> None:
        """Sent receipts are never overwritten by retries, recomputation, or supersede."""
        batch = _make_batch("L1")
        receipt = self.service.issue_receipt(
            batch=batch, matched_ts=900, dispatch_lock_ts=1200, now_ts=900
        )
        sent = self.service.mark_receipt_sent(receipt.receipt_id, sent_ts=950)
        self.assertEqual(sent.status, ReceiptStatus.SENT)
        self.assertEqual(sent.sent_ts, 950)

        # Retry of the send keeps the first send timestamp.
        resent = self.service.mark_receipt_sent(receipt.receipt_id, sent_ts=990)
        self.assertEqual(resent.sent_ts, 950)

        # Recomputation attempt against the sent receipt id returns the original.
        recomputed = self.service.issue_receipt(
            batch=_make_batch("L1", score=0.99),
            matched_ts=900,
            dispatch_lock_ts=1200,
            now_ts=1000,
        )
        self.assertEqual(recomputed.receipt_id, receipt.receipt_id)
        self.assertEqual(recomputed.status, ReceiptStatus.SENT)
        self.assertEqual(recomputed.feature_bundle_digest, receipt.feature_bundle_digest)
        stored = self.service.get_receipt(receipt.receipt_id)
        self.assertIsNotNone(stored)
        self.assertEqual(stored.feature_bundle_digest, receipt.feature_bundle_digest)

        # Superseding a sent receipt is rejected outright.
        with self.assertRaises(SentReceiptImmutableError):
            self.service.supersede_receipt(
                receipt.receipt_id,
                batch=_make_batch("L1", digest="dg_v21", version="v2.1"),
                dispatch_lock_ts=1300,
                now_ts=1000,
            )

    def test_supersede_pending_receipt_replays_idempotently(self) -> None:
        """Superseding a pending receipt mints a successor; replay returns the same one."""
        receipt = self.service.issue_receipt(
            batch=_make_batch("L1"), matched_ts=900, dispatch_lock_ts=1200, now_ts=900
        )
        successor = self.service.supersede_receipt(
            receipt.receipt_id,
            batch=_make_batch("L1", digest="dg_v21", version="v2.1"),
            dispatch_lock_ts=1300,
            now_ts=1000,
        )
        self.assertEqual(successor.attempt_no, 2)
        self.assertEqual(successor.supersedes_receipt_id, receipt.receipt_id)
        self.assertEqual(successor.matched_ts, 900)  # queue position preserved
        self.assertEqual(self.service.get_receipt(receipt.receipt_id).status, ReceiptStatus.SUPERSEDED)

        replayed = self.service.supersede_receipt(
            receipt.receipt_id,
            batch=_make_batch("L1", digest="dg_v21", version="v2.1"),
            dispatch_lock_ts=1300,
            now_ts=1001,
        )
        self.assertEqual(replayed.receipt_id, successor.receipt_id)
        self.assertEqual(len(self.service.list_receipts(lobby_id="L1")), 2)

        with self.assertRaises(ValueError):
            self.service.mark_receipt_sent(receipt.receipt_id, sent_ts=1010)

    # ------------------------------------------------------------------
    # R4/R5: shard adoption gate
    # ------------------------------------------------------------------
    def test_revoked_version_shard_quarantined_during_revocation(self) -> None:
        """Revoked-version shards arriving in the revocation window never merge."""
        self.service.register_revocation(_make_revocation(revoked_at=1000))

        early = self.service.gate_incoming_shard(
            shard_id="sh_early",
            player_id="P1",
            season_id="S2026_Q2",
            schema_version="v2",
            shard_updated_ts=890,
            arrival_ts=900,
        )
        self.assertEqual(early.decision, ShardGateDecision.ADOPTED)

        during = self.service.gate_incoming_shard(
            shard_id="sh_during",
            player_id="P2",
            season_id="S2026_Q2",
            schema_version="v2",
            shard_updated_ts=1010,
            arrival_ts=1000,
        )
        self.assertEqual(during.decision, ShardGateDecision.QUARANTINED_REVOKED_VERSION)
        self.assertIsNone(self.service.get_adoption("P2", "S2026_Q2"))

        replacement = self.service.gate_incoming_shard(
            shard_id="sh_repl",
            player_id="P3",
            season_id="S2026_Q2",
            schema_version="v2.1",
            shard_updated_ts=1010,
            arrival_ts=1001,
        )
        self.assertEqual(replacement.decision, ShardGateDecision.ADOPTED)
        adoption = self.service.get_adoption("P3", "S2026_Q2")
        self.assertIsNotNone(adoption)
        self.assertTrue(adoption["adopted_after_revocation"])

    def test_late_shard_never_displaces_post_revocation_adoption(self) -> None:
        """Late revoked-version shards cannot displace post-revocation adopted records."""
        self.service.register_revocation(_make_revocation(revoked_at=1000))
        self.service.gate_incoming_shard(
            shard_id="sh_p1_v21",
            player_id="P1",
            season_id="S2026_Q2",
            schema_version="v2.1",
            shard_updated_ts=1100,
            arrival_ts=1100,
        )
        late = self.service.gate_incoming_shard(
            shard_id="sh_p1_late_v2",
            player_id="P1",
            season_id="S2026_Q2",
            schema_version="v2",
            shard_updated_ts=1300,  # newer shard timestamp still loses
            arrival_ts=1200,
        )
        self.assertEqual(late.decision, ShardGateDecision.REJECTED_LATE_ARRIVAL)
        adoption = self.service.get_adoption("P1", "S2026_Q2")
        self.assertEqual(adoption["schema_version"], "v2.1")
        self.assertEqual(adoption["shard_id"], "sh_p1_v21")

    def test_gate_verdict_idempotent_replay(self) -> None:
        """Re-gating the same shard at the same arrival epoch replays the logged verdict."""
        self.service.register_revocation(_make_revocation(revoked_at=1000))
        first = self.service.gate_incoming_shard(
            shard_id="sh_x",
            player_id="P1",
            season_id="S2026_Q2",
            schema_version="v2",
            shard_updated_ts=1050,
            arrival_ts=1100,
        )
        second = self.service.gate_incoming_shard(
            shard_id="sh_x",
            player_id="P1",
            season_id="S2026_Q2",
            schema_version="v2",
            shard_updated_ts=1050,
            arrival_ts=1100,
        )
        self.assertEqual(first.decision, second.decision)
        self.assertEqual(first.gate_event_id, second.gate_event_id)
        self.assertEqual(len(self.service.list_gate_verdicts(player_id="P1")), 1)

    # ------------------------------------------------------------------
    # R6: boundary adjudication
    # ------------------------------------------------------------------
    def test_boundary_adjudication_release_recompose_and_sent_untouched(self) -> None:
        """Boundary splits locked lobbies (release) from waiting ones (in-place recompose)."""
        self.service.register_revocation(_make_revocation(revoked_at=1000, grace=100))
        # boundary_ts = 1100
        locked = self.service.issue_receipt(
            batch=_make_batch("L_LOCKED"), matched_ts=900, dispatch_lock_ts=1050, now_ts=900
        )
        waiting = self.service.issue_receipt(
            batch=_make_batch("L_WAIT"), matched_ts=900, dispatch_lock_ts=1500, now_ts=900
        )
        sent = self.service.issue_receipt(
            batch=_make_batch("L_SENT"), matched_ts=800, dispatch_lock_ts=900, now_ts=800
        )
        self.service.mark_receipt_sent(sent.receipt_id, sent_ts=850)

        def _recompose(receipt, revocation):
            return _make_batch(
                receipt.lobby_id,
                digest=revocation.replacement_schema_digest,
                version=revocation.replacement_schema_version,
            )

        report = self.service.adjudicate_pending_lobbies(
            revocation_id="rev_v2",
            adjudicated_ts=1200,
            recompose_fn=_recompose,
            recompose_dispatch_lock_ts=1600,
        )
        self.assertEqual(report.boundary_ts, 1100)
        self.assertEqual(report.pending_total, 2)
        self.assertEqual(report.released_as_is_count, 1)
        self.assertEqual(report.recomposed_in_place_count, 1)
        self.assertEqual(report.requeued_count, 0)

        by_lobby = {d.lobby_id: d for d in report.decisions}
        self.assertEqual(by_lobby["L_LOCKED"].disposition, BoundaryDisposition.RELEASE_AS_IS)
        self.assertEqual(
            by_lobby["L_WAIT"].disposition, BoundaryDisposition.RECOMPOSE_IN_PLACE
        )
        self.assertTrue(by_lobby["L_WAIT"].queue_preserved)

        # Released-as-is receipt stays pending on its original version for dispatch.
        locked_after = self.service.get_receipt(locked.receipt_id)
        self.assertEqual(locked_after.status, ReceiptStatus.PENDING)
        self.assertEqual(locked_after.boundary_disposition, BoundaryDisposition.RELEASE_AS_IS.value)
        self.assertEqual(locked_after.schema_digest, "dg_v2")

        # Recomposed lobby: old superseded, successor on replacement version, queue kept.
        wait_receipts = self.service.list_receipts(lobby_id="L_WAIT")
        self.assertEqual(len(wait_receipts), 2)
        old = self.service.get_receipt(waiting.receipt_id)
        self.assertEqual(old.status, ReceiptStatus.SUPERSEDED)
        successor = self.service.get_receipt(by_lobby["L_WAIT"].superseded_by)
        self.assertEqual(successor.status, ReceiptStatus.PENDING)
        self.assertEqual(successor.schema_digest, "dg_v21")
        self.assertEqual(successor.schema_version, "v2.1")
        self.assertEqual(successor.matched_ts, 900)
        self.assertEqual(successor.attempt_no, 2)

        # Sent receipt is never touched by adjudication.
        sent_after = self.service.get_receipt(sent.receipt_id)
        self.assertEqual(sent_after.status, ReceiptStatus.SENT)
        self.assertEqual(sent_after.schema_digest, "dg_v2")
        self.assertEqual(sent_after.boundary_disposition, "")

        # Re-running adjudication does not double-supersede.
        second = self.service.adjudicate_pending_lobbies(
            revocation_id="rev_v2",
            adjudicated_ts=1250,
            recompose_fn=_recompose,
        )
        self.assertEqual(second.pending_total, 1)  # only the released-as-is receipt remains
        self.assertEqual(second.released_as_is_count, 1)
        self.assertEqual(len(self.service.list_receipts(lobby_id="L_WAIT")), 2)

    def test_boundary_adjudication_requeue_without_replacement(self) -> None:
        """Without a replacement version, waiting lobbies fall back to re-queue."""
        self.service.register_revocation(
            _make_revocation(revoked_at=1000, grace=0, replacement_version="", replacement_digest="")
        )
        receipt = self.service.issue_receipt(
            batch=_make_batch("L_WAIT"), matched_ts=900, dispatch_lock_ts=1500, now_ts=900
        )
        report = self.service.adjudicate_pending_lobbies(
            revocation_id="rev_v2", adjudicated_ts=1200
        )
        self.assertEqual(report.requeued_count, 1)
        decision = report.decisions[0]
        self.assertEqual(decision.disposition, BoundaryDisposition.REQUEUE)
        self.assertFalse(decision.queue_preserved)
        stored = self.service.get_receipt(receipt.receipt_id)
        self.assertEqual(stored.status, ReceiptStatus.REQUEUED)

    def test_recompose_with_wrong_digest_rejected(self) -> None:
        """A recompute producing a non-replacement digest is refused as version mixing."""
        self.service.register_revocation(_make_revocation(revoked_at=1000, grace=0))
        self.service.issue_receipt(
            batch=_make_batch("L_WAIT"), matched_ts=900, dispatch_lock_ts=1500, now_ts=900
        )

        def _bad_recompose(receipt, revocation):
            return _make_batch(receipt.lobby_id, digest="dg_other", version="v9")

        with self.assertRaises(MixedFeatureVersionError):
            self.service.adjudicate_pending_lobbies(
                revocation_id="rev_v2",
                adjudicated_ts=1200,
                recompose_fn=_bad_recompose,
            )

    def test_revocation_registration_validates_and_is_idempotent(self) -> None:
        """Revocation registration validates payloads and replays identical ones."""
        rev = _make_revocation()
        self.service.register_revocation(rev)
        again = self.service.register_revocation(rev)
        self.assertEqual(again.boundary_ts, 1100)
        with self.assertRaises(ValueError):
            self.service.register_revocation(
                _make_revocation(revocation_id="rev_v2", revoked_at=2000)
            )
        with self.assertRaises(ValueError):
            _make_revocation(revocation_id="bad", replacement_digest="dg_v2").validate()
        with self.assertRaises(ValueError):
            _make_revocation(revocation_id="bad2", replacement_version="").validate()


class TestRevocationOrchestratorIntegration(unittest.TestCase):
    """Integration: lobby entry pipeline issues receipts and gates shards."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "rev.sqlite3"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_pipeline_issues_single_version_receipt(self) -> None:
        from game_match_features.cli import GameFeatureOrchestrator

        orch = GameFeatureOrchestrator(db_path=self.db_path)
        try:
            out = orch.run_demo()
            result = out["result"]
            receipt = result["match_receipt"]
            self.assertEqual(receipt["status"], "PENDING")
            self.assertEqual(receipt["schema_digest"], result["active_schema"]["schema_digest"])
            self.assertEqual(receipt["player_count"], 6)
            self.assertEqual(len(receipt["lineup"]), 6)
            self.assertTrue(
                all(v["decision"] == "ADOPTED" for v in result["shard_gate_verdicts"])
            )
        finally:
            orch.database.close()


if __name__ == "__main__":
    unittest.main()
