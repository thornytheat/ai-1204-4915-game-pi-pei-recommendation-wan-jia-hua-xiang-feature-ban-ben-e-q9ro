"""Data contracts for feature-version revocation, match feature receipts, and boundary adjudication."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class MixedFeatureVersionError(ValueError):
    """Raised when one receipt would mix feature packs from different schema versions."""


class SentReceiptImmutableError(RuntimeError):
    """Raised when attempting to mutate or supersede an already-sent match feature receipt."""


class ReceiptConflictError(RuntimeError):
    """Raised when a pending receipt identity is reused with different content."""


class ReceiptStatus(str, Enum):
    """Lifecycle states of a match feature receipt issued at the lobby matchmaking entry."""

    PENDING = "PENDING"  # 组局完成、回执已签发，邀请尚未发出
    SENT = "SENT"  # 回执已随邀请发出，自此不可变
    SUPERSEDED = "SUPERSEDED"  # 被原位重算的新回执取代，未发出即作废
    REQUEUED = "REQUEUED"  # 裁定重新排队，回执作废


class ShardGateDecision(str, Enum):
    """Adoption gate verdict for an incoming player stat shard."""

    ADOPTED = "ADOPTED"  # 采纳并入画像
    QUARANTINED_REVOKED_VERSION = "QUARANTINED_REVOKED_VERSION"  # 撤回期间到达的被撤回版本分片
    REJECTED_LATE_ARRIVAL = "REJECTED_LATE_ARRIVAL"  # 晚到分片，不得顶掉撤回后已采纳记录


class BoundaryDisposition(str, Enum):
    """Per-lobby adjudication outcome at the revocation effective boundary."""

    RELEASE_AS_IS = "RELEASE_AS_IS"  # 派发已锁定于生效边界前，有界放行原回执
    RECOMPOSE_IN_PLACE = "RECOMPOSE_IN_PLACE"  # 原位重算：保留队列位置，切换撤回后版本
    REQUEUE = "REQUEUE"  # 无替代版本可重算时的兜底：重新排队


@dataclass(frozen=True)
class FeatureVersionRevocation:
    """Registered revocation of one erroneous feature version with its replacement."""

    revocation_id: str
    season_id: str
    revoked_schema_version: str
    revoked_schema_digest: str
    replacement_schema_version: str
    replacement_schema_digest: str
    revoked_at: int
    dispatch_grace_seconds: int
    reason: str
    recorded_ts: int

    @property
    def boundary_ts(self) -> int:
        """Effective boundary epoch: revocation landing time plus dispatch grace."""
        return self.revoked_at + self.dispatch_grace_seconds

    @property
    def has_replacement(self) -> bool:
        return bool(self.replacement_schema_digest)

    def validate(self) -> None:
        if not self.revocation_id:
            raise ValueError("revocation_id must be non-empty")
        if not self.revoked_schema_version or not self.revoked_schema_digest:
            raise ValueError("revoked schema version and digest must be non-empty")
        if bool(self.replacement_schema_version) != bool(self.replacement_schema_digest):
            raise ValueError(
                "replacement schema version and digest must be both set or both empty"
            )
        if self.replacement_schema_digest and (
            self.replacement_schema_digest == self.revoked_schema_digest
        ):
            raise ValueError("replacement digest must differ from revoked digest")
        if self.revoked_at <= 0:
            raise ValueError("revoked_at must be a positive epoch")
        if self.dispatch_grace_seconds < 0:
            raise ValueError("dispatch_grace_seconds must be non-negative")

    def to_dict(self) -> dict[str, Any]:
        return {
            "revocation_id": self.revocation_id,
            "season_id": self.season_id,
            "revoked_schema_version": self.revoked_schema_version,
            "revoked_schema_digest": self.revoked_schema_digest,
            "replacement_schema_version": self.replacement_schema_version,
            "replacement_schema_digest": self.replacement_schema_digest,
            "revoked_at": self.revoked_at,
            "dispatch_grace_seconds": self.dispatch_grace_seconds,
            "boundary_ts": self.boundary_ts,
            "reason": self.reason,
            "recorded_ts": self.recorded_ts,
        }


@dataclass(frozen=True)
class LineupEntry:
    """One waiting player pinned to a lobby lineup at match time."""

    player_id: str
    tier: str
    mode: str

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> LineupEntry:
        return cls(
            player_id=str(payload["player_id"]),
            tier=str(payload["tier"]).upper(),
            mode=str(payload["mode"]).upper(),
        )

    def to_dict(self) -> dict[str, Any]:
        return {"player_id": self.player_id, "tier": self.tier, "mode": self.mode}


@dataclass(frozen=True)
class MatchFeatureReceipt:
    """Immutable match feature receipt handed out by the lobby matchmaking entry.

    One receipt is bound to exactly one feature version (schema_version + schema_digest);
    the feature_bundle_digest proves every composed pack was computed under that version.
    """

    receipt_id: str
    lobby_id: str
    season_id: str
    schema_version: str
    schema_digest: str
    feature_bundle_digest: str
    player_count: int
    lineup: tuple[LineupEntry, ...]
    status: ReceiptStatus
    matched_ts: int
    dispatch_lock_ts: int
    attempt_no: int
    supersedes_receipt_id: str
    boundary_disposition: str
    boundary_reason: str
    sent_ts: int | None
    created_ts: int
    updated_ts: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "lobby_id": self.lobby_id,
            "season_id": self.season_id,
            "schema_version": self.schema_version,
            "schema_digest": self.schema_digest,
            "feature_bundle_digest": self.feature_bundle_digest,
            "player_count": self.player_count,
            "lineup": [entry.to_dict() for entry in self.lineup],
            "status": self.status.value,
            "matched_ts": self.matched_ts,
            "dispatch_lock_ts": self.dispatch_lock_ts,
            "attempt_no": self.attempt_no,
            "supersedes_receipt_id": self.supersedes_receipt_id,
            "boundary_disposition": self.boundary_disposition,
            "boundary_reason": self.boundary_reason,
            "sent_ts": self.sent_ts,
            "created_ts": self.created_ts,
            "updated_ts": self.updated_ts,
        }


@dataclass(frozen=True)
class ShardGateVerdict:
    """Auditable adoption-gate verdict for one incoming player stat shard."""

    gate_event_id: str
    shard_id: str
    player_id: str
    season_id: str
    schema_version: str
    shard_updated_ts: int
    arrival_ts: int
    decision: ShardGateDecision
    reason: str
    revocation_id: str
    decided_ts: int

    @property
    def adopted(self) -> bool:
        return self.decision == ShardGateDecision.ADOPTED

    def to_dict(self) -> dict[str, Any]:
        return {
            "gate_event_id": self.gate_event_id,
            "shard_id": self.shard_id,
            "player_id": self.player_id,
            "season_id": self.season_id,
            "schema_version": self.schema_version,
            "shard_updated_ts": self.shard_updated_ts,
            "arrival_ts": self.arrival_ts,
            "decision": self.decision.value,
            "reason": self.reason,
            "revocation_id": self.revocation_id,
            "decided_ts": self.decided_ts,
        }


@dataclass(frozen=True)
class LobbyBoundaryDecision:
    """One lobby's adjudicated outcome at the revocation effective boundary."""

    lobby_id: str
    receipt_id: str
    disposition: BoundaryDisposition
    reason: str
    boundary_ts: int
    dispatch_lock_ts: int
    queue_preserved: bool
    superseded_by: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "lobby_id": self.lobby_id,
            "receipt_id": self.receipt_id,
            "disposition": self.disposition.value,
            "reason": self.reason,
            "boundary_ts": self.boundary_ts,
            "dispatch_lock_ts": self.dispatch_lock_ts,
            "queue_preserved": self.queue_preserved,
            "superseded_by": self.superseded_by,
        }


@dataclass(frozen=True)
class RevocationBoundaryReport:
    """System adjudication summary over all pre-revocation matched, unsent lobbies."""

    revocation_id: str
    season_id: str
    revoked_schema_digest: str
    replacement_schema_digest: str
    boundary_ts: int
    adjudicated_ts: int
    pending_total: int
    released_as_is_count: int
    recomposed_in_place_count: int
    requeued_count: int
    decisions: tuple[LobbyBoundaryDecision, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "revocation_id": self.revocation_id,
            "season_id": self.season_id,
            "revoked_schema_digest": self.revoked_schema_digest,
            "replacement_schema_digest": self.replacement_schema_digest,
            "boundary_ts": self.boundary_ts,
            "adjudicated_ts": self.adjudicated_ts,
            "pending_total": self.pending_total,
            "released_as_is_count": self.released_as_is_count,
            "recomposed_in_place_count": self.recomposed_in_place_count,
            "requeued_count": self.requeued_count,
            "decisions": [decision.to_dict() for decision in self.decisions],
        }
