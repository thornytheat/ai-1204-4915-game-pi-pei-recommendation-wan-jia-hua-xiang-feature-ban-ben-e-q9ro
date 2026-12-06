"""Data contracts for player stat shard TTL lifecycle and active eviction."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class TtlLifecycleState(str, Enum):
    """Finite state machine states for a player profile shard's TTL lifecycle."""

    ACTIVE = "ACTIVE"
    STALE_WARNING = "STALE_WARNING"
    EXPIRED = "EXPIRED"
    EVICTED = "EVICTED"
    TOMBSTONED = "TOMBSTONED"


@dataclass(frozen=True)
class TtlPolicy:
    """Configuration thresholds governing shard expiration and eviction."""

    default_ttl_seconds: int = 86400
    stale_warning_ratio: float = 0.75
    grace_period_seconds: int = 7200

    def validate(self) -> None:
        if self.default_ttl_seconds <= 0:
            raise ValueError("default_ttl_seconds must be positive")
        if not (0.1 <= self.stale_warning_ratio < 1.0):
            raise ValueError("stale_warning_ratio must lie in [0.1, 1.0)")
        if self.grace_period_seconds < 0:
            raise ValueError("grace_period_seconds must be non-negative")


@dataclass(frozen=True)
class ShardTtlRecord:
    """Persisted TTL state snapshot for a player stat shard."""

    shard_id: str
    player_id: str
    season_id: str
    state: TtlLifecycleState
    updated_ts: int
    expires_at: int
    grace_until: int
    last_transition_ts: int
    eviction_reason: str = ""

    @property
    def is_usable(self) -> bool:
        return self.state in {TtlLifecycleState.ACTIVE, TtlLifecycleState.STALE_WARNING}

    @property
    def requires_fallback(self) -> bool:
        return self.state in {
            TtlLifecycleState.EXPIRED,
            TtlLifecycleState.EVICTED,
            TtlLifecycleState.TOMBSTONED,
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "shard_id": self.shard_id,
            "player_id": self.player_id,
            "season_id": self.season_id,
            "state": self.state.value,
            "updated_ts": self.updated_ts,
            "expires_at": self.expires_at,
            "grace_until": self.grace_until,
            "last_transition_ts": self.last_transition_ts,
            "eviction_reason": self.eviction_reason,
            "is_usable": self.is_usable,
            "requires_fallback": self.requires_fallback,
        }


@dataclass(frozen=True)
class EvictionSweepReport:
    """Summary emitted after evaluating and sweeping shards at a target epoch."""

    as_of_ts: int
    evaluated_count: int
    active_count: int
    warning_count: int
    expired_count: int
    evicted_count: int
    tombstoned_count: int
    evicted_shard_ids: tuple[str, ...]
    records: tuple[ShardTtlRecord, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "as_of_ts": self.as_of_ts,
            "evaluated_count": self.evaluated_count,
            "active_count": self.active_count,
            "warning_count": self.warning_count,
            "expired_count": self.expired_count,
            "evicted_count": self.evicted_count,
            "tombstoned_count": self.tombstoned_count,
            "evicted_shard_ids": list(self.evicted_shard_ids),
            "records": [rec.to_dict() for rec in self.records],
        }
