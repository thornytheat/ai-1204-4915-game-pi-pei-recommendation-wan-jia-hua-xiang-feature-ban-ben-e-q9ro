"""Data contracts for player stat shard ingestion and season window validation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class SeasonWindowSpec:
    """Half-open season timestamp boundary specification [season_start, season_end)."""

    season_id: str
    season_start: int
    season_end: int

    def validate(self) -> None:
        if self.season_end <= self.season_start:
            raise ValueError(
                f"Invalid season window for {self.season_id}: "
                f"end ({self.season_end}) must exceed start ({self.season_start})"
            )


@dataclass(frozen=True)
class MatchRecord:
    """Single historical match entry attached to a player profile shard."""

    match_id: str
    match_ts: int
    win: int
    kda: float
    mmr_after: float

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> MatchRecord:
        return cls(
            match_id=str(payload["match_id"]),
            match_ts=int(payload["match_ts"]),
            win=int(payload["win"]),
            kda=float(payload["kda"]),
            mmr_after=float(payload["mmr_after"]),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "match_id": self.match_id,
            "match_ts": self.match_ts,
            "win": self.win,
            "kda": self.kda,
            "mmr_after": self.mmr_after,
        }


@dataclass(frozen=True)
class PlayerShardPayload:
    """Raw incoming player long/short-term stat shard before window filtering."""

    shard_id: str
    player_id: str
    season_id: str
    schema_version: str
    tier: str
    mode: str
    updated_ts: int
    ttl_seconds: int
    match_count: int
    recent_mmr_series: tuple[float, ...]
    matches: tuple[MatchRecord, ...]
    features: dict[str, float]

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> PlayerShardPayload:
        matches = tuple(MatchRecord.from_dict(m) for m in payload.get("matches", ()))
        mmr_series = tuple(float(v) for v in payload.get("recent_mmr_series", ()))
        features = {str(k): float(v) for k, v in payload.get("features", {}).items()}
        return cls(
            shard_id=str(payload["shard_id"]),
            player_id=str(payload["player_id"]),
            season_id=str(payload["season_id"]),
            schema_version=str(payload["schema_version"]),
            tier=str(payload["tier"]).upper(),
            mode=str(payload["mode"]).upper(),
            updated_ts=int(payload["updated_ts"]),
            ttl_seconds=int(payload["ttl_seconds"]),
            match_count=int(payload["match_count"]),
            recent_mmr_series=mmr_series,
            matches=matches,
            features=features,
        )


@dataclass(frozen=True)
class WindowFilterAudit:
    """Audit counts for matches dropped during season boundary and future-leak checks."""

    shard_id: str
    player_id: str
    season_id: str
    total_matches: int
    accepted_matches: int
    rejected_before_start: int
    rejected_at_or_after_end: int
    rejected_future_leak: int
    dropped_match_ids: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "shard_id": self.shard_id,
            "player_id": self.player_id,
            "season_id": self.season_id,
            "total_matches": self.total_matches,
            "accepted_matches": self.accepted_matches,
            "rejected_before_start": self.rejected_before_start,
            "rejected_at_or_after_end": self.rejected_at_or_after_end,
            "rejected_future_leak": self.rejected_future_leak,
            "dropped_match_ids": list(self.dropped_match_ids),
        }


@dataclass(frozen=True)
class ValidatedShard:
    """Sanitized player stat shard persisted after season and temporal guards."""

    shard_id: str
    player_id: str
    season_id: str
    schema_version: str
    tier: str
    mode: str
    updated_ts: int
    ttl_seconds: int
    match_count: int
    recent_mmr_series: tuple[float, ...]
    valid_matches: tuple[MatchRecord, ...]
    features: dict[str, float]
    rejected_future_count: int
    rejected_window_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "shard_id": self.shard_id,
            "player_id": self.player_id,
            "season_id": self.season_id,
            "schema_version": self.schema_version,
            "tier": self.tier,
            "mode": self.mode,
            "updated_ts": self.updated_ts,
            "ttl_seconds": self.ttl_seconds,
            "match_count": self.match_count,
            "recent_mmr_series": list(self.recent_mmr_series),
            "valid_matches": [m.to_dict() for m in self.valid_matches],
            "features": dict(self.features),
            "rejected_future_count": self.rejected_future_count,
            "rejected_window_count": self.rejected_window_count,
        }
