"""Data contracts for lobby player feature composition and batch-invariance checks."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ComposerConfig:
    """Configuration governing vector dimensionality, padding sentinel, and scoring weights."""

    feature_dim: int = 8
    max_batch_size: int = 32
    pad_value: float = -9999.0
    score_weights: tuple[float, ...] = (0.34, 0.18, 0.16, 0.12, 0.08, 0.05, 0.04, 0.03)

    def validate(self) -> None:
        if self.feature_dim <= 0:
            raise ValueError("feature_dim must be positive")
        if len(self.score_weights) != self.feature_dim:
            raise ValueError(
                f"score_weights length ({len(self.score_weights)}) must equal feature_dim ({self.feature_dim})"
            )
        if self.max_batch_size < 1:
            raise ValueError("max_batch_size must be at least 1")


@dataclass(frozen=True)
class LobbyPlayerInput:
    """Resolved per-player input entering the lobby feature composer."""

    player_id: str
    tier: str
    mode: str
    source_kind: str  # "FRESH" | "FALLBACK" | "OOD_QUARANTINED"
    features: dict[str, float]
    fallback_level: str = ""
    diagnostic_status: str = "FRESH"
    source_season_id: str = ""


@dataclass(frozen=True)
class ComposedPlayerFeaturePack:
    """Final matchmaking feature vector and readiness score for one lobby player."""

    player_id: str
    tier: str
    mode: str
    source_kind: str
    fallback_level: str
    diagnostic_status: str
    schema_version: str
    schema_digest: str
    normalized_vector: tuple[float, ...]
    matchmaking_score: float
    cache_hit: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "player_id": self.player_id,
            "tier": self.tier,
            "mode": self.mode,
            "source_kind": self.source_kind,
            "fallback_level": self.fallback_level,
            "diagnostic_status": self.diagnostic_status,
            "schema_version": self.schema_version,
            "schema_digest": self.schema_digest,
            "normalized_vector": list(self.normalized_vector),
            "matchmaking_score": self.matchmaking_score,
            "cache_hit": self.cache_hit,
        }


@dataclass(frozen=True)
class LobbyBatchResult:
    """Composed lobby matchmaking feature batch with padding and conservation metadata."""

    lobby_id: str
    season_id: str
    schema_version: str
    schema_digest: str
    requested_count: int
    fresh_composed_count: int
    fallback_composed_count: int
    ood_quarantined_count: int
    padded_slot_count: int
    effective_batch_size: int
    cache_invalidations: int
    packs: tuple[ComposedPlayerFeaturePack, ...]
    quarantined_players: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "lobby_id": self.lobby_id,
            "season_id": self.season_id,
            "schema_version": self.schema_version,
            "schema_digest": self.schema_digest,
            "requested_count": self.requested_count,
            "fresh_composed_count": self.fresh_composed_count,
            "fallback_composed_count": self.fallback_composed_count,
            "ood_quarantined_count": self.ood_quarantined_count,
            "padded_slot_count": self.padded_slot_count,
            "effective_batch_size": self.effective_batch_size,
            "cache_invalidations": self.cache_invalidations,
            "packs": [pack.to_dict() for pack in self.packs],
            "quarantined_players": list(self.quarantined_players),
        }


@dataclass(frozen=True)
class BatchInvarianceCheck:
    """Verification report comparing batch=1 vs dynamically padded batch=N inference."""

    player_id: str
    padded_batch_size: int
    max_vector_abs_diff: float
    score_abs_diff: float
    is_invariant: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "player_id": self.player_id,
            "padded_batch_size": self.padded_batch_size,
            "max_vector_abs_diff": self.max_vector_abs_diff,
            "score_abs_diff": self.score_abs_diff,
            "is_invariant": self.is_invariant,
        }
