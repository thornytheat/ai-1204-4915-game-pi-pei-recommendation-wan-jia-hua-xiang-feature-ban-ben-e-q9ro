"""Service layer for composing lobby matchmaking player feature packs."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from game_match_features.rating_ver_bridge.contracts import (
    MigratedFeatureSet,
    SeasonSchemaSpec,
)
from game_match_features.rating_ver_bridge.service import RatingVerBridgeService
from game_match_features.stale_stat_detector.contracts import (
    ShardHealthStatus,
    StatDiagnosticVerdict,
)
from game_match_features.tier_baseline_fallback.contracts import FallbackAssignment

from .batch_composer import LobbyBatchComposer
from .contracts import (
    BatchInvarianceCheck,
    ComposerConfig,
    LobbyBatchResult,
    LobbyPlayerInput,
)


class LobbyProfileComposerService:
    """Orchestrates cached, schema-digest-aware, batch-invariant lobby profile composition."""

    def __init__(
        self,
        config: ComposerConfig | None = None,
        rating_bridge: RatingVerBridgeService | None = None,
    ) -> None:
        self._composer = LobbyBatchComposer(config=config)
        self._rating_bridge = rating_bridge

    @staticmethod
    def assemble_player_inputs(
        requested_players: Sequence[Mapping[str, Any]],
        migrated_by_player: Mapping[str, MigratedFeatureSet],
        verdicts_by_player: Mapping[str, StatDiagnosticVerdict],
        fallbacks_by_player: Mapping[str, FallbackAssignment],
    ) -> list[LobbyPlayerInput]:
        """Assemble typed LobbyPlayerInput items from upstream migration, verdict, and fallback maps."""
        assembled: list[LobbyPlayerInput] = []
        for req in requested_players:
            pid = str(req["player_id"])
            tier = str(req["tier"]).upper()
            mode = str(req["mode"]).upper()
            verdict = verdicts_by_player.get(pid)
            migrated = migrated_by_player.get(pid)
            fallback = fallbacks_by_player.get(pid)

            if verdict is not None and verdict.quarantined:
                assembled.append(
                    LobbyPlayerInput(
                        player_id=pid,
                        tier=tier,
                        mode=mode,
                        source_kind="OOD_QUARANTINED",
                        features={},
                        diagnostic_status=verdict.status.value,
                        source_season_id=migrated.source_season_id if migrated else "",
                    )
                )
            elif fallback is not None:
                assembled.append(
                    LobbyPlayerInput(
                        player_id=pid,
                        tier=tier,
                        mode=mode,
                        source_kind="FALLBACK",
                        features=dict(fallback.features),
                        fallback_level=fallback.resolved_level.value,
                        diagnostic_status=(
                            verdict.status.value if verdict is not None else "COLD_START"
                        ),
                        source_season_id=migrated.source_season_id if migrated else "",
                    )
                )
            elif migrated is not None:
                assembled.append(
                    LobbyPlayerInput(
                        player_id=pid,
                        tier=tier,
                        mode=mode,
                        source_kind="FRESH",
                        features=dict(migrated.aligned_features),
                        fallback_level="",
                        diagnostic_status=(
                            verdict.status.value
                            if verdict is not None
                            else ShardHealthStatus.FRESH.value
                        ),
                        source_season_id=migrated.source_season_id,
                    )
                )
            else:
                raise KeyError(
                    f"Player {pid} has neither migrated features, fallback assignment, nor OOD quarantine"
                )
        return assembled

    def compose_lobby_batch(
        self,
        lobby_id: str,
        players: Sequence[LobbyPlayerInput],
        active_schema: SeasonSchemaSpec | None = None,
        pad_to_batch_size: int | None = None,
        use_cache: bool = True,
    ) -> LobbyBatchResult:
        """Compose lobby player feature packs against the active season schema."""
        schema = active_schema
        if schema is None:
            if self._rating_bridge is None:
                raise ValueError("Either active_schema or rating_bridge must be provided")
            schema = self._rating_bridge.get_active_schema()
        return self._composer.compose_lobby(
            lobby_id=lobby_id,
            players=players,
            active_schema=schema,
            pad_to_batch_size=pad_to_batch_size,
            use_cache=use_cache,
        )

    def check_batch_invariance(
        self,
        players: Sequence[LobbyPlayerInput],
        active_schema: SeasonSchemaSpec | None = None,
        padded_batch_size: int = 8,
        tolerance: float = 1e-12,
    ) -> list[BatchInvarianceCheck]:
        """Run batch=1 vs dynamically padded batch=N invariance verification."""
        schema = active_schema
        if schema is None:
            if self._rating_bridge is None:
                raise ValueError("Either active_schema or rating_bridge must be provided")
            schema = self._rating_bridge.get_active_schema()
        return self._composer.verify_batch_invariance(
            players=players,
            active_schema=schema,
            padded_batch_size=padded_batch_size,
            tolerance=tolerance,
        )

    def cache_status(self) -> dict[str, Any]:
        """Inspect composer cache digest and invalidation counter."""
        return {
            "active_digest": self._composer.active_digest,
            "cache_invalidations": self._composer.cache_invalidations,
        }
