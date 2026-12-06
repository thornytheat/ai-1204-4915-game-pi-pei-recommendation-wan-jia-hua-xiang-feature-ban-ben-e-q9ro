"""Padding-invariant lobby feature batch composer with schema-digest cache invalidation."""

from __future__ import annotations

import math
from typing import Sequence

from game_match_features.rating_ver_bridge.contracts import SeasonSchemaSpec

from .contracts import (
    BatchInvarianceCheck,
    ComposedPlayerFeaturePack,
    ComposerConfig,
    LobbyBatchResult,
    LobbyPlayerInput,
)


# Fixed per-feature scaling references (anchor, scale) so single-item and batched
# normalization never depend on batch-level statistics or padded sentinel slots.
FEATURE_SCALING_ANCHORS: dict[str, tuple[float, float]] = {
    "mmr_rating": (1500.0, 600.0),
    "win_rate_30": (0.50, 0.15),
    "win_rate_20": (0.50, 0.15),
    "kda_ratio": (3.00, 1.50),
    "damage_efficiency": (0.22, 0.08),
    "avg_damage_share": (0.22, 0.08),
    "objective_control": (0.55, 0.18),
    "objective_participation": (0.55, 0.18),
    "economy_cs_min": (6.50, 2.00),
    "lane_cs_per_min": (6.50, 2.00),
    "vision_index": (1.10, 0.50),
    "vision_score_per_min": (1.10, 0.50),
    "momentum_index": (0.50, 0.20),
    "recent_streak_score": (0.50, 0.20),
}


def _sigmoid(value: float) -> float:
    if value >= 0.0:
        z = math.exp(-value)
        return 1.0 / (1.0 + z)
    z = math.exp(value)
    return z / (1.0 + z)


class LobbyBatchComposer:
    """Composes matchmaking player feature packs with batch invariance and digest cache invalidation."""

    def __init__(self, config: ComposerConfig | None = None) -> None:
        self._config = config or ComposerConfig()
        self._config.validate()
        self._active_digest: str = ""
        self._cache_invalidations: int = 0
        self._profile_cache: dict[tuple[str, str], ComposedPlayerFeaturePack] = {}

    @property
    def active_digest(self) -> str:
        return self._active_digest

    @property
    def cache_invalidations(self) -> int:
        return self._cache_invalidations

    def sync_schema_digest(self, schema_digest: str) -> bool:
        """Invalidate cached player packs immediately when season schema digest changes."""
        if self._active_digest and self._active_digest != schema_digest:
            self._profile_cache.clear()
            self._active_digest = schema_digest
            self._cache_invalidations += 1
            return True
        self._active_digest = schema_digest
        return False

    def _extract_raw_vector(
        self,
        features: dict[str, float],
        active_schema: SeasonSchemaSpec,
    ) -> list[float]:
        vec: list[float] = []
        for idx in range(self._config.feature_dim):
            if idx < len(active_schema.feature_fields):
                fname = active_schema.feature_fields[idx]
                raw = float(features.get(fname, 0.0))
                anchor, scale = FEATURE_SCALING_ANCHORS.get(fname, (0.0, 1.0))
                norm = math.tanh((raw - anchor) / max(scale, 1e-6))
                vec.append(norm)
            else:
                vec.append(0.0)
        return vec

    def _run_masked_batch_scoring(
        self,
        raw_matrix: list[list[float]],
        valid_mask: list[int],
    ) -> tuple[list[tuple[float, ...]], list[float]]:
        """Score a dynamically padded batch with strict padding-mask isolation.

        Padded rows carry sentinel values (pad_value=-9999.0) and mask=0. Every
        per-row normalization, L2 energy stabilization, and linear projection
        operates strictly on masked valid slots so padded entries can never
        contaminate valid players' embeddings or matchmaking scores.
        """
        dim = self._config.feature_dim
        weights = self._config.score_weights
        out_vectors: list[tuple[float, ...]] = []
        out_scores: list[float] = []

        for row, is_valid in zip(raw_matrix, valid_mask):
            if is_valid == 0:
                out_vectors.append(tuple(0.0 for _ in range(dim)))
                out_scores.append(0.0)
                continue

            # Deterministic per-slot RMS stabilization (strictly row-local, padding-independent)
            sq_sum = 0.0
            for val in row:
                sq_sum += val * val
            rms = math.sqrt((sq_sum / dim) + 1e-12)
            norm_scale = 1.0 / max(rms, 0.35)

            stabilized = tuple(round(val * norm_scale, 10) for val in row)
            weighted_logit = 0.0
            for val, w in zip(stabilized, weights):
                weighted_logit += val * w

            # Matchmaking readiness score in (0, 1)
            score = round(_sigmoid(weighted_logit * 1.65), 10)
            out_vectors.append(stabilized)
            out_scores.append(score)

        return out_vectors, out_scores

    def compose_lobby(
        self,
        lobby_id: str,
        players: Sequence[LobbyPlayerInput],
        active_schema: SeasonSchemaSpec,
        pad_to_batch_size: int | None = None,
        use_cache: bool = True,
    ) -> LobbyBatchResult:
        """Compose feature packs for all eligible lobby players using masked padded batching."""
        self.sync_schema_digest(active_schema.schema_digest)

        eligible: list[LobbyPlayerInput] = []
        quarantined: list[str] = []
        fresh_count = 0
        fallback_count = 0

        for item in players:
            if item.source_kind == "OOD_QUARANTINED":
                quarantined.append(item.player_id)
                continue
            eligible.append(item)
            if item.source_kind == "FRESH":
                fresh_count += 1
            else:
                fallback_count += 1

        # Separate cache hits from players needing batch scoring
        to_compute_indices: list[int] = []
        cached_packs: dict[int, ComposedPlayerFeaturePack] = {}
        for idx, item in enumerate(eligible):
            cache_key = (item.player_id, active_schema.schema_digest)
            if use_cache and cache_key in self._profile_cache:
                prev = self._profile_cache[cache_key]
                if prev.source_kind == item.source_kind and prev.fallback_level == item.fallback_level:
                    cached_packs[idx] = ComposedPlayerFeaturePack(
                        player_id=prev.player_id,
                        tier=prev.tier,
                        mode=prev.mode,
                        source_kind=prev.source_kind,
                        fallback_level=prev.fallback_level,
                        diagnostic_status=prev.diagnostic_status,
                        schema_version=prev.schema_version,
                        schema_digest=prev.schema_digest,
                        normalized_vector=prev.normalized_vector,
                        matchmaking_score=prev.matchmaking_score,
                        cache_hit=True,
                    )
                    continue
            to_compute_indices.append(idx)

        raw_matrix: list[list[float]] = []
        valid_mask: list[int] = []
        for idx in to_compute_indices:
            item = eligible[idx]
            raw_matrix.append(self._extract_raw_vector(item.features, active_schema))
            valid_mask.append(1)

        target_batch = len(raw_matrix)
        if pad_to_batch_size is not None and pad_to_batch_size > target_batch:
            target_batch = min(pad_to_batch_size, self._config.max_batch_size)
        padded_slots = max(0, target_batch - len(raw_matrix))
        for _ in range(padded_slots):
            raw_matrix.append([self._config.pad_value] * self._config.feature_dim)
            valid_mask.append(0)

        scored_vectors, scored_values = self._run_masked_batch_scoring(raw_matrix, valid_mask)

        computed_packs: dict[int, ComposedPlayerFeaturePack] = {}
        for local_pos, orig_idx in enumerate(to_compute_indices):
            item = eligible[orig_idx]
            pack = ComposedPlayerFeaturePack(
                player_id=item.player_id,
                tier=item.tier,
                mode=item.mode,
                source_kind=item.source_kind,
                fallback_level=item.fallback_level,
                diagnostic_status=item.diagnostic_status,
                schema_version=active_schema.schema_version,
                schema_digest=active_schema.schema_digest,
                normalized_vector=scored_vectors[local_pos],
                matchmaking_score=scored_values[local_pos],
                cache_hit=False,
            )
            computed_packs[orig_idx] = pack
            if use_cache:
                self._profile_cache[(item.player_id, active_schema.schema_digest)] = pack

        final_packs = tuple(
            cached_packs[idx] if idx in cached_packs else computed_packs[idx]
            for idx in range(len(eligible))
        )

        return LobbyBatchResult(
            lobby_id=lobby_id,
            season_id=active_schema.season_id,
            schema_version=active_schema.schema_version,
            schema_digest=active_schema.schema_digest,
            requested_count=len(players),
            fresh_composed_count=fresh_count,
            fallback_composed_count=fallback_count,
            ood_quarantined_count=len(quarantined),
            padded_slot_count=padded_slots,
            effective_batch_size=len(raw_matrix),
            cache_invalidations=self._cache_invalidations,
            packs=final_packs,
            quarantined_players=tuple(quarantined),
        )

    def verify_batch_invariance(
        self,
        players: Sequence[LobbyPlayerInput],
        active_schema: SeasonSchemaSpec,
        padded_batch_size: int = 8,
        tolerance: float = 1e-12,
    ) -> list[BatchInvarianceCheck]:
        """Verify batch=1 vs padded batch=N output equality for every eligible player."""
        batched = self.compose_lobby(
            lobby_id="invariance_batched",
            players=players,
            active_schema=active_schema,
            pad_to_batch_size=padded_batch_size,
            use_cache=False,
        )
        batched_by_id = {pack.player_id: pack for pack in batched.packs}
        checks: list[BatchInvarianceCheck] = []

        for item in players:
            if item.source_kind == "OOD_QUARANTINED":
                continue
            single = self.compose_lobby(
                lobby_id=f"invariance_single_{item.player_id}",
                players=[item],
                active_schema=active_schema,
                pad_to_batch_size=1,
                use_cache=False,
            )
            single_pack = single.packs[0]
            batched_pack = batched_by_id[item.player_id]
            max_vec_diff = max(
                abs(a - b)
                for a, b in zip(single_pack.normalized_vector, batched_pack.normalized_vector)
            )
            score_diff = abs(single_pack.matchmaking_score - batched_pack.matchmaking_score)
            checks.append(
                BatchInvarianceCheck(
                    player_id=item.player_id,
                    padded_batch_size=batched.effective_batch_size,
                    max_vector_abs_diff=max_vec_diff,
                    score_abs_diff=score_diff,
                    is_invariant=(max_vec_diff <= tolerance and score_diff <= tolerance),
                )
            )
        return checks
