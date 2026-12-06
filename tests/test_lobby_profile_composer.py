"""Dedicated unit tests for lobby_profile_composer."""

from __future__ import annotations

import unittest

from game_match_features.lobby_profile_composer import (
    ComposerConfig,
    LobbyPlayerInput,
    LobbyProfileComposerService,
)
from game_match_features.rating_ver_bridge.contracts import SeasonSchemaSpec


def _make_schema(digest: str = "digest_v2_alpha") -> SeasonSchemaSpec:
    return SeasonSchemaSpec(
        season_id="S2026_Q2",
        schema_version="v2",
        revision=2,
        season_start=1775001600,
        season_end=1782864000,
        soft_reset_anchor_mmr=1500.0,
        carryover_weight=0.65,
        feature_fields=(
            "mmr_rating",
            "win_rate_30",
            "kda_ratio",
            "damage_efficiency",
            "objective_control",
            "economy_cs_min",
            "vision_index",
            "momentum_index",
        ),
        field_renames={},
        field_scales={},
        schema_digest=digest,
        is_active=True,
    )


def _sample_players() -> list[LobbyPlayerInput]:
    return [
        LobbyPlayerInput(
            player_id="P101",
            tier="DIAMOND",
            mode="RANKED_5V5",
            source_kind="FRESH",
            features={
                "mmr_rating": 2374.0,
                "win_rate_30": 0.58,
                "kda_ratio": 3.85,
                "damage_efficiency": 0.27,
                "objective_control": 0.64,
                "economy_cs_min": 7.8,
                "vision_index": 1.42,
                "momentum_index": 0.62,
            },
        ),
        LobbyPlayerInput(
            player_id="P102",
            tier="PLATINUM",
            mode="RANKED_5V5",
            source_kind="FALLBACK",
            fallback_level="TIER_MODE",
            features={
                "mmr_rating": 1920.0,
                "win_rate_30": 0.52,
                "kda_ratio": 3.15,
                "damage_efficiency": 0.23,
                "objective_control": 0.56,
                "economy_cs_min": 6.9,
                "vision_index": 1.18,
                "momentum_index": 0.50,
            },
        ),
        LobbyPlayerInput(
            player_id="P_OOD",
            tier="BRONZE",
            mode="RANKED_5V5",
            source_kind="OOD_QUARANTINED",
            features={},
            diagnostic_status="OOD_QUARANTINED",
        ),
    ]


class TestLobbyProfileComposer(unittest.TestCase):
    def setUp(self) -> None:
        self.service = LobbyProfileComposerService(ComposerConfig())
        self.schema = _make_schema("digest_v2_alpha")

    def test_batch_one_vs_padded_batch_invariance(self) -> None:
        """batch=1 and dynamically padded batch=6/batch=12 yield bitwise identical scores."""
        players = _sample_players()
        checks_6 = self.service.check_batch_invariance(players, self.schema, padded_batch_size=6)
        checks_12 = self.service.check_batch_invariance(players, self.schema, padded_batch_size=12)

        self.assertEqual(len(checks_6), 2)
        for chk in checks_6 + checks_12:
            self.assertTrue(chk.is_invariant)
            self.assertEqual(chk.max_vector_abs_diff, 0.0)
            self.assertEqual(chk.score_abs_diff, 0.0)

    def test_extreme_padding_sentinel_cannot_contaminate_valid_slots(self) -> None:
        """Huge negative sentinel pad_value=-1e9 does not perturb valid player embeddings."""
        svc_a = LobbyProfileComposerService(ComposerConfig(pad_value=-9999.0))
        svc_b = LobbyProfileComposerService(ComposerConfig(pad_value=-1e9))
        players = _sample_players()[:2]

        res_a = svc_a.compose_lobby_batch("L1", players, self.schema, pad_to_batch_size=8, use_cache=False)
        res_b = svc_b.compose_lobby_batch("L1", players, self.schema, pad_to_batch_size=8, use_cache=False)

        self.assertEqual(res_a.padded_slot_count, 6)
        for pa, pb in zip(res_a.packs, res_b.packs):
            self.assertEqual(pa.normalized_vector, pb.normalized_vector)
            self.assertEqual(pa.matchmaking_score, pb.matchmaking_score)

    def test_schema_digest_change_invalidates_composer_cache(self) -> None:
        """Active season schema digest change immediately clears stale profile cache."""
        players = _sample_players()[:2]
        first = self.service.compose_lobby_batch("L_C1", players, self.schema, use_cache=True)
        self.assertTrue(all(not p.cache_hit for p in first.packs))

        second = self.service.compose_lobby_batch("L_C2", players, self.schema, use_cache=True)
        self.assertTrue(all(p.cache_hit for p in second.packs))

        new_schema = _make_schema("digest_v2_beta")
        third = self.service.compose_lobby_batch("L_C3", players, new_schema, use_cache=True)
        self.assertTrue(all(not p.cache_hit for p in third.packs))
        self.assertEqual(third.cache_invalidations, 1)
        self.assertEqual(self.service.cache_status()["active_digest"], "digest_v2_beta")

    def test_shard_conservation_accounting_with_ood_quarantine(self) -> None:
        """Composed result separates fresh, fallback, and OOD quarantined counts cleanly."""
        result = self.service.compose_lobby_batch("L_CONS", _sample_players(), self.schema, pad_to_batch_size=6)
        self.assertEqual(result.requested_count, 3)
        self.assertEqual(result.fresh_composed_count, 1)
        self.assertEqual(result.fallback_composed_count, 1)
        self.assertEqual(result.ood_quarantined_count, 1)
        self.assertEqual(result.quarantined_players, ("P_OOD",))
        self.assertEqual(len(result.packs), 2)

    def test_empty_eligible_lobby_handled_safely(self) -> None:
        """Lobby where all players are OOD quarantined returns zero packs without errors."""
        only_ood = [_sample_players()[2]]
        result = self.service.compose_lobby_batch("L_EMPTY", only_ood, self.schema, pad_to_batch_size=4)
        self.assertEqual(result.requested_count, 1)
        self.assertEqual(result.ood_quarantined_count, 1)
        self.assertEqual(len(result.packs), 0)
        self.assertEqual(result.padded_slot_count, 4)

    def test_invalid_composer_config_rejected(self) -> None:
        """Mismatched score_weights length or non-positive feature_dim raises ValueError."""
        with self.assertRaises(ValueError):
            ComposerConfig(feature_dim=8, score_weights=(0.5, 0.5)).validate()
        with self.assertRaises(ValueError):
            ComposerConfig(feature_dim=0, score_weights=()).validate()


if __name__ == "__main__":
    unittest.main()
