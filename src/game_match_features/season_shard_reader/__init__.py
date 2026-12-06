"""Public facade for the season_shard_reader module."""

from .contracts import (
    MatchRecord,
    PlayerShardPayload,
    SeasonWindowSpec,
    ValidatedShard,
    WindowFilterAudit,
)
from .service import SeasonShardReaderService

__all__ = [
    "MatchRecord",
    "PlayerShardPayload",
    "SeasonShardReaderService",
    "SeasonWindowSpec",
    "ValidatedShard",
    "WindowFilterAudit",
]
