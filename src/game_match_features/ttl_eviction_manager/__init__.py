"""Public facade for the ttl_eviction_manager module."""

from .contracts import (
    EvictionSweepReport,
    ShardTtlRecord,
    TtlLifecycleState,
    TtlPolicy,
)
from .service import TtlEvictionManagerService

__all__ = [
    "EvictionSweepReport",
    "ShardTtlRecord",
    "TtlEvictionManagerService",
    "TtlLifecycleState",
    "TtlPolicy",
]
