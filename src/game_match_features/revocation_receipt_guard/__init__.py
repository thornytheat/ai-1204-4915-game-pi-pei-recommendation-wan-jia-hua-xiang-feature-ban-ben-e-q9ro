"""Public facade for the revocation_receipt_guard module."""

from .boundary_adjudicator import (
    compute_feature_bundle_digest,
    make_receipt_id,
    verify_single_feature_version,
)
from .contracts import (
    BoundaryDisposition,
    FeatureVersionRevocation,
    LineupEntry,
    LobbyBoundaryDecision,
    MatchFeatureReceipt,
    MixedFeatureVersionError,
    ReceiptConflictError,
    ReceiptStatus,
    RevocationBoundaryReport,
    SentReceiptImmutableError,
    ShardGateDecision,
    ShardGateVerdict,
)
from .service import RevocationReceiptGuardService

__all__ = [
    "BoundaryDisposition",
    "FeatureVersionRevocation",
    "LineupEntry",
    "LobbyBoundaryDecision",
    "MatchFeatureReceipt",
    "MixedFeatureVersionError",
    "ReceiptConflictError",
    "ReceiptStatus",
    "RevocationBoundaryReport",
    "RevocationReceiptGuardService",
    "SentReceiptImmutableError",
    "ShardGateDecision",
    "ShardGateVerdict",
    "compute_feature_bundle_digest",
    "make_receipt_id",
    "verify_single_feature_version",
]
