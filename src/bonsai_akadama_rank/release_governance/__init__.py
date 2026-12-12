"""Publish/halt adjudication and audit-basis governance for the official board."""

from .contracts import (
    DECISION_HALT,
    DECISION_PUBLISH,
    REASON_GOVERNANCE_DISABLED,
    REASON_HALT_ALL_QUARANTINED,
    REASON_HALT_INSUFFICIENT_POOL,
    REASON_HALT_NO_ADMITTED,
    REASON_HALT_RANK_TURNOVER,
    REASON_PUBLISH_HEALTHY_POOL,
    REASON_PUBLISH_PARTIAL_TOPK,
    ReleaseDecision,
    ReleasePolicyConfig,
)
from .service import ReleaseGovernorService, build_basis_digest, compute_rank_turnover

# Descriptive aliases for callers that think of the adjudicator as a release gate.
ReleaseGateService = ReleaseGovernorService
PublicationGateService = ReleaseGovernorService

__all__ = [
    "DECISION_HALT",
    "DECISION_PUBLISH",
    "REASON_GOVERNANCE_DISABLED",
    "REASON_HALT_ALL_QUARANTINED",
    "REASON_HALT_INSUFFICIENT_POOL",
    "REASON_HALT_NO_ADMITTED",
    "REASON_HALT_RANK_TURNOVER",
    "REASON_PUBLISH_HEALTHY_POOL",
    "REASON_PUBLISH_PARTIAL_TOPK",
    "ReleaseDecision",
    "ReleaseGateService",
    "ReleaseGovernorService",
    "PublicationGateService",
    "ReleasePolicyConfig",
    "build_basis_digest",
    "compute_rank_turnover",
]
