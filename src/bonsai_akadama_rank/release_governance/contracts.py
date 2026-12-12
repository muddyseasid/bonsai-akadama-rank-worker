"""Typed contracts for the spring release publish/halt adjudication gate."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence

#: The system publishes the official Top-K leaderboard and advances weights.
DECISION_PUBLISH = "PUBLISH"
#: The system withholds the leaderboard update (停更) and keeps the last official board.
DECISION_HALT = "HALT"

# Stable, machine-readable reason codes recorded in the audit basis.
REASON_PUBLISH_HEALTHY_POOL = "PUBLISH_HEALTHY_POOL"
REASON_PUBLISH_PARTIAL_TOPK = "PUBLISH_PARTIAL_TOPK_POOL"
REASON_HALT_NO_ADMITTED = "HALT_NO_ADMITTED_CANDIDATES"
REASON_HALT_ALL_QUARANTINED = "HALT_ALL_SHARDS_QUARANTINED"
REASON_HALT_INSUFFICIENT_POOL = "HALT_INSUFFICIENT_HEALTHY_CANDIDATES"
REASON_HALT_RANK_TURNOVER = "HALT_RANK_TURNOVER_UNSTABLE"
REASON_GOVERNANCE_DISABLED = "GOVERNANCE_DISABLED_PUBLISH"

CanonicalKey = tuple[str, str, int]


@dataclass(frozen=True)
class ReleasePolicyConfig:
    """Thresholds governing when a filtered spring batch may be published."""

    enabled: bool = True
    #: Minimum number of healthy lots that must survive intake + rot gating.
    min_healthy_candidates: int = 3
    #: Allow publishing when the pool is smaller than top_k but above the floor.
    publish_partial_topk: bool = True
    #: Top-K turnover above this value in a thin pool forces a HALT.
    max_rank_turnover: float = 0.6
    #: A pool at or below ``top_k + thin_pool_margin`` is treated as thin.
    thin_pool_margin: int = 2
    #: Whether rank-turnover instability may ever force a HALT.
    stability_guard_enabled: bool = True

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any] | None) -> "ReleasePolicyConfig":
        """Build policy from ``config/defaults.json`` ``release_gate`` section."""
        raw = dict(raw or {})
        return cls(
            enabled=bool(raw.get("enabled", True)),
            min_healthy_candidates=max(1, int(raw.get("min_healthy_candidates", 3))),
            publish_partial_topk=bool(raw.get("publish_partial_topk", True)),
            max_rank_turnover=float(raw.get("max_rank_turnover", 0.6)),
            thin_pool_margin=max(0, int(raw.get("thin_pool_margin", 2))),
            stability_guard_enabled=bool(raw.get("stability_guard_enabled", True)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "min_healthy_candidates": self.min_healthy_candidates,
            "publish_partial_topk": self.publish_partial_topk,
            "max_rank_turnover": self.max_rank_turnover,
            "thin_pool_margin": self.thin_pool_margin,
            "stability_guard_enabled": self.stability_guard_enabled,
        }


@dataclass(frozen=True)
class ReleaseDecision:
    """Immutable adjudication verdict with the full evidence basis for audit."""

    batch_key: str
    species_group: str
    decision: str
    reason_code: str
    reason_detail: str
    top_k: int
    admitted_count: int
    intake_blocked_count: int
    gate_blocked_count: int
    active_fold_total: int
    rank_turnover: float
    proposed_top_keys: tuple[CanonicalKey, ...] = field(default_factory=tuple)
    previous_published_top_keys: tuple[CanonicalKey, ...] = field(default_factory=tuple)
    blocked_keys: tuple[CanonicalKey, ...] = field(default_factory=tuple)
    warnings: tuple[str, ...] = field(default_factory=tuple)
    evidence: dict[str, Any] = field(default_factory=dict)
    basis_digest: str = ""
    decided_at_ms: int = 0
    revision_id: int | None = None
    epoch: int | None = None
    decision_id: int | None = None

    def with_revision(self, revision_id: int | None, epoch: int | None) -> "ReleaseDecision":
        """Return a copy linked to the committed ledger revision."""
        return ReleaseDecision(
            batch_key=self.batch_key,
            species_group=self.species_group,
            decision=self.decision,
            reason_code=self.reason_code,
            reason_detail=self.reason_detail,
            top_k=self.top_k,
            admitted_count=self.admitted_count,
            intake_blocked_count=self.intake_blocked_count,
            gate_blocked_count=self.gate_blocked_count,
            active_fold_total=self.active_fold_total,
            rank_turnover=self.rank_turnover,
            proposed_top_keys=self.proposed_top_keys,
            previous_published_top_keys=self.previous_published_top_keys,
            blocked_keys=self.blocked_keys,
            warnings=self.warnings,
            evidence=dict(self.evidence),
            basis_digest=self.basis_digest,
            decided_at_ms=self.decided_at_ms,
            revision_id=revision_id,
            epoch=epoch,
            decision_id=self.decision_id,
        )

    def with_record_id(self, decision_id: int) -> "ReleaseDecision":
        """Return a copy carrying the persisted audit row id."""
        return ReleaseDecision(
            batch_key=self.batch_key,
            species_group=self.species_group,
            decision=self.decision,
            reason_code=self.reason_code,
            reason_detail=self.reason_detail,
            top_k=self.top_k,
            admitted_count=self.admitted_count,
            intake_blocked_count=self.intake_blocked_count,
            gate_blocked_count=self.gate_blocked_count,
            active_fold_total=self.active_fold_total,
            rank_turnover=self.rank_turnover,
            proposed_top_keys=self.proposed_top_keys,
            previous_published_top_keys=self.previous_published_top_keys,
            blocked_keys=self.blocked_keys,
            warnings=self.warnings,
            evidence=dict(self.evidence),
            basis_digest=self.basis_digest,
            decided_at_ms=self.decided_at_ms,
            revision_id=self.revision_id,
            epoch=self.epoch,
            decision_id=decision_id,
        )

    @staticmethod
    def _key_to_list(key: CanonicalKey) -> list[Any]:
        return [key[0], key[1], int(key[2])]

    def to_dict(self) -> dict[str, Any]:
        """JSON-safe serialization of the verdict and its audit basis."""
        return {
            "batch_key": self.batch_key,
            "species_group": self.species_group,
            "decision": self.decision,
            "published": self.decision == DECISION_PUBLISH,
            "reason_code": self.reason_code,
            "reason_detail": self.reason_detail,
            "top_k": self.top_k,
            "admitted_count": self.admitted_count,
            "intake_blocked_count": self.intake_blocked_count,
            "gate_blocked_count": self.gate_blocked_count,
            "active_fold_total": self.active_fold_total,
            "rank_turnover": round(float(self.rank_turnover), 9),
            "proposed_top_keys": [self._key_to_list(k) for k in self.proposed_top_keys],
            "previous_published_top_keys": [
                self._key_to_list(k) for k in self.previous_published_top_keys
            ],
            "blocked_keys": [self._key_to_list(k) for k in self.blocked_keys],
            "warnings": list(self.warnings),
            "evidence": dict(self.evidence),
            "basis_digest": self.basis_digest,
            "decided_at_ms": int(self.decided_at_ms),
            "revision_id": self.revision_id,
            "epoch": self.epoch,
            "decision_id": self.decision_id,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "ReleaseDecision":
        """Rebuild a decision from a persisted ``decision_json`` payload."""
        def _keys(value: Any) -> tuple[CanonicalKey, ...]:
            return tuple((str(k[0]), str(k[1]), int(k[2])) for k in (value or ()))

        return cls(
            batch_key=str(raw["batch_key"]),
            species_group=str(raw["species_group"]),
            decision=str(raw["decision"]),
            reason_code=str(raw["reason_code"]),
            reason_detail=str(raw.get("reason_detail", "")),
            top_k=int(raw.get("top_k", 0)),
            admitted_count=int(raw.get("admitted_count", 0)),
            intake_blocked_count=int(raw.get("intake_blocked_count", 0)),
            gate_blocked_count=int(raw.get("gate_blocked_count", 0)),
            active_fold_total=int(raw.get("active_fold_total", 0)),
            rank_turnover=float(raw.get("rank_turnover", 0.0)),
            proposed_top_keys=_keys(raw.get("proposed_top_keys")),
            previous_published_top_keys=_keys(raw.get("previous_published_top_keys")),
            blocked_keys=_keys(raw.get("blocked_keys")),
            warnings=tuple(str(w) for w in raw.get("warnings", ())),
            evidence=dict(raw.get("evidence", {})),
            basis_digest=str(raw.get("basis_digest", "")),
            decided_at_ms=int(raw.get("decided_at_ms", 0)),
            revision_id=raw.get("revision_id"),
            epoch=raw.get("epoch"),
            decision_id=raw.get("decision_id"),
        )
