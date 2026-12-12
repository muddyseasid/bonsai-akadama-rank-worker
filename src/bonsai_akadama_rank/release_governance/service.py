"""Deterministic publish/halt adjudicator for the spring repot leaderboard.

The governor sits after the intake compaction screen and the root-rot gate but
before the official ledger advancement. It resolves the operational trade-off
in the brief: compacted under-fired akadama is blocked at the mix entry, while a
healthy candidate pool that is too small (or too unstable) must not produce a
rank-jumping Top-K board. Every verdict carries a canonical ``basis_digest`` and
full evidence so the decision to 发榜 (PUBLISH) or 停更 (HALT) is auditable.
"""

from __future__ import annotations

import hashlib
import json
import time
from typing import Any, Mapping, Sequence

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
    CanonicalKey,
)


def canonical_key_list(keys: Sequence[CanonicalKey]) -> list[list[Any]]:
    """Serialize canonical keys as JSON-safe ordered lists."""
    return [[str(k[0]), str(k[1]), int(k[2])] for k in keys]


def compute_rank_turnover(
    new_top_keys: Sequence[CanonicalKey],
    previous_top_keys: Sequence[CanonicalKey],
) -> float:
    """Return the fraction of the new Top-K absent from the previous board."""
    if not previous_top_keys or not new_top_keys:
        return 0.0
    previous = set(previous_top_keys)
    changed = sum(1 for key in new_top_keys if key not in previous)
    return changed / float(len(new_top_keys))


def build_basis_digest(basis: Mapping[str, Any]) -> str:
    """Hash the canonical evidence basis so a verdict can be reproduced/verified."""
    blob = json.dumps(basis, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


class ReleaseGovernorService:
    """Pure, deterministic adjudicator deciding whether to publish or hold."""

    def __init__(self, config: ReleasePolicyConfig | None = None) -> None:
        self._config = config or ReleasePolicyConfig()

    @property
    def config(self) -> ReleasePolicyConfig:
        """Return the active policy thresholds."""
        return self._config

    def rank_turnover(
        self,
        proposed_top_keys: Sequence[CanonicalKey],
        previous_published_top_keys: Sequence[CanonicalKey],
    ) -> float:
        """Expose turnover computation for audits and tests."""
        return compute_rank_turnover(proposed_top_keys, previous_published_top_keys)

    def adjudicate(
        self,
        batch_key: str,
        species_group: str,
        top_k: int,
        *,
        admitted_count: int,
        intake_blocked_count: int = 0,
        gate_blocked_count: int = 0,
        active_fold_total: int | None = None,
        gate_status: str = "HEALTHY",
        proposed_top_keys: Sequence[CanonicalKey] = (),
        previous_published_top_keys: Sequence[CanonicalKey] = (),
        blocked_keys: Sequence[CanonicalKey] = (),
        blocked_reasons: Mapping[CanonicalKey, str] | None = None,
        warnings: Sequence[str] = (),
        extra_evidence: Mapping[str, Any] | None = None,
        now_ms: int | None = None,
    ) -> ReleaseDecision:
        """Evaluate one filtered batch and return the immutable verdict."""
        if not batch_key or not str(batch_key).strip():
            raise ValueError("batch_key must be non-empty")
        top_k = max(1, int(top_k))
        admitted = max(0, int(admitted_count))
        intake_blocked = max(0, int(intake_blocked_count))
        gate_blocked = max(0, int(gate_blocked_count))
        fold_total = admitted if active_fold_total is None else max(0, int(active_fold_total))
        proposed = tuple(proposed_top_keys)[:top_k]
        previous = tuple(previous_published_top_keys)[:top_k]
        blocked = tuple(blocked_keys)
        turnover = compute_rank_turnover(proposed, previous)
        ts_ms = int(time.time() * 1000) if now_ms is None else int(now_ms)
        policy = self._config

        evidence: dict[str, Any] = {
            "policy": policy.to_dict(),
            "gate_status": gate_status,
            "top_k": top_k,
            "admitted_count": admitted,
            "intake_blocked_count": intake_blocked,
            "gate_blocked_count": gate_blocked,
            "active_fold_total": fold_total,
            "rank_turnover": round(turnover, 9),
            "proposed_top_keys": canonical_key_list(proposed),
            "previous_published_top_keys": canonical_key_list(previous),
            "blocked_keys": canonical_key_list(blocked),
            "blocked_reasons": [
                {"key": canonical_key_list([key])[0], "reason": reason}
                for key, reason in sorted(
                    (blocked_reasons or {}).items(),
                    key=lambda item: item[0],
                )
            ],
        }
        if extra_evidence:
            evidence["extra"] = dict(extra_evidence)
        basis_digest = build_basis_digest(
            {
                "batch_key": batch_key,
                "species_group": species_group,
                **{k: v for k, v in evidence.items() if k != "policy"},
            }
        )

        warnings_out = tuple(warnings)

        if not policy.enabled:
            return ReleaseDecision(
                batch_key=batch_key,
                species_group=species_group,
                decision=DECISION_PUBLISH,
                reason_code=REASON_GOVERNANCE_DISABLED,
                reason_detail="release governance disabled by policy; defaulting to publish",
                top_k=top_k,
                admitted_count=admitted,
                intake_blocked_count=intake_blocked,
                gate_blocked_count=gate_blocked,
                active_fold_total=fold_total,
                rank_turnover=turnover,
                proposed_top_keys=proposed,
                previous_published_top_keys=previous,
                blocked_keys=blocked,
                warnings=warnings_out,
                evidence=evidence,
                basis_digest=basis_digest,
                decided_at_ms=ts_ms,
            )

        # 1) Every lot was removed by the intake/rot defenses.
        if admitted == 0 or gate_status == "ALL_SHARDS_QUARANTINED":
            reason = (
                REASON_HALT_ALL_QUARANTINED
                if gate_status == "ALL_SHARDS_QUARANTINED"
                else REASON_HALT_NO_ADMITTED
            )
            detail = (
                "all nursery shards were quarantined for compaction/root-rot risk; "
                "withholding the leaderboard update"
            )
            return self._halt(
                batch_key, species_group, top_k, admitted, intake_blocked, gate_blocked,
                fold_total, turnover, proposed, previous, blocked, warnings_out, evidence,
                basis_digest, ts_ms, reason, detail,
            )

        # 2) The surviving healthy pool is below the minimum stable candidate floor.
        if admitted < policy.min_healthy_candidates:
            return self._halt(
                batch_key, species_group, top_k, admitted, intake_blocked, gate_blocked,
                fold_total, turnover, proposed, previous, blocked, warnings_out, evidence,
                basis_digest, ts_ms,
                REASON_HALT_INSUFFICIENT_POOL,
                f"only {admitted} healthy candidate(s) remain after blocking "
                f"{intake_blocked + gate_blocked} compacted/quarantined lot(s); "
                f"minimum stable pool is {policy.min_healthy_candidates}; "
                "publishing would make Top-K ranks jump, so the official board is retained",
            )

        # 3) A thin pool with high turnover versus the last published board is unstable.
        thin_limit = top_k + policy.thin_pool_margin
        if (
            policy.stability_guard_enabled
            and previous
            and admitted <= thin_limit
            and turnover > policy.max_rank_turnover
        ):
            return self._halt(
                batch_key, species_group, top_k, admitted, intake_blocked, gate_blocked,
                fold_total, turnover, proposed, previous, blocked, warnings_out, evidence,
                basis_digest, ts_ms,
                REASON_HALT_RANK_TURNOVER,
                f"thin pool ({admitted} <= top_k+{policy.thin_pool_margin}={thin_limit}) "
                f"shows rank turnover {turnover:.3f} > {policy.max_rank_turnover:.3f}; "
                "holding the last published leaderboard pending a fuller lot",
            )

        # 4) Enough healthy candidates: publish (possibly a partial Top-K).
        warnings_list = list(warnings_out)
        if admitted < top_k:
            if not policy.publish_partial_topk:
                return self._halt(
                    batch_key, species_group, top_k, admitted, intake_blocked, gate_blocked,
                    fold_total, turnover, proposed, previous, blocked,
                    tuple(warnings_list), evidence, basis_digest, ts_ms,
                    REASON_HALT_INSUFFICIENT_POOL,
                    f"healthy pool {admitted} cannot fill top_k={top_k} and partial "
                    "publication is disabled by policy",
                )
            reason_code = REASON_PUBLISH_PARTIAL_TOPK
            warnings_list.append(
                f"partial Top-K: {admitted} healthy candidate(s) < requested top_k={top_k}"
            )
            detail = (
                f"{admitted} healthy candidates survive the compaction screen; "
                f"publishing a partial Top-K of {min(top_k, admitted)}"
            )
        else:
            reason_code = REASON_PUBLISH_HEALTHY_POOL
            detail = (
                f"{admitted} healthy candidates survive after blocking "
                f"{intake_blocked + gate_blocked} compacted/quarantined lot(s); "
                "leaderboard adjudicated for publication"
            )

        return ReleaseDecision(
            batch_key=batch_key,
            species_group=species_group,
            decision=DECISION_PUBLISH,
            reason_code=reason_code,
            reason_detail=detail,
            top_k=top_k,
            admitted_count=admitted,
            intake_blocked_count=intake_blocked,
            gate_blocked_count=gate_blocked,
            active_fold_total=fold_total,
            rank_turnover=turnover,
            proposed_top_keys=proposed,
            previous_published_top_keys=previous,
            blocked_keys=blocked,
            warnings=tuple(warnings_list),
            evidence=evidence,
            basis_digest=basis_digest,
            decided_at_ms=ts_ms,
        )

    # Backward-friendly alias for callers that prefer "assess" terminology.
    assess = adjudicate

    @staticmethod
    def _halt(
        batch_key: str,
        species_group: str,
        top_k: int,
        admitted: int,
        intake_blocked: int,
        gate_blocked: int,
        fold_total: int,
        turnover: float,
        proposed: tuple[CanonicalKey, ...],
        previous: tuple[CanonicalKey, ...],
        blocked: tuple[CanonicalKey, ...],
        warnings_out: tuple[str, ...],
        evidence: dict[str, Any],
        basis_digest: str,
        ts_ms: int,
        reason_code: str,
        detail: str,
    ) -> ReleaseDecision:
        return ReleaseDecision(
            batch_key=batch_key,
            species_group=species_group,
            decision=DECISION_HALT,
            reason_code=reason_code,
            reason_detail=detail,
            top_k=top_k,
            admitted_count=admitted,
            intake_blocked_count=intake_blocked,
            gate_blocked_count=gate_blocked,
            active_fold_total=fold_total,
            rank_turnover=turnover,
            proposed_top_keys=proposed,
            previous_published_top_keys=previous,
            blocked_keys=blocked,
            warnings=warnings_out,
            evidence=evidence,
            basis_digest=basis_digest,
            decided_at_ms=ts_ms,
        )
