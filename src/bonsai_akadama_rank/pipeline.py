"""End-to-end orchestration pipeline unifying the bonsai ranking and governance subpackages."""

from __future__ import annotations

import hashlib
import json
import threading
from pathlib import Path
from typing import Any, Mapping, Sequence

from .aeration_ph_norm import AerationPhNormService, NormConfig
from .bonsai_ckpt_db import BonsaiCkptDbService
from .pot_shard_merge import PotShardMergeService, RankingWeights
from .release_governance import (
    DECISION_HALT,
    DECISION_PUBLISH,
    ReleaseDecision,
    ReleaseGovernorService,
    ReleasePolicyConfig,
)
from .root_rank_accum import CosineScheduleConfig, RootRankAccumService
from .rot_risk_gate import RotRiskConfig, RotRiskGateService
from .soil_parity_suite import SoilParitySuiteService
from .substrate_cand_slice import (
    REASON_COMPACTED_AIR_FLOOR,
    REASON_WET_SLAKING,
    SpeciesQuerySpec,
    SubstrateMixCandidate,
    SubstrateSliceService,
)

DEFAULT_SPECIES_LOGITS: dict[str, float] = {
    "black_pine": 4.2, "japanese_maple": 3.5, "shimpaku_juniper": 3.8,
    "satsuki_azalea": 3.1, "trident_maple": 3.3,
}

COMPACTION_REJECTION_REASONS = frozenset(
    {REASON_WET_SLAKING, REASON_COMPACTED_AIR_FLOOR}
)
FENCED_MODULES = ("aeration_ph_norm", "pot_shard_merge", "root_rank_accum", "rot_risk_gate")


def load_defaults(config_path: str | Path | None = None) -> dict[str, Any]:
    """Load default thresholds from config/defaults.json when present."""
    candidate = Path(config_path) if config_path is not None else Path(__file__).resolve().parents[2] / "config" / "defaults.json"
    return json.loads(candidate.read_text(encoding="utf-8")) if candidate.is_file() else {}


class BonsaiRankPipeline:
    """Coordinates intake, risk gating, standardization, Top-K ranking, and WAL ledger."""

    def __init__(
        self,
        db_path: str | Path = ":memory:",
        mirror_path: str | Path | None = None,
        config_path: str | Path | None = None,
    ) -> None:
        cfg = load_defaults(config_path)
        slice_cfg, norm_cfg = cfg.get("slice", {}), cfg.get("normalization", {})
        rank_cfg, grad_cfg, rot_cfg = cfg.get("ranking", {}), cfg.get("gradient", {}), cfg.get("rot_risk", {})
        release_cfg = cfg.get("release_gate", {})
        prec = int(rank_cfg.get("decimal_precision", 30))

        self._lock = threading.RLock()
        self._db = BonsaiCkptDbService(db_path=db_path, mirror_path=mirror_path, initial_weights=rank_cfg.get("initial_weights"))
        snap = self._db.snapshot()
        cur_rev = snap.current_revision

        shard_count = int(slice_cfg.get("default_shard_count", 4))
        self._slicer = SubstrateSliceService(shard_count)
        self._norm_config = NormConfig(float(norm_cfg.get("winsor_lower_quantile", 0.05)), float(norm_cfg.get("winsor_upper_quantile", 0.95)), str(norm_cfg.get("zero_variance_eps", "1e-12")), prec)
        self._norm = AerationPhNormService(self._norm_config, initial_revision=cur_rev)
        self._merger = PotShardMergeService(decimal_precision=prec, initial_revision=cur_rev)
        self._merger.reset_for_revision(cur_rev, self._db.retracted_key_set())
        self._accum = RootRankAccumService(
            initial_weights=RankingWeights.from_dict(snap.active_weights),
            config=CosineScheduleConfig(float(grad_cfg.get("base_lr", 0.06)), float(grad_cfg.get("min_lr", 0.005)), int(grad_cfg.get("cycle_steps", 16)), float(grad_cfg.get("max_grad_norm", 1.5)), float(grad_cfg.get("l2_reg", 0.001)), prec),
            initial_revision=cur_rev,
            initial_step=snap.active_step_index,
        )
        self._rot_config = RotRiskConfig(float(rot_cfg.get("max_compaction_drift", 0.35)), float(rot_cfg.get("min_air_porosity_pct", 14.0)), float(rot_cfg.get("quarantine_fines_ratio", 0.45)), float(rot_cfg.get("softmax_temperature", 1.0)), float(rot_cfg.get("quarantine_z_limit", 3.5)))
        self._gate = RotRiskGateService(self._rot_config, initial_revision=cur_rev)
        self._governor = ReleaseGovernorService(ReleasePolicyConfig.from_mapping(release_cfg))
        self._parity = SoilParitySuiteService()

        # Crash/interruption recovery: a file-backed ledger may carry an IN_PROGRESS
        # rollback journal from a process that died between the DB rollback commit
        # and the downstream fence resets. Reconcile all four modules at the head.
        self.recover_interrupted_rollback()

    @property
    def parity_suite(self) -> SoilParitySuiteService:
        return self._parity

    @property
    def release_governor(self) -> ReleaseGovernorService:
        """Return the publish/halt adjudicator for direct policy inspection."""
        return self._governor

    def health(self) -> dict[str, Any]:
        with self._lock:
            rev, epoch = self._db.get_head()
            journal = self._db.get_rollback_journal()
            return {
                "status": "ok",
                "service": "bonsai_akadama_rank",
                "current_revision": rev,
                "current_epoch": epoch,
                "active_fold_items": self._merger.active_item_count,
                "staged_gradient_items": self._accum.staged_count,
                "release_decision_count": len(self._db.list_release_decisions(limit=10000)),
                "pending_rollback_journal": bool(journal is not None and journal["status"] == "IN_PROGRESS"),
            }

    @staticmethod
    def _compose_payload_digest(batch_digest: str, query: SpeciesQuerySpec, logits: Mapping[str, float]) -> str:
        blob = {"batch_digest": batch_digest, "query": query.to_dict(), "logits": {k: float(logits[k]) for k in sorted(logits.keys())}}
        return hashlib.sha256(json.dumps(blob, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

    def _resolve_logits(
        self,
        query: SpeciesQuerySpec,
        species_logits: Mapping[str, float] | None,
    ) -> dict[str, float]:
        """Merge caller logits with the canonical nursery urgency defaults."""
        logits = dict(DEFAULT_SPECIES_LOGITS if species_logits is None else species_logits)
        if query.species_group not in logits and query.species_group != "*":
            logits[query.species_group] = 3.5
        return logits

    def _previous_published_top_keys(self) -> tuple[tuple[str, str, int], ...]:
        """Load the Top-K keys of the most recent PUBLISH adjudication."""
        record = self._db.latest_release_decision(DECISION_PUBLISH)
        if record is None:
            return ()
        decision = ReleaseDecision.from_dict(json.loads(record.decision_json))
        return decision.proposed_top_keys

    @staticmethod
    def _compaction_evidence(sliced: Any, verdict: Any) -> tuple[
        tuple[tuple[str, str, int], ...], dict[tuple[str, str, int], str]
    ]:
        """Collect blocked canonical keys and reasons from intake + rot gate."""
        blocked: dict[tuple[str, str, int], str] = {}
        for rejected in sliced.rejected:
            if rejected.reason in COMPACTION_REJECTION_REASONS:
                blocked[rejected.canonical_key] = rejected.reason
        quarantine_reason_by_shard = {
            report.source_shard: report.quarantine_reason
            for report in verdict.shard_reports
            if report.is_quarantined
        }
        if quarantine_reason_by_shard:
            for cand in sliced.valid_records:
                reason = quarantine_reason_by_shard.get(cand.source_shard)
                if reason is not None:
                    blocked.setdefault(cand.canonical_key, f"shard_quarantined:{reason}")
        return tuple(blocked.keys()), blocked

    def _adjudicate_live(
        self,
        *,
        batch_key: str,
        query: SpeciesQuerySpec,
        sliced: Any,
        verdict: Any,
        ranking: Any,
    ) -> ReleaseDecision:
        """Run the governance verdict over the live processing outputs."""
        blocked_keys, blocked_reasons = self._compaction_evidence(sliced, verdict)
        return self._governor.adjudicate(
            batch_key=batch_key,
            species_group=query.species_group,
            top_k=query.top_k,
            admitted_count=len(verdict.admitted_candidates),
            intake_blocked_count=int(sliced.compacted_lot_count),
            gate_blocked_count=int(verdict.blocked_lot_count),
            active_fold_total=int(ranking.total_candidates),
            gate_status=verdict.gate_status,
            proposed_top_keys=tuple(it.canonical_key for it in ranking.top_k_items),
            previous_published_top_keys=self._previous_published_top_keys(),
            blocked_keys=blocked_keys,
            blocked_reasons=blocked_reasons,
            extra_evidence={
                "slice": {
                    "valid_count": len(sliced.valid_records),
                    "masked_padding_count": sliced.masked_padding_count,
                    "future_cutoff_count": sliced.future_cutoff_count,
                    "non_finite_count": sliced.non_finite_count,
                    "fines_or_sieve_count": sliced.fines_or_sieve_count,
                    "batch_digest": sliced.batch_digest,
                },
                "quarantined_shards": list(verdict.quarantined_shards),
                "drift_index": round(float(verdict.drift_index), 9),
            },
        )

    def recommend_batch(
        self,
        batch_key: str,
        candidates: Sequence[SubstrateMixCandidate],
        query: SpeciesQuerySpec,
        species_logits: Mapping[str, float] | None = None,
        expected_revision: int | None = None,
        expected_epoch: int | None = None,
    ) -> dict[str, Any]:
        """Ingest, gate, standardize, rank, adjudicate publish/halt, and commit WAL receipt."""
        if not batch_key or not batch_key.strip():
            raise ValueError("batch_key must be non-empty")
        with self._lock:
            cur_rev, cur_epoch = self._db.get_head()
            exp_rev = cur_rev if expected_revision is None else int(expected_revision)
            exp_epoch = cur_epoch if expected_epoch is None else int(expected_epoch)
            logits = self._resolve_logits(query, species_logits)

            sliced = self._slicer.slice_candidates(candidates, query)
            payload_digest = self._compose_payload_digest(sliced.batch_digest, query, logits)
            prev_weights, prev_step = self._accum.weights, self._accum.step_index

            verdict = self._gate.evaluate_batch(sliced.valid_records, logits, revision=cur_rev)
            norm_report = self._norm.normalize_species_batch(query.species_group, verdict.admitted_candidates, revision=cur_rev)
            scored = self._merger.score_vectors(norm_report.vectors, prev_weights, verdict.species_weights, revision=cur_rev)
            retracted = self._db.retracted_key_set()
            eligible = tuple(it for it in scored if it.canonical_key not in retracted)

            # Capture the official fold and board before tentative mutation so a
            # HALT / failed commit / idempotent replay can restore exact state.
            prior_ranking = self._merger.rank_top_k(query.species_group, query.top_k, revision=cur_rev)
            batch_keys = tuple(it.canonical_key for it in eligible)
            prior_fold = {key: self._merger.peek_active_item(key) for key in batch_keys}

            self._merger.fold_items(eligible, revision=cur_rev, retracted_keys=retracted)
            ranking = self._merger.rank_top_k(query.species_group, query.top_k, revision=cur_rev)

            self._accum.stage_micro_batch(eligible, revision=cur_rev)
            update = self._accum.commit_accumulated_step(revision=cur_rev)

            decision = self._adjudicate_live(
                batch_key=batch_key, query=query, sliced=sliced, verdict=verdict, ranking=ranking,
            )

            result_payload: dict[str, Any] = {
                "batch_key": batch_key,
                "species_group": query.species_group,
                "ranking": ranking.to_dict(),
                "rot_gate": verdict.to_dict(),
                "weight_update": update.to_dict(),
                "release_decision": decision.to_dict(),
                "slice_summary": {
                    "valid_count": len(sliced.valid_records),
                    "masked_padding_count": sliced.masked_padding_count,
                    "future_cutoff_count": sliced.future_cutoff_count,
                    "non_finite_count": sliced.non_finite_count,
                    "fines_or_sieve_count": sliced.fines_or_sieve_count,
                    "compacted_lot_count": sliced.compacted_lot_count,
                    "batch_digest": sliced.batch_digest,
                },
            }

            if decision.decision == DECISION_HALT:
                # 停更: restore the official weights and fold, persist the basis only.
                self._accum.rollback_to_revision(cur_rev, prev_weights, prev_step)
                self._merger.restore_items(prior_fold, revision=cur_rev)
                decision = decision.with_revision(cur_rev, cur_epoch)
                record = self._db.record_release_decision(
                    batch_key=batch_key,
                    species_group=query.species_group,
                    decision=decision.decision,
                    reason_code=decision.reason_code,
                    basis_digest=decision.basis_digest,
                    decision_dict=decision.to_dict(),
                    revision_id=cur_rev,
                    epoch=cur_epoch,
                    decided_at_ms=decision.decided_at_ms,
                )
                decision = decision.with_record_id(record.decision_id)
                result_payload["ranking"] = prior_ranking.to_dict()
                result_payload["release_decision"] = decision.to_dict()
                result_payload.update(
                    {
                        "revision_id": cur_rev,
                        "epoch": cur_epoch,
                        "idempotent_replay": False,
                        "committed": False,
                        "publish_state": DECISION_HALT,
                    }
                )
                return result_payload

            try:
                outcome = self._db.commit_revision(
                    batch_key, payload_digest, query.species_group, len(sliced.valid_records),
                    update.weights_after.to_dict(), update.step_index, ranking.ranking_digest,
                    result_payload, exp_rev, exp_epoch,
                )
            except Exception:
                self._accum.rollback_to_revision(cur_rev, prev_weights, prev_step)
                self._merger.restore_items(prior_fold, revision=cur_rev)
                raise

            if outcome.idempotent_replay:
                self._accum.rollback_to_revision(cur_rev, prev_weights, prev_step)
                self._merger.restore_items(prior_fold, revision=cur_rev)
                replayed = json.loads(outcome.receipt.result_json)
                replayed.update({"revision_id": outcome.revision_id, "epoch": outcome.epoch, "idempotent_replay": True})
                return replayed

            for svc in (self._norm, self._merger, self._accum, self._gate):
                svc.advance_revision(outcome.revision_id)

            decision = decision.with_revision(outcome.revision_id, outcome.epoch)
            record = self._db.record_release_decision(
                batch_key=batch_key,
                species_group=query.species_group,
                decision=decision.decision,
                reason_code=decision.reason_code,
                basis_digest=decision.basis_digest,
                decision_dict=decision.to_dict(),
                revision_id=outcome.revision_id,
                epoch=outcome.epoch,
                decided_at_ms=decision.decided_at_ms,
            )
            decision = decision.with_record_id(record.decision_id)
            result_payload["release_decision"] = decision.to_dict()
            result_payload.update(
                {
                    "revision_id": outcome.revision_id,
                    "epoch": outcome.epoch,
                    "idempotent_replay": False,
                    "committed": True,
                    "publish_state": DECISION_PUBLISH,
                }
            )
            return result_payload

    def adjudicate_release(
        self,
        batch_key: str,
        candidates: Sequence[SubstrateMixCandidate],
        query: SpeciesQuerySpec,
        species_logits: Mapping[str, float] | None = None,
    ) -> dict[str, Any]:
        """Dry-run the entry screen + gate + ranking + publish/halt verdict.

        Uses isolated transient standardization/merge/gate services so the
        official fold, weights, drift baseline, and ledger are untouched.
        """
        if not batch_key or not batch_key.strip():
            raise ValueError("batch_key must be non-empty")
        with self._lock:
            logits = self._resolve_logits(query, species_logits)
            sliced = self._slicer.slice_candidates(candidates, query)

            dry_gate = RotRiskGateService(self._rot_config, initial_revision=0)
            dry_norm = AerationPhNormService(self._norm_config, initial_revision=0)
            dry_merger = PotShardMergeService(
                decimal_precision=self._norm_config.decimal_precision, initial_revision=0
            )

            verdict = dry_gate.evaluate_batch(sliced.valid_records, logits, revision=0)
            norm_report = dry_norm.normalize_species_batch(
                query.species_group, verdict.admitted_candidates, revision=0
            )
            weights = self._accum.weights
            scored = dry_merger.score_vectors(
                norm_report.vectors, weights, verdict.species_weights, revision=0
            )
            dry_merger.fold_items(scored, revision=0)
            ranking = dry_merger.rank_top_k(query.species_group, query.top_k, revision=0)

            blocked_keys, blocked_reasons = self._compaction_evidence(sliced, verdict)
            decision = self._governor.adjudicate(
                batch_key=batch_key,
                species_group=query.species_group,
                top_k=query.top_k,
                admitted_count=len(verdict.admitted_candidates),
                intake_blocked_count=int(sliced.compacted_lot_count),
                gate_blocked_count=int(verdict.blocked_lot_count),
                active_fold_total=int(ranking.total_candidates),
                gate_status=verdict.gate_status,
                proposed_top_keys=tuple(it.canonical_key for it in ranking.top_k_items),
                previous_published_top_keys=self._previous_published_top_keys(),
                blocked_keys=blocked_keys,
                blocked_reasons=blocked_reasons,
                extra_evidence={
                    "dry_run": True,
                    "weights_used": weights.to_dict(),
                    "quarantined_shards": list(verdict.quarantined_shards),
                },
            )
            return {
                "batch_key": batch_key,
                "decision": decision.to_dict(),
                "ranking": ranking.to_dict(),
                "rot_gate": verdict.to_dict(),
                "slice_summary": {
                    "valid_count": len(sliced.valid_records),
                    "compacted_lot_count": sliced.compacted_lot_count,
                    "rejected": [
                        {"canonical_key": list(item.canonical_key), "reason": item.reason}
                        for item in sliced.rejected
                    ],
                    "batch_digest": sliced.batch_digest,
                },
                "weights_used": weights.to_dict(),
            }

    # Terminology aliases for callers that prefer adjudicate/evaluate naming.
    adjudicate = adjudicate_release
    evaluate_release = adjudicate_release

    def retract_mix(self, species_group: str, mix_sku: str, lot_seq: int, reason: str = "kiln_lot_recalled", top_k: int = 5) -> dict[str, Any]:
        with self._lock:
            cur_rev, cur_epoch = self._db.get_head()
            record = self._db.record_retraction(species_group, mix_sku, lot_seq, reason)
            fold_snap = self._merger.retract_mix(record.canonical_key(), revision=cur_rev)
            self._accum.remove_staged_key(record.canonical_key())
            updated = self._merger.rank_top_k(species_group, top_k, revision=cur_rev)
            return {
                "retraction": record.to_dict(), "revision_id": cur_rev, "epoch": cur_epoch,
                "active_fold_count": fold_snap.active_count, "updated_ranking": updated.to_dict(),
            }

    def _resync_downstream(
        self,
        target_revision: int,
        restored_weights: RankingWeights | None = None,
        restored_step_index: int | None = None,
    ) -> None:
        """Atomically fence and reset all four downstream modules at a ledger head."""
        if restored_weights is None or restored_step_index is None:
            snap = self._db.snapshot()
            restored_weights = RankingWeights.from_dict(snap.active_weights)
            restored_step_index = int(snap.active_step_index)
        self._norm.reset_for_revision(int(target_revision))
        self._merger.reset_for_revision(int(target_revision), self._db.retracted_key_set())
        self._accum.rollback_to_revision(
            int(target_revision), restored_weights, int(restored_step_index)
        )
        self._gate.fence_and_reset(int(target_revision))

    def rollback_version(self, target_revision: int) -> dict[str, Any]:
        """Roll back ledger to target_revision and atomically fence four downstream modules."""
        with self._lock:
            restored, new_epoch = self._db.rollback_to_revision(int(target_revision))
            restored_w = RankingWeights.from_dict(json.loads(restored.weights_json))
            self._resync_downstream(restored.revision_id, restored_w, restored.step_index)
            journal = self._db.complete_rollback_journal()
            return {
                "rolled_back_to": restored.revision_id,
                "new_epoch": new_epoch,
                "restored_step_index": restored.step_index,
                "restored_weights": restored_w.to_dict(),
                "fenced_modules": list(FENCED_MODULES),
                "rollback_journal": journal,
            }

    def recover_interrupted_rollback(self) -> dict[str, Any]:
        """Recover from an interrupted rollback by reconciling modules to ledger head.

        The SQLite rollback itself is atomic; the interruption window is the
        orchestration phase between the ledger commit and the four downstream
        fence resets (or a process restart with an IN_PROGRESS journal marker).
        """
        with self._lock:
            head_rev, head_epoch = self._db.get_head()
            journal = self._db.get_rollback_journal()
            interrupted = bool(journal is not None and journal["status"] == "IN_PROGRESS")
            snap = self._db.snapshot()
            restored_w = RankingWeights.from_dict(snap.active_weights)
            self._resync_downstream(head_rev, restored_w, snap.active_step_index)
            completed_journal = self._db.complete_rollback_journal() if interrupted else journal
            return {
                "recovered": True,
                "interrupted_journal_found": interrupted,
                "current_revision": head_rev,
                "current_epoch": head_epoch,
                "restored_step_index": snap.active_step_index,
                "restored_weights": restored_w.to_dict(),
                "fenced_modules": list(FENCED_MODULES),
                "rollback_journal": completed_journal,
            }

    def ledger_snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self._db.snapshot().to_dict()

    def run_parity_audit(
        self,
        candidates: Sequence[SubstrateMixCandidate] | None = None,
        query: SpeciesQuerySpec | None = None,
        species_logits: Mapping[str, float] | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            weights = self._accum.weights
        return self._parity.run_six_mode_parity(candidates, query, species_logits, weights).to_dict()

    def close(self) -> None:
        with self._lock:
            self._db.close()
