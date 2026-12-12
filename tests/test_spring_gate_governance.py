"""Regression tests for the spring intake compaction block, publish/halt
adjudication with audit basis, interrupted-rollback recovery, and the
constant-CEC / large-pH-shift consistency guarantees."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from bonsai_akadama_rank import BonsaiRankPipeline
from bonsai_akadama_rank.http_api import BonsaiApiDispatcher
from bonsai_akadama_rank.release_governance import (
    DECISION_HALT,
    DECISION_PUBLISH,
    REASON_HALT_INSUFFICIENT_POOL,
    REASON_HALT_RANK_TURNOVER,
    REASON_PUBLISH_HEALTHY_POOL,
    ReleaseDecision,
    ReleaseGovernorService,
    ReleasePolicyConfig,
)
from bonsai_akadama_rank.soil_parity_suite import SoilParitySuiteService
from bonsai_akadama_rank.substrate_cand_slice import (
    REASON_COMPACTED_AIR_FLOOR,
    REASON_WET_SLAKING,
    SpeciesQuerySpec,
    SubstrateMixCandidate,
    SubstrateSliceService,
)


def _lot(
    sku: str,
    lot: int,
    *,
    air: float = 34.0,
    fines: float = 2.0,
    slaking: float = 0.0,
    ph: float = 6.2,
    cec: float = 17.0,
    granule: float = 3.2,
    shard: str = "nursery-a",
    relevance: float = 0.6,
) -> SubstrateMixCandidate:
    return SubstrateMixCandidate(
        species_group="black_pine",
        mix_sku=sku,
        lot_seq=lot,
        repot_day=20,
        granule_mm=granule,
        air_porosity_pct=air,
        water_retention_pct=38.0,
        substrate_ph=ph,
        cec_meq=cec,
        fines_dust_pct=fines,
        target_relevance=relevance,
        is_padding=False,
        source_shard=shard,
        wet_slaking_pct=slaking,
    )


class TestIntakeCompactionEntryGate(unittest.TestCase):
    """The under-fired powdering batch must be blocked at the mix entry."""

    def setUp(self) -> None:
        self.slicer = SubstrateSliceService(4)
        self.query = SpeciesQuerySpec(species_group="black_pine", cutoff_repot_day=60, top_k=5)

    def test_compacted_low_air_lot_rejected_with_reason(self) -> None:
        sliced = self.slicer.slice_candidates(
            [_lot("AKD-HARD", 1, air=35.0), _lot("AKD-MUD", 2, air=9.5)], self.query
        )
        self.assertEqual(sliced.compacted_lot_count, 1)
        reasons = {(r.canonical_key[1], r.reason) for r in sliced.rejected}
        self.assertIn(("AKD-MUD", REASON_COMPACTED_AIR_FLOOR), reasons)
        self.assertEqual([c.mix_sku for c in sliced.valid_records], ["AKD-HARD"])

    def test_wet_slaking_powdering_lot_rejected(self) -> None:
        sliced = self.slicer.slice_candidates(
            [_lot("AKD-GOOD", 1, slaking=2.0), _lot("AKD-POWDER", 2, air=30.0, slaking=48.0)],
            self.query,
        )
        self.assertEqual(sliced.compacted_lot_count, 1)
        self.assertTrue(any(r.reason == REASON_WET_SLAKING for r in sliced.rejected))

    def test_compaction_thresholds_follow_query(self) -> None:
        strict = SpeciesQuerySpec("black_pine", 60, min_air_porosity_pct=30.0)
        self.assertEqual(
            self.slicer.slice_candidates([_lot("A", 1, air=25.0)], strict).compacted_lot_count, 1
        )
        lenient = SpeciesQuerySpec("black_pine", 60, min_air_porosity_pct=10.0)
        out = self.slicer.slice_candidates([_lot("A", 1, air=25.0)], lenient)
        self.assertEqual(out.compacted_lot_count, 0)
        self.assertEqual(len(out.valid_records), 1)

    def test_wet_slaking_serialization_and_digest_stable(self) -> None:
        candidate = _lot("AKD-X", 1, slaking=37.5)
        rebuilt = SubstrateMixCandidate.from_dict(candidate.to_dict())
        self.assertEqual(rebuilt, candidate)
        self.assertEqual(
            SubstrateSliceService.compute_batch_digest([candidate]),
            SubstrateSliceService.compute_batch_digest([rebuilt]),
        )

    def test_merge_slices_aggregates_compaction_counts(self) -> None:
        chunks = [
            [_lot("A", 1, air=8.0), _lot("B", 2, air=34.0)],
            [_lot("C", 3, slaking=50.0), _lot("D", 4, air=36.0)],
        ]
        slices = [self.slicer.slice_candidates(chunk, self.query) for chunk in chunks]
        merged = self.slicer.merge_slices(slices, self.query)
        self.assertEqual(merged.compacted_lot_count, 2)
        self.assertEqual([c.mix_sku for c in merged.valid_records], ["B", "D"])


class TestReleaseGovernor(unittest.TestCase):
    """The system must adjudicate 发榜 vs 停更 with deterministic evidence."""

    def setUp(self) -> None:
        self.gov = ReleaseGovernorService(ReleasePolicyConfig())
        self.key = lambda sku, lot=1: ("black_pine", sku, lot)  # noqa: E731

    def _decide(self, **overrides):
        kwargs = dict(
            batch_key="b1", species_group="black_pine", top_k=5,
            admitted_count=8, proposed_top_keys=[self.key("AKD-A")],
        )
        kwargs.update(overrides)
        return self.gov.adjudicate(**kwargs)

    def test_healthy_pool_publishes_with_basis_digest(self) -> None:
        decision = self._decide()
        self.assertEqual(decision.decision, DECISION_PUBLISH)
        self.assertEqual(decision.reason_code, REASON_PUBLISH_HEALTHY_POOL)
        self.assertEqual(len(decision.basis_digest), 64)

    def test_empty_and_all_quarantined_pools_halt(self) -> None:
        empty = self._decide(admitted_count=0, proposed_top_keys=(), gate_status="EMPTY_BATCH")
        self.assertEqual(empty.decision, DECISION_HALT)
        self.assertEqual(empty.reason_code, "HALT_NO_ADMITTED_CANDIDATES")
        quarantined = self._decide(admitted_count=0, gate_status="ALL_SHARDS_QUARANTINED")
        self.assertEqual(quarantined.reason_code, "HALT_ALL_SHARDS_QUARANTINED")

    def test_too_few_surviving_candidates_halts_to_avoid_rank_jumps(self) -> None:
        decision = self._decide(
            admitted_count=2,
            proposed_top_keys=[self.key("HARD-1"), self.key("HARD-2")],
            intake_blocked_count=4,
        )
        self.assertEqual(decision.decision, DECISION_HALT)
        self.assertEqual(decision.reason_code, REASON_HALT_INSUFFICIENT_POOL)
        self.assertIn("2 healthy", decision.reason_detail)

    def test_partial_topk_pool_publishes_with_warning(self) -> None:
        decision = self._decide(
            admitted_count=4,
            proposed_top_keys=[self.key(f"A{i}", i) for i in range(4)],
        )
        self.assertEqual(decision.decision, DECISION_PUBLISH)
        self.assertEqual(decision.reason_code, "PUBLISH_PARTIAL_TOPK_POOL")
        self.assertTrue(any("partial Top-K" in warning for warning in decision.warnings))

    def test_thin_pool_high_turnover_halts(self) -> None:
        gov = ReleaseGovernorService(
            ReleasePolicyConfig(max_rank_turnover=0.5, thin_pool_margin=2)
        )
        decision = gov.adjudicate(
            "b", "black_pine", 5, admitted_count=5,
            proposed_top_keys=[self.key(f"NEW{i}", i) for i in range(5)],
            previous_published_top_keys=[self.key(f"OLD{i}", i) for i in range(5)],
        )
        self.assertEqual(decision.decision, DECISION_HALT)
        self.assertEqual(decision.reason_code, REASON_HALT_RANK_TURNOVER)
        self.assertAlmostEqual(decision.rank_turnover, 1.0)

    def test_deep_pool_turnover_does_not_halt(self) -> None:
        gov = ReleaseGovernorService(
            ReleasePolicyConfig(max_rank_turnover=0.1, thin_pool_margin=0)
        )
        decision = gov.adjudicate(
            "b", "black_pine", 5, admitted_count=12,
            proposed_top_keys=[self.key(f"NEW{i}", i) for i in range(5)],
            previous_published_top_keys=[self.key(f"OLD{i}", i) for i in range(5)],
        )
        self.assertEqual(decision.decision, DECISION_PUBLISH)

    def test_disabled_governance_defaults_to_publish(self) -> None:
        decision = ReleaseGovernorService(ReleasePolicyConfig(enabled=False)).adjudicate(
            "b", "black_pine", 5, admitted_count=0
        )
        self.assertEqual(decision.decision, DECISION_PUBLISH)
        self.assertEqual(decision.reason_code, "GOVERNANCE_DISABLED_PUBLISH")

    def test_basis_digest_is_timestamp_independent_and_roundtrips(self) -> None:
        first = self._decide(now_ms=1000)
        second = self._decide(now_ms=2000)
        self.assertEqual(first.basis_digest, second.basis_digest)
        self.assertEqual(
            ReleaseDecision.from_dict(first.to_dict()).basis_digest, first.basis_digest
        )


class TestPipelineSpringWorkflow(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "spring.sqlite3"
        self.mirror_path = Path(self._tmp.name) / "spring-mirror.json"
        self.pipeline = BonsaiRankPipeline(db_path=self.db_path, mirror_path=self.mirror_path)
        self.query = SpeciesQuerySpec("black_pine", cutoff_repot_day=60, top_k=5)

    def tearDown(self) -> None:
        self.pipeline.close()
        self._tmp.cleanup()

    @staticmethod
    def _bad_batch(healthy: int) -> list[SubstrateMixCandidate]:
        batch = [
            _lot(f"AKD-UNDERFIRED-{i}", 700 + i, air=9.0 + i * 0.9,
                 slaking=42.0 + i * 2.0, shard="nursery-underfired")
            for i in range(4)
        ]
        batch.extend(
            _lot(f"AKD-HARD-{i}", 800 + i, air=31.0 + (i % 6) * 1.4,
                 slaking=1.0 + (i % 3) * 0.7, shard=f"nursery-hard-{i % 3}")
            for i in range(healthy)
        )
        return batch

    def test_halt_does_not_advance_revision_or_weights_but_records_basis(self) -> None:
        result = self.pipeline.recommend_batch("spring-halt", self._bad_batch(2), self.query)
        self.assertEqual(result["publish_state"], DECISION_HALT)
        self.assertFalse(result["committed"])
        decision = result["release_decision"]
        self.assertEqual(decision["reason_code"], REASON_HALT_INSUFFICIENT_POOL)
        self.assertEqual(result["slice_summary"]["compacted_lot_count"], 4)
        snapshot = self.pipeline.ledger_snapshot()
        self.assertEqual(snapshot["current_revision"], 0)
        self.assertEqual(snapshot["current_epoch"], 0)
        self.assertAlmostEqual(snapshot["active_weights"]["w_cec"], 0.14)
        self.assertEqual(len(snapshot["release_decisions"]), 1)
        self.assertEqual(snapshot["release_decisions"][0]["decision"], DECISION_HALT)
        self.assertTrue(self.mirror_path.is_file())
        mirrored = json.loads(self.mirror_path.read_text(encoding="utf-8"))
        self.assertEqual(len(mirrored["release_decisions"]), 1)
        # The response board is the retained (empty) official board.
        self.assertEqual(result["ranking"]["total_candidates"], 0)

    def test_publish_commits_revision_and_links_audit_record(self) -> None:
        result = self.pipeline.recommend_batch("spring-publish", self._bad_batch(8), self.query)
        self.assertEqual(result["publish_state"], DECISION_PUBLISH)
        self.assertTrue(result["committed"])
        self.assertEqual(result["revision_id"], 1)
        decision = result["release_decision"]
        self.assertEqual(decision["decision"], DECISION_PUBLISH)
        self.assertEqual(decision["revision_id"], 1)
        self.assertEqual(len(result["ranking"]["top_k_items"]), 5)
        snapshot = self.pipeline.ledger_snapshot()
        self.assertEqual(snapshot["current_revision"], 1)
        self.assertEqual(snapshot["release_decisions"][0]["batch_key"], "spring-publish")

    def test_idempotent_replay_restores_tentative_fold_scores(self) -> None:
        data = [_lot(f"AKD-A{i}", 100 + i, air=30.0 + i) for i in range(6)]
        first = self.pipeline.recommend_batch("replay-key", data, self.query)
        receipt_top = {
            item["mix_sku"]: item["score_dec"] for item in first["ranking"]["top_k_items"]
        }
        replay = self.pipeline.recommend_batch("replay-key", data, self.query)
        self.assertTrue(replay["idempotent_replay"])
        second = self.pipeline.recommend_batch(
            "next-key", [_lot(f"AKD-B{i}", 200 + i, air=34.0 + i) for i in range(4)], self.query
        )
        self.assertEqual(second["revision_id"], 2)
        live = {
            item.mix_sku: item.score_dec
            for item in self.pipeline._merger.active_items_sorted("black_pine")  # noqa: SLF001
        }
        for sku, score_dec in receipt_top.items():
            self.assertEqual(live[sku], score_dec)

    def test_dry_run_release_is_side_effect_free(self) -> None:
        before = self.pipeline.health()
        result = self.pipeline.adjudicate_release("dry-key", self._bad_batch(2), self.query)
        self.assertEqual(result["decision"]["decision"], DECISION_HALT)
        after = self.pipeline.health()
        self.assertEqual(before["current_revision"], after["current_revision"])
        self.assertEqual(before["active_fold_items"], after["active_fold_items"])
        self.assertEqual(self.pipeline.ledger_snapshot()["release_decisions"], [])

    def test_rollback_journal_completes_and_recovery_reconciles_fences(self) -> None:
        self.pipeline.recommend_batch(
            "rev1", [_lot(f"A{i}", 100 + i, air=30 + i) for i in range(6)], self.query
        )
        self.pipeline.recommend_batch(
            "rev2", [_lot(f"B{i}", 200 + i, air=33 + i) for i in range(6)], self.query
        )
        rollback = self.pipeline.rollback_version(1)
        self.assertEqual(rollback["rolled_back_to"], 1)
        self.assertEqual(rollback["rollback_journal"]["status"], "COMPLETED")

        # Simulate interruption between the DB rollback commit and module resets.
        self.pipeline._db.rollback_to_revision(1)  # noqa: SLF001
        self.pipeline._norm.advance_revision(42)  # noqa: SLF001
        recovered = self.pipeline.recover_interrupted_rollback()
        self.assertTrue(recovered["interrupted_journal_found"])
        self.assertEqual(self.pipeline._norm.active_revision, 1)
        self.assertEqual(self.pipeline._merger.active_revision, 1)
        self.assertEqual(self.pipeline._accum.active_revision, 1)
        self.assertEqual(self.pipeline._gate.active_revision, 1)

    def test_restart_auto_recovers_pending_journal(self) -> None:
        self.pipeline.recommend_batch(
            "rev1", [_lot(f"A{i}", 100 + i, air=30 + i) for i in range(6)], self.query
        )
        self.pipeline._db.rollback_to_revision(1)  # noqa: SLF001  leave IN_PROGRESS
        self.pipeline.close()
        restarted = BonsaiRankPipeline(db_path=self.db_path, mirror_path=self.mirror_path)
        try:
            journal = restarted._db.get_rollback_journal()  # noqa: SLF001
            self.assertEqual(journal["status"], "COMPLETED")
            self.assertEqual(restarted.health()["current_revision"], 1)
            self.assertEqual(restarted._norm.active_revision, 1)  # noqa: SLF001
        finally:
            restarted.close()


class TestHttpReleaseAndRecoveryRoutes(unittest.TestCase):
    def setUp(self) -> None:
        self.pipeline = BonsaiRankPipeline(":memory:")
        self.dispatcher = BonsaiApiDispatcher(self.pipeline)
        self.query = {"species_group": "black_pine", "cutoff_repot_day": 60, "top_k": 5}

    def tearDown(self) -> None:
        self.pipeline.close()

    def test_release_dry_run_and_recover_routes(self) -> None:
        good = [_lot(f"G{i}", 10 + i, air=33 + i).to_dict() for i in range(6)]
        bad = _lot("BAD", 1, air=8.0, slaking=50.0).to_dict()
        status, payload = self.dispatcher.handle(
            "POST", "/api/v1/soil/release",
            json.dumps({"batch_key": "http-release", "query": self.query,
                         "candidates": [bad, *good]}).encode("utf-8"),
        )
        self.assertEqual(status, 200)
        self.assertEqual(payload["decision"]["decision"], DECISION_PUBLISH)

        halt_body = json.dumps({
            "batch_key": "http-halt", "query": self.query,
            "candidates": [bad, _lot("G1", 901, air=35.0).to_dict()],
        }).encode("utf-8")
        status, halt = self.dispatcher.handle("POST", "/api/v1/soil/release", halt_body)
        self.assertEqual(status, 200)
        self.assertEqual(halt["decision"]["decision"], DECISION_HALT)

        status, recovery = self.dispatcher.handle("POST", "/api/v1/soil/recover", b"{}")
        self.assertEqual(status, 200)
        self.assertTrue(recovery["recovered"])

        paths = {route["path"] for route in self.dispatcher.handle("GET", "/routes")[1]["routes"]}
        self.assertIn("/api/v1/soil/release", paths)
        self.assertIn("/api/v1/soil/recover", paths)

    def test_recommend_halt_over_http_is_200_with_basis(self) -> None:
        candidates = [
            _lot(f"BAD-{i}", 1 + i, air=9.0 + i, slaking=40.0).to_dict() for i in range(4)
        ]
        candidates += [_lot("HARD-1", 901, air=35.0).to_dict(), _lot("HARD-2", 902, air=36.0).to_dict()]
        status, payload = self.dispatcher.handle(
            "POST", "/api/v1/soil/recommend",
            json.dumps({"batch_key": "http-halt-commit", "query": self.query,
                         "candidates": candidates}).encode("utf-8"),
        )
        self.assertEqual(status, 200)
        self.assertEqual(payload["publish_state"], DECISION_HALT)
        self.assertTrue(payload["release_decision"]["basis_digest"])


class TestDegenerateConditionsAndThousandItemCaps(unittest.TestCase):
    def test_constant_cec_and_ph_shift_are_mode_invariant(self) -> None:
        report = SoilParitySuiteService().run_degenerate_condition_audit()
        self.assertTrue(report.all_consistent, msg=json.dumps(report.checks, indent=2))

    def test_thousand_item_workload_holds_latency_and_memory_caps(self) -> None:
        bench = SoilParitySuiteService().run_benchmark(total_items=1000, batch_count=12)
        self.assertLessEqual(bench.p95_batch_ms, 500.0)
        self.assertLessEqual(bench.peak_memory_kib, 65536.0)
        self.assertLess(bench.memory_per_item_bytes, 65536.0)


if __name__ == "__main__":
    unittest.main()
