"""Command-line interface for demo, benchmark, fault-replay, and HTTP serving."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any, Sequence

from .http_api import BonsaiHttpServer
from .pipeline import BonsaiRankPipeline, load_defaults
from .soil_parity_suite import SoilParitySuiteService
from .substrate_cand_slice import SpeciesQuerySpec, SubstrateMixCandidate


def build_parser() -> argparse.ArgumentParser:
    """Construct top-level CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="bonsai_akadama_rank",
        description="Bonsai akadama substrate-mix Top-K ranking and micro-batch gradient engine",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    demo_cmd = sub.add_parser(
        "demo",
        help="Run end-to-end recommendation, retraction, parity audit, and rollback walkthrough",
    )
    demo_cmd.add_argument("--species", default="black_pine", help="Target bonsai species group")
    demo_cmd.add_argument("--top-k", type=int, default=4, help="Number of top mixes to return")

    bench_cmd = sub.add_parser(
        "bench",
        help="Run O(N) bounded-memory tracemalloc and latency benchmark",
    )
    bench_cmd.add_argument("--items", type=int, default=400, help="Total candidate mixes")
    bench_cmd.add_argument("--batches", type=int, default=8, help="Number of micro-batches")

    sub.add_parser(
        "fault-replay",
        help="Replay six-mode parity, retraction, idempotency, conflict, and rollback fencing",
    )

    gate_cmd = sub.add_parser(
        "gate",
        help="Run the intake compaction block plus publish/halt adjudication and recovery drill",
    )
    gate_cmd.add_argument("--bench-items", type=int, default=1000, help="Workload size for the latency/memory cap check")
    gate_cmd.add_argument("--bench-batches", type=int, default=12, help="Micro-batch count for the cap check")

    recover_cmd = sub.add_parser(
        "recover",
        help="Recover an interrupted rollback and reconcile the four downstream modules",
    )
    recover_cmd.add_argument(
        "--db-path",
        default=os.environ.get("BONSAI_DB_PATH", ":memory:"),
        help="SQLite ledger file path or :memory:",
    )
    recover_cmd.add_argument(
        "--mirror-path",
        default=os.environ.get("BONSAI_MIRROR_PATH"),
        help="Optional atomic JSON mirror output path",
    )

    serve_cmd = sub.add_parser(
        "serve",
        help="Start the stdlib HTTP JSON API server",
    )
    serve_cmd.add_argument("--host", default="127.0.0.1", help="Bind host address")
    serve_cmd.add_argument("--port", type=int, default=8000, help="Bind port number")
    serve_cmd.add_argument(
        "--db-path",
        default=os.environ.get("BONSAI_DB_PATH", ":memory:"),
        help="SQLite ledger file path or :memory:",
    )
    serve_cmd.add_argument(
        "--mirror-path",
        default=os.environ.get("BONSAI_MIRROR_PATH"),
        help="Optional atomic JSON mirror output path",
    )
    return parser


def run_demo(species: str = "black_pine", top_k: int = 4) -> dict[str, Any]:
    """Execute a deterministic end-to-end demonstration over a temporary WAL ledger."""
    with tempfile.TemporaryDirectory() as tmpdir:
        db_file = Path(tmpdir) / "demo_bonsai.sqlite3"
        mirror_file = Path(tmpdir) / "demo_mirror.json"
        pipeline = BonsaiRankPipeline(db_path=db_file, mirror_path=mirror_file)
        try:
            dataset = pipeline.parity_suite.build_sample_dataset(species, count=12)
            query = SpeciesQuerySpec(
                species_group=species,
                cutoff_repot_day=60,
                top_k=max(1, int(top_k)),
            )
            batch1 = pipeline.recommend_batch("demo-spring-01", dataset[:6], query)
            batch2 = pipeline.recommend_batch("demo-spring-02", dataset[6:], query)

            top_sku = batch2["ranking"]["top_k_items"][0]
            retraction = pipeline.retract_mix(
                species_group=top_sku["species_group"],
                mix_sku=top_sku["mix_sku"],
                lot_seq=top_sku["lot_seq"],
                reason="demo_kiln_lot_recall",
                top_k=query.top_k,
            )
            parity = pipeline.run_parity_audit(candidates=dataset, query=query)
            rollback = pipeline.rollback_version(1)
            ledger = pipeline.ledger_snapshot()
            return {
                "command": "demo",
                "species_group": species,
                "batch1_revision": batch1["revision_id"],
                "batch2_revision": batch2["revision_id"],
                "retracted_sku": top_sku["mix_sku"],
                "parity_all_modes_match": parity["all_modes_match"],
                "rollback": rollback,
                "final_ledger_head": {
                    "current_revision": ledger["current_revision"],
                    "current_epoch": ledger["current_epoch"],
                    "journal_mode": ledger["journal_mode"],
                },
                "mirror_written": mirror_file.is_file(),
                "retraction_active_fold_count": retraction["active_fold_count"],
            }
        finally:
            pipeline.close()


def run_bench(items: int = 400, batches: int = 8) -> dict[str, Any]:
    """Run bounded-memory benchmark and return JSON-serializable metrics."""
    suite = SoilParitySuiteService()
    report = suite.run_benchmark(total_items=items, batch_count=batches)
    return {"command": "bench", **report.to_dict()}


def run_fault_replay() -> dict[str, Any]:
    """Execute six-mode parity and rollback fault-replay suite."""
    suite = SoilParitySuiteService()
    report = suite.run_fault_replay()
    return {"command": "fault-replay", **report.to_dict()}


def _spring_batch_candidates(
    bad_count: int = 4,
    healthy_count: int = 8,
) -> list[SubstrateMixCandidate]:
    """Build a spring batch mixing under-fired powdering lots and hard akadama."""
    candidates: list[SubstrateMixCandidate] = []
    for i in range(bad_count):
        candidates.append(
            SubstrateMixCandidate(
                species_group="black_pine",
                mix_sku=f"AKD-UNDERFIRED-{i:02d}",
                lot_seq=700 + i,
                repot_day=20,
                granule_mm=3.4,
                air_porosity_pct=round(9.0 + i * 0.9, 3),
                water_retention_pct=46.0,
                substrate_ph=5.9,
                cec_meq=16.5,
                fines_dust_pct=3.5,
                target_relevance=0.35,
                source_shard="nursery-underfired",
                wet_slaking_pct=round(42.0 + i * 2.0, 2),
            )
        )
    for i in range(healthy_count):
        candidates.append(
            SubstrateMixCandidate(
                species_group="black_pine",
                mix_sku=f"AKD-HARD-{i:02d}",
                lot_seq=800 + i,
                repot_day=20 + (i % 10),
                granule_mm=round(2.6 + (i % 4) * 0.5, 2),
                air_porosity_pct=round(31.0 + (i % 6) * 1.4, 3),
                water_retention_pct=round(34.0 + (i % 5) * 1.6, 3),
                substrate_ph=round(6.0 + (i % 4) * 0.12, 3),
                cec_meq=17.0,
                fines_dust_pct=round(1.2 + (i % 3) * 0.6, 2),
                target_relevance=round(0.55 + (i % 5) * 0.08, 3),
                source_shard=f"nursery-hard-{i % 3}",
                wet_slaking_pct=round(1.0 + (i % 3) * 0.7, 2),
            )
        )
    return candidates


def run_gate_drill(bench_items: int = 1000, bench_batches: int = 12) -> dict[str, Any]:
    """End-to-end narrative drill: entry block, publish/halt verdict, recovery, caps."""
    checks: dict[str, bool] = {}
    details: dict[str, Any] = {}
    caps = load_defaults().get("bench_caps", {})
    max_p95 = float(caps.get("max_p95_batch_ms", 500.0))
    max_peak_kib = float(caps.get("max_peak_memory_kib", 65536.0))
    max_mem_item = float(caps.get("max_memory_per_item_bytes", 65536.0))

    with tempfile.TemporaryDirectory() as tmpdir:
        db_file = Path(tmpdir) / "spring_gate.sqlite3"
        mirror_file = Path(tmpdir) / "spring_gate_mirror.json"
        pipeline = BonsaiRankPipeline(db_path=db_file, mirror_path=mirror_file)
        try:
            query = SpeciesQuerySpec(species_group="black_pine", cutoff_repot_day=60, top_k=5)

            # --- Scenario A: bad batch leaves only two healthy candidates -> 停更 ---
            halt_candidates = _spring_batch_candidates(bad_count=4, healthy_count=2)
            halt_res = pipeline.recommend_batch("spring-gate-halt", halt_candidates, query)
            halt_dec = halt_res["release_decision"]
            ledger_after_halt = pipeline.ledger_snapshot()
            halt_ok = (
                halt_res["publish_state"] == "HALT"
                and halt_dec["decision"] == "HALT"
                and halt_dec["reason_code"] == "HALT_INSUFFICIENT_HEALTHY_CANDIDATES"
                and halt_res["slice_summary"]["compacted_lot_count"] == 4
                and halt_dec["intake_blocked_count"] == 4
                and bool(halt_dec["basis_digest"])
                and ledger_after_halt["current_revision"] == 0
                and ledger_after_halt["current_epoch"] == 0
                and len(ledger_after_halt["release_decisions"]) == 1
                and ledger_after_halt["active_weights"]["w_cec"] == 0.14
            )
            checks["intake_blocks_compacted_lots_and_halts"] = bool(halt_ok)
            details["halt"] = {
                "decision": halt_dec["decision"],
                "reason_code": halt_dec["reason_code"],
                "basis_digest": halt_dec["basis_digest"],
                "compacted_lot_count": halt_res["slice_summary"]["compacted_lot_count"],
                "ledger_head": [
                    ledger_after_halt["current_revision"],
                    ledger_after_halt["current_epoch"],
                ],
            }

            # --- Scenario B: enough healthy hard akadama -> 发榜 and commit ---
            publish_candidates = _spring_batch_candidates(bad_count=4, healthy_count=8)
            pub_res = pipeline.recommend_batch("spring-gate-publish", publish_candidates, query)
            pub_dec = pub_res["release_decision"]
            ledger_after_pub = pipeline.ledger_snapshot()
            pub_ok = (
                pub_res["publish_state"] == "PUBLISH"
                and pub_dec["decision"] == "PUBLISH"
                and pub_dec["reason_code"] in (
                    "PUBLISH_HEALTHY_POOL", "PUBLISH_PARTIAL_TOPK_POOL"
                )
                and pub_res["revision_id"] == 1
                and ledger_after_pub["current_revision"] == 1
                and len(ledger_after_pub["release_decisions"]) == 2
                and len(pub_res["ranking"]["top_k_items"]) == 5
            )
            checks["enough_healthy_pool_publishes_with_basis"] = bool(pub_ok)
            details["publish"] = {
                "decision": pub_dec["decision"],
                "reason_code": pub_dec["reason_code"],
                "basis_digest": pub_dec["basis_digest"],
                "revision_id": pub_res["revision_id"],
                "top_skus": [it["mix_sku"] for it in pub_res["ranking"]["top_k_items"]],
            }

            # --- Scenario C: second committed batch, then interrupted rollback recovery ---
            second = _spring_batch_candidates(bad_count=0, healthy_count=6)
            second = [
                SubstrateMixCandidate(
                    species_group="black_pine",
                    mix_sku=f"AKD-SPRING2-{i:02d}", lot_seq=900 + i, repot_day=25,
                    granule_mm=3.2, air_porosity_pct=33.0 + i, water_retention_pct=37.0,
                    substrate_ph=6.2, cec_meq=17.0, fines_dust_pct=2.0,
                    target_relevance=0.6, source_shard=f"nursery-hard-{i % 3}",
                )
                for i in range(6)
            ]
            second_res = pipeline.recommend_batch("spring-gate-second", second, query)
            assert second_res["publish_state"] == "PUBLISH"
            db_rollback, new_epoch = pipeline._db.rollback_to_revision(1)  # noqa: SLF001
            # Simulate the orchestration reset being interrupted (stale fence left behind).
            pipeline._norm.advance_revision(99)  # noqa: SLF001
            recovery = pipeline.recover_interrupted_rollback()
            rec_ok = (
                recovery["interrupted_journal_found"] is True
                and recovery["current_revision"] == 1
                and recovery["current_epoch"] == new_epoch
                and recovery["rollback_journal"]["status"] == "COMPLETED"
                and pipeline._norm.active_revision == 1
                and pipeline._merger.active_revision == 1
                and pipeline._accum.active_revision == 1
                and pipeline._gate.active_revision == 1
                and abs(pipeline._accum.weights.w_air
                        - ledger_after_pub["active_weights"]["w_air"]) < 1e-12
            )
            checks["interrupted_rollback_recovers_in_process"] = bool(rec_ok)
            details["recovery"] = recovery

            # --- Scenario D: process restart with a pending IN_PROGRESS journal ---
            pipeline._db.rollback_to_revision(1)  # noqa: SLF001  (leave journal pending)
            pipeline.close()
            restarted = BonsaiRankPipeline(db_path=db_file, mirror_path=mirror_file)
            try:
                journal = restarted._db.get_rollback_journal()  # noqa: SLF001
                restart_ledger = restarted.ledger_snapshot()
                restart_ok = (
                    journal is not None and journal["status"] == "COMPLETED"
                    and restart_ledger["current_revision"] == 1
                    and restart_ledger["current_epoch"] >= new_epoch + 1
                    and restarted._norm.active_revision == 1
                    and len(restart_ledger["release_decisions"]) == 3
                    and mirror_file.is_file()
                )
                checks["restart_recovers_pending_rollback_journal"] = bool(restart_ok)
                details["restart"] = {
                    "journal": journal,
                    "ledger_head": [
                        restart_ledger["current_revision"],
                        restart_ledger["current_epoch"],
                    ],
                    "release_decision_count": len(restart_ledger["release_decisions"]),
                    "mirror_written": mirror_file.is_file(),
                }
            finally:
                restarted.close()

            # --- Degenerate channels: constant CEC + global pH shift parity ---
            suite = pipeline.parity_suite
            base_data = suite.build_sample_dataset("black_pine", count=12, seed=1525)
            parity_q = SpeciesQuerySpec(species_group="black_pine", cutoff_repot_day=60, top_k=5)
            parity_logits = {"black_pine": 4.2, "japanese_maple": 3.1, "satsuki_azalea": 2.7}

            def _shifted(ph_off: float = 0.0, cec_const: float | None = None) -> tuple[SubstrateMixCandidate, ...]:
                out = []
                for c in base_data:
                    raw = c.to_dict()
                    raw["substrate_ph"] = c.substrate_ph + ph_off
                    if cec_const is not None:
                        raw["cec_meq"] = cec_const
                    out.append(SubstrateMixCandidate.from_dict(raw))
                return tuple(out)

            base_report = suite.run_six_mode_parity(
                candidates=base_data, query=parity_q, species_logits=parity_logits
            )
            ph_shift_report = suite.run_six_mode_parity(
                candidates=_shifted(ph_off=1_000_000_000.0), query=parity_q, species_logits=parity_logits
            )
            cec_report = suite.run_six_mode_parity(
                candidates=_shifted(cec_const=17.0), query=parity_q, species_logits=parity_logits
            )
            both_report = suite.run_six_mode_parity(
                candidates=_shifted(ph_off=1_000_000_000.0, cec_const=17.0),
                query=parity_q, species_logits=parity_logits,
            )
            deg_ok = (
                ph_shift_report.all_modes_match
                and ph_shift_report.entries[0].ranking_digest == base_report.entries[0].ranking_digest
                and cec_report.all_modes_match
                and cec_report.max_weight_diff == 0.0
                and cec_report.max_score_diff_dec == "0"
                and both_report.all_modes_match
                and both_report.max_weight_diff == 0.0
                and both_report.entries[0].ranking_digest == cec_report.entries[0].ranking_digest
            )
            checks["constant_cec_and_ph_shift_keep_weights_and_board_consistent"] = bool(deg_ok)
            details["degenerate_parity"] = {
                "ph_shift_digest_matches_baseline": (
                    ph_shift_report.entries[0].ranking_digest == base_report.entries[0].ranking_digest
                ),
                "constant_cec_all_modes_match": cec_report.all_modes_match,
                "constant_cec_max_weight_diff": cec_report.max_weight_diff,
                "constant_cec_max_score_diff_dec": cec_report.max_score_diff_dec,
                "constant_cec_ph_shift_digest_matches": (
                    both_report.entries[0].ranking_digest == cec_report.entries[0].ranking_digest
                ),
                "constant_cec_ranking_digest": cec_report.entries[0].ranking_digest,
            }

            # --- Thousand-cubic workload latency / peak memory caps ---
            bench = suite.run_benchmark(total_items=bench_items, batch_count=bench_batches)
            bench_ok = (
                bench.p95_batch_ms <= max_p95
                and bench.peak_memory_kib <= max_peak_kib
                and bench.memory_per_item_bytes <= max_mem_item
            )
            checks["thousand_item_latency_and_memory_within_caps"] = bool(bench_ok)
            details["bench"] = {
                **bench.to_dict(),
                "caps": {
                    "max_p95_batch_ms": max_p95,
                    "max_peak_memory_kib": max_peak_kib,
                    "max_memory_per_item_bytes": max_mem_item,
                },
            }
        finally:
            pipeline.close()

    all_passed = all(checks.values())
    return {
        "command": "gate",
        "all_checks_passed": all_passed,
        "checks": checks,
        "details": details,
    }


def run_recover(db_path: str, mirror_path: str | None) -> dict[str, Any]:
    """Open a ledger-backed pipeline and reconcile any interrupted rollback."""
    pipeline = BonsaiRankPipeline(db_path=db_path, mirror_path=mirror_path)
    try:
        return {"command": "recover", **pipeline.recover_interrupted_rollback()}
    finally:
        pipeline.close()


def main(argv: Sequence[str] | None = None) -> int:
    """Parse CLI arguments, execute subcommand, and return process exit code."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.command == "demo":
        payload = run_demo(species=args.species, top_k=args.top_k)
        print(json.dumps(payload, indent=2, sort_keys=True))
        return 0 if payload["parity_all_modes_match"] else 1

    if args.command == "bench":
        payload = run_bench(items=args.items, batches=args.batches)
        print(json.dumps(payload, indent=2, sort_keys=True))
        return 0

    if args.command == "fault-replay":
        payload = run_fault_replay()
        print(json.dumps(payload, indent=2, sort_keys=True))
        return 0 if payload["all_passed"] else 1

    if args.command == "gate":
        payload = run_gate_drill(bench_items=args.bench_items, bench_batches=args.bench_batches)
        print(json.dumps(payload, indent=2, sort_keys=True))
        return 0 if payload["all_checks_passed"] else 1

    if args.command == "recover":
        payload = run_recover(args.db_path, args.mirror_path)
        print(json.dumps(payload, indent=2, sort_keys=True))
        return 0

    if args.command == "serve":
        pipeline = BonsaiRankPipeline(
            db_path=args.db_path,
            mirror_path=args.mirror_path,
        )
        server = BonsaiHttpServer(pipeline, host=args.host, port=args.port)
        bound_host, bound_port = server.server_address
        sys.stderr.write(
            f"bonsai_akadama_rank listening on http://{bound_host}:{bound_port}\n"
        )
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.shutdown()
            pipeline.close()
        return 0

    return 2
