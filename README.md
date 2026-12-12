> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# bonsai-akadama-rank

Batch-invariant bonsai akadama substrate-mix Top-K ranking, shift-invariant aeration/pH standardization, cosine-annealed listwise micro-batch gradient accumulation, SQLite WAL checkpoint ledger, an entry-level compaction screen, and a deterministic publish/halt release governor — built purely on Python 3.11 standard library modules.

## Quickstart (Local Python 3.11)

Run the full unit test suite directly with zero third-party dependencies:

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

If `pytest` is installed locally, it runs the same test suite via `pyproject.toml`:

```bash
pytest -q
```

Run the built-in CLI workflows locally:

```bash
# End-to-end bonsai substrate recommendation, retraction, and rollback walkthrough
PYTHONPATH=src python3 -m bonsai_akadama_rank demo

# Six-mode batch invariance, retraction, idempotency, and rollback fault replay
PYTHONPATH=src python3 -m bonsai_akadama_rank fault-replay

# Spring batch drill: entry compaction block -> 发榜/停更 adjudication with audit
# basis -> interrupted-rollback recovery -> constant-CEC/pH-shift parity -> 1000-item caps
PYTHONPATH=src python3 -m bonsai_akadama_rank gate --bench-items 1000 --bench-batches 12

# Reconcile an interrupted rollback (pending journal) against a file-backed ledger
PYTHONPATH=src python3 -m bonsai_akadama_rank recover --db-path /tmp/bonsai_ledger.sqlite3

# Bounded-memory O(N) throughput and P95 latency benchmark
PYTHONPATH=src python3 -m bonsai_akadama_rank bench --items 600 --batches 12

# Start the local HTTP API server
PYTHONPATH=src python3 -m bonsai_akadama_rank serve --host 127.0.0.1 --port 8000
```

## Domain Overview and Modules

Bonsai horticulture substrate mixes combine akadama clay, pumice, and volcanic lava rock tailored to each species' aeration, water-retention, and pH requirements. `bonsai_akadama_rank` is organized into eight isolated subpackages under `src/bonsai_akadama_rank/`:

| Subpackage | Responsibility |
| --- | --- |
| `substrate_cand_slice` | Candidate akadama/pumice/lava mix intake, causal repot-season cutoff, dusty-fines/padding masking, non-finite rejection, **entry compaction screen for low-temperature under-fired (wet-slaking / low-aeration) akadama**, canonical `(species_group, mix_sku, lot_seq)` sharding. |
| `aeration_ph_norm` | Winsorized-anchor shift-invariant standardization for aeration porosity, water retention, substrate pH, and CEC with zero-variance and empty-species guards. |
| `pot_shard_merge` | Compensated `Decimal(prec=30)` canonical sorted-key score fold, deterministic tie-breaking Top-K ranking, late-mix retraction, and captured-fold restore for held batches. |
| `root_rank_accum` | Cosine-annealed listwise micro-batch ranking-weight gradient accumulation, L2 norm clipping, revision fencing, and atomic staged-buffer wipe on rollback. |
| `rot_risk_gate` | Cross-batch compaction root-rot drift monitoring, shifted-exponential species weighting, compacted-lot shard quarantine, and nursery-policy revision fencing. |
| `release_governance` | Deterministic 发榜 (`PUBLISH`) / 停更 (`HALT`) adjudicator: minimum healthy-pool floor, partial-Top-K policy, thin-pool rank-turnover stability guard, and canonical `basis_digest` evidence for every verdict. |
| `bonsai_ckpt_db` | SQLite WAL ledger (`bonsai_revisions`, `soil_rank_receipts`, `retracted_mixes`, `soil_release_decisions`, `rollback_journal`), atomic JSON mirror, `BEGIN IMMEDIATE` optimistic concurrency, idempotent batch-key replay/conflict checks, retraction, and rollback recovery markers. |
| `soil_parity_suite` | Six-mode ranking parity verifier (`single`, `micro`, `full`, `shuffled`, `sharded`, `padded`), constant-CEC / large-pH-shift consistency audit, rollback and retraction fault replay, and `tracemalloc` benchmark. |

Top-level orchestration lives in `pipeline.py`, `http_api.py`, and `cli.py`.

## HTTP API and Configuration

Default thresholds and ranking hyperparameters are stored in `config/defaults.json`. The HTTP service exposes:

- `GET /healthz` — service health, active revision, current epoch, release-decision count, and pending rollback-journal flag.
- `GET /routes` — structured listing of supported endpoints.
- `POST /api/v1/soil/recommend` — ingest a substrate mix batch, run the entry compaction screen and rot gate, compute Top-K recommendations, accumulate preference weights, adjudicate `PUBLISH`/`HALT`, and commit an idempotent ledger revision only when published. Every response includes `release_decision` (reason code, counts, proposed/previous Top-K keys, turnover, blocked keys, and `basis_digest`); a `HALT` response keeps the current revision/weights and persists the audit basis in `soil_release_decisions`.
- `GET /api/v1/soil/ledger` — inspect current revision, epoch, weights, active retractions, release decisions, and recent revision history.
- `POST /api/v1/soil/retract` — record a late kiln-lot retraction and refresh active fold state.
- `POST /api/v1/soil/rollback` — roll back to a target revision, bump the monotonic fencing epoch, write the `rollback_journal` recovery marker, and atomically reset downstream normalization, shard fold, gradient buffer, and drift gate states; the marker is completed after the resets.
- `POST /api/v1/soil/recover` — reconcile an interrupted rollback (stale fences or an `IN_PROGRESS` journal, including after process restart) by re-syncing all four downstream modules to the ledger head and completing the journal.
- `POST /api/v1/soil/release` — side-effect-free dry run of the entry screen, gate, ranking, and publish/halt adjudication for a submitted batch.
- `POST /api/v1/soil/parity` — execute an on-demand six-mode parity verification against submitted or sample candidates.

## Spring Batch Governance (Compaction Block → 发榜/停更 → Recovery)

The operational scenario encoded by the `gate` workflow is a low-temperature under-fired akadama lot that powders on wetting and causes compaction/root-rot reports:

1. **Block at the mix entry** — `SubstrateSliceService` rejects a lot before statistics/ranking when `wet_slaking_pct > query.max_wet_slaking_pct` (default `30`) or `air_porosity_pct < query.min_air_porosity_pct` (default `14`), recording reasons `underfired_wet_slaking_powder` / `compacted_air_porosity_floor` and the `compacted_lot_count`. The downstream `rot_risk_gate` remains as the cross-shard/cross-batch defense.
2. **Adjudicate with evidence** — `ReleaseGovernorService` decides `PUBLISH` when at least `release_gate.min_healthy_candidates` (default `3`) healthy lots survive (a smaller-than-`top_k` pool may publish a warned partial board), and `HALT` for an empty/all-quarantined pool, an insufficient surviving pool (`HALT_INSUFFICIENT_HEALTHY_CANDIDATES` — the "too few candidates make ranks jump" case), or a thin pool with excessive Top-K turnover versus the last published board. Each verdict carries canonical evidence and a SHA-256 `basis_digest`, persisted to `soil_release_decisions` (and the atomic JSON mirror). A `HALT` rolls back the tentative gradient step and fold mutation, leaves the official revision/weights/board untouched, and still returns the verdict plus the retained board.
3. **Recover from interrupted rollback** — the rollback transaction writes a single-row `rollback_journal` marker (`IN_PROGRESS`→`COMPLETED`); `BonsaiRankPipeline.recover_interrupted_rollback()` (also invoked at pipeline construction and exposed via `POST /api/v1/soil/recover` and `python -m bonsai_akadama_rank recover`) re-fences and resets all four downstream modules to the ledger head. A process restart with a pending marker self-heals on construction.
4. **Degenerate-channel consistency** — `SoilParitySuiteService.run_degenerate_condition_audit()` (included in `fault-replay`) requires bit-identical six-mode boards and zero weight drift for a `+1e9` global pH offset, a constant CEC channel, and the combined condition; shifted and unshifted full-mode ranking digests must match.
5. **Thousand-cubic workload bounds** — `gate --bench-items 1000 --bench-batches 12` enforces the configured caps (`bench_caps`: P95 ≤ 500 ms, peak RSS-traced memory ≤ 64 MiB, ≤ 64 KiB/item); measured values are roughly 20 ms P95 and ~1.8 MiB peak.

## Design Docs and Phase-2 Roadmap

Detailed contracts and numerical design notes are documented in `docs/SPEC.md` and `docs/DESIGN.md`. Planned Phase-2 extensions include seasonal greenhouse micro-climate humidity calibration, multi-nursery replica consensus over atomic JSON snapshots, and sieve-mesh wear tracking across consecutive quarry lots.

## Optional Container Deployment

To run the HTTP API inside a minimal Python 3.11 container bound to host port `18594`:

```bash
docker compose up -d --build
curl -s http://127.0.0.1:18594/healthz
docker compose down
```
