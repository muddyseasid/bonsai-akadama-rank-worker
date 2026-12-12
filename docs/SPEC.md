# Bonsai Akadama Substrate-Mix Ranking Specification

## 1. Domain Problem

Nursery growers repotting bonsai trees select mineral substrate blends—typically combinations of akadama clay, pumice, and volcanic lava rock—matched to each tree species' root respiration and moisture profile. A Japanese black pine (*Pinus thunbergii*) requires coarse, high-aeration mixes with fast drainage, whereas a satsuki azalea (*Rhododendron indicum*) demands lower pH and steadier water retention.

Batch ingestion from multiple nursery quarries arrives in unpredictable chunk sizes: single-lot inspections, micro-batches of kiln samples, full-season bulk loads, shuffled feeds, multi-shard nursery pipelines, and padded sensor frames containing crushed-fines dust slots or future-season scheduled repots. The ranking engine must guarantee that all six arrival topologies yield bit-for-bit identical Top-K substrate recommendations, feature standardization statistics, and preference-weight gradient updates.

## 2. Functional Requirements

### 2.1 Candidate Intake and Causal Slicing (`substrate_cand_slice`)
- Accept structured `SubstrateMixCandidate` records containing `species_group`, `mix_sku`, `lot_seq`, `repot_day`, `granule_mm`, `air_porosity_pct`, `water_retention_pct`, `substrate_ph`, `cec_meq`, `fines_dust_pct`, `target_relevance`, `is_padding`, `source_shard`, and optional `wet_slaking_pct`.
- Enforce causal repot-season cutoff: exclude any candidate where `repot_day > query.cutoff_repot_day`.
- Mask out padding slots (`is_padding=True`), excessive crushed fines (`fines_dust_pct > max_fines_pct`), undersized granules (`granule_mm < min_granule_mm`), and any record with non-finite numeric fields (`NaN`, `Inf`, `-Inf`).
- Enforce the entry compaction screen for low-temperature under-fired akadama: reject lots with `wet_slaking_pct > max_wet_slaking_pct` (wet disintegration/powdering) or `air_porosity_pct < min_air_porosity_pct` (compaction/root-rot floor), with stable reasons `underfired_wet_slaking_powder` / `compacted_air_porosity_floor` and an accumulated `compacted_lot_count`. Thresholds default to 30.0 (%) and 14.0 (%) and are carried on `SpeciesQuerySpec`.
- Partition valid records deterministically by canonical key `(species_group, mix_sku, lot_seq)` into fixed shards independent of input arrival order.
- `merge_slices` must associatively aggregate the new `compacted_lot_count` exactly like the other rejection counters.

### 2.2 Shift-Invariant Aeration and pH Standardization (`aeration_ph_norm`)
- Compute per-species feature statistics across `air_porosity_pct`, `water_retention_pct`, `substrate_ph`, and `cec_meq`.
- Anchor values around a winsorized quantile center prior to deviation and second-moment accumulation so large baseline offsets (for instance sensor bias shifts on the order of `1e9`) do not cause precision loss.
- Handle zero-variance channels and empty species slices safely by emitting finite zeroed scores and flagging degenerate status without raising arithmetic errors.

### 2.3 Canonical Shard Merge and Deterministic Top-K Ranking (`pot_shard_merge`)
- Fold scored candidates keyed by `(species_group, mix_sku, lot_seq)` using high-precision compensated `Decimal(prec=30)` arithmetic in canonical sorted key order.
- Resolve score ties deterministically by ascending `(species_group, mix_sku, lot_seq)`.
- Support late-mix retraction so recalled kiln lots are removed cleanly from active folds and Top-K outputs.

### 2.4 Micro-Batch Listwise Ranking Gradient Accumulation (`root_rank_accum`)
- Stage micro-batch candidate items under an active revision fence and compute listwise preference-weight gradients canonically over staged items at commit time.
- Apply cosine-decayed learning-rate scheduling and L2 gradient norm clipping.
- Atomically wipe all staged micro-batch buffers and advance revision fencing on version rollback.

### 2.5 Root-Rot Compaction Drift Gate (`rot_risk_gate`)
- Compute normalized species urgency weights via max-shifted exponential normalization so extreme logits (`+1200.0` or `-1200.0`) remain finite and sum to `1.0`.
- Detect and quarantine compacted nursery shards whose aeration drops below safe root-respiration bounds or diverges sharply from peer shards.
- Track cross-batch compaction drift and reset gate state atomically on nursery-policy revision rollback.

### 2.6 Transactional Checkpoint Ledger (`bonsai_ckpt_db`)
- Persist `bonsai_revisions`, `soil_rank_receipts`, and `retracted_mixes` in SQLite with WAL journaling and `BEGIN IMMEDIATE` transaction isolation.
- Enforce optimistic concurrency via `(expected_revision, expected_epoch)` checks and monotonic epoch increments on rollback.
- Enforce idempotent `batch_key` replay for identical payloads and conflict rejection when the same `batch_key` carries a divergent payload digest.
- Support optional atomic JSON mirror snapshots via temporary-file `fsync` and `os.replace`.

### 2.7 Parity Audit, Fault Replay, and Bounded-Memory Benchmark (`soil_parity_suite`)
- Verify exact parity across six modes: `single`, `micro`, `full`, `shuffled`, `sharded`, and `padded`.
- Replay retraction, rollback fencing, downstream state reset, idempotency replay, and conflict faults deterministically.
- Audit the two distortion conditions called out by nursery feedback: a large global pH offset (default `+1e9`) and a constant CEC channel. The audit requires six-mode equality, zero max weight difference, zero score-sum difference, and digest invariance of the pH-shifted board versus baseline and of the combined condition versus the constant-CEC board.
- Measure throughput, P95 batch latency, and `tracemalloc` peak memory footprint under configurable workload sizes; the `gate` workflow enforces the `bench_caps` for 1000 items / 12 batches.

### 2.8 Publish/Halt Release Governance (`release_governance`)
- After intake filtering and rot gating, the pipeline adjudicates every batch as `PUBLISH` (发榜) or `HALT` (停更) via the pure `ReleaseGovernorService`.
- HALT reason codes are emitted in a fixed priority: `HALT_NO_ADMITTED_CANDIDATES`, `HALT_ALL_SHARDS_QUARANTINED`, `HALT_INSUFFICIENT_HEALTHY_CANDIDATES` (surviving healthy count below `min_healthy_candidates`, default 3), and `HALT_RANK_TURNOVER_UNSTABLE` (a thin pool `admitted <= top_k + thin_pool_margin` whose Top-K turnover versus the last `PUBLISH` board exceeds `max_rank_turnover`).
- A pool smaller than `top_k` but above the floor yields `PUBLISH_PARTIAL_TOPK_POOL` with a warning when `publish_partial_topk` is enabled; disabling the governor yields `GOVERNANCE_DISABLED_PUBLISH`.
- Every `ReleaseDecision` carries counts, proposed/previous Top-K canonical keys, blocked keys with reasons, policy, and a SHA-256 `basis_digest` over the canonical evidence (timestamp excluded so verdicts are reproducible). Decisions are persisted to `soil_release_decisions` (one row per `batch_key`, upserted) and mirrored in the atomic JSON snapshot.
- On HALT the pipeline must not create a `bonsai_revisions` row or advance the head epoch/weights; it rolls the gradient accumulator and the tentative fold back to the pre-batch checkpoint and returns the retained official ranking together with the HALT basis. On PUBLISH the existing commit path runs and the decision row is linked to the new `revision_id`/`epoch`. Idempotent replays and commit failures likewise restore the tentative fold and accumulator.
- `POST /api/v1/soil/release` provides a side-effect-free dry-run adjudication using isolated services and the current official weights.

### 2.9 Interrupted-Rollback Recovery (`bonsai_ckpt_db` + pipeline)
- `rollback_to_revision` writes the single-row `rollback_journal` marker (`status=IN_PROGRESS`, target revision/epoch, timestamp) inside the same `BEGIN IMMEDIATE` transaction as the revision/meta updates.
- After the four downstream resets succeed, the pipeline marks the journal `COMPLETED`.
- `BonsaiRankPipeline.recover_interrupted_rollback()` reads the head and journal, re-syncs `aeration_ph_norm`, `pot_shard_merge`, `root_rank_accum`, and `rot_risk_gate` to the ledger head checkpoint (weights/step from the restored revision), and completes the marker. It is invoked at pipeline construction (covering process restart with a pending marker), exposed as `POST /api/v1/soil/recover`, and via `python3 -m bonsai_akadama_rank recover --db-path ...`.
- Retrying `POST /api/v1/soil/rollback` to the same target also self-heals a partially completed orchestration rollback.

## 3. HTTP and CLI Contracts

- CLI entry point: `python3 -m bonsai_akadama_rank <demo|bench|fault-replay|gate|recover|serve>`
- CLI `gate [--bench-items N] [--bench-batches M]` runs the full spring drill and exits non-zero unless every check passes.
- CLI `recover [--db-path PATH] [--mirror-path PATH]` reconciles an interrupted rollback for a ledger file.
- HTTP routes:
  - `GET /healthz`
  - `GET /routes`
  - `POST /api/v1/soil/recommend`
  - `GET /api/v1/soil/ledger`
  - `POST /api/v1/soil/rollback`
  - `POST /api/v1/soil/recover`
  - `POST /api/v1/soil/release`
  - `POST /api/v1/soil/parity`
  - `POST /api/v1/soil/retract`

## 4. Planned Phase-2 Extensions

The current specification establishes a single-node transactional ranking engine. Three extension points are intentionally deferred to Phase 2:
1. **Seasonal Micro-Climate Feedback Loop**: Correlating local greenhouse humidity telemetry with per-species water-retention targets over multi-month watering logs.
2. **Multi-Nursery Replica Consensus**: Replicating revision ledger logs and retraction tombstones across geographically separated nursery greenhouses.
3. **Sieve-Mesh Wear Calibration**: Tracking quarry screen abrasion across consecutive kiln lots to dynamically adjust granule-size tolerance curves.
