# S3 Vectors IVF_PQ — Dev Plan

## Goal

IVF_PQ is a second index type for S3 Vectors, next to IVF_FLAT, for indexes whose raw vector size is the limit. `DEV_PLAN.md` already anticipates it: *"IVF_PQ becomes an operator option later"*. Targets:

- recall@10 ≥ 0.9, the same bar as the existing performance suite.
- An index at least 8 times smaller than IVF_FLAT.
- Returned distances are still true distances.
- IVF_FLAT stays the default.
- No change to the interfaces and behaviour the Enterprise edition relies on (see "No conflict with Enterprise").

The write path and the S3 Vectors API do not change.

## Status (2026-12-12)

| Phase | Branch | State |
| --- | --- | --- |
| 0 Measure before deciding | — | not started |
| 1 Engine query path | — | not started |
| 2 Worker build job | — | not started |
| 3 Integration tests, docs and gates | — | after 1 and 2 merge |

This is a proposal for review. No code has been written yet.

## Current state (2026-12-12)

What exists today, and the file that holds it:

- **The worker builds only IVF_FLAT.** `build_with` in `seaweed-worker/crates/lance/src/vector_index.rs` hard-codes `VectorIndexParams::ivf_flat(partitions, metric)`. The `lance_vector_index` job (`jobs/vector_index.rs`) builds once a table has `min_rows` rows (default 50,000) and skips every table that already has an index (`is_indexed`). The partition count is `clamp(round(sqrt(rows)), 1, 4096)`.
- **Keeping the index covering is done.** `lance_optimize_indices` (`jobs/indices.rs`) adds a delta when the unindexed rows exceed `min(max_unindexed_rows, 10% of indexed rows)` (`effective_budget`, absolute default 100,000). It merges at `MAX_DELTAS = 8`. It retrains when `partitions_for(rows) ≥ 2 × partitions` (`needs_retrain`).
- **Retraining is IVF_FLAT only.** `retrain_due` returns `false` for any other type, and `optimize(retrain = true)` fails with *"only an IVF_FLAT index is retrained here"*. IVF_PQ appears only in one test that checks exactly this (`seaweed-vector/crates/core/src/index.rs`, test `retrain_is_due_for_one_ivf_flat_name_only`).
- **The engine never refines.** `scanner()` in `seaweed-vector/crates/core/src/query.rs` sets `nearest`, `minimum_nprobes`/`maximum_nprobes`, the prefilter and the fragment list. There is no call to `refine`. The probe count is `max(8, ceil(partitions / 10))`, capped at the partition count, and 4 times that under a filter (`index.rs::probes_for`).
- **The engine learns the partition count by opening the index.** `default_probes` reads it from the opened index. It deliberately avoids `index_statistics`; the code notes that it would *"cost several milliseconds and may rewrite an old manifest"*.
- **Lance 10.0.0 has everything PQ needs:**
  - `VectorIndexParams::ivf_pq(partitions, num_bits, num_sub_vectors, metric, max_iters)`. `PQBuildParams` defaults: 8 bits, `max_iters` 50, `sample_rate` 256, so the codebook trains on 65,536 sampled vectors. The dimension must be divisible by `num_sub_vectors`. For L2 and cosine, Lance trains on residuals from the centroids.
  - `Scanner::refine(factor)` takes `k × factor` candidates by PQ distance, reads their raw vectors and recomputes exact distances (`take` then `flat_knn` in `scanner.rs`). Only then does it merge with the tail through `knn_combined`.
  - Adding a delta reuses the whole model of the latest segment, centroids and codebook included (`index/append.rs`). Only `retrain` builds a new segment from scratch.
- **The gateway does not know the index type.** `weed/s3api/s3vectors` accepts dimensions 1 to 4096. `CreateIndexRequest` has no field for the algorithm, like the AWS API.
- **The memory risk is already recorded.** DEV_PLAN: *"1M × 384 × 4 bytes is 1.5 GB per copy… the single open-source engine needs that much RAM or PQ."*
- **Tests assume exact results only on very small tables.** The performance suite in `test/s3vectors` checks recall@10 ≥ 0.9. `crates/core/src/verify.rs` requires engine results to match one Lance `scan().nearest()`.

## Design

### End-to-end flow

PQ is created by the worker when it builds the index, and lives next to the raw data in the Lance table. The engine only reads that index and refines with the raw vectors.

```
Build (weed-worker)
  admin picks index_type: flat | pq | auto
    → detect: table has no index, or its index type differs from the policy
    → choose_params(rows, dim, policy)
    → build_with_params: ivf_pq(partitions, 8, num_sub_vectors, metric, 50)
        read raw fragments ──► write IVF_PQ index files next to the fragments
    → commit a new Lance version
  then lance_optimize_indices: add delta / merge / retrain

Lance table (filer + volume servers)
  data fragments (raw vectors)
  + vector_idx index files (IVF_PQ: centroids, codebook, PQ codes)

Query (weed-vector)
  PutVectors ──► write new fragments (tail, not yet indexed)
  QueryVectors
    → open the latest version, IndexProfile { partitions, pq } (cached by segment UUID)
    → probe partitions, score PQ codes         (index files)
    → refine: read k × factor raw vectors      (fragments)
    → merge with the exactly scanned tail
    → top-k with true distances
```

At build time the admin sets the policy, and the worker picks parameters, builds IVF_PQ from the raw fragments and commits a new Lance version. At serving time the engine writes fragments on `PutVectors`; on a query it scores PQ codes, refines with the raw vectors and merges with the unindexed rows.

### The contract everyone relies on

DEV_PLAN's five points hold unchanged for IVF_PQ. This design adds a sixth.

1. **Segments**: every IVF_PQ delta still carries a fragment bitmap. Build, delta, merge, retrain and conversion must all leave `coverage_known == true`.
2. **Names**: the open-source job only writes the name `vector_idx`, and never changes a table with several index names. All segments under one name are one index type: IVF_FLAT and IVF_PQ are never mixed.
3. **Tail**: unindexed fragments are still scanned exactly. Rows written during a conversion land here too.
4. **Bytes**: `resident_bytes` is still the index file size, now about 30 times smaller. As DEV_PLAN puts it: *"PQ only makes slots smaller"*.
5. **Versions**: build, retrain and conversion all commit a new dataset version through the same commit path. Page leases and cleanup are unchanged.
6. **Distances** (new): every distance that leaves the engine is a true distance in the table's metric, whatever index produced it. Clients, paging, the exact-scan fallback and the partial top-k merge DEV_PLAN describes all rely on this.

### Index type and parameters

- **The operator chooses; the default is IVF_FLAT.** The `lance_vector_index` form gains `index_type`: `flat` (default), `pq`, or `auto`. `auto` picks PQ when rows × dimension × 4 bytes exceeds `pq_min_vector_mb` (proposed 1024, settled in phase 0).
- **Thresholds with hysteresis, so tables do not flip.** `choose_params` also takes the table's current index type:
  - Up to PQ when rows ≥ 65,536 and, under `auto`, the vector size ≥ `pq_min_vector_mb`.
  - Down to IVF_FLAT when the policy is `flat`, or rows < 32,768, or, under `auto`, the vector size < `pq_min_vector_mb / 2`.
  - Between the two thresholds the current type is kept. A table hovering around one threshold is not rebuilt every detection cycle.
- **Only one job decides.** `lance_optimize_indices` keeps the type and parameters recorded in the Lance index itself, so the configuration cannot drift between the two forms.
  - The index type and `num_sub_vectors` / `nbits` are read from `IndexMetadata.index_details` in the manifest (`VectorIndexDetails`, as Lance's `derive_vector_index_type` and `vector_params_from_details` do), with no I/O. `index_settings` today reads only `num_partitions`, `index_type` and `metric_type` at the top level of `index_statistics`; for IVF_PQ, `num_sub_vectors` and `nbits` sit in the nested `sub_index` object. The index is opened only when `index_details` is empty. PQ parameters come through a new function and struct (`pq_settings`), not new fields on `IndexSettings`.
- **The metric comes from the table**, as today (`distance_metric` in the vector column's metadata).
- **Partitions**: keep `partitions_for(rows)`.
- **Sub-vectors**: Lance splits a vector into `num_sub_vectors` equal parts, each of `d = dim / num_sub_vectors` dimensions encoded into one byte (`pq/builder.rs`), so `num_sub_vectors` must divide `dim`. The rule bounds `d` on both sides:
  - Consider only divisors with `2 ≤ d ≤ 16` and `num_sub_vectors ≥ 4`. `d ≥ 2` keeps compression ≥ 8 times (4·d); `d ≤ 16` avoids sub-vectors so long that recall collapses. The old rule (largest divisor not above `dim / 8`, bounded only by `≥ 4`) gave `dim = 388 = 4 × 97` four sub-vectors of 97 dimensions; the new rule gives 97 sub-vectors of 4.
  - Among those, pick the `d` closest to `pq_sub_vector_dim` (default 8); on a tie pick the larger `d`, which compresses more.
  - If no divisor qualifies, the table stays IVF_FLAT and the job records why.
  - `pq_sub_vector_dim` has a floor and ceiling like the worker's other numeric fields (`*_FLOOR` / `*_CEILING` then `clamp`, see `compact.rs`): 2 and 16.
- **Bits**: fixed at 8, so 256 codewords per sub-vector.
- **Minimum table size**: 65,536 rows, the sample size Lance uses to train the codebook. A table below 65,536 rows does not go to PQ even under policy `pq` (see the hysteresis above).
  - Lance needs at least 2^8 = 256 trainable vectors, or it fails with "Not enough rows to train PQ" (`pq/builder.rs`). Under cosine, zero vectors become NaN and are dropped before training (`vector/builder.rs` calls `filter_finite_training_data`), and the gateway does not reject zero vectors. So the row count alone cannot tell. A PQ build that hits exactly this error records reason `untrainable` with the row count in `pq_state`, then builds IVF_FLAT in the same run (see "Per-table PQ state" under Fault tolerance). This is not enough data to train, like a table below 65,536 rows, not an infrastructure failure. Detection does not propose PQ for that table again until its row count doubles, so there is no endless rebuild loop.
- **Probes**: keep `probes_for` until phase 0 shows otherwise. Each probe is cheaper, so `min` could go up.

| Dimension | `d` | `num_sub_vectors` (bytes per vector) | Compression |
| --- | --- | --- | --- |
| 384 | 8 | 48 | 32 times |
| 768 | 8 | 96 | 32 times |
| 1024 | 8 | 128 | 32 times |
| 100 | 10 | 10 | 40 times |
| 388 (4 × 97) | 4 | 97 | 16 times |
| 1028 (4 × 257) | 4 | 257 | 16 times |
| 4084 (4 × 1021) | 4 | 1021 | 16 times |
| 97 (prime) | none | stays IVF_FLAT | none |

### Who builds, and when

Still the `lance_vector_index` job in `weed-worker`. No new job.

- **Detection**: keep today's condition for unindexed tables. Add a branch for indexed tables: if the current index type differs from the type the policy picks for that table, propose a conversion job. Today this step skips every table with `is_indexed`. Tables with several index names (sharded builds) are not proposed here, as with the retrain rule; converting them is out of scope for this design.
  - The conversion branch calls the same `choose_params` execution uses (with the current index type and `pq_state`), skips tables with no rows (`rows == 0`), and is not gated by `min_rows`: a PQ table whose rows were deleted below the lower threshold is still converted back to IVF_FLAT. If `choose_params` returns the current type, nothing is proposed.
- **Execution**: `choose_params(rows, dim, policy)` returns `IndexParams::Flat { partitions }` or `IndexParams::Pq { partitions, num_sub_vectors, num_bits }`. A new `build_with_params` takes `IndexParams` and calls `ivf_flat` or `ivf_pq(partitions, 8, num_sub_vectors, metric, 50)`; `build` and `build_with` keep their signatures and still build IVF_FLAT. A new build uses `replace = false`; a conversion uses `replace = true` with the same name `vector_idx`.
- **Execution checks again on the version it just opened.** Today `skip_reason(is_indexed(..))` in `jobs/vector_index.rs` reports "already indexed" as success and stops before building. This becomes: stop only when the table already has an index of the type `choose_params` picks; a different type builds with `replace = true`; several names stop with a recorded reason. A stale conversion job (the table changed type after detection) therefore does not rebuild for nothing.
- **A conversion is one commit.** During the build, queries keep using the old index. The first query after the commit sees the new one, because the engine opens the latest version on every request. The old index files are removed by `lance_cleanup_versions` when the old versions expire, still honouring page leases.
- **Two jobs writing the index of one table at once.** `dedupe_key` is `{JOB_TYPE}:{table}`, so a conversion (`lance_vector_index`) does not share a key with delta, merge or retrain (`lance_optimize_indices`). They can run in parallel when `max_concurrency` > 1 or with several workers. Safety comes from Lance's conflict check, not from dedupe:
  - On an unsharded table, every index write (build, conversion, delta, merge, retrain) is a `CreateIndex` transaction on the name `vector_idx`. Lance 10 returns `RetryableCommitConflict` for the second `CreateIndex` transaction with the same name when the other committed after the version it read (`check_create_index_txn` in `io/commit/conflict_resolver.rs`; test `test_concurrent_replace_index_same_name_returns_retryable_conflict`). A stale replacement fails instead of committing.
  - Neither job rebuilds on this error (unlike the cheap retry loop in `text_index.rs`). The job reports the error; the next detection decides again on the new version.
  - `lance_optimize_indices` computes `retrain_due` on the version it opens, so a retrain that starts after a conversion retrains the new type.
  - No per-table exclusive lock between the two job types: Lance's check already covers every job that writes `vector_idx`, with no shared state to add. Lance compares names only across `new_indices` (`check_create_index_txn`), not `removed_indices`, and removes segments by UUID, not by name (`Transaction::build_manifest`). So the check only protects two writes of the same name; that is one more reason the design does not touch tables with several index names. Phase 0 re-checks this with a conversion racing a retrain.
  - The admin's `dedupe_key` is not a lock either: it only filters new proposals of the same job type while one is running (`filterProposalsWithActiveJobs`), and stops applying once a job is deemed stuck.
- **Job result**: add `index_type`, `num_sub_vectors`, `previous_index_type` and build time to `output_values`.
- **Why still the worker**: for the reasons DEV_PLAN gives. A PQ build is heavier than IVF_FLAT, since it also trains a codebook and encodes every vector. Plugin jobs are off until the operator turns them on, so this is also the rollout switch.

### Keeping the index covering, and retraining

`lance_optimize_indices` already does most of this. Changes:

- **Delta: unchanged.** Lance reuses the latest segment's model, PQ codebook included. The relative budget `min(budget, 10%)` and `MAX_DELTAS` stay.
- **Retraining applies to IVF_PQ.** `retrain_due` accepts both types with the same growth rule. `optimize(retrain = true)` rebuilds through `build_with_params`, with the partition count for the current rows and the existing `num_sub_vectors`. The signatures of `retrain_due` and `optimize` do not change; tables with several index names are still refused as today. Lance's `OptimizeOptions::retrain()` is not used, because it does not recompute the partition count, as the current code notes.
- **The 2,048-partition limit stays.** Past about 4.2M rows the rule cannot double under the 4,096 cap, so the index is no longer retrained. For PQ this also means the codebook is not retrained when the data drifts. Recorded under Risks, not solved here.
- **Purge**: the purge branch of `lance_cleanup_versions` (`jobs/purge.rs`) runs `compact_files` and then calls `optimize_indices(&OptimizeOptions::retrain())` directly. For IVF_PQ, Lance builds a new segment that keeps 8-bit PQ and the old partition count (`build_fresh_vector_segment` → `fresh_vector_segment_params`) and retrains the codebook, so with fewer than 256 trainable vectors left, purge fails forever.
  - Purge runs inside `lance_cleanup_versions`, which only has `retain_hours` and `min_versions_to_keep`, not the `lance_vector_index` policy. So purge does not call `choose_params`; it reads the index type, metric and `num_sub_vectors` from the existing index, as `lance_optimize_indices` does.
  - Currently IVF_FLAT: keep today's behaviour.
  - Currently IVF_PQ with ≥ 32,768 rows left (the lower threshold): rebuild IVF_PQ through `build_with_params(replace = true)`, keeping `num_sub_vectors` and using `partitions_for(rows)`. On "Not enough rows to train PQ", fall back to IVF_FLAT, as on a first build.
  - Currently IVF_PQ with 0 < rows < 32,768: go to IVF_FLAT.
  - No rows left: drop the index. `drop_index` commits a `CreateIndex` with no `new_indices`, so Lance's same-name check does not protect it. It removes the segment UUIDs it read, so a segment built concurrently survives; that segment covers real fragments, so it is still correct.
  - When the table grows again, detection moves it back to PQ per the policy. Tables with several index names keep today's purge behaviour: purge does not rebuild through `vector_idx` on them, since that would mix names.
- **Compaction**: DEV_PLAN confirmed that Lance 10 keeps the bitmap through `compact_files` with IVF_FLAT. Phase 0 re-checks with IVF_PQ.

### Query path and refine

The engine refines whenever it searches through an IVF_PQ index. This is how point 6 of the contract holds.

- **Why it is mandatory.**
  - The API returns distances to clients.
  - `knn_combined` ranks index results together with the tail's true distances.
  - Paging orders by (distance, key), and compressed distances tie more often.
  - The partial top-k merge across engines that DEV_PLAN describes, where each engine may read a delta with its own codebook.
  - Without refine, all four rank distances on different scales together.
- **Refine does not depend on `nprobes`.** Today `query::scanner` calls `default_probes` only when `query.nprobes` is `None`; with `Some(n)` it only checks an index name exists and sets `Probes { min: n, max: n }`, without opening the index. And `nprobes` is always set for paged `QueryVectors` (`paged_probes`), paged `QueryTextVectors` (`text_query.rs`), the CLI's `--nprobes` flag, and any other `query` caller that passes `nprobes`. So `scanner` gets the `IndexProfile` on both branches: `nprobes` only decides how many partitions to probe, and whether to refine always follows the profile.
- **The factor is capped.** `k` is the number of candidates the engine already fetches:
  - `QueryVectors`: `topK + min(topK, 100)`.
  - `QueryTextVectors` (hybrid): `window + min(window, 100)` with `window = clamp(4 × topK, 100, 10_000)`, so 200 to 10,100.
  - Each query randomly reads `k × factor` raw vectors of `dim × 4` bytes each. The cap is in bytes, not vectors, because dimensions range from 1 to 4096 (`handlers.go`): `factor = max(1, min(F, floor(C / (k × dim × 4))))`. Proposed `F = 2` and `C = 24 MiB` (16,384 vectors of 384 dimensions), settled in phase 0. `factor = 1` still recomputes exact distances; it just fetches no extra candidates.
  - `factor` never goes below 1, so `C` cannot stop the case where `k` vectors alone exceed `C`: topK 10,000 at 4096 dimensions reads 10,100 vectors, about 165 MB per page. So there is also a hard per-request cap `refine_max_bytes` (proposed 256 MiB), summed across every round of growing `k` on ties. Past the cap the request returns `INVALID_ARGUMENT` "query with a smaller topK", like the existing error past `max_tie_fetch`.
  - When ties run long, a paged query reruns with `k` doubled up to `MAX_TIE_FETCH + 1 = 100_001` (`service.rs`, `text_query.rs`). Each round refines from scratch, so a page's bytes read are the sum of its rounds; `refine_max_bytes` applies to that sum. After refine, distances are true, so ties remain only for duplicate vectors, but phase 0 still measures this case.
- **Prefilter: do not use Lance's `refine(factor > 1)`.** Under a prefilter, `ANNIvfSubIndexExec` stops probing more partitions once it has `query.k` rows (`late_search` in `io/exec/knn.rs`), not `k × refine_factor`, even though each partition and the sort already take `k × refine_factor` (`ivf/v2.rs`, `scanner.rs`). With a selective filter the real candidate count can therefore drop to `k`.
  - With a filter and prefilter (`filter.is_some() && !postfilter`, where `late_search` actually runs): call `nearest(k × factor)` with `refine(1)`. The vectors read are still `k × factor`, but Lance probes partitions until it has `k × factor` candidates.
  - No filter, or `postfilter == true`: call `nearest(k)` with `refine(factor)` as Lance intends. With a post-filter Lance applies the filter after `vector_search` (`vector_search_source` in `scanner.rs`); asking for `k × factor` rows would filter the nearest `k × factor` rows instead of `k`, breaking the semantics `service.rs` relies on ("A post-filter applies to the top_k ranked rows, so it fetches exactly those").
  - Truncate to `query.k` inside `query::ann_with_scope`, after `run(scanner, table)` and before the `short_prefilter` check, not in `service.rs`: `query::ann`, `query::indexed_only`, the CLI, `text_query.rs` and `ties_past_fetch` all rely on `hits.len() <= query.k`.
- **Index profile**: a new `index_profile` returns `IndexProfile { partitions, pq }`; `default_probes` keeps its signature. `pq` is read from `index_details` in the manifest without opening the index; only when `index_details` is empty is the index opened (`open_vector_index`). `partitions` still comes from the opened index, not `index_statistics`, and is needed only when `nprobes` is `None`.
  - Cached by segment UUID (`Uuid → SegmentProfile { partitions, index_type }`), not by (table, version). A table dropped and recreated at the same location numbers its versions from 1 again, as the `LeaseKey` note in `maintenance.rs` says, so a version key could return a stale profile. Files under `_indices/<uuid>/` are write-once (`read_cache.rs::immutable`), so a UUID's profile never goes stale. Only successful reads are cached: if `open_vector_index` fails (network, volume server), nothing is cached and the next request reads again.
  - A version's profile combines the segments its manifest lists (`load_indices`; `default_probes` already iterates by `index.uuid`). If any segment is PQ, refine is on; refining a FLAT segment only costs extra reads and never makes results wrong.
- **Unchanged**:
  - The exact scan when a filter matches ≤ 256 rows, and the exact-scan fallback when results are short: both go through `use_index(false)`.
  - Page leases and growing the candidate count on ties.
  - `indexed-only` mode (with refine).
  - `GetVectors` and `return_data`: read from the raw fragments.
- **`verify.rs`**: for PQ, check recall against an exact scan. For FLAT, keep the exact-match check.

| topK | k | factor | Raw vectors read per request | Bytes read at 384 dims |
| --- | --- | --- | --- | --- |
| 10 | 20 | 2 | 40 | 61 KB |
| 100 | 200 | 2 | 400 | 614 KB |
| 1000 (per page) | 1100 | 2 | 2200 | 3.4 MB |
| 10000 (per page) | 10100 | 1 | 10100 | 15.5 MB |
| 10000 (per page), 4096 dims | 10100 | 1 | 10100 | 165 MB |
| hybrid, 10 | 200 | 2 | 400 | 614 KB |
| hybrid, ≥ 2500 | 10100 | 1 | 10100 | 15.5 MB |

### Memory and I/O

PQ shrinks the index about 30 times but does not shrink the raw data. In exchange, refine randomly reads a few raw vectors per query.

| Table | IVF_FLAT | IVF_PQ (8-dim sub-vectors) | Raw data (unchanged) |
| --- | --- | --- | --- |
| 1M × 384 | ≈ 1.54 GB | ≈ 56 MB | ≈ 1.54 GB |
| 10M × 768 | ≈ 30.8 GB | ≈ 1.04 GB | ≈ 30.7 GB |

These estimates count the vectors or PQ codes plus an 8-byte row id per row.

- **Storage** drops from about 2 times the raw data to about 1.04 times.
- **The engine cache** splits 2:4:1 between file reads, loaded indexes and metadata. For example a 16 GB engine has a 4 GB cache, of which about 2.29 GB is for indexes. A 10M × 768 table does not fit there with IVF_FLAT; with IVF_PQ it does.
- **Refine goes through the file-read part** (about 1.14 GB in the example above), but `ReadCache` can hardly help. Its key is the exact `(store, path, range)` (`read_cache.rs`), and refine reads scattered rows by row id: two different queries rarely read the same range. The pages of one query, on the other hand, reread the same rows, so they may hit if Lance coalesces ranges the same way. Refine can also evict ranges the tail scan needs. Plain Lance has no `ReadCache`, so phase 0 only measures ranges and bytes per query; the hit rate, and whether refine should bypass the cache, are measured in phase 3 with the real engine (`cache_requests_total{result}`).
- **New metrics**: `SeaweedFS_vector_refine_vectors_total` and `SeaweedFS_vector_index_queries_total{index_type}`. Refine's byte cost already shows in `storage_read_bytes_total` and `storage_read_seconds`.

### Version compatibility

- **New engine, old worker**: there are no PQ tables, so refine never turns on. Safe.
- **Old engine, new worker with PQ on**: the old engine returns compressed distances ranked together with the tail's true distances. This must be prevented by a check, not just by release order:
  - `ClusterNode.Version` cannot be relied on: the engine registers `env!("CARGO_PKG_VERSION")` (`master_client.rs`), and `seaweed-vector/Cargo.toml` pins `0.1.0`.
  - Use a capability, following the pattern the gateway already uses for metadata columns and text fields (`checkCapability` / `engineReports` in `weed/s3api/s3vectors/metadata_keys.go`). Before each build of or conversion to PQ, the worker calls gRPC health with `weed.vector.capability.ivf_pq` on every engine, with a 3-second timeout per engine.
  - **The engine list comes from the admin, not the master.** The worker has no `--masters` or `--filer-group`: `main.rs` passes `String::new()` as the filer group, and `AdminCluster` ignores `master_grpc_addresses`. The master filters `ListClusterNodes` by `FilerGroup`, so a call with `""` on a cluster with a non-empty filer group sees no engines. The admin already lists `vector` nodes by its filer group (`vector_status.go`, `listClusterNodesRequest(cluster.VectorType)`). So:
    - `ClusterContext` gains `repeated string vector_grpc_addresses = 7`, filled by the admin in `plugin_api.go` like `s3_grpc_addresses`.
    - `AdminCluster::observe` stores this list. It does not keep the old list when the admin sends an empty one: the old list could miss an old engine that just registered.
    - The worker loads the TLS client with `grpc_client_tls("grpc.client", "grpc.vector")`, the same `[grpc.vector]` section `weed-vector` uses, so it works under mTLS.
  - An empty list, or an engine that does not report `SERVING`: no PQ build. An unindexed table gets no build yet, and an indexed table stays as it is: a cluster that is not ready is no reason to change the index type the policy chose, and upgrading engines before workers is the order the README already gives. The job lists the engines missing the capability in its summary. This is not recorded in `pq_state`.
  - Still open: an old engine registering after the check (an engine downgrade). The engine downgrade procedure, written into the `index_type` field description and the README:
    1. Set `index_type = flat` and wait until every table is back on IVF_FLAT.
    2. Wait at least another `2 × queryPageLease` (10 minutes; `queryPageLease` is 5 minutes, `weed/s3api/s3vectors/query.go`) after the last conversion. A conversion does not invalidate page tokens already issued: the next page sends the old version and lease again (`handlers.go`), so the engine that receives it reads the version that still has the PQ index. A lease is not renewed, but it is created when the first page finishes, not when the first page opens the version: a first page that opened the PQ version just before the conversion commit (`read_leased` in `query_within`) can still create its lease after that commit (`take_page_lease`), and the lease expires 5 minutes after creation (`maintenance::take_page_lease`). The first page is bounded by the lease duration from the start of the request (`read_deadline`, `within_deadline`), and a lease created past that bound is deleted at once (`take_page_lease` in `service.rs`). So the latest lease on a PQ version expires at most 5 + 5 minutes after the conversion commit, and after that the engine returns a lease-expired error instead of compressed distances. This bound holds for queries through the S3 Vectors gateway, because the gateway sets `Table.version` only together with a page lease (`handlers.go`); first pages and unpaged queries always read the latest version.
    3. On clusters with clients that call the engine's gRPC directly, step 2 is not enough. Such a client can ask for a lease up to `MAX_PAGE_LEASE` (1 hour), and can set `Table.version` to an old version without a lease: `open_in` checks out that version, and `read_leased` checks the lease only when the request has one. Old PQ versions are kept for up to 168 hours, so an old engine can still read them after step 2. Blocking this in the new engine does not help, because after the downgrade only old engines serve. So on such clusters, delete the PQ versions outright: once every lease on them has expired (twice the longest lease the clients use, at most 2 hours), run `lance_cleanup_versions` on the converted tables with a retention shorter than the time since the conversion and `min_versions` 1, then check that no version older than the conversion commit remains.
       - A live lease does not make the job fail: `retention_policy` lowers the cutoff to the oldest leased version and silently keeps it. So phase 2 adds `oldest_version` (the oldest version kept) to the `output_values` of `lance_cleanup_versions`, to compare with the conversion commit version the conversion job recorded.
       - Waiting twice the lease from the conversion is not enough for every lease to expire: a direct client can still open a first page on a PQ version kept after the conversion and create a new lease. So the condition to move to step 4 is `oldest_version` of every converted table ≥ that table's conversion commit version, not time waited. If it does not hold, wait for the remaining leases to expire and run cleanup again.
       - From the start of step 3 until the downgrade is done, direct clients must stop setting a `Table.version` older than the conversion commit; otherwise new leases can keep appearing and step 3 never ends.
    4. Only then downgrade the engines.
  - The conversion job records the version and time of its commit in `output_values`, so the operator knows when step 2 is done and can compare in step 3.
- **Rolling upgrade of `weed-worker`**: the new form fields come with `descriptor_version: 2` (currently 1 in `VectorIndexHandler::descriptor`). The admin keeps a stored descriptor only when its `DescriptorVersion` is greater than the incoming one (`config_store.go`), so if it stayed at 1, an old worker re-registering would overwrite it and drop the new fields from the Admin UI. During the upgrade an old worker may still build IVF_FLAT for a table the policy puts on PQ; detection on a new worker converts that table later.
- **An old worker left over, table already PQ**: it can still add deltas, since Lance reuses the codebook. The old `retrain_due` returns `false`, so the table is not retrained until the upgrade completes.
- **Rollback**: set `index_type = flat` again and detection converts each single-name table back to IVF_FLAT. The raw fragments were never changed, so no migration is needed. Tables with several index names do not go through this step (see "No conflict with Enterprise").

### Fault tolerance

Four principles make every failure end in "slower", "retry" or "error", never in "wrong":

1. **Raw vectors are the source of truth; the index is derived.** No step modifies raw fragments, so no data is lost and the index can always be rebuilt. But queries do not fall back to an exact scan on their own: if an index file the manifest references is missing or corrupt, `segment_partitions`, `default_probes` and `ann_with_scope` return an error to `service.rs`, and the request gets HTTP 500 until the index is dropped or rebuilt. IVF_FLAT behaves the same today; this design does not change that.
2. **Every index change is one atomic Lance commit.** Before the commit nobody sees the new index; after it every new request does. The engine never reads a half-built index.
3. **The tail is always scanned exactly**, so recall does not drop to 0 when the index is stale or missing.
4. **Refine always returns true distances** (point 6 of the contract). Quality failures only lower recall.

Worker failures:

| Situation | Effect | Mechanism |
| --- | --- | --- |
| The worker dies mid-build | The table keeps its old index | Nothing changes before the commit. The next detection proposes again. |
| The build exceeds the 3600-second timeout, or the stream to the admin drops | Today the worker does not stop: `CancelRequest` only logs a warning (`stream.rs`); when the stream drops, `serve_once` only stops the heartbeat and reconnects, while the `spawn_execution` task keeps running, holding the `execution` slot (shared across reconnects), the heartbeat reports an empty `running_work`, and the final `JobCompleted` is dropped (`let _ = sender.send`). The admin may reschedule the job on another worker while the old build still runs and may commit late. | A phase 2 prerequisite, before the PQ build job is enabled: (1) the job sets its own deadline at `execution_timeout` minus a margin, cancels the build at the deadline and does not commit past it; (2) the worker keeps `request_id → CancellationToken` and honours `CancelRequest`; (3) when the stream drops, the worker cancels every running execution (their results have no way back) and waits for them to stop before releasing slots; (4) the heartbeat reports `running_work` correctly. |
| Cleanup or purge runs during a long build | The build is aborted halfway | Today worker jobs open tables through `open_guarded` without a lease tag, while `retention_policy` only keeps versions tagged `weed-vector-page-` or `weed-vector-query-` (`page_lease::oldest_leased`). Cleanup (`retain_hours` can be 0 in the table config) or purge (`retention_policy(dataset, 0, 1)`) can delete the manifest `DropGuard` is watching; `Guarded::find` sees that manifest gone while a newer one exists, wrongly concludes it "is gone and another table is there" and aborts the build. Purge can also delete fragments the build is reading. Phase 2: `lance_vector_index` and `lance_optimize_indices` pin the version they opened with a tag `weed-worker-build-{expiry}-{uuid}`, `expiry` being the start time plus `execution_timeout` plus a margin; the tag is deleted when the job ends. `oldest_leased` and `reap_expired` accept this prefix too, so a dead worker's tag expires and is cleaned up. No lease in `open_guarded`, because cleanup itself opens tables through it. |
| Half-built index files | Wasted space, possibly forever | Do not count on cleanup: Lance only considers files modified before the oldest retained manifest (`read_dir_all(dir, earliest_retained_manifest_time)` in `cleanup.rs`), and `lance_cleanup_versions` skips tables with no more than `min_versions` versions (default 5). A table loaded once whose PQ build then fails keeps the orphan files forever. Phase 2: the job picks the index UUID up front (`CreateIndexBuilder::index_uuid`) and writes it to `pq_state` in the same commit that bumps the attempt count. If a later run finds a UUID in `pq_state` that the manifest does not reference, and that attempt is older than `execution_timeout` plus the margin (so nobody writes to it any more, thanks to the self-imposed deadline above), it deletes `_indices/<uuid>/` before anything else. |
| The worker runs out of temp disk or RAM | The build fails with `ENOSPC` or is OOM-killed; temp files remain after `SIGKILL` | Lance spills shuffle data to a temp directory (`TempStdDir::default()` in `IvfIndexBuilder`) and keeps training samples in RAM: IVF takes `256 × partitions` vectors (up to 524,288, about 2.1 GB at 1024 dimensions), PQ takes 65,536, and cosine adds a normalized copy. Phase 2: the worker points `TMPDIR` for build jobs at its own directory per `worker_id` and wipes it on start. Phase 0 measures peak RAM and temp disk; the README states the requirements. This failure counts toward `pq_state` like any other. |
| Two jobs write `vector_idx` at once | The later commit fails | `RetryableCommitConflict` (see "Who builds, and when"). |
| PQ builds keep failing, or cannot train | The table stops going to PQ until the retry time | See "Per-table PQ state" below. |

Engine failures:

| Situation | Effect | Mechanism |
| --- | --- | --- |
| A volume server fails while reading raw vectors for refine | The request fails | `direct_read.rs` tries every location of the volume in turn (default 10-second timeout per location, `VOLUME_READ_TIMEOUT`), then looks the locations up again and tries one more round. Today this becomes `INTERNAL` (HTTP 500). See Open questions. |
| A volume server is slow or hangs (gray failure) | The query hangs for up to about 60 seconds; it may exhaust the gateway's slots | One range read with 3 replicas can take `3 × 10 × 2 = 60` seconds, and nothing remembers the location that just timed out, so the next request waits on it again. Unpaged queries have no deadline in the engine (`within_deadline` calls `request(None)` directly), and the gateway shares `requestSlots` (default 16, `Acquire` waits without a deadline) across every API of every bucket. Refine reads scattered across more fragments than IVF_FLAT, so it is more likely to hit a slow volume. Not fixed here because these are shared read paths; a prerequisite for making `auto` the default (see Open questions). |
| An index file is missing or corrupt | The request fails (HTTP 500) until the index is dropped or rebuilt | Same as IVF_FLAT today (principle 1). `index_profile` does not cache errors. |
| Cleanup deletes a version being read | Later pages keep working until the lease expires; a single request gets a "retry" error if the version is gone before it is pinned | Page leases and query leases hold versions. After a conversion the old version is still readable (kept 168 hours by default, at least 5 versions). An existing exception: an engine with a read-only identity runs `try_pin` without a lease (`Ok(None)`), cleanup can delete a version mid-query, and the `NotFound` error becomes HTTP 500. Refine makes queries read slightly longer, so this window is wider; the design does not change this behaviour. |
| The engine restarts | The first few queries are slower | No state to recover; `IndexProfile` reloads from the index files. |
| An old engine meets a PQ table | Compressed distances | The worker builds PQ only when every registered engine reports the `ivf_pq` capability; the default is `flat`. |

**Per-table PQ state.** Without recording failures, a table whose PQ build always times out, always conflicts, or cannot train would be proposed forever, leaving a set of orphan files each time.

- **One key.** `seaweedfs.vector_index.pq_state` in the Lance table config (`update_config`, like the sort job's `seaweedfs.sort.text_fields_checked`) holds: the attempt count, the consecutive transient failure count, the last attempt time, the UUID of the build being attempted, the attempt's config fingerprint (`pq_sub_vector_dim`, timeout), the block reason (`attempts`, `invalid` or `untrainable`) with the row count when blocked, and how many times the table has been blocked.
- **Count attempts, not failures.** A worker past its deadline may not get to write anything, so before each PQ build the job bumps the attempt count and writes the build's UUID in one commit. A successful PQ commit deletes the key.
- **Transient failures are refunded, with a limit.** A job that ends on its own with a read or write error from the filer or a volume server (an `object_store` I/O error, not a conflict, deadline or OOM) decrements the attempt count before reporting the error, and bumps the consecutive transient failure count. Past `pq_max_attempts` in a row there is no more refund, so a volume that stays broken does not make the table rebuild forever. An evicted or killed worker cannot refund, so that attempt still counts.
- **Conflicts count too.** `RetryableCommitConflict` caused by `lance_optimize_indices` or `lance_compact` cutting in repeats every time on a table under constant writes; not counting it would let that table hold the `max_execution_concurrency: 1` slot forever. Only two cases do not count: the job stops because the table already has the right type, and an engine lacks the capability (the job does not build PQ then).
- **Untrainable: block at once and use IVF_FLAT.** "Not enough rows to train PQ" records reason `untrainable` with the current row count, and the job builds IVF_FLAT in the same run. This is the only case where the job picks IVF_FLAT on its own under a PQ policy, because it is a property of the data, not a failure.
- **Permanent failures block until the config changes.** If Lance rejects the parameters (`InvalidInput`, for example PQ parameters invalid for the table), record reason `invalid`. Retrying over time does not help, so retry only when the config fingerprint changes. Milvus does the same: an error that cannot clear on its own marks the index `Failed` and stops reassigning it.
- **Only going to PQ is blocked.** `pq_state` is consulted only when the table has no index or is IVF_FLAT. A table already on IVF_PQ ignores `pq_state` and clears it. So if a worker dies between a successful `CreateIndex` commit and the commit that deletes the key, the next cycle does not tear down the IVF_PQ index it just built.
- **A failed build never changes the index type.** At `pq_max_attempts` (default 3), or when blocked with reason `invalid`, `choose_params` does not pick PQ, but does not pick another type instead either:
  - A table already on IVF_FLAT: stays, no rebuild.
  - A table with no index: nothing is built yet. It keeps being scanned exactly like every unindexed table today, and detection reports the blocked table with its reason so the admin can alert.
  - The operator fixes it: raise the timeout, give the worker more RAM or temp disk, or set `index_type = flat` to get IVF_FLAT. Changing the config retries at once.
  - Why: none of the systems surveyed switches to another index type on its own when a build fails. Milvus marks the index `Failed` (`Retry` for transient errors); a failed OpenSearch IVF/PQ training job leaves the model in a failed state; pgvector and Elasticsearch fix the index type in the DDL or mapping. Automatic type changes follow data size only, and only upward: Weaviate moves from flat to HNSW once there are enough objects and never back, and compresses only once there is enough data to train. Falling back to IVF_FLAT on its own can also double storage (another 30.8 GB for a 10M × 768 table), which is often exactly why the operator chose PQ.
- **Writing the key can conflict.** Two `UpdateConfig`s on the same key return `IncompatibleTransaction`, and Lance does not retry (`check_update_config_txn`). If bumping the attempt count fails, that run does not build PQ and the job reports why. If deleting the key fails, no harm: the table is already IVF_PQ, so the key is ignored and cleared next time.
- **Retries back off.** For reason `attempts`, the `n`-th block waits `min(2^(n-1), pq_retry_after_days)` days from the last attempt (1, 2, 4, then 7 days with the default `pq_retry_after_days = 7`); for `untrainable`, until the row count doubles from the count when blocked; for `invalid`, until the config changes. A changed config fingerprint, for example the operator raising the timeout, retries at once. When the wait ends the attempt count resets to 0, and the block count is kept.
- **Monitoring**: the number of tables blocked from PQ by reason, and how many of them have no index, shown in the detection result for the admin to see and alert on.

### API surface

No new parameter in the S3 Vectors API; the AWS API does not name an algorithm either. A possible later item: choose the index type per index, stored in the vector column's metadata at `CreateIndex` like `distance_metric`. That would be a SeaweedFS-specific extension.

### No conflict with Enterprise

The Enterprise edition is closed source and maintained separately. This design changes only the open-source part, keeps what `DEV_PLAN.md` lists as shared with Enterprise, and claims nothing about Enterprise internals (how W is computed, placement, segment warming, the router).

- **No change to tables with several index names.** Tables created by sharded builds are not modified by any open-source job:
  - `lance_vector_index` detection, both the build and the conversion branch, skips them.
  - Execution stops and records why if a table has several names.
  - Retraining is still refused as today.
  - Purge keeps today's behaviour and does not change the index type.
  - `pq_state` is written only on the table the job is building.
- **Shared Rust interfaces stay the same.** New functionality goes through new functions and types; no signature changes and no new fields on public structs, since external crates that build structs with literals would break.

| Interface | This design |
| --- | --- |
| `vector_index::build`, `build_with` | Unchanged, still build IVF_FLAT. Adds `build_with_params`. |
| `vector_index::index_settings`, `IndexSettings` | Unchanged. Adds `pq_settings`. |
| `index::default_probes`, `Probes`, `probes_for` | Unchanged. Adds `index_profile`. |
| `query::Query`, `query::ann`, `query::ann_with_scope` | Same signatures and fields. |
| `retrain_due`, `optimize` | Same signatures; also accept single-name IVF_PQ tables. |
| `segments.rs`, `coverage`, `index_names`, `optimize_policy`, `MAX_DELTAS`, `INDEX_NAME`, `partitions_for` | Unchanged. |
| `sw-client` API | Unchanged. |
| `weed/pb/vector.proto` | Unchanged. The design does not touch the Enterprise protos. |
| `weed/pb/plugin.proto` | Adds `ClusterContext.vector_grpc_addresses = 7`, backward compatible. |

- **Behaviour changes in shared code**, to be stated in the PR descriptions of phases 1 and 2:
  - `query::scanner` refines on every table with an IVF_PQ segment, for every caller. Results become more correct, not less, but each query reads more raw vectors.
  - `retrain_due` and `optimize` accept single-name IVF_PQ tables.
- **Clusters with Enterprise engines are not supported.** The worker checks the capability only on the `vector` nodes the master lists; it does not know whether Enterprise engines register that way. The `index_type` field description says IVF_PQ is for open-source clusters only, and the default is `flat`.

## Phases

### Phase 0 — Measure before deciding (small)

- Benchmark on plain Lance, with no SeaweedFS code changes. Use 1M × 384 cosine (the configuration of DEV_PLAN's numbers), 1M × 1024 L2 and a dot product set. Data is drawn around shared centres (`PERF_CLUSTERS`), because IVF needs structured data.
- Compare IVF_FLAT, IVF_PQ without refine, and IVF_PQ with refine factors 1, 2 and 4. Measure recall@10, p50 and p99 latency, engine RSS, index size, build time, ranges and bytes read per query. Measure with no filter, a 10% filter and a 1% filter.
- Measure the worker's peak RAM and temp disk when building IVF_PQ at 1M × 1024 (Lance writes intermediate files when shuffling partitions), to record the worker's resource requirements in the README.
- Confirm the Lance behaviours the design relies on:
  - A delta reuses the codebook.
  - `compact_files` keeps the bitmap with IVF_PQ.
  - `replace = true` replaces the index in one commit.
  - Deleted rows are still excluded by refine.
  - A conversion racing a retrain: the transaction that commits later gets `RetryableCommitConflict`, and the table keeps the type of the one that committed first.
  - Two `CreateIndex`es with different names do not conflict, and `removed_indices` removes by UUID.
- Exit: recall@10 ≥ 0.9 at the default factor; index ≤ 1/8 of IVF_FLAT; a 1M × 1024 build under 3600 seconds. Settle `F`, `C` and `pq_min_vector_mb` from measurements, with a written answer for each item to confirm.

### Phase 1 — Engine query path (small)

- New `index_profile`, cached by segment UUID; `default_probes` unchanged. Test: a table dropped and recreated at the same location with a different index type does not use the old profile.
- The engine reports the `weed.vector.capability.ivf_pq` capability through gRPC health, next to `METADATA_COLUMNS_CAPABILITY` and `TEXT_FIELDS_CAPABILITY` (`metrics.rs`, `Metrics::set_connected`).
- Capped refine in `query::scanner` when `profile.pq`, on both the `nprobes = Some(n)` and `None` branches: `nearest(k × factor)` + `refine(1)` under a prefilter, `nearest(k)` + `refine(factor)` with no filter or a post-filter. Truncate to `query.k` in `ann_with_scope`. Cap `C` in bytes and `refine_max_bytes` per request.
- Test: a post-filter on a PQ table filters only within the top `k`; `refine_max_bytes` returns `INVALID_ARGUMENT` when exceeded.
- Test: paged `QueryVectors`, paged `QueryTextVectors` and queries with explicit `nprobes` on a PQ table all return distances equal to an exact scan; a 1% filter on a PQ table still returns a full `topK` with recall at the gate.
- Metrics `refine_vectors_total` and `index_queries_total{index_type}`.
- `verify.rs` checks recall for PQ.
- Tests in `crates/core`:
  - Distances after refine equal the exact-scan distances of the same rows.
  - Correct ranking when merged with the tail.
  - The pages of a PQ table join into exactly one top-K.
  - Deletes and upserts are correct with PQ.
- Exit: no behaviour change on IVF_FLAT tables, no change to the interfaces in the table under "No conflict with Enterprise", released before phase 2.

### Phase 2 — Worker build job (medium)

- New `IndexParams`, `choose_params`, `build_with_params` and `pq_settings`; `build`, `build_with` and `index_settings` unchanged.
- The `lance_vector_index` form gets `index_type`, `pq_min_vector_mb`, `pq_sub_vector_dim`, `pq_max_attempts` and `pq_retry_after_days`, default `flat`, and `descriptor_version: 2`.
- Check the `ivf_pq` capability of every engine before building or converting to PQ, using the `vector_grpc_addresses` list from the admin (a new `ClusterContext` field, filled by the admin, stored by `AdminCluster`) and `[grpc.vector]` TLS.
- Prerequisite, done before any other part of this phase: the job cancels its own build near `execution_timeout` and never commits past it; the worker honours `CancelRequest` through `request_id → CancellationToken`, cancels and waits for every execution when the stream to the admin drops, and reports `running_work` correctly in heartbeats.
- `weed-worker-build-` version lease for `lance_vector_index` and `lance_optimize_indices`; `oldest_leased` and `reap_expired` accept the new prefix.
- The PQ build's UUID is chosen up front and recorded in `pq_state`; a later run deletes an orphan `_indices/<uuid>/`. A dedicated `TMPDIR` per `worker_id`, wiped on start.
- Wire Lance's build progress (`IndexBuildProgress`) into `send_progress`, so the admin sees how far a long build has gone.
- `lance_cleanup_versions` records `oldest_version` in `output_values`; the conversion job records its commit version and time (used by the engine downgrade procedure).
- Purge reads the index type from the existing index, following the four cases under "Keeping the index covering, and retraining".
- Two-way conversion in detection. `retrain_due` and `optimize(retrain)` for IVF_PQ. The job result includes the index type.
- Unit tests following the other jobs:
  - `choose_params` with dimensions 384, 100, 97, 388 and 1028, `pq_sub_vector_dim` at its floor and ceiling, and a table below 65,536 rows.
  - A PQ build hitting "Not enough rows to train PQ" (a cosine table with many zero vectors) records `untrainable` in `pq_state`, builds IVF_FLAT, and the next detection cycle does not propose PQ again.
  - Hysteresis: a table between the upper and lower thresholds keeps its current type.
  - Clusters with a non-empty filer group and mTLS clusters: the capability check sees the right engines.
  - Purge on a PQ table with fewer than 256 live rows moves the table to IVF_FLAT instead of failing.
  - `pq_settings` reads an IVF_PQ index's `num_sub_vectors`.
  - Execution, retrain and purge do not change a table with two index names.
  - FLAT ↔ PQ conversion keeps the coverage bitmap complete.
  - Retraining PQ keeps `num_sub_vectors`.
  - Execution stops when the table already has the right type, converts when the type differs, and stops with a reason when there are several names.
  - An engine missing the capability means no PQ build, and nothing written to `pq_state`.
  - `pq_state`: bumped before a build, deleted on success, commit conflicts counted, transient I/O errors refunded up to the limit; at `pq_max_attempts` `choose_params` does not go to PQ; waits grow 1, 2, 4, 7 days; a doubled row count (for `untrainable`) or a config change retries. A table already on IVF_PQ ignores and clears `pq_state`; an `IncompatibleTransaction` when writing `pq_state` means no PQ build that run.
  - Blocked by `attempts` or `invalid`: an unindexed table gets no build, an IVF_FLAT table stays, detection reports it; `invalid` retries only on a config change. Missing capability: an unindexed table does not get IVF_FLAT instead.
  - Cleanup with `retain_hours = 0` during a build does not abort the build; `CancelRequest` and a dropped stream stop the build and release the slot; an orphan UUID in `pq_state` is deleted on the next run.
- Exit: a fresh cluster with `index_type = pq` builds IVF_PQ on its own for a 100k-vector table. Small-table tests stay exact. No change to the interfaces in the table under "No conflict with Enterprise".

### Phase 3 — Integration tests, docs and gates (small)

- `test/s3vectors` runs with a worker on `index_type = pq`, on Go and Rust volume servers. The performance suite adds a PQ configuration and keeps recall@10 ≥ 0.9.
- Conversion scenario: continuous writes and queries while a table converts FLAT to PQ and back to FLAT. No request fails, no new row goes missing, and page tokens issued before the conversion still work.
- READMEs of `seaweed-vector` and `seaweed-worker`: the new configuration, and the engine-before-worker upgrade order. The performance page adds an IVF_PQ column.
- CI: a `test/s3vectors` leg with PQ, gated on recall.

## Risks

- **Refine reads randomly from volume servers.** On cache misses p99 latency rises. The byte cap `C` and `refine_max_bytes` bound the bytes read; `ReadCache` can hardly help because its key is the exact range; phase 3 measures.
- **Tables under constant writes struggle to reach PQ.** SeaweedFS compaction does not use Lance's deferred index remap, so a `compact_files` that rewrites fragments a PQ build covers makes the PQ commit fail (`Rewrite` against `CreateIndex` in `conflict_resolver.rs`); `lance_optimize_indices` does too. Because conflicts count toward `pq_state`, such a table is blocked from PQ after N attempts, keeps its current type, and retries after the wait, instead of holding the `max_execution_concurrency: 1` slot forever.
- **The codebook drifts with the data.** Between retrains, new rows are encoded with the old codebook. Past about 4.2M rows there is no more retraining (the 2,048-partition limit). Refine recovers part of the recall; retraining by trained row count is left for later.
- **Large unindexed tables while blocked.** Every query on such a table scans all raw vectors exactly (about 30.7 GB for a 10M × 768 table). LanceDB Cloud guards against this with a brute-force limit, refusing queries on large tables instead of running them; the SeaweedFS engine has no such limit yet. This design only reports blocked tables to the admin; an exact-scan limit is a separate change.
- **Version skew.** An old engine meeting a PQ table returns compressed distances. The worker checks the capability before building PQ; what stays open is an engine downgrade after tables are on PQ (see Version compatibility).
- **Build time.** Training the codebook and encoding every vector can exceed the 3600-second timeout on large tables. Phase 0 measures; if needed, raise the timeout for PQ only. Tables that still fail are blocked from PQ with growing waits (see Fault tolerance), so they do not loop forever.
- **Shared code changes behaviour.** Enterprise shares `query`; refine turns on for IVF_PQ tables for every caller. Signatures do not change, and the change is stated in the PR description.
- **Dot product.** Lance does not train on residuals for dot product, so recall may be lower than with L2 and cosine. Phase 0 includes a dot product set.
- **Selective filters.** This is a DEV_PLAN risk and stays with PQ. A prefilter can make Lance probe more partitions, up to `maximum_nprobes`, and refine multiplies the raw vectors to read. Because the engine asks for `k × factor` candidates, Lance probes even more partitions under a filter than before; phase 0 measures latency with 10% and 1% filters.

## Open questions

- The default `auto` threshold: is 1024 MB reasonable, or should it follow the engine's index cache share?
- Should `F` and `C` be `weed-vector` command-line flags? Today the engine has no cache flags; it takes a quarter of memory and splits it 2:4:1 (`CacheSizes::detect`).
- When to consider changing the default from `flat` to `auto`? At least these must come first, each in its own PR since they are shared read paths, not PQ-specific:
  - Hedged reads in `sw-client`, with temporarily avoiding a location that just timed out so the next request does not wait 10 seconds again.
  - The engine returns storage-layer errors with a distinct marker, so the gateway does not treat them as a lost connection (below).
  - A deadline for unpaged queries in the engine.
  - The gateway separates the concurrency limit of `QueryVectors` / `QueryTextVectors` from other APIs, so hung queries do not block `PutVectors` and `GetVectors`.
  - For `pq` enabled by hand before these land, the README states this risk.
- **Read failures during refine.** Refine reads the same fragments as the tail scan and `return_data`, so this is not a new kind of failure, just more reads. For reference:
  - SeaweedFS #12917 added hedged reads for chunks in `weed/util/http`: when a location is silent past 200 ms (headers) or 100 ms (body), ask the next location, at most twice, with a budget of about 10% of reads. The Rust client `sw-client` the engine uses has no such mechanism; it tries one location at a time with a 10-second timeout.
  - Qdrant reads raw vectors to rescore and has `read_fan_out_delay_ms`: it sends an extra request to another replica when the first is slower than the threshold.
  - Milvus keeps in-memory replicas on several query nodes; on an error the proxy refreshes its cache and resends to another node.
  - Weaviate rescores PQ with raw vectors on disk. None of these engines silently returns results scored only by PQ codes when reading raw vectors fails; Qdrant skips rescoring only when the request asks it to.
  - Read errors cannot simply become `UNAVAILABLE`. The gateway treats every `codes.Unavailable` as a lost connection to the engine (`isTransportError` in `discovery.go`): it calls `d.reset(c)`, marks a healthy engine as broken, drops the connection, moves traffic to another engine (losing the old engine's warm cache), then retries once at once on that engine, which reads the same failing volume. The engine already returns `UNAVAILABLE` for some errors that are not lost connections (`open_status` on a table open error, `pin_status` when the version was replaced, `read_deadline` when a first page runs past its deadline), so this problem already exists.
  - Proposed direction, in a separate PR for the read path:
    - Put hedged reads and temporary avoidance of timed-out locations in `sw-client`; this helps every read of the engine and the worker.
    - The engine marks storage-layer errors in the gRPC error metadata (for example a `weed-vector-error: storage` trailer), without changing `vector.proto`. `isTransportError` ignores errors with this marker: no `reset`, no immediate retry at the gateway; `vectorErr` returns 503 with `Retry-After` so clients retry with backoff.
    - Do not return unrefined results, and do not fall back to an exact scan, since that reads the same fragments, and more of them.

## Out of scope

HNSW, IVF_SQ and IVF_RQ (Lance 10 has them; left for a later design), 4-bit PQ, choosing the index type per index through the API, and per-request recall or refine parameters in the S3 Vectors API. Write durability (fsync) applies to every Lance write, not just PQ, and is discussed in another PR. The shared read-path changes (hedged reads, storage error marking, a deadline for unpaged queries, separate gateway concurrency limits) are also separate PRs, even though they come before making `auto` the default. Queries falling back to an exact scan on their own when an index file is missing or corrupt is not part of this design either. Monitoring recall in production is the job of the admin's monitor; this design only exports the `index_queries_total{index_type}` and `refine_vectors_total` metrics for the admin to use. Everything that belongs to the Enterprise edition is out of scope too: building and converting sharded tables (`build_index_task`, `plan_index`, the shard naming convention), the per-shard row floor, Enterprise CI gates and performance measurements, and running IVF_PQ on clusters with Enterprise engines.
