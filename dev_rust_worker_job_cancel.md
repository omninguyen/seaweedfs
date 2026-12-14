# Implementation plan: cancelling execution jobs on the Rust worker

This plan turns [`design-rust-worker-job-cancel.md`](design-rust-worker-job-cancel.md) (the "design") into a sequence of pull requests. It says which code changes in which PR, the order they land in, how each PR is tested, and what must be true before the next one starts. Why each choice was made lives in the design and is not repeated here; section names in this plan point back to it.

**Baseline.** `origin/master` at `6617bd1`. Nothing under `seaweed-worker/`, `weed/admin/plugin/` or `weed/pb/plugin.proto` has changed since `8fbf389c`, the commit the design's permalinks pin, so every design reference still holds. Re-check this before starting each PR:

```bash
git diff --stat 8fbf389c origin/master -- seaweed-worker weed/admin/plugin weed/pb/plugin.proto
```

## Overview

| PR | Design step | Scope | Crates / files | Depends on | Size |
| --- | --- | --- | --- | --- | --- |
| 1 | 1c | `Upload::finish` in a detached task, a shared `TaskTracker`, the `CreateOutcomeUncertain` marker | `lance/src/direct_read.rs` | none | S |
| 2 | 1a (prep) | Extract the stream's message handling into a testable `Session`, no behavior change | `core/src/stream.rs` | none | M |
| 3 | 1a | Per-execution cancellation in core: registry, tokens, `CancelRequest`, at-capacity refusal, `ScopedSender`, one final message, `CancelMode`, `drop_on_cancel`, `running_work`, immediate heartbeats, metric labels. Every Lance handler declares its mode | `core/src/*`, `lance/src/jobs/*` (one method each) | 2 | L |
| 4 | 1a | `Shutdown` with ack and grace wait, and `main` builds its own runtime with `worker_threads >= 2`, tracker wait and `shutdown_timeout` | `core/src/stream.rs`, `lance/src/main.rs` | 1, 3 | S |
| 5 | 1a | Cooperative stop points in `lance_cleanup_versions` (cleanup and purge), and the review of `lance_compact`, `lance_metadata_index`, `lance_text_index` | `lance/src/jobs/cleanup.rs`, `jobs/purge.rs`, the reviewed handlers | 3 | M |
| 6 | 1b | `build_cancellable`, `JobProgress`, the blocking-thread build with progress forwarding, commit reconciliation, for `lance_vector_index` and the retrain path of `lance_optimize_indices` | `lance/src/vector_index.rs`, `jobs/vector_index.rs`, `jobs/indices.rs`, new `jobs/progress.rs` | 1, 3 | L |
| 7 | 2 (optional) | Admin keeps a job's `dedupe_key` while a worker lists it | `weed/admin/plugin/plugin_scheduler.go` | 3 deployed | S |

```mermaid
flowchart LR
    PR1[PR 1: Upload::finish + TaskTracker] --> PR4[PR 4: Shutdown + runtime]
    PR2[PR 2: Session refactor] --> PR3[PR 3: core cancellation]
    PR3 --> PR4
    PR3 --> PR5[PR 5: cleanup/purge + other job types]
    PR3 --> PR6[PR 6: lance_vector_index build]
    PR1 --> PR6
    PR3 -.deployed.-> PR7[PR 7: admin dedupe, optional]
```

PR 1 and PR 2 can be worked on in parallel. PR 5 and PR 6 can be worked on in parallel once PR 3 is merged.

### Safe default for job types not yet reviewed

The design puts every unreviewed Lance job type in Drop mode from step 1a, and asks that `lance_compact`, `lance_metadata_index` and `lance_text_index` be reviewed before 1a merges. This plan proposes one change to the order, so that PR 3 does not wait on those reviews:

- A handler in Cooperative mode that never reads its token behaves exactly as today: it runs to the end and reports its real result. It still gets the new `WorkerAcknowledge`, its slot and its `running_work` entry.
- So in PR 3, every Lance handler that has not been reviewed as droppable returns `CancelMode::Cooperative` and reads no token. Only `lance_sort`, which the design already reviewed as droppable, returns `Drop`.
- PR 5 and PR 6 then add stop points per job type, or switch a reviewed job type to `Drop`.

This needs the reviewers' agreement, since it changes the design's rollout order (see Decisions to confirm).

| Job type | Mode in PR 3 | Final mode | Changed in |
| --- | --- | --- | --- |
| `lance_vector_index` | Cooperative, no stop points | Cooperative with stage stop points | PR 6 |
| `lance_optimize_indices` | Cooperative, no stop points | Cooperative, retrain via `build_cancellable`, the other two branches inside `drop_on_cancel` | PR 6 |
| `lance_cleanup_versions` | Cooperative, no stop points | Cooperative, a token check before `cleanup_old_versions` and per purge step | PR 5 |
| `lance_sort` | Drop | Drop | PR 3 |
| `lance_compact`, `lance_metadata_index`, `lance_text_index` | Cooperative, no stop points | Whatever the review in PR 5 decides | PR 5 |

## PR 1: `Upload::finish` survives a drop (design step 1c)

**Goal.** Dropping `Upload::finish` mid-await no longer strands chunks, and every detached write task can be waited for at shutdown. Independent of every other PR, and safe to ship alone.

Changes in `seaweed-worker/crates/lance/src/direct_read.rs`:

1. Add `tokio-util = { version = "0.7", features = ["rt"] }` to `[workspace.dependencies]` in `seaweed-worker/Cargo.toml` (0.7.19 is already in `Cargo.lock`, so no new crate is downloaded), and `tokio-util.workspace = true` to `crates/lance/Cargo.toml`.
2. A process-wide tracker: `pub fn write_tasks() -> &'static TaskTracker`, backed by a `static OnceLock<TaskTracker>`. `main` reaches it through this function in PR 4.
3. Split `Upload::finish` (around line 1421) at `std::mem::take(&mut state.chunks)`:
   - The part before stays in `finish`: mark `done`, take the chunks, build the `Entry`.
   - The part after becomes `async fn create_entry(store, path, dir, name, entry, chunks, exclusive) -> Result<PutResult>`, taking owned or cloned values (`self.store` is shared; clone it and the path). `finish` spawns it with `write_tasks().spawn(..)` and awaits the `JoinHandle`. A `JoinError` maps to an object-store `Generic` error.
4. `Drop for Upload` (line 1621) spawns its `discard` task through `write_tasks()` instead of `runtime.spawn`. Keep the `Handle::try_current()` check: the tracker's `spawn` needs a runtime too.
5. `pub struct CreateOutcomeUncertain` (implements `Display` and `std::error::Error`) is attached as the source of the error in exactly the two branches that keep chunks: the failed `lookup` (line 1477) and `outcome_uncertain(&err)` (line 1489). It is the marker the design's reconciliation reads in PR 6. Add a helper `pub fn is_create_outcome_uncertain(err: &(dyn Error + 'static)) -> bool` that walks `source()` and calls `downcast_ref` at each level.

Tests, in the existing `mod tests` of `direct_read.rs` that already has a fake `Source` (`struct Fake`, line 1746):

| Design test | Test |
| --- | --- |
| 36 | Start `finish`, drop its future while the fake's `create` is blocked on a `Notify`, release `create` with a refusal: the chunks are discarded (`Fake` records the discards) |
| 37 | Same, but `create` succeeds: the entry exists and nothing is discarded |
| (new) | A `lookup` failure and an uncertain create both return an error for which `is_create_outcome_uncertain` is true; a plain refusal does not |
| (new) | `write_tasks().close(); write_tasks().wait()` returns only after a pending `create_entry` finishes (use a fresh tracker in the test, not the global one, by making `create_entry` take `&TaskTracker`) |

**Done when:** `cargo test --release -p weed-lance-worker direct_read` passes, and the existing `drop_tests.rs` still passes.

## PR 2: a testable `Session` (design step 1a, preparation)

**Goal.** Today `serve_once` mixes the gRPC connection with the handling of each message, so nothing short of a live admin can drive it. Every core test in the design (1–20) needs to send admin messages and read what the worker sends back. This PR only moves code; behavior does not change.

Changes in `seaweed-worker/crates/core/src/stream.rs`:

1. `struct Session { registry: Registry, sender: StreamSender, slots: Slots, metrics: Metrics, options: WorkerOptions }`, built in `serve_once` after the `Hello` is sent.
2. `fn handle(&self, message: AdminToWorkerMessage) -> Result<Option<Outcome>>`: the body of today's `match message.body`. It stays synchronous: everything slow is already spawned (`spawn_preview`, `spawn_detection`, `spawn_execution`). `Hello` handling keeps returning an error when admin rejects the worker.
3. `serve_once` becomes: connect, send `Hello`, build the `Session`, spawn the heartbeat, then `while let Some(m) = inbound.message().await? { if let Some(o) = session.handle(m)? { ...; return Ok(o) } }`.
4. A test helper in `mod tests`: `fn session(handlers) -> (Session, mpsc::UnboundedReceiver<WorkerToAdminMessage>)` and `async fn next_body(rx) -> Body` with a timeout, plus a scriptable `TestHandler` (its `execute` waits on a `Notify`, records whether it ran, can send `JobCompleted` then keep awaiting, and so on).

Tests: the two existing `Slots` tests stay. Add one test that sends `RequestConfigSchema` through `Session::handle` and reads the `ConfigSchemaResponse`, to prove the harness works.

**Done when:** `cargo test --release -p seaweed-worker-core` passes and the diff of `serve_once`'s behavior is nil (same messages, same order).

## PR 3: per-execution cancellation in core (design step 1a)

**Goal.** Everything in the design's "Core design" and "Heartbeat lists `running_work`" sections, except `Shutdown` (PR 4).

### New code in `seaweed-worker-core`

Add `tokio-util.workspace = true` to `crates/core/Cargo.toml`.

**`src/executions.rs` (new).** The registry from Registry and token hierarchy.

- `Running` exactly as in the design, plus `started: Instant`.
- `Executions` with:
  - `register(running) -> RunningGuard`: inserts under `request_id`, bumps a `watch::Sender<usize>` count, calls `notify_one()` on the heartbeat `Notify`. `RunningGuard::drop` removes the entry, lowers the count and notifies again, so an entry is removed even if the task panics.
  - `mark_listed(request_id)`: for detections, called once their slot is held. Executions are registered already listed, since they only register after `try_acquire_owned` succeeds.
  - `cancel(target_id, kind, reason) -> usize`: the four steps of Handling `CancelRequest`. A `request_id` match first, then a scan for non-empty `job_id`. Returns the number of entries cancelled.
  - `set_progress(request_id, percent, stage)`.
  - `running_work() -> Vec<RunningWork>`: only entries with `listed = true`, in the field mapping of the heartbeat table.
  - `count() -> watch::Receiver<usize>`, used by PR 4.
- **Drop order.** In each spawned task, bind the permit first and the guard second (`let _permit = permit; let _guard = guard;`). Locals drop in reverse order, so the entry leaves `running_work` before the slot is freed, which keeps the "a worker counts a job before it lists it" invariant.

**`src/cancel.rs` (new).**

- `pub struct Canceled { reason: String }` and `pub fn canceled() -> anyhow::Error`. `pub fn is_canceled(&anyhow::Error) -> bool`.
- `pub struct OutcomeUnknown` (an error context marker) and `pub fn is_outcome_unknown(&anyhow::Error) -> bool`.
- `pub enum CancelMode { Drop, Cooperative }`.
- `pub async fn drop_on_cancel<T>(token, fut) -> Result<T>`, as in the design.
- `fn decide(mode, outcome: HandlerOutcome, token_cancelled: bool, handler_sent: Option<bool>) -> Decision`: the Result reporting rules as one pure function. `Decision` says whether core sends a `JobCompleted`, with which `success` and `error_message`, and which metric `result` (`ok`, `failed`, `canceled`, `unknown`). Keeping it pure makes the rule order table-testable.

**`src/senders.rs`.**

- `ExecutionSender::cancellation()` with its default, as in the design.
- `ScopedSender<'a>` wrapping `MeteredSender<'a>`, holding the `Executions`, the `request_id`, the token and `sent: Mutex<Option<bool>>`. It implements `ExecutionSender` (records `sent` **before** calling the inner sender, updates progress in the registry) and `DetectionSender` (records `DetectionComplete` the same way).

**`src/registry.rs`.** `JobHandler::cancel_mode()` with the `Drop` default.

**`src/lib.rs`.** Export `executions`, `cancel`, and re-export `CancelMode`, `canceled`, `drop_on_cancel`, `OutcomeUnknown`, `CancellationToken`.

### Changes in `stream.rs`

1. **Token hierarchy.** `run_with_metrics` creates the root `CancellationToken`, the `Executions` and the heartbeat `Arc<Notify>` next to `Slots`, and passes them to each `serve_once`. `serve_once` makes `stream_token = root.child_token()` and cancels it on every exit path (a `DropGuard` from `tokio_util::sync` does this, including on `?`).
2. **`spawn_execution`**, now partly synchronous on the receive loop:
   - Look up the handler. An unknown job type keeps today's behavior.
   - `Arc::clone(&slots.execution).try_acquire_owned()`. On `Err`, send `JobCompleted { success: false, error_message: "executor is at capacity" }` and return. Use that exact string: the admin matches it.
   - Register a `Running` (`listed = true`, token = `stream_token.child_token()`) and `notify_one()`.
   - `tokio::spawn` the task: build `MeteredSender` and `ScopedSender`, run `registry.observe` plus the handler per the handler's `cancel_mode()` (Drop mode: `select! { biased; .. }` as in the design, with `observe` inside the cancellable branch), then apply `decide(..)`, send core's `JobCompleted` only if `decide` says so, record the metric, and drop the guard and then the permit.
3. **`spawn_detection`.** Register before `tokio::spawn` (`listed = false`). Inside the task, `select!` between `slots.detection.acquire_owned()` and `token.cancelled()`, then `mark_listed`, then run the handler in Drop mode with the same one-final-message rule. On cancel, send `DetectionComplete { success: false }` unless the handler already sent one.
4. **`CancelRequest`.** Replace the `warn!` with `executions.cancel(..)` and send `WorkerAcknowledge { request_id: <the cancel message's request_id>, accepted, message }` with the Go worker's strings. An empty `target_id` gives `accepted = false`, `"cancel target is required"`.
5. **Heartbeat.** `spawn_heartbeat` takes the `Executions` and the `Notify`. The loop becomes `select! { _ = ticker.tick() => {}, _ = notify.notified() => {} }`, and `running_work` comes from `executions.running_work()`. The slot gauges stay as they are.
6. **Metrics.** No new series: `job_finished` and `detection_finished` already take a `result` label; the new values are `canceled` and `unknown`. Document them in the metrics help text.

### Lance handlers in this PR

One method per handler, following the safe-default table above: `fn cancel_mode(&self) -> CancelMode { CancelMode::Cooperative }` everywhere except `lance_sort`. No other Lance change.

### Tests (in `stream.rs`, `executions.rs`, `cancel.rs`, `senders.rs`)

| Design test | What to assert |
| --- | --- |
| 1, 2, 3 | Ack contents and `JobCompleted` with `canceled: <reason>`, `execution_used() == 0` afterwards; by `request_id`, by `job_id`, unknown target |
| 4 | With 1 slot, the second `ExecuteJobRequest` gets `"executor is at capacity"` at once, and its handler never runs |
| 5 | `running_work` carries `work_id = job_id`, progress and stage. Property check: over a run of random register, progress and finish steps, listed `EXECUTION` entries never exceed `execution_used()` |
| 6, 14 | Closing the stream cancels the token. A Cooperative handler that ignores its token is still listed by a second `Session` sharing the same `Executions` until it returns |
| 7, 8, 9 | Cooperative: `Ok` after cancel reports success; another error after cancel reports `canceled`; an `OutcomeUnknown` error reports `commit outcome unknown` with `result="unknown"` |
| 10 | `CancelRequest` handled right after `ExecuteJobRequest` (two `handle` calls, no yield in between) is `accepted` |
| 11 | Double cancel; two attempts with one `job_id`, the old one exits first, then a cancel by `job_id` still finds the new one |
| 12, 13 | Empty target with a running detection; cancelling a running detection and one waiting for its slot |
| 15, 19, 20 | Exactly one final message: Drop handler sends success then is dropped; same for detections; stream closed, `send_completed` fails, metric still `ok` |
| (new) | `decide` table test covering every row of the Result reporting rules, in order |
| (new) | `lance_sort` is the only Lance handler with `CancelMode::Drop` (guards the safe default) |

**Done when:**

- `cargo test --release --workspace` passes.
- `cargo clippy --workspace --all-targets -- -D warnings` is clean on the touched crates (CI has clippy commented out, so run it by hand).
- Manual check against `weed mini` with the admin UI: start a `lance_vector_index` job, expire it, and see the `WorkerAcknowledge` in the admin log and the job listed on the worker in the UI until the build ends (it still runs to the end in this PR).

## PR 4: `Shutdown` and the runtime (design step 1a)

**Goal.** The design's "Stopping the worker" section.

Changes:

1. `stream.rs`, `Shutdown` arm of `Session::handle`: send `WorkerAcknowledge { accepted: true, message: "shutdown acknowledged" }`, cancel the stream token, and return a new `Outcome::Draining(grace)`, with `grace = 10s` when `grace_period_seconds <= 0`.
2. `serve_once`, on `Draining`: keep the heartbeat task running; `timeout(grace, count.wait_for(|n| *n == 0))`; then `tracker.close()` and `timeout(remaining, tracker.wait())`; then abort the heartbeat and return `ShutdownRequested`. Today the heartbeat is aborted first; move that to the end. The tracker comes in through a new `WorkerOptions` field or a `run_with_metrics` argument, so `core` does not depend on `lance`.
3. `lance/src/main.rs`: replace `#[tokio::main]` with a `fn main()` that builds `Builder::new_multi_thread().worker_threads(n.max(2)).enable_all()`, `n` from `std::thread::available_parallelism()`. After `run_with_metrics` returns for any reason: `runtime.block_on(timeout(10s, write_tasks().wait()))` after `write_tasks().close()`, then `runtime.shutdown_timeout(Duration::from_secs(10))`, then return the result.

Tests:

| Design test | What to assert |
| --- | --- |
| 16 | Ack, token cancelled, `serve_once` returns within the grace period |
| 18 | `grace_period_seconds = -5`, the last execution ends after 1 s: drain returns after about 1 s, not 10 s (use `tokio::time::pause` and `advance`) |
| 17 | A pending tracked task delays the return until it finishes, bounded by the grace period |

**Done when:** tests pass, and on a 1-CPU container (`taskset -c 0`) the worker still answers heartbeats while a handler busy-loops on a worker thread.

## PR 5: `lance_cleanup_versions` and the other job types (design step 1a)

**Goal.** The design's "Review of the other job types" table.

`jobs/cleanup.rs`:

- Regular cleanup branch (around line 368): `if sender.cancellation().is_cancelled() { return Err(canceled()) }` right before `cleanup_old_versions`, then let it run to the end. No `drop_on_cancel` here.
- Purge branch, `execute_purge` (line 411): pass `&sender.cancellation()` into `purge::purge`.

`jobs/purge.rs`:

- `purge` and `rebuild` gain a `cancel: &CancellationToken` parameter. It is named `cancel` because `purge` already takes a `token: &str`, the purge token.
- In `rebuild`, check `cancel` before each step and wrap `compact_files`, `optimize_indices`, `rebuild_scalar_indices` and the `PURGE_REBUILT_KEY` update in `drop_on_cancel`. `cleanup_old_versions` inside `purge` gets a check before it and then runs to the end.
- Update the three test callers with `&CancellationToken::new()`: `drop_tests.rs:313`, `jobs/text_index.rs:1165`, `tests/purge.rs:332`.

Review of `lance_compact`, `lance_metadata_index` and `lance_text_index`:

- For each handler, list every write and commit it makes and what a drop between any two of them leaves behind, the way the design's table does for `lance_sort` and cleanup. Record the result as a new row in the design's table (a small doc PR, or part of this PR).
- Droppable: switch to `CancelMode::Drop`. Not droppable: stay Cooperative and add token checks before each long step, wrapping the droppable steps in `drop_on_cancel`.
- `metadata_index` and its `recovery_floor` chain need the most care. If its review is not done, it simply stays in the safe default.

Tests:

| Design test | What to assert |
| --- | --- |
| 35 | Local dataset (the `drop_tests.rs` style): cancel during `compact_files` gives `canceled` with no `PURGE_REBUILT_KEY`, and a second `rebuild` does the work; cancel during `cleanup_old_versions` lets it finish |
| (new) | Cleanup with a token cancelled before the call returns `canceled` and removes nothing |
| (new) | One test per job type switched to Drop, dropping at the step the review called risky and checking the next run recovers |

## PR 6: cancellable build for `lance_vector_index` and retrain (design step 1b)

**Goal.** The design's "Safe cancellation in `lance_vector_index`" and "Progress reporting during the build" sections. This is where the user-visible change lands.

### `src/vector_index.rs`

- `pub struct BuildRequest { column, name, partitions, metric: DistanceType, replace, job_id }`.
- `pub struct CommitAttempted { pub uuid: Uuid }`, a context marker.
- `pub async fn build_cancellable(dataset, req, progress: Arc<JobProgress>) -> Result<(Dataset, Uuid)>`, as written in the design. Pin the imports to what Lance 10.0.0 exports (`lance::dataset::transaction::{Operation, TransactionBuilder}`, `lance::dataset::{CommitBuilder, WriteDestination}`); `jobs/sort.rs:527` already uses the same commit path.
- Split today's `optimize`:
  - `pub async fn retrain_request(dataset, column) -> Result<BuildRequest>`: today's retrain checks (sharded `bail!`, IVF_FLAT only), partitions for the current rows, and the metric `settings.metric.unwrap_or_else(|| distance_metric(..))`.
  - `optimize` keeps only the non-retrain delta/merge branch.
- `build` and `build_with` stay for `drop_tests.rs:217` as a thin wrapper over `build_cancellable` with a never-cancelled token, or the test moves to the new function. `build_with` loses its `create_index` body.

### `src/jobs/progress.rs` (new)

- `pub struct JobProgress { token: CancellationToken, tx: watch::Sender<ProgressState> }` implementing `lance_index::progress::IndexBuildProgress` (`stage_start(stage, total, unit)`, `stage_progress(stage, completed)`, `stage_complete(stage)`, all async and returning `lance_core::Result`). Each method returns an error with the message `"canceled"` when the token is cancelled, and otherwise updates the `watch`. Map the error to `lance::Error`'s generic/IO variant that `lance_index` passes through, and check it does arrive at `execute_uncommitted`'s caller.
- `fn percent(state) -> (f64, String)`: the stage-to-percent table, monotonic, with `train_ivf` capped at 1.
- A send throttle: send when the stage changes or at least 5 s after the last send.
- `pub async fn run_build(sender: &dyn ExecutionSender, ids, dataset, req) -> Result<(Dataset, Uuid)>`: the `spawn_blocking(move || handle.block_on(build_cancellable(..)))` plus the forwarding loop exactly as in the design (no `?` on `send_progress` or `changed()`).
- `pub async fn reconcile(err, reopen: impl Future<Output = Result<Dataset>>, uuid) -> Reconciled`: the five reconciliation cases. `Reconciled::Committed(Dataset)` resumes the success path; `NotCommitted(err)` returns the original error; `Unknown(err)` returns it with `OutcomeUnknown` attached. `DropGuard` is recognized from the object-store error's `store: "DropGuard"`, `NotFound` on reopen the same way, and `CreateOutcomeUncertain` with PR 1's `is_create_outcome_uncertain`.

### Handlers

- `jobs/vector_index.rs::execute` (line 245):
  - after opening the table and counting rows, check the token;
  - replace the `build(..)` call with `run_build(..)`, reconciling on a `CommitAttempted` error by reopening through `dataset::open`;
  - put the returned dataset back into `table`;
  - send `JobCompleted` exactly as today.
- `jobs/indices.rs::execute` (line 257):
  - retrain: `retrain_request` then `run_build` then reconcile, then the existing success path (`after`, `rows_indexed`, `retrained = true`) on the new dataset;
  - the other two branches: a token check, then `drop_on_cancel(token, optimize(..))` and `drop_on_cancel(token, optimize_indices(..))`.

### Tests

Lance tests run on local datasets in a temp directory, the way `drop_tests.rs` does. Failure injection uses a `WrappingObjectStore` like its `DropOnFirstWrite`. Handler-level checks that need `dataset::open` run with the live-namespace tests (`WEED_LANCE_NAMESPACE`); they skip without one.

| Design test | How |
| --- | --- |
| 21, 22, 27 | A `JobProgress` whose token is cancelled from inside a chosen callback (`stage_start("shuffle")`, after `stage_complete("merge_partitions")`, or during `load_indices` via a wrapper that cancels on the first index-metadata read): `canceled`, version unchanged, no index |
| 23, 32 | A wrapper that writes the manifest and then returns an error: `reconcile` finds the `uuid`, the success path runs once |
| 24 | Same, and the reopen fails: `OutcomeUnknown` |
| 25, 26 | `replace = true` on a table with `vector_idx`; a refused manifest put vs. one whose error carries `CreateOutcomeUncertain`; check the marker survives `CommitBuilder::execute` |
| 28 | `build_cancellable` vs. `create_index` on two copies of one table, including a concurrent commit in between: the same index, the transaction carries `job_id` |
| 29 | `#[tokio::test(flavor = "multi_thread", worker_threads = 2)]`, a table big enough for k-means to take a few seconds: a progress update in 10–40 reaches a recording sender before `train_ivf` completes |
| 30 | The sender fails every send from some point on (stream closed): `run_build` still returns only after the build |
| 31 | Retrain a `Cosine` index on a column without `distance_metric` metadata: still `Cosine` |
| 33 | `DropGuard` during the build: original error, not `OutcomeUnknown` |
| 34 | Cancel during the non-retrain `optimize_indices` branch: `canceled` at the next `await` |
| 38 | `percent` is monotonic, stays within 0–100, and caps `train_ivf` |

**Done when:**

- Unit tests pass.
- The live-namespace suite passes.
- Stage timings are measured on 50,000 and 1,000,000 rows and the percent ranges adjusted. Put the measured numbers in the PR description.

## End-to-end and release checks (after PRs 1–6)

Run against `weed mini` with the admin and the Rust worker, and add the scripted ones to `test/s3tables/lifecycle` (`lance_lifecycle_test.go` already drives `cargo test -p weed-lance-worker --test lifecycle`):

| Design test | Check |
| --- | --- |
| 39 | About 200,000 vectors with `execution_timeout_seconds = 30`: the admin shows `canceled`, the worker frees its slot, the table has no index, and a later detection builds it |
| 40 | Expire during `shuffle`: the admin shows `failed` (the expire endpoint marks the run failed first), cancel delay at most one batch |

Release notes: the design's three behavior changes in Compatibility and rollout, plus the new `result` label values `canceled` and `unknown`.

**Watch after deploy:**

- `SeaweedFS_worker_jobs_total{result="canceled"}` and `{result="unknown"}`.
- The admin log for `WorkerAcknowledge` with `accepted = false` (should be rare: a cancel for a job that already ended).
- Jobs closed by `orphanedExecutionMisses` right after worker restarts.
- No admin UI slot shown as "unitemized work" for a Rust worker.

**Rollback:** redeploy the previous worker image. The worker keeps no state, and PRs 1–6 do not touch the admin.

## PR 7: admin dedupe on `running_work` (design phase 2, optional)

Only after PRs 3 and 6 are deployed and the remaining waste is measured, per the design's open question.

- `weed/admin/plugin/plugin_scheduler.go`, `filterProposalsWithActiveJobs` (line 1864): collect `job_id`s from every worker's last heartbeat where `kind == WORK_KIND_EXECUTION` and `job_type` matches, map them to `DedupeKey` through `r.jobs`, and treat those keys as active.
- Go unit test next to the existing scheduler tests: a `canceled` job still listed by a worker blocks a new proposal with the same `dedupe_key`; once unlisted it does not. Also a job missing from `r.jobs` does not block (the accepted limitation).
- Design test 41 as an E2E check with two workers.

## Follow-ups outside the code

- Update the IVF_PQ design in PR #49: a dropped stream cancels the build (the design's first settled question).
- Update `seaweed-worker/README.md`: cancellation, the new metric label values, `--max-concurrency` and the at-capacity refusal.
- Turn on `cargo clippy` and `cargo fmt --check` in `rust-worker-tests.yml` once the touched crates are clean. Optional, but PR 3 adds enough concurrency code that lints are worth having.

## Decisions to confirm before starting

- [ ] **Safe default in PR 3:** unreviewed Lance job types start as Cooperative with no stop points (today's run-to-end behavior), instead of Drop as the design's rollout table says. This lets PR 3 merge before the reviews in PR 5.
- [ ] **PR 2 as its own PR:** a pure refactor makes PR 3 smaller to review. The alternative is to fold it into PR 3.
- [ ] **Where the shutdown tracker comes from:** core receives a `TaskTracker` from `main` (this plan), rather than core owning a global one that `lance` imports.
- [ ] **Phase 2 timing:** unchanged from the design's open question; this plan assumes it waits for measurements.
