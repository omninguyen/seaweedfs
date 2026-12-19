# Design: cancelling execution jobs on the Rust worker (`lance_vector_index`)

## Summary

The Rust worker (`seaweed-worker`) will actually stop a job when the admin sends a `CancelRequest`, as the Go worker already does. Today it only logs the request and keeps going, so an index build the admin cancelled still runs to the end. The admin then ignores the late result of that run.

Key decisions:

- **Cancellation lives in core and applies to every job type.** Each execution has a `CancellationToken`, looked up by `request_id` and `job_id`. The execution is registered on the stream's receive loop, before the task is spawned, so a `CancelRequest` that arrives right after still finds it. On a `CancelRequest`, core cancels the token and returns `WorkerAcknowledge`. In the default mode (Drop), core drops the handler's future at its next `await`. The worker never leaves an execution waiting for a slot: when it is at capacity it refuses at once, as the Go worker does. Each execution sends exactly one `JobCompleted`.
- **A handler that must report its commit result correctly stops cooperatively.** The handler picks Cooperative mode via `JobHandler::cancel_mode()`. In this mode core does not drop the future; it only cancels the token, then reports the real result the handler returns. The token reaches the handler through `ExecutionSender`. The new method has a default implementation, so existing handlers need no change.
- **The heartbeat lists `running_work`** with `work_id = job_id`, as the Go worker does. This lets the admin know which jobs the worker is running, and resend cancels that did not arrive.
- **`lance_vector_index` uses Lance 10's `IndexBuildProgress`, in Cooperative mode.** It reports progress per stage, and returns an error to stop the build once the token is cancelled. The build is split from the commit (`execute_uncommitted`, then `CommitBuilder`), so the token is checked one last time right before the commit. The build runs on a blocking thread, so k-means does not block the stream and `train_ivf` progress still gets out. An index that was committed is always reported as a success.
- **The admin needs no change in phase 1.** Phase 2 (optional) holds a job's `dedupe_key` for as long as a worker still lists that job, so that two builds never run at once.

Code scope: `seaweed-worker/crates/core` (stream, senders, registry) and `seaweed-worker/crates/lance` (`main.rs`, `jobs/vector_index.rs`, `jobs/indices.rs`, `jobs/cleanup.rs`, `vector_index.rs`, `direct_read.rs`). All references are to `origin/master` at commit `8fbf389c`.

Each decision in the sections below has a **References on master** paragraph with permalinks to commit [`8fbf389c`](https://github.com/omninguyen/seaweedfs/commit/8fbf389cb6ea3d925399d29adc22391dc69c2a83) of `master`, so reviewers can check it. Lance is not in the repo: for points about Lance, the references point to where `Cargo.lock` pins version 10.0.0 and to that crate's source on docs.rs.

## Current state

The admin treats the run as finished while the worker keeps running it to the end. The current flow when a `lance_vector_index` run is cancelled:

1. The admin sends an `ExecuteJobRequest` with its own `request_id`, then waits for `JobCompleted` or for its 3600-second deadline (`weed/admin/plugin/plugin.go:894`, `plugin_scheduler.go:1583`).
2. The worker spawns a tokio task, acquires a semaphore slot, then calls `handler.execute()` (`seaweed-worker/crates/core/src/stream.rs:437`). The handler reports 10% progress exactly once, then calls `create_index`.
3. The run is cancelled in one of three ways:
   - Deadline: the admin marks the job `canceled` (`plugin_scheduler.go:1026`).
   - Manual expire via `POST /api/plugin/jobs/{jobId}/expire`: the admin marks it `failed`.
   - The stuck-job sweeper (24 hours, or 15 minutes if the worker is gone): also marks it `failed`.

   All three send a `CancelRequest` with `target_id = request_id`.
4. The worker logs `cancel requested … but is not implemented` (`stream.rs:259`) and keeps going. The task still holds its semaphore slot. The heartbeat reports `execution_slots_used = 1` but `running_work` is always empty (`stream.rs:351`).
5. When the build finishes (success or error), the worker sends `JobCompleted`. The admin ignores it because that run is already closed (`attemptEnded`, `plugin.go:1502`).
6. At the next detection, the `dedupe_key` has been released. The table can be proposed again while the old build is still running.

| Symptom | Consequence |
| --- | --- |
| `CancelRequest` has no effect | Up to 1 hour of CPU and IO wasted. The worker takes no other work meanwhile, since the default is `--max-concurrency 1` |
| Late result is ignored | The admin shows `canceled`/`failed` while the index may already be committed |
| `running_work` is empty | The admin does not know which job the worker is running. A held-back cancel (`resendUndeliveredCancels`) is never resent |
| Progress is reported only once | The admin UI sits at 10% for the whole build |
| `dedupe_key` is released early | With a second worker, two builds can run on the same table. Lance rejects the later commit because of the index-name conflict, so that build's work is wasted |

The Go worker already has what the Rust worker lacks (`weed/plugin/worker/worker.go`):

- `setWorkCancel` keyed by `request_id` and `job_id`.
- `cancelWork` on `CancelRequest`, followed by `WorkerAcknowledge`.
- `running_work` in the heartbeat, with `WorkId = job_id`.

## Goals and non-goals

Goals:

1. A `CancelRequest` for a running execution stops it. The worker then frees the slot and sends `WorkerAcknowledge`. The worker never leaves an execution waiting for a slot: when at capacity it refuses at once, as the Go worker does.
2. Cancelling never leaves a half-built index. If cancelled before the commit, the table stays at its old version. If cancelled during the commit, the table is at one of the two valid versions.
3. The reported result matches the real state of the table: a committed index is never reported as `canceled`.
4. The heartbeat lists every running execution, in exactly the format the admin already reads from the Go worker.
5. `lance_vector_index` reports progress per Lance stage, and can stop at the boundaries between stages.
6. No change to the `weed/pb/plugin.proto` proto. Phase 1 does not change the admin.

Non-goals:

- **Interrupting k-means training midway.** Lance 10 runs `train_kmeans` synchronously with rayon inside an async function, and ignores errors returned by the progress callback during the `train_ivf` stage. So cancellation takes effect only after this step finishes.
- **Resuming from where it stopped.** A cancelled build starts over from scratch.
- **Removing leftover index files immediately on cancel.** That is still left to `lance_cleanup_versions`, with `delete_unverified: false`.
- **Keeping a job alive across a lost connection to the admin.** See the Core design section and the settled questions.
- **Detailed progress for job types other than `lance_vector_index`.** They are cancelled in core, in Drop mode, except `lance_optimize_indices` and `lance_cleanup_versions`, which have their own stop points (see Review of the other job types). Per-stage progress exists only in `lance_vector_index` and the retrain path of `lance_optimize_indices`, because both paths share `build_cancellable`.

## Core design: per-execution cancellation

Core keeps a registry of running executions. Each execution has a `CancellationToken` (crate `tokio-util`, added as a direct dependency of `seaweed-worker-core`). Cancellation happens in `spawn_execution`, so every job type can be stopped without changing its handler. How it stops depends on the handler's cancel mode; see Two cancel modes.

**References on master:**

- [`weed/plugin/worker/worker.go:584`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L584): the Go worker attaches each execution's cancel function under both `request_id` and `job_id` (`setWorkCancel`, [line 863](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L863)).
- [`weed/plugin/worker/worker.go:890`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L890): `cancelWork` cancels by either of the two ids.
- [`weed/admin/plugin/plugin_monitor.go:270`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L270): the admin targets `request_id`, and uses `job_id` when there is no `request_id`.
- [`seaweed-worker/crates/core/src/stream.rs:412`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L412): the Rust worker's `spawn_execution`, where cancellation goes.

### Registry and token hierarchy

```rust
// seaweed-worker/crates/core/src/executions.rs (new)
pub struct Running {
    pub request_id: String,
    pub job_id: String,
    pub job_type: String,
    pub kind: WorkKind,              // EXECUTION or DETECTION
    pub token: CancellationToken,
    pub listed: bool,                // true once a slot is held: only then is it in running_work
    pub progress: f64,
    pub stage: String,
    pub cancel_reason: Option<String>,
}

#[derive(Clone, Default)]
pub struct Executions(Arc<Mutex<HashMap<String, Running>>>); // key: request_id
```

The registry has a single map, keyed by `request_id`. There is no secondary `job_id -> request_id` map, for two reasons:

- Detections have no `job_id` (empty string). Several detections running at once would overwrite each other under the key `""`, and a `CancelRequest` with an empty `target_id` could cancel the wrong one. The Go worker skips empty keys in both directions: on registration and on cancel.
- The admin retries a job with the same `job_id` and a new `request_id`. If the old attempt is still stuck in `train_kmeans`, the new attempt overwrites the `job_id` mapping, and when the old attempt exits and removes that mapping, the new attempt loses its mapping too.

Cancelling by `job_id` therefore scans the whole map (see Handling `CancelRequest`). A worker has only a few executions at a time, so the full scan costs nothing.

**Lifetime across reconnects.** `Executions` and `heartbeat_notify: Arc<Notify>` are created once in `run_with_metrics`, in the same place as `Slots`, then passed to each `serve_once` call. They outlive a stream because `Slots` does too. If `Executions` were recreated for each stream, then after the worker reconnects while a build is still stuck in `train_kmeans`, the heartbeat would report `execution_slots_used = 1` with an empty `running_work`. The admin's `itemizesAll` would then be false again.

An execution from the old stream is still listed on the new stream until it fully stops, because it still holds its slot. Its token was cancelled along with the old stream's token. Its `JobCompleted` goes into the old stream's channel and is lost. The admin closes that job when it disappears from the heartbeat (`orphanedExecutionMisses`).

Tokens have three levels: the process root token, one token per stream (each `serve_once` call), and a child token per execution. When `serve_once` ends (the stream closes, or the admin sends `Shutdown`), the stream's token is cancelled, taking every execution of that stream with it. This is exactly what the Go worker does: jobs derive their context from `connCtx`. The admin assumes the same: "A worker drops the jobs of an admin stream that closed" (`orphaned_execution.go`).

**References on master:**

- [`weed/plugin/worker/worker.go:207`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L207): each connection to the admin has its own `connCtx`.
- [`weed/plugin/worker/worker.go:299`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L299) and [line 583](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L583): admin messages are handled with `connCtx`, and the job's context derives from it. So when the stream closes, the job is cancelled.
- [`weed/admin/plugin/orphaned_execution.go:128`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/orphaned_execution.go#L128): the admin assumes "A worker drops the jobs of an admin stream that closed".
- [`seaweed-worker/crates/core/src/stream.rs:153`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L153) (`serve_once`) and [line 267](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L267) (`Shutdown`): where the stream's token is created and cancelled.
- [`seaweed-worker/crates/core/src/stream.rs:50`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L50): `Slots` is created once in `run_with_metrics`, outside the `serve_once` loop. `Executions` goes in the same place.
- [`weed/plugin/worker/worker.go:863`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L863) (`setWorkCancel`) and [line 890](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L890) (`cancelWork`): the Go worker skips empty keys.
- [`weed/admin/plugin/plugin_monitor.go:270`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L270): "A retry reuses the job id, so the request id is what names this attempt".

### Flow of one execution

Steps 1 and 2 run synchronously on `serve_once`'s receive loop, before `tokio::spawn`. Today `spawn_execution` spawns the task as soon as it receives the `ExecuteJobRequest`, and does everything else inside the task. If registration happened inside the task, a `CancelRequest` arriving right after on the same stream could be handled before the task runs, and get back `"cancel target not found"`. The Go worker likewise registers a detection's cancel function before running `go func()`.

1. **Hold a slot or refuse.** Core calls `Arc::clone(&slots.execution).try_acquire_owned()`, then moves the `OwnedSemaphorePermit` into the task. When there is no free slot, the worker immediately sends `JobCompleted { success: false, error_message: "executor is at capacity" }`, as the Go worker does. The admin recognizes this message: it puts the job back in the queue to retry later, and does not count it as a failure. So no execution ever waits for a slot without being listed in the heartbeat. Such an execution would lose a cancel the admin is holding to resend.
2. **Register** `Running` right after holding the slot, and only then `tokio::spawn`. Then send a heartbeat immediately, without waiting for the tick (see the heartbeat section).
3. **Run** inside the task, according to the handler's cancel mode:
   - Drop (default): `select! { biased; r = handler.execute(&request, &scoped) => r.into(), _ = token.cancelled() => Outcome::Canceled }`. The handler's branch comes first, so a handler that has finished wins when both are ready. The cancel branch drops the handler's future.
   - Cooperative: `handler.execute(&request, &scoped).await`. Core does not drop the future. The cancelled token is only a signal for the handler to stop at its own safe point.
4. **Finish**:
   - Report the result per Result reporting rules. If cancelled: `JobCompleted { success: false, error_message: "canceled: <reason>" }`. The admin will ignore this message because the run is already closed, but the worker still sends it so the flow matches Go. The `job_finished` metric gains the label `result="canceled"`.
   - **Each execution sends only one `JobCompleted`.** The handler sends `JobCompleted { success: true }` itself before returning `Ok`, and core sends only when the handler fails. In Drop mode, the handler may already have sent success and then be dropped at a later `await`, and the cancel branch would send a second, `canceled` message. So `ScopedSender` records whether the handler has sent `JobCompleted`, and core does not send its own when the handler already has. The metric then follows the `success` of the message the handler sent.
   - Then unregister, free the slot, and send a heartbeat.

```mermaid
sequenceDiagram
    participant A as Admin
    participant C as Core (stream.rs)
    participant H as Handler (lance_vector_index, Cooperative)
    A->>C: ExecuteJobRequest(request_id, job_id)
    C->>C: try_acquire: hold a slot (at capacity: reply "executor is at capacity"), register Running
    C->>H: execute(request, ScopedSender)
    C-->>A: WorkerHeartbeat(running_work: job_id)
    A->>C: CancelRequest(target_id)
    C->>C: look up registry, token.cancel()
    C-->>A: WorkerAcknowledge(accepted)
    H-->>C: JobProgress returns an error at a stage boundary, handler returns Err (core does not drop the future)
    C-->>A: JobCompleted(success=false, "canceled: <reason>")
    C->>C: unregister, free the slot
    C-->>A: WorkerHeartbeat (no jobs left)
```

For `lance_vector_index` (Cooperative), the build stops when `JobProgress` returns an error at the next stage boundary, or when the handler checks the token itself. If the cancel arrives before the commit step, the table stays at its old version. If the commit has finished, the job is reported as a success.

Detections still wait for a slot as they do today. A detection is registered synchronously on receipt, before `tokio::spawn`, and then waits for its slot inside the task, so it can be cancelled while waiting too. When cancelled, the worker sends `DetectionComplete { success: false }`, frees the detection slot, and the `detection_finished` metric uses the label `result="canceled"`. Detections follow the same one-final-message rule as executions. The handler sends `DetectionComplete` itself before returning `Ok`, and core sends when the handler fails. So the detection sender also records whether the handler has sent `DetectionComplete`, core does not send a second message, and `select!` also puts the handler's branch before the cancel branch. The admin does not hold detection cancels to resend, so the reason for step 1 does not apply to detections.

**References on master:**

- [`seaweed-worker/crates/core/src/stream.rs:420`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L420): the Rust worker currently waits on the semaphore. The Go worker refuses immediately with "executor is at capacity" ([`worker.go:548`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L548)).
- [`weed/admin/plugin/plugin_scheduler.go:1589`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_scheduler.go#L1589) and [line 1017](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_scheduler.go#L1017): on "executor is at capacity", the admin puts the job back in the queue and retries after a backoff.
- [`seaweed-worker/crates/core/src/stream.rs:412`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L412-L420): `spawn_execution` calls `tokio::spawn` before anything else. The Go worker registers a detection's cancel function before `go func()` ([`worker.go:459`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L459-L460)).
- [`seaweed-worker/crates/core/src/stream.rs:437`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L437-L454): core sends `JobCompleted` only when the handler returns an error. The handler sends it itself on success ([`vector_index.rs:306`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/vector_index.rs#L306-L318)). `MeteredSender` currently records only errors, not whether a message was sent ([`senders.rs:85`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/senders.rs#L85-L153)).
- [`weed/admin/plugin/plugin_monitor.go:329`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L329): `resendUndeliveredCancels` resends cancels only for jobs listed in `running_work`, and drops the rest. An execution waiting outside the heartbeat would therefore lose its cancel.
- [`seaweed-worker/crates/core/src/stream.rs:379`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L379): detections wait for a slot. The admin sends detection cancels without holding them to resend ([`plugin.go:675`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin.go#L675)).
- [`seaweed-worker/crates/lance/src/main.rs:29`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/main.rs#L29): `--max-concurrency` defaults to 1.
- [`weed/plugin/worker/worker.go:561`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L561), [line 572](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L572) and [line 590](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L590): the Go worker sends a heartbeat as soon as it holds a slot, when it starts running, and when it finishes.
- [`weed/plugin/worker/worker.go:602`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L602): when `Execute` returns an error (including because its context was cancelled), the Go worker still sends `JobCompleted { success: false }`.
- [`weed/admin/plugin/plugin.go:1502`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin.go#L1502) and [`plugin_monitor.go:391`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L391) (`attemptEnded`): the admin ignores `JobCompleted` for a run that is already closed.

### Handling `CancelRequest`

Replace the log line at `stream.rs:259` with these steps:

1. Trim whitespace from `target_id`. If it is empty, return `accepted = false` with `"cancel target is required"`, as the Go worker does, and cancel nothing.
2. Look up the entry whose `request_id` key equals `target_id`. If there is none, scan the registry for entries with a non-empty `job_id` equal to `target_id`. The admin sends `request_id`, but in some cases sends `job_id` (`expireActiveJob`). When `target_kind` is not `WORK_KIND_UNSPECIFIED`, only accept entries of the same `kind`.
3. For every entry found (when the admin retries the same `job_id`, there may be two attempts), record `cancel_reason` and call `token.cancel()`.
4. Send `WorkerAcknowledge { request_id: <request_id of the cancel message>, accepted, message }`, with `message` set to `"cancel request accepted"` or `"cancel target not found"`, as the Go worker does.

The `force` field is ignored in phase 1, because dropping is already the strongest way to stop an async task. Detections go through the same registry and the same cancellation, since the admin does send `CancelRequest` for detections (`plugin.go:675`, `plugin.go:714`).

**References on master:**

- [`weed/plugin/worker/worker.go:334`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L334): how the Go worker handles `CancelRequest`, and the contents of `WorkerAcknowledge` ("cancel request accepted", "cancel target not found").
- [`weed/admin/plugin/plugin_monitor.go:270`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L270): `target_id` is the `request_id`, or the `job_id` when there is no `request_id`.
- [`weed/admin/plugin/plugin.go:675`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin.go#L675) and [line 714](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin.go#L714): the admin sends cancels for detections too. The Go worker can cancel detections ([`worker.go:460`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L460)).
- [`seaweed-worker/crates/core/src/stream.rs:259`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L259): the code that currently only logs.

### Passing the token to the handler without changing the trait

Add a method with a default implementation to `ExecutionSender`. Existing handlers compile unchanged:

```rust
pub trait ExecutionSender: Send + Sync {
    fn send_progress(&self, progress: JobProgressUpdate) -> Result<()>;
    fn send_completed(&self, completed: JobCompleted) -> Result<()>;
    /// This execution's token. Default: a token that is never cancelled.
    fn cancellation(&self) -> CancellationToken { CancellationToken::new() }
}
```

Core wraps `MeteredSender` in a `ScopedSender`. `ScopedSender` does three things:

- Returns the execution's real token. A handler that wants to stop at its own safe points reads this token.
- On each `send_progress`, updates `progress`/`stage` of `Running` so the heartbeat reflects them.
- On each `send_completed`, records that the handler has sent `JobCompleted` and with which `success`. Core reads this so it does not send a second message (see step 4 of Flow of one execution). The value is recorded **before** calling the inner sender. When the stream has closed, `StreamSender::send` returns an error, the handler receives it through `?` and returns `Err`. If the value were not recorded yet, a commit that just succeeded would fall under rule 3 in core and the metric would record `result="canceled"`. Recording first keeps the metric at `result="ok"`.

**References on master:**

- [`seaweed-worker/crates/core/src/senders.rs:20`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/senders.rs#L20): the current `ExecutionSender` trait. `MeteredSender` is at [line 85](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/senders.rs#L85).
- [`weed/plugin/worker/worker.go:599`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L599): the Go worker's sender updates the running work on each progress report (`updateRunningExecution`). `ScopedSender` does exactly this.
- [`seaweed-worker/crates/core/src/senders.rs:37`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/senders.rs#L37-L44): `StreamSender::send` returns an error when the channel's receiver, that is the stream, has been dropped.
- [`seaweed-worker/crates/lance/src/jobs/cleanup.rs:268`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/cleanup.rs#L268-L277): the detection handler sends `DetectionComplete` itself. Core sends only when the handler fails ([`stream.rs:384`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L384-L397)).

### Two cancel modes

Dropping at an `await` stops every handler without code changes. But when it drops, core does not know whether the handler has committed. So `JobHandler` gains one more method, also with a default implementation:

```rust
pub enum CancelMode { Drop, Cooperative }

pub trait JobHandler: Send + Sync {
    // …existing methods…
    /// Default: core drops the future when the token is cancelled.
    fn cancel_mode(&self) -> CancelMode { CancelMode::Drop }
}
```

| Mode | What core does on cancel | Reported result | Used by |
| --- | --- | --- | --- |
| Drop (default) | Cancels the token, then drops the future at the next `await` | `canceled: <reason>`. If the drop lands right after the handler's commit step, what was written still takes effect even though it is reported `canceled`. The next detection reconciles it | The remaining Lance job types, in phase 1 |
| Cooperative | Only cancels the token, then waits for the handler to return | The handler's real result, per Result reporting rules | `lance_vector_index`, `lance_optimize_indices` (its retrain path shares the build), `lance_cleanup_versions` (see Review of the other job types) |

A Cooperative handler must stop by itself at safe points: in the progress callback, and before long steps. Phase 1 still ignores the `force` field, so there is no way to force a Cooperative handler to stop at once. When the stream closes, the token is still cancelled, but the result no longer has a path back to the admin. When the other job types are reviewed in step 1a, any job that must report its commit result correctly moves to Cooperative.

**The mode applies to the whole handler, so a handler with several branches picks how each branch stops.** A Cooperative handler with a branch that does not check the token makes that branch uncancellable. Examples are the `optimize_indices` branches of `lance_optimize_indices`, or the rebuild steps of purge. Core therefore also provides a function for Cooperative handlers to drop the branches that can be dropped:

```rust
/// Runs `fut`. When the token is cancelled, drops `fut` at its next `await` and returns a canceled error.
pub async fn drop_on_cancel<T>(token: &CancellationToken, fut: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::select! { biased; r = fut => r, _ = token.cancelled() => Err(canceled()) }
}
```

Each branch keeps its own way of stopping: a branch reviewed as droppable is wrapped in `drop_on_cancel`, as in Drop mode; a branch that must not be dropped checks the token before it starts, then runs to the end. How each job type splits into branches is in Review of the other job types.

**References on master:** [`seaweed-worker/crates/core/src/registry.rs:15`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/registry.rs#L15) (the `JobHandler` trait) and [`stream.rs:437`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L437) (where core awaits `handler.execute`).

### Why dropping is safe

In Drop mode, dropping a future at an `await` is equivalent to the process crashing at exactly that point. Every handler already has to survive a crash, since the worker can be OOM-killed or the pod restarted. Dropping is even cleaner than a crash, because `Drop` impls run. Only file writes need one fix. This fix also applies to Cooperative mode, because when a callback returns an error, Lance itself drops its in-flight write futures:

- An `Upload` that has not called `finish` discards the chunks it wrote to the volume servers ([`direct_read.rs:1621`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1621)).
- **`Upload::finish` must run to completion, even when dropped.** `finish` takes the chunk list out of the `Upload` (`done = true`) and only then waits for the filer to create the entry ([`direct_read.rs:1431`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1431), [line 1465](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1465)). If `finish` is dropped while waiting, `Drop for Upload` has no chunks left to discard, and the code that discards chunks when the filer refuses ([line 1500](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1500)) does not run either. Then, if the filer does not create the entry, the chunks belong to no entry, so the table's cleanup cannot find them. The fix: the part after `std::mem::take` (create the entry, then discard the chunks if the filer refuses) runs in a detached task with cloned values, and `finish` only awaits its `JoinHandle`. This task, along with the `discard` task that `Drop for Upload` spawns, is spawned through a process-wide `TaskTracker` (crate `tokio-util`), so that worker shutdown can wait for them (see Stopping the worker). Dropping `finish` then only abandons the wait. The task still runs to completion, so the chunks either belong to an entry or are discarded, just as without a cancel.
- Chunks are left behind in only two cases, both the same as today: the outcome of creating the entry is uncertain (`outcome_uncertain`, where the code keeps the chunks on purpose), and the process dies in the middle of `finish`.

Two limits remain:

- Synchronous work in progress (for example k-means) cannot be stopped until it yields.
- Tasks that Lance spawns itself with `tokio::spawn` keep running to the end; the files they write become leftovers.

The semaphore slot is freed only after the drop completes, so `execution_slots_used` always matches the work that actually holds a slot.

**References on master:**

- [`seaweed-worker/crates/lance/src/direct_read.rs:1618`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1618): `impl Drop for Upload`, with the comment "An upload dropped before it was completed or aborted, as when the request writing it was cancelled, discards what it uploaded".
- [`seaweed-worker/crates/lance/src/direct_read.rs:1114`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1114): the worker's object store writes exclusively on `PutMode::Create`.

### Stopping the worker: `Shutdown` and the runtime

Today, on `AdminShutdown`, `serve_once` returns `ShutdownRequested` at once, `run_with_metrics` exits, and `main` ends the runtime. The detached `Upload::finish` tasks (step 1c), and the `discard` tasks that `Drop for Upload` spawns, can be killed before they discard their chunks. The worker also does not send `WorkerAcknowledge` as the Go worker does, and ignores `grace_period_seconds`.

The admin does not send `AdminShutdown` anywhere yet; only the Go worker has code to handle it. So this is not a live path yet. But cancellation creates more detached tasks, and when the worker later catches SIGTERM it will need exactly this handling. Phase 1 does the following:

1. On `Shutdown`: send `WorkerAcknowledge { accepted: true, message: "shutdown acknowledged" }`, then cancel the stream's token.
2. Wait for the registry to be empty, up to `grace_period_seconds`, while the heartbeat keeps running. This field is a signed `int32`, so any value `<= 0` uses the default of 10 seconds. The wait does not poll. `Executions` keeps a `tokio::sync::watch` counting its entries, updated on every register and unregister, and shutdown waits with `rx.wait_for(|n| *n == 0)` inside `tokio::time::timeout`. `wait_for` checks the current value before waiting, so it never misses an unregister. `heartbeat_notify` is not reused: `notify_one` wakes only one waiter, so the heartbeat task and shutdown would compete for a single wakeup. Only then return `ShutdownRequested`.
3. Wait for the detached file-writing tasks. Once the registry is empty, call `tracker.close()` then await `tracker.wait()`, within what is left of the same `grace_period_seconds`. These are async tasks, so the `shutdown_timeout` in step 4 does **not** wait for them: when the runtime stops, every async task is dropped at its next `await`. Without waiting here, an unfinished `Upload::finish` task would be dropped, and the chunks it had not yet attached to an entry or discarded would become orphans.
4. `main` builds its own runtime instead of `#[tokio::main]`: `Builder::new_multi_thread().worker_threads(n.max(2)).enable_all()`, with `n` from `std::thread::available_parallelism()`. When `run_with_metrics` returns for any reason, `main` also runs `runtime.block_on(timeout(10s, tracker.wait()))` (not redundant with step 3, since `run_with_metrics` can also exit on an error), then calls `runtime.shutdown_timeout(10s)`. Dropping the runtime the usual way waits forever for blocking tasks, and the index build running on a blocking thread (see Getting progress out) may still be stuck in k-means. `shutdown_timeout` bounds only the wait for those blocking threads.

`worker_threads >= 2` has a reason of its own. On a pod limited to 1 CPU, Tokio creates a single worker thread. Then any job type doing long synchronous work on a worker thread (not just k-means) blocks the stream, the heartbeat, and the receipt of `CancelRequest`.

**References on master:**

- [`seaweed-worker/crates/core/src/stream.rs:267`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L267-L271): `Shutdown` returns `ShutdownRequested` at once. [`run_with_metrics`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L61-L64) exits with it.
- [`weed/plugin/worker/worker.go:357`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L357-L364): the Go worker replies `WorkerAcknowledge("shutdown acknowledged")`. Apart from this, nothing in `weed/` builds an `AdminShutdown`.
- [`weed/pb/plugin.proto:387`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/pb/plugin.proto#L387-L390): `AdminShutdown.grace_period_seconds`.
- [`seaweed-worker/crates/lance/src/main.rs:119`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/main.rs#L119): default `#[tokio::main]`, with as many worker threads as CPUs.
- Tokio 1.53.1 (master's `Cargo.lock`), `src/runtime/runtime.rs`, the Shutdown section: async tasks "keep running until they yield. Then they are dropped", blocking tasks "keep running until they return", and dropping the runtime waits for them forever. `shutdown_timeout` bounds only the wait for blocking tasks.
- `tokio-util` 0.7.19 (master's `Cargo.lock`) has `task::TaskTracker`: spawn tasks through the tracker, then `close()` and `wait()` to wait for every task it spawned.

## Heartbeat lists `running_work`

The heartbeat is built from the registry. Each execution with `listed = true` becomes a `RunningWork`:

| Field | Value | Where the admin uses it |
| --- | --- | --- |
| `work_id` | `job_id` (for detections, `request_id`) | `executorLoadLocked`, `failExecutionsMissingFromHeartbeat` and `resendUndeliveredCancels` all match on `job_id` |
| `kind` | `WORK_KIND_EXECUTION` or `WORK_KIND_DETECTION` | Only `EXECUTION` entries count toward slots in use |
| `job_type` | The request's job type | Shows the name of the work holding the worker (`holders()`) |
| `state` | `JOB_STATE_RUNNING` |  |
| `progress_percent`, `stage` | Latest value from `send_progress` |  |

**Update order.** The worker sets `listed` after it holds the slot, and clears `listed` before it frees the slot. So the number of `EXECUTION` entries in the heartbeat never exceeds `execution_slots_used`. This matches the admin's assumption: "a worker counts a job before it lists it".

**Send the heartbeat immediately.** The heartbeat task waits on both `ticker.tick()` and a `tokio::sync::Notify`. Core calls `notify_one()` when an execution starts running and when it finishes, like the Go worker's `w.sendHeartbeat(send)`.

This change makes three admin code paths, which never ran with the Rust worker, start working without any admin change:

- **`resendUndeliveredCancels`** resends an undelivered cancel for as long as the heartbeat still lists that job.
- **`failExecutionsMissingFromHeartbeat`** and **`failRestoredJobsMissingFromHeartbeat`** close jobs the worker is no longer running, after the worker reconnects or the admin restarts. Today these paths are skipped, because `itemizesAll` is always false.
- **`executorLoadLocked`** names the occupied slot correctly as `lance_vector_index`, instead of "unitemized work".

**References on master:**

- [`weed/plugin/worker/worker.go:564`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L564): the Go worker lists executions with `WorkId = job_id`. Detections use `request_id` ([line 449](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L449)).
- [`seaweed-worker/crates/core/src/stream.rs:351`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L351): the Rust worker always sends an empty `running_work`. The heartbeat ticker is at [line 334](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L334).
- [`weed/admin/plugin/orphaned_execution.go:37`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/orphaned_execution.go#L37): "a worker counts a job before it lists it". The Go worker holds the slot at [`worker.go:548`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L548), and only lists it at line 564.
- [`weed/plugin/worker/worker.go:686`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L686): `sendHeartbeat`, which the Go worker calls as soon as an execution's state changes.
- [`weed/admin/plugin/plugin_monitor.go:311`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L311): `resendUndeliveredCancels` resends only while the heartbeat still lists the job.
- [`weed/admin/plugin/orphaned_execution.go:52`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/orphaned_execution.go#L52) and [line 146](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/orphaned_execution.go#L146): the `itemizesAll` condition.
- [`weed/admin/plugin/plugin_scheduler.go:1342`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_scheduler.go#L1342): `executorLoadLocked` counts occupied slots from `running_work`.

## Safe cancellation in `lance_vector_index`

The index build moves from `dataset.create_index(...)` to `create_index_builder(...)` with a job-specific `IndexBuildProgress`. Its callbacks return an error once the token is cancelled, and Lance 10 propagates that error at most stages. The build is split from the commit: `execute_uncommitted` writes the index files without committing, the handler checks the token one last time, and only then commits with `CommitBuilder`.

```rust
// seaweed-worker/crates/lance/src/vector_index.rs
/// Builds then commits an IVF_FLAT index. Returns the table at its new version and the UUID of the index just built.
pub async fn build_cancellable(
    mut dataset: Dataset, req: BuildRequest, progress: Arc<JobProgress>,
) -> Result<(Dataset, Uuid)> {
    let params = VectorIndexParams::ivf_flat(req.partitions, req.metric); // metric chosen by the caller
    let mut builder = dataset
        .create_index_builder(&[req.column.as_str()], IndexType::Vector, &params)
        .name(req.name.clone())
        .replace(req.replace)
        .progress(progress.clone());
    let new_idx = builder.execute_uncommitted().await?; // index files written, not committed
    drop(builder);
    let uuid = new_idx.uuid;
    // Copied from CreateIndexBuilder::execute: an index with the same name is replaced when replace = true.
    let removed_indices = if req.replace {
        dataset.load_indices().await?.iter().filter(|i| i.name == new_idx.name).cloned().collect()
    } else {
        vec![]
    };
    // Last stop point: after the last `await` before the commit, so that a cancel arriving
    // during `load_indices` still blocks the commit.
    if progress.token().is_cancelled() {
        return Err(canceled());
    }
    let txn = TransactionBuilder::new(
        new_idx.dataset_version,
        Operation::CreateIndex { new_indices: vec![new_idx], removed_indices },
    )
    .transaction_properties(Some(Arc::new(HashMap::from([("job_id".into(), req.job_id.clone())]))))
    .build();
    let committed = CommitBuilder::new(WriteDestination::Dataset(Arc::new(dataset)))
        .execute(txn)
        .await
        .map_err(|e| anyhow::Error::new(e).context(CommitAttempted { uuid }))?;
    Ok((committed, uuid))
}
```

This one function serves both `lance_vector_index` (`replace = false`) and the retrain path of `lance_optimize_indices` (`replace = true`, which today goes through `build_with`). Both share `vector_index.rs` and the same 3600-second limit.

`BuildRequest` has a `metric: DistanceType` field, and the function does not compute the metric itself. `lance_vector_index` passes `distance_metric(&dataset, column)` as it does today. The retrain path passes the existing index's metric, `settings.metric.unwrap_or_else(|| distance_metric(..))`, exactly as `optimize` does now. If the metric were recomputed, a table without `distance_metric` metadata on the column would fall back to `L2`, and a `Cosine` or `Dot` index would silently change metric after a retrain.

`JobProgress` (in `jobs/vector_index.rs`) holds the token and a `tokio::sync::watch::Sender` for progress. Each of its callbacks does two things:

- If `token.is_cancelled()`, return `Err(lance::Error::...)` with the message `"canceled"`.
- Otherwise, write the new progress into the `watch` (see Progress reporting).

The handler does not run the build on its own task. It runs `build_cancellable` on a blocking thread (`spawn_blocking`, then `Handle::block_on`), and awaits the `JoinHandle` while forwarding progress. The reason is in Getting progress out.

Before starting the build, the handler checks the token after opening the table and counting rows, so an early cancel does not wait for the first stage.

**References on master:**

- [`seaweed-worker/crates/lance/src/vector_index.rs:203`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/vector_index.rs#L203): the build currently calls `create_index`, with no progress.
- [`seaweed-worker/crates/lance/src/jobs/vector_index.rs:285`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/vector_index.rs#L285): the handler reports 10% progress exactly once.
- [`seaweed-worker/Cargo.lock:3305`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/Cargo.lock#L3305): `lance` is pinned at 10.0.0.
- Lance 10.0.0: [`CreateIndexBuilder::progress`](https://docs.rs/crate/lance/10.0.0/source/src/index/create.rs) (`src/index/create.rs:122`) and the [`IndexBuildProgress`](https://docs.rs/crate/lance-index/10.0.0/source/src/progress.rs) trait (`src/progress.rs:21`).
- Lance 10.0.0, [`src/index/create.rs`](https://docs.rs/crate/lance/10.0.0/source/src/index/create.rs): `execute_uncommitted` is at line 138. `execute` at lines 517–565 only adds computing `removed_indices`, building the transaction and committing, which is the code copied above. It calls `apply_commit`, which is `pub(crate)` ([`src/dataset.rs:1607`](https://docs.rs/crate/lance/10.0.0/source/src/dataset.rs)), so the worker uses `CommitBuilder`. `TransactionBuilder` is public ([`src/dataset/transaction.rs:1662`](https://docs.rs/crate/lance/10.0.0/source/src/dataset/transaction.rs)).
- [`seaweed-worker/crates/lance/src/jobs/sort.rs:527`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/sort.rs#L527-L530): the worker already commits a hand-built transaction with `CommitBuilder::new(WriteDestination::Dataset(..))`.
- [`seaweed-worker/crates/lance/src/vector_index.rs:224`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/vector_index.rs#L224-L247): the retrain path of `lance_optimize_indices` calls `build_with(.., replace = true, ..)`, with the metric taken from the existing index ([line 244](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/vector_index.rs#L244-L247)). `distance_metric` falls back to `L2` when the column has no metadata ([line 30](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/vector_index.rs#L30-L40)).

### Stop points per stage (Lance 10.0.0, IVF_FLAT path)

| Stage | Stops via | Maximum delay after cancel |
| --- | --- | --- |
| Open the table, count rows | The handler checks the token itself when this step is done | The time to open the table and count rows |
| `train_ivf` | Only at `stage_start` and `stage_complete`. Errors from `stage_progress` are ignored by Lance (`index/vector/ivf.rs:3009`), and `train_kmeans` runs synchronously with rayon | The whole k-means training time: a sample of about 256 × number of partitions vectors, at most 50 iterations (the `IvfBuildParams` default) |
| `train_quantizer` | `stage_start`, `stage_complete` | One stage |
| `shuffle` | `stage_progress` after each batch (`v3/shuffler.rs:533`) | One batch |
| `merge_partitions` | `stage_progress` after each partition (`index/vector/builder.rs:1170`) | One partition |
| After `execute_uncommitted`, before the commit | The handler's last token check, after `load_indices` (the `replace = true` path) and right before `CommitBuilder::execute`. After `stage_complete("merge_partitions")` (`index/vector/builder.rs:328`), Lance calls no more callbacks, so this is the only stop point left | Negligible |
| `CommitBuilder::execute` | Does not stop. The commit runs to the end | Not applicable: the job is reported as a success, or goes through reconciliation if the commit returns an error |

**References (Lance 10.0.0, the version pinned in master's `Cargo.lock`):**

- [`lance/src/index/vector/ivf.rs`](https://docs.rs/crate/lance/10.0.0/source/src/index/vector/ivf.rs), line 3009: errors from `stage_progress("train_ivf")` are only logged.
- [`lance-index/src/vector/v3/shuffler.rs`](https://docs.rs/crate/lance-index/10.0.0/source/src/vector/v3/shuffler.rs), line 533: errors from `stage_progress("shuffle")` are propagated.
- [`lance/src/index/vector/builder.rs`](https://docs.rs/crate/lance/10.0.0/source/src/index/vector/builder.rs), line 1170: errors from `stage_progress("merge_partitions")` are propagated.

### Table state after a cancel

- **Cancelled before the commit:** the table stays at its old version with no index. Index files already written (under `_indices/<uuid>/`) become leftovers. Uploads in progress are discarded at once by `Drop for Upload`. `lance_cleanup_versions` removes leftover files once they are older than 7 days (`UNVERIFIED_THRESHOLD_DAYS`, `dataset/cleanup.rs:319`), and only in cleanup runs that actually happen.
- **Cancelled during the commit:** happens only when the cancel arrives after the last token check. The commit is not interrupted, so the job is reported as a success. If the commit returns an error (for example a connection lost midway), the manifest is still created exclusively (`PutMode::Create`), so the table is at either the old version or the new version with the index, both valid. The reconciliation step in the section below determines which. The next run also rebalances on its own thanks to the `skip_reason` check (`"already indexed"`).

**References on master:**

- [`seaweed-worker/crates/lance/src/direct_read.rs:1618`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1618) (`Drop for Upload`) and [line 1114](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1114) (exclusive `PutMode::Create`).
- [`seaweed-worker/crates/lance/src/jobs/cleanup.rs:103`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/cleanup.rs#L103): `lance_cleanup_versions` runs with `delete_unverified: false`. The 7-day threshold is in [`lance/src/dataset/cleanup.rs`](https://docs.rs/crate/lance/10.0.0/source/src/dataset/cleanup.rs), line 319.
- [`seaweed-worker/crates/lance/src/jobs/vector_index.rs:82`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/vector_index.rs#L82): `skip_reason` returns `"already indexed"`. The handler checks this condition at [line 269](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/vector_index.rs#L269).

### Result reporting rules

Core decides from the handler's real result, not from the token alone. In Cooperative mode the handler's future is never dropped because of a cancel, so the rules below always apply. Core checks the rules from top to bottom, and the first one that matches decides:

1. The handler returns `Ok` → report success, even if the token was cancelled.
2. The handler returns an error marked `OutcomeUnknown` → report the error `commit outcome unknown: <details>`. This result is **never** turned into `canceled`, even if the token was cancelled. `OutcomeUnknown` is a new error type in `seaweed-worker-core`. The handler attaches it to the error chain with `anyhow::Error::context`, and core recognizes it with `err.downcast_ref::<OutcomeUnknown>()`. The `job_finished` metric uses the label `result="unknown"`.
3. The handler returns any other error while the token is cancelled → report `canceled: <reason>`.
4. The handler returns an error while the token is not cancelled → report the error as today.
5. In Drop mode, the future is dropped → report `canceled: <reason>`. See this mode's limits in Two cancel modes.

**Reconcile before reporting an error.** Only errors returned by `CommitBuilder::execute` (marked `CommitAttempted { uuid }`) need reconciliation. Every other error happens before the commit, so the table has certainly not changed, and the handler does not spend an extra table open when cancelled early. For an error marked `CommitAttempted`, the handler reopens the table and looks for `uuid` in `dataset.load_indices()`. This step is shared by `lance_vector_index` and the retrain path of `lance_optimize_indices`, since both call `build_cancellable`:

- An index with exactly that `uuid` exists → this build committed. The handler continues down the normal success path, on the reopened table, then sends `JobCompleted { success: true }` and returns `Ok` (rule 1). For `lance_optimize_indices`, the success path includes computing `unindexed_rows_after`, adding `rows_indexed`, and reporting `retrained = true`. Core does not send `JobCompleted` itself when the handler returns `Ok`, so the handler must not skip this send.
- The commit error comes from `DropGuard` (an object store error with `store: "DropGuard"`), or the table is gone when reopened (`NotFound`) → the table was dropped during the build. `DropGuard` blocks every write to a dropped table. If this write's manifest was already written before the drop was detected, it deletes that manifest again. So no table, not even a new table recreated under the same name, carries this build's index. The handler returns the original error, and rule 3 or 4 decides the result, without attaching `OutcomeUnknown`.
- The check fails for some other reason → the handler returns an error marked `OutcomeUnknown` (rule 2). So the job is not reported `canceled` even if the token was cancelled. The next detection reconciles it via `skip_reason`.
- The check succeeds, that `uuid` is absent, and the commit error is marked `CreateOutcomeUncertain` → the handler returns an error marked `OutcomeUnknown` (rule 2). The filer may have accepted the manifest create without managing to answer, and applied it after this check. The current code already accounts for this case: `Upload::finish` keeps the chunks instead of discarding them. So the `uuid` being absent at check time does not prove the commit failed.
- The check succeeds, that `uuid` is absent, and the commit error does not carry that mark (the filer clearly refused, or Lance reported a conflict before writing the manifest) → the handler returns the original error. Rule 3 or 4 decides the result.

`CreateOutcomeUncertain` is a new error type in `direct_read.rs`. `Upload::finish` attaches it to the returned error in exactly the two branches that keep chunks: an error that `outcome_uncertain` classifies as uncertain, and a failed `lookup` after creating the entry. Lance wraps object store errors in its own errors, so the handler finds this mark by walking the `source()` chain and calling `downcast_ref` at each level. The tests in step 1b must confirm this mark is still visible after passing through `CommitBuilder::execute`.

The comparison is by `uuid`, not by index name. Comparing by name (non-empty `index_names`) would report a false success in two cases: another worker just committed `vector_idx` while this build failed, and the `replace = true` path, which starts from a table that already has `vector_idx`.

**References on master:**

- [`seaweed-worker/crates/core/src/stream.rs:437`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L437): where core receives the handler's result and chooses `success`.
- [`seaweed-worker/crates/lance/src/drop_guard.rs:99`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/drop_guard.rs#L99-L132): the `store: "DropGuard"` error when the table was dropped or replaced. [Line 217](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/drop_guard.rs#L217-L235): deletes the manifest just written if the table vanished between the check and the write. Tables are opened with this guard through [`dataset::open`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/dataset.rs#L76-L85).
- [`seaweed-worker/crates/lance/src/jobs/indices.rs:309`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/indices.rs#L309-L338): the success path of `lance_optimize_indices` (computes `after`, adds `rows_indexed`, reports `retrained`).
- [`seaweed-worker/crates/lance/src/direct_read.rs:1467`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1467-L1496): "A create the filer took and never answered may still be applied". `Upload::finish` keeps the chunks and returns an error when `lookup` fails ([line 1477](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1477)) and on `outcome_uncertain` ([line 1489](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1489)). These are the two branches that attach `CreateOutcomeUncertain`.
- [`weed/admin/plugin/plugin_monitor.go:391`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L391): `attemptEnded`. The result of a closed run is only logged, so the worker side must report the real result.

### Why split build and commit

An earlier version of this document used `create_index_builder(..).await`, that is `execute`, to build and commit in one call. Splitting the two steps has four benefits:

- The token is checked right before the commit. A cancel arriving after `merge_partitions` finishes is no longer ignored.
- The handler knows the index's `uuid` before committing, so reconciliation compares exactly this build's index.
- `job_id` is recorded in the transaction (`transaction_properties`), so the table history shows which job created the index.
- It lines up with the IVF_PQ design in PR #49. That design also builds with `execute_uncommitted` and checks its deadline right before the commit, so both share one function and `build_cancellable` does not need changing twice.

The cost is copying about 20 lines of commit code from `CreateIndexBuilder::execute`, and committing through `CommitBuilder` instead of `apply_commit`. The tests in step 1b must confirm the two commit paths give the same result, including on a conflict with another commit.

## Progress reporting during the build

The same `JobProgress` turns Lance stages into percentages, so the admin no longer sits at 10%. The `train_ivf` step still reports progress even though it cannot be cancelled, provided the build runs on a blocking thread as described below.

| Stage | Percent range | How it is computed within the range |
| --- | --- | --- |
| Open the table, count rows | 0–10 | Report 10% when done, as today |
| `train_ivf` | 10–40 | `completed / total`, with `total` = `max_iters` from `stage_start`. Capped at 1, because the iteration count accumulates across several k-means runs |
| `train_quantizer` | 40–42 | Only at stage boundaries |
| `shuffle` | 42–70 | `rows / total` |
| `merge_partitions` | 70–97 | `partition / num_partitions` |
| Commit | 97–100 | 100% arrives with `JobCompleted` |

These ranges are only initial estimates. They should be tuned against the measured time of each stage on tables of 50,000 and 1,000,000 rows.

**Getting progress out.** Lance holds an `Arc<dyn IndexBuildProgress>` with a `'static` lifetime, but the handler only has a borrowed `&dyn ExecutionSender`. So:

1. `JobProgress` writes the latest state into a `tokio::sync::watch`.
2. The build runs on a blocking thread: `spawn_blocking(move || handle.block_on(build_cancellable(..)))`, with `handle = Handle::current()`.
3. The handler's task waits on both the build's `JoinHandle` and `watch::Receiver::changed()` (`tokio::select!`), and calls `sender.send_progress` whenever there is new progress.

**The forwarding loop never ends before the build.** The handler returns only after the `JoinHandle` has finished:

```rust
let mut forward = true;
let built = loop {
    tokio::select! {
        biased;
        r = &mut build => break r,                 // the build's JoinHandle
        changed = rx.changed(), if forward => {
            // The stream closed, or JobProgress was dropped: stop forwarding only, do not return an error.
            let sent = changed.is_ok() && sender.send_progress(update_from(&rx)).is_ok();
            if !sent { forward = false; }
        }
    }
};
let (dataset, uuid) = built.map_err(|e| anyhow!("build task failed: {e}"))??; // a JoinError (panic) becomes an error
```

Do not use `?` on `send_progress` or `changed()`. When the stream closes, `StreamSender::send` returns an error. If the handler exits on that error, the `JoinHandle` is abandoned while `build_cancellable` keeps running on the blocking thread (k-means, or `CommitBuilder::execute`). Core would unregister and free the slot too early, the admin could hand a second build to this `--max-concurrency 1` worker, and the heartbeat would no longer list the running build. That breaks Cooperative mode and the invariant across reconnects (see Registry and token hierarchy).

**Why the build must not run on the handler's task.** In Lance 10.0.0, `do_train_ivf_model` spawns `progress_worker` with `tokio::spawn`, then calls `train_kmeans` synchronously on the task running the build (`ivf.rs:3005–3037`). This has two consequences:

- If the build and the forwarding loop share one `select!` on the same task, then for the whole of `train_kmeans` the build's future does not yield, so the `watch` branch is never polled. The admin sits at 10% for all of `train_ivf`. An earlier version of this document placed the build that way.
- Sending progress directly from `progress_worker` through a `'static` sender is not enough either, even on a multi-threaded runtime. `tokio::spawn` called from a worker thread puts the new task in that thread's own LIFO slot. Other threads cannot steal a task from the LIFO slot, and this thread is blocked by `train_kmeans`. So `progress_worker` only runs once k-means is done. Tokio only lets you turn off the LIFO slot with `disable_lifo_slot`, an API that needs `tokio_unstable`.

Running the build on a blocking thread solves both. `tokio::spawn` called from a blocking thread puts the task in the shared queue, so some worker thread runs `progress_worker` right away. The handler's task is not blocked either, so it can still forward progress. In addition, k-means no longer occupies any worker thread, so the stream, the heartbeat and the receipt of `CancelRequest` keep running on a 1-CPU pod. This keeps Cooperative mode intact: the handler waits for the build to stop on its own rather than abandoning it.

**Send rate limit.** The worker sends a `JobProgressUpdate` when the stage changes, or when at least 5 seconds have passed since the previous send. The `stage` text looks like `"shuffle 1200000/5000000 rows"`. Each send also updates the job's `UpdatedAt` on the admin, so the stuck-job sweeper (24 hours without an update) does not mistake a long build for a dead job.

**References on master:**

- [`weed/admin/plugin/plugin_monitor.go:896`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L896): `handleJobProgressUpdate` updates the job's `UpdatedAt`.
- [`weed/admin/plugin/plugin_monitor.go:25`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L25): stuck jobs are swept after 24 hours without an update, or after 15 minutes if the worker is gone.
- [`seaweed-worker/crates/lance/src/jobs/vector_index.rs:289`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/vector_index.rs#L289): the existing 10% mark.
- Lance 10.0.0, [`lance/src/index/vector/ivf.rs`](https://docs.rs/crate/lance/10.0.0/source/src/index/vector/ivf.rs), lines 3005–3037: `progress_worker` is spawned with `tokio::spawn`, while `train_kmeans` (line 3030) runs synchronously on the task that called the build. The call chain from `build_ivf_model` to here is all async functions, with no `spawn_blocking`.
- Tokio 1.53.1, `src/runtime/scheduler/multi_thread/worker.rs`: `schedule_local` puts a task spawned on a worker thread into `lifo_slot`. `src/runtime/builder.rs`, the docs of `disable_lifo_slot`: "this slot cannot be stolen by other worker threads", and this API is part of the unstable surface.

## Preventing two concurrent builds on the same table

Two concurrent builds do not corrupt the table; they only waste resources. So phase 1 only narrows the window in which this can happen, and blocking it entirely is left to phase 2.

**Why there is no corruption.** Two `CreateIndex` operations with the same name `vector_idx` conflict. Lance's conflict resolver returns `retryable_conflict_err` to the later commit when there is a `has_regular_name_conflict` (`io/commit/conflict_resolver.rs:606–621`). On retry, the name conflict is still there, so the table ends up with only one index. This conclusion comes from reading the code and has not been tested.

**Phase 1 narrows the wasted window:**

- Cancelling now works, so the old build stops within the delay given in the stop-point table. The worst case is when the table is in k-means training.
- With a single worker, it keeps listing the old job until it fully stops. So the admin does not give it a new job in the meantime.
- The new build still checks `skip_reason` before doing anything.

**Phase 2 (admin change, optional).** In `filterProposalsWithActiveJobs` (`plugin_scheduler.go:1864`), treat a job as still running if any worker's heartbeat still lists its `job_id` in `running_work`, even when the job is already `canceled` or `failed`.

- The admin registry already has each worker's heartbeat, so it only needs to build the set of listed `job_id`s, then map them to `DedupeKey` via `r.jobs`. Only take entries with `kind == WORK_KIND_EXECUTION` and a `job_type` equal to the job type being filtered, so detections and other job types do not mix in.
- Limitation: a closed job may no longer be in `r.jobs`, because it was evicted or because the admin just restarted and has not loaded closed jobs. Then the `job_id` cannot be mapped to a `DedupeKey`, and that job cannot block a duplicate proposal, as today. Phase 2 accepts this limitation. If it turns out to happen often, the admin's store can be consulted too.
- This change also helps the Go worker: a Go job that was cancelled but is slow to stop will not be proposed twice.

**Not chosen: a table-level lock on the worker side** (a lease file with a TTL in the table directory). It would need lease renewal and handling of orphaned leases when a worker dies, while Lance already guarantees correctness.

**References on master:**

- [`weed/admin/plugin/plugin_scheduler.go:1864`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_scheduler.go#L1864): `filterProposalsWithActiveJobs`, which only looks at the job's state ([`isActiveTrackedJobState`, line 1929](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_scheduler.go#L1929)).
- [`seaweed-worker/crates/lance/src/jobs/vector_index.rs:269`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/vector_index.rs#L269): the new build checks `skip_reason` before doing anything.
- Lance 10.0.0, [`lance/src/io/commit/conflict_resolver.rs`](https://docs.rs/crate/lance/10.0.0/source/src/io/commit/conflict_resolver.rs), lines 606–621: two `CreateIndex` operations with the same name conflict, and the later commit gets `retryable_conflict_err`.

## Compatibility and rollout

No proto change, and phase 1 does not change the admin. The current admin already reads `WorkerAcknowledge` (it only logs when `accepted = false`) and `running_work` from the Go worker. The worker keeps no state, so rolling back is just redeploying the old image.

Three behavior changes to note in the release notes:

1. **Jobs of a closed stream are cancelled.**
   - Today a job keeps running after its stream closes, but its `JobCompleted` goes into the old stream's channel and is lost. So the admin loses nothing it currently receives.
   - For index builds specifically: a build that could have finished its commit now has to run again.
2. **The admin's `itemizesAll` becomes true.** After the worker reconnects, executions of the old stream are still listed until they fully stop. Once one disappears from the heartbeat, the admin closes the job after 2 heartbeats (`orphanedExecutionMisses`). This matches the behavior in point 1.
3. **The worker refuses an execution when at capacity, instead of letting it wait.** The admin already handles the Go worker's "executor is at capacity": it puts the job back in the queue and retries after a backoff, without counting it as a failure. The only difference is that the job waits in the admin's queue rather than on the worker.

**References on master:**

- [`weed/plugin/worker/worker.go:583`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L583): Go worker jobs die with their stream, so point 1 brings the Rust worker to the same behavior.
- [`weed/admin/plugin/orphaned_execution.go:16`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/orphaned_execution.go#L16) (`orphanedExecutionMisses = 2`) and [line 52](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/orphaned_execution.go#L52) (`itemizesAll`).

| Step | Content | Depends on |
| --- | --- | --- |
| 1a | Core: registry (one map, living outside `serve_once`), token hierarchy, synchronous registration before `tokio::spawn`, `CancelRequest` and `WorkerAcknowledge`, immediate refusal when at capacity, `CancelMode` (Drop, Cooperative), one `JobCompleted` per execution and one `DetectionComplete` per detection, `running_work`, immediate heartbeats, the `canceled` metric label, `Shutdown` with ack and grace wait. `main` builds its own runtime with `worker_threads >= 2` and `shutdown_timeout`. The `drop_on_cancel` function. `lance_cleanup_versions` moves to Cooperative, split by step in the purge branch | 1c should land before or together |
| 1b | `lance_vector_index` and the retrain path of `lance_optimize_indices`: Cooperative, `build_cancellable` (`execute_uncommitted`, token check, `CommitBuilder`) running on a blocking thread, `JobProgress` (controlled cancellation and progress reporting), a forwarding loop that always waits for the build to finish, `metric` passed in by the caller, reconciliation by `uuid` on commit errors (including the `DropGuard` case). The two `optimize_indices` branches of `lance_optimize_indices` run inside `drop_on_cancel` | 1a, for the token |
| 1c | `Upload::finish` creates the entry in a detached task. This task and the `discard` task of `Drop for Upload` are spawned through a shared `TaskTracker` | None. Step 1a uses this tracker when stopping the worker |
| 2 | Admin: hold a job's `dedupe_key` for as long as it is in `running_work` | 1a, for `running_work` |

### Review of the other job types

The other Lance job types are cancelled through core from step 1a, in Drop mode. In theory they already have to survive a crash, but drops can happen far more often than crashes. Review results so far:

| Job type | Conclusion | Reason |
| --- | --- | --- |
| `lance_cleanup_versions`, regular cleanup branch | **Cooperative**: check the token before calling `cleanup_old_versions`, then run to the end, no drop | Lance deletes the data and index files of old versions first, and only then deletes the old `.manifest` files at the end of the stream (`dataset/cleanup.rs:684`). Dropping midway leaves old manifests pointing at deleted files. Time-travel queries or restores to those versions hit `NotFound` until the next cleanup |
| `lance_cleanup_versions`, purge branch | **Cooperative, split by step**: the token is passed into `execute_purge` and `purge::purge`. The steps of `rebuild` (`compact_files`, `optimize_indices(retrain)`, `rebuild_scalar_indices`, writing `PURGE_REBUILT_KEY`) run inside `drop_on_cancel`, and the token is checked between steps. `cleanup_old_versions` follows the same rule as the regular cleanup branch | Purge has a 3600-second limit. If the token were checked only before entering purge, that whole hour could not be cancelled. Stopping before `PURGE_REBUILT_KEY` is written means the next run only redoes the rebuild (`purge.rs:116–166`) |
| `lance_sort` | Droppable | It already has a recovery step for `TEXT_FIELDS_CHECKED_KEY` right after the commit (`sort.rs:527–533`) |
| `lance_optimize_indices` | **Cooperative, split by branch**: the retrain branch uses `build_cancellable` (step 1b). The two branches that call `dataset.optimize_indices(..)`, namely the delta/merge branch for vector tables and the branch for non-vector tables, check the token before the call and then run inside `drop_on_cancel` | The two `optimize_indices` branches have no progress or token, so without wrapping, the Cooperative handler could not cancel them. Wrapped, they keep exactly the Drop-mode behavior, including its limit: a drop right after the commit is still reported `canceled`. The next detection reconciles it |
| `lance_compact`, `lance_metadata_index`, `lance_text_index` | Still to be reviewed before merging 1a | `metadata_index` has a multi-step sequence with `recovery_floor` |

**References:**

- Lance 10.0.0, [`lance/src/dataset/cleanup.rs`](https://docs.rs/crate/lance/10.0.0/source/src/dataset/cleanup.rs), lines 670–725: `all_files = stream::iter(vec![unreferenced_files, manifest_files]).flatten()` (line 684), meaning unreferenced files first, old manifests last.
- [`seaweed-worker/crates/lance/src/jobs/cleanup.rs:368`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/cleanup.rs#L368): where `cleanup_old_versions` is called. Purge has a 3600-second limit ([line 162](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/cleanup.rs#L162-L167)), and its sequence of steps is in [`purge.rs:116`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/purge.rs#L116-L166).
- [`seaweed-worker/crates/lance/src/jobs/indices.rs:257`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/indices.rs#L257-L339): `OptimizeIndicesHandler::execute`. The non-vector branch is at [line 298](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/indices.rs#L298-L307), the delta/merge branch at [`vector_index.rs:251`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/vector_index.rs#L251-L261).
- [`seaweed-worker/crates/lance/src/jobs/sort.rs:527`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/sort.rs#L527-L533) and [`purge.rs:147`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/purge.rs#L147-L165).

## Test plan

Unit tests follow the existing `#[tokio::test]` style in `stream.rs`. Integration tests run on `weed mini` with the admin and the Rust worker.

| # | Layer | Scenario | Expected result |
| --- | --- | --- | --- |
| 1 | Core | Cancel by `request_id` a Drop handler whose future never completes | `WorkerAcknowledge` with `accepted = true`, `JobCompleted` with `canceled: <reason>`, `execution_used() == 0` |
| 2 | Core | Cancel by `job_id` | As test 1 |
| 3 | Core | Cancel a `target_id` that does not exist | `accepted = false`, with `"cancel target not found"` |
| 4 | Core | Limit of 1 slot, send a second job while the first is running | The second job immediately gets `JobCompleted` with `"executor is at capacity"`, its handler does not run, `running_work` holds only the first job |
| 5 | Core | Call `send_progress`, then read the heartbeat | `running_work` has `work_id = job_id` with the progress and stage. The number of listed entries never exceeds `execution_slots_used` at any time |
| 6 | Core | The stream closes while an execution is running | The execution's token is cancelled. The slot is freed |
| 7 | Core | A Cooperative handler waits on a long `await`, the token is cancelled, then the handler returns `Ok` | The future is not dropped. Success is reported, not `canceled` |
| 8 | Core | A Cooperative handler returns an error after the token is cancelled | `canceled: <reason>` is reported |
| 9 | Core | A Cooperative handler returns an error marked `OutcomeUnknown` after the token is cancelled | `commit outcome unknown` is reported, not `canceled`. The metric has `result="unknown"` |
| 10 | Core | Send `CancelRequest` right after `ExecuteJobRequest` on the same stream | `accepted = true`. The handler does not run, or is cancelled at once |
| 11 | Core | Cancel the same `target_id` twice. Separately: two attempts with the same `job_id`, the old attempt exits first | The second cancel returns `"cancel target not found"` or `accepted` depending on what is left in the registry, with no panic. Cancelling by `job_id` after the old attempt exits still finds the new attempt |
| 12 | Core | `CancelRequest` with an empty `target_id` while a detection is running | `accepted = false`, `"cancel target is required"`. The detection is not cancelled |
| 13 | Core | Cancel a running detection, and a detection waiting for a slot | `DetectionComplete { success: false }`, the detection slot is freed, the metric has `result="canceled"` |
| 14 | Core | The stream closes while an execution is still running and does not stop at once (simulated k-means), and the worker reconnects | The heartbeat on the new stream still lists that execution, and `execution_slots_used` matches the number of entries until it stops |
| 15 | Core | A Drop handler sends `JobCompleted { success: true }`, then is cancelled at a later `await` | Exactly one `JobCompleted`, with `success = true` |
| 16 | Core | `Shutdown` while an execution is running | `WorkerAcknowledge("shutdown acknowledged")`, the token is cancelled, the worker waits at most `grace_period_seconds` and then exits |
| 17 | Lance | `Shutdown` while a detached `Upload::finish` task is still waiting on the filer | The worker exits only after that task finishes (chunks belong to an entry, or are discarded), within `grace_period_seconds` |
| 18 | Core | `Shutdown` with `grace_period_seconds = -5`, the last execution ends after 1 second | The worker uses the 10-second default, and exits as soon as the registry is empty (about 1 second), without waiting for the deadline |
| 19 | Core | A Drop-mode detection handler sends `DetectionComplete { success: true }`, then is cancelled at a later `await` | Exactly one `DetectionComplete`, with `success = true` |
| 20 | Core | The stream has closed, the handler sends `JobCompleted { success: true }` (gets a send error) then returns `Err` via `?` | No second message. The `job_finished` metric records `result="ok"` |
| 21 | Lance | `build_cancellable` on a small table, the token is cancelled at `stage_start("shuffle")` | A `canceled` error. The table version is unchanged, `index_names` is empty |
| 22 | Lance | The token is cancelled after `stage_complete("merge_partitions")`, before the commit | A `canceled` error. The table version is unchanged, `index_names` is empty |
| 23 | Lance | `CommitBuilder::execute` returns an error after the manifest was written (simulated), the token is cancelled | The handler reconciles, finds the exact `uuid` in `load_indices`, sends `JobCompleted { success: true }` and returns `Ok`. Only one `JobCompleted` |
| 24 | Lance | As test 23, but reconciliation also fails (simulated) | The handler returns an error marked `OutcomeUnknown`. The job reports `commit outcome unknown`, not `canceled` |
| 25 | Lance | The table already has `vector_idx` (the `replace = true` path), the commit returns an error without the `CreateOutcomeUncertain` mark, the manifest was not written | Reconciliation does not find the new `uuid`; the job reports an error, not success |
| 26 | Lance | As test 25, but the manifest create is uncertain (the filer did not answer) | The `CreateOutcomeUncertain` mark is still visible after `CommitBuilder::execute`. The job reports `commit outcome unknown`, not a plain error or `canceled` |
| 27 | Lance | The `replace = true` path, the token is cancelled during `load_indices` | A `canceled` error, no commit. The table version is unchanged |
| 28 | Lance | Build with `build_cancellable` and with `create_index` on the same table, including when another commit slips in | Both tables have the same index. The new path handles conflicts like `CreateIndexBuilder::execute`. The transaction carries `job_id` |
| 29 | Lance | Build on a 2-thread runtime, with a table large enough that `train_ivf` takes a while | Progress in the 10–40 range reaches the admin while k-means runs. Heartbeats stay regular |
| 30 | Lance | The stream closes while the build is still running on the blocking thread (simulated long k-means) | `send_progress` fails but the handler does not return until the build finishes. The execution slot stays held and the heartbeat on the new stream still lists the build |
| 31 | Lance | Retrain a `Cosine` index on a table whose column has no `distance_metric` metadata | The index is still `Cosine` after the retrain |
| 32 | Lance | Retrain path: the commit returns an error after the manifest was written (simulated) | Reconciliation finds the `uuid`; the job reports success with `retrained = true` and `unindexed_rows_after` computed on the reopened table |
| 33 | Lance | The table is dropped during the build, the commit gets a `DropGuard` error | The job reports the original error (or `canceled` if the token was cancelled), not `commit outcome unknown` |
| 34 | Lance | Cancel `lance_optimize_indices` while in an `optimize_indices` branch (no retrain) | The job stops at the next `await` and reports `canceled` |
| 35 | Lance | Cancel a purge during `compact_files`. Separately: cancel during `cleanup_old_versions` | The first case reports `canceled`, `PURGE_REBUILT_KEY` is not written, and the next run redoes the rebuild. The second case: the cleanup runs to the end |
| 36 | Lance | Drop `Upload::finish` while `create` is still pending, then the filer refuses | The detached task still runs and discards the chunks; no orphaned chunks remain |
| 37 | Lance | As test 36, but the filer creates the entry | The entry exists and the chunks are kept |
| 38 | Lance | Mapping stages to percentages | Never decreases over time, stays within 0–100. `train_ivf` is capped when the accumulated iterations exceed `max_iters` |
| 39 | E2E | A table of about 200,000 vectors, `execution_timeout_seconds` set low (for example 30 seconds) | The admin shows `canceled`. The worker logs the cancel and frees the slot. The table has no index. A later detection rebuilds it successfully |
| 40 | E2E | `POST /api/plugin/jobs/{jobId}/expire` during `shuffle` | The admin shows `failed`, not `canceled`: the expire endpoint records the run as `failed` before sending the cancel (`plugin_monitor_test.go`, the `ExpireJob` test). The rest is as test 39, with a cancel delay of at most one batch |
| 41 | E2E | Two workers, expire a job that is building (after phase 2) | No new proposal for the same table for as long as the old worker still lists the job |

The time of each stage should also be measured on tables of 50,000 and 1,000,000 rows. These numbers are used to tune the percent ranges, and to know the real cancel delay during `train_ivf`.

## Risks and open questions

Risks:

- **The k-means step cannot be cancelled.** With 4096 partitions, the training sample is about 1 million vectors × up to 50 iterations, so the cancel delay can reach several minutes. Fixing this needs an upstream Lance change: either check a cancel flag inside the k-means loop, or propagate errors from `stage_progress("train_ivf")`.
- **A slow-to-stop build still holds a blocking thread.** After a cancel, the build keeps running on the blocking thread until the next stop point (at worst, the end of k-means), and keeps holding the execution slot meanwhile. When the worker exits, `shutdown_timeout` abandons that thread after 10 seconds instead of waiting forever. K-means blocking a Tokio worker thread is already handled in step 1a (`worker_threads >= 2`) and 1b (the build runs on a blocking thread).
- **Tasks Lance spawns itself keep running after the stop.** They keep using CPU and IO for a while, and may write more leftover files.
- **Dropping exposes rarely exercised recovery paths.** Other Lance jobs have multi-step sequences, for example `metadata_index` with a column added but not yet reconciled (`recovery_floor`). They need review in step 1a, and jobs that cannot tolerate a drop move to Cooperative.
- **Orphaned chunks can still remain**, when the outcome of creating an entry is uncertain or when the process dies in the middle of `Upload::finish`. This is the current state, not a consequence of cancelling. These chunks belong to no entry, so the table's cleanup cannot see them.

Questions settled after review:

- [x] **No grace period when a stream closes.** Jobs are still cancelled with their stream, as in the Go worker. This matches the admin's `orphanedExecutionMisses = 2`, and does not require the admin to accept a `JobCompleted` on a stream other than the one that assigned the job. The IVF_PQ design in PR #49 currently states that a dropped stream does not cancel the build. The two documents need to agree: once this document is accepted, PR #49 updates that point.
- [x] **Do not delete `_indices/<uuid>/` immediately on cancel.** The condition "the latest version does not reference it" is not safe enough: an older retained version may still reference it, and tasks Lance spawned itself may still write late. File cleanup stays with `lance_cleanup_versions`, as in PR #49.
- [x] **Split build and commit already in phase 1.** See Why split build and commit.
- [x] **The retrain path of `lance_optimize_indices` is done in step 1b.** It shares `vector_index.rs` and the same 3600-second limit.

Open questions:

- [ ] Should phase 2 (the admin dedupe change) ship in the same round, or wait until the real waste after phase 1 has been measured?
