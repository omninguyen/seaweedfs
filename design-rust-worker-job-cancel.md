# Thiết kế: huỷ job thực thi trên Rust worker (`lance_vector_index`)

## Tóm tắt

Rust worker (`seaweed-worker`) sẽ thực sự dừng một job khi admin gửi `CancelRequest`, giống Go worker đã làm. Hiện nay nó chỉ ghi log rồi chạy tiếp, nên một lần build index bị admin huỷ vẫn chạy đến hết. Admin lại bỏ qua kết quả đến muộn của lần chạy đó.

Các quyết định chính:

- **Huỷ ở tầng core, áp dụng cho mọi job type.** Mỗi execution có một `CancellationToken`, tra theo `request_id` và `job_id`. Execution được đăng ký ngay trên vòng nhận tin của stream, trước khi sinh task, nên một `CancelRequest` đến liền sau vẫn tìm thấy nó. Khi có `CancelRequest`, core huỷ token và trả `WorkerAcknowledge`. Ở chế độ mặc định (Drop), core bỏ (drop) future của handler ở điểm `await` kế tiếp. Worker không để execution nằm chờ chỗ: khi hết chỗ, nó từ chối ngay, giống Go worker. Mỗi execution chỉ gửi đúng một `JobCompleted`.
- **Handler cần báo đúng kết quả commit thì dừng theo kiểu hợp tác.** Handler chọn chế độ Cooperative qua `JobHandler::cancel_mode()`. Ở chế độ này core không drop future mà chỉ huỷ token, rồi báo theo kết quả thật mà handler trả về. Token đến được handler qua `ExecutionSender`. Phương thức mới có cài đặt mặc định, nên các handler hiện có không phải sửa.
- **Heartbeat liệt kê `running_work`** với `work_id = job_id`, như Go worker làm. Admin nhờ đó biết worker đang chạy job nào, và gửi lại được lệnh cancel chưa tới nơi.
- **`lance_vector_index` dùng `IndexBuildProgress` của Lance 10, ở chế độ Cooperative.** Nó vừa báo tiến độ theo từng stage, vừa trả lỗi để dừng build khi token đã bị huỷ. Build tách khỏi commit (`execute_uncommitted` rồi `CommitBuilder`), nên token được kiểm lần cuối ngay trước commit. Build chạy trên một thread blocking, để k-means không chặn stream và tiến độ `train_ivf` vẫn ra được ngoài. Một index đã commit luôn được báo thành công.
- **Admin không phải sửa ở phase 1.** Phase 2 (tuỳ chọn) giữ `dedupe_key` của job chừng nào worker còn liệt kê job đó, để không có hai lần build cùng chạy.

Phạm vi code: `seaweed-worker/crates/core` (stream, senders, registry) và `seaweed-worker/crates/lance` (`main.rs`, `jobs/vector_index.rs`, `jobs/indices.rs`, `jobs/cleanup.rs`, `vector_index.rs`, `direct_read.rs`). Mọi tham chiếu dựa trên `origin/master` ở commit `8fbf389c`.

Mỗi quyết định ở các mục dưới có một đoạn **Tham chiếu trên master**, gồm permalink tới commit [`8fbf389c`](https://github.com/omninguyen/seaweedfs/commit/8fbf389cb6ea3d925399d29adc22391dc69c2a83) của `master`, để người review đối chiếu. Lance không nằm trong repo: với các điểm về Lance, phần tham chiếu dẫn tới chỗ `Cargo.lock` ghim phiên bản 10.0.0 và mã nguồn của crate đó trên docs.rs.

## Hiện trạng

Admin coi lần chạy đã kết thúc, trong khi worker vẫn chạy tiếp đến hết. Luồng hiện tại khi một lần chạy `lance_vector_index` bị huỷ:

1. Admin gửi `ExecuteJobRequest` có `request_id` riêng, rồi chờ `JobCompleted` hoặc đến hạn 3600 giây (`weed/admin/plugin/plugin.go:894`, `plugin_scheduler.go:1583`).
2. Worker sinh một task tokio, xin một chỗ trong semaphore rồi gọi `handler.execute()` (`seaweed-worker/crates/core/src/stream.rs:437`). Handler báo tiến độ 10% đúng một lần, rồi gọi `create_index`.
3. Lần chạy bị huỷ theo một trong ba cách:
   - Hết hạn: admin đánh dấu job `canceled` (`plugin_scheduler.go:1026`).
   - Bấm expire bằng tay qua `POST /api/plugin/jobs/{jobId}/expire`: admin đánh dấu `failed`.
   - Bộ quét job treo (24 giờ, hoặc 15 phút nếu mất worker): cũng đánh dấu `failed`.

   Cả ba cách đều gửi `CancelRequest` với `target_id = request_id`.
4. Worker ghi `cancel requested … but is not implemented` (`stream.rs:259`) và chạy tiếp. Task vẫn giữ chỗ trong semaphore. Heartbeat báo `execution_slots_used = 1` nhưng `running_work` luôn rỗng (`stream.rs:351`).
5. Build xong (thành công hoặc lỗi), worker gửi `JobCompleted`. Admin bỏ qua vì lần chạy đó đã đóng (`attemptEnded`, `plugin.go:1502`).
6. Ở lần detection kế tiếp, `dedupe_key` đã được giải phóng. Bảng có thể được đề xuất lại trong khi build cũ vẫn đang chạy.

| Hiện tượng | Hệ quả |
| --- | --- |
| `CancelRequest` không có tác dụng | Tốn tới 1 giờ CPU và IO. Worker không nhận việc khác trong thời gian đó, vì mặc định `--max-concurrency 1` |
| Kết quả đến muộn bị bỏ qua | Admin hiện `canceled`/`failed` trong khi index có thể đã được commit |
| `running_work` rỗng | Admin không biết worker đang chạy job nào. Cancel bị giữ lại (`resendUndeliveredCancels`) không bao giờ được gửi lại |
| Chỉ báo tiến độ một lần | Giao diện admin đứng ở 10% suốt quá trình build |
| `dedupe_key` được giải phóng sớm | Nếu có worker thứ hai, hai lần build có thể cùng chạy trên một bảng. Lance từ chối lần commit sau vì xung đột tên index, nên công sức của lần đó bị bỏ phí |

Go worker đã có sẵn phần mà Rust worker còn thiếu (`weed/plugin/worker/worker.go`):

- `setWorkCancel` theo `request_id` và `job_id`.
- `cancelWork` khi nhận `CancelRequest`, rồi gửi `WorkerAcknowledge`.
- `running_work` trong heartbeat, với `WorkId = job_id`.

## Mục tiêu và ngoài phạm vi

Mục tiêu:

1. Một `CancelRequest` cho execution đang chạy sẽ dừng nó. Sau đó worker trả chỗ và gửi `WorkerAcknowledge`. Worker không để execution nằm chờ chỗ: khi hết chỗ, nó từ chối ngay, như Go worker.
2. Huỷ không bao giờ để lại index dở dang. Nếu bị huỷ trước khi commit, bảng giữ nguyên version cũ. Nếu bị huỷ đúng lúc commit, bảng ở một trong hai version hợp lệ.
3. Kết quả báo về khớp với trạng thái thật của bảng: index đã commit không bao giờ bị báo `canceled`.
4. Heartbeat liệt kê mọi execution đang chạy, theo đúng định dạng mà admin đang đọc từ Go worker.
5. `lance_vector_index` báo tiến độ theo từng stage của Lance, và dừng được ở ranh giới giữa các stage.
6. Không đổi proto `weed/pb/plugin.proto`. Phase 1 không đổi admin.

Ngoài phạm vi:

- **Ngắt giữa chừng bước train k-means.** Lance 10 chạy `train_kmeans` đồng bộ bằng rayon bên trong một hàm async, và bỏ qua lỗi do progress callback trả về trong stage `train_ivf`. Vì vậy huỷ chỉ có tác dụng khi bước này xong.
- **Làm tiếp từ chỗ đã dừng.** Một lần build bị huỷ sẽ chạy lại từ đầu.
- **Dọn file index thừa ngay khi huỷ.** Việc này vẫn để cho `lance_cleanup_versions`, với `delete_unverified: false`.
- **Giữ job sống qua một lần mất kết nối với admin.** Xem mục Thiết kế core và các câu hỏi đã chốt.
- **Tiến độ chi tiết cho các job type khác ngoài `lance_vector_index`.** Chúng được huỷ ở tầng core, ở chế độ Drop, trừ `lance_optimize_indices` và `lance_cleanup_versions`, hai job có điểm dừng riêng (xem mục Rà soát các job type khác). Tiến độ theo stage chỉ có ở `lance_vector_index` và đường retrain của `lance_optimize_indices`, vì hai đường này dùng chung `build_cancellable`.

## Thiết kế core: huỷ theo từng execution

Core giữ một registry các execution đang chạy. Mỗi execution có một `CancellationToken` (crate `tokio-util`, thêm làm dependency trực tiếp của `seaweed-worker-core`). Việc huỷ diễn ra ở `spawn_execution`, nên mọi job type đều dừng được mà không phải sửa handler. Cách dừng tuỳ theo chế độ huỷ của handler, xem mục Hai chế độ huỷ.

**Tham chiếu trên master:**

- [`weed/plugin/worker/worker.go:584`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L584): Go worker gắn hàm huỷ của mỗi execution theo cả `request_id` lẫn `job_id` (`setWorkCancel`, [dòng 863](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L863)).
- [`weed/plugin/worker/worker.go:890`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L890): `cancelWork` huỷ theo bất kỳ id nào trong hai id đó.
- [`weed/admin/plugin/plugin_monitor.go:270`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L270): admin nhắm `request_id`, và dùng `job_id` khi không có `request_id`.
- [`seaweed-worker/crates/core/src/stream.rs:412`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L412): `spawn_execution` của Rust worker, nơi đặt việc huỷ.

### Registry và phân cấp token

```rust
// seaweed-worker/crates/core/src/executions.rs (mới)
pub struct Running {
    pub request_id: String,
    pub job_id: String,
    pub job_type: String,
    pub kind: WorkKind,              // EXECUTION, hoặc DETECTION
    pub token: CancellationToken,
    pub listed: bool,                // true khi đã giữ chỗ: từ đó mới có trong running_work
    pub progress: f64,
    pub stage: String,
    pub cancel_reason: Option<String>,
}

#[derive(Clone, Default)]
pub struct Executions(Arc<Mutex<HashMap<String, Running>>>); // khoá: request_id
```

Registry chỉ có một map, khoá theo `request_id`. Không có map phụ `job_id -> request_id`, vì hai lý do:

- Detection không có `job_id` (chuỗi rỗng). Nhiều detection chạy cùng lúc sẽ đè lên nhau ở khoá `""`, và một `CancelRequest` có `target_id` rỗng có thể huỷ nhầm. Go worker bỏ qua khoá rỗng ở cả hai chiều: khi đăng ký và khi huỷ.
- Admin thử lại một job với cùng `job_id` và `request_id` mới. Nếu attempt cũ còn kẹt trong `train_kmeans`, attempt mới ghi đè ánh xạ của `job_id`, rồi khi attempt cũ thoát và xoá ánh xạ đó thì attempt mới mất luôn ánh xạ của nó.

Huỷ theo `job_id` vì vậy duyệt toàn bộ map (xem mục Xử lý `CancelRequest`). Mỗi worker chỉ có vài execution cùng lúc, nên duyệt hết không tốn gì.

**Vòng đời qua reconnect.** `Executions` và `heartbeat_notify: Arc<Notify>` được tạo một lần trong `run_with_metrics`, cùng chỗ với `Slots`, rồi truyền vào mỗi lần gọi `serve_once`. Chúng sống lâu hơn một stream vì `Slots` cũng vậy. Nếu `Executions` được tạo lại cho mỗi stream, thì sau khi worker kết nối lại trong lúc một build còn kẹt trong `train_kmeans`, heartbeat sẽ báo `execution_slots_used = 1` nhưng `running_work` rỗng. Khi đó `itemizesAll` của admin lại thành false.

Execution của stream cũ vẫn được liệt kê trên stream mới cho tới khi nó dừng hẳn, vì nó vẫn giữ chỗ. Token của nó đã bị huỷ cùng token của stream cũ. `JobCompleted` của nó đi vào channel của stream cũ và bị mất. Admin đóng job đó khi nó biến khỏi heartbeat (`orphanedExecutionMisses`).

Token có ba cấp: token gốc của process, token của mỗi stream (mỗi lần gọi `serve_once`), và token con của từng execution. Khi `serve_once` kết thúc (stream đóng, hoặc admin gửi `Shutdown`), token của stream bị huỷ, kéo theo mọi execution của stream đó. Đây đúng là cách Go worker làm: job dẫn xuất context từ `connCtx`. Admin cũng giả định như vậy: "A worker drops the jobs of an admin stream that closed" (`orphaned_execution.go`).

**Tham chiếu trên master:**

- [`weed/plugin/worker/worker.go:207`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L207): mỗi kết nối tới admin có một `connCtx` riêng.
- [`weed/plugin/worker/worker.go:299`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L299) và [dòng 583](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L583): tin của admin được xử lý với `connCtx`, và context của job dẫn xuất từ đó. Vì vậy stream đóng thì job bị huỷ.
- [`weed/admin/plugin/orphaned_execution.go:128`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/orphaned_execution.go#L128): admin giả định "A worker drops the jobs of an admin stream that closed".
- [`seaweed-worker/crates/core/src/stream.rs:153`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L153) (`serve_once`) và [dòng 267](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L267) (`Shutdown`): nơi token của stream được tạo và bị huỷ.
- [`seaweed-worker/crates/core/src/stream.rs:50`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L50): `Slots` được tạo một lần trong `run_with_metrics`, bên ngoài vòng `serve_once`. `Executions` đặt cùng chỗ.
- [`weed/plugin/worker/worker.go:863`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L863) (`setWorkCancel`) và [dòng 890](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L890) (`cancelWork`): Go worker bỏ qua khoá rỗng.
- [`weed/admin/plugin/plugin_monitor.go:270`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L270): "A retry reuses the job id, so the request id is what names this attempt".

### Luồng của một execution

Bước 1 và 2 chạy đồng bộ ngay trên vòng nhận tin của `serve_once`, trước `tokio::spawn`. Hiện nay `spawn_execution` sinh task ngay khi nhận `ExecuteJobRequest`, rồi mới làm mọi việc bên trong task. Nếu việc đăng ký nằm trong task, một `CancelRequest` đến liền sau trên cùng stream có thể được xử lý trước khi task kịp chạy, và nhận về `"cancel target not found"`. Go worker cũng đăng ký hàm huỷ của detection trước khi chạy `go func()`.

1. **Giữ chỗ hoặc từ chối.** Core gọi `Arc::clone(&slots.execution).try_acquire_owned()`, rồi chuyển `OwnedSemaphorePermit` vào task. Nếu hết chỗ, worker gửi ngay `JobCompleted { success: false, error_message: "executor is at capacity" }`, giống Go worker. Admin nhận ra thông điệp này: nó đưa job trở lại hàng đợi rồi thử lại sau, và không tính đó là một lần thất bại. Nhờ vậy không có execution nào nằm chờ chỗ mà heartbeat không liệt kê. Một execution như vậy sẽ làm mất lệnh cancel mà admin đang giữ để gửi lại.
2. **Đăng ký** `Running` ngay sau khi giữ chỗ, rồi mới `tokio::spawn`. Sau đó gửi heartbeat ngay, không chờ chu kỳ (xem mục heartbeat).
3. **Chạy** trong task, tuỳ theo chế độ huỷ của handler:
   - Drop (mặc định): `select! { biased; r = handler.execute(&request, &scoped) => r.into(), _ = token.cancelled() => Outcome::Canceled }`. Nhánh của handler đứng trước, nên một handler đã xong sẽ thắng khi cả hai cùng sẵn sàng. Nhánh huỷ bỏ (drop) future của handler.
   - Cooperative: `handler.execute(&request, &scoped).await`. Core không drop future. Token đã huỷ chỉ là tín hiệu để handler dừng ở điểm an toàn của nó.
4. **Kết thúc**:
   - Báo kết quả theo mục Quy tắc báo kết quả. Nếu bị huỷ: `JobCompleted { success: false, error_message: "canceled: <lý do>" }`. Admin sẽ bỏ qua tin này vì lần chạy đã đóng, nhưng worker vẫn gửi để luồng nhất quán với Go. Metric `job_finished` dùng thêm nhãn `result="canceled"`.
   - **Mỗi execution chỉ gửi một `JobCompleted`.** Handler tự gửi `JobCompleted { success: true }` trước khi trả `Ok`, còn core chỉ gửi khi handler lỗi. Ở chế độ Drop, handler có thể đã gửi thành công rồi mới bị drop ở một `await` phía sau, và nhánh huỷ sẽ gửi thêm một tin `canceled` thứ hai. Vì vậy `ScopedSender` ghi lại việc handler đã gửi `JobCompleted` hay chưa, và core không gửi tin của mình khi handler đã gửi. Metric khi đó lấy theo `success` của tin handler đã gửi.
   - Sau đó huỷ đăng ký, trả chỗ, rồi gửi heartbeat.

```mermaid
sequenceDiagram
    participant A as Admin
    participant C as Core (stream.rs)
    participant H as Handler (lance_vector_index, Cooperative)
    A->>C: ExecuteJobRequest(request_id, job_id)
    C->>C: try_acquire: giữ chỗ (hết chỗ thì trả "executor is at capacity"), đăng ký Running
    C->>H: execute(request, ScopedSender)
    C-->>A: WorkerHeartbeat(running_work: job_id)
    A->>C: CancelRequest(target_id)
    C->>C: tra registry, token.cancel()
    C-->>A: WorkerAcknowledge(accepted)
    H-->>C: JobProgress trả lỗi ở ranh giới stage, handler trả Err (core không drop future)
    C-->>A: JobCompleted(success=false, "canceled: <lý do>")
    C->>C: huỷ đăng ký, trả chỗ
    C-->>A: WorkerHeartbeat (không còn job)
```

Với `lance_vector_index` (Cooperative), build dừng khi `JobProgress` trả lỗi ở ranh giới stage kế tiếp, hoặc khi handler tự kiểm token. Nếu lệnh huỷ đến trước bước commit, bảng giữ nguyên version cũ. Nếu commit đã xong, job được báo thành công.

Detection vẫn chờ chỗ như hiện nay. Nó được đăng ký đồng bộ ngay khi nhận, trước `tokio::spawn`, rồi mới chờ chỗ bên trong task, nên huỷ được cả lúc đang chờ. Khi bị huỷ, worker gửi `DetectionComplete { success: false }`, trả chỗ của detection, và metric `detection_finished` dùng nhãn `result="canceled"`. Detection theo cùng quy tắc chỉ một tin kết thúc như execution. Handler tự gửi `DetectionComplete` trước khi trả `Ok`, còn core gửi khi handler lỗi. Vì vậy sender của detection cũng ghi lại việc handler đã gửi `DetectionComplete`, core không gửi tin thứ hai, và `select!` cũng đặt nhánh của handler trước nhánh huỷ. Admin không giữ lại cancel của detection để gửi lại, nên lý do của bước 1 không áp dụng cho detection.

**Tham chiếu trên master:**

- [`seaweed-worker/crates/core/src/stream.rs:420`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L420): hiện Rust worker chờ semaphore. Go worker thì từ chối ngay với "executor is at capacity" ([`worker.go:548`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L548)).
- [`weed/admin/plugin/plugin_scheduler.go:1589`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_scheduler.go#L1589) và [dòng 1017](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_scheduler.go#L1017): gặp "executor is at capacity", admin đưa job trở lại hàng đợi rồi thử lại sau backoff.
- [`seaweed-worker/crates/core/src/stream.rs:412`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L412-L420): `spawn_execution` gọi `tokio::spawn` trước mọi việc khác. Go worker đăng ký hàm huỷ của detection trước `go func()` ([`worker.go:459`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L459-L460)).
- [`seaweed-worker/crates/core/src/stream.rs:437`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L437-L454): core chỉ gửi `JobCompleted` khi handler trả lỗi. Handler tự gửi khi thành công ([`vector_index.rs:306`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/vector_index.rs#L306-L318)). `MeteredSender` hiện chỉ ghi nhận lỗi, chưa ghi nhận việc đã gửi ([`senders.rs:85`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/senders.rs#L85-L153)).
- [`weed/admin/plugin/plugin_monitor.go:329`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L329): `resendUndeliveredCancels` chỉ gửi lại cancel cho job có trong `running_work`, và bỏ những cancel còn lại. Một execution nằm chờ ngoài heartbeat vì vậy sẽ mất lệnh cancel.
- [`seaweed-worker/crates/core/src/stream.rs:379`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L379): detection chờ chỗ. Admin gửi cancel của detection mà không giữ lại để gửi lại ([`plugin.go:675`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin.go#L675)).
- [`seaweed-worker/crates/lance/src/main.rs:29`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/main.rs#L29): `--max-concurrency` mặc định là 1.
- [`weed/plugin/worker/worker.go:561`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L561), [dòng 572](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L572) và [dòng 590](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L590): Go worker gửi heartbeat ngay khi giữ chỗ, khi bắt đầu chạy và khi kết thúc.
- [`weed/plugin/worker/worker.go:602`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L602): khi `Execute` trả lỗi (kể cả vì context bị huỷ), Go worker vẫn gửi `JobCompleted { success: false }`.
- [`weed/admin/plugin/plugin.go:1502`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin.go#L1502) và [`plugin_monitor.go:391`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L391) (`attemptEnded`): admin bỏ qua `JobCompleted` của một lần chạy đã đóng.

### Xử lý `CancelRequest`

Thay đoạn log ở `stream.rs:259` bằng các bước sau:

1. Cắt khoảng trắng của `target_id`. Nếu nó rỗng, trả `accepted = false` với `"cancel target is required"`, như Go worker, và không huỷ gì.
2. Tìm mục có khoá `request_id` bằng `target_id`. Nếu không có, duyệt registry tìm các mục có `job_id` không rỗng và bằng `target_id`. Admin gửi `request_id`, nhưng có trường hợp gửi `job_id` (`expireActiveJob`). Khi `target_kind` khác `WORK_KIND_UNSPECIFIED`, chỉ nhận các mục có cùng `kind`.
3. Với mọi mục tìm được (khi admin thử lại cùng `job_id`, có thể có hai attempt), ghi `cancel_reason` rồi gọi `token.cancel()`.
4. Gửi `WorkerAcknowledge { request_id: <request_id của message cancel>, accepted, message }`, với `message` là `"cancel request accepted"` hoặc `"cancel target not found"`, giống Go worker.

Trường `force` được bỏ qua ở phase 1, vì drop đã là cách dừng mạnh nhất có thể trong một task async. Detection cũng đi qua cùng registry và cùng cách huỷ, vì admin có gửi `CancelRequest` cho detection (`plugin.go:675`, `plugin.go:714`).

**Tham chiếu trên master:**

- [`weed/plugin/worker/worker.go:334`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L334): cách Go worker xử lý `CancelRequest`, và nội dung `WorkerAcknowledge` ("cancel request accepted", "cancel target not found").
- [`weed/admin/plugin/plugin_monitor.go:270`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L270): `target_id` là `request_id`, hoặc `job_id` khi không có `request_id`.
- [`weed/admin/plugin/plugin.go:675`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin.go#L675) và [dòng 714](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin.go#L714): admin gửi cancel cho cả detection. Go worker huỷ được detection ([`worker.go:460`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L460)).
- [`seaweed-worker/crates/core/src/stream.rs:259`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L259): đoạn hiện chỉ ghi log.

### Đưa token vào handler mà không phải sửa trait

Thêm một phương thức có cài đặt mặc định vào `ExecutionSender`. Các handler hiện có vẫn biên dịch nguyên trạng:

```rust
pub trait ExecutionSender: Send + Sync {
    fn send_progress(&self, progress: JobProgressUpdate) -> Result<()>;
    fn send_completed(&self, completed: JobCompleted) -> Result<()>;
    /// Token của execution này. Mặc định: một token không bao giờ bị huỷ.
    fn cancellation(&self) -> CancellationToken { CancellationToken::new() }
}
```

Core bọc `MeteredSender` trong một `ScopedSender`. `ScopedSender` làm ba việc:

- Trả về token thật của execution. Handler nào muốn dừng ở điểm an toàn của riêng mình thì đọc token này.
- Mỗi lần `send_progress`, cập nhật `progress`/`stage` của `Running` để heartbeat phản ánh đúng.
- Mỗi lần `send_completed`, ghi lại rằng handler đã gửi `JobCompleted` và với `success` nào. Core đọc giá trị này để không gửi tin thứ hai (xem bước 4 của mục Luồng của một execution). Giá trị được ghi **trước** khi gọi sender bên trong. Khi stream đã đóng, `StreamSender::send` trả lỗi, handler nhận lỗi đó qua `?` và trả `Err`. Nếu chưa ghi kịp, một lần commit vừa xong sẽ bị core xếp vào quy tắc 3 và metric ghi `result="canceled"`. Ghi trước thì metric vẫn là `result="ok"`.

**Tham chiếu trên master:**

- [`seaweed-worker/crates/core/src/senders.rs:20`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/senders.rs#L20): trait `ExecutionSender` hiện tại. `MeteredSender` ở [dòng 85](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/senders.rs#L85).
- [`weed/plugin/worker/worker.go:599`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L599): sender của Go worker cập nhật running work mỗi lần báo tiến độ (`updateRunningExecution`). `ScopedSender` làm đúng việc này.
- [`seaweed-worker/crates/core/src/senders.rs:37`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/senders.rs#L37-L44): `StreamSender::send` trả lỗi khi đầu nhận của channel, tức stream, đã bị drop.
- [`seaweed-worker/crates/lance/src/jobs/cleanup.rs:268`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/cleanup.rs#L268-L277): handler detection tự gửi `DetectionComplete`. Core chỉ gửi khi handler lỗi ([`stream.rs:384`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L384-L397)).

### Hai chế độ huỷ

Drop ở điểm `await` dừng được mọi handler mà không phải sửa code. Nhưng khi drop, core không biết handler đã commit hay chưa. Vì vậy `JobHandler` có thêm một phương thức, cũng có cài đặt mặc định:

```rust
pub enum CancelMode { Drop, Cooperative }

pub trait JobHandler: Send + Sync {
    // …các phương thức hiện có…
    /// Mặc định: core drop future khi token bị huỷ.
    fn cancel_mode(&self) -> CancelMode { CancelMode::Drop }
}
```

| Chế độ | Core làm gì khi huỷ | Kết quả báo về | Dùng cho |
| --- | --- | --- | --- |
| Drop (mặc định) | Huỷ token, rồi drop future ở điểm `await` kế tiếp | `canceled: <lý do>`. Nếu drop rơi đúng sau bước commit của handler, việc đã ghi vẫn có hiệu lực dù bị báo `canceled`. Detection lần sau sẽ đối soát lại | Các job type Lance còn lại, ở phase 1 |
| Cooperative | Chỉ huỷ token, rồi chờ handler tự trả về | Kết quả thật của handler, theo mục Quy tắc báo kết quả | `lance_vector_index`, `lance_optimize_indices` (đường retrain dùng chung build), `lance_cleanup_versions` (xem mục Rà soát các job type khác) |

Handler Cooperative phải tự dừng ở những điểm an toàn: trong callback tiến độ, và trước những bước dài. Phase 1 vẫn bỏ qua trường `force`, nên không có cách ép một handler Cooperative dừng ngay. Khi stream đóng, token vẫn bị huỷ, nhưng kết quả không còn đường về admin. Khi rà soát các job type khác ở bước 1a, job nào cần báo đúng kết quả commit thì chuyển sang Cooperative.

**Chế độ áp dụng cho cả handler, nên handler nhiều nhánh tự chọn cách dừng cho từng nhánh.** Một handler Cooperative mà có nhánh không kiểm token sẽ khiến nhánh đó không huỷ được nữa. Ví dụ là các nhánh `optimize_indices` của `lance_optimize_indices`, hay các bước rebuild của purge. Core vì vậy cung cấp thêm một hàm để handler Cooperative tự drop những nhánh drop được:

```rust
/// Chạy `fut`. Khi token bị huỷ, drop `fut` ở điểm `await` kế tiếp và trả lỗi canceled.
pub async fn drop_on_cancel<T>(token: &CancellationToken, fut: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::select! { biased; r = fut => r, _ = token.cancelled() => Err(canceled()) }
}
```

Mỗi nhánh giữ đúng cách dừng của nó: nhánh nào đã rà soát là drop được thì bọc bằng `drop_on_cancel`, như ở chế độ Drop; nhánh nào không được drop thì kiểm token trước khi bắt đầu, rồi chạy tới hết. Cách chia nhánh của từng job type nằm ở mục Rà soát các job type khác.

**Tham chiếu trên master:** [`seaweed-worker/crates/core/src/registry.rs:15`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/registry.rs#L15) (trait `JobHandler`) và [`stream.rs:437`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L437) (chỗ core chờ `handler.execute`).

### Vì sao drop là an toàn

Ở chế độ Drop, drop một future ở điểm `await` tương đương với process bị crash tại đúng chỗ đó. Mọi handler đều phải chịu được crash, vì worker có thể bị OOM hoặc pod bị khởi động lại. Drop còn sạch hơn crash, vì các `Drop` impl được chạy. Riêng việc ghi file thì cần sửa một chỗ. Chỗ này cũng áp dụng cho chế độ Cooperative, vì khi một callback trả lỗi, Lance tự drop các future ghi file đang dở:

- Một `Upload` chưa gọi `finish` sẽ bỏ các chunk đã ghi lên volume server ([`direct_read.rs:1621`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1621)).
- **`Upload::finish` phải chạy hết, kể cả khi bị drop.** `finish` lấy danh sách chunk ra khỏi `Upload` (`done = true`) rồi mới chờ filer tạo entry ([`direct_read.rs:1431`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1431), [dòng 1465](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1465)). Nếu `finish` bị drop trong lúc chờ, `Drop for Upload` không còn chunk nào để bỏ, và đoạn bỏ chunk khi filer từ chối ([dòng 1500](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1500)) cũng không chạy. Khi đó, nếu filer không tạo entry, các chunk không thuộc entry nào, nên cleanup của bảng cũng không tìm thấy chúng. Cách sửa: phần sau `std::mem::take` (tạo entry, rồi bỏ chunk nếu filer từ chối) chạy trong một task tách rời với các giá trị đã clone, còn `finish` chỉ chờ `JoinHandle`. Task này, cùng task `discard` mà `Drop for Upload` sinh ra, được sinh qua một `TaskTracker` (crate `tokio-util`) dùng chung cho cả process, để lúc dừng worker có thể chờ chúng (xem mục Dừng worker). Drop `finish` khi đó chỉ bỏ việc chờ. Task vẫn chạy xong, nên chunk hoặc thuộc về entry, hoặc bị bỏ, đúng như khi không huỷ.
- Chunk chỉ còn bị bỏ lại trong hai trường hợp, đều giống hiện trạng: kết quả tạo entry không chắc chắn (`outcome_uncertain`, nơi code giữ chunk có chủ đích), và process chết giữa `finish`.

Còn lại hai giới hạn:

- Phần việc đồng bộ đang chạy (ví dụ k-means) không dừng được cho đến khi nó trả quyền.
- Các task mà Lance tự `tokio::spawn` vẫn chạy nốt; file chúng ghi ra trở thành file thừa.

Việc trả chỗ trong semaphore chỉ diễn ra sau khi drop xong, nên `execution_slots_used` luôn khớp với công việc thực sự đang chiếm chỗ.

**Tham chiếu trên master:**

- [`seaweed-worker/crates/lance/src/direct_read.rs:1618`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1618): `impl Drop for Upload`, kèm chú thích "An upload dropped before it was completed or aborted, as when the request writing it was cancelled, discards what it uploaded".
- [`seaweed-worker/crates/lance/src/direct_read.rs:1114`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1114): object store của worker ghi độc quyền khi gặp `PutMode::Create`.

### Dừng worker: `Shutdown` và runtime

Hiện nay khi nhận `AdminShutdown`, `serve_once` trả `ShutdownRequested` ngay, `run_with_metrics` thoát, và `main` kết thúc runtime. Các task tách rời của `Upload::finish` (bước 1c), và task `discard` mà `Drop for Upload` sinh ra, có thể bị giết trước khi kịp bỏ chunk. Worker cũng không gửi `WorkerAcknowledge` như Go worker, và bỏ qua `grace_period_seconds`.

Admin hiện chưa gửi `AdminShutdown` ở đâu cả, chỉ Go worker có đoạn xử lý nó. Vì vậy đây chưa phải đường chạy thật. Nhưng việc huỷ sinh ra nhiều task tách rời hơn, và khi worker bắt SIGTERM về sau thì cũng cần đúng cách xử lý này. Phase 1 làm như sau:

1. Khi nhận `Shutdown`: gửi `WorkerAcknowledge { accepted: true, message: "shutdown acknowledged" }`, rồi huỷ token của stream.
2. Chờ registry rỗng, tối đa `grace_period_seconds`, trong lúc heartbeat vẫn chạy. Trường này là `int32` có dấu, nên mọi giá trị `<= 0` đều dùng mặc định 10 giây. Việc chờ không polling. `Executions` giữ một `tokio::sync::watch` đếm số mục, cập nhật mỗi lần đăng ký và huỷ đăng ký, và shutdown chờ bằng `rx.wait_for(|n| *n == 0)` trong `tokio::time::timeout`. `wait_for` xét giá trị hiện tại trước khi chờ, nên không lỡ lần huỷ đăng ký nào. Không dùng lại `heartbeat_notify`: `notify_one` chỉ đánh thức một bên chờ, nên tác vụ heartbeat và shutdown sẽ giành nhau một lần đánh thức. Sau đó mới trả `ShutdownRequested`.
3. Chờ các task tách rời ghi file. Khi registry đã rỗng, gọi `tracker.close()` rồi chờ `tracker.wait()`, trong phần còn lại của cùng khoảng `grace_period_seconds`. Các task này là task async, nên `shutdown_timeout` ở bước 4 **không** chờ chúng: khi runtime dừng, mọi task async bị drop ở điểm `await` kế tiếp. Nếu không chờ ở bước này, một task `Upload::finish` còn dở sẽ bị drop, và các chunk nó chưa kịp gắn vào entry hay bỏ đi sẽ thành chunk mồ côi.
4. `main` tự dựng runtime thay cho `#[tokio::main]`: `Builder::new_multi_thread().worker_threads(n.max(2)).enable_all()`, với `n` lấy từ `std::thread::available_parallelism()`. Khi `run_with_metrics` trả về vì bất kỳ lý do gì, `main` chạy thêm `runtime.block_on(timeout(10s, tracker.wait()))` (không thừa với bước 3, vì `run_with_metrics` còn có thể thoát vì lỗi), rồi gọi `runtime.shutdown_timeout(10s)`. Drop runtime theo cách thông thường sẽ chờ vô hạn các task blocking, mà build index chạy trên một thread blocking (xem mục Truyền tiến độ ra ngoài) có thể vẫn đang kẹt trong k-means. `shutdown_timeout` chỉ giới hạn việc chờ các thread blocking đó.

`worker_threads >= 2` còn có lý do riêng. Trên pod giới hạn 1 CPU, Tokio chỉ tạo một worker thread. Khi đó bất kỳ job type nào làm việc đồng bộ dài trên worker thread (không chỉ k-means) đều chặn stream, heartbeat và việc nhận `CancelRequest`.

**Tham chiếu trên master:**

- [`seaweed-worker/crates/core/src/stream.rs:267`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L267-L271): `Shutdown` trả `ShutdownRequested` ngay. [`run_with_metrics`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L61-L64) thoát theo.
- [`weed/plugin/worker/worker.go:357`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L357-L364): Go worker trả `WorkerAcknowledge("shutdown acknowledged")`. Ngoài đoạn này, không có chỗ nào trong `weed/` dựng `AdminShutdown`.
- [`weed/pb/plugin.proto:387`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/pb/plugin.proto#L387-L390): `AdminShutdown.grace_period_seconds`.
- [`seaweed-worker/crates/lance/src/main.rs:119`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/main.rs#L119): `#[tokio::main]` mặc định, số worker thread bằng số CPU.
- Tokio 1.53.1 (`Cargo.lock` của master), `src/runtime/runtime.rs`, mục Shutdown: task async "keep running until they yield. Then they are dropped", còn task blocking "keep running until they return", và drop runtime thì chờ chúng vô hạn. `shutdown_timeout` chỉ giới hạn khoảng chờ task blocking.
- `tokio-util` 0.7.19 (`Cargo.lock` của master) có `task::TaskTracker`: sinh task qua tracker, rồi `close()` và `wait()` để chờ mọi task đã sinh.

## Heartbeat liệt kê `running_work`

Heartbeat được dựng từ registry. Mỗi execution có `listed = true` là một `RunningWork`:

| Trường | Giá trị | Admin dùng ở đâu |
| --- | --- | --- |
| `work_id` | `job_id` (với detection là `request_id`) | `executorLoadLocked`, `failExecutionsMissingFromHeartbeat` và `resendUndeliveredCancels` đều so khớp theo `job_id` |
| `kind` | `WORK_KIND_EXECUTION` hoặc `WORK_KIND_DETECTION` | Chỉ mục `EXECUTION` được tính vào chỗ đang dùng |
| `job_type` | Job type của request | Hiển thị tên việc đang giữ worker (`holders()`) |
| `state` | `JOB_STATE_RUNNING` |  |
| `progress_percent`, `stage` | Giá trị gần nhất từ `send_progress` |  |

**Thứ tự cập nhật.** Worker đặt `listed` sau khi đã giữ chỗ, và bỏ `listed` trước khi trả chỗ. Nhờ vậy số mục `EXECUTION` trong heartbeat luôn không vượt quá `execution_slots_used`. Điều này khớp với giả định của admin: "a worker counts a job before it lists it".

**Gửi heartbeat ngay.** Tác vụ heartbeat chờ đồng thời trên `ticker.tick()` và một `tokio::sync::Notify`. Core gọi `notify_one()` khi một execution bắt đầu chạy và khi nó kết thúc, giống `w.sendHeartbeat(send)` của Go worker.

Thay đổi này khiến ba đường xử lý của admin, vốn không chạy với Rust worker, bắt đầu hoạt động mà không phải sửa admin:

- **`resendUndeliveredCancels`** gửi lại một cancel chưa tới nơi, chừng nào heartbeat còn liệt kê job đó.
- **`failExecutionsMissingFromHeartbeat`** và **`failRestoredJobsMissingFromHeartbeat`** đóng những job mà worker không còn chạy, sau khi worker kết nối lại hoặc admin khởi động lại. Hiện nay các đường này bị bỏ qua, vì `itemizesAll` luôn là false.
- **`executorLoadLocked`** gọi đúng tên `lance_vector_index` cho chỗ đang bị chiếm, thay vì "unitemized work".

**Tham chiếu trên master:**

- [`weed/plugin/worker/worker.go:564`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L564): Go worker liệt kê execution với `WorkId = job_id`. Detection dùng `request_id` ([dòng 449](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L449)).
- [`seaweed-worker/crates/core/src/stream.rs:351`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L351): Rust worker luôn gửi `running_work` rỗng. Ticker của heartbeat ở [dòng 334](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L334).
- [`weed/admin/plugin/orphaned_execution.go:37`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/orphaned_execution.go#L37): "a worker counts a job before it lists it". Go worker giữ chỗ ở [`worker.go:548`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L548), rồi mới liệt kê ở dòng 564.
- [`weed/plugin/worker/worker.go:686`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L686): `sendHeartbeat`, được Go worker gọi ngay khi trạng thái execution đổi.
- [`weed/admin/plugin/plugin_monitor.go:311`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L311): `resendUndeliveredCancels` chỉ gửi lại khi heartbeat còn liệt kê job.
- [`weed/admin/plugin/orphaned_execution.go:52`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/orphaned_execution.go#L52) và [dòng 146](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/orphaned_execution.go#L146): điều kiện `itemizesAll`.
- [`weed/admin/plugin/plugin_scheduler.go:1342`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_scheduler.go#L1342): `executorLoadLocked` tính chỗ đang bị chiếm theo `running_work`.

## Huỷ an toàn trong `lance_vector_index`

Build index chuyển từ `dataset.create_index(...)` sang `create_index_builder(...)` với một `IndexBuildProgress` riêng của job. Các callback của nó trả lỗi khi token đã bị huỷ, và Lance 10 chuyển tiếp lỗi đó ra ngoài ở hầu hết các stage. Build tách khỏi commit: `execute_uncommitted` ghi file index mà chưa commit, handler kiểm token lần cuối, rồi mới commit bằng `CommitBuilder`.

```rust
// seaweed-worker/crates/lance/src/vector_index.rs
/// Build rồi commit một index IVF_FLAT. Trả về bảng ở version mới và UUID của index vừa build.
pub async fn build_cancellable(
    mut dataset: Dataset, req: BuildRequest, progress: Arc<JobProgress>,
) -> Result<(Dataset, Uuid)> {
    let params = VectorIndexParams::ivf_flat(req.partitions, req.metric); // metric do bên gọi chọn
    let mut builder = dataset
        .create_index_builder(&[req.column.as_str()], IndexType::Vector, &params)
        .name(req.name.clone())
        .replace(req.replace)
        .progress(progress.clone());
    let new_idx = builder.execute_uncommitted().await?; // file index đã ghi, chưa commit
    drop(builder);
    let uuid = new_idx.uuid;
    // Chép từ CreateIndexBuilder::execute: index cùng tên bị thay khi replace = true.
    let removed_indices = if req.replace {
        dataset.load_indices().await?.iter().filter(|i| i.name == new_idx.name).cloned().collect()
    } else {
        vec![]
    };
    // Điểm dừng cuối: sau `await` cuối cùng trước commit, để lệnh huỷ đến trong lúc
    // `load_indices` vẫn chặn được commit.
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

Cùng một hàm này phục vụ cả `lance_vector_index` (`replace = false`) và đường retrain của `lance_optimize_indices` (`replace = true`, hiện đi qua `build_with`). Cả hai dùng chung `vector_index.rs` và cùng giới hạn 3600 giây.

`BuildRequest` có trường `metric: DistanceType`, và hàm không tự tính metric. `lance_vector_index` truyền `distance_metric(&dataset, column)` như hiện nay. Đường retrain truyền metric của index đang có, `settings.metric.unwrap_or_else(|| distance_metric(..))`, đúng như `optimize` đang làm. Nếu tự tính lại, một bảng không có metadata `distance_metric` trên cột sẽ rơi về `L2`, và index `Cosine` hay `Dot` sẽ âm thầm đổi metric sau lần retrain.

`JobProgress` (trong `jobs/vector_index.rs`) giữ token và một `tokio::sync::watch::Sender` cho tiến độ. Mọi callback của nó làm hai việc:

- Nếu `token.is_cancelled()`, trả `Err(lance::Error::...)` kèm thông điệp `"canceled"`.
- Nếu không, ghi tiến độ mới vào `watch` (xem mục Báo tiến độ).

Handler không gọi build trên task của mình. Nó chạy `build_cancellable` trên một thread blocking (`spawn_blocking` rồi `Handle::block_on`), và chờ `JoinHandle` trong lúc chuyển tiếp tiến độ. Lý do nằm ở mục Truyền tiến độ ra ngoài.

Trước khi gọi build, handler kiểm tra token sau bước mở bảng và đếm dòng, để một lệnh huỷ đến sớm không phải đợi tới stage đầu tiên.

**Tham chiếu trên master:**

- [`seaweed-worker/crates/lance/src/vector_index.rs:203`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/vector_index.rs#L203): build hiện gọi `create_index`, không có progress.
- [`seaweed-worker/crates/lance/src/jobs/vector_index.rs:285`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/vector_index.rs#L285): handler báo tiến độ 10% đúng một lần.
- [`seaweed-worker/Cargo.lock:3305`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/Cargo.lock#L3305): `lance` được ghim ở 10.0.0.
- Lance 10.0.0: [`CreateIndexBuilder::progress`](https://docs.rs/crate/lance/10.0.0/source/src/index/create.rs) (`src/index/create.rs:122`) và trait [`IndexBuildProgress`](https://docs.rs/crate/lance-index/10.0.0/source/src/progress.rs) (`src/progress.rs:21`).
- Lance 10.0.0, [`src/index/create.rs`](https://docs.rs/crate/lance/10.0.0/source/src/index/create.rs): `execute_uncommitted` ở dòng 138. `execute` ở dòng 517–565 chỉ thêm phần tính `removed_indices`, dựng transaction và commit, tức đoạn được chép ở trên. Nó gọi `apply_commit`, vốn là `pub(crate)` ([`src/dataset.rs:1607`](https://docs.rs/crate/lance/10.0.0/source/src/dataset.rs)), nên worker dùng `CommitBuilder`. `TransactionBuilder` là public ([`src/dataset/transaction.rs:1662`](https://docs.rs/crate/lance/10.0.0/source/src/dataset/transaction.rs)).
- [`seaweed-worker/crates/lance/src/jobs/sort.rs:527`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/sort.rs#L527-L530): worker đã commit một transaction tự dựng bằng `CommitBuilder::new(WriteDestination::Dataset(..))`.
- [`seaweed-worker/crates/lance/src/vector_index.rs:224`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/vector_index.rs#L224-L247): đường retrain của `lance_optimize_indices` gọi `build_with(.., replace = true, ..)`, với metric lấy từ index đang có ([dòng 244](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/vector_index.rs#L244-L247)). `distance_metric` rơi về `L2` khi cột không có metadata ([dòng 30](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/vector_index.rs#L30-L40)).

### Điểm dừng theo từng stage (Lance 10.0.0, đường IVF_FLAT)

| Stage | Dừng nhờ | Độ trễ tối đa sau khi huỷ |
| --- | --- | --- |
| Mở bảng, đếm dòng | Handler tự kiểm token khi xong bước này | Thời gian mở bảng và đếm dòng |
| `train_ivf` | Chỉ ở `stage_start` và `stage_complete`. Lỗi trong `stage_progress` bị Lance bỏ qua (`index/vector/ivf.rs:3009`), và `train_kmeans` chạy đồng bộ bằng rayon | Cả thời gian train k-means: mẫu khoảng 256 × số partition vector, tối đa 50 vòng lặp (mặc định của `IvfBuildParams`) |
| `train_quantizer` | `stage_start`, `stage_complete` | Một stage |
| `shuffle` | `stage_progress` sau mỗi batch (`v3/shuffler.rs:533`) | Một batch |
| `merge_partitions` | `stage_progress` sau mỗi partition (`index/vector/builder.rs:1170`) | Một partition |
| Sau `execute_uncommitted`, trước commit | Handler kiểm token lần cuối, sau `load_indices` (đường `replace = true`) và ngay trước `CommitBuilder::execute`. Sau `stage_complete("merge_partitions")` (`index/vector/builder.rs:328`), Lance không gọi callback nào nữa, nên đây là điểm dừng duy nhất còn lại | Không đáng kể |
| `CommitBuilder::execute` | Không dừng. Commit chạy tới hết | Không áp dụng: job được báo thành công, hoặc đi qua bước đối soát nếu commit trả lỗi |

**Tham chiếu (Lance 10.0.0, phiên bản ghim trong `Cargo.lock` của master):**

- [`lance/src/index/vector/ivf.rs`](https://docs.rs/crate/lance/10.0.0/source/src/index/vector/ivf.rs), dòng 3009: lỗi của `stage_progress("train_ivf")` chỉ được ghi log.
- [`lance-index/src/vector/v3/shuffler.rs`](https://docs.rs/crate/lance-index/10.0.0/source/src/vector/v3/shuffler.rs), dòng 533: lỗi của `stage_progress("shuffle")` được trả ra ngoài.
- [`lance/src/index/vector/builder.rs`](https://docs.rs/crate/lance/10.0.0/source/src/index/vector/builder.rs), dòng 1170: lỗi của `stage_progress("merge_partitions")` được trả ra ngoài.

### Trạng thái bảng sau khi huỷ

- **Huỷ trước khi commit:** bảng giữ nguyên version cũ và không có index. File index đã ghi xong (dưới `_indices/<uuid>/`) trở thành file thừa. Upload đang dở được bỏ ngay nhờ `Drop for Upload`. `lance_cleanup_versions` xóa file thừa khi nó cũ hơn 7 ngày (`UNVERIFIED_THRESHOLD_DAYS`, `dataset/cleanup.rs:319`), và chỉ trong những lần cleanup thực sự chạy.
- **Huỷ trong lúc commit:** chỉ xảy ra khi lệnh huỷ đến sau lần kiểm token cuối cùng. Commit không bị ngắt, nên job được báo thành công. Nếu commit trả lỗi (ví dụ mất kết nối giữa chừng), manifest vẫn được tạo độc quyền (`PutMode::Create`), nên bảng ở version cũ hoặc version mới có index, cả hai đều hợp lệ. Bước đối soát ở mục dưới xác định là version nào. Lần chạy sau cũng tự cân bằng lại nhờ kiểm tra `skip_reason` (`"already indexed"`).

**Tham chiếu trên master:**

- [`seaweed-worker/crates/lance/src/direct_read.rs:1618`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1618) (`Drop for Upload`) và [dòng 1114](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1114) (`PutMode::Create` độc quyền).
- [`seaweed-worker/crates/lance/src/jobs/cleanup.rs:103`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/cleanup.rs#L103): `lance_cleanup_versions` chạy với `delete_unverified: false`. Ngưỡng 7 ngày nằm ở [`lance/src/dataset/cleanup.rs`](https://docs.rs/crate/lance/10.0.0/source/src/dataset/cleanup.rs), dòng 319.
- [`seaweed-worker/crates/lance/src/jobs/vector_index.rs:82`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/vector_index.rs#L82): `skip_reason` trả `"already indexed"`. Handler kiểm tra điều kiện này ở [dòng 269](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/vector_index.rs#L269).

### Quy tắc báo kết quả

Core quyết định dựa trên kết quả thật của handler, không chỉ dựa vào token. Ở chế độ Cooperative, future của handler không bao giờ bị drop vì huỷ, nên các quy tắc dưới đây luôn áp dụng được. Core xét các quy tắc theo thứ tự từ trên xuống, và quy tắc đầu tiên khớp sẽ quyết định:

1. Handler trả `Ok` → báo thành công, kể cả khi token đã bị huỷ.
2. Handler trả lỗi mang dấu `OutcomeUnknown` → báo lỗi `commit outcome unknown: <chi tiết>`. Kết quả này **không bao giờ** bị đổi thành `canceled`, kể cả khi token đã bị huỷ. `OutcomeUnknown` là một kiểu lỗi mới trong `seaweed-worker-core`. Handler gắn nó vào chuỗi lỗi bằng `anyhow::Error::context`, và core nhận ra nó bằng `err.downcast_ref::<OutcomeUnknown>()`. Metric `job_finished` dùng nhãn `result="unknown"`.
3. Handler trả lỗi khác trong khi token đã bị huỷ → báo `canceled: <lý do>`.
4. Handler trả lỗi trong khi token chưa bị huỷ → báo lỗi như hiện nay.
5. Ở chế độ Drop, future bị drop → báo `canceled: <lý do>`. Xem giới hạn của chế độ này ở mục Hai chế độ huỷ.

**Đối soát trước khi báo lỗi.** Chỉ lỗi trả về từ `CommitBuilder::execute` (mang dấu `CommitAttempted { uuid }`) mới cần đối soát. Mọi lỗi khác xảy ra trước commit, nên chắc chắn bảng chưa đổi, và handler không tốn thêm một lần mở bảng khi bị huỷ sớm. Với lỗi mang dấu `CommitAttempted`, handler mở lại bảng và tìm `uuid` trong `dataset.load_indices()`. Bước này dùng chung cho `lance_vector_index` và đường retrain của `lance_optimize_indices`, vì cả hai cùng gọi `build_cancellable`:

- Có index mang đúng `uuid` → lần build này đã commit. Handler đi tiếp theo đường thành công như bình thường, trên bảng vừa mở lại, rồi gửi `JobCompleted { success: true }` và trả `Ok` (quy tắc 1). Với `lance_optimize_indices`, đường thành công gồm việc tính `unindexed_rows_after`, cộng `rows_indexed`, và báo `retrained = true`. Core không tự gửi `JobCompleted` khi handler trả `Ok`, nên handler không được bỏ qua bước gửi này.
- Lỗi commit đến từ `DropGuard` (lỗi object store với `store: "DropGuard"`), hoặc lúc mở lại thì bảng không còn (`NotFound`) → bảng đã bị drop trong lúc build. `DropGuard` chặn mọi lần ghi vào bảng đã bị drop. Nếu manifest của lần ghi này kịp ghi xong trước khi phát hiện drop, nó xoá lại manifest đó. Vì vậy không có bảng nào, kể cả một bảng mới tạo lại cùng tên, mang index của lần build này. Handler trả lỗi gốc, quy tắc 3 hoặc 4 quyết định kết quả, chứ không gắn `OutcomeUnknown`.
- Bước kiểm tra lỗi vì lý do khác → handler trả lỗi gắn `OutcomeUnknown` (quy tắc 2). Job vì vậy không bị báo `canceled` dù token đã bị huỷ. Detection lần sau sẽ đối soát lại nhờ `skip_reason`.
- Kiểm tra thành công, không có `uuid` đó, và lỗi commit mang dấu `CreateOutcomeUncertain` → handler trả lỗi gắn `OutcomeUnknown` (quy tắc 2). Filer có thể đã nhận lệnh tạo manifest mà không kịp trả lời, và áp dụng nó sau lần kiểm tra này. Code hiện tại đã tính tới trường hợp đó: `Upload::finish` giữ lại các chunk thay vì bỏ đi. Nên không có `uuid` lúc kiểm tra chưa chứng minh được là commit đã thất bại.
- Kiểm tra thành công, không có `uuid` đó, và lỗi commit không mang dấu đó (filer từ chối rõ ràng, hoặc Lance báo xung đột trước khi ghi manifest) → handler trả lỗi gốc. Quy tắc 3 hoặc 4 quyết định kết quả.

`CreateOutcomeUncertain` là một kiểu lỗi mới trong `direct_read.rs`. `Upload::finish` gắn nó vào lỗi trả về ở đúng hai nhánh đang giữ chunk: lỗi được `outcome_uncertain` xếp là không chắc chắn, và lần `lookup` sau khi tạo entry thất bại. Lance bọc lỗi của object store trong lỗi của chính nó, nên handler tìm dấu này bằng cách duyệt chuỗi `source()` và `downcast_ref` ở từng mức. Test ở bước 1b phải xác nhận dấu này còn thấy được sau khi đi qua `CommitBuilder::execute`.

So theo `uuid` chứ không theo tên index. Nếu so theo tên (`index_names` không rỗng), hai trường hợp sẽ bị báo thành công sai: một worker khác vừa commit `vector_idx` trong lúc lần build này thất bại, và đường `replace = true`, vốn bắt đầu từ một bảng đã có `vector_idx`.

**Tham chiếu trên master:**

- [`seaweed-worker/crates/core/src/stream.rs:437`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L437): chỗ core nhận kết quả của handler và chọn `success`.
- [`seaweed-worker/crates/lance/src/drop_guard.rs:99`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/drop_guard.rs#L99-L132): lỗi `store: "DropGuard"` khi bảng đã bị drop hoặc bị thay. [Dòng 217](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/drop_guard.rs#L217-L235): xoá lại manifest vừa ghi nếu bảng biến mất giữa lúc kiểm và lúc ghi. Bảng được mở với guard này qua [`dataset::open`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/dataset.rs#L76-L85).
- [`seaweed-worker/crates/lance/src/jobs/indices.rs:309`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/indices.rs#L309-L338): đường thành công của `lance_optimize_indices` (tính `after`, cộng `rows_indexed`, báo `retrained`).
- [`seaweed-worker/crates/lance/src/direct_read.rs:1467`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1467-L1496): "A create the filer took and never answered may still be applied". `Upload::finish` giữ chunk và trả lỗi khi `lookup` thất bại ([dòng 1477](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1477)) và khi `outcome_uncertain` ([dòng 1489](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1489)). Đây là hai nhánh gắn `CreateOutcomeUncertain`.
- [`weed/admin/plugin/plugin_monitor.go:391`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L391): `attemptEnded`. Kết quả của một lần chạy đã đóng chỉ được ghi log, nên phía worker phải báo đúng kết quả thật.

### Vì sao tách build và commit

Bản trước của tài liệu dùng `create_index_builder(..).await`, tức `execute`, để build và commit trong một lần gọi. Tách hai bước ra có bốn lợi ích:

- Token được kiểm ngay trước commit. Lệnh huỷ đến khi `merge_partitions` đã xong không còn bị bỏ qua.
- Handler biết `uuid` của index trước khi commit, nên bước đối soát so đúng index của lần build này.
- `job_id` được ghi vào transaction (`transaction_properties`), nên xem lịch sử bảng là biết job nào đã tạo index.
- Thống nhất với thiết kế IVF_PQ ở PR #49. Thiết kế đó cũng build bằng `execute_uncommitted` và kiểm hạn chót ngay trước commit, nên hai việc dùng chung một hàm, và `build_cancellable` không phải sửa hai lần.

Cái giá là chép khoảng 20 dòng commit của `CreateIndexBuilder::execute`, và commit qua `CommitBuilder` thay cho `apply_commit`. Test ở bước 1b phải xác nhận rằng hai đường commit này cho cùng kết quả, kể cả khi gặp xung đột với một commit khác.

## Báo tiến độ trong lúc build

Cùng `JobProgress` đó đổi stage của Lance thành phần trăm, để admin không còn đứng ở 10%. Bước `train_ivf` vẫn báo được tiến độ dù không huỷ được, với điều kiện build chạy trên thread blocking như mô tả ở dưới.

| Stage | Dải phần trăm | Cách tính trong dải |
| --- | --- | --- |
| Mở bảng, đếm dòng | 0–10 | Báo 10% khi xong, như hiện nay |
| `train_ivf` | 10–40 | `completed / total`, với `total` = `max_iters` từ `stage_start`. Chặn trên ở 1, vì số vòng được cộng dồn qua nhiều lần chạy k-means |
| `train_quantizer` | 40–42 | Chỉ ở ranh giới stage |
| `shuffle` | 42–70 | `rows / total` |
| `merge_partitions` | 70–97 | `partition / num_partitions` |
| Commit | 97–100 | 100% đến cùng `JobCompleted` |

Các dải trên chỉ là ước lượng ban đầu. Chúng nên được chỉnh lại theo thời gian thực đo được của từng stage trên bảng 50.000 và 1.000.000 dòng.

**Truyền tiến độ ra ngoài.** Lance giữ `Arc<dyn IndexBuildProgress>` với lifetime `'static`, nhưng handler chỉ có tham chiếu mượn `&dyn ExecutionSender`. Vì vậy:

1. `JobProgress` ghi trạng thái mới nhất vào một `tokio::sync::watch`.
2. Build chạy trên một thread blocking: `spawn_blocking(move || handle.block_on(build_cancellable(..)))`, với `handle = Handle::current()`.
3. Task của handler chờ đồng thời `JoinHandle` của build và `watch::Receiver::changed()` (`tokio::select!`), và gọi `sender.send_progress` mỗi khi có tiến độ mới.

**Vòng chuyển tiếp không bao giờ kết thúc trước build.** Handler chỉ trả về sau khi `JoinHandle` đã xong:

```rust
let mut forward = true;
let built = loop {
    tokio::select! {
        biased;
        r = &mut build => break r,                 // JoinHandle của build
        changed = rx.changed(), if forward => {
            // Stream đã đóng, hoặc JobProgress đã bị drop: chỉ ngừng chuyển tiếp, không trả lỗi.
            let sent = changed.is_ok() && sender.send_progress(update_from(&rx)).is_ok();
            if !sent { forward = false; }
        }
    }
};
let (dataset, uuid) = built.map_err(|e| anyhow!("build task failed: {e}"))??; // JoinError (panic) thành lỗi
```

Không dùng `?` cho `send_progress` hay `changed()`. Khi stream đóng, `StreamSender::send` trả lỗi. Nếu handler thoát vì lỗi đó, `JoinHandle` bị bỏ lại trong khi `build_cancellable` vẫn chạy trên thread blocking (k-means, hay `CommitBuilder::execute`). Core sẽ huỷ đăng ký và trả chỗ quá sớm, admin có thể giao một build thứ hai cho worker `--max-concurrency 1` này, và heartbeat không còn liệt kê build đang chạy. Như vậy là phá vỡ chế độ Cooperative và bất biến qua reconnect (mục Registry và phân cấp token).

**Vì sao build không được chạy trên task của handler.** Trong Lance 10.0.0, `do_train_ivf_model` sinh `progress_worker` bằng `tokio::spawn`, rồi gọi `train_kmeans` đồng bộ ngay trên task đang chạy build (`ivf.rs:3005–3037`). Có hai hệ quả:

- Nếu build và vòng chuyển tiếp nằm chung một `select!` trên cùng task, thì trong suốt `train_kmeans`, future của build không trả quyền, nên nhánh `watch` không bao giờ được poll. Admin đứng ở 10% suốt `train_ivf`. Bản trước của tài liệu đặt build như vậy.
- Gửi tiến độ thẳng từ `progress_worker` bằng một sender `'static` cũng không đủ, kể cả khi runtime có nhiều thread. `tokio::spawn` gọi từ một worker thread đặt task mới vào LIFO slot của chính thread đó. Thread khác không lấy (steal) được task trong LIFO slot, mà thread này lại đang bị `train_kmeans` chặn. Vì vậy `progress_worker` chỉ được chạy khi k-means đã xong. Tokio chỉ cho tắt LIFO slot bằng `disable_lifo_slot`, một API cần `tokio_unstable`.

Chạy build trên thread blocking giải quyết cả hai. `tokio::spawn` gọi từ thread blocking đưa task vào hàng đợi chung, nên một worker thread nào đó chạy `progress_worker` ngay. Task của handler cũng không bị chặn, nên vẫn chuyển tiếp tiến độ được. Ngoài ra k-means không còn chiếm worker thread nào, nên stream, heartbeat và việc nhận `CancelRequest` vẫn chạy trên pod 1 CPU. Cách này giữ được Cooperative: handler chờ build tự dừng chứ không bỏ ngang nó.

**Giới hạn tần suất gửi.** Worker gửi một `JobProgressUpdate` khi stage đổi, hoặc khi đã qua ít nhất 5 giây kể từ lần gửi trước. Nội dung `stage` có dạng `"shuffle 1200000/5000000 rows"`. Mỗi lần gửi cũng cập nhật `UpdatedAt` của job bên admin, nên bộ quét job treo (24 giờ không có cập nhật) không nhầm một lần build dài là job đã chết.

**Tham chiếu trên master:**

- [`weed/admin/plugin/plugin_monitor.go:896`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L896): `handleJobProgressUpdate` cập nhật `UpdatedAt` của job.
- [`weed/admin/plugin/plugin_monitor.go:25`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L25): job treo bị quét sau 24 giờ không cập nhật, hoặc sau 15 phút nếu mất worker.
- [`seaweed-worker/crates/lance/src/jobs/vector_index.rs:289`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/vector_index.rs#L289): mốc 10% hiện có.
- Lance 10.0.0, [`lance/src/index/vector/ivf.rs`](https://docs.rs/crate/lance/10.0.0/source/src/index/vector/ivf.rs), dòng 3005–3037: `progress_worker` được sinh bằng `tokio::spawn`, còn `train_kmeans` (dòng 3030) chạy đồng bộ trên task gọi build. Chuỗi gọi từ `build_ivf_model` tới đây chỉ gồm các hàm async, không có `spawn_blocking`.
- Tokio 1.53.1, `src/runtime/scheduler/multi_thread/worker.rs`: `schedule_local` đặt task mới sinh trên worker thread vào `lifo_slot`. `src/runtime/builder.rs`, tài liệu của `disable_lifo_slot`: "this slot cannot be stolen by other worker threads", và API này thuộc phần unstable.

## Chống hai lần build song song trên cùng bảng

Hai lần build song song không làm hỏng bảng, chỉ lãng phí tài nguyên. Vì vậy phase 1 chỉ thu hẹp khoảng thời gian có thể xảy ra chuyện này, còn việc chặn hẳn để sang phase 2.

**Vì sao không hỏng.** Hai `CreateIndex` cùng tên `vector_idx` sẽ xung đột nhau. Bộ giải quyết xung đột của Lance trả `retryable_conflict_err` cho lần commit sau, khi có `has_regular_name_conflict` (`io/commit/conflict_resolver.rs:606–621`). Khi thử lại, xung đột tên vẫn còn, nên bảng chỉ có một index. Kết luận này rút ra từ việc đọc code, chưa chạy thử.

**Phase 1 thu hẹp khoảng thời gian bị lãng phí:**

- Huỷ giờ đã có tác dụng, nên lần build cũ dừng trong độ trễ của bảng điểm dừng. Trường hợp xấu nhất là bảng đang ở bước train k-means.
- Khi chỉ có một worker, nó vẫn liệt kê job cũ cho tới khi dừng hẳn. Admin vì vậy không giao job mới cho nó trong lúc đó.
- Lần build mới vẫn kiểm tra `skip_reason` trước khi làm gì.

**Phase 2 (sửa admin, tuỳ chọn).** Trong `filterProposalsWithActiveJobs` (`plugin_scheduler.go:1864`), coi một job là vẫn đang chạy nếu heartbeat của bất kỳ worker nào còn liệt kê `job_id` của nó trong `running_work`, kể cả khi job đã ở trạng thái `canceled` hay `failed`.

- Registry của admin đã có heartbeat của từng worker, nên chỉ cần tạo tập `job_id` đang được liệt kê, rồi đổi chúng thành `DedupeKey` qua `r.jobs`. Chỉ lấy những mục có `kind == WORK_KIND_EXECUTION` và `job_type` bằng job type đang lọc, để không lẫn detection hay job type khác.
- Giới hạn: một job đã đóng có thể không còn trong `r.jobs`, vì đã bị evict hoặc vì admin vừa khởi động lại và chưa nạp job đã đóng. Khi đó không đổi được `job_id` thành `DedupeKey`, và job đó không chặn được đề xuất trùng, giống hiện nay. Phase 2 chấp nhận giới hạn này. Nếu đo được rằng nó xảy ra thường xuyên, có thể tra thêm store của admin.
- Thay đổi này cũng có lợi cho Go worker: một job Go đã bị huỷ nhưng đang dừng chậm sẽ không bị đề xuất trùng.

**Không chọn: khoá cấp bảng phía worker** (một file lease có TTL trong thư mục bảng). Cách này phải gia hạn lease và xử lý lease mồ côi khi worker chết, trong khi Lance đã bảo đảm tính đúng.

**Tham chiếu trên master:**

- [`weed/admin/plugin/plugin_scheduler.go:1864`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_scheduler.go#L1864): `filterProposalsWithActiveJobs`, chỉ xét trạng thái của job ([`isActiveTrackedJobState`, dòng 1929](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_scheduler.go#L1929)).
- [`seaweed-worker/crates/lance/src/jobs/vector_index.rs:269`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/vector_index.rs#L269): lần build mới kiểm tra `skip_reason` trước khi làm gì.
- Lance 10.0.0, [`lance/src/io/commit/conflict_resolver.rs`](https://docs.rs/crate/lance/10.0.0/source/src/io/commit/conflict_resolver.rs), dòng 606–621: hai `CreateIndex` cùng tên xung đột nhau, và lần commit sau nhận `retryable_conflict_err`.

## Tương thích và rollout

Không đổi proto, và phase 1 không đổi admin. Admin hiện tại đã đọc `WorkerAcknowledge` (chỉ ghi log khi `accepted = false`) và `running_work` từ Go worker. Worker không lưu trạng thái, nên rollback chỉ là triển khai lại image cũ.

Ba thay đổi hành vi cần ghi trong release note:

1. **Job của một stream đã đóng sẽ bị huỷ.**
   - Hiện nay job vẫn chạy tiếp sau khi stream đóng, nhưng `JobCompleted` của nó đi vào channel của stream cũ và bị mất. Vì vậy admin chẳng mất gì đang nhận được.
   - Riêng trường hợp build index: lần build đó vốn có thể commit xong, giờ thì phải chạy lại.
2. **`itemizesAll` của admin chuyển thành true.** Sau khi worker kết nối lại, execution của stream cũ vẫn được liệt kê cho tới khi nó dừng hẳn. Khi nó biến khỏi heartbeat, admin đóng job sau 2 heartbeat (`orphanedExecutionMisses`). Điều này khớp với hành vi ở điểm 1.
3. **Worker từ chối execution khi hết chỗ, thay vì để nó chờ.** Admin đã xử lý "executor is at capacity" của Go worker: đưa job trở lại hàng đợi và thử lại sau backoff, không tính là thất bại. Khác biệt duy nhất là job chờ ở hàng đợi của admin thay vì trên worker.

**Tham chiếu trên master:**

- [`weed/plugin/worker/worker.go:583`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L583): job của Go worker chết theo stream, nên điểm 1 đưa Rust worker về cùng hành vi.
- [`weed/admin/plugin/orphaned_execution.go:16`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/orphaned_execution.go#L16) (`orphanedExecutionMisses = 2`) và [dòng 52](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/orphaned_execution.go#L52) (`itemizesAll`).

| Bước | Nội dung | Phụ thuộc |
| --- | --- | --- |
| 1a | Core: registry (một map, sống ngoài `serve_once`), phân cấp token, đăng ký đồng bộ trước `tokio::spawn`, `CancelRequest` và `WorkerAcknowledge`, từ chối ngay khi hết chỗ, `CancelMode` (Drop, Cooperative), mỗi execution một `JobCompleted` và mỗi detection một `DetectionComplete`, `running_work`, gửi heartbeat ngay, nhãn metric `canceled`, `Shutdown` có ack và thời gian chờ. `main` tự dựng runtime với `worker_threads >= 2` và `shutdown_timeout`. Hàm `drop_on_cancel`. `lance_cleanup_versions` chuyển sang Cooperative, chia theo bước ở nhánh purge | 1c nên vào trước hoặc cùng lúc |
| 1b | `lance_vector_index` và đường retrain của `lance_optimize_indices`: Cooperative, `build_cancellable` (`execute_uncommitted`, kiểm token, `CommitBuilder`) chạy trên thread blocking, `JobProgress` (huỷ có kiểm soát và báo tiến độ), vòng chuyển tiếp luôn chờ build xong, `metric` do bên gọi truyền vào, đối soát theo `uuid` khi commit lỗi (kể cả trường hợp `DropGuard`). Hai nhánh `optimize_indices` của `lance_optimize_indices` chạy trong `drop_on_cancel` | 1a, để có token |
| 1c | `Upload::finish` tạo entry trong một task tách rời. Task này và task `discard` của `Drop for Upload` được sinh qua `TaskTracker` chung | Không. Bước 1a dùng tracker này khi dừng worker |
| 2 | Admin: giữ `dedupe_key` của job chừng nào còn trong `running_work` | 1a, để có `running_work` |

### Rà soát các job type khác

Các job type Lance khác được huỷ qua core ngay từ bước 1a, ở chế độ Drop. Về lý thuyết chúng đã phải chịu được crash, nhưng drop có thể xảy ra nhiều lần hơn crash rất nhiều. Kết quả rà soát đến nay:

| Job type | Kết luận | Lý do |
| --- | --- | --- |
| `lance_cleanup_versions`, nhánh cleanup thường | **Cooperative**: kiểm token trước khi gọi `cleanup_old_versions`, rồi chạy tới hết, không drop | Lance xoá data và index file của các version cũ trước, rồi mới xoá các file `.manifest` cũ ở cuối stream (`dataset/cleanup.rs:684`). Drop giữa chừng để lại manifest cũ trỏ tới file đã bị xoá. Truy vấn time-travel hay restore vào các version đó sẽ gặp `NotFound` cho tới lần cleanup kế tiếp |
| `lance_cleanup_versions`, nhánh purge | **Cooperative, chia theo bước**: token được truyền vào `execute_purge` và `purge::purge`. Các bước của `rebuild` (`compact_files`, `optimize_indices(retrain)`, `rebuild_scalar_indices`, ghi `PURGE_REBUILT_KEY`) chạy trong `drop_on_cancel`, và token được kiểm giữa các bước. `cleanup_old_versions` theo cùng quy tắc với nhánh cleanup thường | Purge có giới hạn 3600 giây. Nếu chỉ kiểm token trước khi vào purge, cả giờ đó không huỷ được. Dừng trước khi ghi `PURGE_REBUILT_KEY` thì lần sau chỉ chạy lại rebuild (`purge.rs:116–166`) |
| `lance_sort` | Drop được | Đã có bước phục hồi `TEXT_FIELDS_CHECKED_KEY` ngay sau commit (`sort.rs:527–533`) |
| `lance_optimize_indices` | **Cooperative, chia theo nhánh**: nhánh retrain dùng `build_cancellable` (bước 1b). Hai nhánh gọi `dataset.optimize_indices(..)`, tức nhánh delta/merge của bảng vector và nhánh bảng non-vector, kiểm token trước khi gọi rồi chạy trong `drop_on_cancel` | Hai nhánh `optimize_indices` không có tiến độ hay token, nên nếu không bọc thì handler Cooperative sẽ không huỷ được chúng. Bọc lại thì chúng giữ đúng hành vi của chế độ Drop, kể cả giới hạn của nó: drop ngay sau commit thì vẫn báo `canceled`. Detection lần sau sẽ đối soát lại |
| `lance_compact`, `lance_metadata_index`, `lance_text_index` | Còn phải rà soát trước khi merge 1a | `metadata_index` có chuỗi nhiều bước với `recovery_floor` |

**Tham chiếu:**

- Lance 10.0.0, [`lance/src/dataset/cleanup.rs`](https://docs.rs/crate/lance/10.0.0/source/src/dataset/cleanup.rs), dòng 670–725: `all_files = stream::iter(vec![unreferenced_files, manifest_files]).flatten()` (dòng 684), tức file không còn được tham chiếu trước, manifest cũ sau.
- [`seaweed-worker/crates/lance/src/jobs/cleanup.rs:368`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/cleanup.rs#L368): chỗ gọi `cleanup_old_versions`. Purge có giới hạn 3600 giây ([dòng 162](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/cleanup.rs#L162-L167)), và chuỗi bước của nó nằm ở [`purge.rs:116`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/purge.rs#L116-L166).
- [`seaweed-worker/crates/lance/src/jobs/indices.rs:257`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/indices.rs#L257-L339): `OptimizeIndicesHandler::execute`. Nhánh bảng non-vector ở [dòng 298](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/indices.rs#L298-L307), nhánh delta/merge ở [`vector_index.rs:251`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/vector_index.rs#L251-L261).
- [`seaweed-worker/crates/lance/src/jobs/sort.rs:527`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/sort.rs#L527-L533) và [`purge.rs:147`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/purge.rs#L147-L165).

## Kế hoạch test

Unit test viết theo kiểu `#[tokio::test]` đang có trong `stream.rs`. Integration test chạy trên `weed mini` với admin và Rust worker.

| # | Tầng | Kịch bản | Kết quả mong đợi |
| --- | --- | --- | --- |
| 1 | Core | Huỷ theo `request_id` một handler Drop có future không bao giờ xong | `WorkerAcknowledge` với `accepted = true`, `JobCompleted` với `canceled: <lý do>`, `execution_used() == 0` |
| 2 | Core | Huỷ theo `job_id` | Như test 1 |
| 3 | Core | Huỷ một `target_id` không tồn tại | `accepted = false`, kèm `"cancel target not found"` |
| 4 | Core | Giới hạn 1 chỗ, gửi job thứ hai khi job đầu đang chạy | Job thứ hai nhận ngay `JobCompleted` với `"executor is at capacity"`, handler của nó không chạy, `running_work` chỉ có job đầu |
| 5 | Core | Gọi `send_progress` rồi đọc heartbeat | `running_work` có `work_id = job_id` cùng tiến độ và stage. Số mục liệt kê không vượt `execution_slots_used` ở bất kỳ thời điểm nào |
| 6 | Core | Stream đóng khi execution đang chạy | Token của execution bị huỷ. Chỗ được trả |
| 7 | Core | Handler Cooperative chờ một `await` dài, huỷ token, rồi handler trả `Ok` | Future không bị drop. Báo thành công, không báo `canceled` |
| 8 | Core | Handler Cooperative trả lỗi sau khi token đã bị huỷ | Báo `canceled: <lý do>` |
| 9 | Core | Handler Cooperative trả lỗi gắn `OutcomeUnknown` sau khi token đã bị huỷ | Báo `commit outcome unknown`, không báo `canceled`. Metric có `result="unknown"` |
| 10 | Core | Gửi `CancelRequest` liền ngay sau `ExecuteJobRequest` trên cùng stream | `accepted = true`. Handler không chạy, hoặc bị huỷ ngay |
| 11 | Core | Huỷ hai lần cùng `target_id`. Riêng: hai attempt cùng `job_id`, attempt cũ thoát trước | Lần huỷ thứ hai trả `"cancel target not found"` hoặc `accepted` tuỳ mục còn trong registry, không panic. Huỷ theo `job_id` sau khi attempt cũ thoát vẫn tìm thấy attempt mới |
| 12 | Core | `CancelRequest` với `target_id` rỗng khi đang có detection chạy | `accepted = false`, `"cancel target is required"`. Detection không bị huỷ |
| 13 | Core | Huỷ một detection đang chạy, và một detection đang chờ chỗ | `DetectionComplete { success: false }`, chỗ của detection được trả, metric có `result="canceled"` |
| 14 | Core | Stream đóng khi execution còn đang chạy và không dừng ngay (giả lập k-means), worker kết nối lại | Heartbeat trên stream mới vẫn liệt kê execution đó, `execution_slots_used` khớp số mục cho tới khi nó dừng |
| 15 | Core | Handler Drop gửi `JobCompleted { success: true }`, rồi bị huỷ khi đang ở một `await` phía sau | Chỉ có đúng một `JobCompleted`, với `success = true` |
| 16 | Core | `Shutdown` khi một execution đang chạy | `WorkerAcknowledge("shutdown acknowledged")`, token bị huỷ, worker chờ tối đa `grace_period_seconds` rồi thoát |
| 17 | Lance | `Shutdown` khi một task `Upload::finish` tách rời còn đang chờ filer | Worker chỉ thoát sau khi task đó xong (chunk thuộc entry, hoặc bị bỏ), trong giới hạn `grace_period_seconds` |
| 18 | Core | `Shutdown` với `grace_period_seconds = -5`, execution cuối cùng kết thúc sau 1 giây | Worker chờ theo mặc định 10 giây, và thoát ngay khi registry rỗng (khoảng 1 giây), không đợi hết hạn |
| 19 | Core | Handler detection ở chế độ Drop gửi `DetectionComplete { success: true }`, rồi bị huỷ ở một `await` phía sau | Chỉ có đúng một `DetectionComplete`, với `success = true` |
| 20 | Core | Stream đã đóng, handler gửi `JobCompleted { success: true }` (nhận lỗi gửi) rồi trả `Err` vì `?` | Không có tin thứ hai. Metric `job_finished` ghi `result="ok"` |
| 21 | Lance | `build_cancellable` trên bảng nhỏ, token bị huỷ ở `stage_start("shuffle")` | Lỗi `canceled`. Version của bảng không đổi, `index_names` rỗng |
| 22 | Lance | Token bị huỷ sau `stage_complete("merge_partitions")`, trước commit | Lỗi `canceled`. Version của bảng không đổi, `index_names` rỗng |
| 23 | Lance | `CommitBuilder::execute` trả lỗi sau khi manifest đã ghi (giả lập), token đã bị huỷ | Handler đối soát, thấy đúng `uuid` trong `load_indices`, gửi `JobCompleted { success: true }` rồi trả `Ok`. Chỉ có một `JobCompleted` |
| 24 | Lance | Như test 23, nhưng bước đối soát cũng lỗi (giả lập) | Handler trả lỗi gắn `OutcomeUnknown`. Job báo `commit outcome unknown`, không báo `canceled` |
| 25 | Lance | Bảng đã có `vector_idx` (đường `replace = true`), commit trả lỗi không mang dấu `CreateOutcomeUncertain`, manifest không được ghi | Đối soát không thấy `uuid` mới, job báo lỗi chứ không báo thành công |
| 26 | Lance | Như test 25, nhưng lỗi tạo manifest là không chắc chắn (filer không trả lời) | Dấu `CreateOutcomeUncertain` vẫn thấy được sau `CommitBuilder::execute`. Job báo `commit outcome unknown`, không báo lỗi thường hay `canceled` |
| 27 | Lance | Đường `replace = true`, token bị huỷ trong lúc `load_indices` | Lỗi `canceled`, không commit. Version của bảng không đổi |
| 28 | Lance | Build bằng `build_cancellable` và bằng `create_index` trên cùng bảng, kể cả khi có một commit khác chen vào | Hai bảng có cùng index. Đường mới xử lý xung đột như `CreateIndexBuilder::execute`. Transaction có `job_id` |
| 29 | Lance | Build trên runtime 2 thread, bảng đủ lớn để `train_ivf` kéo dài | Tiến độ trong dải 10–40 đến admin trong lúc k-means chạy. Heartbeat vẫn đều |
| 30 | Lance | Stream đóng trong lúc build còn chạy trên thread blocking (giả lập k-means dài) | `send_progress` lỗi nhưng handler không trả về cho tới khi build xong. Chỗ execution vẫn bị giữ và heartbeat trên stream mới vẫn liệt kê build đó |
| 31 | Lance | Retrain một index `Cosine` trên bảng mà cột không có metadata `distance_metric` | Index sau retrain vẫn là `Cosine` |
| 32 | Lance | Đường retrain: commit trả lỗi sau khi manifest đã ghi (giả lập) | Đối soát thấy `uuid`, job báo thành công với `retrained = true` và `unindexed_rows_after` tính trên bảng mới mở |
| 33 | Lance | Bảng bị drop trong lúc build, commit nhận lỗi `DropGuard` | Job báo lỗi gốc (hoặc `canceled` nếu token đã bị huỷ), không báo `commit outcome unknown` |
| 34 | Lance | Huỷ `lance_optimize_indices` khi đang ở nhánh `optimize_indices` (không retrain) | Job dừng ở điểm `await` kế tiếp và báo `canceled` |
| 35 | Lance | Huỷ purge khi đang `compact_files`. Riêng: huỷ khi đang `cleanup_old_versions` | Trường hợp đầu báo `canceled`, `PURGE_REBUILT_KEY` chưa được ghi, lần sau chạy lại rebuild. Trường hợp sau: cleanup chạy tới hết |
| 36 | Lance | Drop `Upload::finish` khi `create` còn chờ, rồi filer từ chối | Task tách rời vẫn chạy và bỏ các chunk, không còn chunk mồ côi |
| 37 | Lance | Như test 36, nhưng filer tạo entry | Entry tồn tại, các chunk được giữ |
| 38 | Lance | Ánh xạ stage sang phần trăm | Không giảm theo thời gian, nằm trong khoảng 0–100. `train_ivf` bị chặn trên khi số vòng cộng dồn vượt `max_iters` |
| 39 | E2E | Bảng khoảng 200.000 vector, `execution_timeout_seconds` đặt thấp (ví dụ 30 giây) | Admin hiện `canceled`. Worker ghi log huỷ và trả chỗ. Bảng không có index. Detection sau đó build lại thành công |
| 40 | E2E | `POST /api/plugin/jobs/{jobId}/expire` trong lúc đang `shuffle` | Admin hiện `failed`, không phải `canceled`: endpoint expire ghi lần chạy là `failed` rồi mới gửi cancel (`plugin_monitor_test.go`, test của `ExpireJob`). Phần còn lại như test 39, với độ trễ huỷ không quá một batch |
| 41 | E2E | Hai worker, expire một job đang build (sau phase 2) | Không có đề xuất mới cho cùng bảng chừng nào worker cũ còn liệt kê job |

Nên đo thêm thời gian của từng stage trên bảng 50.000 và 1.000.000 dòng. Số liệu này dùng để chỉnh các dải phần trăm, và để biết độ trễ huỷ thực tế khi đang ở bước `train_ivf`.

## Rủi ro và câu hỏi mở

Rủi ro:

- **Bước k-means không huỷ được.** Với 4096 partition, mẫu train khoảng 1 triệu vector × tối đa 50 vòng, nên độ trễ huỷ có thể lên tới vài phút. Muốn khắc phục thì cần sửa upstream Lance: hoặc kiểm một cờ huỷ trong vòng lặp k-means, hoặc chuyển tiếp lỗi của `stage_progress("train_ivf")` ra ngoài.
- **Build dừng chậm vẫn giữ một thread blocking.** Sau khi huỷ, build còn chạy trên thread blocking tới điểm dừng kế tiếp (lâu nhất là hết k-means), và vẫn giữ chỗ execution trong lúc đó. Khi worker thoát, `shutdown_timeout` bỏ thread đó lại sau 10 giây thay vì chờ vô hạn. Việc k-means chặn worker thread của Tokio đã được xử lý ở bước 1a (`worker_threads >= 2`) và 1b (build chạy trên thread blocking).
- **Task do Lance tự sinh vẫn chạy sau khi dừng.** Chúng tiếp tục dùng CPU và IO một lúc, và có thể ghi thêm file thừa.
- **Drop lộ ra các đường phục hồi ít được thử.** Các job Lance khác có những chuỗi nhiều bước, ví dụ `metadata_index` với cột được thêm nhưng chưa đối soát (`recovery_floor`). Cần rà soát ở bước 1a, và chuyển sang Cooperative những job không chịu được drop.
- **Chunk mồ côi vẫn có thể còn**, khi kết quả tạo entry không chắc chắn hoặc khi process chết giữa `Upload::finish`. Đây là hiện trạng, không phải hệ quả của việc huỷ. Các chunk này không thuộc entry nào nên cleanup của bảng không thấy được.

Câu hỏi đã chốt sau review:

- [x] **Không chờ ân hạn khi stream đóng.** Job vẫn bị huỷ theo stream, giống Go worker. Cách này khớp với `orphanedExecutionMisses = 2` của admin, và không bắt admin phải nhận `JobCompleted` trên một stream khác với stream đã giao job. Thiết kế IVF_PQ ở PR #49 hiện ghi rằng stream rớt không huỷ build. Hai tài liệu cần thống nhất: khi tài liệu này được chấp nhận, PR #49 sửa lại ý đó.
- [x] **Không xoá `_indices/<uuid>/` ngay khi huỷ.** Điều kiện "version mới nhất không tham chiếu tới nó" không đủ an toàn: một version cũ còn giữ lại có thể vẫn tham chiếu, và task mà Lance tự sinh có thể còn ghi muộn. Việc dọn file vẫn giao cho `lance_cleanup_versions`, như PR #49.
- [x] **Tách build và commit ngay ở phase 1.** Xem mục Vì sao tách build và commit.
- [x] **Đường retrain của `lance_optimize_indices` làm cùng bước 1b.** Nó dùng chung `vector_index.rs` và cùng giới hạn 3600 giây.

Câu hỏi mở:

- [ ] Có làm phase 2 (sửa dedupe ở admin) ngay cùng đợt, hay chờ đo được mức lãng phí thực tế sau phase 1?
