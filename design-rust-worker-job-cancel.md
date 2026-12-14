# Thiết kế: huỷ job thực thi trên Rust worker (`lance_vector_index`)

## Tóm tắt

Rust worker (`seaweed-worker`) sẽ thực sự dừng một job khi admin gửi `CancelRequest`, giống Go worker đã làm. Hiện nay nó chỉ ghi log rồi chạy tiếp, nên một lần build index bị admin huỷ vẫn chạy đến hết. Admin lại bỏ qua kết quả đến muộn của lần chạy đó.

Các quyết định chính:

- **Huỷ ở tầng core, áp dụng cho mọi job type.** Mỗi execution có một `CancellationToken`, tra theo `request_id` và `job_id`. Khi có `CancelRequest`, core huỷ token và trả `WorkerAcknowledge`. Ở chế độ mặc định (Drop), core bỏ (drop) future của handler ở điểm `await` kế tiếp. Worker không để execution nằm chờ chỗ: khi hết chỗ, nó từ chối ngay, giống Go worker.
- **Handler cần báo đúng kết quả commit thì dừng theo kiểu hợp tác.** Handler chọn chế độ Cooperative qua `JobHandler::cancel_mode()`. Ở chế độ này core không drop future mà chỉ huỷ token, rồi báo theo kết quả thật mà handler trả về. Token đến được handler qua `ExecutionSender`. Phương thức mới có cài đặt mặc định, nên các handler hiện có không phải sửa.
- **Heartbeat liệt kê `running_work`** với `work_id = job_id`, như Go worker làm. Admin nhờ đó biết worker đang chạy job nào, và gửi lại được lệnh cancel chưa tới nơi.
- **`lance_vector_index` dùng `IndexBuildProgress` của Lance 10, ở chế độ Cooperative.** Nó vừa báo tiến độ theo từng stage, vừa trả lỗi để dừng build khi token đã bị huỷ. Một index đã commit luôn được báo thành công.
- **Admin không phải sửa ở phase 1.** Phase 2 (tuỳ chọn) giữ `dedupe_key` của job chừng nào worker còn liệt kê job đó, để không có hai lần build cùng chạy.

Phạm vi code: `seaweed-worker/crates/core` (stream, senders, registry) và `seaweed-worker/crates/lance` (`jobs/vector_index.rs`, `vector_index.rs`, `direct_read.rs`). Mọi tham chiếu dựa trên `origin/master` ở commit `8fbf389c`.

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
- **Giữ job sống qua một lần mất kết nối với admin.** Xem mục Thiết kế core và câu hỏi mở.
- **Các job type khác ngoài `lance_vector_index`.** Chúng được huỷ ở tầng core một cách tự động, nhưng không có điểm dừng riêng hay tiến độ chi tiết.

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
pub struct Executions(Arc<Mutex<Inner>>);
struct Inner {
    by_request: HashMap<String, Running>,
    by_job: HashMap<String, String>, // job_id -> request_id
}
```

Token có ba cấp: token gốc của process, token của mỗi stream (mỗi lần gọi `serve_once`), và token con của từng execution. Khi `serve_once` kết thúc (stream đóng, hoặc admin gửi `Shutdown`), token của stream bị huỷ, kéo theo mọi execution của stream đó. Đây đúng là cách Go worker làm: job dẫn xuất context từ `connCtx`. Admin cũng giả định như vậy: "A worker drops the jobs of an admin stream that closed" (`orphaned_execution.go`).

**Tham chiếu trên master:**

- [`weed/plugin/worker/worker.go:207`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L207): mỗi kết nối tới admin có một `connCtx` riêng.
- [`weed/plugin/worker/worker.go:299`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L299) và [dòng 583](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L583): tin của admin được xử lý với `connCtx`, và context của job dẫn xuất từ đó. Vì vậy stream đóng thì job bị huỷ.
- [`weed/admin/plugin/orphaned_execution.go:128`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/orphaned_execution.go#L128): admin giả định "A worker drops the jobs of an admin stream that closed".
- [`seaweed-worker/crates/core/src/stream.rs:153`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L153) (`serve_once`) và [dòng 267](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L267) (`Shutdown`): nơi token của stream được tạo và bị huỷ.

### Luồng của một execution

1. **Giữ chỗ hoặc từ chối.** Core gọi `slots.execution.try_acquire()`. Nếu hết chỗ, worker gửi ngay `JobCompleted { success: false, error_message: "executor is at capacity" }`, giống Go worker. Admin nhận ra thông điệp này: nó đưa job trở lại hàng đợi rồi thử lại sau, và không tính đó là một lần thất bại. Nhờ vậy không có execution nào nằm chờ chỗ mà heartbeat không liệt kê. Một execution như vậy sẽ làm mất lệnh cancel mà admin đang giữ để gửi lại.
2. **Đăng ký** `Running` ngay sau khi giữ chỗ, rồi gửi heartbeat ngay, không chờ chu kỳ (xem mục heartbeat).
3. **Chạy**, tuỳ theo chế độ huỷ của handler:
   - Drop (mặc định): `select! { biased; _ = token.cancelled() => Outcome::Canceled, r = handler.execute(&request, &scoped) => r.into() }`. Nhánh huỷ bỏ (drop) future của handler.
   - Cooperative: `handler.execute(&request, &scoped).await`. Core không drop future. Token đã huỷ chỉ là tín hiệu để handler dừng ở điểm an toàn của nó.
4. **Kết thúc**:
   - Báo kết quả theo mục Quy tắc báo kết quả. Nếu bị huỷ: `JobCompleted { success: false, error_message: "canceled: <lý do>" }`. Admin sẽ bỏ qua tin này vì lần chạy đã đóng, nhưng worker vẫn gửi để luồng nhất quán với Go. Metric `job_finished` dùng thêm nhãn `result="canceled"`.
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

Detection vẫn chờ chỗ như hiện nay, và được đăng ký ngay khi nhận nên huỷ được cả lúc đang chờ. Admin không giữ lại cancel của detection để gửi lại, nên lý do của bước 1 không áp dụng cho detection.

**Tham chiếu trên master:**

- [`seaweed-worker/crates/core/src/stream.rs:420`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L420): hiện Rust worker chờ semaphore. Go worker thì từ chối ngay với "executor is at capacity" ([`worker.go:548`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L548)).
- [`weed/admin/plugin/plugin_scheduler.go:1589`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_scheduler.go#L1589) và [dòng 1017](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_scheduler.go#L1017): gặp "executor is at capacity", admin đưa job trở lại hàng đợi rồi thử lại sau backoff.
- [`weed/admin/plugin/plugin_monitor.go:329`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L329): `resendUndeliveredCancels` chỉ gửi lại cancel cho job có trong `running_work`, và bỏ những cancel còn lại. Một execution nằm chờ ngoài heartbeat vì vậy sẽ mất lệnh cancel.
- [`seaweed-worker/crates/core/src/stream.rs:379`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L379): detection chờ chỗ. Admin gửi cancel của detection mà không giữ lại để gửi lại ([`plugin.go:675`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin.go#L675)).
- [`seaweed-worker/crates/lance/src/main.rs:29`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/main.rs#L29): `--max-concurrency` mặc định là 1.
- [`weed/plugin/worker/worker.go:561`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L561), [dòng 572](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L572) và [dòng 590](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L590): Go worker gửi heartbeat ngay khi giữ chỗ, khi bắt đầu chạy và khi kết thúc.
- [`weed/plugin/worker/worker.go:602`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L602): khi `Execute` trả lỗi (kể cả vì context bị huỷ), Go worker vẫn gửi `JobCompleted { success: false }`.
- [`weed/admin/plugin/plugin.go:1502`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin.go#L1502) và [`plugin_monitor.go:391`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L391) (`attemptEnded`): admin bỏ qua `JobCompleted` của một lần chạy đã đóng.

### Xử lý `CancelRequest`

Thay đoạn log ở `stream.rs:259` bằng các bước sau:

1. Tìm `target_id` trong `by_request`, nếu không có thì tìm trong `by_job`. Admin gửi `request_id`, nhưng có trường hợp gửi `job_id` (`expireActiveJob`).
2. Ghi `cancel_reason`, rồi gọi `token.cancel()`.
3. Gửi `WorkerAcknowledge { request_id: <request_id của message cancel>, accepted, message }`, với `message` là `"cancel request accepted"` hoặc `"cancel target not found"`, giống Go worker.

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

Core bọc `MeteredSender` trong một `ScopedSender`. `ScopedSender` trả về token thật của execution, và mỗi lần `send_progress` thì cập nhật `progress`/`stage` của `Running` để heartbeat phản ánh đúng. Handler nào muốn dừng ở điểm an toàn của riêng mình thì đọc token này.

**Tham chiếu trên master:**

- [`seaweed-worker/crates/core/src/senders.rs:20`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/senders.rs#L20): trait `ExecutionSender` hiện tại. `MeteredSender` ở [dòng 85](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/senders.rs#L85).
- [`weed/plugin/worker/worker.go:599`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L599): sender của Go worker cập nhật running work mỗi lần báo tiến độ (`updateRunningExecution`). `ScopedSender` làm đúng việc này.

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
| Cooperative | Chỉ huỷ token, rồi chờ handler tự trả về | Kết quả thật của handler, theo mục Quy tắc báo kết quả | `lance_vector_index` |

Handler Cooperative phải tự dừng ở những điểm an toàn: trong callback tiến độ, và trước những bước dài. Phase 1 vẫn bỏ qua trường `force`, nên không có cách ép một handler Cooperative dừng ngay. Khi stream đóng, token vẫn bị huỷ, nhưng kết quả không còn đường về admin. Khi rà soát các job type khác ở bước 1a, job nào cần báo đúng kết quả commit thì chuyển sang Cooperative.

**Tham chiếu trên master:** [`seaweed-worker/crates/core/src/registry.rs:15`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/registry.rs#L15) (trait `JobHandler`) và [`stream.rs:437`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L437) (chỗ core chờ `handler.execute`).

### Vì sao drop là an toàn

Ở chế độ Drop, drop một future ở điểm `await` tương đương với process bị crash tại đúng chỗ đó. Mọi handler đều phải chịu được crash, vì worker có thể bị OOM hoặc pod bị khởi động lại. Drop còn sạch hơn crash, vì các `Drop` impl được chạy. Riêng việc ghi file thì cần sửa một chỗ. Chỗ này cũng áp dụng cho chế độ Cooperative, vì khi một callback trả lỗi, Lance tự drop các future ghi file đang dở:

- Một `Upload` chưa gọi `finish` sẽ bỏ các chunk đã ghi lên volume server ([`direct_read.rs:1621`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1621)).
- **`Upload::finish` phải chạy hết, kể cả khi bị drop.** `finish` lấy danh sách chunk ra khỏi `Upload` (`done = true`) rồi mới chờ filer tạo entry ([`direct_read.rs:1431`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1431), [dòng 1465](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1465)). Nếu `finish` bị drop trong lúc chờ, `Drop for Upload` không còn chunk nào để bỏ, và đoạn bỏ chunk khi filer từ chối ([dòng 1500](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1500)) cũng không chạy. Khi đó, nếu filer không tạo entry, các chunk không thuộc entry nào, nên cleanup của bảng cũng không tìm thấy chúng. Cách sửa: phần sau `std::mem::take` (tạo entry, rồi bỏ chunk nếu filer từ chối) chạy trong một task tách rời (`tokio::spawn`) với các giá trị đã clone, còn `finish` chỉ chờ `JoinHandle`. Drop `finish` khi đó chỉ bỏ việc chờ. Task vẫn chạy xong, nên chunk hoặc thuộc về entry, hoặc bị bỏ, đúng như khi không huỷ.
- Chunk chỉ còn bị bỏ lại trong hai trường hợp, đều giống hiện trạng: kết quả tạo entry không chắc chắn (`outcome_uncertain`, nơi code giữ chunk có chủ đích), và process chết giữa `finish`.

Còn lại hai giới hạn:

- Phần việc đồng bộ đang chạy (ví dụ k-means) không dừng được cho đến khi nó trả quyền.
- Các task mà Lance tự `tokio::spawn` vẫn chạy nốt; file chúng ghi ra trở thành file thừa.

Việc trả chỗ trong semaphore chỉ diễn ra sau khi drop xong, nên `execution_slots_used` luôn khớp với công việc thực sự đang chiếm chỗ.

**Tham chiếu trên master:**

- [`seaweed-worker/crates/lance/src/direct_read.rs:1618`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1618): `impl Drop for Upload`, kèm chú thích "An upload dropped before it was completed or aborted, as when the request writing it was cancelled, discards what it uploaded".
- [`seaweed-worker/crates/lance/src/direct_read.rs:1114`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/direct_read.rs#L1114): object store của worker ghi độc quyền khi gặp `PutMode::Create`.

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

Build index chuyển từ `dataset.create_index(...)` sang `create_index_builder(...)` với một `IndexBuildProgress` riêng của job. Các callback của nó trả lỗi khi token đã bị huỷ, và Lance 10 chuyển tiếp lỗi đó ra ngoài ở hầu hết các stage, nên build dừng trước khi commit.

```rust
// seaweed-worker/crates/lance/src/vector_index.rs
pub async fn build_cancellable(
    dataset: &mut Dataset, column: &str, name: &str, partitions: usize,
    progress: Arc<dyn IndexBuildProgress>,
) -> Result<()> {
    let metric = distance_metric(dataset, column);
    let params = VectorIndexParams::ivf_flat(partitions, metric);
    dataset
        .create_index_builder(&[column], IndexType::Vector, &params)
        .name(name.to_string())
        .replace(false)
        .progress(progress)
        .await
        .with_context(|| format!("build index {name} with {partitions} partitions"))?;
    dataset.checkout_latest().await?;
    Ok(())
}
```

`JobProgress` (trong `jobs/vector_index.rs`) giữ token, `ExecutionSender`, `request_id` và `job_id`. Mọi callback của nó làm hai việc:

- Nếu `token.is_cancelled()`, trả `Err(lance::Error::...)` kèm thông điệp `"canceled"`.
- Nếu không, báo tiến độ (xem mục tiến độ).

Trước khi gọi build, handler kiểm tra token sau bước mở bảng và đếm dòng, để một lệnh huỷ đến sớm không phải đợi tới stage đầu tiên.

**Tham chiếu trên master:**

- [`seaweed-worker/crates/lance/src/vector_index.rs:203`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/vector_index.rs#L203): build hiện gọi `create_index`, không có progress.
- [`seaweed-worker/crates/lance/src/jobs/vector_index.rs:285`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/vector_index.rs#L285): handler báo tiến độ 10% đúng một lần.
- [`seaweed-worker/Cargo.lock:3305`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/Cargo.lock#L3305): `lance` được ghim ở 10.0.0.
- Lance 10.0.0: [`CreateIndexBuilder::progress`](https://docs.rs/crate/lance/10.0.0/source/src/index/create.rs) (`src/index/create.rs:122`) và trait [`IndexBuildProgress`](https://docs.rs/crate/lance-index/10.0.0/source/src/progress.rs) (`src/progress.rs:21`).

### Điểm dừng theo từng stage (Lance 10.0.0, đường IVF_FLAT)

| Stage | Dừng nhờ | Độ trễ tối đa sau khi huỷ |
| --- | --- | --- |
| Mở bảng, đếm dòng | Handler tự kiểm token khi xong bước này | Thời gian mở bảng và đếm dòng |
| `train_ivf` | Chỉ ở `stage_start` và `stage_complete`. Lỗi trong `stage_progress` bị Lance bỏ qua (`index/vector/ivf.rs:3009`), và `train_kmeans` chạy đồng bộ bằng rayon | Cả thời gian train k-means: mẫu khoảng 256 × số partition vector, tối đa 50 vòng lặp (mặc định của `IvfBuildParams`) |
| `train_quantizer` | `stage_start`, `stage_complete` | Một stage |
| `shuffle` | `stage_progress` sau mỗi batch (`v3/shuffler.rs:533`) | Một batch |
| `merge_partitions` | `stage_progress` sau mỗi partition (`index/vector/builder.rs:1170`) | Một partition |
| Commit manifest | Không dừng. Sau callback cuối cùng, build chạy tới hết và commit | Không áp dụng: job chạy xong và được báo thành công |

**Tham chiếu (Lance 10.0.0, phiên bản ghim trong `Cargo.lock` của master):**

- [`lance/src/index/vector/ivf.rs`](https://docs.rs/crate/lance/10.0.0/source/src/index/vector/ivf.rs), dòng 3009: lỗi của `stage_progress("train_ivf")` chỉ được ghi log.
- [`lance-index/src/vector/v3/shuffler.rs`](https://docs.rs/crate/lance-index/10.0.0/source/src/vector/v3/shuffler.rs), dòng 533: lỗi của `stage_progress("shuffle")` được trả ra ngoài.
- [`lance/src/index/vector/builder.rs`](https://docs.rs/crate/lance/10.0.0/source/src/index/vector/builder.rs), dòng 1170: lỗi của `stage_progress("merge_partitions")` được trả ra ngoài.

### Trạng thái bảng sau khi huỷ

- **Huỷ trước khi commit:** bảng giữ nguyên version cũ và không có index. File index đã ghi xong (dưới `_indices/<uuid>/`) trở thành file thừa. Upload đang dở được bỏ ngay nhờ `Drop for Upload`. `lance_cleanup_versions` xóa file thừa khi nó cũ hơn 7 ngày (`UNVERIFIED_THRESHOLD_DAYS`, `dataset/cleanup.rs:319`), và chỉ trong những lần cleanup thực sự chạy.
- **Huỷ đúng lúc commit:** manifest được tạo độc quyền (`PutMode::Create`). Bảng vì vậy ở version cũ hoặc version mới có index, cả hai đều hợp lệ. Lần chạy sau tự cân bằng lại nhờ kiểm tra `skip_reason` (`"already indexed"`).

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

**Đối soát trước khi báo lỗi.** `CreateIndexBuilder::execute` vẫn còn một bước `await` có thể lỗi sau khi đã commit: `load_indices` (Lance `src/index/create.rs`, dòng 555, sau `apply_commit` ở dòng 550). `build_cancellable` cũng còn `checkout_latest` sau commit. Vì vậy khi build trả lỗi, `lance_vector_index` mở lại bảng và kiểm tra tên index bằng `index_names` ([`vector_index.rs:43`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/vector_index.rs#L43)):

- Có index trong bảng → handler trả `Ok` (quy tắc 1).
- Bước kiểm tra cũng lỗi → handler trả lỗi gắn `OutcomeUnknown` (quy tắc 2). Job vì vậy không bị báo `canceled` dù token đã bị huỷ. Detection lần sau sẽ đối soát lại nhờ `skip_reason`.
- Kiểm tra thành công và không có index → handler trả lỗi gốc. Quy tắc 3 hoặc 4 quyết định kết quả.

**Tham chiếu trên master:**

- [`seaweed-worker/crates/core/src/stream.rs:437`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/core/src/stream.rs#L437): chỗ core nhận kết quả của handler và chọn `success`.
- [`weed/admin/plugin/plugin_monitor.go:391`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L391): `attemptEnded`. Kết quả của một lần chạy đã đóng chỉ được ghi log, nên phía worker phải báo đúng kết quả thật.

### Phương án thay thế: tách build và commit

Lance 10 cho build mà không commit (`CreateIndexBuilder::execute_uncommitted`), rồi commit bằng `CommitBuilder` với một `Transaction` `CreateIndex` kèm `transaction_properties`. Phương án này cho phép kiểm token ngay trước khi commit, và ghi `job_id` vào transaction.

Phase 1 **chưa dùng** phương án này, vì nó chép lại logic commit nội bộ của `CreateIndexBuilder::execute` (`index/create.rs:517`). Khoảng thời gian mà nó thu hẹp chỉ là một lần ghi manifest.

**Tham chiếu (Lance 10.0.0):** [`lance/src/index/create.rs`](https://docs.rs/crate/lance/10.0.0/source/src/index/create.rs): `index_uuid` ở dòng 109, `execute_uncommitted` ở dòng 138, `execute` (logic commit sẽ phải chép lại) ở dòng 517.

## Báo tiến độ trong lúc build

Cùng `JobProgress` đó đổi stage của Lance thành phần trăm, để admin không còn đứng ở 10%. Bước `train_ivf` vẫn báo được tiến độ dù không huỷ được, vì Lance gọi callback từ một task riêng trong lúc k-means đang chạy.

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
2. Handler chạy build song song với một vòng chuyển tiếp (`tokio::select!` trên build và `watch::Receiver::changed()`). Vòng này gọi `sender.send_progress`.

**Giới hạn tần suất gửi.** Worker gửi một `JobProgressUpdate` khi stage đổi, hoặc khi đã qua ít nhất 5 giây kể từ lần gửi trước. Nội dung `stage` có dạng `"shuffle 1200000/5000000 rows"`. Mỗi lần gửi cũng cập nhật `UpdatedAt` của job bên admin, nên bộ quét job treo (24 giờ không có cập nhật) không nhầm một lần build dài là job đã chết.

**Tham chiếu trên master:**

- [`weed/admin/plugin/plugin_monitor.go:896`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L896): `handleJobProgressUpdate` cập nhật `UpdatedAt` của job.
- [`weed/admin/plugin/plugin_monitor.go:25`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_monitor.go#L25): job treo bị quét sau 24 giờ không cập nhật, hoặc sau 15 phút nếu mất worker.
- [`seaweed-worker/crates/lance/src/jobs/vector_index.rs:289`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/vector_index.rs#L289): mốc 10% hiện có.

## Chống hai lần build song song trên cùng bảng

Hai lần build song song không làm hỏng bảng, chỉ lãng phí tài nguyên. Vì vậy phase 1 chỉ thu hẹp khoảng thời gian có thể xảy ra chuyện này, còn việc chặn hẳn để sang phase 2.

**Vì sao không hỏng.** Hai `CreateIndex` cùng tên `vector_idx` sẽ xung đột nhau. Bộ giải quyết xung đột của Lance trả `retryable_conflict_err` cho lần commit sau, khi có `has_regular_name_conflict` (`io/commit/conflict_resolver.rs:606–621`). Khi thử lại, xung đột tên vẫn còn, nên bảng chỉ có một index. Kết luận này rút ra từ việc đọc code, chưa chạy thử.

**Phase 1 thu hẹp khoảng thời gian bị lãng phí:**

- Huỷ giờ đã có tác dụng, nên lần build cũ dừng trong độ trễ của bảng điểm dừng. Trường hợp xấu nhất là bảng đang ở bước train k-means.
- Khi chỉ có một worker, nó vẫn liệt kê job cũ cho tới khi dừng hẳn. Admin vì vậy không giao job mới cho nó trong lúc đó.
- Lần build mới vẫn kiểm tra `skip_reason` trước khi làm gì.

**Phase 2 (sửa admin, tuỳ chọn).** Trong `filterProposalsWithActiveJobs` (`plugin_scheduler.go:1864`), coi một job là vẫn đang chạy nếu heartbeat của bất kỳ worker nào còn liệt kê `job_id` của nó trong `running_work`, kể cả khi job đã ở trạng thái `canceled` hay `failed`.

- Registry của admin đã có heartbeat của từng worker, nên chỉ cần tạo tập `job_id` đang được liệt kê, rồi đổi chúng thành `DedupeKey` qua `r.jobs`.
- Thay đổi này cũng có lợi cho Go worker: một job Go đã bị huỷ nhưng đang dừng chậm sẽ không bị đề xuất trùng.

**Không chọn: khoá cấp bảng phía worker** (một file lease có TTL trong thư mục bảng). Cách này phải gia hạn lease và xử lý lease mồ côi khi worker chết, trong khi Lance đã bảo đảm tính đúng.

**Tham chiếu trên master:**

- [`weed/admin/plugin/plugin_scheduler.go:1864`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_scheduler.go#L1864): `filterProposalsWithActiveJobs`, chỉ xét trạng thái của job ([`isActiveTrackedJobState`, dòng 1929](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/plugin_scheduler.go#L1929)).
- [`seaweed-worker/crates/lance/src/jobs/vector_index.rs:269`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/seaweed-worker/crates/lance/src/jobs/vector_index.rs#L269): lần build mới kiểm tra `skip_reason` trước khi làm gì.
- Lance 10.0.0, [`lance/src/io/commit/conflict_resolver.rs`](https://docs.rs/crate/lance/10.0.0/source/src/io/commit/conflict_resolver.rs), dòng 606–621: hai `CreateIndex` cùng tên xung đột nhau, và lần commit sau nhận `retryable_conflict_err`.

## Tương thích và rollout

Không đổi proto, và phase 1 không đổi admin. Admin hiện tại đã đọc `WorkerAcknowledge` (chỉ ghi log khi `accepted = false`) và `running_work` từ Go worker. Worker không lưu trạng thái, nên rollback chỉ là triển khai lại image cũ.

Hai thay đổi hành vi cần ghi trong release note:

1. **Job của một stream đã đóng sẽ bị huỷ.**
   - Hiện nay job vẫn chạy tiếp sau khi stream đóng, nhưng `JobCompleted` của nó đi vào channel của stream cũ và bị mất. Vì vậy admin chẳng mất gì đang nhận được.
   - Riêng trường hợp build index: lần build đó vốn có thể commit xong, giờ thì phải chạy lại.
2. **`itemizesAll` của admin chuyển thành true.** Sau khi worker kết nối lại, những execution của stream cũ mà worker không còn liệt kê sẽ bị admin đóng sau 2 heartbeat (`orphanedExecutionMisses`). Điều này khớp với hành vi ở điểm 1.
3. **Worker từ chối execution khi hết chỗ, thay vì để nó chờ.** Admin đã xử lý "executor is at capacity" của Go worker: đưa job trở lại hàng đợi và thử lại sau backoff, không tính là thất bại. Khác biệt duy nhất là job chờ ở hàng đợi của admin thay vì trên worker.

**Tham chiếu trên master:**

- [`weed/plugin/worker/worker.go:583`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/plugin/worker/worker.go#L583): job của Go worker chết theo stream, nên điểm 1 đưa Rust worker về cùng hành vi.
- [`weed/admin/plugin/orphaned_execution.go:16`](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/orphaned_execution.go#L16) (`orphanedExecutionMisses = 2`) và [dòng 52](https://github.com/omninguyen/seaweedfs/blob/8fbf389cb6ea3d925399d29adc22391dc69c2a83/weed/admin/plugin/orphaned_execution.go#L52) (`itemizesAll`).

| Bước | Nội dung | Phụ thuộc |
| --- | --- | --- |
| 1a | Core: registry, phân cấp token, `CancelRequest` và `WorkerAcknowledge`, từ chối ngay khi hết chỗ, `CancelMode` (Drop, Cooperative), `running_work`, gửi heartbeat ngay, nhãn metric `canceled` | 1c nên vào trước hoặc cùng lúc |
| 1b | `lance_vector_index`: Cooperative, `create_index_builder` với `JobProgress` (huỷ có kiểm soát và báo tiến độ), đối soát trước khi báo lỗi | 1a, để có token |
| 1c | `Upload::finish` tạo entry trong một task tách rời | Không |
| 2 | Admin: giữ `dedupe_key` của job chừng nào còn trong `running_work` | 1a, để có `running_work` |
| 2 (tuỳ chọn) | Xoá file index dở khi huỷ, xem câu hỏi mở | 1b |

Các job type Lance khác (`compact`, `cleanup`, `purge`, `sort`, `indices`, `metadata_index`, `text_index`) được huỷ qua core ngay từ bước 1a. Trước khi merge, cần rà soát xem mỗi job có chịu được việc bị drop ở bất kỳ điểm `await` nào không. Về lý thuyết chúng đã phải chịu được crash, nhưng drop có thể xảy ra nhiều lần hơn crash rất nhiều.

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
| 10 | Lance | `build_cancellable` trên bảng nhỏ, token bị huỷ ở `stage_start("shuffle")` | Lỗi `canceled`. Version của bảng không đổi, `index_names` rỗng |
| 11 | Lance | Token bị huỷ sau callback `merge_partitions` cuối cùng | Build commit xong, job báo thành công, `index_names` có index |
| 12 | Lance | Build trả lỗi sau khi đã commit (giả lập), token đã bị huỷ | Handler đối soát, thấy index trong bảng và báo thành công |
| 13 | Lance | Như test 12, nhưng bước kiểm tra `index_names` cũng lỗi (giả lập) | Handler trả lỗi gắn `OutcomeUnknown`. Job báo `commit outcome unknown`, không báo `canceled` |
| 14 | Lance | Drop `Upload::finish` khi `create` còn chờ, rồi filer từ chối | Task tách rời vẫn chạy và bỏ các chunk, không còn chunk mồ côi |
| 15 | Lance | Như test 14, nhưng filer tạo entry | Entry tồn tại, các chunk được giữ |
| 16 | Lance | Ánh xạ stage sang phần trăm | Không giảm theo thời gian, nằm trong khoảng 0–100. `train_ivf` bị chặn trên khi số vòng cộng dồn vượt `max_iters` |
| 17 | E2E | Bảng khoảng 200.000 vector, `execution_timeout_seconds` đặt thấp (ví dụ 30 giây) | Admin hiện `canceled`. Worker ghi log huỷ và trả chỗ. Bảng không có index. Detection sau đó build lại thành công |
| 18 | E2E | `POST /api/plugin/jobs/{jobId}/expire` trong lúc đang `shuffle` | Như test 17, độ trễ huỷ không quá một batch |
| 19 | E2E | Hai worker, expire một job đang build (sau phase 2) | Không có đề xuất mới cho cùng bảng chừng nào worker cũ còn liệt kê job |

Nên đo thêm thời gian của từng stage trên bảng 50.000 và 1.000.000 dòng. Số liệu này dùng để chỉnh các dải phần trăm, và để biết độ trễ huỷ thực tế khi đang ở bước `train_ivf`.

## Rủi ro và câu hỏi mở

Rủi ro:

- **Bước k-means không huỷ được.** Với 4096 partition, mẫu train khoảng 1 triệu vector × tối đa 50 vòng, nên độ trễ huỷ có thể lên tới vài phút. Muốn khắc phục thì cần sửa upstream Lance: hoặc kiểm một cờ huỷ trong vòng lặp k-means, hoặc chuyển tiếp lỗi của `stage_progress("train_ivf")` ra ngoài.
- **k-means chạy đồng bộ trên một thread của tokio.** Worker dùng `#[tokio::main]` (multi-thread, số thread bằng số CPU). Một pod giới hạn 1 CPU có thể chỉ có một thread. Khi đó heartbeat, stream và cả việc nhận `CancelRequest` đều bị chặn suốt thời gian train. Cần kiểm tra điều này, và cân nhắc đặt số thread tối thiểu là 2.
- **Task do Lance tự sinh vẫn chạy sau khi dừng.** Chúng tiếp tục dùng CPU và IO một lúc, và có thể ghi thêm file thừa.
- **Drop lộ ra các đường phục hồi ít được thử.** Các job Lance khác có những chuỗi nhiều bước, ví dụ `metadata_index` với cột được thêm nhưng chưa đối soát (`recovery_floor`). Cần rà soát ở bước 1a, và chuyển sang Cooperative những job không chịu được drop.
- **Chunk mồ côi vẫn có thể còn**, khi kết quả tạo entry không chắc chắn hoặc khi process chết giữa `Upload::finish`. Đây là hiện trạng, không phải hệ quả của việc huỷ. Các chunk này không thuộc entry nào nên cleanup của bảng không thấy được.

Câu hỏi mở:

- [ ] Khi stream đóng, có nên chờ một khoảng ân hạn (ví dụ bằng `reconnect_delay`) rồi mới huỷ job, để một lần rớt mạng ngắn không giết một lần build dài 1 giờ? Muốn vậy thì phải chuyển sender của job sang stream mới, và admin phải nhận `JobCompleted` trên một stream khác với stream đã giao job.
- [ ] Có xoá file index dở ngay khi huỷ không? Có thể đặt sẵn UUID bằng `CreateIndexBuilder::index_uuid`, rồi xoá `_indices/<uuid>/` nếu chắc chắn version mới nhất không tham chiếu tới nó. Nếu commit đang ở trạng thái chưa chắc chắn thì không được xoá.
- [ ] Có đáng chọn phương án tách build và commit (`execute_uncommitted` rồi `CommitBuilder`) để ghi `job_id` vào transaction không?
- [ ] Đường retrain trong `lance_optimize_indices` (`replace = true`) có cần `JobProgress` giống `lance_vector_index` không?
- [ ] Có làm phase 2 (sửa dedupe ở admin) ngay cùng đợt, hay chờ đo được mức lãng phí thực tế sau phase 1?
