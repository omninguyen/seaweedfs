# S3 Vectors IVF_PQ — Dev Plan

## Goal

IVF_PQ là loại index thứ hai cho S3 Vectors, bên cạnh IVF_FLAT, dành cho index mà kích thước vector gốc là giới hạn. Đúng như `DEV_PLAN.md` đã dự kiến: *"IVF_PQ becomes an operator option later"*. Chỉ tiêu:

- recall@10 ≥ 0,9, ngang ngưỡng của suite hiệu năng hiện có.
- Index nhỏ hơn IVF_FLAT ít nhất 8 lần.
- Khoảng cách trả về vẫn là khoảng cách thật.
- Mặc định giữ nguyên IVF_FLAT.
- Không đổi giao diện và hành vi mà bản Enterprise dựa vào (xem "Không xung đột với Enterprise").

Đường ghi và API S3 Vectors không đổi.

## Status (2026-12-12)

| Phase | Branch | State |
| --- | --- | --- |
| 0 Đo trước khi quyết định | — | chưa bắt đầu |
| 1 Đường truy vấn của engine | — | chưa bắt đầu |
| 2 Job build trong worker | — | chưa bắt đầu |
| 3 Kiểm thử tích hợp, docs và gates | — | sau khi 1 và 2 merge |

Đây là bản đề xuất để review. Chưa có code nào được viết.

## Hiện trạng (2026-12-12)

Những gì đã có, kèm file chứa nó:

- **Worker chỉ build IVF_FLAT.** `build_with` trong `seaweed-worker/crates/lance/src/vector_index.rs` gọi cứng `VectorIndexParams::ivf_flat(partitions, metric)`. Job `lance_vector_index` (`jobs/vector_index.rs`) build khi bảng có từ `min_rows` dòng (mặc định 50.000) và bỏ qua mọi bảng đã có index (`is_indexed`). Số partition là `clamp(round(sqrt(rows)), 1, 4096)`.
- **Giữ index bao phủ đã xong.** `lance_optimize_indices` (`jobs/indices.rs`) thêm delta khi số dòng chưa có index vượt `min(max_unindexed_rows, 10% số dòng đã có index)` (`effective_budget`, mặc định tuyệt đối 100.000). Gộp khi đủ `MAX_DELTAS = 8`. Train lại khi `partitions_for(rows) ≥ 2 × partitions` (`needs_retrain`).
- **Train lại chỉ dành cho IVF_FLAT.** `retrain_due` trả `false` với loại khác, còn `optimize(retrain = true)` báo lỗi *"only an IVF_FLAT index is retrained here"*. IVF_PQ chỉ xuất hiện trong một test kiểm tra đúng điều này (`seaweed-vector/crates/core/src/index.rs`, test `retrain_is_due_for_one_ivf_flat_name_only`).
- **Engine không bao giờ refine.** `scanner()` trong `seaweed-vector/crates/core/src/query.rs` đặt `nearest`, `minimum_nprobes`/`maximum_nprobes`, prefilter và danh sách fragment. Không có lời gọi `refine` nào. Số partition dò là `max(8, ceil(partitions / 10))`, tối đa bằng tổng số partition, và gấp 4 lần khi có filter (`index.rs::probes_for`).
- **Engine biết số partition bằng cách mở index.** `default_probes` đọc số partition từ index đã mở. Nó cố ý tránh `index_statistics`, theo ghi chú trong code: *"cost several milliseconds and may rewrite an old manifest"*.
- **Lance 10.0.0 có sẵn mọi thứ cần cho PQ:**
  - `VectorIndexParams::ivf_pq(partitions, num_bits, num_sub_vectors, metric, max_iters)`. Mặc định của `PQBuildParams`: 8 bit, `max_iters` 50, `sample_rate` 256, tức train bảng mã trên 65.536 vector mẫu. Số chiều phải chia hết cho `num_sub_vectors`. Với L2 và cosine, Lance train trên phần dư so với tâm cụm.
  - `Scanner::refine(factor)` lấy `k × factor` ứng viên theo khoảng cách PQ, đọc vector gốc của chúng rồi tính lại khoảng cách chính xác (`take` rồi `flat_knn` trong `scanner.rs`). Sau đó mới gộp với phần tail qua `knn_combined`.
  - Khi thêm delta, Lance dùng lại toàn bộ model của segment gần nhất, gồm tâm cụm và bảng mã (`index/append.rs`). Chỉ `retrain` mới build một segment mới từ đầu.
- **Gateway không biết loại index.** `weed/s3api/s3vectors` cho phép số chiều 1 tới 4096. `CreateIndexRequest` không có trường nào về thuật toán, giống API của AWS.
- **Rủi ro bộ nhớ đã được ghi lại.** DEV_PLAN: *"1M × 384 × 4 bytes is 1.5 GB per copy… the single open-source engine needs that much RAM or PQ."*
- **Test chỉ giả định kết quả chính xác trên bảng rất nhỏ.** Suite hiệu năng trong `test/s3vectors` kiểm tra recall@10 ≥ 0,9. `crates/core/src/verify.rs` đòi kết quả engine trùng với một lần `scan().nearest()` của Lance.

## Design

### Luồng e2e

PQ được tạo ở worker lúc build index và nằm cạnh dữ liệu gốc trong bảng Lance. Engine chỉ đọc index đó và refine bằng vector gốc.

```
Build (weed-worker)
  admin chọn index_type: flat | pq | auto
    → detect: bảng chưa có index, hoặc loại index khác chính sách
    → choose_params(rows, dim, policy)
    → build_with_params: ivf_pq(partitions, 8, num_sub_vectors, metric, 50)
        đọc fragment gốc ──► ghi file index IVF_PQ cạnh fragment
    → commit một phiên bản Lance mới
  sau đó lance_optimize_indices: thêm delta / gộp / train lại

Bảng Lance (filer + volume server)
  fragment dữ liệu (vector gốc)
  + file index vector_idx (IVF_PQ: tâm cụm, bảng mã, mã PQ)

Truy vấn (weed-vector)
  PutVectors ──► ghi fragment mới (tail, chưa có index)
  QueryVectors
    → mở phiên bản mới nhất, IndexProfile { partitions, pq } (cache theo UUID segment)
    → dò partition, chấm mã PQ             (file index)
    → refine: đọc k × factor vector gốc    (fragment)
    → gộp với tail quét chính xác
    → top-k với khoảng cách thật
```

Khi build: admin đặt chính sách, worker chọn tham số, build IVF_PQ từ fragment gốc rồi commit một phiên bản Lance mới. Khi phục vụ: engine ghi fragment khi `PutVectors`; khi truy vấn, nó chấm mã PQ, refine bằng vector gốc và gộp với các dòng chưa có index.

### Hợp đồng mọi bên dựa vào

Năm điều của DEV_PLAN giữ nguyên với IVF_PQ. Thiết kế này thêm điều thứ sáu.

1. **Segments**: mỗi delta IVF_PQ vẫn mang bitmap fragment. Build, thêm delta, gộp, train lại và chuyển đổi đều phải để `coverage_known == true`.
2. **Names**: job open-source chỉ ghi tên `vector_idx`, và không bao giờ thay đổi bảng có nhiều tên index. Mọi segment dưới một tên cùng một loại index: không bao giờ trộn IVF_FLAT và IVF_PQ.
3. **Tail**: fragment chưa có index vẫn được quét chính xác. Dòng ghi trong lúc chuyển đổi cũng nằm ở đây.
4. **Bytes**: `resident_bytes` vẫn là kích thước file index, giờ nhỏ hơn khoảng 30 lần. Đúng như DEV_PLAN ghi: *"PQ only makes slots smaller"*.
5. **Versions**: build, train lại và chuyển đổi đều commit một phiên bản dataset mới qua cùng đường commit. Page lease và cleanup giữ nguyên.
6. **Distances** (mới): mọi khoảng cách rời khỏi engine là khoảng cách thật theo metric của bảng, dù lấy qua index nào. Client, chia trang, quét chính xác dự phòng và bước gộp top-k từng phần mà DEV_PLAN mô tả đều dựa vào điều này.

### Loại index và tham số

- **Người vận hành chọn, mặc định là IVF_FLAT.** Form của `lance_vector_index` có thêm `index_type`: `flat` (mặc định), `pq`, hoặc `auto`. `auto` chọn PQ khi số dòng × số chiều × 4 byte vượt `pq_min_vector_mb` (đề xuất 1024, phase 0 chốt).
- **Ngưỡng có trễ để không chuyển qua lại.** `choose_params` nhận cả loại index hiện có của bảng:
  - Lên PQ khi số dòng ≥ 65.536 và, với `auto`, kích thước vector ≥ `pq_min_vector_mb`.
  - Xuống IVF_FLAT khi chính sách là `flat`, hoặc số dòng < 32.768, hoặc, với `auto`, kích thước vector < `pq_min_vector_mb / 2`.
  - Nằm giữa hai ngưỡng thì giữ loại đang có. Một bảng dao động quanh một ngưỡng không bị build lại mỗi chu kỳ detection.
- **Chỉ một job quyết định.** `lance_optimize_indices` giữ nguyên loại và tham số đã ghi trong chính index Lance. Nhờ vậy cấu hình không thể lệch giữa hai form.
  - Loại index và `num_sub_vectors` / `nbits` đọc từ `IndexMetadata.index_details` trong manifest (`VectorIndexDetails`, như `derive_vector_index_type` và `vector_params_from_details` của Lance), không tốn I/O. `index_settings` hiện chỉ đọc `num_partitions`, `index_type`, `metric_type` ở cấp đầu của `index_statistics`; với IVF_PQ, `num_sub_vectors` và `nbits` nằm trong object con `sub_index`. Chỉ khi `index_details` trống mới mở index. Tham số PQ trả qua một hàm và struct mới (`pq_settings`), không thêm field vào `IndexSettings`.
- **Metric lấy từ bảng**, như hiện nay (`distance_metric` trong metadata của cột vector).
- **Partitions**: giữ `partitions_for(rows)`.
- **Sub-vectors**: Lance chia vector thành `num_sub_vectors` đoạn bằng nhau, mỗi đoạn `d = dim / num_sub_vectors` chiều mã hóa thành một byte (`pq/builder.rs`), nên `num_sub_vectors` phải là ước của `dim`. Quy tắc chặn cả hai phía của `d`:
  - Chỉ xét các ước có `2 ≤ d ≤ 16` và `num_sub_vectors ≥ 4`. `d ≥ 2` giữ tỉ lệ nén ≥ 8 lần (4·d); `d ≤ 16` tránh đoạn quá dài làm sập recall. Quy tắc cũ (ước lớn nhất không vượt `dim / 8`, chỉ chặn `≥ 4`) cho `dim = 388 = 4 × 97` ra 4 đoạn 97 chiều; quy tắc mới ra 97 đoạn 4 chiều.
  - Trong các ước đó, chọn `d` gần `pq_sub_vector_dim` nhất (mặc định 8); bằng nhau thì chọn `d` lớn hơn, tức nén nhiều hơn.
  - Không có ước nào thỏa thì bảng giữ IVF_FLAT, và job ghi lý do.
  - `pq_sub_vector_dim` có sàn và trần như các trường số khác của worker (`*_FLOOR` / `*_CEILING` rồi `clamp`, xem `compact.rs`): 2 và 16.
- **Bits**: cố định 8, tức 256 từ mã mỗi đoạn.
- **Cỡ bảng tối thiểu**: 65.536 dòng, bằng cỡ mẫu Lance dùng để train bảng mã. Bảng chưa đạt 65.536 dòng không lên PQ dù chính sách là `pq` (xem ngưỡng có trễ ở trên).
  - Lance cần tối thiểu 2^8 = 256 vector train được, nếu không thì trả lỗi "Not enough rows to train PQ" (`pq/builder.rs`). Với cosine, vector 0 thành NaN và bị loại trước khi train (`vector/builder.rs` gọi `filter_finite_training_data`), mà gateway không chặn vector 0. Vì vậy số dòng không đủ để biết chắc. Build PQ gặp đúng lỗi này thì ghi `pq_state` lý do `untrainable` kèm số dòng, rồi build IVF_FLAT ngay trong lần chạy đó (xem "Trạng thái PQ của bảng" trong Chịu lỗi). Đây là trường hợp chưa đủ dữ liệu để train, giống bảng dưới 65.536 dòng, chứ không phải lỗi hạ tầng. Detection không đề xuất lại PQ cho bảng đó tới khi số dòng gấp đôi, nên không có vòng build lại vô hạn.
- **Probes**: giữ `probes_for` cho tới khi phase 0 cho thấy nên khác. Mỗi lần dò rẻ hơn nên có thể tăng `min`.

| Số chiều | `d` | `num_sub_vectors` (byte mỗi vector) | Tỉ lệ nén |
| --- | --- | --- | --- |
| 384 | 8 | 48 | 32 lần |
| 768 | 8 | 96 | 32 lần |
| 1024 | 8 | 128 | 32 lần |
| 100 | 10 | 10 | 40 lần |
| 388 (4 × 97) | 4 | 97 | 16 lần |
| 1028 (4 × 257) | 4 | 257 | 16 lần |
| 4084 (4 × 1021) | 4 | 1021 | 16 lần |
| 97 (nguyên tố) | không có | giữ IVF_FLAT | không nén |

### Ai build, và khi nào

Vẫn là job `lance_vector_index` trong `weed-worker`. Không có job mới.

- **Detection**: giữ điều kiện hiện có cho bảng chưa có index. Thêm một nhánh cho bảng đã có index: nếu loại index đang có khác với loại mà chính sách chọn cho bảng đó, đề xuất một job chuyển đổi. Hiện bước này bỏ qua mọi bảng có `is_indexed`. Bảng có nhiều tên index (build chia shard) không được đề xuất ở đây, giống quy tắc train lại; chuyển đổi cho bảng đó nằm ngoài phạm vi thiết kế này.
  - Nhánh chuyển đổi gọi chính `choose_params` mà execution dùng (với loại index hiện có và `pq_state`), bỏ qua bảng không còn dòng nào (`rows == 0`), và không bị chặn bởi `min_rows`: một bảng PQ bị xóa bớt dòng xuống dưới ngưỡng dưới vẫn được chuyển về IVF_FLAT. `choose_params` trả đúng loại đang có thì không đề xuất gì.
- **Execution**: `choose_params(rows, dim, policy)` trả `IndexParams::Flat { partitions }` hoặc `IndexParams::Pq { partitions, num_sub_vectors, num_bits }`. Hàm mới `build_with_params` nhận `IndexParams` và gọi `ivf_flat` hoặc `ivf_pq(partitions, 8, num_sub_vectors, metric, 50)`; `build` và `build_with` giữ nguyên signature và vẫn build IVF_FLAT. Build mới dùng `replace = false`, chuyển đổi dùng `replace = true` với cùng tên `vector_idx`.
- **Execution kiểm tra lại trên phiên bản vừa mở.** Hiện `skip_reason(is_indexed(..))` trong `jobs/vector_index.rs` báo thành công "already indexed" và dừng trước khi build. Điều kiện này đổi thành: dừng chỉ khi bảng đã có index đúng loại mà `choose_params` chọn; khác loại thì build với `replace = true`; nhiều tên thì dừng và ghi lý do. Nhờ vậy một job chuyển đổi đã lỗi thời (bảng đã đổi loại sau detection) không build lại vô ích.
- **Chuyển đổi là một lần commit.** Trong lúc build, truy vấn vẫn dùng index cũ. Truy vấn đầu tiên sau commit thấy index mới, vì engine mở phiên bản mới nhất mỗi request. File index cũ được `lance_cleanup_versions` dọn khi phiên bản cũ hết hạn, và vẫn tôn trọng page lease.
- **Hai job ghi index cùng lúc trên một bảng.** `dedupe_key` là `{JOB_TYPE}:{bảng}`, nên chuyển đổi (`lance_vector_index`) không chung khóa với thêm delta, gộp hay train lại (`lance_optimize_indices`). Hai job này có thể chạy song song khi `max_concurrency` > 1 hoặc có nhiều worker. Cơ chế giữ an toàn là bước kiểm tra xung đột của Lance, không phải dedupe:
  - Với bảng không chia shard, mọi lần ghi index (build, chuyển đổi, thêm delta, gộp, train lại) là một transaction `CreateIndex` trên tên `vector_idx`. Lance 10 trả `RetryableCommitConflict` cho transaction `CreateIndex` thứ hai cùng tên nếu transaction kia đã commit sau phiên bản nó đọc (`check_create_index_txn` trong `io/commit/conflict_resolver.rs`; test `test_concurrent_replace_index_same_name_returns_retryable_conflict`). Lần thay thế đã lỗi thời sẽ thất bại chứ không commit.
  - Hai job không build lại khi gặp lỗi này (khác vòng retry rẻ của `text_index.rs`). Job báo lỗi; lần detection sau quyết định lại trên phiên bản mới.
  - `lance_optimize_indices` tính `retrain_due` trên phiên bản nó mở, nên một lần train lại bắt đầu sau chuyển đổi sẽ train lại đúng loại mới.
  - Không chọn cách khóa loại trừ theo bảng giữa hai loại job: bước kiểm tra của Lance đã có sẵn cho mọi job ghi `vector_idx`, không cần thêm trạng thái chung. Lance chỉ so tên giữa các `new_indices` (`check_create_index_txn`), không so `removed_indices`, và bỏ segment theo UUID chứ không theo tên (`Transaction::build_manifest`). Vì vậy bước kiểm tra chỉ bảo vệ hai lần ghi có chung một tên; đây cũng là một lý do thiết kế không đụng tới bảng có nhiều tên index. Phase 0 kiểm lại bằng một test chuyển đổi chạy đua với train lại.
  - `dedupe_key` của admin cũng không phải khóa: nó chỉ lọc đề xuất mới trong cùng một loại job khi đã có job đang chạy (`filterProposalsWithActiveJobs`), và job bị coi là treo thì hết hiệu lực.
- **Kết quả job**: thêm `index_type`, `num_sub_vectors`, `previous_index_type` và thời gian build vào `output_values`.
- **Vì sao vẫn là worker**: cùng lý do DEV_PLAN đã nêu. Build PQ còn nặng hơn IVF_FLAT vì phải train thêm bảng mã và mã hóa mọi vector. Plugin job mặc định tắt cho tới khi người vận hành bật, nên đây cũng là công tắc triển khai.

### Giữ index bao phủ và train lại

`lance_optimize_indices` đã làm phần lớn việc. Thay đổi:

- **Thêm delta: không đổi.** Lance dùng lại model của segment gần nhất, gồm cả bảng mã PQ. Ngân sách tương đối `min(budget, 10%)` và `MAX_DELTAS` giữ nguyên.
- **Train lại áp dụng cho IVF_PQ.** `retrain_due` chấp nhận cả hai loại với cùng quy tắc tăng trưởng. `optimize(retrain = true)` build lại qua `build_with_params`, với số partition cho số dòng hiện tại và giữ `num_sub_vectors` cũ. Signature của `retrain_due` và `optimize` không đổi; bảng nhiều tên index vẫn bị từ chối như hiện nay. Không dùng `OptimizeOptions::retrain()` của Lance, vì nó không tính lại số partition, đúng như code hiện tại đã ghi.
- **Giới hạn 2.048 partition giữ nguyên.** Quá khoảng 4,2M dòng, quy tắc không thể gấp đôi dưới trần 4.096, nên index không được train lại nữa. Với PQ, điều này cũng có nghĩa bảng mã không được train lại khi dữ liệu thay đổi phân bố. Ghi lại ở phần Rủi ro, không giải quyết trong thiết kế này.
- **Purge**: nhánh purge của `lance_cleanup_versions` (`jobs/purge.rs`) chạy `compact_files` rồi gọi thẳng `optimize_indices(&OptimizeOptions::retrain())`. Với IVF_PQ, Lance build segment mới giữ loại PQ 8 bit và số partition cũ (`build_fresh_vector_segment` → `fresh_vector_segment_params`) và train lại bảng mã, nên khi còn dưới 256 vector train được thì purge thất bại mãi.
  - Purge chạy trong `lance_cleanup_versions`, chỉ có `retain_hours` và `min_versions_to_keep`, không có chính sách của `lance_vector_index`. Vì vậy purge không gọi `choose_params`; nó đọc loại index, metric và `num_sub_vectors` từ chính index đang có, như `lance_optimize_indices`.
  - Đang là IVF_FLAT: giữ nguyên hành vi hiện tại.
  - Đang là IVF_PQ và số dòng còn lại ≥ 32.768 (ngưỡng dưới): build lại IVF_PQ qua `build_with_params(replace = true)`, giữ `num_sub_vectors` cũ, số partition theo `partitions_for(rows)`. Gặp "Not enough rows to train PQ" thì hạ về IVF_FLAT, như lần build đầu.
  - Đang là IVF_PQ và 0 < số dòng < 32.768: hạ về IVF_FLAT.
  - Không còn dòng nào: bỏ index. `drop_index` commit một `CreateIndex` không có `new_indices`, nên bước kiểm tra trùng tên của Lance không bảo vệ nó. Nó bỏ segment theo UUID mà nó đã đọc, nên một segment build xong đồng thời vẫn còn lại; segment đó phủ fragment có thật nên vẫn đúng.
  - Khi bảng lớn lại, detection chuyển về PQ theo chính sách. Bảng có nhiều tên index giữ nguyên hành vi purge hiện tại: purge không build lại qua `vector_idx` trên bảng đó, vì như vậy sẽ trộn tên.
- **Compaction**: DEV_PLAN đã xác nhận Lance 10 giữ bitmap qua `compact_files` với IVF_FLAT. Phase 0 kiểm lại với IVF_PQ.

### Đường truy vấn và refine

Engine bật refine mỗi khi tìm qua index IVF_PQ. Đây là cách giữ điều 6 của hợp đồng.

- **Vì sao bắt buộc.**
  - API trả khoảng cách cho client.
  - `knn_combined` xếp chung kết quả qua index với khoảng cách thật của tail.
  - Chia trang xếp theo (khoảng cách, key), mà khoảng cách nén hay bằng nhau hơn.
  - Bước gộp top-k từng phần từ nhiều engine mà DEV_PLAN mô tả, nơi mỗi engine có thể đọc một delta với bảng mã riêng.
  - Không refine thì cả bốn chỗ trên xếp chung các khoảng cách khác thang đo.
- **Refine không phụ thuộc `nprobes`.** Hiện `query::scanner` chỉ gọi `default_probes` khi `query.nprobes` là `None`; với `Some(n)` nó chỉ kiểm tra có tên index rồi đặt `Probes { min: n, max: n }`, không mở index. Mà `nprobes` luôn có giá trị ở `QueryVectors` chia trang (`paged_probes`), `QueryTextVectors` chia trang (`text_query.rs`), cờ `--nprobes` của CLI, và bất kỳ caller nào khác của `query` truyền `nprobes`. Vì vậy `scanner` lấy `IndexProfile` ở cả hai nhánh: `nprobes` chỉ quyết định số partition dò, còn việc có refine hay không luôn theo profile.
- **Factor có trần.** `k` là số ứng viên engine đã lấy về:
  - `QueryVectors`: `topK + min(topK, 100)`.
  - `QueryTextVectors` (hybrid): `window + min(window, 100)` với `window = clamp(4 × topK, 100, 10.000)`, tức 200 tới 10.100.
  - Mỗi truy vấn đọc ngẫu nhiên `k × factor` vector gốc, mỗi vector `dim × 4` byte. Trần tính theo byte chứ không theo số vector, vì số chiều đi từ 1 tới 4096 (`handlers.go`): `factor = max(1, min(F, floor(C / (k × dim × 4))))`. Đề xuất `F = 2` và `C = 24 MiB` (bằng 16.384 vector 384 chiều), phase 0 chốt. `factor = 1` vẫn tính lại khoảng cách chính xác, chỉ không lấy thêm ứng viên.
  - `factor` không xuống dưới 1, nên `C` không chặn được trường hợp chỉ riêng `k` vector đã vượt `C`: topK 10.000 với 4096 chiều đọc 10.100 vector, khoảng 165 MB mỗi trang. Vì vậy có thêm trần cứng `refine_max_bytes` cho mỗi request (đề xuất 256 MiB), cộng dồn qua mọi vòng tăng `k` khi bằng điểm. Vượt trần thì trả `INVALID_ARGUMENT` "query with a smaller topK", giống lỗi hiện có khi vượt `max_tie_fetch`.
  - Khi các kết quả bằng điểm kéo dài, truy vấn chia trang chạy lại với `k` gấp đôi tới `MAX_TIE_FETCH + 1 = 100.001` (`service.rs`, `text_query.rs`). Mỗi vòng refine lại từ đầu, nên tổng byte đọc của trang là tổng các vòng; `refine_max_bytes` tính trên tổng này. Sau refine khoảng cách là thật nên bằng điểm chỉ còn ở vector trùng nhau, nhưng phase 0 vẫn đo trường hợp này.
- **Prefilter: không dùng `refine(factor > 1)` của Lance.** Dưới prefilter, `ANNIvfSubIndexExec` dừng dò thêm partition khi đã có `query.k` dòng (`late_search` trong `io/exec/knn.rs`), không phải `k × refine_factor`, dù mỗi partition và bước sắp xếp đã lấy `k × refine_factor` (`ivf/v2.rs`, `scanner.rs`). Với filter chọn lọc, số ứng viên thực vì thế có thể chỉ còn `k`.
  - Có filter và prefilter (`filter.is_some() && !postfilter`, nơi `late_search` thực sự chạy): gọi `nearest(k × factor)` cùng `refine(1)`. Số vector đọc vẫn là `k × factor`, nhưng Lance dò partition tới khi đủ `k × factor` ứng viên.
  - Không có filter, hoặc `postfilter == true`: gọi `nearest(k)` cùng `refine(factor)` như Lance thiết kế. Với post-filter, Lance áp filter sau `vector_search` (`vector_search_source` trong `scanner.rs`); nếu xin `k × factor` dòng thì filter sẽ chạy trên `k × factor` dòng gần nhất thay vì `k`, sai với ngữ nghĩa mà `service.rs` dựa vào ("A post-filter applies to the top_k ranked rows, so it fetches exactly those").
  - Cắt về `query.k` ngay trong `query::ann_with_scope`, sau `run(scanner, table)` và trước kiểm tra `short_prefilter`, không để ở `service.rs`: `query::ann`, `query::indexed_only`, CLI, `text_query.rs` và `ties_past_fetch` đều dựa vào `hits.len() <= query.k`.
- **Profile của index**: hàm mới `index_profile` trả `IndexProfile { partitions, pq }`; `default_probes` giữ nguyên signature. `pq` đọc từ `index_details` trong manifest, không cần mở index; chỉ khi `index_details` trống mới mở index (`open_vector_index`). `partitions` vẫn lấy từ index đã mở chứ không từ `index_statistics`, và chỉ cần khi `nprobes` là `None`.
  - Cache theo UUID của segment (`Uuid → SegmentProfile { partitions, index_type }`), không theo (bảng, phiên bản). Một bảng bị xóa rồi tạo lại ở cùng vị trí đánh số phiên bản lại từ 1, như ghi chú của `LeaseKey` trong `maintenance.rs` đã nêu, nên key theo phiên bản có thể trả profile cũ. File dưới `_indices/<uuid>/` là write-once (`read_cache.rs::immutable`), nên profile của một UUID không bao giờ cũ. Chỉ cache kết quả đọc thành công: `open_vector_index` lỗi (mạng, volume server) thì không ghi gì vào cache, request sau đọc lại.
  - Profile của một phiên bản gộp các segment mà manifest của nó liệt kê (`load_indices`, `default_probes` vốn duyệt theo `index.uuid`). Nếu một segment nào là PQ thì bật refine; refine trên segment FLAT chỉ tốn thêm lần đọc, không làm sai kết quả.
- **Không đổi**:
  - Quét chính xác khi filter khớp ≤ 256 dòng, và quét chính xác dự phòng khi thiếu kết quả: cả hai đi qua `use_index(false)`.
  - Page lease và việc tăng số ứng viên khi các kết quả bằng điểm.
  - Chế độ `indexed-only` (có refine).
  - `GetVectors` và `return_data`: đọc từ fragment gốc.
- **`verify.rs`**: với PQ, kiểm tra recall so với quét chính xác. Với FLAT, giữ kiểm tra trùng khớp.

| topK | k | factor | Vector gốc đọc mỗi request | Byte đọc với 384 chiều |
| --- | --- | --- | --- | --- |
| 10 | 20 | 2 | 40 | 61 KB |
| 100 | 200 | 2 | 400 | 614 KB |
| 1000 (mỗi trang) | 1100 | 2 | 2200 | 3,4 MB |
| 10000 (mỗi trang) | 10100 | 1 | 10100 | 15,5 MB |
| 10000 (mỗi trang), 4096 chiều | 10100 | 1 | 10100 | 165 MB |
| hybrid, 10 | 200 | 2 | 400 | 614 KB |
| hybrid, ≥ 2500 | 10100 | 1 | 10100 | 15,5 MB |

### Bộ nhớ và I/O

PQ giảm kích thước index khoảng 30 lần, nhưng không giảm dữ liệu gốc. Đổi lại, refine phải đọc ngẫu nhiên một ít vector gốc mỗi truy vấn.

| Bảng | IVF_FLAT | IVF_PQ (đoạn 8 chiều) | Dữ liệu gốc (không đổi) |
| --- | --- | --- | --- |
| 1M × 384 | ≈ 1,54 GB | ≈ 56 MB | ≈ 1,54 GB |
| 10M × 768 | ≈ 30,8 GB | ≈ 1,04 GB | ≈ 30,7 GB |

Ước tính này gồm vector hoặc mã PQ, cộng 8 byte row id mỗi dòng.

- **Dung lượng lưu trữ** giảm từ khoảng 2 lần dữ liệu gốc xuống khoảng 1,04 lần.
- **Cache của engine** chia 2:4:1 giữa đọc file, index đã nạp và metadata. Ví dụ engine 16 GB có cache 4 GB, trong đó khoảng 2,29 GB dành cho index. Bảng 10M × 768 với IVF_FLAT không vừa phần này; với IVF_PQ thì vừa.
- **Refine đi qua phần đọc file** (khoảng 1,14 GB trong ví dụ trên), nhưng `ReadCache` khó giúp được. Key của nó là `(store, path, range)` chính xác (`read_cache.rs`), mà refine đọc từng dòng rải rác theo row id: hai truy vấn khác nhau hiếm khi đọc trùng range. Ngược lại, các trang của cùng một truy vấn đọc lại đúng các dòng đó, nên có thể trúng nếu Lance gom range giống nhau. Refine cũng có thể đẩy khỏi cache những range mà quét tail cần. Lance thuần không có `ReadCache`, nên phase 0 chỉ đo số range và byte mỗi truy vấn; tỉ lệ trúng cache, và quyết định cho refine đi vòng qua cache hay không, đo ở phase 3 với engine thật (`cache_requests_total{result}`).
- **Metrics mới**: `SeaweedFS_vector_refine_vectors_total` và `SeaweedFS_vector_index_queries_total{index_type}`. Chi phí byte của refine đã hiện trong `storage_read_bytes_total` và `storage_read_seconds`.

### Tương thích phiên bản

- **Engine mới, worker cũ**: không có bảng PQ nào, refine không bao giờ bật. An toàn.
- **Engine cũ, worker mới đã bật PQ**: engine cũ trả khoảng cách nén, xếp chung với khoảng cách thật của tail. Phải tránh, bằng một kiểm tra chứ không chỉ bằng thứ tự phát hành:
  - Không dựa được vào `ClusterNode.Version`: engine đăng ký `env!("CARGO_PKG_VERSION")` (`master_client.rs`), mà `seaweed-vector/Cargo.toml` cố định `0.1.0`.
  - Dùng capability, theo đúng mẫu gateway đã có cho metadata columns và text fields (`checkCapability` / `engineReports` trong `weed/s3api/s3vectors/metadata_keys.go`). Trước mỗi lần build hoặc chuyển đổi sang PQ, worker gọi gRPC health với `weed.vector.capability.ivf_pq` tới từng engine, timeout 3 giây mỗi engine.
  - **Danh sách engine đến từ admin, không từ master.** Worker không có `--masters` hay `--filer-group`: `main.rs` truyền `String::new()` làm filer group, và `AdminCluster` bỏ qua `master_grpc_addresses`. Master lọc `ListClusterNodes` đúng theo `FilerGroup`, nên gọi với `""` trên cụm có filer group khác rỗng sẽ không thấy engine nào. Admin thì đã liệt kê node `vector` theo filer group của nó (`vector_status.go`, `listClusterNodesRequest(cluster.VectorType)`). Vì vậy:
    - `ClusterContext` thêm `repeated string vector_grpc_addresses = 7`, admin điền trong `plugin_api.go` giống `s3_grpc_addresses`.
    - `AdminCluster::observe` lưu danh sách này. Không giữ danh sách cũ khi admin gửi rỗng: danh sách cũ có thể thiếu một engine cũ vừa đăng ký.
    - Worker nạp TLS client bằng `grpc_client_tls("grpc.client", "grpc.vector")`, cùng section `[grpc.vector]` mà `weed-vector` dùng, để chạy được với mTLS.
  - Danh sách rỗng, hoặc có engine không báo `SERVING`: không build PQ. Bảng chưa có index thì chưa build gì, bảng đã có index thì giữ nguyên: cụm chưa sẵn sàng không phải lý do đổi loại index mà chính sách đã chọn, và nâng cấp engine trước worker là thứ tự đã ghi trong README. Job ghi tên các engine thiếu capability vào summary. Lần này không ghi vào `pq_state`.
  - Còn hở: một engine cũ đăng ký sau lần kiểm tra (hạ cấp engine). Quy trình hạ cấp engine, ghi vào mô tả trường `index_type` và README:
    1. Đặt `index_type = flat` và chờ mọi bảng chuyển về IVF_FLAT.
    2. Chờ thêm ít nhất `2 × queryPageLease` (10 phút; `queryPageLease` là 5 phút, `weed/s3api/s3vectors/query.go`) sau lần chuyển cuối. Chuyển đổi không làm mất hiệu lực token trang đã cấp: trang sau gửi lại phiên bản và lease cũ (`handlers.go`), nên engine nhận nó sẽ đọc phiên bản còn index PQ. Một lease không được gia hạn, nhưng nó được tạo lúc trang đầu xong, không phải lúc trang đầu mở phiên bản: một trang đầu mở phiên bản PQ ngay trước commit chuyển đổi (`read_leased` trong `query_within`) vẫn có thể tạo lease sau commit đó (`take_page_lease`), và lease hết hạn 5 phút sau lúc tạo (`maintenance::take_page_lease`). Trang đầu có hạn bằng chính thời gian lease tính từ lúc request bắt đầu (`read_deadline`, `within_deadline`), và lease tạo quá hạn đó bị xóa ngay (`take_page_lease` trong `service.rs`). Vì vậy lease muộn nhất trên phiên bản PQ hết hạn chậm nhất 5 + 5 phút sau commit chuyển đổi, và sau đó engine trả lỗi lease hết hạn thay vì khoảng cách nén. Giới hạn này đúng cho truy vấn qua gateway S3 Vectors, vì gateway chỉ đặt `Table.version` khi gửi kèm page lease (`handlers.go`); trang đầu và truy vấn không chia trang luôn đọc phiên bản mới nhất.
    3. Cụm có client gọi gRPC của engine trực tiếp thì bước 2 chưa đủ. Client đó có thể xin lease tới `MAX_PAGE_LEASE` (1 giờ), và có thể đặt `Table.version` là một phiên bản cũ mà không kèm lease: `open_in` checkout phiên bản đó, còn `read_leased` chỉ kiểm tra lease khi request có lease. Phiên bản PQ cũ còn được giữ tới 168 giờ, nên engine cũ vẫn đọc được nó sau bước 2. Chặn ở engine mới không giúp được, vì sau khi hạ cấp chỉ còn engine cũ phục vụ. Vì vậy, với cụm như vậy, xóa hẳn các phiên bản PQ: sau khi mọi lease trên chúng hết hạn (gấp đôi lease dài nhất mà client dùng, tối đa 2 giờ), chạy `lance_cleanup_versions` cho các bảng đã chuyển với retention ngắn hơn thời gian từ lúc chuyển đổi và `min_versions` 1, rồi kiểm tra không còn phiên bản nào cũ hơn commit chuyển đổi.
       - Lease còn sống không làm job lỗi: `retention_policy` hạ mốc xuống phiên bản có lease cũ nhất và lặng lẽ giữ nó. Vì vậy phase 2 thêm `oldest_version` (phiên bản cũ nhất còn lại) vào `output_values` của `lance_cleanup_versions`, để so với phiên bản của commit chuyển đổi mà job chuyển đổi đã ghi.
       - Chờ 2 lần lease tính từ lúc chuyển đổi không đủ để mọi lease hết hạn: client trực tiếp vẫn có thể mở một trang đầu trên phiên bản PQ còn giữ sau lúc chuyển đổi và tạo lease mới. Vì vậy điều kiện để sang bước 4 là `oldest_version` của mọi bảng đã chuyển ≥ phiên bản commit chuyển đổi của bảng đó, không phải thời gian đã chờ. Chưa đạt thì chờ lease còn lại hết hạn rồi chạy lại cleanup.
       - Từ đầu bước 3 tới khi hạ cấp xong, client trực tiếp phải ngừng đặt `Table.version` cũ hơn commit chuyển đổi; nếu không, lease mới có thể sinh ra mãi và bước 3 không kết thúc.
    4. Sau đó mới hạ cấp engine.
  - Job chuyển đổi ghi phiên bản và thời điểm của commit vào `output_values`, để người vận hành biết lúc nào bước 2 xong và so được ở bước 3.
- **Nâng cấp cuốn chiếu `weed-worker`**: các trường mới của form đi kèm `descriptor_version: 2` (hiện là 1 trong `VectorIndexHandler::descriptor`). Admin chỉ giữ descriptor đang lưu khi nó có `DescriptorVersion` lớn hơn bản gửi tới (`config_store.go`), nên nếu giữ 1, một worker cũ đăng ký lại sẽ ghi đè và làm mất các trường mới trên Admin UI. Trong lúc nâng cấp, worker cũ có thể vẫn build IVF_FLAT cho bảng mà chính sách chọn PQ; detection trên worker mới sẽ chuyển đổi bảng đó sau.
- **Worker cũ còn sót, bảng đã PQ**: vẫn thêm delta được, vì Lance dùng lại bảng mã. `retrain_due` cũ trả `false` nên bảng không được train lại cho tới khi nâng cấp xong.
- **Rollback**: đặt lại `index_type = flat`, bước phát hiện sẽ chuyển từng bảng một tên về IVF_FLAT. Fragment gốc chưa từng bị đổi, nên không cần migration. Bảng có nhiều tên index không đi qua bước này (xem "Không xung đột với Enterprise").

### Chịu lỗi

Bốn nguyên tắc giữ cho mọi lỗi kết thúc ở "chậm hơn", "thử lại" hoặc "lỗi", không bao giờ ở "sai":

1. **Vector gốc là nguồn dữ liệu chuẩn, index chỉ là bản dẫn xuất.** Không bước nào sửa fragment gốc, nên dữ liệu không mất và index luôn dựng lại được. Nhưng truy vấn không tự lùi về quét chính xác: file index mà manifest tham chiếu bị mất hoặc hỏng thì `segment_partitions`, `default_probes` và `ann_with_scope` trả lỗi lên `service.rs`, và request nhận HTTP 500 cho tới khi index bị bỏ hoặc build lại. IVF_FLAT hôm nay cũng vậy; thiết kế này không đổi điều đó.
2. **Mỗi thay đổi index là một commit Lance nguyên tử.** Trước commit không ai thấy index mới; sau commit mọi request mới thấy nó. Engine không bao giờ đọc một index đang build dở.
3. **Tail luôn được quét chính xác**, nên recall không về 0 khi index cũ hoặc thiếu.
4. **Refine luôn trả khoảng cách thật** (điều 6 của hợp đồng). Lỗi về chất lượng chỉ làm giảm recall.

Lỗi ở worker:

| Tình huống | Hệ quả | Cơ chế |
| --- | --- | --- |
| Worker chết giữa lúc build | Bảng giữ index cũ | Chưa commit thì chưa có gì thay đổi. Lần detection sau đề xuất lại. |
| Build vượt timeout 3600 giây, hoặc stream tới admin bị đứt | Hiện tại worker không dừng: `CancelRequest` chỉ ghi cảnh báo (`stream.rs`); khi stream đứt, `serve_once` chỉ dừng heartbeat rồi kết nối lại, còn task `spawn_execution` chạy tiếp, giữ slot `execution` (dùng chung qua các lần kết nối lại), heartbeat báo `running_work` rỗng, và `JobCompleted` cuối cùng bị bỏ (`let _ = sender.send`). Admin có thể lên lịch lại job ở worker khác trong khi build cũ vẫn chạy và có thể commit muộn. | Điều kiện tiên quyết của phase 2, trước khi job build PQ được bật: (1) job tự đặt hạn `execution_timeout` trừ một khoảng dự phòng, hủy build khi hết hạn và không commit sau hạn; (2) worker giữ `request_id → CancellationToken`, thực thi `CancelRequest`; (3) khi stream đứt, worker hủy mọi execution đang chạy (kết quả của chúng không còn đường gửi về) và chờ chúng dừng rồi mới trả slot; (4) heartbeat báo đúng `running_work`. |
| Cleanup hoặc purge chạy trong lúc build dài | Build bị hủy giữa chừng | Hiện job worker mở bảng qua `open_guarded` mà không tạo tag lease, trong khi `retention_policy` chỉ giữ phiên bản có tag `weed-vector-page-` hoặc `weed-vector-query-` (`page_lease::oldest_leased`). Cleanup (`retain_hours` có thể là 0 trong config của bảng) hoặc purge (`retention_policy(dataset, 0, 1)`) có thể xóa manifest mà `DropGuard` đang canh; `Guarded::find` thấy manifest đó mất trong khi manifest mới hơn còn, kết luận nhầm "is gone and another table is there" và hủy build. Purge còn có thể xóa fragment mà build đang đọc. Phase 2: `lance_vector_index` và `lance_optimize_indices` ghim phiên bản vừa mở bằng tag `weed-worker-build-{expiry}-{uuid}`, `expiry` bằng lúc bắt đầu cộng `execution_timeout` cộng dự phòng; xóa tag khi job xong. `oldest_leased` và `reap_expired` nhận thêm tiền tố này, nên tag của worker chết hết hạn tự dọn. Không đặt lease trong `open_guarded`, vì chính cleanup cũng mở bảng qua đó. |
| File index build dở | Tốn chỗ, có thể vĩnh viễn | Không trông vào cleanup: Lance chỉ xét file sửa trước manifest cũ nhất còn giữ (`read_dir_all(dir, earliest_retained_manifest_time)` trong `cleanup.rs`), và `lance_cleanup_versions` bỏ qua bảng có không quá `min_versions` phiên bản (mặc định 5). Bảng nạp một lần rồi build PQ thất bại sẽ giữ file mồ côi mãi. Phase 2: job chọn trước UUID của index (`CreateIndexBuilder::index_uuid`) và ghi nó vào `pq_state` trong cùng commit tăng số lần thử. Lần chạy sau thấy một UUID trong `pq_state` mà manifest không tham chiếu, và lần thử đó đã quá `execution_timeout` cộng dự phòng (nên không còn ai ghi vào nó, nhờ hạn tự đặt ở trên), thì xóa `_indices/<uuid>/` trước khi làm gì khác. |
| Đĩa tạm hoặc RAM của worker không đủ | Build lỗi `ENOSPC` hoặc bị OOMKill; file tạm còn lại sau `SIGKILL` | Lance spill dữ liệu shuffle ra thư mục tạm (`TempStdDir::default()` trong `IvfIndexBuilder`), và giữ mẫu train trong RAM: IVF lấy `256 × partitions` vector (tới 524.288 vector, khoảng 2,1 GB với 1024 chiều), PQ lấy 65.536 vector, cosine thêm một bản đã chuẩn hóa. Phase 2: worker đặt `TMPDIR` cho job build vào thư mục riêng theo `worker_id` và xóa sạch nó khi khởi động. Phase 0 đo RAM đỉnh và đĩa tạm; README ghi yêu cầu. Lỗi này được tính vào `pq_state` như lỗi thường. |
| Hai job ghi `vector_idx` cùng lúc | Commit sau thất bại | `RetryableCommitConflict` (xem "Ai build, và khi nào"). |
| Build PQ thất bại lặp lại, hoặc không train được | Bảng không lên PQ nữa cho tới lúc thử lại | Xem "Trạng thái PQ của bảng" bên dưới. |

Lỗi ở engine:

| Tình huống | Hệ quả | Cơ chế |
| --- | --- | --- |
| Volume server lỗi khi đọc vector gốc để refine | Request lỗi | `direct_read.rs` thử mọi vị trí của volume theo thứ tự (mặc định timeout 10 giây mỗi vị trí, `VOLUME_READ_TIMEOUT`), rồi tra lại vị trí và thử thêm một lượt. Hiện lỗi này thành `INTERNAL` (HTTP 500). Xem Câu hỏi mở. |
| Volume server chậm hoặc treo (gray failure) | Truy vấn treo tới khoảng 60 giây; có thể chiếm hết slot của gateway | Một range đọc với 3 bản sao có thể mất `3 × 10 × 2 = 60` giây, và không có gì nhớ vị trí vừa timeout nên request sau lại chờ đúng vị trí đó. Truy vấn không chia trang không có hạn ở engine (`within_deadline` gọi thẳng `request(None)`), còn gateway dùng chung `requestSlots` (mặc định 16, `Acquire` chờ không hạn) cho mọi API của mọi bucket. Refine đọc rải rác trên nhiều fragment hơn IVF_FLAT nên dễ chạm volume chậm hơn. Không sửa trong thiết kế này vì đều là đường đọc chung; là điều kiện trước khi đổi mặc định sang `auto` (xem Câu hỏi mở). |
| File index bị mất hoặc hỏng | Request lỗi (HTTP 500) tới khi index bị bỏ hoặc build lại | Như IVF_FLAT hôm nay (nguyên tắc 1). `index_profile` không cache lỗi. |
| Cleanup xóa phiên bản đang đọc | Trang sau dùng tiếp tới khi lease hết; request lẻ nhận lỗi "retry" nếu phiên bản mất trước khi kịp ghim | Page lease và lease truy vấn giữ phiên bản. Sau chuyển đổi, phiên bản cũ vẫn đọc được (mặc định giữ 168 giờ, ít nhất 5 phiên bản). Ngoại lệ có sẵn: engine dùng identity chỉ được đọc thì `try_pin` chạy không lease (`Ok(None)`), cleanup có thể xóa phiên bản giữa truy vấn, và lỗi `NotFound` thành HTTP 500. Refine làm truy vấn đọc lâu hơn một chút nên cửa sổ này rộng hơn; thiết kế không đổi hành vi này. |
| Engine khởi động lại | Vài truy vấn đầu chậm hơn | Không có trạng thái cần khôi phục; `IndexProfile` nạp lại từ file index. |
| Engine cũ gặp bảng PQ | Khoảng cách nén | Worker chỉ build PQ khi mọi engine đã đăng ký báo capability `ivf_pq`; mặc định `flat`. |

**Trạng thái PQ của bảng.** Nếu không ghi lại các lần thất bại, một bảng mà build PQ luôn vượt timeout, luôn bị xung đột, hoặc không train được sẽ được đề xuất lại mãi, mỗi lần để lại một bộ file mồ côi.

- **Một khóa duy nhất.** `seaweedfs.vector_index.pq_state` trong config của bảng Lance (`update_config`, giống `seaweedfs.sort.text_fields_checked` của job sort) giữ: số lần thử, số lần lỗi tạm thời liên tiếp, thời điểm thử cuối, UUID của lần build đang thử, dấu cấu hình của lần thử (`pq_sub_vector_dim`, timeout), lý do chặn (`attempts`, `invalid` hoặc `untrainable`) kèm số dòng lúc chặn, và số lần đã bị chặn.
- **Đếm lần thử, không đếm lần lỗi.** Worker quá hạn có thể không kịp ghi gì, nên trước mỗi lần build PQ, job tăng số lần thử và ghi UUID của lần build trong cùng một commit. Commit PQ thành công thì xóa khóa.
- **Lỗi tạm thời được hoàn lại, có giới hạn.** Job tự kết thúc với lỗi đọc hoặc ghi từ filer hay volume server (lỗi I/O của `object_store`, không phải xung đột, hết hạn hay OOM) thì giảm lại số lần thử trước khi báo lỗi, và tăng số lần lỗi tạm thời liên tiếp. Quá `pq_max_attempts` lần liên tiếp thì không hoàn nữa, để một volume hỏng lâu không làm bảng build lại mãi. Worker bị evict hay bị giết thì không kịp hoàn, nên vẫn tính.
- **Xung đột cũng được tính.** `RetryableCommitConflict` do `lance_optimize_indices` hoặc `lance_compact` chen ngang lặp lại mỗi lần trên một bảng ghi liên tục; không tính nó thì bảng đó chiếm slot `max_execution_concurrency: 1` mãi. Chỉ hai trường hợp không tính: job dừng vì bảng đã đúng loại, và engine thiếu capability (khi đó job không build PQ).
- **Không train được thì chặn ngay và dùng IVF_FLAT.** Lỗi "Not enough rows to train PQ" ghi lý do `untrainable` với số dòng lúc đó, và job build IVF_FLAT trong cùng lần chạy. Đây là trường hợp duy nhất job tự chọn IVF_FLAT khi chính sách là PQ, vì đó là tính chất của dữ liệu chứ không phải lỗi.
- **Lỗi vĩnh viễn thì chặn tới khi đổi cấu hình.** Lance từ chối tham số (`InvalidInput`, ví dụ tham số PQ không hợp lệ với bảng) thì ghi lý do `invalid`. Thử lại theo thời gian không giúp gì, nên chỉ thử lại khi dấu cấu hình đổi. Milvus làm tương tự: lỗi không thể tự hết thì đánh dấu index `Failed` và ngừng giao lại.
- **Chỉ chặn việc lên PQ.** `pq_state` chỉ được xét khi bảng chưa có index hoặc đang là IVF_FLAT. Bảng đã là IVF_PQ thì bỏ qua `pq_state` và dọn nó. Nhờ vậy, nếu worker chết giữa commit `CreateIndex` thành công và commit xóa khóa, chu kỳ sau không phá index IVF_PQ vừa build.
- **Build lỗi thì không đổi loại index.** Đạt `pq_max_attempts` (mặc định 3) hoặc bị chặn với lý do `invalid` thì `choose_params` không chọn PQ, nhưng cũng không chọn loại khác thay:
  - Bảng đã là IVF_FLAT: giữ nguyên, không build lại.
  - Bảng chưa có index: chưa build gì. Bảng tiếp tục được quét chính xác như mọi bảng chưa có index hôm nay, và detection báo bảng bị chặn kèm lý do để admin cảnh báo.
  - Người vận hành xử lý: nâng timeout, thêm RAM hoặc đĩa tạm cho worker, hoặc đặt `index_type = flat` nếu muốn IVF_FLAT. Đổi cấu hình thì thử lại ngay.
  - Lý do: không hệ thống nào trong số đã tham khảo tự đổi sang loại index khác khi build lỗi. Milvus đánh dấu index `Failed` (lỗi tạm thời thì `Retry`); job train IVF/PQ của OpenSearch lỗi thì model ở trạng thái failed; loại index của pgvector và Elasticsearch cố định trong DDL hoặc mapping. Đổi loại tự động chỉ đi theo kích thước dữ liệu và chỉ đi lên: Weaviate chuyển flat sang HNSW khi đủ object và không quay lại, và chỉ nén khi đủ dữ liệu train. Tự hạ về IVF_FLAT cũng có thể nhân đôi dung lượng lưu trữ (bảng 10M × 768 thêm khoảng 30,8 GB), mà người vận hành thường chọn PQ chính vì không có chỗ đó.
- **Ghi khóa có thể xung đột.** Hai `UpdateConfig` sửa cùng một khóa trả `IncompatibleTransaction` và Lance không tự thử lại (`check_update_config_txn`). Tăng số lần thử thất bại thì lần đó không build PQ và job báo lý do. Xóa khóa thất bại thì vô hại, vì bảng đã là IVF_PQ nên khóa bị bỏ qua và được dọn ở lần sau.
- **Thử lại có backoff.** Với lý do `attempts`, lần bị chặn thứ `n` chờ `min(2^(n-1), pq_retry_after_days)` ngày kể từ lần thử cuối (1, 2, 4, rồi 7 ngày với mặc định `pq_retry_after_days = 7`); với `untrainable`, chờ tới khi số dòng gấp đôi số dòng lúc chặn; với `invalid`, chờ đổi cấu hình. Đổi dấu cấu hình, ví dụ người vận hành nâng timeout, thì thử lại ngay. Hết thời gian chờ thì số lần thử về 0, còn số lần bị chặn giữ lại.
- **Theo dõi**: số bảng đang bị chặn lên PQ theo lý do, và trong đó số bảng chưa có index, hiện trong kết quả detection để admin thấy và cảnh báo.

### API surface

Không cần tham số mới trong API S3 Vectors; API của AWS cũng không nêu tên thuật toán. Một mục có thể làm sau: chọn loại index riêng cho từng index, lưu trong metadata của cột vector lúc `CreateIndex` giống `distance_metric`. Đó sẽ là phần mở rộng riêng của SeaweedFS.

### Không xung đột với Enterprise

Bản Enterprise đóng mã nguồn và được bảo trì riêng. Thiết kế này chỉ thay đổi phần open-source, giữ nguyên những gì `DEV_PLAN.md` ghi là Enterprise dùng chung, và không khẳng định gì về bên trong Enterprise (cách tính W, placement, làm nóng segment, router).

- **Không thay đổi bảng có nhiều tên index.** Bảng do build chia shard tạo ra không bị job open-source nào sửa:
  - Detection của `lance_vector_index`, cả nhánh build lẫn nhánh chuyển đổi, bỏ qua bảng đó.
  - Execution dừng và ghi lý do nếu bảng có nhiều tên.
  - Train lại vẫn bị từ chối như hiện nay.
  - Purge giữ nguyên hành vi hiện tại, không chuyển loại index.
  - `pq_state` chỉ được ghi trên bảng mà job đang build.
- **Giao diện Rust dùng chung giữ nguyên.** Chức năng mới đi qua hàm và kiểu mới; không đổi signature, không thêm field vào struct công khai, vì crate ngoài dựng struct bằng literal sẽ vỡ.

| Giao diện | Thiết kế này |
| --- | --- |
| `vector_index::build`, `build_with` | Giữ nguyên, vẫn build IVF_FLAT. Thêm `build_with_params`. |
| `vector_index::index_settings`, `IndexSettings` | Giữ nguyên. Thêm `pq_settings`. |
| `index::default_probes`, `Probes`, `probes_for` | Giữ nguyên. Thêm `index_profile`. |
| `query::Query`, `query::ann`, `query::ann_with_scope` | Giữ nguyên signature và field. |
| `retrain_due`, `optimize` | Giữ nguyên signature; chấp nhận thêm bảng một tên IVF_PQ. |
| `segments.rs`, `coverage`, `index_names`, `optimize_policy`, `MAX_DELTAS`, `INDEX_NAME`, `partitions_for` | Không đổi. |
| API của `sw-client` | Không đổi. |
| `weed/pb/vector.proto` | Không đổi. Thiết kế không chạm tới proto của Enterprise. |
| `weed/pb/plugin.proto` | Thêm `ClusterContext.vector_grpc_addresses = 7`, tương thích ngược. |

- **Thay đổi hành vi trong code dùng chung**, phải ghi rõ trong mô tả PR của phase 1 và 2:
  - `query::scanner` bật refine trên mọi bảng có segment IVF_PQ, với mọi caller. Kết quả đúng hơn chứ không sai, nhưng mỗi truy vấn đọc thêm vector gốc.
  - `retrain_due` và `optimize` chấp nhận bảng một tên IVF_PQ.
- **Cụm có engine Enterprise không được hỗ trợ.** Worker chỉ kiểm tra capability trên các node `vector` mà master liệt kê; nó không biết engine Enterprise có đăng ký như vậy hay không. Mô tả trường `index_type` ghi rằng IVF_PQ chỉ dành cho cụm open-source, và mặc định là `flat`.

## Phases

### Phase 0 — Đo trước khi quyết định (small)

- Benchmark trên Lance thuần, không sửa code SeaweedFS. Dùng 1M × 384 cosine (cùng cấu hình với số đo của DEV_PLAN), 1M × 1024 L2 và một bộ dot product. Dữ liệu sinh quanh các tâm chung (`PERF_CLUSTERS`), vì IVF cần dữ liệu có cấu trúc.
- So sánh IVF_FLAT, IVF_PQ không refine, và IVF_PQ với refine factor 1, 2 và 4. Đo recall@10, độ trễ p50 và p99, RSS của engine, kích thước index, thời gian build, số range và byte đọc mỗi truy vấn. Đo cả không filter, filter 10% và 1%.
- Đo RAM đỉnh và dung lượng đĩa tạm của worker khi build IVF_PQ 1M × 1024 (Lance ghi file trung gian khi shuffle partition), để ghi yêu cầu tài nguyên của worker vào README.
- Xác nhận các hành vi của Lance mà thiết kế dựa vào:
  - Delta dùng lại bảng mã.
  - `compact_files` giữ bitmap với IVF_PQ.
  - `replace = true` thay index trong một lần commit.
  - Dòng đã xóa vẫn bị loại khi refine.
  - Chuyển đổi chạy đua với train lại: transaction commit sau nhận `RetryableCommitConflict`, bảng giữ đúng loại của transaction commit trước.
  - Hai `CreateIndex` khác tên thì không xung đột, và `removed_indices` bỏ theo UUID.
- Exit: recall@10 ≥ 0,9 với factor mặc định; index ≤ 1/8 IVF_FLAT; build 1M × 1024 dưới 3600 giây. Chốt `F`, `C`, `pq_min_vector_mb` bằng số đo, và có câu trả lời bằng văn bản cho từng mục xác nhận.

### Phase 1 — Đường truy vấn của engine (small)

- `index_profile` mới, cache theo UUID segment; `default_probes` giữ nguyên. Test: bảng bị xóa rồi tạo lại ở cùng vị trí với loại index khác không dùng profile cũ.
- Engine báo capability `weed.vector.capability.ivf_pq` qua gRPC health, cùng chỗ với `METADATA_COLUMNS_CAPABILITY` và `TEXT_FIELDS_CAPABILITY` (`metrics.rs`, `Metrics::set_connected`).
- Refine có trần trong `query::scanner` khi `profile.pq`, ở cả nhánh `nprobes = Some(n)` lẫn `None`: `nearest(k × factor)` + `refine(1)` khi có prefilter, `nearest(k)` + `refine(factor)` khi không có filter hoặc post-filter. Cắt về `query.k` trong `ann_with_scope`. Trần `C` theo byte và `refine_max_bytes` cho mỗi request.
- Test: post-filter trên bảng PQ chỉ lọc trong top-`k`; `refine_max_bytes` trả `INVALID_ARGUMENT` khi vượt.
- Test: `QueryVectors` chia trang, `QueryTextVectors` chia trang và truy vấn có `nprobes` tường minh trên bảng PQ đều trả khoảng cách bằng quét chính xác; filter 1% trên bảng PQ vẫn trả đủ `topK` với recall đạt gate.
- Metrics `refine_vectors_total` và `index_queries_total{index_type}`.
- `verify.rs` kiểm tra theo recall với PQ.
- Test trong `crates/core`:
  - Khoảng cách sau refine bằng khoảng cách quét chính xác của cùng dòng.
  - Xếp hạng đúng khi gộp với tail.
  - Các trang trên bảng PQ ghép lại đúng một top-K.
  - Xóa và upsert đúng với PQ.
- Exit: không đổi hành vi trên bảng IVF_FLAT, không đổi giao diện trong bảng ở "Không xung đột với Enterprise", phát hành trước phase 2.

### Phase 2 — Job build trong worker (medium)

- `IndexParams`, `choose_params`, `build_with_params` và `pq_settings` mới; `build`, `build_with`, `index_settings` giữ nguyên.
- Form `lance_vector_index` có `index_type`, `pq_min_vector_mb`, `pq_sub_vector_dim`, `pq_max_attempts`, `pq_retry_after_days`, mặc định `flat`, và `descriptor_version: 2`.
- Kiểm tra capability `ivf_pq` của mọi engine trước khi build hoặc chuyển đổi sang PQ, với danh sách `vector_grpc_addresses` từ admin (thêm field vào `ClusterContext`, admin điền, `AdminCluster` lưu) và TLS `[grpc.vector]`.
- Điều kiện tiên quyết, làm trước mọi phần khác của phase này: job tự hủy build khi gần hết `execution_timeout` và không commit sau hạn; worker thực thi `CancelRequest` qua `request_id → CancellationToken`, hủy và chờ mọi execution khi stream tới admin đứt, và báo đúng `running_work` trong heartbeat.
- Lease phiên bản `weed-worker-build-` cho `lance_vector_index` và `lance_optimize_indices`; `oldest_leased` và `reap_expired` nhận tiền tố mới.
- UUID của lần build PQ chọn trước và ghi vào `pq_state`; lần chạy sau xóa `_indices/<uuid>/` mồ côi. `TMPDIR` riêng theo `worker_id`, xóa khi khởi động.
- Nối tiến độ build của Lance (`IndexBuildProgress`) vào `send_progress`, để admin thấy build dài đang chạy tới đâu.
- `lance_cleanup_versions` ghi `oldest_version` vào `output_values`; job chuyển đổi ghi phiên bản và thời điểm của commit (dùng cho quy trình hạ cấp engine).
- Purge đọc loại index từ chính index đang có, theo bốn trường hợp ở mục "Giữ index bao phủ và train lại".
- Detection chuyển đổi hai chiều. `retrain_due` và `optimize(retrain)` cho IVF_PQ. Kết quả job có loại index.
- Unit test theo mẫu các job khác:
  - `choose_params` với số chiều 384, 100, 97, 388 và 1028, `pq_sub_vector_dim` ở sàn và trần, và bảng dưới 65.536 dòng.
  - Build PQ gặp "Not enough rows to train PQ" (bảng cosine nhiều vector 0) thì ghi `pq_state` `untrainable`, build IVF_FLAT, và chu kỳ detection sau không đề xuất lại PQ.
  - Ngưỡng có trễ: bảng nằm giữa ngưỡng trên và ngưỡng dưới giữ loại đang có.
  - Cụm có filer group khác rỗng và cụm mTLS: kiểm tra capability thấy đúng các engine.
  - Purge trên bảng PQ còn dưới 256 dòng sống chuyển bảng về IVF_FLAT thay vì thất bại.
  - `pq_settings` đọc `num_sub_vectors` của IVF_PQ.
  - Execution, train lại và purge không thay đổi bảng có hai tên index.
  - Chuyển FLAT ↔ PQ mà bitmap phạm vi bao phủ vẫn đủ.
  - Train lại PQ giữ `num_sub_vectors`.
  - Execution dừng khi bảng đã đúng loại, chuyển đổi khi khác loại, và dừng với lý do khi có nhiều tên.
  - Có một engine thiếu capability thì không build PQ, và không ghi vào `pq_state`.
  - `pq_state`: tăng trước build, xóa khi thành công, xung đột commit cũng được tính, lỗi I/O tạm thời được hoàn tới giới hạn; đạt `pq_max_attempts` thì `choose_params` không lên PQ; thời gian chờ tăng 1, 2, 4, 7 ngày; số dòng gấp đôi (với `untrainable`) hoặc đổi cấu hình thì thử lại. Bảng đã là IVF_PQ bỏ qua `pq_state` và dọn nó; lỗi `IncompatibleTransaction` khi ghi `pq_state` thì lần đó không build PQ.
  - Bị chặn vì `attempts` hoặc `invalid`: bảng chưa có index không được build gì, bảng IVF_FLAT giữ nguyên, detection báo; `invalid` chỉ thử lại khi đổi cấu hình. Engine thiếu capability: bảng chưa có index không được build IVF_FLAT thay.
  - Cleanup với `retain_hours = 0` chạy giữa lúc build không hủy build; `CancelRequest` và stream đứt dừng build và trả slot; UUID mồ côi trong `pq_state` được xóa ở lần chạy sau.
- Exit: một cụm mới với `index_type = pq` tự build IVF_PQ cho bảng 100k vector. Các test bảng nhỏ vẫn chính xác. Không đổi giao diện trong bảng ở "Không xung đột với Enterprise".

### Phase 3 — Kiểm thử tích hợp, docs và gates (small)

- `test/s3vectors` chạy với worker `index_type = pq`, trên volume server Go và Rust. Suite hiệu năng thêm cấu hình PQ, giữ recall@10 ≥ 0,9.
- Kịch bản chuyển đổi: ghi và truy vấn liên tục trong lúc bảng chuyển FLAT sang PQ rồi về lại FLAT. Không request nào lỗi, không dòng mới nào bị thiếu, và token chia trang cấp trước lúc chuyển vẫn dùng được.
- README của `seaweed-vector` và `seaweed-worker`: cấu hình mới, thứ tự nâng cấp engine trước worker. Trang hiệu năng thêm cột IVF_PQ.
- CI: một leg `test/s3vectors` với PQ, gate theo recall.

## Rủi ro

- **Refine đọc ngẫu nhiên trên volume server.** Khi cache trượt, độ trễ p99 tăng. Trần `C` theo byte và `refine_max_bytes` giới hạn số byte đọc; `ReadCache` khó giúp vì key theo range chính xác, phase 3 đo.
- **Bảng ghi liên tục khó lên PQ.** Compaction của SeaweedFS không dùng chế độ hoãn remap index của Lance, nên một lần `compact_files` viết lại fragment mà build PQ đang phủ làm commit PQ thất bại (`Rewrite` đối với `CreateIndex` trong `conflict_resolver.rs`); `lance_optimize_indices` cũng vậy. Vì xung đột được tính vào `pq_state`, bảng đó bị chặn lên PQ sau N lần, giữ loại đang có, và thử lại sau thời gian chờ, thay vì chiếm slot `max_execution_concurrency: 1` mãi.
- **Bảng mã lệch theo dữ liệu.** Giữa hai lần train lại, dòng mới được mã hóa bằng bảng mã cũ. Quá khoảng 4,2M dòng thì không còn train lại (giới hạn 2.048 partition). Refine bù một phần recall; train lại theo số dòng đã train để dành cho sau.
- **Bảng lớn chưa có index khi bị chặn.** Mỗi truy vấn trên bảng đó quét chính xác toàn bộ vector gốc (bảng 10M × 768 là khoảng 30,7 GB). LanceDB Cloud chặn trường hợp này bằng giới hạn brute-force, từ chối truy vấn trên bảng lớn thay vì chạy; engine của SeaweedFS chưa có giới hạn đó. Thiết kế này chỉ báo bảng bị chặn cho admin; giới hạn quét chính xác là một thay đổi riêng.
- **Lệch phiên bản.** Engine cũ gặp bảng PQ sẽ trả khoảng cách nén. Worker kiểm tra capability trước khi build PQ; phần còn hở là hạ cấp engine sau khi bảng đã PQ (xem Tương thích phiên bản).
- **Thời gian build.** Train bảng mã và mã hóa mọi vector có thể vượt timeout 3600 giây với bảng lớn. Phase 0 đo; nếu cần, nâng timeout riêng cho PQ. Bảng nào vẫn thất bại thì bị chặn lên PQ với thời gian chờ tăng dần (xem Chịu lỗi), nên không lặp mãi.
- **Code dùng chung đổi hành vi.** Enterprise dùng chung `query`; refine sẽ bật trên bảng IVF_PQ với mọi caller. Signature không đổi, và thay đổi được ghi trong mô tả PR.
- **Dot product.** Lance không train trên phần dư với dot product, nên recall có thể thấp hơn L2 và cosine. Phase 0 có một bộ dữ liệu dot product.
- **Filter chọn lọc.** Đây là rủi ro của DEV_PLAN và còn nguyên với PQ. Prefilter có thể làm Lance dò thêm partition tới `maximum_nprobes`, và refine nhân thêm số vector gốc phải đọc. Vì engine xin `k × factor` ứng viên, Lance dò thêm nhiều partition hơn trước dưới filter; phase 0 đo độ trễ với filter 10% và 1%.

## Câu hỏi mở

- Ngưỡng mặc định của `auto`: 1024 MB có hợp lý không, hay nên tính theo phần cache index của engine?
- `F` và `C` có nên là tham số dòng lệnh của `weed-vector` không? Hiện engine không có cờ nào cho cache; nó tự chia một phần tư bộ nhớ theo tỉ lệ 2:4:1 (`CacheSizes::detect`).
- Khi nào cân nhắc đổi mặc định từ `flat` sang `auto`? Ít nhất phải có trước, mỗi mục một PR riêng vì đều là đường đọc chung chứ không riêng PQ:
  - Hedged read trong `sw-client`, kèm tạm né vị trí vừa timeout để request sau không chờ lại 10 giây.
  - Engine trả lỗi tầng lưu trữ có đánh dấu riêng, để gateway không coi là mất kết nối (mục dưới).
  - Hạn cho truy vấn không chia trang ở engine.
  - Gateway tách giới hạn đồng thời của `QueryVectors` / `QueryTextVectors` khỏi các API khác, để truy vấn treo không chặn `PutVectors` và `GetVectors`.
  - Với `pq` bật tay trước khi có các mục trên, README ghi rõ rủi ro này.
- **Lỗi đọc khi refine.** Refine đọc cùng fragment với quét tail và `return_data`, nên đây không phải loại lỗi mới, chỉ là thêm lần đọc. Tham khảo:
  - SeaweedFS #12917 thêm hedged read cho chunk trong `weed/util/http`: một vị trí im lặng quá 200 ms (header) hoặc 100 ms (body) thì hỏi thêm vị trí kế, tối đa hai lần, với ngân sách khoảng 10% số lần đọc. Client Rust `sw-client` mà engine dùng chưa có cơ chế này; nó thử từng vị trí với timeout 10 giây.
  - Qdrant đọc vector gốc để rescore và có `read_fan_out_delay_ms`: gửi thêm request tới replica khác khi request đầu chậm quá ngưỡng.
  - Milvus giữ replica trong bộ nhớ trên nhiều query node; proxy gặp lỗi thì cập nhật cache và gửi lại tới node khác.
  - Weaviate rescore PQ bằng vector gốc trên đĩa. Không engine nào trong số trên lặng lẽ trả kết quả chỉ chấm bằng mã PQ khi đọc vector gốc lỗi; Qdrant chỉ bỏ rescore khi request yêu cầu.
  - Không thể chỉ đổi lỗi đọc thành `UNAVAILABLE`. Gateway coi mọi `codes.Unavailable` là lỗi mất kết nối tới engine (`isTransportError` trong `discovery.go`): nó gọi `d.reset(c)`, đánh dấu engine đang khỏe là hỏng, bỏ kết nối, chuyển traffic sang engine khác (mất cache nóng của engine cũ), rồi thử lại ngay một lần trên engine đó, mà engine đó lại đọc đúng volume đang lỗi. Engine hôm nay đã trả `UNAVAILABLE` cho vài lỗi không phải mất kết nối (`open_status` với lỗi mở bảng, `pin_status` khi phiên bản bị thay, `read_deadline` khi trang đầu quá hạn), nên vấn đề này có sẵn.
  - Hướng đề xuất, trong một PR riêng cho đường đọc:
    - Đưa hedged read và tạm né vị trí vừa timeout vào `sw-client`; có lợi cho mọi lần đọc của engine và worker.
    - Engine gắn dấu lỗi tầng lưu trữ vào metadata của lỗi gRPC (ví dụ trailer `weed-vector-error: storage`), không đổi `vector.proto`. `isTransportError` bỏ qua lỗi có dấu này: không `reset`, không thử lại ngay ở gateway; `vectorErr` trả 503 kèm `Retry-After` để client thử lại có backoff.
    - Không trả kết quả chưa refine, và không quét chính xác dự phòng vì cách đó đọc cùng fragment, còn nhiều hơn.

## Out of scope

HNSW, IVF_SQ và IVF_RQ (Lance 10 đã có, để dành cho thiết kế sau), PQ 4-bit, chọn loại index riêng cho từng index qua API, và tham số recall hoặc refine cho từng request trong API S3 Vectors. Độ bền khi ghi (fsync) áp dụng cho mọi lần ghi Lance, không riêng PQ, và được bàn ở một PR khác. Các thay đổi đường đọc chung (hedged read, đánh dấu lỗi lưu trữ, hạn cho truy vấn không chia trang, tách giới hạn đồng thời ở gateway) cũng là PR riêng, dù là điều kiện trước khi đổi mặc định sang `auto`. Truy vấn tự lùi về quét chính xác khi file index mất hoặc hỏng cũng không nằm trong thiết kế này. Giám sát recall khi đang chạy là nhiệm vụ của monitor ở admin; thiết kế này chỉ xuất các metric `index_queries_total{index_type}` và `refine_vectors_total` để admin dùng. Mọi thứ thuộc bản Enterprise cũng nằm ngoài phạm vi: build và chuyển đổi bảng chia shard (`build_index_task`, `plan_index`, quy ước tên shard), sàn số dòng theo shard, gate CI và đo hiệu năng của Enterprise, và việc chạy IVF_PQ trên cụm có engine Enterprise.
