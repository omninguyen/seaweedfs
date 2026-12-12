# S3 Vectors IVF_PQ — Dev Plan

## Goal

IVF_PQ là loại index thứ hai cho S3 Vectors, bên cạnh IVF_FLAT, dành cho index mà kích thước vector gốc là giới hạn. Đúng như `DEV_PLAN.md` đã dự kiến: *"IVF_PQ becomes an operator option later"*. Chỉ tiêu:

- recall@10 ≥ 0,9, ngang ngưỡng của suite hiệu năng hiện có.
- Index nhỏ hơn IVF_FLAT ít nhất 8 lần.
- Khoảng cách trả về vẫn là khoảng cách thật.
- Mặc định giữ nguyên IVF_FLAT.
- Một đường code dùng chung cho engine open-source và tầng truy vấn phân tán của Enterprise.

Đường ghi và API S3 Vectors không đổi.

## Status (2026-12-12)

| Phase | Branch | State |
| --- | --- | --- |
| 0 Đo trước khi quyết định | — | chưa bắt đầu |
| 1 Đường truy vấn của engine | — | chưa bắt đầu |
| 2 Job build trong worker | — | chưa bắt đầu |
| 3 Kiểm thử tích hợp, docs và gates | — | sau khi 1 và 2 merge |
| 4 Build PQ chia shard cho Enterprise | — | repository Enterprise |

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
    → build_with: ivf_pq(partitions, 8, num_sub_vectors, metric, 50)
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
2. **Names**: build không chia shard giữ tên `vector_idx`. Build chia shard (phase 4) giữ quy tắc của DEV_PLAN: mỗi shard một tên riêng (`<column>-w<worker>-v<version>`), và chuyển đổi loại index giữ nguyên các tên đó. Mọi segment dưới một tên, và mọi tên trong một bộ shard, cùng một loại index: không bao giờ trộn IVF_FLAT và IVF_PQ.
3. **Tail**: fragment chưa có index vẫn được quét chính xác. Dòng ghi trong lúc chuyển đổi cũng nằm ở đây.
4. **Bytes**: `resident_bytes` vẫn là kích thước file index, giờ nhỏ hơn khoảng 30 lần. Đúng như DEV_PLAN ghi: *"PQ only makes slots smaller"*.
5. **Versions**: build, train lại và chuyển đổi đều commit một phiên bản dataset mới qua cùng đường commit. Page lease và cleanup giữ nguyên.
6. **Distances** (mới): mọi khoảng cách rời khỏi engine là khoảng cách thật theo metric của bảng, dù lấy qua index nào. Client, chia trang, quét chính xác dự phòng và bước gộp top-k của gateway Enterprise đều dựa vào điều này.

### Loại index và tham số

- **Người vận hành chọn, mặc định là IVF_FLAT.** Form của `lance_vector_index` có thêm `index_type`: `flat` (mặc định), `pq`, hoặc `auto`. `auto` chọn PQ khi số dòng × số chiều × 4 byte vượt `pq_min_vector_mb` (đề xuất 1024, phase 0 chốt).
- **Chỉ một job quyết định.** `lance_optimize_indices` giữ nguyên loại và tham số đã ghi trong chính index Lance. Nhờ vậy cấu hình không thể lệch giữa hai form.
  - Loại index và `num_sub_vectors` / `nbits` đọc từ `IndexMetadata.index_details` trong manifest (`VectorIndexDetails`, như `derive_vector_index_type` và `vector_params_from_details` của Lance), không tốn I/O. `index_settings` hiện chỉ đọc `num_partitions`, `index_type`, `metric_type` ở cấp đầu của `index_statistics`; với IVF_PQ, `num_sub_vectors` và `nbits` nằm trong object con `sub_index`. Chỉ khi `index_details` trống mới mở index.
- **Metric lấy từ bảng**, như hiện nay (`distance_metric` trong metadata của cột vector).
- **Partitions**: giữ `partitions_for(rows)`.
- **Sub-vectors**: Lance chia vector thành `num_sub_vectors` đoạn bằng nhau, mỗi đoạn `d = dim / num_sub_vectors` chiều mã hóa thành một byte (`pq/builder.rs`), nên `num_sub_vectors` phải là ước của `dim`. Quy tắc chặn cả hai phía của `d`:
  - Chỉ xét các ước có `2 ≤ d ≤ 16` và `num_sub_vectors ≥ 4`. `d ≥ 2` giữ tỉ lệ nén ≥ 8 lần (4·d); `d ≤ 16` tránh đoạn quá dài làm sập recall. Quy tắc cũ (ước lớn nhất không vượt `dim / 8`, chỉ chặn `≥ 4`) cho `dim = 388 = 4 × 97` ra 4 đoạn 97 chiều; quy tắc mới ra 97 đoạn 4 chiều.
  - Trong các ước đó, chọn `d` gần `pq_sub_vector_dim` nhất (mặc định 8); bằng nhau thì chọn `d` lớn hơn, tức nén nhiều hơn.
  - Không có ước nào thỏa thì bảng giữ IVF_FLAT, và job ghi lý do.
  - `pq_sub_vector_dim` có sàn và trần như các trường số khác của worker (`*_FLOOR` / `*_CEILING` rồi `clamp`, xem `compact.rs`): 2 và 16.
- **Bits**: cố định 8, tức 256 từ mã mỗi đoạn.
- **Cỡ bảng tối thiểu**: 65.536 dòng, bằng cỡ mẫu Lance dùng để train bảng mã. Bảng nhỏ hơn giữ IVF_FLAT dù chính sách là `pq`.
  - Lance cần tối thiểu 2^8 = 256 vector train được, nếu không thì trả lỗi "Not enough rows to train PQ" (`pq/builder.rs`). Với cosine, vector 0 thành NaN và bị loại trước khi train (`vector/builder.rs` gọi `filter_finite_training_data`), mà gateway không chặn vector 0. Vì vậy số dòng không đủ để biết chắc: build PQ gặp đúng lỗi này thì build IVF_FLAT ngay trong lần chạy đó, và lần này không tính vào `pq_attempts`.
  - Build chia shard (phase 4) áp dụng sàn này cho từng shard, không chỉ cho cả bảng.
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

- **Detection**: giữ điều kiện hiện có cho bảng chưa có index. Thêm một nhánh cho bảng đã có index: nếu loại index đang có khác với loại mà chính sách chọn cho bảng đó, đề xuất một job chuyển đổi. Hiện bước này bỏ qua mọi bảng có `is_indexed`. Bảng có nhiều tên index (build chia shard) không được đề xuất ở đây, giống quy tắc train lại; chuyển đổi cho bảng đó thuộc phase 4.
  - Nhánh chuyển đổi gọi chính `choose_params` mà execution dùng, bỏ qua bảng không còn dòng nào (`rows == 0`), và không bị chặn bởi `min_rows`: một bảng PQ bị xóa bớt dòng xuống dưới sàn vẫn được chuyển về IVF_FLAT.
- **Execution**: `choose_params(rows, dim, policy)` trả `IndexParams::Flat { partitions }` hoặc `IndexParams::Pq { partitions, num_sub_vectors, num_bits }`. `build_with` nhận `IndexParams` và gọi `ivf_flat` hoặc `ivf_pq(partitions, 8, num_sub_vectors, metric, 50)`. Build mới dùng `replace = false`, chuyển đổi dùng `replace = true` với cùng tên `vector_idx`.
- **Execution kiểm tra lại trên phiên bản vừa mở.** Hiện `skip_reason(is_indexed(..))` trong `jobs/vector_index.rs` báo thành công "already indexed" và dừng trước khi build. Điều kiện này đổi thành: dừng chỉ khi bảng đã có index đúng loại mà `choose_params` chọn; khác loại thì build với `replace = true`; nhiều tên thì dừng và ghi lý do. Nhờ vậy một job chuyển đổi đã lỗi thời (bảng đã đổi loại sau detection) không build lại vô ích.
- **Chuyển đổi là một lần commit.** Trong lúc build, truy vấn vẫn dùng index cũ. Truy vấn đầu tiên sau commit thấy index mới, vì engine mở phiên bản mới nhất mỗi request. File index cũ được `lance_cleanup_versions` dọn khi phiên bản cũ hết hạn, và vẫn tôn trọng page lease.
- **Hai job ghi index cùng lúc trên một bảng.** `dedupe_key` là `{JOB_TYPE}:{bảng}`, nên chuyển đổi (`lance_vector_index`) không chung khóa với thêm delta, gộp hay train lại (`lance_optimize_indices`). Hai job này có thể chạy song song khi `max_concurrency` > 1 hoặc có nhiều worker. Cơ chế giữ an toàn là bước kiểm tra xung đột của Lance, không phải dedupe:
  - Với bảng không chia shard, mọi lần ghi index (build, chuyển đổi, thêm delta, gộp, train lại) là một transaction `CreateIndex` trên tên `vector_idx`. Lance 10 trả `RetryableCommitConflict` cho transaction `CreateIndex` thứ hai cùng tên nếu transaction kia đã commit sau phiên bản nó đọc (`check_create_index_txn` trong `io/commit/conflict_resolver.rs`; test `test_concurrent_replace_index_same_name_returns_retryable_conflict`). Lần thay thế đã lỗi thời sẽ thất bại chứ không commit.
  - Hai job không build lại khi gặp lỗi này (khác vòng retry rẻ của `text_index.rs`). Job báo lỗi; lần detection sau quyết định lại trên phiên bản mới.
  - `lance_optimize_indices` tính `retrain_due` trên phiên bản nó mở, nên một lần train lại bắt đầu sau chuyển đổi sẽ train lại đúng loại mới.
  - Không chọn cách khóa loại trừ theo bảng giữa hai loại job: bước kiểm tra của Lance đã có sẵn cho mọi job ghi `vector_idx`, không cần thêm trạng thái chung. Lance chỉ so tên giữa các `new_indices` (`check_create_index_txn`), không so `removed_indices`, và bỏ segment theo UUID chứ không theo tên (`Transaction::build_manifest`). Vì vậy bước kiểm tra chỉ bảo vệ hai lần ghi có chung một tên; chuyển đổi bảng chia shard ở phase 4 phải giữ nguyên tên shard vì lý do này. Phase 0 kiểm lại bằng một test chuyển đổi chạy đua với train lại.
  - `dedupe_key` của admin cũng không phải khóa: nó chỉ lọc đề xuất mới trong cùng một loại job khi đã có job đang chạy (`filterProposalsWithActiveJobs`), và job bị coi là treo thì hết hiệu lực.
- **Kết quả job**: thêm `index_type`, `num_sub_vectors`, `previous_index_type` và thời gian build vào `output_values`.
- **Vì sao vẫn là worker**: cùng lý do DEV_PLAN đã nêu. Build PQ còn nặng hơn IVF_FLAT vì phải train thêm bảng mã và mã hóa mọi vector. Plugin job mặc định tắt cho tới khi người vận hành bật, nên đây cũng là công tắc triển khai.

### Giữ index bao phủ và train lại

`lance_optimize_indices` đã làm phần lớn việc. Thay đổi:

- **Thêm delta: không đổi.** Lance dùng lại model của segment gần nhất, gồm cả bảng mã PQ. Ngân sách tương đối `min(budget, 10%)` và `MAX_DELTAS` giữ nguyên.
- **Train lại áp dụng cho IVF_PQ.** `retrain_due` chấp nhận cả hai loại với cùng quy tắc tăng trưởng. `optimize(retrain = true)` build lại qua `build_with`, với số partition cho số dòng hiện tại và giữ `num_sub_vectors` cũ. Không dùng `OptimizeOptions::retrain()` của Lance, vì nó không tính lại số partition, đúng như code hiện tại đã ghi.
- **Giới hạn 2.048 partition giữ nguyên.** Quá khoảng 4,2M dòng, quy tắc không thể gấp đôi dưới trần 4.096, nên index không được train lại nữa. Với PQ, điều này cũng có nghĩa bảng mã không được train lại khi dữ liệu thay đổi phân bố. Ghi lại ở phần Rủi ro, không giải quyết trong thiết kế này.
- **Purge**: nhánh purge của `lance_cleanup_versions` (`jobs/purge.rs`) chạy `compact_files` rồi gọi thẳng `optimize_indices(&OptimizeOptions::retrain())`. Với IVF_PQ, Lance build segment mới giữ loại PQ 8 bit và số partition cũ (`build_fresh_vector_segment` → `fresh_vector_segment_params`) và train lại bảng mã, nên khi còn dưới 256 vector train được thì purge thất bại mãi. Thiết kế đổi bước này cho bảng vector: purge build lại qua `choose_params` trên số dòng còn lại và `build_with(replace = true)`. Dưới sàn 65.536 dòng thì purge chuyển bảng về IVF_FLAT; gặp lỗi "Not enough rows to train PQ" cũng vậy. Bảng không còn dòng nào thì bỏ index. Khi bảng lớn lại, detection chuyển về PQ theo chính sách. Với bảng chia shard (phase 4): một shard xuống dưới sàn thì cả bộ shard chuyển về IVF_FLAT qua đường chuyển đổi theo shard, không bao giờ chỉ một shard.
- **Compaction**: DEV_PLAN đã xác nhận Lance 10 giữ bitmap qua `compact_files` với IVF_FLAT. Phase 0 kiểm lại với IVF_PQ.

### Đường truy vấn và refine

Engine bật refine mỗi khi tìm qua index IVF_PQ. Đây là cách giữ điều 6 của hợp đồng.

- **Vì sao bắt buộc.**
  - API trả khoảng cách cho client.
  - `knn_combined` xếp chung kết quả qua index với khoảng cách thật của tail.
  - Chia trang xếp theo (khoảng cách, key), mà khoảng cách nén hay bằng nhau hơn.
  - Gateway Enterprise gộp top-k từng phần từ nhiều engine, mỗi engine có thể đọc một delta với bảng mã riêng.
  - Không refine thì cả bốn chỗ trên xếp chung các khoảng cách khác thang đo.
- **Refine không phụ thuộc `nprobes`.** Hiện `query::scanner` chỉ gọi `default_probes` khi `query.nprobes` là `None`; với `Some(n)` nó chỉ kiểm tra có tên index rồi đặt `Probes { min: n, max: n }`, không mở index. Mà `nprobes` luôn có giá trị ở `QueryVectors` chia trang (`paged_probes`), `QueryTextVectors` chia trang (`text_query.rs`), router Enterprise (`VectorQuery.nprobes`) và cờ `--nprobes` của CLI. Vì vậy `scanner` lấy `IndexProfile` ở cả hai nhánh: `nprobes` chỉ quyết định số partition dò, còn việc có refine hay không luôn theo profile.
- **Factor có trần.** `k` là số ứng viên engine đã lấy về:
  - `QueryVectors`: `topK + min(topK, 100)`.
  - `QueryTextVectors` (hybrid): `window + min(window, 100)` với `window = clamp(4 × topK, 100, 10.000)`, tức 200 tới 10.100.
  - Mỗi truy vấn đọc ngẫu nhiên `k × factor` vector gốc, với `factor = max(1, min(F, floor(C / k)))`. Đề xuất `F = 2` và `C = 20.000`, phase 0 chốt. `factor = 1` vẫn tính lại khoảng cách chính xác, chỉ không lấy thêm ứng viên.
  - Khi các kết quả bằng điểm kéo dài, cả hai đường tăng `k` tới `MAX_TIE_FETCH + 1 = 100.001`; khi đó `factor = 1` và refine đọc tới 100.001 vector (khoảng 154 MB với 384 chiều). Sau refine khoảng cách là thật nên bằng điểm chỉ còn ở vector trùng nhau, nhưng phase 0 vẫn đo trường hợp này.
- **Không dùng `refine(factor > 1)` của Lance.** Dưới prefilter, `ANNIvfSubIndexExec` dừng dò thêm partition khi đã có `query.k` dòng (`late_search` trong `io/exec/knn.rs`), không phải `k × refine_factor`, dù mỗi partition và bước sắp xếp đã lấy `k × refine_factor` (`ivf/v2.rs`, `scanner.rs`). Với filter chọn lọc, số ứng viên thực vì thế có thể chỉ còn `k`. Engine gọi `nearest(k × factor)` cùng `refine(1)`, rồi tự cắt lấy `k` kết quả đầu: số vector đọc vẫn là `k × factor`, nhưng Lance dò partition tới khi đủ `k × factor` ứng viên.
- **Profile của index**: mở rộng `default_probes` thành `IndexProfile { partitions, pq }`. `pq` đọc từ `index_details` trong manifest, không cần mở index; chỉ khi `index_details` trống mới mở index (`open_vector_index`). `partitions` vẫn lấy từ index đã mở chứ không từ `index_statistics`, và chỉ cần khi `nprobes` là `None`.
  - Cache theo UUID của segment (`Uuid → SegmentProfile { partitions, index_type }`), không theo (bảng, phiên bản). Một bảng bị xóa rồi tạo lại ở cùng vị trí đánh số phiên bản lại từ 1, như ghi chú của `LeaseKey` trong `maintenance.rs` đã nêu, nên key theo phiên bản có thể trả profile cũ. File dưới `_indices/<uuid>/` là write-once (`read_cache.rs::immutable`), nên profile của một UUID không bao giờ cũ.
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
- **Refine đi qua phần đọc file** (khoảng 1,14 GB trong ví dụ trên). Đây là đọc ngẫu nhiên theo row id, nên phase 0 đo tỉ lệ trúng cache và xem có nên đổi tỉ lệ 2:4:1 không.
- **Metrics mới**: `SeaweedFS_vector_refine_vectors_total` và `SeaweedFS_vector_index_queries_total{index_type}`. Chi phí byte của refine đã hiện trong `storage_read_bytes_total` và `storage_read_seconds`.

### Tương thích phiên bản

- **Engine mới, worker cũ**: không có bảng PQ nào, refine không bao giờ bật. An toàn.
- **Engine cũ, worker mới đã bật PQ**: engine cũ trả khoảng cách nén, xếp chung với khoảng cách thật của tail. Phải tránh, bằng một kiểm tra chứ không chỉ bằng thứ tự phát hành:
  - Không dựa được vào `ClusterNode.Version`: engine đăng ký `env!("CARGO_PKG_VERSION")` (`master_client.rs`), mà `seaweed-vector/Cargo.toml` cố định `0.1.0`.
  - Dùng capability, theo đúng mẫu gateway đã có cho metadata columns và text fields (`checkCapability` / `engineReports` trong `weed/s3api/s3vectors/metadata_keys.go`). Trước mỗi lần build hoặc chuyển đổi sang PQ, worker lấy các node `vector` của filer group từ master (`cluster_nodes` trong `cluster.rs`) và gọi gRPC health với `weed.vector.capability.ivf_pq`, timeout 3 giây mỗi engine.
  - Không có engine nào, hoặc có engine không báo `SERVING`: không build PQ. Bảng chưa có index thì build IVF_FLAT, bảng đã có index thì giữ nguyên. Job ghi tên các engine thiếu capability vào summary. Lần này không tính vào `pq_attempts`.
  - Còn hở: một engine cũ đăng ký sau lần kiểm tra (hạ cấp engine). Muốn hạ cấp engine thì phải đặt `index_type = flat` và chờ các bảng chuyển xong trước. Điều này được ghi vào mô tả trường `index_type`.
- **Nâng cấp cuốn chiếu `weed-worker`**: các trường mới của form đi kèm `descriptor_version: 2` (hiện là 1 trong `VectorIndexHandler::descriptor`). Admin chỉ giữ descriptor đang lưu khi nó có `DescriptorVersion` lớn hơn bản gửi tới (`config_store.go`), nên nếu giữ 1, một worker cũ đăng ký lại sẽ ghi đè và làm mất các trường mới trên Admin UI. Trong lúc nâng cấp, worker cũ có thể vẫn build IVF_FLAT cho bảng mà chính sách chọn PQ; detection trên worker mới sẽ chuyển đổi bảng đó sau.
- **Worker cũ còn sót, bảng đã PQ**: vẫn thêm delta được, vì Lance dùng lại bảng mã. `retrain_due` cũ trả `false` nên bảng không được train lại cho tới khi nâng cấp xong.
- **Rollback**: đặt lại `index_type = flat`, bước phát hiện sẽ chuyển từng bảng một tên về IVF_FLAT. Fragment gốc chưa từng bị đổi, nên không cần migration. Bảng chia shard không đi qua bước này; rollback của chúng là chuyển đổi theo shard của phase 4, và build PQ chia shard chỉ được bật khi đường đó đã có.

### Chịu lỗi

Bốn nguyên tắc giữ cho mọi lỗi kết thúc ở "chậm hơn" hoặc "thử lại", không bao giờ ở "sai":

1. **Vector gốc là nguồn dữ liệu chuẩn, index chỉ là bản dẫn xuất.** Không bước nào sửa fragment gốc. Mất index thì truy vấn chậm đi, dữ liệu không mất, và index luôn dựng lại được.
2. **Mỗi thay đổi index là một commit Lance nguyên tử.** Trước commit không ai thấy index mới; sau commit mọi request mới thấy nó. Engine không bao giờ đọc một index đang build dở.
3. **Tail luôn được quét chính xác**, nên recall không về 0 khi index cũ hoặc thiếu.
4. **Refine luôn trả khoảng cách thật** (điều 6 của hợp đồng). Lỗi về chất lượng chỉ làm giảm recall.

Lỗi ở worker:

| Tình huống | Hệ quả | Cơ chế |
| --- | --- | --- |
| Worker chết hoặc mất kết nối giữa lúc build | Bảng giữ index cũ | Chưa commit thì chưa có gì thay đổi. Lần detection sau đề xuất lại. |
| Build vượt timeout 3600 giây | Như trên | Admin hủy lần chạy. Job không đặt `retry_limit`, nên chờ detection sau. |
| File index build dở | Tốn chỗ tạm thời | `lance_cleanup_versions` chạy với `delete_unverified: false`, nên Lance chỉ xóa file không manifest nào tham chiếu khi file cũ hơn 7 ngày. |
| Hai job ghi `vector_idx` cùng lúc | Commit sau thất bại | `RetryableCommitConflict` (xem "Ai build, và khi nào"). |
| Build PQ thất bại lặp lại | Bảng hạ về IVF_FLAT | Xem bên dưới. |

Lỗi ở engine:

| Tình huống | Hệ quả | Cơ chế |
| --- | --- | --- |
| Volume server lỗi khi đọc vector gốc để refine | Request lỗi | `direct_read.rs` thử mọi vị trí của volume theo thứ tự (mặc định timeout 10 giây mỗi vị trí, `VOLUME_READ_TIMEOUT`), rồi tra lại vị trí và thử thêm một lượt. Hiện lỗi này thành `INTERNAL` (HTTP 500). Xem Câu hỏi mở. |
| Cleanup xóa phiên bản đang đọc | Trang sau dùng tiếp tới khi lease hết; request lẻ nhận lỗi "retry" | Page lease giữ phiên bản. Sau chuyển đổi, phiên bản cũ vẫn đọc được (mặc định giữ 168 giờ, ít nhất 5 phiên bản). |
| Engine khởi động lại | Vài truy vấn đầu chậm hơn | Không có trạng thái cần khôi phục; `IndexProfile` nạp lại từ file index. |
| Engine cũ gặp bảng PQ | Khoảng cách nén | Worker chỉ build PQ khi mọi engine đã đăng ký báo capability `ivf_pq`; mặc định `flat`. |

**Hạ về IVF_FLAT sau N lần build PQ thất bại.** Nếu không có bước này, một bảng mà build PQ luôn vượt timeout sẽ được đề xuất lại mãi, mỗi lần để lại một bộ file mồ côi.

- **Đếm lần thử, không đếm lần lỗi.** Worker bị giết khi timeout không kịp ghi gì, nên trước mỗi lần build PQ, job tăng `seaweedfs.vector_index.pq_attempts` trong config của bảng Lance (`update_config`, giống `seaweedfs.sort.text_fields_checked` của job sort) và ghi kèm thời điểm thử. Commit PQ thành công thì xóa khóa này.
- **Lỗi không do build không bị tính.** Khi job còn sống để thấy lỗi `RetryableCommitConflict`, hoặc job dừng vì bảng đã đúng loại, nó trả lại lần thử đã đếm.
- **Quyết định nằm trong `choose_params`.** Khi `pq_attempts ≥ pq_max_attempts` (mặc định 3), hàm trả `IndexParams::Flat`: bảng chưa có index thì build IVF_FLAT, bảng đã có IVF_FLAT thì giữ nguyên. Lý do ghi vào `output_values` và summary của job: "PQ build failed N times; kept IVF_FLAT".
- **Thử lại sau thời gian chờ.** Sau `pq_retry_after_days` (mặc định 7 ngày, bằng thời gian Lance giữ file mồ côi) kể từ lần thử cuối, bộ đếm hết hiệu lực và PQ được thử lại. Người vận hành nâng timeout hoặc đổi `pq_sub_vector_dim` cũng nên thử lại ngay, nên bộ đếm ghi kèm cấu hình của lần thử và bị bỏ qua khi cấu hình đổi.
- **Theo dõi**: số bảng đang bị hạ về IVF_FLAT hiện trong kết quả detection để admin thấy.

### API surface

Không cần tham số mới trong API S3 Vectors; API của AWS cũng không nêu tên thuật toán. Một mục có thể làm sau: chọn loại index riêng cho từng index, lưu trong metadata của cột vector lúc `CreateIndex` giống `distance_metric`. Đó sẽ là phần mở rộng riêng của SeaweedFS.

### Yêu cầu tương thích Enterprise

Các yêu cầu của DEV_PLAN giữ nguyên. Bên dưới là phần PQ chạm tới:

- **Mỗi engine tự refine trước khi trả top-k từng phần.** Gateway gộp theo khoảng cách, nên khoảng cách từ mọi engine phải cùng thang đo. Điều này càng quan trọng vì mỗi delta có bảng mã riêng.
- **Build chia shard** (`build_index_task`): mỗi shard train tâm cụm và bảng mã riêng trên fragment của nó (`build_filtered_vector_index` lấy mẫu train trong đúng `fragment_filter` của shard). Vì vậy sàn 65.536 dòng áp dụng cho từng shard: số shard của một build PQ là `min(số engine, floor(rows / 65.536))`; dưới 2 thì build không chia shard. Không shard nào được hạ riêng về IVF_FLAT, vì như vậy vi phạm điều 2 của hợp đồng. DEV_PLAN đã chấp nhận điều này cho tâm cụm (*"Each delta is probed on its own centroids"*). Với PQ, refine làm việc gộp vẫn đúng. Phần này thuộc phase 4.
- **`resident_bytes` nhỏ hơn khoảng 30 lần.** Cách tính W (`W_mem`, `W_scan`) và `--capacity-bytes` không đổi. Mỗi engine sẽ giữ được nhiều segment hơn.
- **Refine đọc fragment dữ liệu**, cùng cách worker đọc tail: trực tiếp từ filer và volume server. `prewarm_index_segments` chỉ làm nóng index; phase 4 đo xem có cần làm nóng cả vector gốc không.
- **Chuyển đổi thay UUID của segment**, nên là một placement epoch mới giống một lần gộp. Cơ chế make-before-break hiện có đã xử lý trường hợp này.

## Phases

### Phase 0 — Đo trước khi quyết định (small)

- Benchmark trên Lance thuần, không sửa code SeaweedFS. Dùng 1M × 384 cosine (cùng cấu hình với số đo của DEV_PLAN), 1M × 1024 L2 và một bộ dot product. Dữ liệu sinh quanh các tâm chung (`PERF_CLUSTERS`), vì IVF cần dữ liệu có cấu trúc.
- So sánh IVF_FLAT, IVF_PQ không refine, và IVF_PQ với refine factor 1, 2 và 4. Đo recall@10, độ trễ p50 và p99, RSS của engine, kích thước index, thời gian build và byte đọc mỗi truy vấn. Đo cả không filter và filter 10%.
- Xác nhận các hành vi của Lance mà thiết kế dựa vào:
  - Delta dùng lại bảng mã.
  - `compact_files` giữ bitmap với IVF_PQ.
  - `replace = true` thay index trong một lần commit.
  - Dòng đã xóa vẫn bị loại khi refine.
  - Chuyển đổi chạy đua với train lại: transaction commit sau nhận `RetryableCommitConflict`, bảng giữ đúng loại của transaction commit trước.
  - Hai `CreateIndex` khác tên thì không xung đột, và `removed_indices` bỏ theo UUID: đây là lý do chuyển đổi bảng chia shard phải giữ tên (phase 4).
- Exit: recall@10 ≥ 0,9 với factor mặc định; index ≤ 1/8 IVF_FLAT; build 1M × 1024 dưới 3600 giây. Chốt `F`, `C`, `pq_min_vector_mb` bằng số đo, và có câu trả lời bằng văn bản cho từng mục xác nhận.

### Phase 1 — Đường truy vấn của engine (small)

- `IndexProfile` thay cho đếm partition trong `default_probes`, cache theo UUID segment. Test: bảng bị xóa rồi tạo lại ở cùng vị trí với loại index khác không dùng profile cũ.
- Engine báo capability `weed.vector.capability.ivf_pq` qua gRPC health, cùng chỗ với `METADATA_COLUMNS_CAPABILITY` và `TEXT_FIELDS_CAPABILITY` (`metrics.rs`, `Metrics::set_connected`).
- Refine có trần trong `query::scanner` khi `profile.pq`, ở cả nhánh `nprobes = Some(n)` lẫn `None`, theo cách `nearest(k × factor)` + `refine(1)`.
- Test: `QueryVectors` chia trang, `QueryTextVectors` chia trang và truy vấn có `nprobes` tường minh trên bảng PQ đều trả khoảng cách bằng quét chính xác; filter 1% trên bảng PQ vẫn trả đủ `topK` với recall đạt gate.
- Metrics `refine_vectors_total` và `index_queries_total{index_type}`.
- `verify.rs` kiểm tra theo recall với PQ.
- Test trong `crates/core`:
  - Khoảng cách sau refine bằng khoảng cách quét chính xác của cùng dòng.
  - Xếp hạng đúng khi gộp với tail.
  - Các trang trên bảng PQ ghép lại đúng một top-K.
  - Xóa và upsert đúng với PQ.
- Exit: không đổi hành vi trên bảng IVF_FLAT, phát hành trước phase 2.

### Phase 2 — Job build trong worker (medium)

- `IndexParams`, `choose_params`, `build_with` nhận tham số.
- Form `lance_vector_index` có `index_type`, `pq_min_vector_mb`, `pq_sub_vector_dim`, `pq_max_attempts`, `pq_retry_after_days`, mặc định `flat`, và `descriptor_version: 2`.
- Kiểm tra capability `ivf_pq` của mọi engine trước khi build hoặc chuyển đổi sang PQ.
- Detection chuyển đổi hai chiều. `retrain_due` và `optimize(retrain)` cho IVF_PQ. Kết quả job có loại index.
- Unit test theo mẫu các job khác:
  - `choose_params` với số chiều 384, 100, 97, 388 và 1028, `pq_sub_vector_dim` ở sàn và trần, và bảng dưới 65.536 dòng.
  - Build PQ gặp "Not enough rows to train PQ" (bảng cosine nhiều vector 0) thì build IVF_FLAT.
  - Purge trên bảng PQ còn dưới 256 dòng sống chuyển bảng về IVF_FLAT thay vì thất bại.
  - `index_settings` đọc `num_sub_vectors` của IVF_PQ.
  - Chuyển FLAT ↔ PQ mà bitmap phạm vi bao phủ vẫn đủ.
  - Train lại PQ giữ `num_sub_vectors`.
  - Execution dừng khi bảng đã đúng loại, chuyển đổi khi khác loại, và dừng với lý do khi có nhiều tên.
  - Có một engine thiếu capability thì không build PQ, và không tính vào `pq_attempts`.
  - `pq_attempts`: tăng trước build, xóa khi thành công, trả lại khi xung đột; đạt `pq_max_attempts` thì `choose_params` trả `Flat`; hết `pq_retry_after_days` hoặc đổi cấu hình thì thử lại PQ.
- Exit: một cụm mới với `index_type = pq` tự build IVF_PQ cho bảng 100k vector. Các test bảng nhỏ vẫn chính xác.

### Phase 3 — Kiểm thử tích hợp, docs và gates (small)

- `test/s3vectors` chạy với worker `index_type = pq`, trên volume server Go và Rust. Suite hiệu năng thêm cấu hình PQ, giữ recall@10 ≥ 0,9.
- Kịch bản chuyển đổi: ghi và truy vấn liên tục trong lúc bảng chuyển FLAT sang PQ rồi về lại FLAT. Không request nào lỗi, không dòng mới nào bị thiếu, và token chia trang cấp trước lúc chuyển vẫn dùng được.
- README của `seaweed-vector` và `seaweed-worker`: cấu hình mới, thứ tự nâng cấp engine trước worker. Trang hiệu năng thêm cột IVF_PQ.
- CI: một leg `test/s3vectors` với PQ, gate theo recall.

### Phase 4 — Build PQ chia shard cho Enterprise (medium)

- `build_index_task` nhận `IndexParams`, mỗi shard train bảng mã riêng. `plan_index` chia shard sao cho mỗi shard có ít nhất 65.536 dòng khi build PQ.
- Chuyển đổi theo shard, cũng là đường rollback của bảng chia shard. Chỉ đổi loại index, giữ nguyên tên và phân chia fragment của từng shard:
  - Với mỗi tên shard `X`, build một segment loại mới phủ đúng các fragment mà `X` đang phủ ở phiên bản đọc, dưới chính tên `X`, bằng `execute_uncommitted`.
  - Commit một transaction `CreateIndex` duy nhất: `new_indices` là các segment mới, `removed_indices` là mọi segment cũ của các tên đó.
  - Vì `new_indices` chứa mọi tên shard, mọi lần thêm delta, gộp hay build khác dưới bất kỳ tên nào trong số đó, commit trước hay sau, đều gặp `RetryableCommitConflict`. Lance 10 không phát hiện xung đột giữa các tên khác nhau, nên đổi sang bộ tên mới (`-v<phiên bản mới>`) hoặc gộp về `vector_idx` sẽ để sót segment cũ; cách đó không dùng.
  - Khi chính transaction chuyển đổi gặp xung đột, nó không build lại: đọc phiên bản mới nhất, thêm vào `removed_indices` mọi segment dưới các tên đó mà nó chưa tạo, rồi commit lại, tối đa vài lần. Một delta mới phủ fragment nằm ngoài các segment vừa build, nên bỏ nó chỉ trả các fragment đó về tail; một segment vừa gộp phủ đúng các fragment cũ, nên bỏ nó là đúng.
  - Đổi cách chia shard (ví dụ gộp về một tên) không thuộc chuyển đổi loại index.
- Đo bốn engine trên 1M × 384 với PQ: độ trễ, recall sau khi gateway gộp, và thời gian làm nóng sau chuyển đổi.
- Mono s3vectors legs với PQ, volume server Go và Rust, single và distributed.
- Exit: chuyển FLAT ↔ PQ trên một bảng chia shard, truy vấn liên tục trong lúc chuyển, kèm một test thêm delta vào một tên shard trong lúc chuyển: transaction commit sau gặp xung đột, và sau cùng không còn segment loại cũ nào. Chưa đạt điều này thì không bật build PQ chia shard.

## Rủi ro

- **Refine đọc ngẫu nhiên trên volume server.** Khi cache trượt, độ trễ p99 tăng. Trần `C` giới hạn số vector đọc; phase 0 đo tỉ lệ trúng cache.
- **Bảng mã lệch theo dữ liệu.** Giữa hai lần train lại, dòng mới được mã hóa bằng bảng mã cũ. Quá khoảng 4,2M dòng thì không còn train lại (giới hạn 2.048 partition). Refine bù một phần recall; train lại theo số dòng đã train để dành cho sau.
- **Lệch phiên bản.** Engine cũ gặp bảng PQ sẽ trả khoảng cách nén. Worker kiểm tra capability trước khi build PQ; phần còn hở là hạ cấp engine sau khi bảng đã PQ (xem Tương thích phiên bản).
- **Thời gian build.** Train bảng mã và mã hóa mọi vector có thể vượt timeout 3600 giây với bảng lớn. Phase 0 đo; nếu cần, nâng timeout riêng cho PQ. Bảng nào vẫn thất bại thì tự hạ về IVF_FLAT (xem Chịu lỗi), nên không lặp mãi.
- **Dot product.** Lance không train trên phần dư với dot product, nên recall có thể thấp hơn L2 và cosine. Phase 0 có một bộ dữ liệu dot product.
- **Filter chọn lọc.** Đây là rủi ro của DEV_PLAN và còn nguyên với PQ. Prefilter có thể làm Lance dò thêm partition tới `maximum_nprobes`, và refine nhân thêm số vector gốc phải đọc. Vì engine xin `k × factor` ứng viên, Lance dò thêm nhiều partition hơn trước dưới filter; phase 0 đo độ trễ với filter 10% và 1%.

## Câu hỏi mở

- Ngưỡng mặc định của `auto`: 1024 MB có hợp lý không, hay nên tính theo phần cache index của engine?
- `F` và `C` có nên là tham số dòng lệnh của `weed-vector` không? Hiện engine không có cờ nào cho cache; nó tự chia một phần tư bộ nhớ theo tỉ lệ 2:4:1 (`CacheSizes::detect`).
- Khi nào cân nhắc đổi mặc định từ `flat` sang `auto`?
- **Lỗi đọc khi refine.** Refine đọc cùng fragment với quét tail và `return_data`, nên đây không phải loại lỗi mới, chỉ là thêm lần đọc. Tham khảo:
  - SeaweedFS #12917 thêm hedged read cho chunk trong `weed/util/http`: một vị trí im lặng quá 200 ms (header) hoặc 100 ms (body) thì hỏi thêm vị trí kế, tối đa hai lần, với ngân sách khoảng 10% số lần đọc. Client Rust `sw-client` mà engine dùng chưa có cơ chế này; nó thử từng vị trí với timeout 10 giây.
  - Qdrant đọc vector gốc để rescore và có `read_fan_out_delay_ms`: gửi thêm request tới replica khác khi request đầu chậm quá ngưỡng.
  - Milvus giữ replica trong bộ nhớ trên nhiều query node; proxy gặp lỗi thì cập nhật cache và gửi lại tới node khác.
  - Weaviate rescore PQ bằng vector gốc trên đĩa. Không engine nào trong số trên lặng lẽ trả kết quả chỉ chấm bằng mã PQ khi đọc vector gốc lỗi; Qdrant chỉ bỏ rescore khi request yêu cầu.
  - Hướng đề xuất: đưa hedged read vào `sw-client` (một PR riêng, có lợi cho mọi lần đọc của engine và worker); đổi lỗi đọc từ volume thành `UNAVAILABLE` (HTTP 503) để client retry có backoff; không trả kết quả chưa refine, và không quét chính xác dự phòng vì cách đó đọc cùng fragment, còn nhiều hơn.

## Out of scope

HNSW, IVF_SQ và IVF_RQ (Lance 10 đã có, để dành cho thiết kế sau), PQ 4-bit, chọn loại index riêng cho từng index qua API, và tham số recall hoặc refine cho từng request trong API S3 Vectors. Độ bền khi ghi (fsync) áp dụng cho mọi lần ghi Lance, không riêng PQ, và được bàn ở một PR khác. Giám sát recall khi đang chạy là nhiệm vụ của monitor ở admin; thiết kế này chỉ xuất các metric `index_queries_total{index_type}` và `refine_vectors_total` để admin dùng.
