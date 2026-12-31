# Pattern dùng chung

Những cách làm lặp lại ở nhiều module. Dùng lại chúng trước khi nghĩ ra cách mới.

Ở đây chỉ tóm tắt. Nguồn, test và mức tin cậy nằm ở mục được dẫn. Mục nào dẫn thẳng commit thì nguồn là commit đó.

## Ghi dữ liệu

### PAT-01: Đọc, sửa, ghi có điều kiện, thua thì đọc lại

Ghi kèm điều kiện "entry vẫn như lúc tôi đọc". Thua thì **đọc lại từ đầu**, không áp lại thay đổi lên bản cũ. Hàm sửa phải chạy lại được nhiều lần. Áp **thay đổi**, không ghi lại cả map đã đọc. Sửa mỗi metadata cũng vậy: hai lần sửa cùng lúc trên một version từng làm mất legal hold.

Dẫn: [S3T-01, S3T-02](modules/s3tables.md), [CAT-06](modules/iceberg-catalog.md), [VER-20](modules/s3-versioned-read.md).

### PAT-02: Ghi file trước, đổi con trỏ sau, dọn cuối cùng

Con trỏ trong catalog là nơi duy nhất quyết định ai thắng. File thừa thì vô hại và được dọn sau. File thiếu thì mất dữ liệu.

Dẫn: [CAT-01, CAT-19](modules/iceberg-catalog.md), [ICE-06](modules/iceberg-worker.md).

### PAT-03: Tạo mới bằng exclusive create, kèm đủ attribute trong một lần

"Kiểm tra rồi tạo" luôn có khe hở. Áp dụng cả cho thư mục cha.

Dẫn: [S3T-05](modules/s3tables.md).

### PAT-04: Chỉ xoá thứ của mình, và chứng minh được nó là của mình

Xoá theo tên là không đủ, vì tên có thể đã được dùng lại. Dùng token riêng của request, thời điểm tạo, hoặc so cả entry.

Kiểm tra xong rồi mới xoá là hai bước, nên vẫn có khe hở. Gửi điều kiện kèm lệnh xoá (`IF_ENTRY_EQUAL`), hoặc kiểm lại khi đã giữ khoá. Lifecycle từng xoá nhầm object vừa được ghi vì thiếu bước này: `4941dc6508` (#14713), test `TestLifecycleDelete_NoncurrentNullRewrittenBeforeDeleteSurvives` (đã chạy test).

Dẫn: [CAT-02](modules/iceberg-catalog.md), [S3T-08](modules/s3tables.md), [ICE-05](modules/iceberg-worker.md), [REG-21](fix-regressions.md).

### PAT-05: Hai đường dẫn, không có khoá chung: ghi dấu trước, đọc sau

Mỗi bên để lại dấu rồi mới nhìn sang bên kia. Tệ nhất là cả hai cùng lùi lại, không bao giờ cả hai cùng thành công. Dấu phải được gỡ khi thất bại.

Dẫn: [S3T-06, S3T-07](modules/s3tables.md).

## Danh tính của một thứ

### PAT-06: Cùng tên chưa phải cùng một thứ

Từ yếu tới mạnh: tên, số version, UUID, version token, thời điểm tạo, toàn bộ attribute. Chọn mức đủ mạnh cho rủi ro. Mỗi mức yếu hơn đều đã có bug đi lọt.

Dẫn: [ICE-01, ICE-04, ICE-05](modules/iceberg-worker.md), [S3T-03](modules/s3tables.md).

### PAT-07: Hỏi nguồn nói thẳng, đừng suy ra

Record đã ghi version, vị trí, kiểu cột và UUID. Suy các giá trị đó từ tên file, đường dẫn hoặc kiểu Parquet chỉ đúng cho tới khi có một writer khác.

Dẫn: [ICE-02, ICE-15, ICE-16, ICE-23](modules/iceberg-worker.md).

## Khi không chắc

### PAT-08: Ba kết quả, không phải hai

Thành công, thất bại, và **không biết**. Mất câu trả lời là "không biết": giữ dữ liệu, đọc lại để xác định, không báo client làm lại nếu thay đổi có thể đã vào.

Dẫn: [ICE-06](modules/iceberg-worker.md), [CAT-03, CAT-04](modules/iceberg-catalog.md).

### PAT-09: Thiếu, rỗng, không đọc được là ba chuyện khác nhau

Chỉ "chắc chắn không có" mới được xử lý như không có. Không đọc được thì báo lỗi.

Dẫn: [CAT-07](modules/iceberg-catalog.md), [CAT-23](modules/iceberg-catalog.md), [ICE-21](modules/iceberg-worker.md), [S3T-18](modules/s3tables.md), [REG-20](fix-regressions.md).

### PAT-10: Nghiêng về phía giữ dữ liệu và từ chối quyền

Không chắc file có được dùng không thì giữ. Không chắc bound đúng không thì bỏ trống. Không chắc policy nghĩa là gì thì không cấp quyền. Nhưng siết quyền phải tính tới cụm nhiều máy: xem [REG-08](fix-regressions.md).

Trường loại trừ (`NotResource`, `NotPrincipal`) hỏng theo chiều ngược: mẫu không khớp ai thì không loại trừ ai, nên `Allow` thành cấp cho tất cả. Vì vậy `Allow` có biến không giải được trong trường loại trừ thì không cấp gì, còn `Deny` vẫn áp dụng. Nguồn: `2535e0d2b2` (#14412) cho `NotResource`, test `TestNotResourceAllowWithUnresolvedVariable` (đã chạy test). PR 83 của fork (chưa merge) làm vậy cho `NotPrincipal` ở `weed/iam/policy`. S3 policy engine chưa làm cho `NotPrincipal`, nhưng bucket policy có trường này bị từ chối khi lưu.

Dẫn: [ICE-09, ICE-17](modules/iceberg-worker.md), [S3T-16](modules/s3tables.md).

### PAT-11: Lỗi của một mục không lan sang mục khác

Bỏ qua mục hỏng, làm tiếp các mục còn lại, và **vẫn báo** mục hỏng ở nơi người vận hành nhìn thấy. Bỏ qua mà không báo là che giấu lỗi.

Dẫn: [ICE-20, ICE-32](modules/iceberg-worker.md).

## Vận hành

### PAT-12: Tính năng mới không đổi gì cho tới khi được bật

Cài đặt mới mặc định giữ hành vi cũ, và chỉ được phép đi theo hướng an toàn. Ví dụ, header xin thời hạn phiên chỉ có thể **rút ngắn** thời hạn (`442e0a24c6`, #13138).

Dẫn: [ICE-31](modules/iceberg-worker.md).

### PAT-13: Bản mới và bản cũ chạy cùng lúc

Bản mới phải hỏi bên kia có hỗ trợ không, và coi "không trả lời" là "không hỗ trợ". Câu trả lời cho cả nhóm phải là "mọi máy đều hỗ trợ", vì một địa chỉ có thể đứng trước nhiều filer. Bên cũ không hiểu dấu mới thì bên giữ dữ liệu phải là bên từ chối.

Dẫn: [S3T-25, S3T-26](modules/s3tables.md), [ICE-29, ICE-31](modules/iceberg-worker.md), và `320450f7a1` (#14534) của mount.

### PAT-14: Cache chỉ được dùng khi chứng minh được là đúng

Khoá cache tìm ứng viên, còn so nội dung hoặc so phiên bản mới quyết định dùng. Cache sống qua nâng cấp thì khoá phải chứa phiên bản của luật tính.

Dẫn: [CAT-09](modules/iceberg-catalog.md), [ICE-29](modules/iceberg-worker.md).

### PAT-15: Kiểm tra xoá trên filer bằng câu trả lời, không chỉ bằng lỗi mạng

`DeleteEntry` trả lỗi trong `resp.Error`, không phải lúc nào cũng là lỗi gRPC. Dùng `filer_pb.DoRemove`. Nếu lần xoá có **điều kiện**, đừng dùng `DoRemoveRequest`: nó coi "không tìm thấy" trong lỗi điều kiện là đã xoá xong.

Nguồn: Chris Lu, `9e06e1d0f9` (#11003); `a94edebf00` (#12276). Test: `TestDeleteDirectoryIfMatchesReportsAVanishedEntry`, `TestDeleteDirectoryIfMatchesReportsResponseError`. Mức tin cậy: đã chạy test.

### PAT-16: Hỏi "có phải không tìm thấy" bằng `filer_pb.IsLookupMiss`

Filer trả `ErrNotFound` thô qua gRPC, nên phía gọi nhận mã `Unknown` kèm một dòng chữ, không phải `NotFound`. So với `codes.NotFound` hoặc `errors.Is` trên lỗi gRPC thô thì không bao giờ khớp, và "không có" bị coi là "đọc lỗi". Dùng `filer_pb.IsLookupMiss`, hoặc gọi qua `filer_pb.LookupEntry`.

Filer giả trong test phải trả đúng thứ filer thật trả. Filer giả trả `NotFound` làm test xanh trong khi code hỏng trên cụm thật.

Ví dụ còn trên master: `isNotFoundPolicyStoreError` của kho policy IAM, nên policy còn ở tên file cũ không đọc được. Đang sửa ở omninguyen/seaweedfs#82, chưa merge.

Nguồn: `1939a6fa82` (#14107) thêm hàm này; đối chiếu `LookupDirectoryEntry` của filer và một filer thật. Mức tin cậy: đã đọc code, không có test riêng cho hàm này.

### PAT-17: Nhiều bước thì gộp vào một transaction, hỏng nửa chừng thì trả lỗi

Gộp các bước vào một transaction ở filer chủ của key, để không ai đọc thấy trạng thái ở giữa. Transaction này **không tự lùi lại** khi hỏng, nên phải xem hỏng ở bước nào. Chưa xoá gì thì được đi đường dự phòng. Bước xoá đã xong mà bước sau hỏng thì **trả lỗi**, không chạy lại từ đầu: lần xoá thứ hai có thể xoá object mà người khác vừa ghi vào. Mất câu trả lời của transaction cũng vậy, không gửi lại riêng bước xoá tới filer đó.

Nguồn: Yip Leo, `f5bb8f4657` (#14779), xoá object trong bucket suspended. Hai commit sau của PR này sửa đúng hai trường hợp trên. Test: `TestSuspendedDeleteCommitsOnTheWriteOwner`, `TestSuspendedDeleteIsNotRepeatedOnTheWriteOwner`, `TestSuspendedDeleteFailsOnceTheNullVersionIsGone`. Mức tin cậy: đã chạy test.

### PAT-18: Đọc một lần, rồi mang điều đã đọc làm điều kiện ghi

Bớt một lần hỏi filer là an toàn khi thứ đã đọc được gửi kèm lần ghi làm điều kiện. Có người chen vào thì lần ghi bị từ chối, và lúc đó mới phải đọc lại. Đọc hai lần không an toàn hơn: khe hở vẫn còn, chỉ hẹp đi.

Với đường đọc: trả về đúng entry đã dùng để xét điều kiện, không đọc lại ([VER-05](modules/s3-versioned-read.md)).

Nguồn: Yip Leo, `3edf379871` (#14777), PUT có versioning; `e346cdf8d9` (#14776), xin khoá ghi một lần thay vì xin rồi gia hạn. Test: `TestVersionedRoutedPutLooksUpTheVersionsOnce`, `TestNewShortLivedLockAsksOnceForItsDuration`. Mức tin cậy: đã chạy test.

### PAT-19: Cùng một request tới hai lần cùng lúc thì cả hai phải có câu trả lời đúng

Client hết kiên nhẫn sẽ gửi lại trong khi request đầu còn chạy. Request thứ hai hỏi A (chưa có), rồi hỏi B (vừa bị dọn), và kết luận sai là "không tồn tại". Hỏi hai nơi mà cả hai đều không có, trong khi bên kia ghi A rồi mới dọn B, thì phải **hỏi lại A một lần nữa**.

Nguồn: Yip Leo, `5f845d31a8` (#14803), `CompleteMultipartUpload` gửi hai lần từng trả `NoSuchUpload` cho một upload đã xong. Test: `TestCompleteMultipartUploadSentTwiceAtOnce`. Mức tin cậy: đã chạy test.

### PAT-20: Hàng đợi chặn theo byte, và biết ai phải chờ khi nó đầy

Đếm theo số mục thì các mục nhỏ làm đầy hàng đợi từ rất sớm. Log metadata của filer đóng một cửa sổ mỗi phút và hàng đợi chỉ chứa 16 cửa sổ. Cụm hết chỗ ghi khoảng 15 phút thì mọi thao tác create, rename, delete đều phải chờ, nên không xoá được file để lấy lại chỗ.

Khi đặt giới hạn, hỏi: thứ thật sự tốn là gì (RAM, số request), và lúc đầy thì việc nào vẫn phải chạy được.

Nguồn: Yip Leo, `9c96bd9d24` (#14809). Test: `TestStalledFlushKeepsTakingSmallWindows`. Mức tin cậy: đã chạy test.

### PAT-21: Mất câu trả lời thì xem cái gì đang được lưu, đừng ghi lại ngay

Gửi lần ghi tới filer A, không có câu trả lời, rồi gửi lại tới filer B là không an toàn. A có thể đã lưu xong, và client đã ghi đè bằng bản mới hơn trong lúc đó. Lần gửi lại khi ấy đưa bản cũ trở về và xoá chunk của cả hai.

- Có thể xác định được thứ đang lưu có phải của mình không: đọc rồi quyết định, như `PutObject`.
- Không xác định được: trả lỗi để client thử lại, như `CompleteMultipartUpload` và `CopyObject`.
- Không xoá chunk đã upload, trừ khi filer từ chối rõ ràng hoặc request chưa từng được gửi. Entry đã lưu có thể đang trỏ tới chính các chunk đó.

Nguồn: Yip Leo, `e75fc31bf5` (#14827); Chris Lu, `2a1e6d5930` (#14961), áp cùng ý cho rename. Test: `TestPutToFilerLostAnswerOffTheRing`, `TestWriteMultipartObjectLostAnswerOffTheRing`. Mức tin cậy: đã chạy test. Phần rename: đã đọc code.

### PAT-22: Treo không phải là lỗi, nên failover theo lỗi không chạy

Filer treo vẫn giữ kết nối và không từ chối gì. Vòng chuyển filer chỉ dựa vào lỗi thì đứng chờ keepalive của gRPC, tới 80 giây. Gateway giờ ping filer khi một lời gọi chờ quá 1 giây, và bỏ lời gọi khi ping cũng không có câu trả lời.

- Hỏi bằng ping, không đặt hạn chờ cho lời gọi: một listing lớn trên filer khoẻ có thể lâu một cách chính đáng.
- Chỉ bỏ dở những lời gọi không thay đổi gì. Lần ghi phải được chờ tới cùng, vì lý do ở PAT-21.

Nguồn: Yip Leo, `e9a16cbc6c` (#14835), `weed/s3api/s3api_filer_silence.go`. Test: `TestSilentFilerIsLeftForTheNext`, `TestSilentFilerKeepsAChange`. Mức tin cậy: đã chạy test.

### PAT-23: Mọi bên ghi lên volume server phải theo cài đặt mã hoá của filer

`-encryptVolumeData` là cài đặt của một filer, và volume server không biết tới nó. Bên ghi tự mã hoá, và khoá nằm trong `FileChunk.CipherKey` của entry. Bên đọc chỉ nhìn khoá của từng chunk, nên file ghi thiếu mã hoá vẫn đọc được bình thường và không ai biết.

- Tiến trình ngoài filer hỏi `GetFilerConfiguration` và truyền `Cipher` xuống. Hỏi không được thì dừng hoặc thử lại. Mẫu: `weed/mq/logstore/log_to_parquet.go`, `weed/mq/broker/broker_write.go`.
- Hỏi trước mỗi lần ghi, hoặc giữ câu trả lời thì phải biết lúc nào nó cũ. MQ broker bỏ câu trả lời khi filer rời hoặc vào lại cụm. S3 gateway và filer sink đọc một lần, nên phải khởi động lại sau khi đổi cờ.
- Chép chunk đã mã hoá thì chuyển nguyên byte cùng khoá, không mã hoá thêm.
- Manifest chứa khoá của các chunk bên trong, nên cũng là dữ liệu phải mã hoá.
- Chỗ nhận khoá mà không cần khoá thì xoá khoá trước: `filer_pb.ScrubCipherKeys` cho log, `ScrubEventCipherKeys` cho webhook.

Nguồn: Chris Lu, #12487, `7332f2fe8a` (#14563), `9d8d5782ee` (#14565), #12085, #13014; whitebear009, `e0f848dd24` (#14660). Test: `TestCompactionFollowsTheFilersCipher`, `TestCompactionNeedsTheFilersConfiguration`, `TestFlushFollowsTheFilersCipher`, `TestFilerCipherIsReadAgainWhenTheFilerRejoins`, `TestReplicateChunksFollowsTheTargetsEncryption`, `TestChunkViewStringOmitsCipherKey`, `TestQueueSendsNoCipherKeys`. Mức tin cậy: đã chạy test.

### PAT-24: Thử lại thì mỗi lần phải gửi lại đủ dữ liệu

`io.Reader` chỉ đọc được một lần. Hàm nhận reader rồi thử lại nhiều lần thì lần thứ hai gửi 0 byte. Volume server nhận 0 byte vẫn trả lời thành công, và manifest 0 byte vẫn là manifest hợp lệ không có chunk nào, nên không bước nào báo lỗi.

- Đọc hết vào bộ nhớ **trước** vòng thử lại, hoặc dùng `util.BytesReader`, hoặc tua lại bằng `Seek` và dừng nếu không tua được. Mount tua lại (`weed/mount/dirty_pages_chunked.go`, #12465). Ghi chunk trên filer dùng `BytesReader` (`dataToChunkWithSSE`).
- Mở nguồn bên trong vòng thử lại cũng được, như `syncFileToRemote` trong `weed/shell/command_remote_copy_local.go`.
- Test phải cho lần đầu thất bại, rồi so **thứ được lưu**, không chỉ so mã trả về.

Nguồn: PR 105 ở fork, đã merge trên upstream là `21a9d80e08` (#15009), sửa `saveAsChunk`. Test trên nhánh đó: `TestManifestIsWholeAfterAFailedUpload`. Mức tin cậy: đã chạy test.

### PAT-25: Thư mục rỗng còn hiện trong S3 cho tới khi được dọn

- **Hiện tượng:** xoá object cuối cùng dưới một prefix để lại thư mục trên filer. `EmptyFolderCleaner` dọn sau `s3.empty_folder_cleanup_delay` trong `filer.toml` (mặc định `2m`), và 30 giây mới xét một lần. Trong thời gian đó, liệt kê với `delimiter=/` trên bucket không bật versioning vẫn trả thư mục đó. Spark coi là đường dẫn đang tồn tại: ghi thêm có `partitionBy` báo lỗi, ghi lại bảng vừa xoá báo lỗi, còn `mode("ignore")` không ghi gì mà vẫn báo thành công.
- **Không chỉ do `mkdir`:** ba trường hợp trên chỉ dùng S3 API. `mkdir` và filer UI là một nguồn khác của thư mục rỗng.
- **Quyết định (31-12-2026):** không sửa code, xem là hạn chế của hệ thống và tránh bằng vận hành. Bản sửa thử ở PR 81 trên fork (`717c9aceec`) hỏi filer về từng thư mục trong trang: trang 1.000 thư mục từ 3,5 ms lên 29 ms, và từ 2,9 ms lên 73 ms khi file nằm sâu ba tầng. Nó cũng đổi một lựa chọn đã ghi trong `test/s3/listing_study/expected_failures.txt`.
- **Cách tránh, đã chạy ở `9c0e4cf644` với Spark 3.5.7, delay mặc định:**

  | Cách | Ghi thêm liên tiếp | Xoá rồi ghi `error` hoặc `ignore` | Xoá rồi ghi `overwrite` hoặc `append` |
  | --- | --- | --- | --- |
  | Mặc định (committer v1) | lỗi | lỗi | lỗi |
  | Committer v2, magic hoặc directory | được | lỗi | được |
  | Bucket bật versioning | được | được | được |
  | Xoá thư mục qua filer (`DELETE ...?recursive=true`) trước khi ghi, thử với v2 và magic | không liên quan | được | chưa thử |

  Ghi thêm liên tục 200 giây, qua mốc bộ dọn bắt đầu chạy: v2 150 lần, magic 143 lần, versioning 102 lần, không mất dòng nào. Versioning giữ lại bản cũ của file tạm (gấp đôi dung lượng dữ liệu sống trong phép thử này). Committer v2 không nguyên tử: job hỏng giữa chừng có thể để lại một phần dữ liệu.
- **Đừng giảm `s3.empty_folder_cleanup_delay`:** mặc định từng là 5 giây và làm hỏng việc ghi của Spark (#8963), nên #8970 tăng lên 2 phút. Chú thích trong `filer.toml` cũng khuyên tăng khi dùng Spark.
- **Nguồn:** mô tả và số đo của PR 81, `weed/filer/empty_folder_cleanup/empty_folder_cleaner.go` và `weed/command/scaffold/filer.toml` ở `9c0e4cf644`. Mức tin cậy: hiện tượng đã chạy với Spark 3.5.7.
