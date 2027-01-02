# Pattern dùng chung

Những cách làm lặp lại ở nhiều module. Dùng lại chúng trước khi nghĩ ra cách mới.

Ở đây chỉ tóm tắt. Nguồn, test và mức tin cậy nằm ở mục được dẫn. Mục nào dẫn thẳng commit thì nguồn là commit đó.

## Ghi dữ liệu

### PAT-01: Đọc, sửa, ghi có điều kiện, thua thì đọc lại

Ghi kèm điều kiện "entry vẫn như lúc tôi đọc". Thua thì **đọc lại từ đầu**, không áp lại thay đổi lên bản cũ. Hàm sửa phải chạy lại được nhiều lần. Áp **thay đổi**, không ghi lại cả map đã đọc. Sửa mỗi metadata cũng vậy: hai lần sửa cùng lúc trên một version từng làm mất legal hold.

Điều kiện phải phủ **cả entry**, không chỉ phần đã đọc: so những attribute đã có thì sót thứ vừa được thêm vào (`795142917`, #15569). Dùng `filer_pb.MutateEntry` cho entry bất kỳ, `filer.UpdateInsideFiler` cho file cấu hình lưu trong filer. Trước đợt này, tag, CORS và mã hoá của bucket đè nhau (`2fd090f18`, #15323), và thay đổi IAM qua hai server cũng vậy (`a1a425fcd`, #15369). Công cụ quản trị cũng phải theo: `s3.policy.attach` từng bật lại một user vừa bị tắt vì nó gửi lại nguyên bản đã đọc (`7328e39fa`, #15528). Test: `TestBucketSettingsChangedAtTheSameTime`, `TestChangesOfAnotherServerAreKept`, `TestUpdateInsideFilerKeepsOtherChanges`, `TestAdminChangesOneBucketSettingOnly` (đã chạy test).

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

Trường loại trừ (`NotResource`, `NotPrincipal`) hỏng theo chiều ngược: mẫu không khớp ai thì không loại trừ ai, nên `Allow` thành cấp cho tất cả. Vì vậy `Allow` có biến không giải được trong trường loại trừ thì không cấp gì, còn `Deny` vẫn áp dụng. Nguồn: `2535e0d2b2` (#14412) cho `NotResource`, test `TestNotResourceAllowWithUnresolvedVariable` (đã chạy test). Cả hai engine làm vậy cho `NotPrincipal` và `NotAction` từ `f1e616b71` (#15282) và `c82b844b8` (#15559), test `TestNotActionAndNotPrincipal`, `TestNotPrincipalVariableWithoutValue` (đã chạy test).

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

Câu trả lời kiểu "đã nhận đủ mọi thay đổi tới thời điểm X" cũng là cache, và nó chỉ đúng khi **nhóm máy không đổi**. Một filer quay lại có thể mang thay đổi cũ hơn X, nên phải bỏ câu trả lời đã giữ khi có filer vào lại (`1a7719be8`, #15012). Chiều ngược lại cũng vậy: filer cuối cùng rời đi không có nghĩa là không còn gì của nó để phát, nên filer còn lại vẫn phát log gộp trong một giờ (`578418113`, #15049). Test: `TestSubscribeLoop_AggregatedLaggingClientWaitsForAPeerThatJoins`, `TestSubscribeMetadataAfterTheLastPeerLeft` (đã chạy test).

Hai lỗi của cache role và policy, cùng ở `weed/iam/util`:

- **Thư viện trả cả mục đã hết hạn.** `Get` của ccache v2 không tự loại mục quá hạn, người gọi phải hỏi `Expired()`. Không hỏi thì thời hạn cài đặt không có tác dụng và policy cũ dùng mãi. Nguồn: PR 107 ở fork, và `fbeddf5b9` (#15340) trên upstream.
- **Lần đọc bắt đầu trước một thay đổi thì không được đưa vào cache.** Nó xong sau khi cache đã bị xoá, và đặt bản cũ trở lại. Đếm số thay đổi, và chỉ lưu khi số đó chưa đổi từ lúc bắt đầu đọc. Nguồn: `f2b849b5b` (#15620).

Test: `TestCachedStoreReadsExpiredItemsAgain`, `TestCachedStoreKeepsNoReadFromBeforeAChange` (đã chạy test).

Dẫn: [CAT-09](modules/iceberg-catalog.md), [ICE-29](modules/iceberg-worker.md).

### PAT-15: Kiểm tra xoá trên filer bằng câu trả lời, không chỉ bằng lỗi mạng

`DeleteEntry` trả lỗi trong `resp.Error`, không phải lúc nào cũng là lỗi gRPC. Dùng `filer_pb.DoRemove`. Nếu lần xoá có **điều kiện**, đừng dùng `DoRemoveRequest`: nó coi "không tìm thấy" trong lỗi điều kiện là đã xoá xong.

Nguồn: Chris Lu, `9e06e1d0f9` (#11003); `a94edebf00` (#12276). Test: `TestDeleteDirectoryIfMatchesReportsAVanishedEntry`, `TestDeleteDirectoryIfMatchesReportsResponseError`. Mức tin cậy: đã chạy test.

### PAT-16: Hỏi "có phải không tìm thấy" bằng `filer_pb.IsLookupMiss`

Filer trả `ErrNotFound` thô qua gRPC, nên phía gọi nhận mã `Unknown` kèm một dòng chữ, không phải `NotFound`. So với `codes.NotFound` hoặc `errors.Is` trên lỗi gRPC thô thì không bao giờ khớp, và "không có" bị coi là "đọc lỗi". Dùng `filer_pb.IsLookupMiss`, hoặc gọi qua `filer_pb.LookupEntry`.

Filer giả trong test phải trả đúng thứ filer thật trả. Filer giả trả `NotFound` làm test xanh trong khi code hỏng trên cụm thật.

Ví dụ còn trên master: `isNotFoundPolicyStoreError` của kho policy IAM, nên policy còn ở tên file cũ không đọc được. Từng có omninguyen/seaweedfs#82, đã đóng ngày 29/12/2026 và chưa đưa lên upstream.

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

**Volume server treo** cũng vậy: bên đọc từng chờ 30 giây để có phần đầu của câu trả lời, và chờ không giới hạn khi nó dừng giữa chunk. Nay sau 200 ms không có gì thì hỏi thêm bản sao kế tiếp, lấy bên trả lời trước, và hỏi máy im lặng sau cùng trong một thời gian. Số lần hỏi thêm có ngân sách chung, để cụm đang quá tải không bị nhân đôi số request. Việc này phải làm ở **mọi** đường đọc chunk, xem [REG-29](fix-regressions.md).

Nguồn: Yip Leo, `e9a16cbc6c` (#14835), `weed/s3api/s3api_filer_silence.go`; `df686b43b` (#15057), `weed/util/http/chunk_stream_hedge.go`. Test: `TestSilentFilerIsLeftForTheNext`, `TestSilentFilerKeepsAChange`, `TestReadOfAFileWhileAVolumeServerHangs`, `TestStreamChunkPassesALocationThatDoesNotAnswer`. Mức tin cậy: đã chạy test.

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
- **Đừng giảm `s3.empty_folder_cleanup_delay`:** mặc định từng là 5 giây và làm hỏng việc ghi của Spark (#8963), nên #8970 tăng lên 2 phút. Chú thích trong `filer.toml` cũng khuyên tăng khi dùng Spark. Chủ repo khuyên đặt trên 5 phút (31-12-2026); con số này chưa được đo.
- **Tăng delay không né được hiện tượng ở mục này:** nó giữ thư mục tạm của Spark khỏi bị dọn khi job còn chạy, nhưng cũng làm thư mục rỗng hiện lâu hơn, nên ghi thêm bằng committer v1 thất bại trong thời gian dài hơn. Tăng delay thì dùng kèm magic committer. Nguồn: đọc code của bộ dọn, chưa chạy riêng.
- **Knowledge graph:** cờ bug của `s3api_object_handlers_list.go` đã được bỏ ngày 31-12-2026 theo quyết định của chủ repo, chỉ còn là một lưu ý của node.
- **Nguồn:** mô tả và số đo của PR 81, `weed/filer/empty_folder_cleanup/empty_folder_cleaner.go` và `weed/command/scaffold/filer.toml` ở `9c0e4cf644`. Mức tin cậy: hiện tượng đã chạy với Spark 3.5.7.

### PAT-26: Dữ liệu chỉ được tin khi cả câu trả lời đã kết thúc đúng

Volume server gửi chunk trước, tính checksum sau, và cắt kết nối trước 4 MB cuối nếu checksum sai. Vì vậy phần đã nhận từ một câu trả lời bị cắt **có thể là dữ liệu hỏng**. Nối phần đó với phần còn lại lấy từ bản sao khác cho ra file đủ độ dài, mã 200, nhưng sai nội dung.

- Cần cả chunk (manifest, log metadata, chunk đem gộp): chỉ giữ câu trả lời đã kết thúc đúng, bỏ hết phần đã nhận từ bên bị cắt.
- Phải chuyển tiếp ngay cho client: giữ checksum của phần đã chuyển. Hỏi bản sao kế tiếp **cả** chunk, và chỉ đi tiếp khi phần đầu của nó giống hệt. Không có bản sao nào khớp thì cắt câu trả lời, không đoán.
- Chunk ngắn hơn kích thước ghi trong entry là lỗi, không phải hết file.
- Danh sách vị trí rỗng là lỗi, không phải nội dung rỗng.

Nguồn: Chris Lu, `2b9755260` (#15089); MapleWhiteZZZ, `68dc47a52` (#15085); Yip Leo, `74544877f` (#15122). Test: `TestFetchWholeChunkDropsWhatADamagedReplicaSent`, `TestChunkStreamReaderDropsWhatADamagedReplicaSent`, `TestStreamChunkDoesNotGoOnBehindDamagedData`, `TestLogReadersFailOnAChunkThatEndsEarly`, `TestFetchWholeChunkWithoutLocationsFails`. Mức tin cậy: đã chạy test.

### PAT-27: Lần ghi báo lỗi vẫn có thể đã có tác dụng

Store không có transaction (Redis, Cassandra, etcd) ghi từng bước. Redis lưu entry rồi mới thêm nó vào danh sách của thư mục, nên lỗi ở bước hai trả về "thất bại" trong khi entry đã được lưu. Thao tác nhiều bước hỏng giữa chừng thì phải làm đủ ba việc:

1. **Xem store đang giữ gì**, không suy từ lỗi nhận được. Không ghi lại lần nữa: filer khác có thể đã ghi thứ mới hơn vào đúng tên đó.
2. **Kết thúc phần đang dở**, để file không nằm dưới hai tên cùng dùng chung chunk. Xoá một tên khi đó là mất dữ liệu của tên kia. Tên cũ chỉ được gỡ khi tên mới đã lưu và đã hiện trong danh sách.
3. **Báo đúng phần đã đổi** cho mount, `filer.sync` và `filer.backup`. Rename bị cắt ngang từng không báo gì, nên các bên đó giữ mọi file đã chuyển ở chỗ cũ.

Client bỏ đi cũng là một cách bị cắt ngang. Rename thư mục trên store không có transaction, một khi đã ghi, thì chạy tới hết. Chưa ghi gì, hoặc có transaction bao cả thao tác, thì lùi lại như trước.

Nguồn: Yip Leo, `a07ad1354` (#14909); MapleWhiteZZZ, `8ccf7932b` (#14972). Test: `TestRenameThatTheStoreFailsTellsFollowersWhatMoved`, `TestFailedRenameKeepsTheOldNameUntilTheNewOneIsListed`, `TestFailedRenameLeavesWhatTookTheOldName`, `TestStreamRenameEndsWithoutItsClient`. Mức tin cậy: đã chạy test. Cùng họ với PAT-08, PAT-17 và PAT-21.

### PAT-28: Lần xoá phải để lại dấu cho tới khi không ai còn mang thay đổi cũ hơn

Ghi đè để lại entry có thời điểm, nên thay đổi cũ tới sau bị nhận ra. Xoá thì không để lại gì. Filer có store riêng đọc log của nhiều filer song song, nên lệnh tạo **cũ hơn** của filer A có thể tới sau lệnh xoá của filer B và làm file sống lại.

- Giữ thời điểm của lần xoá trong RAM cho tới khi mọi filer khác đã gửi hết phần cũ hơn, và có giới hạn số mục.
- Lưu vị trí đã đọc **sau mỗi thay đổi**. Lưu mỗi phút một lần thì sau khi sập, các thay đổi trong phút đó được áp lại, kể cả lệnh tạo của một file đã xoá.
- Giữ một dấu cho mỗi đường dẫn là chưa đủ: lần xoá mới hơn của một filer từng đè mất lần xoá cũ của filer khác, và kết quả tuỳ vào bên nào tới trước.

Nguồn: Chris Lu, `ce0c53d88` (#14957), `weed/filer/meta_replay_deletes.go`. Test: `TestReplayOfChangeOlderThanPeersDelete`, `TestReplayOfMoveOlderThanAnotherPeersDelete`, `TestBusyPeerOffsetSavedAfterEachMessage`, `TestReplayedDeletesAreBounded`. Mức tin cậy: đã chạy test.

### PAT-29: Policy gửi lên thì đọc chặt, policy đã lưu thì đọc như cũ

Go bỏ qua trường lạ khi đọc JSON, và khi một trường xuất hiện hai lần thì chỉ giữ lần sau. Với policy, cả hai đều làm **mất giới hạn**: viết nhầm `Condition` thành `Conditions` biến bucket chỉ mở cho mạng nội bộ thành bucket mở cho mọi người, và `Statement` thứ hai làm mất cái đầu.

- Policy do người gọi gửi lên: từ chối trường lạ và trường lặp, trả lý do. Áp cho **mọi** cửa nhận: bucket policy, policy của user, group và role, trust policy, session policy, trang admin, lệnh shell, table bucket và vector bucket.
- Policy đã lưu: vẫn nhận, nếu không thì nâng cấp làm mất quyền đang có. Nhưng phần không dùng được trong nó không được làm Deny yếu đi hoặc làm Allow rộng ra ([PAT-35](#pat-35-không-đọc-được-policy-thì-không-quyết-định-được)).
- Ghi ra rồi đọc lại phải ra đúng như cũ. `Resource` không có được ghi thành `null`, đọc lại thành danh sách có một chuỗi rỗng, và `Deny` kèm `NotResource` trong session policy thành không chặn gì.
- Danh sách rỗng trong điều kiện phủ định (`StringNotEquals`) phải tính như không có khoá.

Nguồn: Yip Leo, `1bdd649f1` (#15073), `7d3fadccb` (#15112), `d88d219df` (#15116); Chris Lu, `db1830c0b` (#15108). Test: `TestSubmittedPolicyRefusesUnknownElements`, `TestUpdateBucketPolicyRefusesUnknownElements`, `TestSessionPolicyWithAMisspeltConditionIsRefused`, `TestSessionPolicyWithNotResource`, `TestNotResourceSurvivesStorage`, `TestConditionsOnAKeyWithoutValues`. Mức tin cậy: đã chạy test.

### PAT-30: Header hoặc tham số chưa làm được thì từ chối, không lặng lẽ bỏ qua

Trả 200 cho một yêu cầu mà code không đọc tới là nói dối client, và client hành động theo câu trả lời đó.

| Thứ bị bỏ qua | Hậu quả | Nguồn |
| --- | --- | --- |
| `PathPrefix` của `ListUsers` | Công cụ dọn dẹp xoá mọi user vì tưởng chúng nằm dưới đường dẫn riêng của nó | `67b524b65` (#15102) |
| `x-amz-object-ownership` của `CreateBucket` | Bucket yêu cầu tắt ACL vẫn nhận `public-read` | `8f081491d` (#15083) |
| `x-amz-if-match-size`, `x-amz-if-match-last-modified-time` khi xoá | Xoá bất kể object đang có là gì | `2c3aad899` (#15075) |
| `x-amz-checksum-algorithm` của `CopyObject` | Bản copy giữ checksum của nguồn | `d29b85563` (#15119) |
| Tên không tồn tại khi xoá access key hoặc policy | Người gõ nhầm khoá cần thu hồi được báo là đã thu hồi | `e50f3ef69` (#15104) |

Hai điều phải kiểm khi thêm phần còn thiếu:

- **Thiết lập đặt kèm lúc tạo cần đúng quyền của thiết lập đó.** `CreateBucket` kèm ACL, Object Lock hoặc ownership phải hỏi thêm quyền đặt từng thứ (`8f081491d`, `52747ab3b`, #15125).
- **Điều kiện phải đi tới tận lần ghi.** Kiểm kích thước xong rồi xoá theo ETag vẫn sót: cùng nội dung được ghi lại có cùng ETag nhưng khác thời gian.

Test: `TestListsUnderAnotherPathAreEmpty`, `TestPutBucketKeepsTheObjectOwnership`, `TestPutBucketSettingsNeedTheirPermissions`, `TestDeleteChecksSizeAndTimeOfItsObject`, `TestDeleteKeepsWhatReplacedItsTarget`, `TestCopyObjectChecksumAlgorithmReadsSource`, `TestDeleteOfWhatIsNotThere`. Mức tin cậy: đã chạy test.

### PAT-31: Lấy khoá trước, rồi đọc lại thứ sắp sửa

Giá trị đọc trước khi có khoá là giá trị cũ, dù nó vừa được đọc xong. Áp dụng rõ nhất cho **bộ đếm**: số liên kết của file hard link đọc trước khi một tên khác bị gỡ, ghi lại sau đó, thì thừa một. File không bao giờ được giải phóng. Chiều ngược lại tệ hơn: thiếu một thì xoá file trong khi vẫn còn tên trỏ tới.

- Không ghi lại cả con số đã đọc. Trừ đi những lần gỡ xảy ra từ lúc đọc, giữ phần bên gọi cộng thêm.
- Khi không chắc con số có được đọc từ chính store này không, giữ số lớn hơn: thừa chỉ tốn chỗ, thiếu là mất dữ liệu.
- Bên gọi phải nhận con số mới từ câu trả lời, nếu không lần ghi sau lại gửi số cũ.

Nguồn: Chris Lu, `499239251` (#15055), `d63f17657` (#15072), `f1384ace6` (#15148). Vì sao cần ba PR: [REG-30](fix-regressions.md). Test: `TestWriteOverACountFromBeforeAnUnlink`, `TestNameMovedBeforeItsFileIsLocked`, `TestFlushKeepsTheLinkCountTheFilerAnswered`. Mức tin cậy: đã chạy test.

### PAT-32: Quyền gắn với chủ của phiên, và chủ lấy từ phiên đã xác minh

Request của một role mang ARN của **phiên**, không phải ARN của role. Policy nêu ARN của role, như tài liệu của AWS hướng dẫn, từng được nhận mà không có tác dụng: `Deny` không chặn ai.

- So policy với cả ARN của phiên lẫn ARN của role hoặc user sở hữu phiên.
- Chủ sở hữu do STS nói ra từ phiên đã xác minh. Không cắt tên từ ARN: user tự tạo phiên cho mình có ARN giống hệt phiên của một role trùng tên.
- Quyền tắt (action `Admin` suy từ `s3:*`) không mang theo điều kiện của policy, nên phải để chính policy quyết định khi có `Condition` (`895c1ea7d`, #15081).

Nguồn: Yip Leo, `a9fc666e8` (#15118), `8c63b4acf` (#15144); Chris Lu, `895c1ea7d` (#15081). Test: `TestPoliciesAreForTheSessionsOfWhomTheyName`, `TestSessionOwnersAreNotTakenFromTheToken`, `TestConditionOfPolicyOnEveryBucketHolds`. Mức tin cậy: đã chạy test. Phần của table bucket: [S3T-31](modules/s3tables.md).

### PAT-33: Thời điểm quyết định ai thắng thì phải theo giờ của số đông

Filer dùng thời điểm để biết thay đổi nào tới sau. Đồng hồ của một máy sai quá 500 ms thì thay đổi của các máy khác bị coi là cũ hơn và bị bỏ, không có lỗi nào. Nay filer hỏi giờ của master và các filer khác trước lần ghi đầu tiên và mỗi phút, rồi theo giờ của số đông khi đồng hồ của mình sai. Số đông không trả lời hoặc không thống nhất thì không đổi gì.

- Đổi nguồn giờ thì phải tìm **mọi** nơi so với nó: giờ của chunk log, vị trí đọc tiếp, thời hạn của file log, giờ khôi phục lúc khởi động. PR này phải sửa thêm cả bốn chỗ.
- Bước kiểm tra đồng hồ không được phụ thuộc vào đồng hồ: token hỏi giờ có hạn 10 giây bị từ chối ngay khi máy chạy chậm.

Nguồn: MapleWhiteZZZ, `cc1d0cba1` (#14873). Test: `TestAFilerFarOffGoesByTheTimeOfMost`, `TestLogChunkIsNotOlderThanItsStamps`, `TestPeerPingTokenOutlastsAWrongClock`. Mức tin cậy: đã chạy test. Người vận hành vẫn nên chạy NTP trên mọi máy.

### PAT-34: Kiểm thứ dữ liệu khai trước khi cấp bộ nhớ cho nó

Kích thước, số phần tử và độ sâu trong một file là **lời khai** của bên ghi. Cấp bộ nhớ theo lời khai thì một file vài KB làm gateway, admin server hoặc worker hết RAM.

| Lời khai | Cách chặn | Nguồn |
| --- | --- | --- |
| Block nén và độ dài mảng trong manifest Avro | Đi qua file một lượt, cộng kích thước mà không dựng record, rồi mới đọc thật | `0903b3c50` (#15271) |
| Schema lồng nhau trong metadata | Giới hạn độ lồng so với kích thước body, trước khi decode | `f9c3f3be1` (#15541) |
| Kích thước chunk ghi trong entry | Buffer bắt đầu nhỏ và chỉ lớn theo dữ liệu đã thật sự tới | `1485a7c16` (#15547) |
| Số bảng trong một transaction | Giới hạn số bảng và tổng metadata đang giữ | `170afc744` (#15542) |
| Danh sách `$in` trong filter vector | Mỗi giá trị tính là một ràng buộc | `8f3241dab` (#15549) |
| `Content-Length` của body | Chỉ tính byte đã tới, mỗi địa chỉ client có một phần riêng | `5709c520c` (#15592) |

- **Giới hạn theo tỉ lệ, kèm một khoản cố định:** giới hạn tuyệt đối từ chối nhầm file lớn hợp lệ.
- **Kiểm và đọc bằng cùng thư viện**, xem [CAT-12](modules/iceberg-catalog.md).
- **Đừng giữ chỗ trước khi biết người gửi là ai:** S3 Vectors từng lấy slot trước khi kiểm chữ ký, nên vài client gửi chậm, kể cả không có quyền, chặn được mọi người.

Nguồn: Chris Lu, các commit trong bảng. Test: `TestCheckManifestDecodedSizeRefuses`, `TestReadManifestsRefuseRecordFlood`, `TestCheckMetadataNesting`, `TestReadChunkOfWrongSize`, `TestFetchChunkDataOfWrongSize`, `TestVectorRequestsPassBodiesOnTheirWay`, `TestBodyBudgetLeavesRoomForOtherClients`. Mức tin cậy: đã chạy test. Cùng họ với [ICE-19](modules/iceberg-worker.md).

### PAT-35: Không đọc được policy thì không quyết định được

Một policy không đọc được có thể chứa Deny. Bỏ qua nó là cho phép thứ phải chặn, và chỉ xảy ra khi filer đang lỗi, nên rất khó thấy.

- **Policy tồn tại mà không đọc được:** trả 500 để client thử lại, không quyết định bằng phần còn lại. Policy **không tồn tại** thì mới được bỏ qua.
- **Policy đã lưu mà sai cú pháp:** từ chối, và phải để admin thay hoặc xoá được nó. Nếu không, bucket bị khoá luôn.
- **Một phần không hiểu được** (toán tử lạ, biến không có giá trị, giá trị sai kiểu, `Resource` không phải ARN): Deny vẫn áp, Allow không cấp quyền.
- **Nguồn dữ liệu phải có đường thứ hai:** kho policy từng chỉ dùng kết nối do phần khác mở. Nay nó dùng kết nối của S3 server và chuyển sang filer khác được.
- **Đo trên cụm thật (upstream `6d1da2b35`, filer khởi động lại khi đang có tải, 3 lần):** không lần ghi bị cấm nào lọt qua, request hợp lệ nhận 500 khoảng 6 giây rồi trở lại bình thường.

Nguồn: PR 106 ở fork; Chris Lu, `c60d8d8ad` (#15448), `ad8c55d25` (#15499), `c82b844b8` (#15559), `fdfdb4259` (#15557), `44e5f494a` (#15560). Test: `TestEvaluateNeedsEveryPolicyThatExists`, `TestRequestNeedsThePoliciesOfItsCaller`, `TestUnreadablePolicyDenies`, `TestUnreadableBucketPolicyDenies`. Mức tin cậy: đã chạy test. Là trường hợp về quyền của [PAT-09](#pat-09-thiếu-rỗng-không-đọc-được-là-ba-chuyện-khác-nhau).

### PAT-36: Quyết định lúc nhận request có thể đã cũ lúc ghi

`PutObject` hỏi quyền trước khi body tới. Body tới chậm thì object đang có có thể đã bị khoá, hoặc đã có tag mà policy cấm ghi đè, trong lúc đó.

- Hỏi lại ngay trước khi commit, và **gửi điều đã đọc xuống filer làm điều kiện** của lần ghi. Chỉ hỏi lại mà không có điều kiện thì vẫn còn một khe hở nhỏ hơn.
- Điều kiện gồm cả thứ **quyết định** dựa vào, không chỉ thứ sắp bị thay. Trong bucket có versioning, đó là version mới nhất, không phải chỗ sắp ghi.
- Request xếp hàng cũng vậy: API IAM hỏi lại khoá đã ký request ngay trước khi sửa, vì user có thể vừa bị tắt trong lúc chờ.

Nguồn: Chris Lu, `dc0d15ce1` (#15505), `7328e39fa` (#15528). Test: `TestPutObjectKeepsObjectLockedMeanwhile`, `TestPutObjectIsDecidedOnTheTagsItReplaces`, `TestRequestOfAUserThatWasDisabledMeanwhile`. Mức tin cậy: đã chạy test. Nối tiếp [PAT-18](#pat-18-đọc-một-lần-rồi-mang-điều-đã-đọc-làm-điều-kiện-ghi).

### PAT-37: Lần ghi đã gửi thì phải chờ, kể cả khi client đã bỏ đi

Client ngắt kết nối làm context bị huỷ, và lời gọi tới filer trả lỗi dù filer đã áp xong. Code coi đó là "chưa áp" rồi hoàn tác, nên bảng đổi tên từng biến mất khỏi cả tên cũ lẫn tên mới.

- Tách lần ghi khỏi việc client bỏ đi (`context.WithoutCancel`), nhưng giữ hoặc đặt một thời hạn: `s3tables.WriteContext` giữ deadline của request, hoặc 3 phút.
- Lỗi không kèm câu trả lời thì tra lại trước khi kết luận.
- Vẫn không biết thì làm theo thứ tự không mất gì: đặt lại record ở tên cũ **trước**, rồi mới gỡ tên mới.
- Bước hoàn tác không được phụ thuộc vào deadline hoặc phiên của request: cả hai có thể đã hết.

Nguồn: Chris Lu, `d9d3dd7ef` (#15474), `9c5f05fef` (#15246) áp cùng ý cho filer client và mount. Test: `TestRenameTableUnansweredWriteKeepsTheTable`, `TestTransactionFinishesWithoutItsClient`, `TestRollbackRunsPastTheDeadlineOfTheRequest`. Mức tin cậy: đã chạy test. Phần mount: đã đọc mô tả. Cùng họ với PAT-08, PAT-21 và PAT-27.

### PAT-38: Vòng lặp ngủ tới giờ hẹn thì mọi nhánh bỏ qua việc phải dời giờ hẹn

Vòng lặp của lane trong admin server không ngủ khi còn việc đã đến giờ. Một nhánh bỏ qua việc đó mà giữ nguyên giờ hẹn làm vòng lặp quay liên tục: admin server tốn khoảng 120% một nhân CPU và ghi hàng chục nghìn cảnh báo mỗi giây.

- Liệt kê mọi lối ra của bước chọn việc: chưa đến giờ, bị tắt, **lỗi khi đọc**, không có worker. Mỗi lối ra phải dời giờ hẹn, xoá nó, hoặc cho vòng lặp ngủ.
- Chỉ dời việc **đã đến giờ**. Việc chưa đến giờ phải giữ nguyên giờ.
- Một hàm đọc nhiều file thì thử làm hỏng **từng file**. Lần kiểm tra đầu chỉ thử `config.pb`, và sót `descriptor.pb` đi vào đúng nhánh đó.
- Cách khôi phục cũng phải thử cho từng file: worker kết nối lại thì `descriptor.pb` được ghi lại, còn `config.pb` thì không, và admin server không khởi động được khi `config.pb` của vacuum bị hỏng.

Nguồn: PR 108 ở fork, PR upstream #15807 (chưa merge). Lỗi cùng loại đã sửa ở `918c40aff` (#15058): lane không có worker, xem [fix-regressions.md](fix-regressions.md). Test trên nhánh của PR 108: `TestLaneRestsWhenAJobTypeCannotBeRead`. Mức tin cậy: đã chạy test và đã thử trên cụm thật.
