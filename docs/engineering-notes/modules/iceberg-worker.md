# Module: worker bảo trì Iceberg

Phạm vi: `weed/worker/tasks/iceberg`. Đây là code ghi lại và **xoá** file dữ liệu của người dùng, nên lỗi ở đây thường là mất dữ liệu, không chỉ là job hỏng.

- Code đã đối chiếu ở commit `f77631dce9`. Tám commit sau đó của ba module Iceberg đã đọc tới `35ccd279af`, và test của ba module chạy lại ở commit này. Đọc lại ở `8abc24894`: thêm ICE-35, sửa ICE-14 và ICE-29. Đọc lại ở `6d3ffdcbf`: thêm ICE-36 đến ICE-41, sửa ICE-03, ICE-16, ICE-29 và ICE-31. Từ `732758e71` tới `6d1da2b35` thư mục này có 12 commit, tính cả commit chỉ sửa test: thêm ICE-42 và ICE-43, sửa ICE-23, ICE-29 và ICE-38.
- Vai trò từng file: xem knowledge graph, nhánh `claude/brave-carson-13bjg1`, thư mục `docs/code-graph/s3api/`.
- Nghĩa của "Mức tin cậy": xem [README](../README.md#mức-tin-cậy).

## Thiết kế tổng thể

1. **Detection** đọc bảng, chỉ đề xuất job khi job thật sự có việc để làm. Kết quả được cache trong `planningIndex` của record.
2. **Execute** đọc lại metadata, lập kế hoạch từng operation, làm việc nặng (gộp file, đọc manifest), rồi mới commit.
3. **Commit** (`commitWithOptions`): đọc metadata mới nhất, áp thay đổi, ghi file metadata mới, rồi đổi con trỏ trong record qua `s3tables.MutateCatalogEntry`. Thua đua thì đọc lại và thử lại, tối đa `defaultMaxCommitRetries` (5) lần.
4. **Xoá file** chỉ diễn ra sau khi commit thành công.

Record trong catalog là nguồn sự thật duy nhất. File trên filer và tên file chỉ là thứ record trỏ tới.

## Commit

### ICE-01: So version là chưa đủ khi commit bảng

- **Quy tắc:** commit phải so cả version lẫn version token của record đã đọc, không chỉ số version.
- **Lý do:** `UpdateTable` có thể đổi file metadata mà giữ nguyên số version. Nếu chỉ so version, worker ghi đè lên thay đổi đó mà không thấy xung đột.
- **Nguồn:** Chris Lu, `e8fa030824`, seaweedfs/seaweedfs#14620, đã merge ngày 27/12/2026 ở `7bf6c60894`. Trước đó `setTableMetadata` chỉ so `metadataVersion` và UUID.
- **Test canh giữ:** `TestWorkerRereadsAfterVersionKeepingUpdate`.
- **Mức tin cậy:** đã chạy test.

### ICE-02: Không suy ra version từ tên file metadata

- **Quy tắc:** lấy version từ record. Tên file chỉ là tên.
- **Lý do:** engine khác đặt tên theo cách riêng (`00000-<uuid>.metadata.json`), và bảng đăng ký từ file số 0 làm phép suy ra trả về giá trị sai. Vá phép phân tích tên file chỉ chữa một trường hợp. Gốc của lỗi là đã hỏi sai nguồn.
- **Nguồn:** `6668e94963` (bản vá đầu, chỉ vá phép phân tích), rồi Chris Lu `683a319fdd` và `08f61c81ad` (đọc từ record, bỏ hẳn hàm). seaweedfs/seaweedfs#14620, đã merge ngày 27/12/2026 ở `7bf6c60894`.
- **Test canh giữ:** `TestWorkerCommitsToRegisteredTable`, `TestWorkerCommitsAfterLocationOnlyUpdate`.
- **Mức tin cậy:** đã chạy test.

### ICE-03: Kế hoạch cũ phải bị từ chối, không được áp lên bảng mới

- **Quy tắc:** trong hàm `mutate` của commit, kiểm tra lại mọi giả định của kế hoạch: head, ref, `next-row-id`, format version. Sai thì trả `errStalePlan`, không tự sửa kế hoạch. Ngoại lệ duy nhất là compaction gặp head mới chỉ có thêm file: xem [ICE-36](#ice-36-gộp-xong-mà-bảng-có-commit-mới-thì-dựng-lại-commit-trên-head-mới).
- **Lý do:** head không đổi không có nghĩa là bảng không đổi. Một tag tạo sau lúc lập kế hoạch có thể ghim đúng snapshot sắp xoá. Một commit vào nhánh khác làm `next-row-id` tăng mà head của main đứng yên.
- **Nguồn:** Chris Lu, `5f6dd4d3e5` (#10774), `50a9312e1e` (#11653).
- **Test canh giữ:** `TestExpireSnapshotsRejectsPlanWhenARefAppears`.
- **Mức tin cậy:** đã chạy test.

### ICE-04: Bảng có thể bị thay bằng bảng khác cùng tên giữa hai bước

- **Quy tắc:** trước khi ghi vào record (metadata, job status, planning index), so UUID của bảng với UUID mà job đã đọc. So theo giá trị (`s3tables.SameTableUUID`), không so chuỗi.
- **Lý do:** bảng bị drop rồi tạo lại cùng tên có thể trùng cả số version, khi đó metadata của bảng cũ đè lên bảng mới. So chuỗi thì bảng có UUID viết hoa bị từ chối chính commit của nó.
- **Nguồn:** Chris Lu, `23b6074eb8` (#13663). Phần job status: `205850c9d0` (#14321). Bảng bị drop rồi **đăng ký lại** với cùng UUID vẫn lọt: xem ICE-05.
- **Test canh giữ:** `TestMetadataXattrRefusesReplacedTable`.
- **Mức tin cậy:** đã chạy test.

### ICE-05: Cùng UUID chưa chắc là cùng lần đăng ký

- **Quy tắc:** job giữ nguyên "lần đăng ký" (registration) đã đọc lúc bắt đầu, và mọi operation chỉ commit và xoá file cho đúng lần đăng ký đó.
- **Lý do:** bảng bị gỡ khỏi catalog rồi đăng ký lại từ cùng file metadata cho ra một record mới với cùng UUID và cùng thư mục. File mà kế hoạch cũ coi là thừa có thể là file bảng mới đang dùng.
- **Nguồn:** Chris Lu, `724ba2f57a`, `b6d6331ea2`, `7e51ebf6c9`, `1ce11740dc`, seaweedfs/seaweedfs#14620, đã merge ngày 27/12/2026 ở `7bf6c60894`.
- **Test canh giữ:** `TestMaintenanceStaysOnTheRegistrationItRead`, `TestExpireSnapshotsDeletesOnlyForTheCommittedRegistration`.
- **Mức tin cậy:** đã chạy test.
- **Còn hở:** vòng lặp xoá orphan không đọc lại record trước mỗi lần xoá. Nếu bảng được đăng ký lại đúng lúc đó, file vẫn bị xoá. Đã tái hiện bằng test nháp trên `1ce11740dc`, và bản merge có cùng đoạn code. Hiếm gặp.

### ICE-06: "Không biết kết quả" khác với "thất bại"

- **Quy tắc:** khi mất câu trả lời của lần ghi con trỏ (`errCommitOutcomeUnknown`), giữ lại mọi file vừa ghi. Chỉ dọn khi chắc chắn commit không vào.
- **Lý do:** commit có thể đã thành công. Dọn file lúc đó là xoá dữ liệu của snapshot vừa công bố. File thừa thì orphan cleanup sẽ dọn sau.
- **Nguồn:** `errCommitOutcomeUnknown` trong `operations.go`, dùng ở `compact.go`, `delete_rewrite.go`, `table_append_writer.go`, `topic_table_copy.go`.
- **Test canh giữ:** `TestTableAppendWriterUnknownOutcome`.
- **Mức tin cậy:** đã chạy test.

### ICE-07: Không động vào record đang bị claim

- **Quy tắc:** mọi lần ghi vào record gọi `requireUnclaimedRecord`. Ngoại lệ duy nhất là row ingestion, được commit dưới claim của rename.
- **Lý do:** delete và rename chỉ hoàn tất khi record còn y nguyên như lúc claim. Worker ghi xen vào làm chúng thất bại và để lại claim mồ côi. Rename thì chờ các row đang đệm, nên chặn row ingestion ở đó sẽ kẹt cả hai.
- **Nguồn:** `205850c9d0` (#14321).
- **Test canh giữ:** `TestWorkerCommitRefusesClaimedRecord`, `TestRenameWhileMaintenanceRuns`, `TestRowIngestionRenameAfterOneThatStopped`.
- **Mức tin cậy:** đã chạy test.

### ICE-08: Main đứng sau commit cuối của bảng thì chờ

- **Quy tắc:** `mainIsBehind` phải được hỏi trước khi làm việc nặng, không phải ở bước commit.
- **Lý do:** có commit vào nhánh, có snapshot staged hoặc vừa rollback thì main không phải commit mới nhất. Ghi lại main lúc này vừa bị từ chối sau khi đã làm hết việc, vừa khiến người dùng không fast-forward được nhánh của họ. Bảng v1 không có sequence number, và client Java từ chối snapshot v1 có số.
- **Nguồn:** `15f27945d1` (#14535).
- **Test canh giữ:** `TestMaintenanceWaitsWithMainBehindTheTable`, `TestMaintenanceLeavesV1SnapshotsUnnumbered`, `TestRowsCommitWithABranchAheadOfMain`.
- **Mức tin cậy:** đã chạy test.

### ICE-34: Snapshot mang giờ lúc commit, không mang giờ lúc bắt đầu job

- **Quy tắc:** `TimestampMs` của snapshot lấy từ `commitTimestamp`, tính bên trong bước commit, và không sớm hơn `last-updated-ms` của bảng.
- **Lý do:** iceberg-go từ chối snapshot cũ hơn `last-updated-ms` quá một phút. Job chạy hơn một phút mà trong lúc đó chỉ metadata của bảng đổi (expire snapshot, đổi property) thì kế hoạch vẫn đúng, nhưng commit thất bại và mọi việc đã làm bị bỏ. Lấy số lớn hơn còn che cả trường hợp đồng hồ của worker chạy chậm.
- **Nguồn:** Javier de la Torre, `335cb5a4ed` (#14631). Rewrite manifest vốn đã lấy giờ lúc commit, hai đường kia thì chưa: thêm một ví dụ của câu 2 trong checklist.
- **Test canh giữ:** `TestMaintenanceCommitsAfterMain`, trường hợp "metadata changed two minutes into the run". Đã thử bỏ phần so với `last-updated-ms`: test fail ở cả ba operation.
- **Mức tin cậy:** đã chạy test.

### ICE-36: Gộp xong mà bảng có commit mới thì dựng lại commit trên head mới

- **Quy tắc:** compaction gặp head mới thì kiểm lại từng file đã gộp trên head đó. Mọi file còn nguyên và không có file delete nào được thêm, xoá hoặc ghi lại, thì viết lại manifest và snapshot trên head mới rồi commit. Mọi trường hợp khác vẫn trả `errStalePlan`.
- **Lý do:** trước đây chỉ cần một lần ghi nối xen vào là toàn bộ file đã gộp bị bỏ. Bảng được ghi thường xuyên hơn thời gian một lần gộp thì không bao giờ được gộp.
- **So đường dẫn là chưa đủ, phải so cả sequence number và first row id:** file bị gỡ rồi thêm lại cùng đường dẫn có sequence number mới, nên các equality delete mà lần gộp đã áp không còn áp cho nó, và dòng còn sống sẽ mất. Commit đầu tiên sau khi nâng bảng lên v3 gán row id cho các dòng cũ, còn file đã gộp thì không có, nên dòng nhận id khác. Bản đầu của PR chỉ so đường dẫn.
- **Nguồn:** Javier de la Torre, `f46999038` (#15024), `compact_rebase.go`.
- **Test canh giữ:** `TestCompactCommitsOverAppendsOnly`, `TestCompactCommitsOverAnAppendWithEqualityDeletes`, `TestCompactIsRefusedWhenAMergedFileWasAddedAgain`, `TestCompactIsRefusedWhenItsFilesGotRowIDs`.
- **Mức tin cậy:** đã chạy test.

## Xoá file

### ICE-09: Danh sách "được tham chiếu" phải gồm cả thứ không nằm trong snapshot

- **Quy tắc:** trước khi xoá orphan, giữ lại: file metadata hiện tại và các file trước đó, `version-hint.text`, file trong `statistics` và `partition-statistics`. Khi Iceberg thêm loại file mới, thêm vào `collectOrphanCandidates`.
- **Lý do:** statistics chỉ được liệt kê trong metadata của bảng. `version-hint.text` không được cái gì tham chiếu, nhưng DuckDB và bảng kiểu Hadoop mở nó để tìm metadata hiện tại. Cả hai đã từng bị xoá.
- **Nguồn:** Chris Lu, `4111aa4dd8` (#11651), `610346ae8c` (#11871).
- **Test canh giữ:** `TestOrphanCleanupKeepsStatisticsFiles` (gồm cả `version-hint.text`).
- **Mức tin cậy:** đã chạy test.

### ICE-10: Một file có thể có nhiều cách viết đường dẫn

- **Quy tắc:** khi quyết định xoá, so mọi cách viết của đường dẫn tham chiếu (`addFilerPathSpellings`). Khi đọc, thử đúng nguyên văn trước, không có mới thử bản giải mã.
- **Lý do:** writer ghi `part%3D1` trong manifest, tầng S3 giải mã rồi mới lưu. So sai cách viết thì file đang dùng bị coi là orphan và bị xoá. Có file tên thật sự chứa dấu `%`, và có đường dẫn bị escape hai lần.
- **Nguồn:** Chris Lu, `0d00e92178` (#11978).
- **Test canh giữ:** `TestRemoveOrphansKeepsPercentEscapedReferences`, `TestExpireSnapshotsKeepsDoublyEscapedKeptReference`, `TestExpireSnapshotsDeletesLiteralPercentKey`.
- **Mức tin cậy:** đã chạy test.
- **Bài học thêm:** bản vá đầu của phần đọc lại không bao giờ chạy với filer thật, vì `filer_pb.LookupEntry` trả `ErrNotFound` chứ không phải mã gRPC `NotFound`. Filer giả trong test phải trả đúng lỗi như filer thật.

### ICE-11: Tuổi tối thiểu của orphan là hàng rào bảo vệ writer đang chạy

- **Quy tắc:** không hạ `orphan_older_than_hours` (mặc định 72) để dọn nhanh, và phép tính ngưỡng không được tràn số.
- **Lý do:** writer ghi file trước, commit sau. Trong khoảng đó file chưa được tham chiếu. Giá trị quá lớn từng làm `time.Duration` tràn thành số âm, ngưỡng rơi vào tương lai, và mọi file đều thành orphan.
- **Nguồn:** Chris Lu, `a1d3fe236f` (#10772).
- **Test canh giữ:** `TestApplyThresholdDefaultsClampsOrphanCutoff`.
- **Mức tin cậy:** đã chạy test.

### ICE-12: Thư mục dùng chung với record khác thì không dọn

- **Quy tắc:** `removeOrphans` đọc lại mọi record của bucket (`CatalogRecordRoots`) ngay trước khi dọn, kể cả khi detection đã kiểm tra.
- **Lý do:** file của bảng này không nằm trong tham chiếu của bảng kia. Tối ưu detection để liệt kê ít hơn vẫn phải giữ lần kiểm tra ở lúc xoá.
- **Nguồn:** Chris Lu `5b1450b06b` (#12473); `940ecedbfb` (#13383) giữ nguyên lần kiểm tra này khi tối ưu.
- **Test canh giữ:** `TestDetectSkipsLocationSharedAcrossNamespaces`, `TestScanOfALargeBucketStillFindsSharedLocations`.
- **Mức tin cậy:** đã chạy test.

### ICE-13: Expire phải tôn trọng mọi ref

- **Quy tắc:** bảo vệ snapshot mà mọi nhánh và tag trỏ tới, cộng với retention riêng của từng nhánh.
- **Lý do:** `RemoveSnapshots` của iceberg-go lặng lẽ bỏ luôn ref có snapshot đã mất. Trước đây tag biến mất và file phía sau bị xoá.
- **Nguồn:** Chris Lu, `5f6dd4d3e5` (#10774).
- **Test canh giữ:** `TestExpireSnapshotsKeepsTaggedSnapshot`, `TestExpireSnapshotsHonorsBranchRetention`, `TestExpireSnapshotsHonorsBranchMaxSnapshotAge`.
- **Mức tin cậy:** đã chạy test.

### ICE-42: Worker chỉ đụng tới file dưới thư mục của bảng

- **Quy tắc:** mọi tham chiếu (metadata, manifest, data, delete) chỉ được đọc khi nằm dưới thư mục mà catalog ghi cho bảng, với mọi cách viết của đường dẫn (`belowTable`, `outsideTable`).
- **Lý do:** đường dẫn trong metadata do client ghi, còn worker đọc bằng quyền của hệ thống. Metadata nêu file của bảng khác thì compaction chép dữ liệu đó vào bảng của người viết metadata.
- **Hệ quả cho người dùng:** data file ở ngoài (thêm tại chỗ, hoặc `write.data.path`) ở lại nguyên và không được gộp. Bảng có file delete theo dòng ở ngoài thì không được gộp, và câu trả lời đó được lưu lại để không bị đề xuất mãi.
- **Nguồn:** Chris Lu, `e6765dd91` (#15382). Phần lý do về quyền: suy ra từ code, mô tả PR không nói.
- **Test canh giữ:** `TestLookupKeepsToTableDirectory`, `TestCompactLeavesFilesOutsideTable`, `TestDeleteFilesOutsideTable`.
- **Mức tin cậy:** đã chạy test.

### ICE-43: File đang bị Object Lock thì để lại cho lần sau

- **Quy tắc:** expire snapshot và dọn orphan bỏ qua file còn retention hoặc legal hold. Bộ dọn orphan gỡ nó khi lock hết.
- **Lý do:** worker xoá thẳng trên filer, nên không có gateway nào chặn giúp.
- **Nguồn:** Chris Lu, `8d6f76e3c` (#15381). Phía catalog: [S3T-34](s3tables.md).
- **Test canh giữ:** `TestRemoveOrphansKeepsLockedFiles`, `TestExpireSnapshotsKeepsLockedFiles`.
- **Mức tin cậy:** đã chạy test.

## Gộp file (compaction)

### ICE-14: Equality delete chỉ áp cho file cũ hơn, trong đúng phạm vi

- **Quy tắc:** chỉ áp cho file dữ liệu có sequence number **nhỏ hơn hẳn**, cùng partition với file delete, trừ khi spec của file delete không phân vùng. Không xác định được phạm vi thì dừng, không đoán.
- **Lý do:** writer kiểu upsert ghi dòng mới và lệnh xoá khoá cũ trong cùng một commit. Áp sai thứ tự thì xoá cả bản mới của mọi dòng được cập nhật.
- **Lưu ý:** bảng nhiều spec đã xoá cột chia partition chỉ an toàn từ `dcce38b4b5` (#14983), xem [ICE-35](#ice-35-giá-trị-partition-của-spec-cũ-phải-đọc-bằng-schema-còn-cột-đó).
- **Nguồn:** Javier de la Torre, `55f2234026` (#12187).
- **Test canh giữ:** `TestCompactionAppliesEqualityDeletesOnlyToOlderDataFiles`, `TestEqualityDeletesApplyOnlyWithinTheirPartition`, `TestEqualityDeletesWithoutSequenceNumbersAreRefused`.
- **Mức tin cậy:** đã chạy test.

### ICE-15: Khoá so sánh lấy theo kiểu Iceberg, không theo kiểu Parquet

- **Quy tắc:** chuẩn hoá giá trị về kiểu của cột trong schema bảng trước khi so khoá.
- **Lý do:** sau khi cột `int` thành `long`, file cũ và file delete lưu cùng một số bằng hai kiểu vật lý. So thẳng thì delete không khớp và dòng đã xoá sống lại vĩnh viễn.
- **Nguồn:** `58564dc65a` (#14377).
- **Test canh giữ:** `TestCompactionAppliesEqualityDeletesStoredInAnotherType`, `TestCompactionKeepsRowsOfUnequalKeysStoredInAnotherType`.
- **Mức tin cậy:** đã chạy test.

### ICE-16: Ghép cột theo field ID, không theo tên

- **Quy tắc:** ghép cột của các file theo field ID, rồi ghi ra theo tên và thứ tự hiện tại của bảng. Cột đổi tên, đổi chỗ, bị xoá hoặc mới thêm đều gộp được.
- **Vẫn từ chối khi giá trị có thể đổi:** kiểu của cột khác nhau giữa các file, cột không có field ID, một cột lồng nhau được viết theo hai cách, và trường hợp phải ghi null thay cho giá trị mặc định ban đầu của cột (`initial-default`) hoặc giá trị của partition kiểu identity.
- **Trước `41034a27d` (#15026):** file có cột đổi tên, đổi chỗ, hoặc bị xoá rồi có cột khác lấy lại tên thì bị từ chối (bảng v3 thì cả cột mới thêm), nên nhóm file như vậy thất bại ở mọi lần chạy và không bao giờ được gộp.
- **Lý do:** cột bị xoá rồi thêm lại cùng tên cùng kiểu là một cột khác. `parquet.EqualNodes` bỏ qua field ID nên từng coi chúng là một.
- **Nguồn:** Chris Lu, `222e96d6ab` (#11875); Javier de la Torre, `41034a27d` (#15026).
- **Test canh giữ:** `TestMergeParquetFilesByFieldID`, `TestMergeParquetFilesNestedFieldIDs`, `TestEqualityDeleteOnColumnLeftToTheReader`, `TestMergeParquetFilesReaddedColumn`, `TestMergeParquetFilesSchemaRefusals`.
- **Mức tin cậy:** đã chạy test.

### ICE-17: Thống kê sai nguy hiểm hơn không có thống kê

- **Quy tắc:** bound không chuyển đổi chính xác được thì bỏ trống. Làm tròn cận dưới xuống, cận trên lên. Lỗi khi thu thống kê chỉ ghi log, không làm hỏng compaction. Tương tự, tổng trong snapshot summary chỉ ghi khi snapshot cha có ghi.
- **Lý do:** bound quá hẹp làm reader bỏ qua file có dữ liệu khớp, tức là trả thiếu dòng mà không báo lỗi. Tổng thiếu mà coi là 0 thì ra `total-data-files` âm.
- **Nguồn:** Chris Lu `0305e837fd` (#11654), `1e1b2bb2f9` (#10420); Javier de la Torre `763e2a2090` (#11898), `e9c280e095` (#12190).
- **Test canh giữ:** `TestBoundLiteralTypes`, `TestCompactUnparseableGeometryGivesNoBound`, `TestCompactDataFilesLeavesOutTotalsParentNeverRecorded`.
- **Mức tin cậy:** đã chạy test.

### ICE-18: Bảng v3 phải giữ nguyên danh tính của dòng

- **Quy tắc:** compaction chép `_row_id` và `_last_updated_sequence_number`. `first-row-id` lấy từ `next-row-id` của bảng. File gộp có `_row_id` null thì không ghi `first_row_id`.
- **Lý do:** đánh số lại dòng làm hỏng theo dõi thay đổi. Dòng có id null kế thừa `first_row_id` cộng vị trí, tức là trùng id của dòng khác.
- **Nguồn:** Chris Lu `50a9312e1e` (#11653), Javier de la Torre `ecd778a4a0` (#11973).
- **Test canh giữ:** `TestMergeParquetFilesRowLineage`, `TestMergeParquetFilesRowLineageMaterialized`, `TestMergedFileFirstRowIDOnlyWithoutNullIDs`.
- **Mức tin cậy:** đã chạy test.

### ICE-19: Số liệu do writer khai không được quyết định lượng RAM

- **Quy tắc:** kiểm tra deletion vector với số dòng của file dữ liệu trước khi giải mã, và giữ ở dạng bitmap, không bung ra thành danh sách vị trí.
- **Lý do:** một blob nén rất nhỏ có thể khai hàng tỷ vị trí. Detection cũng phải bỏ qua file đó, nếu không job được đề xuất mãi mà không làm gì.
- **Nguồn:** Chris Lu, `ab4846115f` (#13648). Trong PR này anh thử giới hạn ngân sách chung cho cả lượt chạy rồi tự revert, vì ngân sách có thể bị các file đầu tiên dùng hết và lượt sau lặp lại y hệt.
- **Test canh giữ:** `TestCompactSkipsVectorLargerThanItsFile`, `TestCompactAppliesLargeVectorWithoutExpandingIt`.
- **Mức tin cậy:** đã chạy test. Riêng lý do revert: chỉ là lời tác giả.

### ICE-35: Giá trị partition của spec cũ phải đọc bằng schema còn cột đó

- **Quy tắc:** đọc và ghi manifest bằng `manifestSchema`, tức schema hiện tại cộng các cột đã xoá mà spec cũ dùng để chia partition. Không schema nào còn cột đó thì không ghi lại manifest, và không gộp file của bảng.
- **Lý do:** đọc bằng schema hiện tại thì mọi partition của spec cũ đều thành null và giống nhau. Equality delete của một partition khi đó áp cho mọi partition khác và xoá mất dòng còn sống. Manifest ghi lại với null thì file delete không còn khớp, nên dòng đã xoá xuất hiện lại.
- **Bảng đã bị hỏng từ trước:** null do lần chạy cũ ghi ra không phân biệt được với null thật. Nhóm file có partition như vậy không được gộp khi spec của nó còn equality delete.
- **Ngoại lệ:** trường partition kiểu `void` của bảng v1 vốn luôn là null, không phải giá trị bị mất.
- **Nguồn:** Javier de la Torre, `dcce38b4b5` (#14983). Vì sao lỗi dễ xảy ra hơn từ #14320: xem [REG-26](../fix-regressions.md).
- **Test canh giữ:** `TestMaintenanceAfterThePartitionColumnWasDroppedKeepsTheLiveRows`, `TestCompactionLeavesPartitionsThatWereLostAlone`, `TestAVoidPartitionFieldIsNotALostPartition`.
- **Mức tin cậy:** đã chạy test.

### ICE-37: Lấy giá trị theo số cột ghi trên giá trị, không theo vị trí trong dòng

- **Quy tắc:** với một dòng Parquet, tìm giá trị có `Column()` bằng cột cần đọc. Không dùng `row[i]` với `i` là số cột.
- **Lý do:** một dòng chứa một giá trị cho **mỗi phần tử** của list hoặc map, nên mọi giá trị đứng sau cột kiểu list bị lệch vị trí. Khoá của equality delete từng được đọc lệch: dòng đã xoá nằm lại vĩnh viễn trong file gộp, hoặc dòng còn sống bị xoá vì list của nó chứa đúng giá trị đó.
- **Vì sao lọt:** test cũ chỉ dùng bảng có cột phẳng, nơi vị trí luôn trùng với số cột.
- **Nguồn:** Javier de la Torre, `d75204d82` (#14996).
- **Test canh giữ:** `TestMergeParquetFilesEqualityDeleteAfterList`.
- **Mức tin cậy:** đã chạy test.

### ICE-38: Job dài phải giữ được phần đã làm, và làm phần cũ nhất trước

- **Quy tắc:** khối lượng việc của một job phải có giới hạn, để job commit được phần đã xong trước khi hết giờ. Job sau làm tiếp. Trong một job có giới hạn, nhóm file có dữ liệu cũ nhất được làm trước.
- **Lý do:** mọi nhóm file của một bảng nằm trong một job với một commit duy nhất. Job chạm `execution_timeout` bị huỷ và mất hết, nên bảng tồn đọng nhiều bị làm lại từ đầu ở mỗi lần quét, không bao giờ xong, và các bảng khác phải chờ. Không xếp theo tuổi thì nhóm đứng sau một partition bận sẽ chờ mãi.
- **Cách bật:** `compact_max_input_mb`, mặc định 0 là không giới hạn. `compact_full_bins`, mặc định tắt, cho gộp nhóm đã gần đầy nhưng có ít hơn `min_input_files` file; thiếu nó thì file từ khoảng 13 MB trở lên không bao giờ được gộp với cấu hình mặc định.
- **Chỗ đã sót trong lúc làm:** bảng v1 có mọi sequence number bằng 0 nên phải xếp theo giờ của snapshot; nhóm có nhiều dòng đã xoá được đo theo phần còn lại, nên có thể đọc gấp nhiều lần giới hạn; detection không biết giới hạn nên lập kế hoạch khác với job (xem ICE-28).
- **Nhóm không đọc được không tính vào giới hạn**, nếu không một file hỏng dùng hết cả job.
- **Nguồn:** Javier de la Torre, `6e8a80899` (#15028), `3be0a5c95` (#15027).
- **Test canh giữ:** `TestCompactMaxInput`, `TestCompactMaxInputTakesTheOldestFilesOfAV1Table`, `TestCompactMaxInputLimitsDeleteHeavyBins`, `TestCompactFullBins`. Test riêng cho việc detection theo cùng giới hạn đã bị gỡ ở `33beab588` (#15251).
- **Mức tin cậy:** đã chạy test.

## Đọc file

### ICE-20: File hỏng làm hỏng một job, không làm sập worker

- **Quy tắc:** mở Parquet qua `newParquetReader`, bọc phần đọc bằng `guardRead` hoặc `recoverRead`. File delete hỏng thì dừng cả bảng. File dữ liệu hỏng thì chỉ bỏ qua bin của nó.
- **Lý do:** `parquet.NewReader` panic khi gặp file lạ, và phía trên job không ai recover. File delete đọc không được mà vẫn chạy tiếp thì dòng đã xoá sống lại.
- **Nguồn:** Javier de la Torre, `edf2b0f5ee` (#12188).
- **Test canh giữ:** `TestCompactionWithACorruptDeleteFileFailsWithoutCommitting`, `TestAnUnreadableDataFileSkipsItsBinAndTheOtherBinsCompact`.
- **Mức tin cậy:** đã chạy test.

### ICE-21: Nội dung rỗng là lỗi, không phải file rỗng

- **Quy tắc:** entry không có chunk và không có nội dung inline thì trả lỗi. Entry chỉ có `RemoteEntry` thì cache về cụm rồi đọc.
- **Lý do:** bucket gắn từ remote storage có file chưa tải về. Đọc ra 0 byte rồi xử lý tiếp dẫn tới panic hoặc coi bảng là rỗng.
- **Nguồn:** Javier de la Torre, `4be28fef2d` (#12191). Cùng lỗi ở REST catalog: xem CAT-08.
- **Test canh giữ:** `TestRemoteOnlyFileIsCachedThenReadThroughItsChunks`, `TestAFileStillRemoteOnlyAfterCachingIsACacheError`.
- **Mức tin cậy:** đã chạy test.

### ICE-22: DuckDB ghi khác Java, và cả hai đều hợp lệ

- **Quy tắc:** đọc manifest list qua `s3tables.ReadManifestList`, không gọi thẳng iceberg-go. So `file_format` không phân biệt hoa thường.
- **Lý do:** DuckDB không ghi `format-version` trong header Avro, nên iceberg-go hiểu là v1 và coi manifest delete là manifest dữ liệu. DuckDB ghi `parquet` và `puffin` viết thường.
- **Nguồn:** Chris Lu `4b0d09683a` (#10475), `4500bdf88e` (#10751); Javier de la Torre `bf14326c3c` (#13131).
- **Test canh giữ:** `TestMaintenanceOnManifestListWithoutFormatVersion`, `TestReadManifestListWithoutFormatVersion`.
- **Mức tin cậy:** đã chạy test.

### ICE-23: Vị trí file lấy từ record, và ghi ra dạng tuyệt đối

- **Quy tắc:** thư mục của bảng là `DataPath` suy từ metadata location, không phải đường dẫn catalog. Mọi vị trí ghi vào metadata đi qua `absoluteIcebergPath`. Tham chiếu ra ngoài thư mục của bảng thì không đọc ([ICE-42](#ice-42-worker-chỉ-đụng-tới-file-dưới-thư-mục-của-bảng)). Bảng chưa có metadata file thì dùng `warehouseLocation` mà catalog đã cấp, bằng chính hàm của catalog (`bfbc7cf81`, #15386).
- **Lý do:** bảng đổi tên hoặc đăng ký có file ở chỗ khác với tên của nó. SeaweedFS đọc được cả đường dẫn tương đối nên không tự thấy lỗi, nhưng Spark, Trino và PyIceberg báo lỗi và không đọc được cả bảng.
- **Nguồn:** Chris Lu, `07c9e0db85` (#10363), `b4b0346f95` (#10418).
- **Test canh giữ:** `TestRowIngestFirstCommitStaysInTheWarehouseLocation`, `TestMaintenanceOnExternalTableLocation`, `TestTableDataPath`.
- **Mức tin cậy:** đã chạy test.

### ICE-44: Chỉ cần danh sách file thì đọc từng entry, nhưng vẫn giải mã đủ cột

- **Quy tắc:** bước chỉ cần đường dẫn, loại file và kích thước thì dùng `ManifestReader.VisitFiles`, không dùng `ReadManifest`. Khi có lỗi thì bỏ toàn bộ danh sách đã gom. Không dùng `NewManifestReaderWithProjection` của iceberg-go cho quyết định xoá file.
- **Lý do:** `ReadManifest` giữ mọi entry kèm thống kê cột cùng lúc. Với manifest 7,8 MiB có 18.000 file và 50 cột, đỉnh bộ nhớ là 143 MiB, còn đọc từng entry là 7 MiB. Cách đọc bỏ qua cột thống kê chỉ giảm thêm khoảng 1 MiB, và nhận một số manifest hỏng mà cách đọc đủ cột từ chối: thử 60.000 file hỏng thì có 397 file như vậy, 11 file trong đó thiếu đường dẫn đúng. Thiếu một đường dẫn ở phía snapshot được giữ thì file đang dùng có thể bị xoá.
- **Còn hở:** `readEntryContent` vẫn tải cả manifest vào RAM mà không xem kích thước trước.
- **Nguồn:** `0e93c3086` (#15936). Số liệu đo khi làm PR này, không nằm trong test.
- **Test canh giữ:** `TestVisitFilesListsWhatReadManifestReturns`, `TestCollectSnapshotFilesRefusesAManifestDamagedAfterItsFirstEntry`, `TestReadManifestsRefuseRecordFlood`.
- **Mức tin cậy:** đã chạy test.

## Ghi file

### ICE-24: File do worker ghi phải theo cấu hình của filer

- **Quy tắc:** tải chunk lên với `Cipher` lấy từ `GetFilerConfiguration`. Không đọc được cấu hình thì dừng, không ghi bản không mã hoá.
- **Lý do:** cụm bật `-encryptVolumeData` từng có file trên 256 KB nằm không mã hoá trên volume server.
- **Nguồn:** `e0fc0818da` (#14560). Chris Lu bổ sung cùng lỗi ở batch và page của row channel.
- **Test canh giữ:** `TestWorkerEncryptsDataFilesWhenTheFilerDoes`, `TestSaveFilerFileNeedsTheFilersSettings`.
- **Mức tin cậy:** đã chạy test.

### ICE-25: File position delete phải theo đúng field ID của spec

- **Quy tắc:** `file_path` là field 2147483546, mã hoá dictionary. `pos` là field 2147483545. Bảng v3 không ghi thêm position delete.
- **Lý do:** PyArrow không giải mã được `file_path` ở mã hoá khác, nên mọi bảng worker ghi lại từng không đọc được bằng PyIceberg. Spec v3 cấm thêm position delete mới.
- **Nguồn:** Chris Lu, `f206d021f1` (#11652), `50a9312e1e` (#11653).
- **Test canh giữ:** `TestPositionDeleteFileHasFieldIDsAndDictionaryPaths`.
- **Mức tin cậy:** đã chạy test.

### ICE-26: Thư viện Parquet có thể làm hỏng dữ liệu mà không báo lỗi

- **Quy tắc:** khi nâng `parquet-go` hoặc `iceberg-go`, chạy lại test gộp với file thật của DuckDB. Test phải so **cả dòng**, không so từng cột.
- **Lý do:** bản `parquet-go` trước v0.31.0 ghi sai trang `PLAIN_DICTIONARY`, mọi giá trị trong cột biến thành một. Đếm từng cột riêng vẫn pass khi các giá trị bị hoán đổi giữa các dòng.
- **Nguồn:** Chris Lu, `6faa9d20e8` (#10857).
- **Test canh giữ:** `TestMergeParquetFilesDictionaryEncodedInput`.
- **Mức tin cậy:** đã chạy test.

### ICE-27: Rewrite manifest giữ file ở trạng thái EXISTING

- **Quy tắc:** chép entry với trạng thái `EXISTING` và sequence number gốc, không ghi thành `ADDED`.
- **Lý do:** ghi `ADDED` làm engine đọc tăng dần coi dữ liệu cũ là dữ liệu mới.
- **Nguồn:** `ad6c62cf22` (#14536).
- **Test canh giữ:** `TestRewriteManifestsInEachFormatVersion`, `TestRewriteManifestsAddsNoFile`.
- **Mức tin cậy:** đã chạy test.

### ICE-39: Không ghi thứ mà engine khác không đọc được

- **Quy tắc:** spec có hai trường partition cùng kiểu `decimal`, `uuid` hoặc `fixed` thì để nguyên manifest, không ghi lại (`checkSpecSources`).
- **Lý do:** iceberg-go đặt cùng một tên Avro cho hai kiểu đó, nên kiểu thứ hai được ghi thành tham chiếu tới tên của kiểu thứ nhất. PyIceberg 0.12 không đọc được, và một lần bảo trì làm cả bảng không mở được bằng PyIceberg. Hai `decimal` khác kích thước thì làm job thất bại.
- **Bài học:** đọc lại được bằng chính thư viện đã ghi không chứng minh gì. Đổi định dạng file ghi ra thì phải thử với PyIceberg, Spark hoặc Trino. Cùng loại với ICE-23 và ICE-25.
- **Nguồn:** Javier de la Torre, `916c272d7` (#15025).
- **Test canh giữ:** `TestCheckSpecSourcesRefusesTwoFixedPartitionFieldsOfOneName`. Test này kiểm bước từ chối, không chạy PyIceberg.
- **Mức tin cậy:** đã chạy test. Phần PyIceberg: chỉ là lời tác giả.

### ICE-40: Manifest không còn file sống thì bỏ đi, nhưng phải chứng minh là nó rỗng

- **Quy tắc:** manifest chỉ còn liệt kê file đã rời bảng thì được bỏ khi ghi lại, và không ghi manifest rỗng thay cho nó. Muốn kết luận là "không còn file sống", phải có số đếm nói vậy, hoặc manifest liệt kê ít nhất một file đã rời bảng.
- **Lý do:** thư viện từ chối ghi manifest không có mục nào, nên job thất bại ở mọi lần quét. Nhưng số đếm trong manifest list là **không bắt buộc** ở bảng v1: manifest bị cắt cụt ngay sau phần đầu trông giống hệt manifest rỗng, và bỏ nó đi là mất mọi file nó từng liệt kê.
- **Nguồn:** Javier de la Torre, `d63a600bc` (#15156). Phần số đếm được thêm trong commit thứ hai của PR.
- **Test canh giữ:** `TestRewriteManifestsDropsAManifestWithoutLiveFiles`, `TestRewriteManifestsRefusesAManifestThatLostItsEntries`, `TestCheckNoLiveFilesWithoutCounts`.
- **Mức tin cậy:** đã chạy test.

## Detection và cấu hình

### ICE-28: Detection và Execute hỏi cùng một hàm

- **Quy tắc:** điều kiện "có việc để làm" phải là chính hàm mà Execute dùng, như `snapshotsToExpire`. Không viết lại bản gần đúng.
- **Lý do:** bản gần đúng đề xuất job không làm được gì, và worker bận mãi với chúng.
- **Nguồn:** Chris Lu, `5f6dd4d3e5` (#10774); `24e2b5447c` (#14275) áp cùng ý cho `where`.
- **Test canh giữ:** `TestNeedsMaintenanceExceedsMaxSnapshotsWithinRetention`, `TestDetectionAppliesWhere`.
- **Mức tin cậy:** đã chạy test.

### ICE-29: Đổi luật detection thì phải làm hết hạn câu trả lời đã cache

- **Quy tắc:** cài đặt hoặc luật mới ảnh hưởng tới kế hoạch phải nằm trong `compactionPlanningConfigHash`. Khi cùng một bảng và cùng cài đặt mà câu trả lời đổi vì code mới, tăng `planningIndexVersion`.
- **Lý do:** `planningIndex` nằm trong record và sống qua cả lần nâng cấp. Bảng từng bị trả lời "không cần" sẽ không bao giờ được xét lại nếu hash không đổi. Chiều ngược lại cũng hỏng: câu trả lời cũ nói "cần gộp" cho một bảng nay bị bỏ qua, nên job được đề xuất lại mãi.
- **Chỉ lưu câu trả lời lên đúng record đã đọc:** `persistPlanningIndex` so `VersionToken`. Một commit chỉ đổi schema giữ nguyên snapshot, nên so snapshot là chưa đủ.
- **Hai lần tăng gần đây:** `916c272d7` (#15025) và `d63a600bc` (#15156) đều đổi câu trả lời cho cùng một bảng, nên mỗi PR tăng `planningIndexVersion` một lần. `e6765dd91` (#15382) tăng lên 4. Giới hạn của `compact_max_input_mb` chỉ vào hash khi được đặt, để cụm không dùng nó không phải tính lại.
- **Nguồn:** `4294030c56` (#14320), và Javier de la Torre, `dcce38b4b5` (#14983), `6e8a80899` (#15028).
- **Test canh giữ:** `TestDetectionIgnoresMixedSpecAnswerFromOlderVersion`, `TestCompactionPlanningConfigHashCoversApplyDeletes`, `TestDetectionIgnoresEligibleAnswerFromOlderVersion`, `TestPlanningIndexOfAnOlderRecordIsNotStored`.
- **Mức tin cậy:** đã chạy test.

### ICE-30: Cấu hình đọc một lần cho cả job

- **Quy tắc:** `resolveTableConfig` chạy một lần khi job bắt đầu. Cài đặt của bảng (thuộc tính, maintenance config) thắng cấu hình worker. Khi hai cái của bảng mâu thuẫn, thuộc tính bảng thắng, trừ khi tắt `table_properties_override` (mặc định bật).
- **Lý do:** compaction commit metadata mới giữa job. Đọc lại cấu hình sau mỗi operation thì cấu hình đổi ngay dưới chân job. Bỏ qua thuộc tính của bảng thì writer và compactor ghi lại file của nhau mãi.
- **Nguồn:** Chris Lu, `a1d3fe236f` (#10772).
- **Test canh giữ:** `TestResolveTableConfigPropertiesWin`, `TestResolveTableConfigIgnoresUnusableValues`.
- **Mức tin cậy:** đã chạy test.

### ICE-31: Thêm cài đặt vào form thì phải tăng version của descriptor

- **Quy tắc:** cài đặt mới có giá trị mặc định giữ nguyên hành vi cũ, và tăng version của descriptor.
- **Lý do:** khi nâng cấp cuốn chiếu, worker cũ gửi lại form cũ. Nếu version bằng nhau, admin lấy form cũ và cài đặt mới biến mất.
- **Nguồn:** Javier de la Torre, `3da9c41404` (#13128).
- **Test canh giữ:** `TestDescriptorIsNotReplacedByAnOlderWorkersForm` (trước `3be0a5c95` mang tên `TestDescriptorWithRowGroupSize...`).
- **Mức tin cậy:** đã chạy test.

### ICE-32: Một bảng hỏng không được chặn các bảng khác

- **Quy tắc:** detection trả các job tìm được kèm lỗi của phần không đọc được. Lỗi đó phải còn thấy ở trạng thái scheduler và ở câu trả lời của nút Run.
- **Lý do:** một bảng không đọc được từng làm mất job của mọi bảng. Khi đã cho đi tiếp, lượt chạy thành công lại xoá `last_detection_error`, nên người vận hành không còn biết có bảng hỏng.
- **Nguồn:** `ab6b9bbaee` (#14562). Phần giữ lỗi trong trạng thái, phần nút Run và phần `DeletedChannels` do Chris Lu bổ sung.
- **Test canh giữ:** `TestScheduledDetectionKeepsThePartialScanError`, `TestSweepPassesOverAChannelItCannotRead`, `TestRowIngestDetectionFailsWithNothingToPropose`.
- **Mức tin cậy:** đã chạy test.

### ICE-33: Tên cột phân vùng có thể đổi nghĩa giữa các spec

- **Quy tắc:** với `where`, chỉ spec hiện tại được báo lỗi khi giá trị sai kiểu. Giá trị của spec cũ khác kiểu thì tính là không khớp.
- **Lý do:** cùng một tên trường có thể là `month()` ở spec cũ và `day()` ở spec mới. Báo lỗi ở spec cũ thì cả job dừng vì dữ liệu cũ hợp lệ.
- **Nguồn:** `1b1dc9009c` (#14274).
- **Test canh giữ:** `TestPartitionPredicateMatchesOlderSpec`, `TestInvalidDateWhere`.
- **Mức tin cậy:** đã chạy test.

### ICE-41: Lần chạy không làm bảng tốt hơn thì không commit và không đề xuất

- **Quy tắc:** trước khi đề xuất và trước khi commit, hỏi kết quả có ít file hoặc ít manifest hơn không. Không ít hơn thì dừng.
- **Lý do:** bảng có số spec bằng `min_manifests_to_rewrite` đủ điều kiện để ghi lại manifest, nhưng mỗi spec chỉ có một manifest nên ghi lại vẫn ra chừng ấy cái. Mỗi lần quét tạo thêm một snapshot mới mà không được gì, và cứ thế mãi.
- **Nguồn:** Javier de la Torre, `d63a600bc` (#15156).
- **Test canh giữ:** `TestManifestsInScopeCountOnlyWhenTheyMerge`.
- **Mức tin cậy:** đã chạy test.

## Tối ưu đã làm, và điều phải giữ

| Tối ưu | Điều không được mất | Nguồn |
| --- | --- | --- |
| Liệt kê mỗi thư mục catalog một lần mỗi lượt quét | Vẫn kiểm tra lại thư mục dùng chung trước khi xoá (ICE-12) | `940ecedbfb` (#13383) |
| Dừng đọc manifest khi đã đủ ngưỡng | Chỉ dừng ở detection, Execute vẫn đọc đủ | `24e2b5447c` (#14275) |
| Sắp xếp bin trên đĩa thay vì trong RAM | Đường dẫn trống phải là thư mục tạm của hệ thống, không phải thư mục đang chạy | `97b54adcf6` (#11112) |
| Gộp file theo thứ tự bound để reader bỏ qua được nhiều hơn | Không dùng cột geometry để xếp thứ tự; file không có bound giữ cách cũ | `0305e837fd` (#11654), `763e2a2090` (#11898) |
| Gom geometry theo đường cong Hilbert, mặc định tắt | Khoá chỉ dùng để xếp thứ tự, không dùng để lọc: khoá tệ chỉ làm chậm, không làm sai | `81f9231e2f` (#13135) |
| Tra cứu file một lần, trả luôn entry | Vẫn thử nguyên văn trước, giải mã sau (ICE-10) | `0d00e92178` (#11978) |
| Một lần gộp có thể ghi ra nhiều file, mỗi lúc giữ một file trong RAM | Nhóm hỏng giữa chừng thì gỡ mọi file nó đã ghi | `47648e60c` (#15153) |
| Bảng có cột geometry: gộp lại cả file đã đủ lớn khi chúng chồng vùng lên nhau | Là một commit riêng, sau lần gộp file nhỏ. Partition có lần gộp thất bại phải nghỉ 6 đến 24 giờ, nếu không lần quét nào cũng đề xuất lại đúng việc đó | `97f314e77` (#15172), `33beab588` (#15251) |

## Cách viết test cho module này

- **Chạy trọn một lượt và so dòng dữ liệu**, không chỉ so "có snapshot mới". Mẫu: `eqdelete_whole_pass_test.go` (`5017a07475`, #13132).
- **Fixture phải phân biệt được giá trị dễ nhầm.** Trong #13132, snapshot ID từng trùng sequence number, nên code đọc nhầm trường vẫn pass. Sau đó snapshot ID được cho đếm lùi.
- **Thử làm hỏng luật rồi xem test có fail không** trước khi tin test đó.
- **Tạo đúng số lượng vượt ngưỡng.** Test retention của #10774 ban đầu có số ancestor bằng đúng số cần giữ, nên không phân biệt được "giữ hết" với "giữ theo cấu hình".

## Test cần chạy khi sửa module

```bash
go vet ./weed/worker/tasks/iceberg && go test ./weed/worker/tasks/iceberg
```

Sửa phần commit hoặc record thì chạy thêm:

```bash
go test ./weed/s3api/s3tables/... ./weed/s3api/iceberg ./weed/admin/plugin
```
