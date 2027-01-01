# Module: Iceberg REST catalog

Phạm vi: `weed/s3api/iceberg`. Đây là lớp HTTP theo chuẩn Iceberg REST, đứng trước S3 Tables. Nó dựng metadata, ghi file metadata, rồi nhờ S3 Tables đổi con trỏ.

- Code đã đối chiếu ở commit `f77631dce9`. Tám commit sau đó của ba module Iceberg đã đọc tới `35ccd279af`, và test của ba module chạy lại ở commit này. Từ `8abc24894` tới `6d3ffdcbf` thư mục này không có commit nào; chỉ thêm phần "Còn hở" ở CAT-02. Từ `732758e71` tới `6d1da2b35` thư mục này có 27 commit: sửa CAT-01, CAT-02, CAT-12, CAT-17, và thêm CAT-25, CAT-26.
- Phần lưu record, quyền và khoá: xem [s3tables.md](s3tables.md).
- Nghĩa của "Mức tin cậy": xem [README](../README.md#mức-tin-cậy).

## Thứ tự của một lần commit

`handleUpdateTable` làm theo thứ tự này, và thứ tự là một phần của thiết kế:

1. Đọc bảng (`GetTable`).
2. Hỏi quyền (`authorizeCommit`) cho đúng vị trí vừa đọc, **trước khi ghi bất cứ gì** và trước khi decode `updates` ([CAT-25](#cat-25-hỏi-quyền-trước-khi-decode-phần-tốn-kém-và-giới-hạn-phần-đó)).
3. Kiểm tra vị trí nằm trong đúng bucket (`confineMetadataLocation`).
4. Đọc metadata hiện tại, so `requirements`, áp `updates`.
5. Manifest thiếu chuẩn chỉ được sửa sau khi biết `updates` áp được ([CAT-12](#cat-12-sửa-hộ-manifest-không-được-làm-hỏng-commit)).
6. Ghi file metadata mới (`stageOwnedMetadata`), tạo mới chứ không ghi đè, kèm token của request.
7. Đổi con trỏ (`UpdateTable`) với version token đã đọc ở bước 1.
8. Catalog từ chối thì xoá file vừa ghi. Thua đua thì quay lại bước 1, hết lượt thì trả 409. Không rõ kết quả thì giữ file ([CAT-02](#cat-02-chỉ-xoá-file-metadata-của-chính-mình)).

## Commit và transaction

### CAT-01: Con trỏ trong catalog quyết định ai thắng

- **Quy tắc:** file metadata tạo bằng exclusive create. Tên `v{N}` đã có thì dùng `v{N}-{uuid}`. Không bao giờ ghi đè.
- **Lý do:** hai engine commit cùng lúc sinh cùng tên file. Trước đây bên thua ghi đè file của bên thắng, rồi dọn dẹp và xoá luôn nó. Còn nếu chỉ từ chối ghi đè mà không có tên dự phòng, một file mồ côi sẽ chặn mọi commit sau của bảng.
- **Nguồn:** Chris Lu, `d044839ab2` (#10775). Ý thứ hai được bổ sung ngay trong lúc review PR đó.
- **Test canh giữ:** `TestSaveMetadataFileExclusiveRefusesToOverwrite`, `TestStageOwnedMetadataFallsBackToAUniqueName`, `TestUpdateTableRejectsLostUpdate`.
- **Mức tin cậy:** đã chạy test.

### CAT-02: Chỉ xoá file metadata của chính mình

- **Quy tắc:** mọi file metadata mới mang một token riêng của request, kể cả ở commit, transaction và sửa view. Mọi chỗ dọn đi qua `discardStagedMetadata`, và chỉ gọi nó khi catalog đã **từ chối** thay đổi (`registrationRefused`). Hàm này giữ file khi token không còn khớp, khi record đang trỏ tới file, hoặc khi file bị Object Lock.
- **Lý do:** đường dẫn có thể đã được dùng lại: bảng bị drop, request khác tạo lại đúng `v1.metadata.json`. Xoá theo tên là xoá file của người thắng. Còn khi mất câu trả lời, record có thể đã trỏ tới file đó.
- **Cái giá:** commit không rõ kết quả để lại một file `v<N>.metadata.json` không ai dùng. Nó không chặn commit sau, và bộ dọn orphan sẽ dọn.
- **Nguồn:** `195f8156de` (#12474) cho lúc tạo; token được thêm ở commit thứ ba của PR, sau khi hai cách trước vẫn còn khe hở. Chris Lu, `d02e3332c` (#15475) cho commit, transaction và view; trước đó ba đường này xoá theo tên. `d9d3dd7ef` (#15474): transaction tra lại bảng mất câu trả lời trước khi hoàn tác các bảng khác.
- **Test canh giữ:** `TestConcurrentCreateTableHasOneWinner`, `TestOverlappingCreatesStageApart`, `TestCreateTableKeepsUnregisteredMetadataFile`, `TestFailedCommitRemovesOnlyItsOwnMetadataFile`, `TestUnansweredCommitKeepsItsMetadataFile`, `TestTransactionFindsAnUnansweredUpdateCommitted`.
- **Mức tin cậy:** đã chạy test.

### CAT-03: Rollback của transaction không được đè commit đến sau

- **Quy tắc:** ghi lại version token của lần đổi con trỏ, và chỉ khôi phục khi token còn đúng. Bảng không khôi phục được thì giữ file và **không** trả 409.
- **Lý do:** 409 nghĩa là "làm lại đi". Nếu một bảng vẫn giữ thay đổi của transaction mà trả 409, client làm lại và áp thay đổi hai lần.
- **Nguồn:** Chris Lu, `4cda7ca0a4` (#13162).
- **Test canh giữ:** `TestARolledBackTransactionNeverOverwritesALaterWrite`, `TestARolledBackTransactionKeepsTheFileOfATableItCannotRestore`.
- **Mức tin cậy:** đã chạy test.
- **Giới hạn đã biết:** transaction nhiều bảng không an toàn khi gateway sập giữa chừng. Tác giả nói rõ điều này ở `1ca628d3e9` (#10066). Chỉ là lời tác giả.

### CAT-04: Mã lỗi quyết định client làm gì tiếp

- **Quy tắc:** lỗi từ manager đi qua `writeManagerError`. Không trả 500 cho một từ chối bình thường. Không trả 200 kèm nội dung rỗng khi thất bại.
- **Lời của lỗi** viết như catalog mẫu của Iceberg, có đủ namespace: `fullName`, `requirementFailedMessage` (`b6b39e8564`, #14657).
- **Lý do:** client coi 500 của commit là "không biết kết quả" (PyIceberg ném `CommitStateUnknownException`), 403 là bị từ chối, 409 là thử lại. Metadata `null` kèm 200 thì không client nào đọc được.
- **Nguồn:** Chris Lu, `9a365549c3` (#11650), `ac6f3c92ef` (#10473), `c191b2fe01` (#10549).
- **Test canh giữ:** `TestDeniedWritesReportForbiddenToReaders`, `TestBuildLoadTableResultNeverReturnsNilMetadata`, `TestErrorMessagesNameWhatTheyRefuse`.
- **Mức tin cậy:** đã chạy test.

### CAT-05: So loại lỗi bằng errors.As và errors.Is

- **Quy tắc:** không ép kiểu trực tiếp lỗi trả về từ `WithFilerClient`.
- **Lý do:** khi mọi filer đều lỗi, lỗi gốc bị bọc thêm một lớp ("all filers failed"). Ép kiểu trực tiếp không khớp và rơi xuống nhánh sai.
- **Nguồn:** Chris Lu, `e744b5f2ee` (#10075).
- **Test canh giữ:** chưa có test riêng cho trường hợp lỗi bị bọc.
- **Mức tin cậy:** đã đọc code.

### CAT-06: Thay đổi phải áp bên trong lần ghi có điều kiện

- **Quy tắc:** với dữ liệu dạng map (thuộc tính namespace), gửi **thay đổi** xuống và áp ngay trong lần compare-and-swap. Không đọc cả map, sửa, rồi ghi lại cả map.
- **Lý do:** hai request sửa hai khoá khác nhau cùng trả 200 nhưng chỉ một thay đổi còn lại.
- **Nguồn:** `8046d5c78a` (#12890). Commit thứ hai của PR vá điều phát sinh: câu trả lời để lộ mọi thuộc tính cho người chỉ có quyền ghi.
- **Test canh giữ:** `TestUpdateNamespacePropertiesKeepsConcurrentUpdate`, `TestUpdateNamespacePropertiesAsksForRetryWhenEveryAttemptLoses`.
- **Mức tin cậy:** đã chạy test.

### CAT-25: Hỏi quyền trước khi decode phần tốn kém, và giới hạn phần đó

- **Quy tắc:** chỉ đọc tên và vị trí từ body để hỏi quyền. Schema, `updates` và `requirements` để sau. Body tối đa 10 MiB, `CheckMetadataNesting` chạy trước khi decode, tối đa 10.000 update, tối đa 1.000 bảng và 256 MiB metadata cho một transaction.
- **Lý do:** iceberg-go giữ tên đầy đủ của mọi cột lồng nhau, nên một body nhỏ có schema lồng sâu tốn bộ nhớ gấp nhiều lần. Trước đây phần này chạy trước khi biết người gọi có quyền.
- **Ngoại lệ phải giữ:** action `remove-*` không tính vào giới hạn, vì client cũ expire mỗi snapshot bằng một action riêng.
- **Nguồn:** Chris Lu, `f9c3f3be1` (#15541), `170afc744` (#15542). Quy tắc chung: [PAT-34](../patterns.md).
- **Test canh giữ:** `TestCommitUpdateLimit`, `TestCheckMetadataNesting`, `TestCommitTransactionLimits`.
- **Mức tin cậy:** đã chạy test.

## Đọc metadata

### CAT-07: Metadata không đọc được thì báo lỗi, không thay bằng bảng rỗng

- **Quy tắc:** file mất, rỗng hoặc không parse được thì load, commit và transaction đều thất bại. Chỉ bảng **chưa từng có** metadata location mới được trả về là bảng rỗng mới.
- **Lý do:** bản thay thế rỗng trông hợp lệ. Client commit lên nó và lịch sử của bảng bị thay bằng lịch sử rỗng.
- **Nguồn:** Javier de la Torre, `edbcc718d3` (#13134).
- **Test canh giữ:** `TestACommitToALocationOnlyTableKeepsItsHistory`, `TestATableStoredWithItsLocationAloneLoadsFromIt`.
- **Mức tin cậy:** đã chạy test.

### CAT-08: Record có thể chỉ có vị trí, không có bản sao metadata

- **Quy tắc:** mọi đường đọc metadata phải xử lý record chỉ có `metadataLocation`: bảng đăng ký từ bản cũ, bảng có metadata quá 10 MB (`MaxRequestBodySize`), file nằm ở remote storage.
- **Lý do:** đọc thẳng bản sao trong record thì các bảng này hiện ra rỗng, với UUID mới mỗi lần load.
- **Nguồn:** `b62bbb99fc` (#12159), Javier de la Torre `edbcc718d3` (#13134). PR đầu tiên phải thêm 5 commit sau khi xong bản vá chính: transaction, name mapping, rollback, metadata quá cỡ.
- **Test canh giữ:** `TestRegisterTableKeepsOversizedMetadataByLocation`, `TestCommitTableOnOversizedRegistration`, `TestRegisteredTableLoadsWithItsMetadata`.
- **Mức tin cậy:** đã chạy test.

### CAT-09: Cache metadata chỉ dùng khi byte giống hệt

- **Quy tắc:** khoá cache chỉ để tìm ứng viên. Chỉ dùng khi byte đang lưu trùng khớp byte đã parse.
- **Lý do:** cùng tên file không bảo đảm cùng nội dung. So byte làm cho kết quả từ cache luôn bằng kết quả parse lại, nên không cần cơ chế làm hết hạn.
- **Nguồn:** Javier de la Torre, `672ba10b2b` (#13129).
- **Test canh giữ:** `TestMetadataCacheHitsOnlyIdenticalBytes`, `TestMetadataCacheSharedEntryUnderConcurrency`.
- **Mức tin cậy:** đã chạy test.

### CAT-10: Bảng phải có một UUID ổn định

- **Quy tắc:** UUID được lưu trong record khi tạo. Không sinh UUID mới khi load.
- **Lý do:** client gửi `assert-table-uuid` với UUID nó vừa đọc. UUID đổi mỗi lần thì không commit nào vào được.
- **Nguồn:** Chris Lu, `ec2889cce2` (#13693).
- **Test canh giữ:** `TestSchemalessTableKeepsItsUUID`, `TestRecordWithoutUUIDKeepsOneUUID`.
- **Mức tin cậy:** đã chạy test.

## Tương thích client

### CAT-11: iceberg-go bỏ trường rỗng, Java thì bắt buộc có

- **Quy tắc:** mọi metadata ghi ra file hoặc trả cho client đi qua `ensureMetadataSpecCompliance`.
- **Lý do:** Java báo lỗi khi thiếu `current-snapshot-id`, `snapshots`, `refs`... ở bảng chưa có snapshot.
- **Nguồn:** qzhello, `69c84801e4` (#9703).
- **Test canh giữ:** `TestEnsureMetadataSpecCompliance_BackfillsMissingFields`, `TestEnsureMetadataSpecCompliance_PreservesExistingFields`.
- **Mức tin cậy:** đã chạy test.

### CAT-12: Sửa hộ manifest không được làm hỏng commit

- **Quy tắc:** việc sửa manifest chưa đúng chuẩn chạy theo kiểu cố hết sức. Sửa xong mà không parse lại được thì bỏ bản sửa và dùng bản gốc. Bản sửa luôn là **file mới** (`repaired-<uuid>-<tên>`), không thay file có sẵn, và chỉ được ghi sau khi biết commit áp được.
- **Lý do:** bản gốc đã parse được, nên thất bại của bước sửa là vấn đề của ta, không phải của client. Bản sửa từng mang tên cố định, nên sửa lại cùng một manifest đè lên bản mà snapshot trước đang dùng, mất cả retention đặt trên nó.
- **Kiểm và đọc bằng cùng một thư viện:** từ `0c8a841a5` (#15497) bước sửa dùng twmb/avro như iceberg-go. Hai thư viện hiểu tên trong schema khác nhau thì phép kiểm bằng cái này không có giá trị với cái kia.
- **Nguồn:** Chris Lu, `923d0bd20c` (#10641), `fed898995` (#15446), `0c8a841a5` (#15497), và chú thích trong `handleUpdateTable`.
- **Test canh giữ:** `TestRepeatedRepairKeepsEarlierCopies`, `TestRefusedCreateOnCommitRepairsNothing`, và các test khác trong `manifest_repair_test.go`.
- **Mức tin cậy:** đã chạy test.

### CAT-13: Spark đánh số cột từ 0

- **Quy tắc:** đọc partition spec và sort order của request tạo bảng dưới dạng `UnboundPartitionSpec` và `UnboundSortOrder`.
- **Lý do:** ID trong request tạo bảng chỉ là giữ chỗ, catalog mới là nơi cấp ID. Dạng đã gắn (bound) đòi ID dương nên từ chối mọi bảng phân vùng theo cột đầu.
- **Nguồn:** `937633a77d` (#12072).
- **Test canh giữ:** `TestNewTableMetadataResolvesZeroBasedSourceIDs`, `TestCreateTablePartitionedByFirstColumn`.
- **Mức tin cậy:** đã chạy test.

### CAT-14: Trino kiểm tra thư mục trống trước khi tạo bảng

- **Quy tắc:** namespace trả về `location` mặc định khi chưa có, để Trino hoãn lệnh tạo tới lúc commit.
- **Lý do:** không có `location`, Trino gọi tạo bảng ngay, catalog ghi `v1.metadata.json`, rồi Trino thấy thư mục không trống và báo lỗi. Bản vá đầu dọn thư mục trước khi tạo, và việc dọn này bị bỏ ngay trong cùng PR.
- **Nguồn:** Chris Lu, `2818251dd5` (#9077), `f50917224a` (#9246).
- **Test canh giữ:** `TestTrinoIssue9074CTASFreshTable` (cần Trino, chạy ở CI).
- **Mức tin cậy:** đã đọc code. Hành vi của Trino: chỉ là lời tác giả.

### CAT-15: OAuth hết hạn phải trả 401, và vẫn chưa đủ

- **Quy tắc:** request có Bearer token hỏng thì trả 401, không rơi xuống bộ xác thực S3. Ngoại lệ duy nhất là cụm chưa có identity nào, xem CAT-22. Endpoint token phải hỗ trợ token exchange.
- **Lý do:** trả 501 thì client dùng token chết mãi. Sửa thành 401 rồi, client Java vẫn không lấy lại token, vì nó làm mới bằng token exchange. Phải đọc code của client mới thấy.
- **Nguồn:** `c968084b34` (#11242), qua ba lần sửa trong cùng PR.
- **Test canh giữ:** `TestTokenExchangeLiveSubject`, `TestTokenExchangeExpiredWithinGrace`.
- **Mức tin cậy:** đã chạy test.

### CAT-22: Cụm chưa có identity thì Bearer token không có nghĩa

- **Quy tắc:** khi server S3 không kiểm tra credential (`AuthEnabled` là false), catalog bỏ qua header Bearer và để bộ xác thực S3 quyết định. Có identity rồi thì token hỏng vẫn là 401.
- **Lý do:** PyIceberg gửi `Authorization: Bearer None` khi người dùng không cấu hình xác thực. Cổng S3 nhận request đó, còn catalog từng trả 401, nên PyIceberg không dùng được cụm mới dựng nếu không cấu hình thêm.
- **Nguồn:** Yip Leo, `6c8ff03071` (#14646). Lance namespace đã làm vậy từ trước.
- **Test canh giữ:** `TestIcebergAuthIgnoresBearerOnlyWhileS3AuthIsOff`, thử cả hai trạng thái.
- **Mức tin cậy:** đã chạy test.

### CAT-23: Danh sách rỗng khác với namespace không tồn tại

- **Quy tắc:** list bảng, view hoặc namespace con mà ra rỗng thì hỏi thêm `refuseMissingNamespace`, và trả 404 `NoSuchNamespaceException` nếu namespace không có.
- **Lý do:** gõ sai tên từng nhận 200 kèm danh sách rỗng, trông như namespace trống. S3 Tables API vẫn giữ cách trả lời cũ, chỉ Iceberg REST đổi.
- **Hai trường hợp dễ sót:** namespace cha chưa từng được tạo nhưng có con thì vẫn list được, và trang sau của một danh sách có thể rỗng dù trang trước có dữ liệu.
- **Nguồn:** Yip Leo và Chris Lu, `1f2f2ab8cc` (#14656). Xem thêm [REG-19](../fix-regressions.md).
- **Test canh giữ:** `TestListingUnderAMissingNamespaceIs404`.
- **Mức tin cậy:** đã chạy test.

## Credential cấp cho client

### CAT-16: Không quảng bá endpoint khi không có credential

- **Quy tắc:** client xin `vended-credentials` mà ta không cấp được thì không trả `config` nào về endpoint.
- **Lý do:** client dựng credential từ `config` và bỏ credential của chính nó. Có endpoint mà không có khoá thì mọi file đều 403.
- **Nguồn:** Chris Lu, `d448e9db7b` (#10570). Lỗi này phát sinh từ #9109, bản thêm endpoint vào câu trả lời.
- **Test canh giữ:** `TestBuildFileIOConfigWithholdsEndpointFromCredentialVendingClients`.
- **Mức tin cậy:** đã chạy test.

### CAT-17: Credential cấp ra chỉ bằng quyền của người gọi

- **Quy tắc:** người chỉ có quyền đọc nhận phiên chỉ đọc. Phiên bị giới hạn trong prefix của bảng. Vị trí có `*` hoặc `?` thì không cấp. Bảng Lance không được cấp quyền ghi qua đường Iceberg. Có `Deny` cho `s3tables:GetTableData` thì không cấp gì, có `Deny` cho `s3tables:PutTableData` thì chỉ cấp quyền đọc.
- **Lý do:** credential đi thẳng vào S3, không quay lại catalog để hỏi quyền nữa.
- **Nguồn:** Chris Lu, `7522e17b6d` (#10777), `8d2b417c69` (#11859), `8f4663f516` (#13159), `b7ba54385` (#15464).
- **Chỉ `Deny` được tính, không đòi `Allow`:** policy đang dùng chỉ có `GetTable` và `UpdateTable`, nên đòi thêm hai quyền mới sẽ lấy mất credential của người đang dùng.
- **Test canh giữ:** `TestVendedCredentialsFollowADenyOnTheData`, `TestBuildFileIOConfigVendingReadOnlyUnlessCanWrite`, `TestTablePrefixSessionPolicyReadOnly`, `TestIcebergRESTKeepsOffLanceTables`.
- **Mức tin cậy:** đã chạy test.

### CAT-18: Câu trả lời có credential không được cache

- **Quy tắc:** trả `Cache-Control: no-store` khi có credential, và `Vary` theo mọi header làm đổi câu trả lời.
- **Lý do:** cache HTTP đứng trước catalog có thể đưa phiên của người này cho người khác.
- **Nguồn:** Javier de la Torre, `aa006fa228` (#13137), `442e0a24c6` (#13138).
- **Test canh giữ:** `TestVendedLoadAnswerIsNoStore`, `TestWriteLoadResultVariesOnTheDelegationHeader`.
- **Mức tin cậy:** đã chạy test.

### CAT-21: Trust policy của role cấp credential được xét với điều kiện của request

- **Quy tắc:** đường nào cấp credential cũng phải đưa các khoá của request (IP nguồn, tên phiên, thời hạn được xin) vào context trước. Hai cổng Iceberg và Lance làm việc này bằng middleware `WithTrustConditions`.
- **Lý do:** trust policy được xét hai lần, ở IAM manager rồi ở STS service, và cả hai phải thấy cùng một request. Thiếu khoá thì role có `Condition` từ chối mọi người, còn điều kiện dạng `...IfExists` thì cho qua tất cả.
- **Khi nâng cấp:** trước bản này, `Condition` của câu Allow cho credential bị bỏ qua. Role đang chạy với điều kiện sai sẽ thôi cấp credential.
- **Kèm theo:** thao tác nội bộ của S3 Vectors không xin credential nữa, và khai báo bảng Lance vẫn thành công khi việc cấp credential bị từ chối.
- **Nguồn:** Yip Leo và Chris Lu, `bb34cea1ad` (#14570).
- **Test canh giữ:** `TestVendingFollowsTheConditionsOfTheTrustPolicy`, `TestCredentialsTrustPolicySeesTheRequestedDuration`, `TestDescribeTableInternalVendsNothing`, `TestDeclareAnswersWithoutCredentialsWhenTheVendIsRefused`.
- **Mức tin cậy:** đã chạy test.

### CAT-26: Credential chết cùng bảng mà nó được cấp cho

- **Quy tắc:** phiên cấp cho client ghi tên, thời điểm tạo và vị trí của bảng hoặc view. Mỗi request S3 dùng phiên đó tra lại record. Bảng mất thì request bị từ chối, đổi tên thì phiên vẫn dùng được.
- **Lý do:** phiên chỉ bị giới hạn theo prefix. Drop bảng rồi tạo bảng khác ở cùng chỗ thì credential cũ đọc ghi được bảng mới cho tới khi hết hạn.
- **Ngoại lệ phải giữ:** GET và HEAD sau khi drop trả 404 `NoSuchKey`, không phải 403, vì `DROP TABLE ... PURGE` của Spark còn tìm file metadata sau khi drop.
- **Chi phí:** mỗi request thêm một lần tra filer.
- **Nguồn:** Chris Lu, `bf3994507` (#15482).
- **Test canh giữ:** `TestVendedSessionEndsWithItsTable`, `TestVendedSessionOfAnUnreadableTable`.
- **Mức tin cậy:** đã chạy test.

## Tạo và gỡ bảng, view

### CAT-19: Ghi file trước, đăng ký record sau

- **Quy tắc:** file metadata phải nằm trên filer trước khi record trỏ tới nó xuất hiện.
- **Lý do:** đăng ký trước rồi sập giữa chừng để lại view trỏ vào chỗ trống. Rollback theo tên thì có thể gỡ nhầm view của request khác.
- **Nguồn:** Chris Lu, `df1329fbab` (#14058). Bản `0403e47ef6` (#10069) làm theo thứ tự ngược lại.
- **Test canh giữ:** `TestCreateViewStoresTheMetadataFileBeforeTheViewIsVisible`, `TestCreateViewThatFailsKeepsAnotherRequestsView`.
- **Mức tin cậy:** đã chạy test.

### CAT-20: Tên đã có thì trả 409

- **Quy tắc:** tạo bảng hoặc view trùng tên trả 409, kể cả khi thua đua giữa hai request.
- **Lý do:** trả 200 kèm định nghĩa cũ thì client tưởng định nghĩa mới đã được áp.
- **Nguồn:** `195f8156de` (#12474) cho bảng, `052ff210c0` (#14376) cho view.
- **Test canh giữ:** `TestCreateTableOnExistingTableIsConflict`, `TestCreateViewThatLosesTheRaceIsRefused`.
- **Mức tin cậy:** đã chạy test.

### CAT-24: DROP TABLE xoá dữ liệu dù client không yêu cầu PURGE, và đây là hành vi được chấp nhận

- **Hành vi:** catalog không đọc tham số `purgeRequested` của chuẩn REST (mặc định `false`). Mọi lệnh drop đều xoá các file mà bảng đã ghi, và drop view xoá file metadata của view. Nếu vị trí của bảng chứa file cũ hơn bảng thì cả vị trí đó được giữ lại (#12953).
- **Quyết định (30/12):** chủ fork không sửa hành vi này và đã đóng PR 65 ở fork. Mỗi engine gửi tham số này một cách khác nhau, nên việc triển khai và bảo trì tính tương thích khá khó khăn. Ví dụ theo mô tả của PR 65: Spark mặc định không gửi tham số này kể cả với `DROP TABLE … PURGE`, rồi tự xoá file. Một ghi chú trong wiki là đủ để người vận hành nắm được.
- **Cách tránh bằng vận hành:** thêm câu `Deny` cho `s3tables:DeleteTable` vào policy của table bucket hoặc của bảng. Lệnh drop khi đó nhận 403 và file còn nguyên. Admin không bị câu `Deny` này chặn (`adminCaller`).
- **Nguồn:** `handleDropTable` ở `ee4c327c7d`, PR 65 ở fork, và một test tạm đã xoá sau khi chạy: drop không có tham số và drop với `purgeRequested=false` đều trả 204 và mất file, còn drop khi có câu `Deny` trả 403 và giữ file.
- **Test canh giữ:** `TestDropStagedTablePurgesFilesWrittenBeforeItsCommit`, `TestDropTableKeepsOlderFilesAtItsLocation`.
- **Mức tin cậy:** đã chạy test.

## Tối ưu đã làm, và điều phải giữ

| Tối ưu | Điều không được mất | Nguồn |
| --- | --- | --- |
| Parse mỗi phiên bản metadata một lần | Kết quả bằng parse lại (CAT-09) | `672ba10b2b` (#13129) |
| `?snapshots=refs` trả ít snapshot hơn | Chỉ áp cho load, không áp cho câu trả lời của create | `ec37ef5aaa` (#10776) |

## Test cần chạy khi sửa module

```bash
go vet ./weed/s3api/iceberg && go test -race ./weed/s3api/iceberg
```

Sửa đường commit, tạo hoặc gỡ bảng thì chạy thêm:

```bash
go test ./weed/s3api/s3tables/... ./weed/worker/tasks/iceberg
```
