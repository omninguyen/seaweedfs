# Module: S3 Tables

Phạm vi: `weed/s3api/s3tables`, gồm cả row ingestion (`rowchannel`, `rowingest`). Đây là nơi giữ record của bucket, namespace, bảng và view, và là lớp quyết định quyền. Iceberg REST, Lance, S3 Vectors và worker đều đi qua đây.

- Code đã đối chiếu ở commit `f77631dce9`. Tám commit sau đó của ba module Iceberg đã đọc tới `35ccd279af`, và test của ba module chạy lại ở commit này. Đọc lại ở `8abc24894`: thêm S3T-31. Đọc lại ở `6d3ffdcbf`: sửa S3T-16 và S3T-31. Từ `732758e71` tới `6d1da2b35` thư mục này có 45 commit: sửa S3T-02, S3T-08, S3T-11, S3T-13, S3T-15, S3T-16, S3T-31, và thêm S3T-32 đến S3T-35.
- Nghĩa của "Mức tin cậy": xem [README](../README.md#mức-tin-cậy).

## Mô hình dữ liệu

- Một bảng, view hoặc namespace là **một thư mục trên filer**, và record của nó là các extended attribute trên thư mục đó. Thư mục trống vẫn có thể là một bảng đang sống.
- Tên bảng và nơi chứa file là **hai thứ khác nhau**. Đổi tên chỉ chuyển record, file ở lại chỗ cũ.
- Filer khoá theo **từng đường dẫn**. Không có transaction trải qua hai thư mục, nên các thao tác nhiều bước phải tự claim.

## Ghi vào record

### S3T-01: Mọi lần ghi record của bảng đi qua một hàm

- **Quy tắc:** dùng `MutateCatalogEntry`. Không gọi `UpdateEntry` hay `CreateEntry` trực tiếp lên thư mục bảng.
- **Lý do:** hàm này chọn đúng đường ghi (có khoá bảng hay không), so điều kiện và thử lại. Writer đi đường khác có thể ghi đè commit của worker row ingestion.
- **Nguồn:** Chris Lu, `6df8439015` (#13672), và thiết kế trong `row-ingestion.md` (mục "Every catalog writer goes through one mutation").
- **Test canh giữ:** `TestCatalogWritesGoThroughTheMutation` quét mã nguồn và fail khi có writer mới đi đường khác.
- **Mức tin cậy:** đã chạy test.

### S3T-02: So toàn bộ attribute, không chỉ attribute mình sửa

- **Quy tắc:** điều kiện của lần ghi gồm mọi attribute đã đọc (`snapshotExtended`).
- **Lý do:** lần ghi thay cả entry. Chỉ so metadata thì policy hoặc tag vừa được ghi xen vào bị trả về giá trị cũ mà không ai biết.
- **So attribute vẫn chưa đủ cho bucket:** từ `795142917` (#15569), entry của bucket được sửa qua `filer_pb.MutateEntry`, so cả entry. So attribute đã đọc thì sót policy đầu tiên vừa được đặt, quota và tag, vì chúng chưa có lúc đọc hoặc không nằm trong attribute.
- **Nguồn:** Chris Lu, `d044839ab2` (#10775), bổ sung trong lúc review; `795142917` (#15569).
- **Test canh giữ:** `TestUpdateTableRejectsLostUpdate`, `TestUpdateTableRejectsWhenTheAuthorizingPolicyChanges`, `TestTableBucketPolicyKeepsTheSettingsMadeMeanwhile`.
- **Mức tin cậy:** đã chạy test.

### S3T-03: Ghi lên đúng record đã được cấp quyền

- **Quy tắc:** giữa lúc xét quyền và lúc ghi, record có thể đã bị xoá và tạo lại bởi chủ khác. So `CreatedAt` hoặc snapshot đã xét quyền, sai thì trả 409.
- **Lý do:** nếu không, quyền trên bucket cũ được dùng để sửa policy, tag hoặc xoá bucket mới cùng tên.
- **Nguồn:** `4850def831` (#12328) cho bảng, view, namespace. Chris Lu bổ sung ngay hôm đó: `66a6598fdd` (#12329) cho bucket, `7298b4ed37` (#12331) cho xoá namespace.
- **Test canh giữ:** `TestUpdateViewSparesARecreatedView`, `TestBucketWritesSpareARecreatedBucket`, `TestDeleteNamespaceSparesARecreatedNamespace`.
- **Mức tin cậy:** đã chạy test.

### S3T-04: Đọc một entry một lần cho mỗi request

- **Quy tắc:** lấy owner, policy và tag từ cùng một lần đọc entry.
- **Lý do:** đọc từng attribute riêng có thể ghép policy lúc trước với tag lúc sau. Request được cho qua dù không có thời điểm nào record cho phép nó. Giảm số lần gọi filer chỉ là lợi ích phụ.
- **Nguồn:** `da6ed6b216` (#13743).
- **Test canh giữ:** `TestTableWritesDecideOnOneRead`, `TestTableWritesLookUpEachEntryOnce`.
- **Mức tin cậy:** đã chạy test.

### S3T-05: Tạo mới bằng một lần exclusive create kèm đủ attribute

- **Quy tắc:** tạo bucket, namespace và cả thư mục cha còn thiếu bằng exclusive create. Không "kiểm tra rồi tạo".
- **Lý do:** `CreateEntry` thường sẽ thay entry đang có. Người thua đua từng xoá mất record, kể cả owner, của người thắng.
- **Nguồn:** Chris Lu, `a724f4296c` (#11872) cho bucket và namespace, `aa901b7ac7` (#12600) cho thư mục cha.
- **Test canh giữ:** `TestCreateTableBucketLostRaceKeepsTheFirstCreate`, `TestEnsureDirectoryKeepsADirectoryCreatedSinceTheLookup`.
- **Mức tin cậy:** đã chạy test.

### S3T-06: Hai thao tác trên hai thư mục thì mỗi bên ghi trước, đọc sau

- **Quy tắc:** xoá namespace claim record trước khi quét con. Tạo bảng ghi record có dấu "create", rồi đọc lại namespace, rồi mới bỏ dấu. Xoá bucket và tạo namespace cũng theo cặp này.
- **Lý do:** filer không khoá chung hai đường dẫn. Nếu cả hai bên kiểm tra trước rồi ghi, cả hai cùng thành công và bảng biến mất. Theo thứ tự này, tệ nhất là cả hai cùng thất bại.
- **Nguồn:** `eba2cb926d` (#12239), `d6ec6bc4e7` (#12307).
- **Test canh giữ:** `TestCreateBetweenNamespaceScanAndDeleteBacksOut`, `TestCreatesRefusedInClaimedNamespace`, `TestCreateNamespaceRefusedInClaimedBucket`.
- **Mức tin cậy:** đã chạy test.

### S3T-07: Record đang làm dở phải vô hình, và claim phải được gỡ

- **Quy tắc:** record còn dấu "create" không hiện khi đọc hay liệt kê. Thao tác thất bại phải gỡ claim, có thử lại. Mọi lần ghi khác lên record đang bị claim trả 409.
- **Lý do:** báo cho client về một bảng có thể bị rút lại là sai. Claim bị bỏ lại thì chặn mọi thao tác sau.
- **Nguồn:** `eba2cb926d` (#12239), `d6ec6bc4e7` (#12307), `205850c9d0` (#14321).
- **Test canh giữ:** `TestCreateConfirmingUnderANamespaceClaimBacksOut`.
- **Mức tin cậy:** đã chạy test.

## Vị trí file và việc xoá

### S3T-08: Xoá bảng chỉ xoá file của bảng đó

- **Quy tắc:** trước khi xoá đệ quy, kiểm tra thư mục dữ liệu không phải là record khác, không nằm trong record khác, không phải thư mục cha, và giữ lại file có trước khi bảng được tạo (`DirHoldsFiles`).
- **Lý do:** vị trí do người gọi khai. Trỏ nó sang bảng của người khác rồi drop là xoá được dữ liệu của họ.
- **Nguồn:** bốn lần vá: `1c5f8244a4` (#10091) chặn thư mục cha, `ab8b34720a` (#10986) chặn record khác, `85f04b54fd` chặn thư mục nằm bên trong record khác, `763c3d1bdf` (#12953) giữ file có trước. Đều của Chris Lu.
- **Kiểm một lần trước khi xoá là chưa đủ:** từ `4c1def8a9` (#15489) mỗi lần drop có claim riêng, kiểm lại record của mình và các record khác dưới claim đó, rồi mới xoá (`purgeRecordRoot`). Trước đó hai lần drop chồng nhau, hoặc một rename tới đúng thư mục đó, làm mất file của bảng khác. `65c1a8852` (#15487): vị trí không được cấp trong lúc một rename hoặc một lần dọn đang giữ nó.
- **Test canh giữ:** `TestOverlappingDropsKeepTheNextOwnersFiles`, `TestDropKeepsARecordWrittenOntoItsLocation`, `TestRenameRefusesAnotherRecordsDirectory`, `TestDeleteTableRefusesAncestorDataPath`, `TestDeleteTableRefusesLiveSiblingDataPath`, `TestDeleteTableRefusesNestedSiblingDataPath`.
- **Mức tin cậy:** đã chạy test.

### S3T-09: Một thư mục thuộc về một record

- **Quy tắc:** từ chối tạo, đăng ký, sửa hoặc đổi tên khi vị trí nằm tại, dưới hoặc trên thư mục của record khác. Bảng không khai vị trí thì nhận `<tên>-<uuid>`. Thư mục gốc của bảng không đổi được sau khi tạo.
- **Lý do:** đây là cách sửa ở gốc cho cả S3T-08. Không còn hai record dùng chung thư mục thì không còn chuyện xoá nhầm, cấp nhầm credential hay dọn nhầm orphan.
- **Nguồn:** Chris Lu, `5b1450b06b` (#12473), `4f24b756ba` (#12475), `79b4a8ab31` (#13156), `8bb5c069ec` (#13160).
- **Test canh giữ:** `TestLocationOwnedByOneRecord`, `TestCreateTableWithoutLocationUsesItsOwnDirectory`, `TestUpdateCannotMoveATablesRoot`.
- **Mức tin cậy:** đã chạy test.
- **Ngoại lệ phải giữ:** bảng đổi tên sang namespace khác vẫn được commit vào thư mục cũ của nó (`2143761319`, #12515). Lance giữ thư mục theo tên. Bảng tạo từ bản cũ vẫn dùng thư mục theo tên.

### S3T-10: Kiểm tra vị trí ở cả nơi lưu lẫn nơi dùng

- **Quy tắc:** `ValidateMetadataLocation` khi lưu record, `confineMetadataLocation` khi đọc ra để ghi file.
- **Lý do:** record lưu từ bản cũ chưa được kiểm tra. Chặn ở nơi lưu không cứu được dữ liệu đã nằm sẵn.
- **Nguồn:** Chris Lu, `bea10e269f` (#11292), và `6f93f87446` siết thêm: vị trí phải nằm trong namespace của người gọi.
- **Test canh giữ:** `TestValidateMetadataLocation`, `TestCommitTableRejectsStoredTraversalLocation`.
- **Mức tin cậy:** đã chạy test.

### S3T-11: Xoá namespace không được xoá dữ liệu của bảng đã đổi tên

- **Quy tắc:** còn file dưới namespace thì giữ thư mục, chỉ gỡ record. Tạo lại namespace thì nhận lại thư mục đó. Không xoá đệ quy: gỡ từng thư mục, và chỉ khi nó rỗng và còn như lúc quét.
- **Lý do:** bảng đổi tên sang nơi khác để file lại dưới namespace cũ. File cũng có thể tới **sau** lần quét: một lần upload, hoặc một rename vừa xong.
- **Chỗ đã sót:** record chưa làm xong bị bỏ qua khi quét, nên file nằm dưới nó bị xoá theo (`8251d0efd`, #15336).
- **Nguồn:** `a94edebf00` (#12276); Chris Lu, `e92d17e5e` (#15488).
- **Test canh giữ:** `TestDeleteNamespaceKeepsAFileUploadedAfterTheScan`, `TestDeleteNamespaceKeepsDataUnderAnUnfinishedRecord`, `TestDeleteNamespaceKeepsRenamedTableData`, `TestDeleteTableBucketRefusesOrphanData`.
- **Mức tin cậy:** đã chạy test.

### S3T-12: Bộ dọn thư mục trống của filer phải nhận ra record

- **Quy tắc:** thư mục có attribute với tiền tố `ExtS3TablesPrefix` không bao giờ là "thư mục trống". Thư mục được tạo lại thì huỷ lịch dọn cũ.
- **Lý do:** drop bảng, đổi tên bảng khác vào tên đó, hai phút sau bộ dọn xoá thư mục mới. Bảng còn trong danh sách mà mất record.
- **Nguồn:** Chris Lu, `86761cc7d5` (#11102).
- **Test canh giữ:** `TestEmptyFolderCleaner_executeCleanup_skipsCatalogEntry`, `TestEmptyFolderCleaner_OnCreateEvent_cancelsCleanupForRecreatedDirectory`.
- **Mức tin cậy:** đã chạy test.

### S3T-30: Client đưa file metadata của nó thì phải chứng minh file thuộc bảng này

- **Quy tắc:** `UpdateTableMetadataLocation` chỉ nhận file nằm ngay trong thư mục `metadata/` của bảng, đọc được, là metadata Iceberg, có đúng vị trí và đúng UUID của bảng. Phải kèm `versionToken` hiện tại. Bản sao metadata trong record bị bỏ, để lần load sau đọc file mới.
- **Lý do:** thao tác này đổi con trỏ sang file do client tự ghi. Nhận nhầm file là bảng đổi danh tính hoặc trỏ sang dữ liệu của bảng khác.
- **Quyền riêng:** hỏi `s3tables:UpdateTableMetadataLocation`, không dùng chung `s3tables:UpdateTable`. Policy chỉ ghi `s3tables:UpdateTable` thì không có quyền này; `s3tables:*` thì có.
- **Nguồn:** Yip Leo và Chris Lu, `58b012fc8e` (#14662). Ba lỗ tìm ra trong lúc làm: xem [REG-20](../fix-regressions.md).
- **Test canh giữ:** `TestUpdateTableMetadataLocation`, `TestUpdateTableMetadataLocationPermission`, `TestRouting_UpdateTableMetadataLocationRESTReachesS3Tables`.
- **Mức tin cậy:** đã chạy test.

## Quyền

### S3T-13: Hỏi quyền trước khi ghi, và trước khi để lộ có hay không

- **Quy tắc:** xét quyền trước mọi lần ghi file. Người không có quyền nhận cùng một câu trả lời cho mục có thật, mục không có và mục hỏng.
- **Lý do:** ghi trước rồi mới từ chối thì người không có quyền vẫn khiến server tạo và xoá file. Trả khác nhau thì họ dò được tên.
- **Nguồn:** `28862c866e` (#10991), `8c3d8fcea0` (#11905), `4bdbfbaaa8` (#11912) của Chris Lu; `917b6f4afd` (#11891) của Javier de la Torre. Policy, maintenance và sửa view mới theo quy tắc này từ `4ac65ea2b` (#15300).
- **Test canh giữ:** `TestRefusalIsTheSameInEveryState`, `TestCommitDeniedBeforeStagingMetadata`, `TestAbsentListTargetsMatchDeniedAnswers`, `TestAbsentTagTargetDenySurvivesForeignAccountARN`.
- **Mức tin cậy:** đã chạy test.

### S3T-14: Người đọc được thì phải nhận 403, không phải 404

- **Quy tắc:** ghi bị từ chối mà người gọi có quyền đọc mục đó thì trả 403.
- **Lý do:** che giấu bằng 404 chỉ có nghĩa với người không nhìn thấy mục. Với người vừa load bảng, 404 làm client tưởng bảng đã mất.
- **Nguồn:** Chris Lu, `9a365549c3` (#11650). Sửa hệ quả của `4ec564469a` (#11365), bản đổi mọi từ chối thành "không có".
- **Test canh giữ:** `TestDeniedWritesReportForbiddenToReaders`, `TestDeniedTableWritesDoNotRevealViews`.
- **Mức tin cậy:** đã chạy test.

### S3T-15: Deny luôn thắng, ở mọi thao tác

- **Quy tắc:** xét Deny ở mọi tầng policy (bảng, namespace, bucket, IAM) trước khi xét owner và Allow. Thao tác mới phải gọi `deniedByPolicy`, và so Deny với **cả hai** ARN: của bucket và của bảng (với lệnh tạo hoặc đổi tên là ARN mà mục sẽ có).
- **Lý do:** các tầng từng được ghép kiểu "một nơi cho là đủ". Allow ở bucket gỡ được Deny đang bảo vệ bảng.
- **Nguồn:** Chris Lu, `00804b32fa` (#11772), rồi `e7923c14d1` (#11825) cho các thao tác bị bỏ sót: maintenance, policy, tag. `66a10933d` (#15374): trước đó mỗi thao tác chỉ so với một trong hai ARN, nên cùng một Deny chặn thao tác này mà bỏ qua thao tác kia.
- **Khi nâng cấp:** Deny đã lưu có thể chặn nhiều thao tác hơn, kể cả của chủ bucket.
- **Test canh giữ:** `TestBucketPolicyDenyOnEntryARN`, `TestCheckTableOrBucketPermissionDenyVeto`, `TestTablePolicyDenyProtectsPolicyOps`, `TestTablePolicyDenyCoversTagAndMaintenanceOps`.
- **Mức tin cậy:** đã chạy test.

### S3T-16: Policy không hiểu được thì nghiêng về phía an toàn

- **Quy tắc:** từ chối khi lưu policy có condition không dùng được. Policy đã lưu sẵn mà không hiểu được thì Allow không cấp quyền, Deny vẫn chặn.
- **Lý do:** condition trên khoá không bao giờ có giá trị thì Deny không bao giờ chạy. `NaN` qua được `ParseFloat` nhưng mọi phép so với nó đều sai.
- **Cũng áp dụng cho trường `Not*`:** PR 92 của fork (`15b6d48b03`, tạm đóng, chưa vào master) từ chối `NotPrincipal`, `NotAction`, `NotResource` khi lưu. Commit đầu chỉ chặn lúc lưu nên policy có sẵn vẫn mở quyền, commit sau mới xử lý theo quy tắc này. Bài học: chặn ở nơi lưu thì phải hỏi luôn dữ liệu đã nằm sẵn, xem S3T-10.
- **Đã sửa khi lưu, từ `1bdd649f1` (#15073):** `CheckPolicyElements` từ chối mọi phần tử mà code không đọc, gồm `NotPrincipal`, `NotAction`, `NotResource` và chữ viết sai như `Conditions`. `db1830c0b` (#15108) từ chối thêm policy có hai `Statement`, vì trước đó cái đầu bị bỏ.
- **Policy đã lưu từ trước, đã sửa ở `1ac39999c` (#15350):** Deny có `NotPrincipal`, `NotAction` hoặc `NotResource` được áp, còn Allow như vậy không cấp quyền. Trước đó chúng được đọc như không có trường đó: Allow cấp cả phần cần loại trừ, và Deny không chặn ai.
- **Policy không đọc được thì từ chối mọi người trừ admin** cho tới khi được thay (`ad8c55d25`, #15499). Trước đó nó bị bỏ qua cùng với Deny của nó ([PAT-35](../patterns.md)).
- **Khoá mà request không có giá trị:** coi là vắng, và nhận toán tử có hậu tố `IfExists` (`78e38ab75`, #15490). Biến trong policy bị từ chối khi lưu; với policy đã lưu, Deny có biến khớp mọi chữ, còn Allow có biến không cấp quyền (`c82b844b8`, #15559).
- **PR 92 của fork không còn cần:** upstream đã sửa cả hai phía, khi lưu và khi đọc.
- **Nguồn:** `15ff5c113a` (#12389); Chris Lu cho bốn commit ở trên.
- **Test canh giữ:** `TestStoredPolicyWithNegatedElements`, `TestConditionOnKeyWithoutValue`, `TestTablePolicyVariables`, `TestPutPolicyRejectsUnusableCondition`, `TestStoredKeylessAllowDoesNotGrant`, `TestValidatePolicyDocumentRejectsUnknownElements`.
- **Mức tin cậy:** đã chạy test.

### S3T-17: Giá trị do token khai không được đóng vai giá trị của hệ thống

- **Quy tắc:** khoá condition thuộc về catalog và request chỉ lấy từ catalog và request. Header nội bộ như `s3-account-id` phải bị xoá khỏi request từ ngoài.
- **Lý do:** token OIDC có claim tên `aws:RequestTag/env` từng thoả được policy đòi tag đó.
- **Nguồn:** Chris Lu, `7be8e77c3b` (#13674), `0ca1c19821` (#11381).
- **Test canh giữ:** `TestAuthorizeIAMActionIgnoresClaimedTags`, `TestSignedAccountHeaderDoesNotReachHandler`.
- **Mức tin cậy:** đã chạy test.

### S3T-18: Danh tính OIDC gồm cả issuer

- **Quy tắc:** owner là hash của `(sub, iss)`. Owner kiểu cũ (chỉ có `sub`) chỉ được nhận lại khi chỉ có một issuer được tin. Không liệt kê được issuer thì coi như không có.
- **Lý do:** hai nhà cung cấp có thể cấp cùng một `sub`. Danh sách thiếu mà coi là đủ thì người của issuer A nhận được bảng của issuer B.
- **Nguồn:** Chris Lu, `446e6f3444` (#11774), siết lại ở `8c55425d55` (#11808).
- **Test canh giữ:** các test trong `handler_sts_legacy_owner_test.go`.
- **Mức tin cậy:** đã đọc code.

### S3T-19: Khoá bị giới hạn không mang quyền của người cấp

- **Quy tắc:** giới hạn hành động của service account được xét ở **mọi** đường cấp quyền: owner, admin, resource policy, IAM policy.
- **Lý do:** đường S3 đã xét giới hạn này, nhưng catalog thì chưa, nên khoá hẹp của admin làm được mọi thứ trên bảng.
- **Nguồn:** Chris Lu, `a35658b9f2` (#14069).
- **Test canh giữ:** `TestServiceAccountBoundaryOnEveryOperation`, `TestServiceAccountBoundaryIsNotAdmin`.
- **Mức tin cậy:** đã chạy test.

### S3T-20: Mặc định mở chỉ dành cho hệ thống chưa cấu hình

- **Quy tắc:** `defaultAllowFor` chỉ trả đúng khi request không gắn với danh tính nào. Danh tính anonymous được cấu hình thì xét như mọi danh tính khác.
- **Lý do:** anonymous từng được cho qua hết trên catalog dù cấu hình chỉ cho đọc.
- **Nguồn:** Chris Lu, `d15396fc4d` (#12056).
- **Test canh giữ:** `TestDefaultAllowForOnlyAppliesWithoutResolvedIdentity`.
- **Mức tin cậy:** đã chạy test.

### S3T-31: Allow nêu ARN thì phải khớp ARN của người gọi, không khớp theo tên

- **Quy tắc:** policy nêu người dùng bằng ARN chỉ cấp quyền khi ARN đó khớp ARN mà server biết về người gọi (`PrincipalArn`). Từ `1d2a33044` (#15491), phép khớp dùng chung hàm với bucket policy của S3, nên nhận cả wildcard, và Deny nêu được cả account. Thao tác mới phải truyền `PrincipalArn` vào bước xét quyền.
- **Lý do:** tài liệu hướng dẫn viết Principal bằng ARN, nhưng trước đây chỉ tên trần mới khớp Allow, nên policy viết đúng tài liệu không cấp gì. Khớp theo đoạn cuối của ARN thì người trùng tên ở account khác được cấp quyền.
- **Deny khớp rộng hơn Allow:** Deny vẫn so cả đoạn cuối của ARN, theo hướng an toàn của [S3T-16](#s3t-16-policy-không-hiểu-được-thì-nghiêng-về-phía-an-toàn).
- **Phiên làm việc của một role hoặc user:** ARN của người gọi khi đó là `assumed-role/<role>/<phiên>`, nên policy nêu ARN của role từng không áp cho ai: Allow không cấp gì và Deny không chặn được. Từ `8c63b4acf` (#15144), policy được hỏi thêm với ARN của role hoặc user sở hữu phiên. Chủ sở hữu lấy từ phiên đã xác minh, không suy từ tên ([PAT-32](../patterns.md)).
- **Chỗ tương tự:** S3 Vectors lấy ngữ cảnh quyền từ S3 Tables manager, và bản sửa đầu đã sót chỗ này. Lần sau cũng vậy: `a9fc666e8` (#15118) sửa bucket policy của S3 và để lại table bucket, vá ở #15144.
- **Nguồn:** Yip Leo, `ee54992c5c` (#14866), `8c63b4acf` (#15144); Chris Lu, `1d2a33044` (#15491).
- **Test canh giữ:** `TestPrincipalNamesCallersAsInBucketPolicy`, `TestPrincipalNamingTheCallersArnGrants`, `TestBucketPolicyNamingTheUserArnGrants`, `TestVectorBucketPolicyNamingTheUserArnGrants`, `TestPrincipalNamingTheOwnerOfASession`, `TestBucketPolicyNamingTheRoleOfASessionGrants`, `TestTablePolicyForARoleKeepsTheSessionPolicy`.
- **Mức tin cậy:** đã chạy test.

### S3T-32: Bucket thuộc về identity đã tạo nó, không thuộc về cả account

- **Quy tắc:** chủ của table bucket là identity ghi trong `OwnerIdentity`. Người khác cùng account phải được cấp quyền.
- **Lý do:** khi nhiều identity khai cùng `account.id`, mỗi identity từng là chủ của mọi table bucket và vector bucket trong account đó, dù action của nó không cho phép. Identity có account riêng, hoặc không khai account, không bị.
- **Khi nâng cấp:** bucket tạo trước bản này không ghi người tạo. Account có nhiều identity thì không ai là chủ, **kể cả người đã tạo nó**. Cấp quyền (ví dụ action `s3tables:*:<bucket>`) trước khi nâng cấp để không bị gián đoạn. Đổi tên identity cũng làm mất quyền chủ.
- **Nguồn:** Chris Lu, `20d73eea8` (#15360).
- **Test canh giữ:** `TestAccountMemberNeedsGrant`, `TestTableBucketWithoutCreator`, `TestEveryHandlerContextNamesTheOwner`.
- **Mức tin cậy:** đã chạy test.

### S3T-33: Đổi tên bảng thì luật bảo vệ nó phải đi theo

- **Quy tắc:** ARN của bảng ghép từ namespace và tên. Rename viết lại `Resource` trong policy của chính bảng, và từ chối khi có Deny không đi theo được: 400 nếu Deny nằm trong policy của bảng, 403 nếu nằm trong policy của bucket hoặc của người gọi.
- **Lý do:** Deny nêu ARN cũ vẫn hiện trong `GetTablePolicy` nhưng không chặn ai. Đổi tên bảng là đủ để Deny đó hết tác dụng.
- **Khi nâng cấp:** bảng đã đổi tên từ trước vẫn giữ policy với ARN cũ. Phải đặt lại policy.
- **Nguồn:** Chris Lu, `99360b4ad` (#15367).
- **Test canh giữ:** `TestRenameTableKeepsItsPolicyDeny`, `TestRenameTableMovesThePolicyARN`, `TestRenameTableUnderABucketPolicyDeny`.
- **Mức tin cậy:** đã chạy test.

### S3T-34: Mọi lần xoá thư mục phải hỏi Object Lock, và hỏi lại ngay trong filer

- **Quy tắc:** drop bảng, view, namespace và bucket tìm object đang bị khoá trước, rồi đặt `refuse_object_locked` để filer kiểm lại dưới khoá đường dẫn. File do catalog và worker ghi cũng mang retention mặc định của bucket.
- **Lý do:** các lệnh này ghi thẳng vào filer, không qua S3 gateway, nên bỏ qua Object Lock. Kiểm trước rồi xoá sau vẫn mất object được khoá ở giữa.
- **Cho người vận hành:** trong bucket có retention mặc định, drop bảng trả 409 cho tới khi retention của mọi file hết.
- **Nguồn:** Chris Lu, `dd995eb2b` (#15346), `3ca12c541` (#15390), `c23a8fc94` (#15469).
- **Test canh giữ:** `TestDropPurgeKeepsLockedObjects`, `TestCatalogDeletesKeepObjectLockedMeanwhile`, `TestCatalogFilesGetTheDefaultRetention`.
- **Mức tin cậy:** đã chạy test.

### S3T-35: UUID và số schema do client chọn, không được làm khoá cache

- **Quy tắc:** cache của row ingestion dùng lần đăng ký do server sinh (`incarnation`) và checksum của metadata. Worker so cả cột của batch với schema của bảng, không chỉ số schema.
- **Lý do:** hai bảng có thể cùng UUID, và một số schema có thể mang cột khác sau một lần cập nhật. Dòng khi đó được đọc theo định nghĩa của bảng khác.
- **Nguồn:** Chris Lu, `2da5c7535` (#15465). Cùng ý với [PAT-06](../patterns.md).
- **Test canh giữ:** `TestRowsIngestTablesSharingAUUID`, `TestRowsIngestSchemaIDWithOtherColumns`, `TestRowIngestKeepsABatchOfOtherColumnsPending`.
- **Mức tin cậy:** đã chạy test.

## HTTP và log

### S3T-21: Request S3 Tables lạ không được rơi xuống route của S3

- **Quy tắc:** request ký cho dịch vụ `s3tables` mà không có route thì trả 404 `UnknownOperationException`. So theo **dịch vụ** trong credential scope, không theo region.
- **Lý do:** thao tác rename chưa có route từng chạy như `PutObject` vào bucket tên `tables` và trả 2xx. Region cũng có thể tên là `s3tables`.
- **Nguồn:** `f71c0fe523` (#12446).
- **Test canh giữ:** `TestRouting_UnroutedS3TablesOperationsNeverReachS3Handlers`, `TestRouting_S3RegionNamedS3TablesStaysObjectRequest`.
- **Mức tin cậy:** đã chạy test.

### S3T-22: Mục biến mất giữa request là "không có", không phải lỗi server

- **Quy tắc:** bucket hoặc record bị xoá giữa hai lần đọc thì trả như mục không có.
- **Lý do:** 500 khiến client thử lại và làm nhiễu cảnh báo.
- **Nguồn:** `b896836e34` (#14556), `7d8b72c2b4` (#12258).
- **Test canh giữ:** `TestABucketDeletedDuringARequestReadsAsAnAbsentTarget`, `TestRenamedAwayNameIsNoSuchTable`.
- **Mức tin cậy:** đã chạy test.

### S3T-23: Từ chối đúng quy định không phải là ERROR

- **Quy tắc:** 4xx ghi log ở `V(1)`, 5xx mới ghi ERROR, mỗi request một dòng.
- **Lý do:** client thử lại commit làm đầy log ERROR và che mất lỗi thật.
- **Nguồn:** Javier de la Torre, `97f8ca13ff` (#11896).
- **Test canh giữ:** `TestRequestRefusedWith4xxIsNotLoggedAsError`, `TestLogManagerErrorRefusalsAreNotErrors`.
- **Mức tin cậy:** đã chạy test.

### S3T-29: Lỗi phải mang tên exception mà AWS SDK biết

- **Quy tắc:** mọi câu trả lời lỗi đi qua `writeError` hoặc `writeS3TablesError`, để có header `X-Amzn-ErrorType` theo bảng `modelErrors`. Thêm mã lỗi mới thì thêm vào bảng đó. Body giữ nguyên mã cũ.
- **Lý do:** SDK đọc header này trước. Trước đó SDK không nhận ra `NoSuchTable`, nên catalog của AWS cho Iceberg ném lỗi khi bảng không có, thay vì trả lời là không có.
- **Nguồn:** Yip Leo, `392b039984` (#14644).
- **Test canh giữ:** `TestErrorAnswersNameTheModelException`, `TestHandleRestOperationReturnsBadRequestForInvalidNamespaceQuery`. Không test nào fail khi một mã mới bị quên trong bảng.
- **Mức tin cậy:** đã chạy test.

## Row ingestion

Thiết kế đầy đủ: `weed/s3api/s3tables/docs/row-ingestion.md`. Những điều phải giữ khi sửa:

### S3T-24: Hai entry, mỗi bên chỉ tăng số của mình

- **Quy tắc:** entry của channel giữ số dòng đã nhận (head), record của bảng giữ số đã commit (watermark). Số đang đệm bằng head trừ watermark. Không bên nào ghi vào entry của bên kia, không bên nào giảm số.
- **Lý do:** ghi record của bảng ở mỗi lần put sẽ làm mọi commit của bảng phải thử lại.
- **Nguồn:** Chris Lu, `1512228182` (#13612), mục "Durable admission and filer layout".
- **Test canh giữ:** chưa dẫn test cụ thể.
- **Mức tin cậy:** chỉ là lời tác giả.

### S3T-25: Khoá quyết định ai được ghi, phép so quyết định entry còn đúng không

- **Quy tắc:** record có dấu "cần khoá" chỉ được ghi kèm khoá bảng, và lần ghi **vẫn** phải so entry. Bỏ một trong hai đều sai.
- **Lý do:** khoá nằm trong RAM của filer và có thể đã hết hạn lúc writer tỉnh lại. Phép so thì không nguyên tử khi hai filer hiểu khác nhau về chủ khoá. Dấu trên record do filer kiểm tra, nên gateway bản cũ bị từ chối thay vì ghi đè khi đang nâng cấp cuốn chiếu.
- **Nguồn:** Chris Lu, `row-ingestion.md`, mục "Decision: the fence"; code ở `MutateCatalogEntry`.
- **Test canh giữ:** các test trong `ingest_fence_test.go` và `row_ingest_fence_test.go`.
- **Mức tin cậy:** đã đọc code cho đường ghi. Phần khoá khi filer đổi vòng: chỉ là lời tác giả.

### S3T-26: Tính năng cần filer mới thì phải hỏi filer trước khi bật

- **Quy tắc:** bật ingestion chỉ khi mọi filer đang chạy đều hỗ trợ và dùng chung một kho. Bảng chưa bật thì đi đúng đường cũ.
- **Lý do:** filer cũ không hiểu dấu "cần khoá" và sẽ cho ghi đè.
- **Nguồn:** Chris Lu, `row-ingestion.md`, mục "Decision: the fence".
- **Test canh giữ:** chưa dẫn test cụ thể.
- **Mức tin cậy:** chỉ là lời tác giả.

### S3T-27: Độ bền ghi trên từng request, không dựa vào filer.conf

- **Quy tắc:** đường ghi cần fsync hoặc không hết hạn thì yêu cầu ngay trên request (`Fsync`, collection, replication).
- **Lý do:** `filer.conf` dùng chung cho cả cụm. Một lần sửa sau này của người vận hành có thể làm yếu đường ghi mà không ai biết.
- **Nguồn:** Chris Lu, `row-ingestion.md`, mục "Durability"; `23b6074eb8` (#13663).
- **Test canh giữ:** `TestSaveFilerFileDurable`.
- **Mức tin cậy:** đã chạy test cho phần worker.

### S3T-28: Đóng cửa ghi trước khi báo đã nhận

- **Quy tắc:** `PutRows` lên bảng đang bị một lệnh xoá claim thì trả 503, không trả 200.
- **Lý do:** sau khi worker thôi commit vào bảng bị claim, các row được báo "đã nhận" sẽ không bao giờ được công bố, rồi bị bỏ khi xoá xong.
- **Nguồn:** Chris Lu bổ sung vào `205850c9d0` (#14321). Đây là hệ quả của chính bản sửa ở worker.
- **Test canh giữ:** `TestRowsIngestRefusesATableADeleteClaimed`.
- **Mức tin cậy:** đã chạy test.

## Bài học từ thiết kế Lance

`design-lance-catalog.md` có hai điểm dùng được cho mọi định dạng mới:

- **Kiểm tra tầng lưu trữ có nhận file của định dạng đó không, trước khi thiết kế.** Bucket từng chỉ nhận đường dẫn kiểu Iceberg, nên mọi thứ của Lance bị 403. Lỗi này lộ ra khi chạy client thật, không phải khi đọc spec.
- **Đọc lại code hiện tại trước khi thiết kế vòng qua một điểm yếu.** Tác giả từng làm cả một cơ chế quản lý version vì tưởng `If-None-Match: *` không nguyên tử. Code lúc đó đã nguyên tử rồi, và cơ chế kia bị gỡ bỏ.

Mức tin cậy: chỉ là lời tác giả.

## Test cần chạy khi sửa module

```bash
go vet ./weed/s3api/s3tables/... && go test -race ./weed/s3api/s3tables/...
```

Các module dùng chung lớp này:

```bash
go test ./weed/s3api/iceberg ./weed/s3api/s3vectors ./weed/worker/tasks/iceberg ./weed/s3api
```
