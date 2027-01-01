# Module: đọc object trong bucket có versioning

Phạm vi: cách S3 gateway tìm **version hiện hành** của một object, và những gì đường đọc được phép ghi lại. Code chính: `weed/s3api/s3api_object_versioning.go`, `s3api_object_handlers.go`, `s3api_object_versioned_finalize.go`.

- Code và test đã đối chiếu ở commit `2918769d7d`. Đọc lại ở `85724ac40f`: sửa VER-05, VER-06, VER-07, VER-12 và VER-17, thêm VER-19 và VER-20. Đọc lại ở `8abc24894`: sửa VER-06, thêm VER-21 và VER-22, và các lỗi còn hở (VER-13, VER-14, VER-15, VER-18) vẫn còn. Đọc lại ở `6d3ffdcbf`: VER-14 và VER-18 đã được sửa trên upstream, thêm VER-23 đến VER-26, còn VER-13, VER-15 và VER-16 vẫn hở. Mọi test được dẫn trên master đã chạy lại và pass ở commit này.
- Đã đọc 26 commit và 18 mô tả PR (9 cái chỉ đọc phần đầu). Trao đổi review chỉ đọc được **đoạn trích** qua tìm kiếm của GitHub, chưa đọc trọn.
- Phần còn lại của S3 gateway chưa có ghi chú.
- Nghĩa của "Mức tin cậy": xem [README](../README.md#mức-tin-cậy).

## Mô hình dữ liệu

- Mỗi version là một file `v_<id>` trong thư mục `<key>.versions`. Bản null nằm ở chính đường dẫn của key.
- Thư mục `.versions` giữ **con trỏ** tới version hiện hành (`ExtLatestVersionIdKey`, `ExtLatestVersionFileNameKey`).
- Con trỏ trống có ba nghĩa: bản null đang là hiện hành, con trỏ bị mất, hoặc con trỏ chưa sao chép tới filer này. Cờ `ExtNullVersionIsLatestKey` nói rõ trường hợp đầu.

## Chọn version hiện hành

### VER-01: Con trỏ trống thì bản null thắng, rồi mới quét lại

- **Quy tắc:** đọc bản null trước. Chỉ quét `.versions` khi **chắc chắn** không có bản null.
- **Lý do:** ghi vào bucket suspended cố ý xoá con trỏ. Quét trước thì một version cũ được đưa lên thành hiện hành.
- **Nguồn:** Chris Lu, `bf37fba0e1` (#9782). Mô tả PR còn ghi "Rescan goes first because a real version always sorts newer than a `null` object". Review chỉ ra bucket suspended làm điều đó sai, và commit cuối đảo lại thứ tự. Đọc mô tả mà không đọc review thì hiểu ngược thiết kế.
- **Test canh giữ:** `TestFailedNullVersionLookupKeepsItCurrent`, có từ `bc5a6b71fe` (#14937).
- **Mức tin cậy:** đã đọc code.

### VER-02: Có cờ thì tin cờ, không có cờ mới đoán

- **Quy tắc:** ghi bản null thành hiện hành thì phải đặt `ExtNullVersionIsLatestKey`. Đưa một version lên thì phải xoá cờ.
- **Lý do:** chỉ con trỏ trống thì không phân biệt được với con trỏ chưa sao chép tới.
- **Nguồn:** Chris Lu, `7c87d78ea2` (#10684).
- **Chưa đồng bộ:** listing dùng cờ, không có cờ thì so thời gian sửa (`nullObjectWins`). `recoverLatestVersionWithoutPointer` của đường đọc không xem cờ. `healStaleLatestVersionPointer` đặt con trỏ mới mà để nguyên cờ, nên một thư mục có thể mang cả hai.
- **Test canh giữ:** chưa thấy test nào so listing với đường đọc.
- **Mức tin cậy:** đã đọc code.

### VER-03: Đưa lên version mới nhất, kể cả khi nó là delete marker

- **Quy tắc:** quét lại thì chọn mục mới nhất, không bỏ qua delete marker.
- **Lý do:** bỏ qua marker thì object đã xoá sống lại.
- **Nguồn:** Chris Lu, `0315da9022` (#9125), sửa theo review ngay trong PR.
- **Test canh giữ:** `TestSelectLatestVersion_PromotesNewestDeleteMarker`.
- **Mức tin cậy:** đã chạy test.

### VER-04: Đọc ở filer giữ key đó

- **Quy tắc:** hỏi filer chủ của key trước. Chỉ chuyển filer khi lỗi đường truyền. "Không có" từ filer chủ là câu trả lời cuối, trừ lúc vòng lock vừa đổi thì hỏi thêm chủ cũ một lần.
- **Lý do:** hỏi khắp các filer sẽ làm sống lại bản đã xoá mà filer khác chưa kịp biết.
- **Nguồn:** Chris Lu, `2d1b8be22b` (#9806).
- **Test canh giữ:** chưa chạy riêng cho mục này.
- **Mức tin cậy:** đã đọc code.

### VER-05: Điều kiện đọc xét trên đúng version được hỏi, và thiếu object là 404

- **Quy tắc:** `If-Match` trên object không tồn tại trả 404, không phải 412. Có `versionId` thì xét trên version đó. Trả về đúng entry đã dùng để xét, không đọc lại.
- **Lý do:** client không phân biệt được "đã mất" với "đã đổi". Đọc lại thì một PUT xen giữa làm GET trả nội dung mà điều kiện chưa xét.
- **Nguồn:** Chris Lu, `d8a189f07f` (#10985). Yip Leo, `26ae1fb5de` (#14772), phần không đọc lại.
- **Còn hở:** key đang vắng mặt lúc xét thì vẫn đọc lại, xem [VER-15](#ver-15-get-có-điều-kiện-trả-200-khi-key-được-tạo-lại-giữa-hai-lần-đọc).
- **Test canh giữ:** `TestValidateConditionalHeadersForReadsMissingObject`, `TestVersionedReadLooksUpThePointerOnce`.
- **Mức tin cậy:** đã chạy test.

## Khi tra cứu thất bại

### VER-06: Không đọc được không phải là không có

- **Quy tắc:** chỉ `isObjectEntryMiss` mới thành 404. Lỗi tạm thời thành 503, lỗi khác thành 500. Trên đường xoá, chỉ `ErrNotFound` mới được coi là đã xoá xong.
- **Lý do:** client tưởng object đã mất. Lifecycle bỏ qua object mãi mãi. Lệnh xoá báo xong mà chưa xoá.
- **Nguồn:** `c27d7fe5a4` (#12083), `10ea662522` (#12482), `249f04e63a` (#12592), `4cb096e32f` (#13289), `26ae1fb5de` (#14772). Cùng một lỗi phải sửa nhiều lần: xem [REG-17](../fix-regressions.md).
- **Đã sửa ở `bc5a6b71fe` (#14937, PR 93 ở fork):** trước đó `versionMissCode` (đọc tag, ACL, và attributes theo `versionId`) trả 404 cho mọi lần đọc thất bại, và `recoverLatestVersionWithoutPointer` coi bản null đọc lỗi là không có, rồi đưa version cũ lên và **lưu lại**. `fdd4a205b2` (#14933) sửa cùng chỗ thứ hai từ phía lifecycle.
- **Test canh giữ:** `TestVersionedReadLookupFailureIsNotNoSuchKey`, `TestGetObjectEntryPreservesTransientErrors`, `TestDeleteSpecificObjectVersionLookupErrors`.
- **Mức tin cậy:** đã chạy test.

### VER-07: "Không có" là câu trả lời, không thử lại

- **Quy tắc:** chỉ thử lại khi `isRetryableFilerErr`. Đọc `.versions` mà gặp "không có" thì đi tiếp ngay.
- **Lý do:** thử lại cả "không có" làm mỗi lệnh hỏi retention của key chưa tồn tại chờ 12,7 giây (Veeam gặp liên tục).
- **Nguồn:** Chris Lu, `4c9cbf72bc` (#11067).
- **Hệ quả:** đoạn "quick check" riêng trong GET, HEAD và attributes sinh ra để né 12,7 giây đó. Từ PR này `getLatestObjectVersion` tự làm được việc ấy, nên ba bản chép không còn lý do tồn tại, và mỗi bản lại phải sửa riêng. `26ae1fb5de` (#14772) đã bỏ cả ba.
- **Khi bỏ bản chép, chú ý:** bản chép vô tình cho GET, HEAD và attributes thêm một lần đọc `.versions` sau lỗi hết hạn chờ (`DeadlineExceeded`). Hàm chung coi lỗi đó là kết thúc, nên từ khi bỏ bản chép thì trả 503 ngay. Lỗi mất kết nối (`Unavailable`) vẫn được thử lại.
- **Test canh giữ:** `TestLookupVersionsEntryTerminalErrorsSkipTheLadder`, `TestLookupVersionsEntryTransientErrorsStillRetry`.
- **Mức tin cậy:** đã chạy test. Phần bỏ bản chép: đã so trên server thật với một lần đọc bị làm hỏng, bằng bản đầu của PR 93 ở fork (làm cùng việc này trước khi #14772 được merge).

### VER-08: Xoá hỏng thì kiểm tra lại đúng một lần

- **Quy tắc:** lần đọc trước khi xoá được thử lại. Lần kiểm tra sau khi xoá hỏng thì không, trả lỗi để bên gọi làm lại.
- **Lý do:** bên gọi (client, lifecycle) đã có vòng thử lại của nó. Hai tầng thử lại nhân thời gian chờ lên.
- **Nguồn:** `10ea662522` (#12482), đổi ngay trong PR.
- **Test canh giữ:** `TestDeleteSpecificObjectVersionRecheckDoesNotRetry`, `TestDeleteSpecificObjectVersionRetriesTransientLookup`.
- **Mức tin cậy:** đã chạy test. Phần lý do là suy đoán riêng.

### VER-17: Đọc lại bị lỗi thì đừng ghi đè kết quả đã có

- **Quy tắc:** trong vòng thử lại, gán kết quả vào biến riêng rồi mới thay biến cũ. Lần đọc lại thất bại thì trả lỗi, không thấy thì dùng nhánh "không có".
- **Lý do:** `.versions` chưa có metadata thì `doGetLatestObjectVersion` đọc lại tối đa 3 lần. Lần đọc lại hỏng làm biến thành `nil`, rồi dòng sau dùng tiếp nên panic. HTTP chỉ mất kết nối, còn lifecycle đi qua gRPC nên cả gateway dừng.
- **Khi nào gặp:** filer lỗi đúng lúc đó, hoặc không cần lỗi nào: có người đọc khi version cuối vừa bị xoá. Trên server thật là 11 panic trong 250 lần xoá.
- **Nguồn:** có từ `e00c6ca949` (#7231). Gemini Neon tìm ra khi review PR 93 ở fork, và Markus Greger sửa ở `a5bd54eb18` (#14813).
- **Test canh giữ:** `TestLifecycleDelete_VersionsDirRereadFails`, `TestGetLatestObjectVersion_VersionsDirRemovedFindsRegularObject`, có từ `a5bd54eb18` (#14813).
- **Mức tin cậy:** đã chạy trên server thật. Riêng phần lifecycle làm dừng tiến trình: đã chạy test với gRPC server.

## Đường đọc có ghi

### VER-09: Lần đọc sửa con trỏ thì phải ghi có điều kiện

- **Quy tắc:** ghi kèm `IF_ENTRY_EQUAL` trên bản vừa đọc lại. Thua thì bỏ, vẫn trả kết quả đã quét.
- **Lý do:** một PUT hoặc DELETE xen vào lúc đang quét sẽ bị lần đọc này lùi lại.
- **Nguồn:** `576837f1b2` (#11627), từ một nhận xét review của #11618.
- **Test canh giữ:** `TestAnonymousObjectACLHealPointerConcurrentWriter`, `TestClearStaleLatestVersionPointerConcurrentWriter`.
- **Mức tin cậy:** đã chạy test.

### VER-10: Vừa được ghi thì chưa sửa, đợi 10 phút

- **Quy tắc:** con trỏ trỏ tới file chưa có, hoặc thư mục `.versions` trống, mà mới ghi trong 10 phút thì chỉ trả lời từ kết quả quét, không ghi và không xoá.
- **Lý do:** `filer.sync` hai chiều chuyển thư mục, con trỏ và file **không theo thứ tự**. Lần đọc ở cụm B sửa hoặc xoá thứ đang trên đường tới, rồi thay đổi đó nhân ngược về cụm A và mất dữ liệu thật.
- **Nguồn:** Chris Lu, `96321141cc` (#13063). Alex Hu, `8e396e3876` (#14159), đo được 8 key mất trên 2.400.
- **Test canh giữ:** `TestHealVersionsPointerInFlight`, `TestHealPointerlessKeepsEmptyDirWhenJustStored`, `TestVersionPointerGraceLeft`.
- **Mức tin cậy:** đã chạy test.
- **Còn hở:** xem [VER-13](#ver-13-cờ-null-tới-trước-object-null).

### VER-11: Listing không ghi

- **Quy tắc:** listing gặp con trỏ trống thì quét, không lưu con trỏ.
- **Lý do:** một lần listing chạm rất nhiều object, mỗi object một lần ghi là quá đắt.
- **Nguồn:** Chris Lu, `6c1fd3aeab` (#9841), ghi rõ "Read-only on purpose".
- **Test canh giữ:** không có test riêng.
- **Mức tin cậy:** đã đọc code.

### VER-12: Trên bucket suspended, dấu mới ghi trước, bản cũ xoá sau

- **Quy tắc:** expiration ghi delete marker trước rồi mới xoá bản null. PUT ghi bản null, xoá con trỏ và xoá marker trong **một** transaction ở filer chủ. DELETE cũng vậy: xoá bản null, ghi marker và trỏ tới marker trong một transaction.
- **Lý do:** hỏng giữa hai bước thì key phải đọc ra trạng thái mới, không được lộ version cũ.
- **Nguồn:** Chris Lu, `5f7fefadae` (#12664), `276f516d1e` (#14026). Yip Leo, `f5bb8f4657` (#14779), phần DELETE: trước đó marker được ghi ở filer mặc định của gateway, nên đọc ngay sau khi xoá có thể ra version cũ. Khi transaction hỏng thì xem [PAT-17](../patterns.md).
- **Test canh giữ:** `TestLifecycleDelete_SuspendedMarkerFailureLeavesNullForRetry`, `TestSuspendedPutRetiresPointerBeforeConditionalDelete`, `TestSuspendedDeleteCommitsOnTheWriteOwner`.
- **Mức tin cậy:** đã chạy test.

### VER-19: Ghi có điều kiện xét trên version mà GET trả về

- **Quy tắc:** `If-Match` và `If-None-Match` của lệnh ghi phải xét trên version hiện hành, cả trong bucket suspended. Có con trỏ thì theo con trỏ. Không có con trỏ mà có bản null thì bản null là hiện hành.
- **Lý do:** object có từ trước versioning vẫn nằm ở đường dẫn của key, dù đã có version mới hơn. Xét trên nó thì `CompleteMultipartUpload` gửi đúng ETag hiện hành vẫn bị từ chối 412.
- **Nguồn:** Yip Leo, `8bedce9679` (#14780). Điều kiện được xét ở filer chủ, nên cả filer cũng phải biết quy tắc này (`condition_prefer_alt`).
- **Chỗ tương tự từng bị sót:** nguồn của copy, sửa sau đó ở #14997, xem [VER-18](#ver-18-copy-từ-bucket-suspended-lấy-nhầm-bản-null-cũ).
- **Test canh giữ:** `TestSuspendedConditionalWriteIsCheckedOnTheCurrentVersion`, `TestObjectTransactionConditionPreferAltWithoutAPointer`.
- **Mức tin cậy:** đã chạy test.

### VER-20: Sửa metadata của một version cũng phải có điều kiện

- **Quy tắc:** tag, ACL, retention và legal hold đọc entry, sửa, rồi ghi kèm `IF_ENTRY_EQUAL` ở filer chủ. Thua thì đọc lại và làm lại.
- **Lý do:** hai lần sửa cùng lúc, lần sau ghi đè lần trước, cả hai đều báo thành công. Legal hold cũng mất theo cách này.
- **Chú ý:** retention còn đặt `worm_enforced_at_ts_ns` nằm **ngoài** map attribute. Bản sửa đầu chỉ gửi map, nên thiếu dấu này. Khi đổi cách ghi từ "cả entry" sang "phần thay đổi", liệt kê mọi trường mà bên gọi từng sửa.
- **Nguồn:** Yip Leo, `f073415dee` (#14793).
- **Hết hở từ `b324f638f` (#15375):** gateway chưa biết filer chủ cũng ghi có điều kiện, và dấu "không còn là bản mới nhất" của version cũng vậy. Chỉ filer trước 4.29, không có `ObjectTransaction`, mới còn ghi kiểu cũ.
- **Test canh giữ:** `TestMetadataUpdatesOfAVersionKeepEachOther`, `TestMetadataUpdateOfAVersionOnAFilerWithoutTransactions`, `TestNoncurrentStampKeepsARetentionSetMeanwhile`.
- **Mức tin cậy:** đã chạy test.

### VER-21: Chỉ sửa theo lời của filer chủ

- **Quy tắc:** trước khi đặt lại con trỏ hoặc gỡ thư mục `.versions` trống, hỏi chính filer chủ của key, không chuyển sang filer khác. Filer chủ không trả lời thì vẫn trả version tìm được, và để con trỏ cho lần đọc sau. Filer chủ nêu version khác thì trả version đó.
- **Lý do:** đọc được chuyển sang filer khác khi filer chủ vắng, nhưng lần sửa lại được ghi ở filer chủ. Filer kia chậm hơn và thiếu bản null hay version mới thì con trỏ vừa ghi che mất object đang sống. Gỡ thư mục ở filer chậm còn tệ hơn: lần xoá được nhân sang filer chủ và xoá luôn các version file ở đó.
- **Áp dụng cả cho lifecycle:** kiểm tra "delete marker còn lại một mình" cũng chỉ hỏi filer chủ, nếu không thì xoá marker làm version bên dưới hiện lại.
- **Sửa xong phải đọc lại:** hàm sửa trả thành công cả khi nó cố ý để yên con trỏ, nên reconciler phải đọc lại rồi mới bỏ key khỏi hàng đợi.
- **Nguồn:** Chris Lu, `3643c1f2af` (#14976). Yip Leo, `fdd4a205b2` (#14933), phần lifecycle.
- **Test canh giữ:** `TestLatestPointerRepairGoesByTheOwner`, `TestEmptyVersionsDirRemovalGoesByTheOwner`, `TestReconcilerKeepsAPointerItCouldNotRepair`, `TestLifecycleDelete_ExpiredDeleteMarkerCountsTheOwnersVersions`.
- **Mức tin cậy:** đã chạy test.

### VER-22: Xoá bản null thì phải đặt lại con trỏ, bằng một request riêng

- **Quy tắc:** xoá bản null xong thì gửi một request thứ hai đặt version mới nhất làm hiện hành. Request này chỉ ghi khi con trỏ còn trống, và cả key lẫn thư mục `.versions` còn đúng như đã đọc.
- **Lý do:** ghi vào bucket suspended đã xoá con trỏ, nên sau `DELETE ?versionId=null` không version nào được đánh dấu hiện hành cho tới khi có người đọc key.
- **Vì sao không gộp vào transaction của lần xoá:** bản đầu đã gộp. Khi bước đặt con trỏ hỏng, lần xoá không điều kiện bị gửi lại và có thể xoá object vừa được ghi, và lần xoá cũng mất bước kiểm lại Object Lock ở store. Đây là phía ngược lại của [PAT-17](../patterns.md): chỉ gộp khi mọi bước cùng phải thành công.
- **Bên filer:** transaction phải khoá cả entry con trỏ từ lúc xét điều kiện tới lúc ghi. Thiếu khoá đó thì một delete marker ghi xen vào bị đè và object đã xoá sống lại.
- **Nguồn:** Yip Leo, `c0d20d948f` (#14843).
- **Test canh giữ:** `TestDeletingTheNullVersionMakesTheNextOneLatest`, `TestNullVersionDeleteAndRepointAreSeparate`, `TestHealVersionsPointerRepairsAnEmptyPointer`, `TestGuardedRecomputeLatestHoldsThePointer`.
- **Mức tin cậy:** đã chạy test.

### VER-23: Id của version và thời gian của bản null không so được với nhau theo từng cặp

- **Quy tắc:** các version xếp theo id, còn bản null (object hoặc delete marker) chỉ so được bằng thời gian. Khi quét, giữ riêng bản null, tìm xong version mới nhất theo id rồi mới so hai bên một lần.
- **Lý do:** xoá version mới nhất từng bỏ qua bản null, nên GET trả dữ liệu cũ hơn hoặc một object đã xoá. So lẫn hai kiểu trong lúc quét thì phép so không bắc cầu: kết quả tuỳ vào thứ tự liệt kê. Elasticsearch liệt kê theo hash, và một lần copy chậm cũng làm id và thời gian ngược thứ tự nhau.
- **Ba lần sửa trong một PR:** lần đầu so trong từng trang, lần hai so giữa các trang, lần ba mới tách hẳn bản null ra.
- **Bài học:** hàm "chọn cái mới nhất" có hai tiêu chí thì phải thử với mọi thứ tự đầu vào.
- **Nguồn:** Yip Leo và Chris Lu, `b2c8914ae` (#15004).
- **Test canh giữ:** `TestDeleteLatestVersionMakesANewerNullVersionCurrent`, `TestScanLatestVersionPlacesTheNullDeleteMarkerByTime`, `TestDeleteLatestVersionMindsTheNullDeleteMarkerInAnyListOrder`.
- **Mức tin cậy:** đã chạy test.

### VER-24: Key `dir/` cũng có version, và mọi đường đọc phải biết điều đó

- **Quy tắc:** bucket bật versioning lưu nội dung trên 1 KB của key `dir/` thành version trong `dir/.versions`. GET, HEAD, listing, copy và delete phải theo con trỏ của thư mục đó, không dừng ở entry của thư mục `dir`.
- **Lý do:** PUT trả 200 kèm version id, nhưng GET và HEAD trả entry của thư mục, tức là rỗng hoặc nội dung cũ hơn. Listing bỏ sót key hoặc ghi sai kích thước.
- **Copy `dir/` lên chính nó** (cách s3fs đổi quyền của thư mục): từng trả NoSuchKey trong mọi bucket đã bật versioning. PUT của version không lấy khoá mà copy đang giữ, nên copy chỉ được gỡ đúng con trỏ nó đã thấy.
- **Thư mục tên `.versions` trong bucket chưa từng bật versioning** không phải lịch sử của ai. Không đọc được trạng thái versioning thì không được coi là "chưa từng bật".
- **Nguồn:** Yip Leo, `848ffdd4d` (#15001), `9a180bf18` (#15090).
- **Test canh giữ:** `TestDirectoryKeyStoredAsAVersionReadsBack`, `TestDirectoryKeyHasOneLatestVersion`, `TestDirectoryKeyVersionsAreListedAcrossPages`, `TestCopyOfADirectoryKeyOntoItselfLeavesAVersionStoredMeanwhile`.
- **Mức tin cậy:** đã chạy test.

### VER-25: `key` và `key/` dùng chung một đường dẫn trên filer

- **Quy tắc:** trước khi xoá bản null, đọc entry và kiểm nó là object của key nào (`isNullVersionObject`), rồi xoá kèm điều kiện "entry vẫn như lúc đọc". Đọc và xoá ở filer chủ. Filer khác nói "không có" thì chưa phải là đã xoá xong.
- **Lý do:** `DELETE key/?versionId=null` từng xoá object `key`, và `DELETE dir` trong bucket suspended từng xoá cả object `dir/` cùng nội dung. Filer chậm trả lời "không có" thì client nhận 204 trong khi object vẫn còn ở filer chủ.
- **Ba PR mới đủ:** `063b1d213` (#15067) sửa xoá bản null theo `versionId`; `7a0ad3834` (#15095) sửa trường hợp lần đọc hỏng rồi lần đọc sau nói "không có"; `703aba15b` (#15113) sửa lệnh xoá thường trong bucket suspended, đường mà PR đầu không đụng tới.
- **Nguồn:** Chris Lu, ba commit trên.
- **Test canh giữ:** `TestDeleteNullVersionLeavesTheOtherKeysEntry`, `TestDeleteNullVersionAsksTheOwner`, `TestDeleteNullVersionTheOwnerDidNotCommit`, `TestSuspendedDeleteLeavesTheDirectoryMarkerBesideIt`, `TestSuspendedDeleteCommitsOnTheEntryAsRead`. `7a0ad3834` không kèm test.
- **Mức tin cậy:** đã chạy test, trừ phần của #15095 mới đọc commit.

### VER-26: Object `key.versions/x` nằm chung thư mục với các version của `key`

- **Quy tắc:** file trong `key.versions` chỉ là version khi tên là `v_<id>` đúng với id của nó, và chỉ là bản null khi nó là delete marker. Áp cho gateway, cho bước tính lại version hiện hành trên filer, và cho lifecycle.
- **Lý do:** tên key do client chọn, nên client có thể ghi object vào đúng thư mục đó. Object ấy từng được đếm là version của `key`. Trong bucket chưa bật versioning, listing còn giấu luôn các key này.
- **Nguồn:** Chris Lu, `c49185ac0` (#15115), `e822fd121` (#15131).
- **Test canh giữ:** `TestObjectsInAVersionsFolderAreNoVersions`, `TestRecomputeLatestPassesOverObjectsOfOtherKeys`, `TestUnversionedBucketListsKeysBelowVersionsNamedFolders`.
- **Mức tin cậy:** đã chạy test.

## Còn hở trên master

VER-13 là phát hiện riêng, chưa có PR và chưa có ai xác nhận. VER-15 từng có PR 99 ở fork, đã đóng ngày 29/12/2026 và chưa đưa lên upstream. VER-14 và VER-18 đã được sửa trên upstream, giữ lại đây vì mã của mục không đổi.

### VER-13: Cờ null tới trước object null

- **Quy tắc:** có cờ `ExtNullVersionIsLatestKey` mà chưa thấy bản null, thư mục lại vừa ghi, thì không nên lưu con trỏ.
- **Lý do:** với `filer.sync` hai chiều, cờ (chỉ là metadata) có thể tới cụm B trước object null (phải chép dữ liệu). Một GET lúc đó lưu con trỏ về version cũ. Object null tới sau vẫn bị che, và con trỏ sai nhân ngược về cụm A. VER-10 chưa phủ trường hợp này, vì thư mục không có con trỏ thì được sửa ngay.
- **Nguồn:** đọc `healStaleLatestVersionPointer` và `filer_sync_jobs.go`. Chạy thử với filer giả trên `2918769d7d`: sau khi object null tới, lần đọc kế vẫn ra version cũ.
- **Test canh giữ:** chưa có. `TestHealPointerlessVersionsEntryIgnoresRecentCommit` giữ hành vi "sửa ngay" khi **không** có cờ, nên bản sửa phải dựa vào cờ.
- **Mức tin cậy:** phần gateway đã chạy thử. Thứ tự tới của `filer.sync` mới đọc code, chưa dựng hai cụm thật.

### VER-14: Ghi vào bucket suspended che lỗi đọc `.versions`

- **Đã sửa ở `848ffdd4d` (#15001):** cả hai lần đọc trong hàm này trả lỗi khi lỗi không phải là "không có". Test: `TestSuspendedPointerUpdateReportsAFailedLookup` (đã chạy test). Phần dưới mô tả tình trạng trước đó.
- **Quy tắc:** `updateIsLatestFlagsForSuspendedVersioning` phải phân biệt "không có thư mục" với "không đọc được".
- **Lý do:** hiện mọi lỗi đều thành "không có gì để làm" và hàm báo thành công. Con trỏ cũ còn nguyên, nên client ghi xong mà đọc ra bản cũ. Multipart cố ý trả lỗi khi bước này hỏng, nhưng lỗi đã bị che nên nó vẫn trả 200.
- **Nguồn:** đọc code, và chạy thử trên `2918769d7d`: lỗi đọc cho kết quả thành công với con trỏ cũ.
- **Phạm vi hẹp:** gần như chỉ xảy ra khi gateway chưa biết vòng lock. Có filer chủ thì PUT, COPY và multipart làm việc này trong transaction. Hai nhánh tiếp tục một multipart dở dang vẫn gọi hàm này cả khi có filer chủ.
- **Test canh giữ:** chưa có.
- **Mức tin cậy:** đã chạy thử với filer giả.

### VER-18: Copy từ bucket suspended lấy nhầm bản null cũ

- **Đã sửa ở `63b63efdb` (#14997), của Yip Leo:** nguồn của `CopyObject` và `UploadPartCopy` nay là version mà GET trả về. PR còn nêu hai hậu quả khác: copy key lên chính nó để đổi metadata làm dữ liệu cũ thành hiện hành, và key có key khác nằm bên dưới bị trả NoSuchKey. Test: `TestCopyFromASuspendedBucketReadsTheCurrentVersion` (đã chạy test). Phần dưới mô tả tình trạng trước đó.
- **Quy tắc:** nguồn của copy phải là đúng bản mà GET trả về.
- **Lý do:** `resolveSuspendedCopySourceEntry` lấy object ở đường dẫn thường trước, không xem con trỏ. Bucket có object từ trước versioning, bật versioning, ghi đè, rồi suspended: GET trả bản mới, CopyObject chép bản cũ và báo thành công.
- **Nguồn:** chạy trên server thật với code `2918769d7d` và nhánh PR 93, cả hai cùng kết quả. Đọc lại ở `35ccd279af`: `1ba941f1f5` (#14773) chỉ đổi bước ghi ở đích, phần chọn nguồn giữ nguyên từng chữ. Ở `85724ac40f` và `8abc24894` cũng không đổi. Chưa có PR.
- **Test canh giữ:** chưa có.
- **Mức tin cậy:** đã chạy trên server thật.

### VER-15: GET có điều kiện trả 200 khi key được tạo lại giữa hai lần đọc

- **Quy tắc:** điều kiện phải được kiểm tra trên đúng object sẽ trả về.
- **Lý do:** GET và HEAD đọc key hai lần, một lần để xét điều kiện, một lần để trả. Key vắng mặt ở lần đầu, một PUT xong ở giữa, thì object mới được trả mà không xét lại điều kiện:
  - `If-None-Match`, `If-Modified-Since`: client nhận 200 thay vì 304, chỉ tốn thêm một lần tải.
  - `versionId=null` với `If-Match`, `If-Unmodified-Since`: client nhận 200 kèm nội dung không khớp, thay vì 412. Không có `versionId` thì hai điều kiện này trả 404 ngay nên không dính.
- **Đo trên server thật (code `e3b82733e0`, 2 luồng đọc):** xoá rồi ghi lại mỗi 100 ms thì sai 0,19% đến 0,43% số lần đọc, xoá rồi ghi lại liên tục thì 4,5% đến 8,2%. Có bản sửa thì 0. Ghi đè không xoá trước thì 0 trên 33.085 lần (đo ở `2918769d7d`).
- **Cách né:** ghi đè thay vì xoá rồi ghi lại.
- **Cách sửa (PR 99 ở fork, đã đóng, không merge):** lần đầu không thấy key mà lần sau thấy thì xét điều kiện trên object sắp trả. Không thêm lần đọc nào.
- **Khi sửa, chú ý:** xét lại **sau** bước kiểm tra quyền, vì 304 và 412 làm lộ ETag và kết quả của điều kiện. Trả 404 ngay từ lần đầu thì ngắn hơn, nhưng đổi câu trả lời 200 đúng thành 404 và vẫn sót `versionId=null`.
- **Bài học:** lần đầu chỉ xét `If-None-Match` nên kết luận là vô hại. Phải thử đủ bốn điều kiện với từng loại bucket và cả `versionId` thì mới thấy nhánh `If-Match`.
- **Nguồn:** CodeRabbit nêu khi review PR 93 ở fork. Nhánh `versionId=null` tìm ra khi viết test cho PR 99.
- **Test canh giữ:** `TestConditionalReadOfAKeyThatAppears` và `TestConditionalReadOfAKeyThatAppearsIsAuthorized`, mới có trên nhánh của PR 99.
- **Mức tin cậy:** đã chạy test, và đã chạy trên server thật.

## Đã biết, quyết định chưa sửa

### VER-16: Key kết thúc bằng `/` bỏ qua mọi điều kiện đọc

- **Quy tắc:** điều kiện đọc áp dụng cho mọi key, kể cả `dir/`.
- **Lý do:** GET và HEAD gọi `handleDirectoryObjectRequest` trước `processConditionalHeaders`, nên key `dir/` luôn trả 200: `If-None-Match` trùng ETag không ra 304, `If-Match` sai không ra 412. Giống nhau ở cả ba trạng thái versioning.
- **Mức ảnh hưởng:** thấp, vì key loại này thường rỗng. Nhưng lần nào cũng sai, không cần tranh chấp.
- **Khi sửa, chú ý:** 304 và 412 cũng lộ ETag, nên phải kiểm tra quyền trước như `processConditionalHeaders` đang làm.
- **Nguồn:** đo khi kiểm tra VER-15. Tìm trên upstream chưa thấy PR nào nói tới.
- **Test canh giữ:** chưa có.
- **Mức tin cậy:** đã chạy trên server thật.
