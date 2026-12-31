# Bản sửa từng sinh thêm bug, hoặc chưa phủ đủ

Mỗi mục trả lời: sửa gì, sót gì, vì sao lọt, và câu nào trong [checklist](checklist.md) đã có thể chặn được.

Trong 12 tháng gần đây, `weed/` có khoảng 3.970 commit, và khoảng 90 commit nêu tên một PR trước đó là nguyên nhân. Con số 90 là ước lượng bằng cách tìm chữ, chưa đọc từng commit.

## Tổng hợp

| Kiểu sót | Mục | Câu trong checklist |
| --- | --- | --- |
| Vá một chỗ, sót chỗ làm cùng việc | REG-01 đến REG-05, REG-16, REG-27, REG-29, REG-30 | 2. Chỗ tương tự |
| Vá nơi lộ lỗi, chưa tới gốc | REG-06, REG-07, REG-13, REG-15 | 1. Gốc |
| Siết kiểm tra làm hỏng cụm thật | REG-08 | 6. Production |
| Đổi hành vi mà bên khác đang dựa vào | REG-09 đến REG-12, REG-22, REG-24, REG-26, REG-28 | 3. Bên phụ thuộc, 5. Đầu vào biên |
| Tối ưu cho một kiểu tải làm chậm kiểu khác | REG-23 | 6. Production |
| Lùi cả bản sửa đúng cùng với bản sửa sai | REG-14 | 6. Production |
| Thiếu trường hợp, bắt được trước khi merge | REG-19, REG-20, REG-21, REG-25 | 5. Đầu vào biên |

"Chỗ tương tự" là kiểu gặp nhiều nhất trong ba module Iceberg.

## Vá một chỗ, sót chỗ tương tự

### REG-01: Hỏi quyền trước khi ghi

- **Lần đầu:** `28862c866e` (#10991) thêm cho create, stage-create và create-on-commit.
- **Sót:** commit và transaction, vá ở `917b6f4afd` (#11891) gần hai tháng sau. Commit của view được thêm trong lúc review PR đó.
- **Vì sao lọt:** tìm theo tên thao tác "create", không tìm theo hành vi "ghi file rồi mới hỏi quyền".
- **Cách tìm lần sau:** liệt kê mọi nơi gọi hàm ghi file metadata, rồi hỏi quyền được xét ở đâu.

### REG-02: Xoá bảng xoá nhầm file của bảng khác

- **Các lần vá:** `1c5f8244a4` (#10091), `ab8b34720a` (#10986), `6f93f87446`, `85f04b54fd`, `763c3d1bdf` (#12953).
- **Gốc của bốn lần đầu:** hai record được phép dùng chung thư mục. Gốc chỉ được sửa ở `5b1450b06b` (#12473), một record cho một thư mục.
- **Vì sao lọt:** mỗi lần chặn một hình dạng cụ thể: thư mục cha, đúng thư mục, thư mục con.
- **Bài học:** tới lần vá thứ hai cho cùng một hậu quả thì dừng lại và tìm bất biến bị vi phạm.

### REG-03: Deny bị Allow ở tầng khác đè lên

- **Lần đầu:** `00804b32fa` (#11772) cho thao tác bảng chính.
- **Sót:** maintenance, policy và tag, vá ở `e7923c14d1` (#11825) ba ngày sau. Bucket-level Allow lúc đó gỡ được chính policy đang bảo vệ bảng.
- **Cách tìm lần sau:** liệt kê mọi handler, không chỉ handler có trong báo cáo lỗi.

### REG-04: Ghi lên record đã bị thay

- **Lần đầu:** `4850def831` (#12328), PR từ fork này, cho bảng, view và namespace.
- **Sót:** policy, tag và maintenance của bucket, vá ở `66a6598fdd` (#12329). Xoá namespace, vá ở `7298b4ed37` (#12331). Cả hai do Chris Lu thêm ngay hôm đó, và soát luôn sang S3 Vectors.
- **Bài học:** cùng một khe hở thì soát mọi loại record: bucket, namespace, bảng, view, và dịch vụ khác dùng chung lớp này.

### REG-05: PR từ fork này được maintainer mở rộng

| PR | Bản sửa ban đầu | Chris Lu thêm |
| --- | --- | --- |
| `e0fc0818da` (#14560) | Mã hoá file do worker Iceberg ghi | Batch và page của row channel cũng không mã hoá |
| `ab6b9bbaee` (#14562) | Một bảng hỏng không chặn job của bảng khác | `DeletedChannels` cũng dừng ở channel hỏng. Lượt chạy thành công một phần xoá mất lỗi đang báo. Nút Run không báo phần bị bỏ qua |
| `205850c9d0` (#14321) | Worker không động vào bảng bị claim | `PutRows` vẫn nhận row mà worker không còn công bố nữa |
| `e896481de2` (#14943), PR 101 ở fork | Job còn nằm trong hàng đợi không bị đánh dấu canceled rồi tạo lại | `7ba237fb77`: job bị worker trả lại vì hết chỗ, hoặc thất bại và sắp chạy lại, có trạng thái "failed" nhưng vẫn sẽ chạy, nên việc của nó cũng không được tạo lại. `2bc4d7a85f` (#14963): job đã bị huỷ hẳn phải ra khỏi danh sách đang giao ngay, và bản ghi của job sắp chạy lại không bị xoá khi có hơn 1000 job |
| `918c40aff` (#15058), PR 86 ở fork | Lane không chờ job type chậm nhất | Lane không có worker quay không nghỉ khi giờ quét đã qua. Lane đang ngủ được đánh thức khi worker nối vào hoặc gửi lại heartbeat. Việc "heartbeat này có đưa worker trở lại không" được quyết định trong một lần giữ khoá |
| `70c60f8a2` (#15130), PR 103 ở fork | Chép file trên filer mã hoá manifest | `fs.mergeVolumes` có cùng lỗi, Chris Lu sửa ở `00029a01d` (#15135) |

- **Hàng của #15058:** ba commit thêm đều quanh cùng một câu hỏi: khi bớt một chỗ chờ thì vòng lặp dừng ở đâu, và cái gì đánh thức nó.
- **Vì sao lọt:** bản sửa dừng ở nơi báo cáo lỗi chỉ tới. Hàng 2 và 3 còn là **hệ quả của chính bản sửa**: khi A đổi hành vi, B đang dựa vào A thành sai.

### REG-16: Bản copy đảo thứ tự các chunk chồng nhau

- **Lần đầu:** `780760fccc` (#11884) xếp chunk đích theo thời gian của chunk nguồn, nhưng chỉ cho `UploadPartCopy`.
- **Sót:** `CopyObject` và `RenameObject`, vá ở `35300894f3` (#14607) hơn hai tháng sau. File từng được sửa tại chỗ qua mount có thể ra bản copy mang dữ liệu cũ.
- **Lộ thêm khi soát:** `RenameObject` của một key có key lồng bên dưới copy các manifest như thể chúng là dữ liệu, rồi xoá nguồn, tức mất dữ liệu.
- **Cách tìm lần sau:** liệt kê mọi nơi tạo danh sách chunk mới từ một entry có sẵn, rồi hỏi hai câu: thứ tự chồng nhau có giữ không, manifest đã mở chưa.
- **Test canh giữ:** `TestCopyObjectPreservesSourcePrecedence`, `TestRenameKeyHoldingNestedKeysCopiesTheObject`.

### REG-17: "Không đọc được" thành "không có", sửa sáu lần

- **Chuyện gì:** cùng một lỗi trên đường tìm version hiện hành được sửa ở từng chỗ một: hàm đọc chung `c27d7fe5a4` (#12083), đường xoá `10ea662522` (#12482), cập nhật object lock `249f04e63a` (#12592), rồi GET, HEAD và attributes `4cb096e32f` (#13289), rồi nhánh bản null của ba handler đó `26ae1fb5de` (#14772). `bc5a6b71fe` (#14937, PR 93 ở fork) là lần thứ sáu: tag, ACL, đọc theo `versionId`, và chỗ đọc tự lưu con trỏ sai.
- **Vì sao lọt:** #12083 tự ghi trong mô tả rằng hàm bên cạnh "has the same collapse pattern" và để lại. #13289 sửa nhánh có con trỏ, không sửa nhánh bản null nằm ngay bên dưới. Ba handler chép cùng một đoạn, nên phải sửa đủ ba nơi.
- **PR 93 cũng sót ở commit đầu:** `versionMissCode` vẫn trả 404 khi lần tìm delete marker của bản null thất bại, và GET có điều kiện hoặc có tên version trả 500 ở chỗ GET thường trả 503. CodeRabbit tìm ra, không phải checklist. PR 93 đã sửa cả ba. Ba bản chép thì #14772 bỏ trên upstream.
- **Và sót lần nữa:** nhánh đọc lại `.versions` nằm ngay trong hàm đang sửa vẫn panic, xem VER-17. Khi sửa một hàm thì đọc hết mọi lần gọi filer trong hàm đó, kể cả trong vòng thử lại.
- **Lỗi so khớp chữ trong thông báo lỗi:** code tìm "not found" trong nội dung lỗi, mà nội dung đó chứa cả tên object. Xoá có điều kiện một object tên `not found.txt` trả 412 khi filer lỗi. #14937 chỉ xét loại lỗi và mã gRPC, và coi `codes.Canceled` là lỗi tạm thời (503).
- **Còn lại:** ghi có điều kiện (`checkConditionalHeaders`) vẫn trả 500 khi lần đọc thất bại. Không sai dữ liệu, nên PR 93 không đụng tới.
- **Bài học:** với một lớp lỗi, tìm theo **mẫu code** (mọi nơi kiểm tra `err == nil` hoặc `err != nil` sau một lần đọc filer), không tìm theo triệu chứng. Bỏ được bản chép thì bỏ.

### REG-18: Khoảng chờ cho thứ đang tới, phủ từng trạng thái một

- **Lần đầu:** `96321141cc` (#13063) thêm khoảng chờ khi con trỏ trỏ tới file chưa có.
- **Còn sót:** thư mục trống chưa có con trỏ. Vá ở `8e396e3876` (#14159), sau khi có người mất dữ liệu thật.
- **Vẫn còn:** cờ null tới trước object null, xem [VER-13](modules/s3-versioned-read.md).
- **Bài học:** liệt kê đủ các trạng thái trung gian (thư mục, con trỏ, cờ, file: có hoặc chưa) rồi mới quyết định trạng thái nào được sửa ngay.

### REG-27: Bật mã hoá mà dữ liệu vẫn nằm không mã hoá, vá từng bên ghi một

`-encryptVolumeData` được vá cho từng bên ghi trong một năm. Mỗi PR chỉ đúng cho bên nó sửa, và bên kế tiếp được tìm ra sau đó.

| PR | Bên ghi | Sai gì |
| --- | --- | --- |
| #7890, #12487 | S3 gateway, `weed-vector`, `weed-worker` | Lúc đầu gateway cần cờ riêng. Tới #12487 mới theo filer |
| `e0fc0818da` (#14560) | Worker Iceberg, row channel | Không mã hoá |
| `7332f2fe8a` (#14563) | Trình duyệt file của admin, `mq.topic.compact` | Không mã hoá. PR ghi rõ là để lại MQ broker |
| `9d8d5782ee` (#14565) | MQ broker | Có tuỳ chọn `Cipher` nhưng không nơi nào gán giá trị |
| `e0f848dd24` (#14660) | `filer.sync`, `filer.backup`, `filer.replicate` | Chỉ mã hoá khi chunk nguồn đã có khoá |

Nhóm thứ hai có mã hoá nhưng làm mất hoặc dùng sai thông tin đi kèm, nên file đọc không được:

| PR | Sai gì |
| --- | --- |
| #8154 | Lưu kích thước của bản mã hoá thay cho kích thước gốc |
| #10971 | `UploadPartCopy` chép một đoạn của chunk kèm khoá của cả chunk, và ETag bị rỗng |
| #11683 | `CopyObject` tải byte mới lên không mã hoá nhưng giữ khoá của chunk nguồn |
| #13392 | Chép trên filer làm mất `CipherKey`, `IsCompressed` và thông tin SSE |
| `1bcd283a87` (#14658) | Phiên TUS không lưu khoá, nên file hoàn tất không giải mã được |

- **Vì sao lọt:** đọc lại vẫn đúng, nên test đọc ghi thông thường luôn pass. Nhóm thứ hai được báo vì file hỏng. Nhóm thứ nhất chỉ lộ ra khi có người đọc thẳng volume server.
- **Bản sửa để lại hệ quả mới:** trước #13392, chép file đã mã hoá trên filer trả lỗi 500. Từ #13392 việc chép thành công, và đường ghi manifest có sẵn (`createManifestChunk`, không mã hoá) bắt đầu ghi khoá thật lên volume server. Khi một việc từng thất bại nay chạy được, phải đọc lại mọi bước phía sau nó.
- **Còn hở ở `8abc24894`, manifest:** chép trên filer (`weed/server/filer_server_handlers_copy.go`, `createManifestChunk`), `fs.distributeChunks` (`newShellSaveAsChunk`) và `fs.mergeVolumes` (`uploadManifestChunk`). Trên cụm thật, cả ba để lộ đủ 256 trên 256 khoá của file thử. **Ở `6d3ffdcbf` chỉ còn `fs.distributeChunks`.** Bản sửa: `70c60f8a2` (#15130, PR 103 ở fork, chép trên filer) và `00029a01d` (#15135 của Chris Lu, `fs.mergeVolumes`, trước đó nằm trong PR 104) đã merge ngày 31/12/2026; PR 104 ở fork (`fs.distributeChunks`, `06230311b2`) chưa đưa lên upstream: manifest được mã hoá khi chunk bên trong hoặc manifest cũ có khoá, không chỉ dựa vào cờ. Test: `TestCopiedManifestKeepsKeysEncrypted` (#15130), `TestDistributedManifestKeepsKeysEncrypted` (PR 104), `TestRewrittenManifestKeepsKeysEncrypted` (#15135). PR 104 từng dùng trùng tên với #15135 trong cùng package: hai PR như vậy đều xanh khi đứng riêng nhưng không biên dịch được khi cả hai được merge. Manifest đã ghi trước bản sửa vẫn còn lộ.
  - **Thao tác nào để lộ khoá qua chép trên filer, đã chạy ở `9c0e4cf644`:** file 600 đoạn nhỏ ghi nối kèm `fsync` qua mount, có hai manifest. `cp.from`, và cả `cp` lẫn `cat a > b` của coreutils 9.4 trên mount, để lộ 512 khoá. Mount tự chuyển `copy_file_range` của cả file (tới 4 GB) cho filer, và không có cờ riêng để tắt. `cp --reflink=never`, `cp --sparse=always`, `dd`, `shutil.copyfile` của Python và `CopyObject` của S3 không lộ khoá nào. Vì `cp` thường cũng gặp nên không thể trông vào vận hành: đây là lý do cần PR 103.
- **Còn hở ở `8abc24894`, log metadata:** log được mã hoá theo cờ của **filer ghi log**. S3 gateway bật cờ riêng còn filer không bật là cấu hình wiki cho phép, và khi đó khoá của mọi chunk nằm trong log ở dạng rõ, kể cả file nhỏ. Đã chạy `weed server -s3 -s3.encryptVolumeData` và tìm thấy khoá trong file `.dat`. Với `-filer.encryptVolumeData` thì không thấy. Đọc code thì cụm có filer không bật cờ cũng vậy, chưa chạy thử. Cách tránh: bật cờ trên **mọi** filer.
- **Còn hở, filer không bật cờ gộp chunk đã mã hoá:** `saveAsChunk` chỉ theo cờ của filer, nên manifest nằm không mã hoá (review sau PR 105 ở fork nêu, đã tái hiện ở `9b2b08cedb`). Bốn nơi gộp dùng hàm này: `CreateEntry`/`UpdateEntry`, `AppendToEntry`, ghi qua HTTP và giải nén. Đo với 300 chunk mã hoá, ghi nối ba lần qua filer không có cờ: 244 khoá đọc được trong log metadata, và 300 khoá khi tính cả manifest. Sửa riêng manifest thì còn 244, nên muốn hết hẳn phải mã hoá cả log. Bật cờ trên filer thì không lộ khoá nào.
  - **Hướng sửa đã thử, tạm gác theo quyết định của chủ repo (30-12-2026):** (1) `saveAsChunk` nhận danh sách chunk và mã hoá manifest khi có chunk mang khoá; (2) `logMetaEvent` đánh dấu khi gặp sự kiện đầu tiên có `CipherKey` ở entry cũ hoặc mới, từ đó `assignAndUpload` mã hoá log cho tới khi khởi động lại, và `replayUnflushedMetaLog` cũng đánh dấu; (3) `maybeMergeChunks` không gộp chunk có khoá khi filer không bật cờ, vì phép gộp ghi lại dữ liệu ở dạng không mã hoá.
  - **Số đo của hướng sửa trên cluster thật, 555 chunk mã hoá:** khoá trong log từ 499 xuống 0, khoá trong manifest từ 256 xuống 0, chunk bị ghi lại không mã hoá từ 255 xuống 0; log vẫn đọc lại đủ sau khi khởi động lại. Chưa có test riêng và chưa chạy `weed/server`.
- **Soát lại toàn bộ ở `9b38fb380` (31-12-2026), filer bật cờ:** ghi qua từng đường, rồi quét mọi needle để tìm nội dung rõ và khoá mở được một needle khác.
  - Không lộ gì: filer HTTP (PUT, nối, ghi theo offset, giải nén zip), TUS, S3 (PUT, SSE-S3, SSE-C, copy, multipart, `UploadPartCopy`, form, versioning), WebDAV, SFTP, mount Go kể cả manifest, `filer.copy`, `filer.sync` từ cụm không mã hoá, và `volume.vacuum`, `fs.verify`, `volume.fsck`, `volume.check.disk`, `fs.meta.save`, `fs.meta.load`, `s3.clean.uploads`.
  - Phép quét có đối chứng: sau `cp.from` nó tìm ra đúng 512 khoá, và nó đọc được nội dung trên cụm không mã hoá.
  - Trong code Go chỉ có 5 chỗ đóng gói manifest: `mergeIntoManifest` (theo cờ của bên gọi), filer sink (theo cờ), chép trên filer (PR 103), `fs.mergeVolumes` (#15135), `fs.verify -restoreFrom` (hiếm). `fs.distributeChunks` đi qua `mergeIntoManifest` nhưng hàm ghi của nó không mã hoá (PR 104).
  - `seaweed-block` cũng ghi không mã hoá, đã chạy thử. Tài liệu của nó nói rõ điều này (`seaweed-block/docs/operations-manual.md`), nên là giới hạn đã công bố.
  - Chỉ có unit test, chưa chạy trên cụm: MQ broker, `mq.topic.compact`, worker Iceberg, row channel, trình duyệt file của admin (chỉ đọc code).
- **Ý định của upstream về phạm vi của cờ:** cờ do từng filer tự đọc và không có chỗ nào so sánh giữa các filer, nhưng cả cụm phải đặt giống nhau. Một bình luận trong #14565 ghi: "filers that disagree on -encryptVolumeData are a misconfiguration", và #12487 mở đầu bằng "One switch for volume encryption: the filer's `-encryptVolumeData`". Vì vậy filer không bật cờ trong cụm có mã hoá là lỗi cấu hình, tránh bằng vận hành. Riêng `weed s3 -encryptVolumeData` với filer không bật cờ vẫn là cách dùng được wiki cho phép. Bình luận đọc qua kết quả tìm kiếm nên chưa xác nhận được người viết.
- **Còn hở khi mọi filer đều bật cờ, đã chạy ở `50cf6c829` (31-12-2026):** đọc từng chunk thẳng từ volume server. Ghi qua filer HTTP, chép trên filer, S3 (PUT, copy, multipart) và mount Go đều có khoá và không đọc được. Hai đường sau không có khoá và đọc được nội dung:
  - `remote.cache` (`FetchAndWriteNeedle`, volume server tự tải và ghi). Sửa thì phải gửi khoá qua gRPC cho volume server Go và Rust. Volume server bản cũ sẽ bỏ qua khoá, chunk được ghi rõ mà entry lại có khoá, nên file không đọc được khi nâng cấp dần.
  - Mount Rust `sw-fuse` (`seaweed-vfs/crates/sw-client/src/write.rs`): đọc được `cipher=true` từ filer nhưng chỉ in ra log. `sw-kd` dùng chung thư viện này, chưa chạy thử.
  - Cách tránh: dùng `weed mount` thay cho mount Rust; không dùng `remote.cache` cho dữ liệu cần mã hoá, hoặc mã hoá ổ đĩa của volume server. Chưa sửa code.
- **Còn hở, `fs.verify -restoreFrom`:** `rewriteRestoredManifest` ghi lại manifest không mã hoá khi manifest cũ không mã hoá nhưng có chunk mang khoá, và chunk bị mất là chunk không mã hoá. Đã tái hiện bằng unit test tạm. Để lại vì hiếm và khoá đó đã nằm rõ trong manifest cũ. Nếu sửa thì mã hoá khi ghi lại, đừng từ chối, vì từ chối làm mất khả năng khôi phục. Nguồn: review PR 104 ở fork.
- **Chưa rõ ý định:** chép một file có từ trước khi bật cờ thì bản chép vẫn không mã hoá, ở cả filer và S3 gateway. #14660 chọn mã hoá khi chép sang cụm khác, còn chép trong cùng cụm chưa có PR nào nói tới.
- **Bài học:** bản sửa về mã hoá phải kèm danh sách mọi bên ghi và câu trả lời cho từng bên. Câu hỏi cụ thể nằm ở mục "Câu hỏi thêm khi bản sửa ghi, chép hoặc chuyển chunk" của [checklist](checklist.md).
- **Test canh giữ:** `TestSaveFilerFileFollowsTheFilersSettings`, `TestUploadFollowsTheFilersCipher`, `TestReplicateChunksFollowsTheTargetsEncryption`, `TestCopyChunkKeepsEncryption`, `TestFilerServer_tusUpload_KeepsChunkMetadata`, `TestCipherUploadKeepsPlaintextETag`, `TestSourceEntryIsEncryptedForVolumeCipher`, `TestDecryptChunkVolumeCipher`. Mức tin cậy: đã chạy test. Trừ phần manifest, các mục "còn hở" chưa có test.

### REG-29: Volume server treo hoặc giữ bản hỏng, vá từng đường đọc một

- **Lần đầu:** `df686b43b` (#15057) cho đường đọc qua filer bỏ qua volume server không trả lời sau 200 ms.
- **Sót đường đọc log metadata:** `68dc47a52` (#15085). Mount và filer đọc file log bằng một hàm khác, và không có ai ở đó để bỏ cuộc, nên mount không thấy thay đổi của máy khác nữa.
- **Sót copy phía server:** `d067a4b6a` (#15096). `CopyObject` và `UploadPartCopy` tự hỏi từng bản sao theo thứ tự, mỗi chunk chờ lại 30 giây.
- **Nối dữ liệu của hai bản sao:** khi bản đầu bị cắt giữa chừng, đường đọc lấy phần còn lại từ bản khác. Cách này có từ trước #15057, và #15057 giữ nguyên. Volume server cắt kết nối chính vì checksum sai, nên phần đã nhận là phần hỏng. Sửa ba lần: log ở #15085, manifest và chunk log ở `2b9755260` (#15089), tải file ở `74544877f` (#15122).
- **Lộ thêm khi sửa:** một token đọc dùng chung cho cả lượt hỏi các bản sao. Bản đầu treo tới lúc token hết hạn thì bản lành cũng từ chối. #15089 cấp token riêng cho từng bản.
- **Vì sao lọt:** cùng việc "lấy một chunk" có bốn cách viết: `StreamChunk`, `ChunkStreamReader`, `fetchWholeChunk`, và phần đọc riêng của copy.
- **Cách tìm lần sau:** liệt kê mọi nơi gửi GET tới volume server, rồi hỏi hai câu cho từng nơi: bên kia im lặng thì sao, bên kia cắt giữa chừng thì phần đã nhận đi đâu ([PAT-22, PAT-26](patterns.md)).
- **Test canh giữ:** `TestReadOfAFileWhileAVolumeServerHangs`, `TestChunkStreamReaderWhileAVolumeServerHangs`, `TestOpenChunkPassesALocationThatDoesNotAnswer`, `TestFetchWholeChunkSelectsATokenForEachReplica`, `TestStreamChunkDoesNotGoOnBehindDamagedData`. Mức tin cậy: đã chạy test.

### REG-30: Số liên kết của file hard link thừa một, vá bốn lần

- **Lần đầu:** `fd9f5e707` (#14708) cho mỗi lúc chỉ một filer sửa một file hard link.
- **Sót con số đọc từ trước:** rename và update ghi lại số đã đọc, trong khi một tên khác vừa bị gỡ. Rename đè lên một tên khác của **chính file đó** thì lần nào cũng thừa một. Vá ở `499239251` (#15055).
- **Sót thứ tự khoá:** đổi dòng của tên trước rồi mới lấy khoá của file, nên filer đang giữ khoá chuyển mất tên đó ở giữa. Vá ở `d63f17657` (#15072).
- **Sót hai bên gọi:** mount giữ con số nó đã gửi thay vì con số filer trả về, và `LinkEntry` không cho biết con số được đọc từ store nào. Vá ở `f1384ace6` (#15148).
- **Vì sao lọt:** khoá bảo vệ lần **ghi**, nhưng con số đi một vòng qua nhiều bên trước khi tới đó.
- **Bài học:** với bộ đếm, lần theo con số từ lúc đọc tới lúc ghi, qua mọi bên cầm nó ([PAT-31](patterns.md)).
- **Test canh giữ:** `TestWriteOverACountFromBeforeAnUnlink`, `TestLinkCountAfterChangesAtOnce`, `TestNameMovedBeforeItsFileIsLocked`, `TestConditionalDeleteWaitsForAWriteOfALinkedName`, `TestLinkEntryWhileOtherNamesGo`, `TestFlushKeepsTheLinkCountTheFilerAnswered`. Mức tin cậy: đã chạy test.

## Vá nơi lộ lỗi, chưa tới gốc

### REG-06: Version suy từ tên file metadata

- **Lần đầu:** `6668e94963` (commit đầu của seaweedfs/seaweedfs#14620, đã merge ngày 27/12/2026 ở `7bf6c60894`) sửa phép phân tích tên để hiểu file số 0.
- **Gốc:** worker không nên suy version từ tên file. Chris Lu đổi sang đọc từ record (`683a319fdd`, cùng nhánh).
- **Lộ thêm khi sửa tới gốc:** bốn bug khác **đã có sẵn trên master lúc đó**: cập nhật chỉ đổi vị trí, cập nhật giữ nguyên version bị ghi đè, metadata log ghi sai vị trí, expire xoá file mà snapshot mới đang dùng. Đã chạy test của từng bug trên master để xác nhận chúng không do bản sửa sinh ra.
- **Dẫn:** [ICE-01, ICE-02, ICE-05](modules/iceberg-worker.md).

### REG-07: Token OAuth hết hạn

- **Lần đầu:** đổi 501 thành 401, đúng chuẩn nhưng client vẫn kẹt. Cả ba lần sửa nằm trong `c968084b34` (#11242).
- **Gốc:** client Java làm mới bằng token exchange, thứ server chưa hỗ trợ.
- **Bài học:** sửa xong phải chạy lại đúng client đã báo lỗi. Đúng chuẩn chưa có nghĩa là client chạy được.

### REG-13: Địa chỉ filer bị cộng thêm 10000 vào cổng

- **Lần đầu:** `6cab199400` (#9527) bỏ phép cộng ở worker Iceberg.
- **Sót:** worker chạy script admin nhận cùng giá trị đó và vẫn cộng thêm.
- **Gốc:** admin chỉ gửi địa chỉ gRPC, nên nơi nhận không biết có phải đổi hay không. `87fdea5330` (#9600) gửi địa chỉ đầy đủ, nơi dùng tự đổi khi kết nối, và đổi tên trường cho khớp nội dung.

### REG-15: Dọn upload thất bại xoá nhầm chunk của upload khác

- **Bối cảnh:** một file id có thể được cấp hai lần khi master đổi. Upload thất bại dọn theo file id, nên có thể xoá chunk của upload kia, vốn đã được báo thành công.
- **Lần đầu:** `90c9e9f419` (#14564) không dọn khi volume server báo id đã có người dùng.
- **Sót:** volume server đang tắt thì không báo được gì, nên bước dọn vẫn chạy và xoá nhầm khi nó sống lại.
- **Gốc:** không quyết định theo lỗi nhận được. `500e659fa9` (#14567) đưa mọi upload thất bại qua lệnh xoá có kiểm cookie, để nơi giữ dữ liệu tự từ chối.
- **Bài học:** mất câu trả lời là "không biết", xem [PAT-08](patterns.md). Điều kiện xoá phải do bên giữ dữ liệu kiểm, xem [PAT-04](patterns.md).
- **Test canh giữ:** `TestFailedUploadsAreDeletedByTheirCookies`, `TestFailedUploadDeletedWhereItIsStored`.

## Siết kiểm tra làm hỏng cụm thật

### REG-08: Hai bản siết bảo mật bị lùi trong một ngày

- **`43a8c4fdca` (#9472)** lùi #9440: volume server từ chối lệnh quản trị khi không có whitelist. Trên cụm nhiều máy, IP của master không phải loopback, nên **mọi** lệnh cấp volume bị từ chối.
- **`f51468cf73` (#9474)** lùi #9443: master đòi IP trong heartbeat trùng với IP kết nối. Trên docker-compose và k8s, volume server khai hostname, nên không volume nào đăng ký được.
- **Vì sao lọt:** đúng trên một máy. Tác giả ghi rõ hướng làm lại: phân biệt master với người quản trị, và phân giải hostname trước khi so.
- **Bài học:** kiểm tra mới về địa chỉ hoặc danh tính phải thử trên cụm nhiều máy có hostname, với cấu hình mặc định.

## Đổi hành vi mà bên khác dựa vào

### REG-09: Che giấu mục không có quyền làm client tưởng mất bảng

- **Lần đầu:** `4ec564469a` (#11365) đổi mọi từ chối thành "không có".
- **Sinh ra:** người vừa load được bảng nhận 404 khi ghi. Vá ở `9a365549c3` (#11650).
- **Lỗ hổng còn lại của ý tưởng:** `8c3d8fcea0` (#11905), rồi `4bdbfbaaa8` (#11912) vì ARN viết khác vẫn dò được tên.

### REG-10: Một thư mục một record làm bảng đổi tên không commit được

- **Lần đầu:** `6f93f87446` đòi vị trí nằm trong namespace của bảng.
- **Sinh ra:** bảng đổi tên sang namespace khác giữ file ở namespace cũ, nên mọi commit bị từ chối. Vá ở `2143761319` (#12515).
- **Vì sao lọt:** test chỉ có bảng nằm đúng chỗ. Rename là trường hợp chuẩn khiến tên và vị trí lệch nhau, phải luôn có trong test.

### REG-11: Cho client chọn vị trí làm kẹt cả namespace

- **Lần đầu:** `8bb5c069ec` (#13160) cho phép vị trí "còn trống".
- **Sinh ra:** thư mục của chính namespace cũng còn trống. Một bảng chiếm nó thì mọi bảng sau trong namespace bị báo trùng. Vá ở `d884626249` (#13719).
- **Vì sao lọt:** thiếu trường hợp biên của quy tắc "tại, dưới hoặc trên".

### REG-12: Thêm endpoint vào câu trả lời làm client mất credential

- **Lần đầu:** `9554e259dd` (#9109) trả thêm địa chỉ S3 cho client.
- **Sinh ra:** DuckDB xin credential, nhận được mỗi địa chỉ, bỏ credential của mình và gặp 403. Vá ở `d448e9db7b` (#10570).
- **Bài học:** thêm trường vào câu trả lời cũng là đổi hành vi.

### REG-22: Danh sách quyền được lưu cho có bỗng thành giới hạn

- **Lần đầu:** `d6d5e99f9b` (#13325) sửa một lỗi bảo mật: key của service account từng có đủ quyền của user cha. Từ đó danh sách quyền lưu trong service account là **giới hạn** của key.
- **Sinh ra:** API tạo service account vẫn chép quyền của user cha tại lúc tạo, việc trước đó vô hại. Nay key không dùng được quyền mà user cha được cấp sau này, hoặc có qua policy. Vá ở `4d66fad6c5` (#14605), gần bốn tuần sau.
- **Vì sao lọt (suy đoán):** soát mọi nơi **đọc** danh sách này, không soát nơi **ghi** nó.
- **Test canh giữ:** `TestCreateServiceAccountFollowsItsParent`.

### REG-24: Nâng thư viện test làm hỏng test thừa kế từ dự án khác

- **Lần đầu:** `3c3f28781c` (#14804), Dependabot nâng `assertj` từ 3.12.2 lên 3.27.7 cho client HDFS.
- **Sinh ra:** test hợp đồng của Hadoop được biên dịch sẵn với bản cũ, gọi một hàm không còn nữa và hỏng với `NoSuchMethodError`. Các PR chạy job này sau đó đều đỏ, như PR 88 và PR 93 ở fork. Vá ở `85724ac40f` (#14904), kèm quy tắc để Dependabot không nâng lại.
- **Bài học:** thư viện mà code **biên dịch sẵn** của người khác đang gọi thì phiên bản do họ quyết định. PR đỏ vì lý do không liên quan thì kiểm job đó trên master trước khi tìm lỗi trong PR.

### REG-26: Cho tự động gộp file của bảng nhiều spec làm một lỗi có sẵn dễ xảy ra hơn

`4294030c56` (#14320, PR 54 ở fork), và `dcce38b4b5` (#14983) của Javier de la Torre, bản sửa đã vào master ngày 30/12/2026. Quy tắc rút ra nằm ở [ICE-35](modules/iceberg-worker.md). Spec là cách chia partition của bảng.

- **Chuyện gì:** detection từng bỏ qua mọi bảng có file dữ liệu của nhiều spec. #14320 bỏ giới hạn đó, vì job vốn gộp riêng từng spec. Tuy nhiên, `compact` và `rewrite_manifests` đọc giá trị partition cũ bằng schema hiện tại. Khi cột dùng để chia partition đã bị xoá, mọi partition của spec cũ đều thành null và giống nhau.
- **Hậu quả:** nếu bảng có equality delete, `compact` làm mất dòng còn sống, và `rewrite_manifests` làm dòng đã xoá xuất hiện lại.
- **Lỗi có trước #14320:** test của #14983 cũng fail trên commit ngay trước đó (`b706bf5f67`). Khi ấy, các bảng này chỉ được gộp khi một thao tác khác tới hạn, vì mỗi job chạy mọi thao tác đã cấu hình. Từ #14320, detection tự đề xuất gộp.
- **Vì sao bị sót:** test của #14320 có bảng nhiều spec, nhưng không có bảng vừa nhiều spec vừa mất cột.
- **Bài học:** trước khi bỏ một điều kiện bỏ qua, hãy tìm hiểu điều kiện đó đang che những gì. Thử các bước phía sau trên bảng có đủ lịch sử thay đổi, và so từng dòng dữ liệu trước và sau.
- **Test canh giữ:** `TestMaintenanceAfterThePartitionColumnWasDroppedKeepsTheLiveRows`, `TestCompactionIsNotPlannedForPartitionsThatWereLost`.

### REG-28: Mở rộng điều kiện thử lại làm một lỗi có sẵn thành mất dữ liệu

- **Chuyện gì:** `util.Retry` từng chỉ thử lại khi thông báo lỗi có chữ "transport". `19ce7c0b6f` (#10429) cho nó thử lại với mọi lỗi mạng tạm thời, có từ bản 4.41. `saveAsChunk` trên filer gọi `util.Retry` nhưng dùng lại reader đã đọc hết, nên lần thử lại lưu một manifest rỗng. File giữ nguyên dung lượng và đọc ra toàn số 0.
- **Dễ gặp hơn từ 4.53:** `cdea7e79e0` (#12462) cho filer gộp mỗi 256 chunk nhỏ. Trước đó cần khoảng 10.000 chunk.
- **Đã tái hiện:** một volume server còn báo sống nhưng filer không nối tới được thì 5 trên 16 và 10 trên 16 file hỏng, dù mọi lệnh ghi báo thành công. Volume server bị tắt hẳn, hoặc từ chối vì quá tải, thì không bị.
- **Hệ quả phụ:** các chunk dữ liệu còn trên volume server nhưng không entry nào liệt kê, nên `volume.fsck` coi là rác. Không chạy nó ở chế độ xoá trên cụm nghi bị lỗi này.
- **Bài học:** khi một hàm thử lại dùng chung bắt đầu thử lại nhiều loại lỗi hơn, soát mọi nơi gọi nó: công việc bên trong có chạy lần thứ hai được không? ([PAT-24](patterns.md))
- **Bản sửa:** PR 105 ở fork, đã merge trên upstream là `21a9d80e08` (#15009). Test trên nhánh đó: `TestManifestIsWholeAfterAFailedUpload`.

## Tối ưu cho một kiểu tải làm chậm kiểu khác

### REG-23: Đọc trước tám thư mục

- **Lần đầu:** `7b3983f154` (#12438) đọc trước tám thư mục cho listing đệ quy. Bucket có nhiều thư mục nhỏ nhanh hẳn lên.
- **Sinh ra:** trang kết thúc bên trong một thư mục lớn không dùng tới thư mục nào trong số đó, và trang sau lại đọc cả tám. Thư mục 1.000 file thì một trang 1.000 key tốn khoảng 12 lần listing thay vì 3. Vá ở `938e5767f5` (#14820): bắt đầu bằng một, chỉ tăng khi thấy có ích.
- **Bài học:** đọc trước thì bắt đầu nhỏ rồi mới tăng. Đo cả kiểu tải ngược với kiểu đang tối ưu.
- **Test canh giữ:** `TestRecursiveListingReadsLittleAheadOfALargeFolder`.

## Thiếu trường hợp, bắt được trước khi merge

Các PR này không để bug lọt ra ngoài. Giữ lại vì cho thấy bản sửa đầu thường thiếu gì, và lần rà lại tìm ra bằng cách nào. Nội dung của REG-19 và REG-20 lấy từ các commit con ghi trong mô tả của commit đã merge.

### REG-19: Danh sách rỗng thành 404, rồi bộ lọc xuống filer

- **Bản đầu** của `1f2f2ab8cc` (#14656) hỏi namespace có tồn tại không khi danh sách ra rỗng.
- **Sót trang sau:** có page token thì bỏ qua bước hỏi, nên namespace cha không có vẫn ra 200.
- **Sửa thêm lại sinh lỗi mới:** để list nhanh hơn, prefix được chuyển xuống filer. Store MongoDB từ chối prefix chứa ký tự NUL, nên request như vậy từ danh sách rỗng thành 500. Cuối cùng chỉ prefix gồm ký tự hợp lệ của tên namespace mới được chuyển xuống.
- **Còn hở:** không thấy test nào cho prefix chứa NUL.
- **Bài học:** đẩy một điều kiện xuống tầng dưới thì phải hỏi tầng đó từ chối những giá trị nào, ở **mọi** store chứ không chỉ leveldb. Listing có phân trang thì thử cả trang cuối.

### REG-20: Kiểm tra UUID của file metadata, ba lỗ liên tiếp

- **Bản đầu** của `58b012fc8e` (#14662) so UUID trong file với UUID của bảng.
- **Thiếu UUID:** format v1 cho phép không có `table-uuid`. Lần đầu ghi UUID rỗng, và mọi commit sau có UUID thật đều bị từ chối.
- **Không đọc được thành yêu cầu sai:** filer quá hạn từng trả 400, tức bảo client là request của họ sai. Nay chỉ file không tồn tại mới là 400.
- **Bảng chưa có file nhưng đã có bản sao trong record:** được coi như bảng mới và nhận UUID bất kỳ, nên client đang giữ bảng thấy nó đổi danh tính.
- **Bài học:** với mỗi phép so, liệt kê đủ ba trạng thái của **cả hai** vế: có, thiếu, không đọc được. Xem [PAT-09](patterns.md).

### REG-21: Hai job cùng encode một volume, bản sửa phải bổ sung mười lần

PR 85 ở fork, trên upstream là seaweedfs/seaweedfs#14918. Chưa merge: ngày 29/12/2026 tác giả quyết định đóng PR upstream để làm lại kế hoạch hoàn thiện hơn. Bấm Run lúc lượt theo lịch bắt đầu thì một volume có hai job EC, và hai job xoá shard của nhau.

- **Bản đầu** chỉ sửa admin: lượt theo lịch không huỷ job mà lượt bấm tay còn giữ.
- **Thiếu lúc buông job:** dấu "đang giữ" chỉ gỡ khi cả lượt xong, nên job đã bỏ giữa chừng vẫn chặn việc mới của volume đó. CodeRabbit tìm ra.
- **Thiếu cả một tầng:** job EC tự nó tin rằng chỉ có mình. Chạy trên cụm thật mới thấy hậu quả là **mất volume** (12 trên 16 lần chạy trên master), không chỉ là chạy thừa. Nên thêm phần worker: chỉ lùi lại shard do chính nó ghi, không dọn bản EC đủ, mỗi job một thư mục làm việc riêng.
- **Thiếu trường hợp không trả lời:** bước dọn coi server không trả lời như server không có shard, nên có thể dọn mất bản EC đang đủ. Gemini Neon tìm ra.
- **Thiếu hai chỗ nữa:** bảng job quá 1.000 mục thì bước dọn bảng xoá cả bản ghi còn được giữ, và số shard "đủ" được tính từ tỉ lệ trong yêu cầu, không phải từ shard đang có trên server. CodeRabbit tìm ra.
- **Hai bên dùng hai ngưỡng khác nhau:** job được xoá volume gốc khi có từ 10 trên 14 shard, vì thế là đủ dựng lại, còn bước dọn chỉ giữ bộ đủ 14. Bộ 10 đến 13 shard bị coi là đồ sót và bị xoá, mất volume. Greptile tìm ra khi review trên upstream. Cách sửa họ đề xuất, giữ mọi bộ từ 10 shard, lại chặn mãi volume có đồ sót của một job đã chết. Lần này sửa bằng cách phân biệt qua plan: detection ghi vào plan những shard nó đã thấy, shard không có trong plan là mới có, nên không dọn. Cách này vẫn hở, xem hai mục dưới.
- **Kiểm tra rồi mới ghi, không cùng một bước:** hai lượt cùng xem bảng job trước khi bên nào kịp ghi thì cả hai cùng nhận một volume. Lần đầu đo với một volume thấy khe dưới 1 ms nên coi là bỏ qua được. Job được ghi lần lượt từng cái, mỗi cái kèm một lần ghi đĩa, nên với 500 volume khe là 28 ms. CodeRabbit nêu trên upstream. Nay mỗi lượt kiểm tra và ghi toàn bộ job trong một lần giữ khoá. Không loại job trùng khoá trong cùng một lượt, vì `ec_balance` cần nhiều job cho một volume.
- **Gộp hai câu trả lời khác nhau:** "không có shard" và "có shard nhưng không đọc được index" cùng là lỗi `Unknown`, nên bước dọn coi server thứ hai như trống. Và một shard lạc của lần encode khác làm cả bộ đủ bị coi là đồ sót. CodeRabbit nêu trên upstream.
- **Một ngoại lệ dựa trên suy đoán:** bước dọn vẫn bỏ qua lỗi "không đọc được index" nếu detection đã thấy các shard đó, với lý do một lần truyền dở để lại đúng tình trạng này. Thử trên server thật thì không phải: thiếu file index thì server không mount và trả "not found", file rỗng hoặc bị cắt dở thì server vẫn trả đủ danh sách shard. Nay mọi lỗi khác "not found" đều làm bước dọn dừng, kể cả khi không server nào trả lời được.
- **Chỉ thử với server Go:** server Rust trả `ec volume N not found` viết thường, code chỉ nhận bản viết hoa của server Go. Trên cụm Rust, đồ sót của một job đã chết không bao giờ được dọn, và rollback không trả lại quyền ghi cho volume gốc. Tìm ra khi đọc lại code của cả hai server cho nhận xét trên.
- **Plan không nói được shard là của ai:** detection chạy đúng lúc job đầu đã kiểm tra xong 10 trên 14 shard và sắp xoá volume gốc, thì shard của job **đang chạy** cũng vào plan của job sau và bị dọn như đồ sót: mất 8/8 file. Reviewer trên upstream nêu. Nay bộ shard đủ dựng lại volume không bao giờ bị job dọn. Đồ sót từ 10 đến 13 shard của một job đã chết cần người vận hành chạy `ec.encode -volumeId=<id>` trong shell (đã thử trên cụm thật), và thông báo lỗi ghi sẵn lệnh này.
- **Mỗi lần encode có tỉ lệ riêng:** bước dọn lấy một tỉ lệ chung cho mọi shard tìm thấy, nên shard của hai lần encode khác tỉ lệ bị đánh giá sai. Rồi một server có hai ổ đĩa lại có thể giữ shard của nhiều lần encode, mà chỉ báo tỉ lệ của một ổ. Reviewer nêu ở hai lượt liên tiếp. Nay mỗi lần encode được xét theo tỉ lệ của nó, và server có shard lẫn lộn thì không dọn.
- **Test tích hợp đầu tiên không chứng minh được gì:** nó chỉ xem volume còn đọc được không, nên vẫn pass khi hai lượt không hề chồng nhau. Nay nó đòi lượt theo lịch bắt đầu trong lúc có job đang chờ, mỗi volume có một job thành công, và không volume nào được worker chạy hai lần.
- **Mười lượt vá ở nơi lộ lỗi:** kiểm tra rồi mới xoá luôn còn một khe, dù kiểm tra kỹ tới đâu. Gốc là một volume có hai job. Với một job cho mỗi volume, cách dọn của master không sai.
- **Bài học:** sửa một lỗi đồng thời thì liệt kê ba thứ: mọi nơi **xoá** khỏi trạng thái dùng chung, mọi nơi **buông** nó ra, và điều gì xảy ra khi một bên **không trả lời**. Nếu một bên có ngưỡng để làm việc không lùi lại được, bên bảo vệ phải dùng đúng ngưỡng đó. Thử cả cách sửa mà review đề xuất với trường hợp đang chạy đúng, trước khi làm theo. Đo một khe thì đo với số lượng lớn nhất mà cấu hình mặc định cho phép, không chỉ với một phần tử. Lý do của một ngoại lệ phải được thử trên server thật trước khi viết vào code. Giữa mất dữ liệu và một việc phải làm tay, chọn việc làm tay, nhưng phải thử lối thoát đó và ghi nó vào thông báo lỗi. Code so nội dung câu lỗi thì phải thử với cả server Go và Rust (`VOLUME_SERVER_IMPL=rust`).
- **Còn hở:** job đầu xoá volume gốc đúng giữa lúc job sau kiểm tra và dọn, khoảng 33 ms. Greptile cũng nêu, và đã dựng lại được: mất cả volume. Muốn đóng thì cần khoá cho từng volume giữ suốt job, hoặc lệnh xoá có điều kiện ở volume server.
- **Phần admin được tách ra PR 101 ở fork** và đã được merge ở `e896481de2` (#14943). `clearWaitingJobQueue` có từ `18ccc9b773` (#8496), khi các lượt chạy lần lượt nên job còn chờ chỉ là bản ghi cũ. `ae170f1fbb` (#8720) cho nút Run có hàng đợi riêng, nên giả định đó không còn đúng: hàm này đánh dấu job là canceled nhưng job vẫn nằm trong hàng đợi và vẫn chạy. Bài học: khi thêm một nơi thứ hai tạo ra dữ liệu dùng chung, hãy tìm mọi hàm dọn dẹp dữ liệu đó và xem chúng đang giả định điều gì.
- **Test canh giữ (trên nhánh của PR 85):** `TestRunBeforeScheduledRunKeepsEcVolumes`, `TestTwoEncodesOfOneVolumeKeepItsData`, `TestFullJobTableKeepsTheJobsARunHolds`, `TestScheduledRunClearsWaitingJobsNothingWillRun`, `TestTwoRunsTakeTheSameWorkOnce`, `TestEnsureCleanEcStartKeepsEcCopy`.

### REG-25: Đếm số job đang chạy, rồi mở rộng bản sửa quá mức cần thiết

PR 97 ở fork, commit `1484b7a035`, `aca7a9741a` và `004c73ddfe`. PR upstream #14942 đã được tác giả đóng, chưa merge. Trên master, `global_execution_concurrency` chỉ là số goroutine của mỗi lần gọi `dispatchScheduledProposals`, nên hai lần gọi chồng nhau có thể chạy gấp đôi giới hạn. PR 97 cho admin đếm những job có cùng `job_type` mà chính admin đã giao và chưa kết thúc.

- **Các bản trước đó** còn đếm cả những job mà worker liệt kê trong heartbeat, để tính job đã vượt quá thời gian cho phép nhưng chưa dừng. Mỗi lần CodeRabbit tìm ra một chuỗi sự kiện còn sót, bản sửa lại dài thêm: hai lần chạy của cùng một job có chung mã job, heartbeat cũ chưa liệt kê lần chạy mới, và lần chạy cũ bị ngừng đếm cùng với lần chạy mới. Phần code chính đã lên tới 146 dòng.
- **Quyết định đầu tiên:** chưa có người dùng nào báo gặp những trường hợp này, nên toàn bộ phần đếm theo heartbeat được bỏ. Khi review #14942, Greptile và CodeRabbit cùng nêu lại job đã bị huỷ nhưng chưa dừng. Người mở PR thấy trường hợp này không hiếm: cụm càng nhiều worker thì càng dễ có một worker rảnh nhận job tiếp theo.
- **Bản hiện tại** (`004c73ddfe`) chỉ đếm thêm job mà chính admin vừa huỷ, khi worker còn liệt kê job đó, tối đa 30 giây (`completedJobEchoGrace`). Code chính thêm khoảng 56 dòng.
- **Điều được chấp nhận, giống như trên master:** số job có thể tạm thời vượt giới hạn khi một job cần hơn 30 giây để dừng, khi worker viết bằng Rust chưa dừng job (worker này không liệt kê job trong heartbeat), khi job còn chạy từ trước lúc admin khởi động lại, và khi job được gửi qua `/jobs/execute`. `4eb51f2e9c` (#14941) làm cho job mã hoá dừng gần như ngay khi bị huỷ.
- **Bài học:** trước khi sửa theo một góp ý của người review, hãy hỏi trường hợp đó có xảy ra trong thực tế không, kể cả trên cụm có nhiều worker, và code thêm vào có đáng với chi phí bảo trì không. Khi góp ý thứ hai cho cùng một phần code xuất hiện, hãy xem lại phần đó có thật sự cần cho lỗi gốc hay không, trước khi sửa tiếp. Nếu sau này cần đếm theo heartbeat: việc admin ngừng chờ một job và việc worker đã dừng job đó là hai sự kiện khác nhau, và một mã job có thể có nhiều lần chạy cùng lúc.
- **Lỗi do chính bản sửa gây ra:** thời gian chờ giới hạn chung bị tính vào `OrphanRehomeGrace`, là 30 giây mà admin chờ worker phù hợp với job. Khi giới hạn vừa có chỗ, admin huỷ ngay các job trong hàng đợi. CodeRabbit tìm ra khi review #14942, và commit `aca7a9741a` sửa bằng cách kiểm tra giới hạn trước khi lấy job. Bài học: khi thêm một lý do chờ mới vào vòng lặp có sẵn, hãy kiểm tra mọi đồng hồ đang đo thời gian chờ trong vòng lặp đó.
- **Quyết định cuối (30/12):** người mở PR 97 quyết định không theo hướng này nữa. `global_execution_concurrency` hoạt động đúng với định nghĩa trong mã nguồn: đó là số job mà một lần gọi `dispatchScheduledProposals` chạy song song. Chưa có báo cáo nào cho thấy cần giới hạn tổng số job theo `job_type`, trong khi cách giới hạn đó tạo thêm nhiều trường hợp khó xử lý và khó bảo trì. Phần cần sửa là định nghĩa "group" trong wiki.
- **Test canh giữ (trên nhánh của PR 97):** `TestGlobalConcurrencyIsSharedByOverlappingDispatches`, `TestGlobalConcurrencyWaitDoesNotUseUpTheOrphanGrace`, `TestGlobalConcurrencyCountsACanceledJobUntilItStops`.

## Lùi lại

### REG-14: Lùi một PR làm mất luôn bản sửa đúng nằm chung

- **Chuyện gì:** #9440 còn chứa một bản sửa khác (CIDR sai làm chương trình panic). Lùi PR làm mất bản sửa đó, và nó phải được đưa lại trong chính PR lùi (`43a8c4fdca`, #9472).
- **Bài học:** mỗi PR một bản sửa. Khi lùi một PR, đọc lại toàn bộ diff để xem có gì đúng nằm chung.
