# Bản sửa từng sinh thêm bug, hoặc chưa phủ đủ

Mỗi mục trả lời: sửa gì, sót gì, vì sao lọt, và câu nào trong [checklist](checklist.md) đã có thể chặn được.

Trong 12 tháng gần đây, `weed/` có khoảng 3.970 commit, và khoảng 90 commit nêu tên một PR trước đó là nguyên nhân. Con số 90 là ước lượng bằng cách tìm chữ, chưa đọc từng commit.

## Tổng hợp

| Kiểu sót | Mục | Câu trong checklist |
| --- | --- | --- |
| Vá một chỗ, sót chỗ làm cùng việc | REG-01 đến REG-05, REG-16 | 2. Chỗ tương tự |
| Vá nơi lộ lỗi, chưa tới gốc | REG-06, REG-07, REG-13, REG-15 | 1. Gốc |
| Siết kiểm tra làm hỏng cụm thật | REG-08 | 6. Production |
| Đổi hành vi mà bên khác đang dựa vào | REG-09 đến REG-12 | 3. Bên phụ thuộc |
| Lùi cả bản sửa đúng cùng với bản sửa sai | REG-14 | 6. Production |
| Thiếu trường hợp, bắt được trước khi merge | REG-19, REG-20 | 5. Đầu vào biên |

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

- **Vì sao lọt:** bản sửa dừng ở nơi báo cáo lỗi chỉ tới. Hàng 2 và 3 còn là **hệ quả của chính bản sửa**: khi A đổi hành vi, B đang dựa vào A thành sai.

### REG-16: Bản copy đảo thứ tự các chunk chồng nhau

- **Lần đầu:** `780760fccc` (#11884) xếp chunk đích theo thời gian của chunk nguồn, nhưng chỉ cho `UploadPartCopy`.
- **Sót:** `CopyObject` và `RenameObject`, vá ở `35300894f3` (#14607) hơn hai tháng sau. File từng được sửa tại chỗ qua mount có thể ra bản copy mang dữ liệu cũ.
- **Lộ thêm khi soát:** `RenameObject` của một key có key lồng bên dưới copy các manifest như thể chúng là dữ liệu, rồi xoá nguồn, tức mất dữ liệu.
- **Cách tìm lần sau:** liệt kê mọi nơi tạo danh sách chunk mới từ một entry có sẵn, rồi hỏi hai câu: thứ tự chồng nhau có giữ không, manifest đã mở chưa.
- **Test canh giữ:** `TestCopyObjectPreservesSourcePrecedence`, `TestRenameKeyHoldingNestedKeysCopiesTheObject`.

### REG-17: "Không đọc được" thành "không có", sửa năm lần

- **Chuyện gì:** cùng một lỗi trên đường tìm version hiện hành được sửa ở từng chỗ một: hàm đọc chung `c27d7fe5a4` (#12083), đường xoá `10ea662522` (#12482), cập nhật object lock `249f04e63a` (#12592), rồi GET, HEAD và attributes `4cb096e32f` (#13289). PR 93 ở fork là lần thứ năm, cho nhánh bản null.
- **Vì sao lọt:** #12083 tự ghi trong mô tả rằng hàm bên cạnh "has the same collapse pattern" và để lại. #13289 sửa nhánh có con trỏ, không sửa nhánh bản null nằm ngay bên dưới. Ba handler chép cùng một đoạn, nên phải sửa đủ ba nơi.
- **PR 93 cũng sót ở commit đầu:** `versionMissCode` vẫn trả 404 khi lần tìm delete marker của bản null thất bại, và GET có điều kiện hoặc có tên version trả 500 ở chỗ GET thường trả 503. CodeRabbit tìm ra, không phải checklist. Commit `65fb4fd710` sửa cả ba và bỏ ba bản chép.
- **Và sót lần nữa:** nhánh đọc lại `.versions` nằm ngay trong hàm đang sửa vẫn panic, xem VER-17. Khi sửa một hàm thì đọc hết mọi lần gọi filer trong hàm đó, kể cả trong vòng thử lại.
- **Còn lại:** ghi có điều kiện (`checkConditionalHeaders`) vẫn trả 500 khi lần đọc thất bại. Không sai dữ liệu, nên PR 93 không đụng tới.
- **Bài học:** với một lớp lỗi, tìm theo **mẫu code** (mọi nơi kiểm tra `err == nil` hoặc `err != nil` sau một lần đọc filer), không tìm theo triệu chứng. Bỏ được bản chép thì bỏ.

### REG-18: Khoảng chờ cho thứ đang tới, phủ từng trạng thái một

- **Lần đầu:** `96321141cc` (#13063) thêm khoảng chờ khi con trỏ trỏ tới file chưa có.
- **Còn sót:** thư mục trống chưa có con trỏ. Vá ở `8e396e3876` (#14159), sau khi có người mất dữ liệu thật.
- **Vẫn còn:** cờ null tới trước object null, xem [VER-13](modules/s3-versioned-read.md).
- **Bài học:** liệt kê đủ các trạng thái trung gian (thư mục, con trỏ, cờ, file: có hoặc chưa) rồi mới quyết định trạng thái nào được sửa ngay.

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

## Thiếu trường hợp, bắt được trước khi merge

Hai PR này không để bug lọt ra ngoài. Giữ lại vì cho thấy bản sửa đầu thường thiếu gì, và lần rà lại tìm ra bằng cách nào. Nội dung lấy từ các commit con ghi trong mô tả của commit đã merge.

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

## Lùi lại

### REG-14: Lùi một PR làm mất luôn bản sửa đúng nằm chung

- **Chuyện gì:** #9440 còn chứa một bản sửa khác (CIDR sai làm chương trình panic). Lùi PR làm mất bản sửa đó, và nó phải được đưa lại trong chính PR lùi (`43a8c4fdca`, #9472).
- **Bài học:** mỗi PR một bản sửa. Khi lùi một PR, đọc lại toàn bộ diff để xem có gì đúng nằm chung.
