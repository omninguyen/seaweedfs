# Điều kiện để một bản sửa được xem là đầy đủ

Trả lời đủ 7 câu trước khi mở PR. Câu nào chưa trả lời được thì bản sửa chưa xong.

Checklist làm giảm rủi ro, không bảo đảm hết bug.

Bảy câu chỉ hỏi hướng đang chọn **có đủ không**. Chúng không hỏi có hướng nào **tốt hơn không**. Phần dưới đây làm việc đó, và phải làm trước.

## Trước khi chọn hướng sửa

1. **Xem upstream đang làm gì.** Fetch upstream và tìm PR đang mở lẫn đã merge về đúng đoạn code này, lúc bắt đầu và **một lần nữa ngay trước khi mở PR**. PR 106 và PR 107 ở fork mở ngày 01-01-2027, hai giờ trước và bảy giờ trước khi upstream merge bản sửa của chính hai lỗi đó (`fbeddf5b9`, #15340 và `c60d8d8ad`, #15448), nên cả hai đã được đóng.
2. **Đọc quyết định đã có.** Tìm PR đã viết và đã sửa đoạn code này (`git log -S`, `git log -L`). Đọc cả phần review, không chỉ commit và mô tả: thiết kế hay đổi giữa chừng mà mô tả không được cập nhật ([VER-01](modules/s3-versioned-read.md)).
3. **Hỏi lý do của code sắp sửa còn đúng không.** Đoạn né một vấn đề cũ có thể đã thừa từ khi vấn đề đó được sửa ở nơi khác ([VER-07](modules/s3-versioned-read.md)).
4. **Viết ra ít nhất hai hướng**, trong đó một hướng **bớt code** thay vì thêm. So: sửa ở mấy chỗ, còn bản chép nào không, số lần gọi filer, thay đổi vận hành.
5. **Tạm gác checklist một lúc.** Nếu được viết lại đoạn này từ đầu thì sẽ viết thế nào? Hướng đó khác hướng đang chọn ở đâu, và vì sao không chọn nó?

Chọn hướng ít thay đổi hơn vẫn là câu trả lời tốt, miễn là đã cân nhắc và ghi lại lý do.

## 1. Gốc

> Giá trị sai sinh ra ở đâu? Bản sửa có tới được chỗ đó không, hay chỉ vá ở nơi nó lộ ra?

- Lần ngược từ triệu chứng tới nơi **đầu tiên** giá trị sai xuất hiện.
- Nếu bản sửa làm một phép suy đoán đoán giỏi hơn, hỏi tiếp: vì sao phải đoán, có nguồn nào nói thẳng giá trị đó không?
- Ví dụ: worker suy ra version từ tên file metadata. Vá phép phân tích tên chỉ chữa một kiểu tên. Đọc version từ record thì hết cả lớp lỗi ([ICE-02](modules/iceberg-worker.md)).
- Gốc có thể nằm ở hai tầng: bên giao việc giao trùng, và bên làm việc tin rằng chỉ có mình nó. Sửa cả hai, vì bên làm việc còn có thể bị gọi trùng từ nguồn khác ([REG-21](fix-regressions.md)).

## 2. Chỗ tương tự

> Còn code nào làm cùng việc này theo cùng cách không?

- Tìm theo tên hàm được gọi, theo khoá attribute, theo cặp thao tác (kiểm tra rồi ghi, đọc rồi ghi lại cả map).
- Soát các cặp hay bị quên: bảng và view; commit và transaction; create, stage-create và create-on-commit; REST và S3 Tables; bảng và bucket; worker và gateway.
- Với S3 gateway: GET, HEAD, attributes, copy và listing; có điều kiện và không điều kiện; có filer chủ và không có; đường đọc và đường ghi của cùng dữ liệu.
- Với bảng hoặc hàng đợi dùng chung: liệt kê **mọi** nơi xoá khỏi nó, gồm huỷ, hoàn tất, dọn khi đầy và dọn theo tuổi ([REG-21](fix-regressions.md)).
- Với việc đọc chunk từ volume server: GET qua filer, S3 gateway, copy phía server, manifest, log metadata, mount ([REG-29](fix-regressions.md)).
- Với policy: bucket policy, policy của user, group và role, trust policy, session policy, table bucket, vector bucket, trang admin, lệnh shell ([PAT-29](patterns.md)).
- Với key của S3, thử cả các key **dùng chung chỗ** trên filer: `key` và `key/` là một đường dẫn, `key.versions/x` nằm chung thư mục với các version của `key` ([VER-25, VER-26](modules/s3-versioned-read.md)).
- Phải thêm cùng một nhánh `if` vào từ ba chỗ trở lên thì dừng lại: gộp các bản chép thường là bản sửa đúng hơn ([REG-17](fix-regressions.md)).
- Đây là thiếu sót hay gặp nhất trong lịch sử của ba module Iceberg: xem [REG-01 đến REG-05](fix-regressions.md).

## 3. Bên phụ thuộc

> Ai đang dựa vào hành vi cũ?

- Trạng thái và dashboard, log cảnh báo, mã HTTP mà client dùng để quyết định thử lại, code gọi hàm này ở module khác.
- Bản sửa làm một thất bại thành thành công thì lỗi cũ có còn được báo ở đâu không? ([ICE-32](modules/iceberg-worker.md))
- Đổi **nghĩa** của một trường đã lưu thì soát mọi nơi **ghi** nó, không chỉ nơi đọc ([REG-22](fix-regressions.md)).
- Client gửi header, tham số hoặc trường mà code không đọc thì có được báo không? Bỏ qua rồi trả 200 là để client hành động theo một điều sai ([PAT-30](patterns.md)).
- Siết việc nhận dữ liệu mới thì dữ liệu **đã lưu** có còn đọc được như trước không? ([PAT-29](patterns.md))

## 4. Đồng thời

> Dữ liệu đổi ở giữa lúc đọc và lúc ghi thì sao?

- Với mỗi cặp đọc rồi ghi, thử bốn trường hợp: bị sửa, bị xoá, bị xoá rồi tạo lại cùng tên, bị đổi tên.
- Lần ghi có điều kiện theo đúng thứ đã đọc không? Điều kiện có đủ mạnh không (cùng tên, cùng version, cùng UUID đều có thể trùng)?
- Mất câu trả lời thì có dọn nhầm thứ đã ghi thành công không?
- Cùng một việc tới hai lần **cùng lúc** thì sao: client hết kiên nhẫn gửi lại, người bấm hai lần, lượt bấm tay gặp lượt theo lịch? Đi qua từng bước và hỏi lần thứ hai thấy gì ở đó ([PAT-19](patterns.md)).
- Hỏng giữa chừng rồi làm lại: lần làm lại có xoá thứ người khác vừa ghi không? ([PAT-17](patterns.md))
- Lần thử lại có gửi lại **đủ dữ liệu** không? Reader đã bị lần đầu đọc hết thì lần sau gửi 0 byte và vẫn báo thành công ([PAT-24](patterns.md)).
- Mất câu trả lời của một lần ghi: có gửi lại ngay không, và có xoá thứ vừa upload không? ([PAT-21](patterns.md))
- Lần ghi **trả lỗi** thì có chắc là chưa ghi gì không? Store không có transaction có thể đã lưu rồi mới lỗi. Ai được báo về phần đã đổi? ([PAT-27](patterns.md))
- Giá trị sắp ghi được đọc trước hay sau khi có khoá? Bộ đếm đi qua những bên nào? ([PAT-31](patterns.md))
- Thay đổi **cũ hơn** tới sau lần xoá thì có làm thứ đã xoá sống lại không? ([PAT-28](patterns.md))
- Thứ mình vừa ghi có quay lại dưới dạng sự kiện và đè bản mới hơn đang giữ trong RAM không? `filer.remote.gateway` từng mất mount của một bucket vì vậy: `fd9f44c67` (#14979), test `TestMountOfANewBucketOutlastsAnOlderTable` (đã chạy test).
- Việc chạy lâu mà trạng thái đổi ở giữa: bỏ hết, hay kiểm lại rồi dùng tiếp phần đã làm? Dùng tiếp thì so đủ danh tính, không chỉ đường dẫn ([ICE-36](modules/iceberg-worker.md)).
- Bước dọn và bước lùi lại chỉ được xoá thứ do chính lần chạy đó tạo ra ([PAT-04](patterns.md)).
- Quyền được hỏi lúc nào, và lần ghi xảy ra lúc nào? Body tới chậm hoặc request phải xếp hàng thì hỏi lại ngay trước khi ghi ([PAT-36](patterns.md)).
- Client bỏ đi giữa lúc ghi thì bước hoàn tác có hiểu nhầm là chưa ghi không? ([PAT-37](patterns.md))
- Lần đọc bắt đầu trước một thay đổi có đặt bản cũ trở lại cache không? ([PAT-14](patterns.md))
- Đường **đọc** có ghi gì không? Tự sửa trong lúc đọc phải có điều kiện, và phải chắc chắn dữ liệu sai thật chứ không phải chưa tới ([VER-09, VER-10](modules/s3-versioned-read.md)).

## 5. Đầu vào biên

> Rỗng, thiếu, 0, giá trị rất lớn, và dữ liệu do bản cũ hoặc engine khác ghi?

- "Thiếu" khác "bằng 0". "Không đọc được" khác "không có". Với policy, bỏ qua thứ không đọc được là bỏ luôn Deny của nó ([PAT-35](patterns.md)).
- Kích thước, số phần tử và độ sâu ghi trong dữ liệu có được tin để cấp bộ nhớ không? ([PAT-34](patterns.md))
- Số đếm không bắt buộc mà vắng mặt thì không phải là 0 ([ICE-40](modules/iceberg-worker.md)). `null`, danh sách rỗng và danh sách có một chuỗi rỗng là ba thứ khác nhau, và có thể biến thành nhau khi ghi ra rồi đọc lại ([PAT-29](patterns.md)).
- Nhận theo **vị trí** hay theo **tên hoặc số cột**? Vị trí lệch khi có list, map hoặc cột mới ([ICE-37](modules/iceberg-worker.md)).
- Chọn "cái mới nhất" theo hai tiêu chí (id và thời gian) thì thử mọi thứ tự đầu vào. Không phải store nào cũng liệt kê theo tên: Elasticsearch xếp theo hash ([VER-23](modules/s3-versioned-read.md)).
- Dữ liệu ghi bởi bản SeaweedFS trước đó, DuckDB, Spark, Trino, PyIceberg.
- Bảng có **lịch sử thay đổi**: đã đổi cách chia partition, đã xoá, thêm lại, đổi tên hoặc đổi kiểu cột, trong khi các file cũ vẫn theo schema cũ. Thử từng thay đổi và thử **kết hợp** chúng.
- Bản sửa cho phép xử lý tự động một loại bảng trước đây bị bỏ qua thì chạy lại các bước phía sau (đọc, gộp, ghi manifest) trên loại bảng đó với đủ các thay đổi ở dòng trên. Việc bỏ qua có thể đang che một lỗi có sẵn ([REG-26](fix-regressions.md)).
- Không quyết định được thì dừng và giữ nguyên dữ liệu, không đoán.
- Bộ đệm lấy từ pool còn giữ dữ liệu của lần đọc trước. Khi đọc lỗi, số byte trả về có vượt quá phần đã ghi liền mạch không? Vượt thì đưa cho client dữ liệu của người khác: `a193781d2` (#15158), test `TestReaderAtFailureBeforeAGapReturnsContiguousPrefix` (đã chạy test).
- Hỏi nhiều máy thì viết ra từng trường hợp: có, không có, **không trả lời**. Máy không trả lời không được tính là "không có" ([REG-21](fix-regressions.md)).
- Thời gian: UTC hay giờ máy? Ngày đổi giờ mùa dài 23 hoặc 25 giờ (`3a25d5feb0`, #14781). Thời hạn đếm từ lúc tạo hay từ lần ghi này (`70d11ffd74`, #14758)?

## 6. Production

> Bản sửa chạy thế nào trên cụm thật?

- **Nhiều máy:** master, filer, volume ở IP khác nhau, sau proxy, sau hostname.
- **Nhiều cụm:** `filer.sync` hai chiều chuyển thư mục, attribute và file không theo thứ tự, và nhân ngược mọi thứ cụm kia tự ghi.
- **Nâng cấp cuốn chiếu:** gateway mới nói chuyện với filer cũ, worker cũ gửi form cũ lên admin mới.
- **Hạ cấp:** bản cũ đọc được dữ liệu bản mới ghi không?
- **Cấu hình mặc định:** người không đổi gì có thấy hành vi khác không? Cài đặt mới phải mặc định giữ hành vi cũ.
- **Chi phí:** số lần gọi filer, RAM, thời gian giữ khoá trên bucket lớn.
- **Object Lock:** code này xoá hoặc ghi thẳng trên filer, không qua S3 gateway, thì có tôn trọng retention và legal hold không? ([S3T-34](modules/s3tables.md), [ICE-43](modules/iceberg-worker.md))
- **Dòng log ở mức cao:** nội dung của nó có bị dựng trước khi biết log có được ghi không? Master từng tốn 2 ms cho mỗi heartbeat của 1.000 volume vì một dòng log mức 4, trong lúc giữ khoá (`49997cb19`, #15157). Truyền thẳng giá trị cho `Infof`, hoặc bọc trong `if glog.V(n)`.
- **Đĩa đầy, một máy tắt:** hàng đợi đầy thì ai phải chờ? Có chặn luôn việc xoá để lấy lại chỗ không? ([PAT-20](patterns.md))
- **Một máy treo mà không tắt:** không có lỗi nào để chuyển sang máy khác. Ai phát hiện, và chờ bao lâu? ([PAT-22](patterns.md))
- **Một bản sao hỏng:** dữ liệu nhận được trước khi kết nối bị cắt đi đâu? Có nối với bản sao khác không? ([PAT-26](patterns.md))
- **Đồng hồ của một máy sai:** thời điểm có quyết định ai thắng không? ([PAT-33](patterns.md))
- **Job bị cắt vì hết giờ:** phần đã làm có được giữ không, hay lần sau làm lại từ đầu? Có việc nào đứng sau mà chờ mãi không? ([ICE-38](modules/iceberg-worker.md))
- **Nhiều luồng hơn số chỗ dùng chung:** luồng mới có đẩy luồng đang chạy ra rồi bắt nó làm lại không? Hơn 256 GET cùng lúc từng làm mỗi chunk bị tải tới 16 lần: `0197477e9` (#14989), test `TestChunkReadAtMoreStreamsThanSlots` (đã chạy test).
- Mọi thay đổi vận hành phải được ghi trong mô tả PR.

## 7. Test

> Test có chứng minh được cả hai chiều không?

- Lỗi lộ dữ liệu không làm kết quả đọc sai. Phải kiểm thứ được lưu, không chỉ thứ đọc ra ([REG-27](fix-regressions.md)).
- Test của bug **fail trên master** và pass với bản sửa, fail vì đúng lý do.
- Test cho hành vi cũ đang đúng **pass trên cả hai**.
- Test so **kết quả cuối** (dòng dữ liệu, record, mã trả về), không chỉ so "có chạy".
- Phá luật vừa sửa rồi chạy lại: test phải fail. Không fail thì test chưa canh được gì.
- Test dựa vào nội dung lỗi mạng thì có đúng trên Windows không? Windows ghi "actively refused it" thay cho "connection refused", nên `util.IsTransientError` không nhận ra khi lỗi chỉ còn dạng chữ (review PR 105 ở fork).
- Filer giả phải trả đúng lỗi như filer thật ([ICE-10](modules/iceberg-worker.md)).
- Test đồng thời phải **tự chứng minh hai việc đã chồng lên nhau**, và cả hai có kết quả rõ. Không thì nó pass vì chẳng có gì xảy ra. Dữ liệu phải đủ lớn để việc này còn chạy khi việc kia tới ([REG-21](fix-regressions.md)).
- Test về máy treo phải có giới hạn thời gian. Không có thì nó vẫn pass trên bản cũ, chỉ là sau một phút (`d067a4b6a`, #15096).
- Chờ bằng sự kiện, không chờ bằng `sleep`. Máy chạy chậm thì `sleep` cố định làm test bỏ qua đúng khe hở cần thử, và pass mà không cần bản sửa (`1a7719be8`, #15012).
- Hàm hỗ trợ của test có đánh thức vòng lặp nền không? Lượt chạy nó gây ra có thể đè lên trạng thái mà test đặt ở bước sau. Chạy test nhiều lần **khi máy đang bận**, không chỉ chạy lặp một mình: test của PR 108 ở fork pass 20/20 lần khi chạy riêng, nhưng fail 15/480 lần khi 12 tiến trình chạy cùng lúc. Chris Lu sửa ở `c33903a2c` trên nhánh đó, sau đó pass 480/480.
- Hai kết quả giống nhau trong dữ liệu mẫu thì test không phân biệt được code đúng với code sai: bảng chỉ có cột phẳng ([ICE-37](modules/iceberg-worker.md)), snapshot ID trùng sequence number (#13132).
- Bản sửa làm một hàm trả về **trước khi việc bên trong xong** thì tìm mọi test cũ gọi hàm đó. Test kiểm tra "không có gì xảy ra" sẽ luôn pass vì nó đo quá sớm; phải chờ việc đó xong rồi mới đo. Nguồn: PR 86 ở fork, `TestRunLaneSchedulerIterationLockBehavior` pass 100/100 lần dù đã cố tình cài lỗi lấy khoá, và fail 100/100 lần sau khi thêm bước chờ.
- Bản sửa có nhiều phần thì chạy với **từng phần một**. Phần nào bỏ ra mà test vẫn pass thì phần đó chưa có test canh.
- Lỗi mất dữ liệu thì chạy lại trên cụm thật, nhiều lần, và ghi số lần chạy.

## Câu hỏi thêm khi bản sửa ghi, chép hoặc chuyển chunk

Áp dụng cho mọi code đưa byte lên volume server. `-encryptVolumeData` hứa rằng ai chỉ đọc được volume server thì không đọc được dữ liệu. Volume server không biết gì về mã hoá, nên bên **ghi** quên là lời hứa hỏng mà không có lỗi nào báo ra ([PAT-23](patterns.md), [REG-27](fix-regressions.md)).

1. **Có theo cài đặt không?** `Cipher` lấy từ đâu: cờ của chính filer đó, hay `GetFilerConfiguration` của filer sẽ nhận entry? Để trống `Cipher` nghĩa là không mã hoá. Lệnh PUT hoặc POST tự viết, không qua `operation.UploadOption`, thì chắc chắn không mã hoá.
2. **Không hỏi được cài đặt thì sao?** Phải dừng hoặc thử lại, không ghi bản không mã hoá.
3. **Byte này có chứa khoá không?** Manifest và log metadata chứa `CipherKey` của các chunk khác. Để lộ một manifest là để lộ mọi chunk mà nó liệt kê. Chunk bên trong có `CipherKey` thì manifest phải được mã hoá, kể cả khi cờ đang tắt.
4. **Đang chép nguyên byte hay ghi byte mới?** Chép nguyên bản mã hoá thì giữ `CipherKey`, `IsCompressed`, ETag và thông tin SSE, và không mã hoá lần nữa. Ghi byte mới thì dùng khoá mới do lần tải lên trả về, không giữ khoá của chunk nguồn.
5. **Chép một phần chunk?** Một khoá chỉ giải mã được nguyên chunk, nên phải giải mã, cắt, rồi mã hoá lại.
6. **Kích thước nào?** `FileChunk.Size` là kích thước của dữ liệu gốc. Số byte nằm trên volume server khác với số này.
7. **Khoá có đi ra chỗ khác không?** Log, thông báo lỗi, webhook, file tạm, bản xuất metadata.
8. **Cờ bật ở đâu?** Thử đủ các tổ hợp mà wiki cho phép: chỉ filer, chỉ S3 gateway, cả hai, và nhiều filer đặt cờ khác nhau.
9. **Test đọc thẳng byte trên volume server chưa?** Đọc qua filer hoặc S3 vẫn đúng khi dữ liệu nằm không mã hoá, nên không bắt được lỗi này. Test phải thấy byte lưu khác dữ liệu gốc, tìm khoá của chunk trong byte lưu mà không thấy, và đọc lại file vẫn đúng. Tắt cờ thì byte lưu phải như cũ.

Tìm mọi nơi ghi trước khi kết luận đã phủ đủ:

```bash
grep -rnE 'UploadOption\{|GatewayChunkUploadRequest\{|http\.NewRequest(WithContext)?\(.*(MethodPut|MethodPost|"PUT"|"POST")' weed --include=*.go | grep -v _test.go
```

Với mỗi kết quả, ghi ra `Cipher` là gì và vì sao. Lệnh này không thấy volume server tự ghi (`FetchAndWriteNeedle`) và client viết bằng Java hoặc Rust, nên phải soát riêng.

## Trước đó: có đúng là bug không?

1. Đối chiếu với code thật.
2. Có xảy ra với cấu hình mặc định không? Có cài đặt nào tránh được không?
3. Có ý định nào được ghi trong chú thích, tài liệu thiết kế, PR hay danh sách "biết là fail" không?
4. Code tương tự ở chỗ khác làm thế nào?
5. Đã tái hiện được hậu quả chưa? Test cho thấy code đi vào nhánh đáng ngờ chưa phải là bằng chứng có hại, và ghi chú trong code có thể đã cũ. PR 102 ở fork đóng vì lý do này: ghi chú nói hai lượt chuyển shard của một volume tranh nhau file `.ecx`, nhưng volume server đã có khoá theo volume từ `862913d199` (#12718). 566 lượt chuyển song song trên ba server thật (bản Go) không hỏng lượt nào.
6. Là lỗi vận hành thì báo cài đặt cần đổi và dừng. Là bug thì sửa với ít thay đổi vận hành nhất.
7. Là bug thì **nêu cách tránh bằng vận hành trước**, rồi mới đề xuất sửa code. Tránh được thì xem là hạn chế của hệ thống và ghi vào wiki: mỗi thay đổi đều có thể sinh thêm bug. Nguồn: quy tắc của chủ repo, 31-12-2026; PR 86 ở fork (đã merge trên upstream là `918c40aff`, #15058) sửa đúng lỗi chính nhưng làm trạng thái tổng báo sai và làm một test cũ mất tác dụng.

## Khi viết mô tả PR

1. Mở đầu bằng hậu quả mà người vận hành gặp, có số đo nếu có. Cơ chế và gốc để sau.
2. Có nhiều gốc thì mỗi gốc một commit, và nói rõ commit nào chữa gốc nào.
3. Ghi thay đổi hành vi, và phần biết là chưa phủ.
4. Ngắn. Chi tiết của test để trong test.

Nguồn: góp ý khi viết mô tả PR 85 ở fork.

## Mẫu ghi khi báo cáo một bản sửa

```markdown
| Câu hỏi | Trả lời |
| --- | --- |
| Quyết định đã có | PR nào, họ chọn gì, vì sao |
| Hướng đã cân nhắc | hướng khác là gì, vì sao không chọn |
| Gốc | |
| Chỗ tương tự | đã tìm ở đâu, sửa hay để lại, vì sao |
| Bên phụ thuộc | |
| Đồng thời | |
| Đầu vào biên | |
| Production | |
| Test | fail trên master: … / canh hành vi cũ: … |
| Còn hở | điều biết là chưa phủ |
```
