# Pattern dùng chung

Những cách làm lặp lại ở nhiều module. Dùng lại chúng trước khi nghĩ ra cách mới.

Ở đây chỉ tóm tắt. Nguồn, test và mức tin cậy nằm ở mục được dẫn. Mục nào dẫn thẳng commit thì nguồn là commit đó.

## Ghi dữ liệu

### PAT-01: Đọc, sửa, ghi có điều kiện, thua thì đọc lại

Ghi kèm điều kiện "entry vẫn như lúc tôi đọc". Thua thì **đọc lại từ đầu**, không áp lại thay đổi lên bản cũ. Hàm sửa phải chạy lại được nhiều lần. Áp **thay đổi**, không ghi lại cả map đã đọc.

Dẫn: [S3T-01, S3T-02](modules/s3tables.md), [CAT-06](modules/iceberg-catalog.md).

### PAT-02: Ghi file trước, đổi con trỏ sau, dọn cuối cùng

Con trỏ trong catalog là nơi duy nhất quyết định ai thắng. File thừa thì vô hại và được dọn sau. File thiếu thì mất dữ liệu.

Dẫn: [CAT-01, CAT-19](modules/iceberg-catalog.md), [ICE-06](modules/iceberg-worker.md).

### PAT-03: Tạo mới bằng exclusive create, kèm đủ attribute trong một lần

"Kiểm tra rồi tạo" luôn có khe hở. Áp dụng cả cho thư mục cha.

Dẫn: [S3T-05](modules/s3tables.md).

### PAT-04: Chỉ xoá thứ của mình, và chứng minh được nó là của mình

Xoá theo tên là không đủ, vì tên có thể đã được dùng lại. Dùng token riêng của request, thời điểm tạo, hoặc so cả entry.

Dẫn: [CAT-02](modules/iceberg-catalog.md), [S3T-08](modules/s3tables.md), [ICE-05](modules/iceberg-worker.md).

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
