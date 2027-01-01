# Ghi chú kỹ thuật SeaweedFS

Nơi lưu những điều đã rút ra từ code và lịch sử commit: thiết kế, bất biến, pattern, edge case, tối ưu, và những bản sửa từng sinh thêm bug.

Nhánh `docs/engineering-notes` chỉ chứa tài liệu, không có code và không mở PR lên upstream.

## Nguyên tắc

Ưu tiên sự ổn định cho production. Tìm ra một bug là tốt, nhưng bản sửa làm phát sinh bug khác, hoặc không phủ đủ, thì vẫn là bản sửa **chưa đầy đủ**.

## Dùng thế nào

| Khi nào | Đọc gì |
| --- | --- |
| Sắp sửa một module | File của module trong `modules/`, chú ý mục "Quy tắc" |
| Trước khi chọn hướng sửa | Phần đầu của [checklist.md](checklist.md): đọc quyết định đã có, so ít nhất hai hướng |
| Trước khi mở PR | [checklist.md](checklist.md), trả lời đủ 7 câu |
| Thiết kế cách sửa | [patterns.md](patterns.md) |
| Muốn biết bản sửa thường hỏng ở đâu | [fix-regressions.md](fix-regressions.md) |
| Muốn biết một file làm gì, ai gọi nó | Knowledge graph, nhánh `claude/brave-carson-13bjg1` |

Knowledge graph trả lời "file này làm gì". Ghi chú này trả lời "sửa nó thì phải giữ điều gì, và người trước đã vấp ở đâu". Hai bên dẫn sang nhau, không chép lại của nhau.

## Các module

| File | Phạm vi | Số mục |
| --- | --- | --- |
| [modules/iceberg-worker.md](modules/iceberg-worker.md) | `weed/worker/tasks/iceberg` | 43 |
| [modules/iceberg-catalog.md](modules/iceberg-catalog.md) | `weed/s3api/iceberg` | 26 |
| [modules/s3tables.md](modules/s3tables.md) | `weed/s3api/s3tables`, gồm row ingestion | 35 |
| [modules/s3-versioned-read.md](modules/s3-versioned-read.md) | đọc object trong bucket có versioning, một phần của `weed/s3api` | 26 |

## Đã đọc tới đâu

| Phạm vi | Số commit | Đọc tới | Ngày |
| --- | --- | --- | --- |
| `weed/worker/tasks/iceberg`, `weed/s3api/iceberg`, `weed/s3api/s3tables` | 332 | upstream `a4776459de` | 2026-12-27 |
| Đọc object có versioning trong `weed/s3api` | 26, chọn theo đoạn code PR 93 sửa | `2918769d7d` | 2026-12-27 |

- Đã xem tiêu đề của cả 332 commit, và đọc nội dung khoảng 140 commit là bản sửa, tối ưu hoặc quyết định thiết kế. Commit có mô tả dài thì chỉ đọc phần đầu. 105 commit của tháng 1/2026 (lúc mới dựng S3 Tables) chỉ xem tiêu đề.
- **Chưa phủ kỹ:** phần cài đặt của row ingestion (mới có thiết kế), bảng lưu topic MQ, và catalog Lance.
- Code được đối chiếu ở `f77631dce9` (master của fork). Ba thư mục trên giống hệt upstream ở commit đã đọc.
- Lần cập nhật graph tới `2918769d7d`: ba thư mục trên không có commit mới. Bốn mục CAT-21, PAT-16, REG-15 và REG-16 được đối chiếu ở commit này.
- Lần cập nhật graph tới `35ccd279af`: ba thư mục trên có thêm 8 commit, đọc đủ cả 8. Thêm ICE-34, CAT-22, CAT-23, S3T-29, S3T-30, REG-19, REG-20 và sửa CAT-04, CAT-15, VER-18. Mọi test được dẫn vẫn còn ở commit này.
- Lần cập nhật graph tới `85724ac40f`: ba thư mục trên không có commit mới. Thêm VER-19, VER-20, PAT-17 đến PAT-20 và REG-21 đến REG-24, sửa VER-05, VER-06, VER-07, VER-12, VER-17 và REG-17, và bổ sung checklist theo những gì PR 85 ở fork đã sót. Đã chạy lại 201 trên 206 test được dẫn ở commit này, tất cả pass. Năm test còn lại là test tích hợp trong `test/s3tables`, chỉ kiểm là vẫn còn.
- Lần cập nhật graph tới `8abc24894`: ba thư mục trên có thêm ba commit, đọc đủ cả ba: `dcce38b4b5` (#14983), `ee54992c5c` (#14866), và `a44500f81` (#14946) chỉ sửa test. Thêm ICE-35, S3T-31, VER-21, VER-22, PAT-21, PAT-22, và sửa ICE-14, ICE-29, VER-06, VER-18, REG-26 cùng checklist. Đã chạy 223 test được dẫn ở commit này, tất cả pass. Năm test tích hợp trong `test/s3tables` chỉ kiểm là vẫn còn. 11 test còn lại chỉ có trên các nhánh PR ở fork.
- Mã hoá dữ liệu trên volume server: xem tiêu đề của 94 PR upstream đã đóng có chữ `cipher`, đọc mô tả của khoảng 30 PR liên quan, và soát mọi bên ghi trong `weed/` ở `8abc24894`. Thêm PAT-23, REG-27 và một mục trong checklist. Đã chạy 14 test được dẫn, tất cả pass.
- Lần cập nhật graph tới `6d3ffdcbf` (169 commit của upstream, 66 PR đụng vào các file có trong graph, đọc đủ cả 66): ba thư mục trên có thêm 13 commit, trong đó `weed/s3api/iceberg` không có commit nào. Thêm ICE-36 đến ICE-41, VER-23 đến VER-26, PAT-26 đến PAT-33, REG-29 và REG-30. Sửa ICE-03, ICE-16, ICE-29, ICE-31, CAT-02, S3T-16, S3T-31, VER-14, VER-18, PAT-14, PAT-16, PAT-22, REG-05, REG-27 cùng checklist. Đã chạy 337 test được dẫn ở commit này, tất cả pass. Năm test tích hợp trong `test/s3tables` chỉ kiểm là vẫn còn. 10 test còn lại chỉ có trên các nhánh PR ở fork.
- Lần cập nhật graph tới `732758e71`: ba commit tối ưu (#15157, #15158, #15160), không đụng vào ba thư mục trên. Thêm hai dòng vào checklist.
- Lần cập nhật graph tới `6d1da2b35` (400 commit của upstream, 251 commit đụng vào các file có trong graph, đọc đủ cả 251): thêm CAT-25, CAT-26, S3T-32 đến S3T-35, ICE-42, ICE-43, PAT-34 đến PAT-37. Sửa CAT-01, CAT-02, CAT-12, CAT-17, S3T-02, S3T-08, S3T-11, S3T-13, S3T-15, S3T-16, S3T-31, ICE-23, ICE-29, ICE-38, VER-20, PAT-01, PAT-10, PAT-14, PAT-25, PAT-29 cùng checklist. Đã chạy 396 test được dẫn ở commit này, tất cả pass. Năm test tích hợp trong `test/s3tables` chỉ kiểm là vẫn còn. 10 test còn lại chỉ có trên các nhánh PR ở fork.
- PAT-38 rút ra từ PR 108 ở fork (vòng lặp của lane trong admin server).
- Các mục PAT-27 đến PAT-37 rút ra từ filer, khoá, IAM và S3 gateway, nhưng **chưa phải** ghi chú module của những phần đó. Giai đoạn 3 và 4 vẫn chưa làm.
- Tài liệu thiết kế đã đọc: `weed/s3api/s3tables/docs/row-ingestion.md` và phần an toàn commit của `design-lance-catalog.md`.
- **Chưa đọc trọn được:** trao đổi review trên PR của upstream. Phiên làm việc này chỉ có quyền tìm kiếm trên upstream, nên đọc được mô tả PR và **đoạn trích** bình luận khớp từ khoá. Nguồn chính vẫn là commit, code, chú thích trong code và tài liệu thiết kế. Cũng không có người thứ hai kiểm lại các mục này.

## Mẫu một mục

```markdown
### ICE-01: Tiêu đề nói thẳng quy tắc

- **Quy tắc:** điều phải giữ.
- **Lý do:** hỏng gì nếu không giữ.
- **Nguồn:** ai, commit nào, PR nào.
- **Test canh giữ:** tên test.
- **Mức tin cậy:** một trong ba mức dưới đây.
```

Tiền tố mã: `ICE` là worker Iceberg, `CAT` là REST catalog, `S3T` là S3 Tables, `VER` là đọc object có versioning, `PAT` là pattern dùng chung, `REG` là bản sửa từng sinh bug. Mã không đổi và không dùng lại, kể cả khi mục bị bỏ.

### Mức tin cậy

| Mức | Nghĩa là |
| --- | --- |
| đã chạy test | Test được dẫn đã chạy và pass ở commit đã đối chiếu, hoặc trên nhánh của PR nếu ghi rõ |
| đã đọc code | Đã thấy quy tắc này trong code, nhưng không có test riêng hoặc chưa chạy được |
| chỉ là lời tác giả | Chỉ thấy trong commit, PR hoặc tài liệu, chưa tự kiểm chứng |

Suy đoán riêng phải ghi rõ là suy đoán.

## Quy tắc ghi

1. Không có nguồn thì không ghi.
2. Đối chiếu với code trước khi ghi. Tài liệu và code khác nhau thì tin code, và ghi lại chỗ khác.
3. Ghi quy tắc cần giữ, không kể lại commit.
4. Mục không còn đúng thì sửa hoặc ghi "đã bỏ" kèm commit làm nó hết đúng. Đừng để mục sai nằm lại.
5. Mỗi lần cập nhật knowledge graph, hoặc khi maintainer thêm commit vào PR của mình, xem có gì cần ghi thêm ở đây.
