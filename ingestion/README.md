# Ingestion lịch tàu Cảng vụ Hàng hải TP.HCM

Chạy `python -m ingestion.collect_context` để tải thời tiết và PDF sau khi cài `ingestion/requirements.txt`. Xem [hướng dẫn thu thập, kiểm tra và nạp HDFS](../docs/CONTEXT.md).

Pipeline thu thập ba bảng lịch tàu theo ngày, kiểm tra từng đợt và tùy chọn nạp vào Bronze trên HDFS. Nếu đã có repo và cần dùng dữ liệu cho bước tiếp theo, mở [Dataset/](../Dataset/) để lấy ba CSV của đợt 507 ngày. [Thông tin bộ dữ liệu và cách đọc](../README.md#dữ-liệu-dùng-chung)

## Đọc code theo luồng chạy

Mở [main.py](main.py) và bắt đầu từ hàm `run()`. Tệp [__main__.py](__main__.py) giúp Python gọi chương trình khi chạy `py -m ingestion`.

| Bước | Mở ở đâu | Điều cần giải thích |
| --- | --- | --- |
| 1. Chọn đợt | [main.py](main.py) → `run()` | Đợt mới nhận một `batch_id`. Với `--resume`, chương trình lấy tiếp ngày còn thiếu hoặc kiểm tra lại đợt đã hoàn tất. |
| 2. Lấy lịch | [crawler.py](crawler.py) → `collect()`, `fetch()`, `parse_tables()` | `requests.Session` giữ phiên truy cập. Khi cần đổi ngày, chương trình gửi biểu mẫu bằng POST. `lxml` dùng XPath tìm ba bảng HTML. Mỗi ngày tải xong được lưu tạm thành một tệp JSON. |
| 3. Xuất dữ liệu | [export.py](export.py) → `export_batch()`, `write_batch()` | Ghi ba CSV có thêm thời điểm nạp và mã đợt. Ghi cảnh báo vào `_audit.jsonl` và lập `_manifest.json` để đối chiếu. |
| 4. Kiểm tra | [validation.py](validation.py) → `check_row()`, `inspect_batch()` | Đánh dấu dòng có ô trống, sai giờ hoặc nghi trùng trong lúc xuất. Đọc lại CSV để kiểm tra đủ ngày, đúng số dòng, đúng nhật ký và SHA-256. |
| 5. Nạp Bronze | [hdfs.py](hdfs.py) → `publish()` | Khi có `--hdfs`, tải vào thư mục tạm, đọc lại để kiểm tra rồi mới công bố. Nếu mã đợt đã tồn tại, đối chiếu nội dung và dừng khi có sai khác. |

**Khi nào dừng, khi nào chỉ cảnh báo?** Nếu website trả sai ngày, thiếu bảng hoặc đổi cấu trúc cột, chương trình không công bố đợt chưa đủ dữ liệu. Nếu một ô trống hoặc hai dòng cùng khóa, chương trình giữ dòng gốc trong CSV để nhóm xử lý Silver rà soát.

## Chạy từ thư mục gốc

Mở terminal tại thư mục gốc `Big-Data-Processing-Subject`, nơi có `README.md` và `ingestion/`. Các lệnh dưới đây dùng PowerShell và Python 3.10 trở lên. Trên Linux dùng `python3` thay cho `py`.

Nếu terminal đang ở `ingestion/`, chạy `cd ..` trước các lệnh bên dưới.

### Kiểm tra đợt 507 ngày có sẵn trong repo

Cài thư viện rồi kiểm tra [đợt 20261222T212424_4fff9eb8](staging/20261222T212424_4fff9eb8/) ngay trên máy. Với đợt đã hoàn tất, `--resume` chỉ đọc dữ liệu trong `staging/`. Sau khi cài thư viện, bạn có thể chạy lệnh này khi không có mạng.

```powershell
py -m pip install -r ingestion/requirements.txt
py -m ingestion --resume 20261222T212424_4fff9eb8
```

Pipeline kiểm tra SHA-256, đọc lại từng CSV theo ngày, kiểm tra STT, `batch_id`, `ingest_ts` và đối chiếu từng cảnh báo với `_audit.jsonl`. Sau đó pipeline tính lại tổng số dòng, số dòng từng ngày, giờ cao điểm, số mục giờ cao điểm và kết quả so sánh với proposal. Nếu manifest khác kết quả tính từ CSV, pipeline dừng trước khi nạp HDFS.

Thêm `--hdfs` vào cuối lệnh thứ hai để nạp chính đợt này lên Bronze khi cụm HDFS đang chạy.

### Demo một ngày

```powershell
py -m ingestion --start 2026-12-20
```

Đối chiếu kết quả với ngày 20/12/2026 trên [bảng kế hoạch điều động tàu của Cảng vụ TP.HCM](https://cangvuhanghaitphcm.gov.vn/index.aspx?page=shipschedule&cat=3146). Đợt mẫu có 88 lượt đến, 65 lượt rời và 53 lượt di chuyển. Mỗi dòng là một hoạt động dự kiến. Một tàu có thể xuất hiện nhiều lần.

Khi demo, mở thư mục mà terminal vừa in. Chọn một dòng trong `_audit.jsonl` rồi tìm đúng ngày, bảng và STT trong CSV để thấy chương trình vẫn giữ dòng có cảnh báo. Trong `_manifest.json`, mục `daily_counts` cho biết số dòng từng bảng ngày đó.

**Vì sao cần lưu từng đợt?** Khi kiểm tra lại lịch 20/12 vào ngày 23/12/2026, tổng số vẫn là 206 dòng. So với bản nhóm lưu ngày 22/12, trang nguồn hiển thị đại lý khác ở STT 72 của bảng tàu đến và vị trí neo đậu đến khác ở STT 27 của bảng di chuyển. Đếm dòng sẽ bỏ sót hai thay đổi này. Dùng `--resume` để kiểm tra bản đã lưu và `--start` để lấy lịch từ website ở thời điểm chạy.

### Nạp lên HDFS

Máy chạy pipeline cần có Java, lệnh `hdfs` và cấu hình `fs.defaultFS` trỏ tới cụm đang chạy. Kiểm tra cụm, nạp lại chính đợt demo rồi liệt kê tệp.

```powershell
hdfs dfsadmin -report
$batchId = Read-Host "Nhập mã Batch mà lệnh demo vừa in"
py -m ingestion --resume $batchId --hdfs /lakehouse/demo/ship_schedule
hdfs dfs -ls "/lakehouse/demo/ship_schedule/$batchId"
```

### Tải cả khoảng ngày của proposal

```powershell
py -m ingestion --start 2025-08-01 --end 2026-12-20 --hdfs
```

Bỏ `--hdfs` để chỉ ghi dữ liệu cục bộ. Lệnh `py -m ingestion --hdfs` lấy lịch hôm nay theo giờ Việt Nam, có thể dùng làm lệnh chạy định kỳ. Mỗi lần tải mới tạo một `batch_id` và lấy `ingest_ts` tại thời điểm bắt đầu đợt.

- Khi tải bị gián đoạn, chạy `py -m ingestion --resume MA_DOT --hdfs` với `MA_DOT` là mã đã in trên terminal. Các ngày đã tải đủ ba bảng được lưu trong `ingestion/staging/.pending/`. Nếu HDFS tạm ngừng, lệnh này dùng lại các CSV đã tạo.
- Khi lịch được điều chỉnh, chạy lại với `--start` và `--end` tương ứng để tạo đợt mới. Bronze giữ lịch sử từng đợt. Bước xử lý Silver sẽ hợp nhất lịch điều chỉnh.

## Tệp đầu ra

Mở [ingestion/staging/](staging/) trên máy rồi chọn thư mục có mã `batch_id` mà terminal đã in. Với `--hdfs`, bản sao trên HDFS nằm tại `/lakehouse/bronze/ship_schedule/<batch_id>/` theo mặc định. Git theo dõi năm tệp của đợt dùng chung và bỏ qua các đợt khác. Lệnh `--resume` cần thư mục đợt đã có trên máy, kèm tệp kiểm tra hoặc tiến độ trong `.pending/`.

Mỗi đợt hoàn tất có ba CSV và hai tệp kiểm tra. Bảng dưới đây đối chiếu bản dùng chung `20261222T212424_4fff9eb8` với bảng 1 của proposal.

| Tệp | Cột giờ | Dữ liệu dùng chung | Mốc trong proposal |
| --- | --- | --- | --- |
| [tau_den.csv](../Dataset/tau_den.csv) | Dự kiến đến VT | 44.829 dòng, 3.160 mục lúc 10h | 44.799 dòng, 3.160 mục lúc 10h |
| [tau_roi.csv](../Dataset/tau_roi.csv) | Dự kiến rời SG | 44.536 dòng, 2.854 mục lúc 13h | 44.508 dòng, 2.851 mục lúc 13h |
| [tau_di_chuyen.csv](../Dataset/tau_di_chuyen.csv) | Giờ dời | 26.271 dòng, 1.719 mục lúc 10h | 26.239 dòng, 1.718 mục lúc 10h |

- `_manifest.json` ghi nguồn, mã đợt, số dòng theo ngày, giờ cao điểm và SHA-256 của các tệp. Khi chạy đủ khoảng ngày của proposal, `proposal_match` cho biết từng bảng có khớp cả ba chỉ tiêu hay không.
- `_audit.jsonl` ghi một dòng JSON cho từng mục cần rà soát, tra theo ngày, bảng và STT.

Các CSV dùng UTF-8 BOM, giữ 14, 13 và 14 cột nguồn tương ứng, thêm `Ngày lịch`, `batch_id` và `ingest_ts`.

## Vì sao số dòng chênh với proposal?

Bảng 1 dùng số nhóm tính khi lập proposal, tổng cộng 115.546 mục. Nhóm chưa thu thập CSV ở thời điểm lập bảng. Hai đợt crawl ngày 22/12/2026 có cùng 115.636 dòng dữ liệu nguồn, cao hơn 30 mục tàu đến, 28 mục tàu rời và 32 mục di chuyển. Thiếu bản ghi gốc của mốc tính toán nên chưa thể quy 90 mục chênh lệch cho ngày hay hoạt động cụ thể. `proposal_match` báo mức khớp với mốc tham khảo. Kiểm tra toàn vẹn dựa trên tệp thực tế của đợt.

## Ô trống, khóa trùng và kiểm tra lại nguồn

Khóa kiểm tra trùng trong cùng ngày và cùng nhóm gồm hô hiệu (dùng tên tàu khi trống), giờ hoạt động, tuyến luồng và vị trí neo đậu. Với tàu di chuyển, khóa gồm cả vị trí đi và đến. `duplicate_of_stt` chỉ tới dòng đầu tiên trùng khóa. `missing_fields` liệt kê các ô trống, kể cả khi lịch không ghi tàu lai.

- Đợt dùng chung đủ ba bảng trong 507 ngày. Có 72.967 dòng chứa ít nhất một ô trống. Các cột trống nhiều nhất là tàu lai (67.330), hô hiệu (35.828) và tuyến luồng (14.644). Một dòng có thể thiếu nhiều trường. Cả 115.636 dòng đều có ngày, tên tàu và giờ hoạt động hợp lệ.
- Trong 183 dòng trùng khóa, 182 dòng thiếu hô hiệu. Khi dùng tên chung như `SA LAN TU HANH`, các hoạt động khác nhau có thể cùng khóa. Ví dụ, ở bảng tàu đến ngày 07/11/2025, STT 57 và 58 có DWT lần lượt là 1.493 và 1.350, đồng thời khác chiều dài và đại lý.
- So với các dòng đứng trước trong cùng bảng và ngày, 13 dòng giống toàn bộ cột nguồn trừ STT, 170 dòng còn lại khác nội dung. Bronze giữ đủ các dòng. Nhóm xử lý Silver cần rà soát trước khi gộp hoặc loại bản ghi.

[Công cụ đối chiếu](tools/check_source.py) đọc lại ngày đầu, ngày cuối, mọi ngày có cảnh báo trùng khóa hoặc sai giờ và một ngày mẫu cho từng cột trống của mỗi bảng. Lệnh truy cập website, so sánh từng dòng và báo bảng nào có khác biệt. Sau khi sắp xếp lại thư mục, dùng `ingestion.tools.check_source` thay cho `ingestion.validation.check_source`.

```powershell
py -m ingestion.tools.check_source ingestion/staging/20261222T212424_4fff9eb8
```

Lần kiểm tra ngày 22/12/2026 bao gồm 80 ngày, trong đó có đủ 72 ngày có cảnh báo trùng khóa. Cả 22.609 dòng và 28.994 ô trống trong mẫu khớp với website. Nếu quá trình tải bị gián đoạn, dùng `--resume` để lấy tiếp ngày còn thiếu. Khi đã xác nhận nguồn có lịch mới, dùng `--start YYYY-MM-DD` để nạp riêng ngày đó thành đợt mới.

Chạy kiểm thử ngoại tuyến bằng `py -m unittest discover -s ingestion/tests -b -v`.
