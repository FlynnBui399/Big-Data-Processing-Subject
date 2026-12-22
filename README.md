# Lakehouse lịch tàu Cảng vụ Hàng hải TP.HCM

Đồ án Xử lý Dữ liệu lớn theo kiến trúc 5 lớp. Phần Ingestion thu thập lịch tàu theo ngày, kiểm tra ba bảng và nạp từng đợt vào Bronze. Các thư mục còn lại mô tả cấu trúc triển khai của nhóm.

| Lớp | Thư mục | Phạm vi dự kiến |
| --- | --- | --- |
| 1. Ingestion | [ingestion/](ingestion/) | Thu thập lịch, kiểm tra từng đợt và nạp CSV vào Bronze |
| 2. Storage | [storage/](storage/) | Tổ chức đường dẫn HDFS cho Bronze và các bảng Delta Silver, Gold |
| 3. Processing | [processing/](processing/) | Dùng PySpark và Spark SQL trên YARN để chuẩn hóa từ Bronze sang Silver, tổng hợp từ Silver sang Gold |
| 4. Metadata, Catalog & Governance | [governance/](governance/) | Quản lý lược đồ, đăng ký bảng với Hive Metastore và lưu vết chất lượng dữ liệu |
| 5. Consumption | [consumption/](consumption/) | Trực quan hóa lịch tàu và dự báo lưu lượng theo giờ từ Gold |

Hạ tầng dùng chung nằm trong [infra/](infra/), gồm Docker Compose, Hadoop HDFS và YARN, Spark và Hive Metastore cho cụm 1 master và 2 worker.

## Chạy Ingestion

Mở terminal tại thư mục gốc `Big-Data-Processing-Subject`, nơi có `README.md` và `ingestion/`. Các lệnh dưới đây dùng PowerShell và Python 3.10 trở lên. Trên Linux dùng `python3` thay cho `py`.

### Demo một ngày

```powershell
py -m pip install -r ingestion/requirements.txt
py -m ingestion --start 2026-12-20
```

Đối chiếu kết quả với ngày 20/12/2026 trên [bảng kế hoạch điều động tàu của Cảng vụ TP.HCM](https://cangvuhanghaitphcm.gov.vn/index.aspx?page=shipschedule&cat=3146). Đợt mẫu có 88 lượt đến, 65 lượt rời và 53 lượt di chuyển. Mỗi dòng là một hoạt động dự kiến. Một tàu có thể xuất hiện nhiều lần.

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

## Luồng dữ liệu và mã nguồn

1. [Điều phối](ingestion/__main__.py) và [lưu tiến độ](ingestion/pipeline/collect.py) theo ngày. [Crawler](ingestion/crawler/crawl_lich_tau.py) dùng `requests.Session` để mở biểu mẫu ASP.NET và gửi ngày cần xem. `lxml` đọc HTML, kiểm tra ngày trên tiêu đề và ô chọn ngày, sau đó lấy ba bảng.
2. [Kiểm tra dữ liệu](ingestion/validation/audit.py) đối chiếu các cột, STT và số dòng của từng ngày với CSV đọc lại. Thiếu một nhóm hoặc sai ngày sẽ dừng việc công bố đợt. Dòng thiếu trường, sai định dạng giờ hoặc nghi trùng khóa được giữ trong CSV và đánh dấu trong nhật ký.
3. [Nạp HDFS](ingestion/hdfs_loader/bronze.py) tải vào thư mục tạm, đọc lại các tệp và đối chiếu SHA-256 trước khi đổi tên thư mục. Khi chạy lại cùng mã đợt, pipeline kiểm tra dữ liệu đã có. Nếu khác nội dung, pipeline báo lỗi.

## Tệp đầu ra

Mở [ingestion/staging/](ingestion/staging/) trên máy rồi chọn thư mục có mã `batch_id` mà terminal đã in. Mỗi đợt hoàn tất có ba CSV và hai tệp kiểm tra. Với `--hdfs`, bản sao trên HDFS nằm tại `/lakehouse/bronze/ship_schedule/<batch_id>/` theo mặc định. Git bỏ qua dữ liệu trong staging.

| Tệp | Cột giờ hoặc nội dung | Mốc đối chiếu 507 ngày |
| --- | --- | --- |
| `tau_den.csv` | Dự kiến đến VT | 44.799 dòng, 3.160 mục lúc 10h |
| `tau_roi.csv` | Dự kiến rời SG | 44.508 dòng, 2.851 mục lúc 13h |
| `tau_di_chuyen.csv` | Giờ dời | 26.239 dòng, 1.718 mục lúc 10h |
| `_manifest.json` | Nguồn, mã đợt, số dòng theo ngày, giờ cao điểm, mã kiểm tra tệp | `proposal_match` khi chạy đúng khoảng 507 ngày |
| `_audit.jsonl` | Một dòng JSON cho từng mục cần rà soát | Tra theo ngày, bảng và STT |

Các CSV dùng UTF-8 BOM, giữ 14, 13 và 14 cột nguồn tương ứng, thêm `Ngày lịch`, `batch_id` và `ingest_ts`. Mốc đối chiếu lấy từ bảng 1 của proposal. Nếu Cảng vụ điều chỉnh lịch, pipeline báo chênh lệch và giữ dữ liệu vừa thu thập.

Khóa kiểm tra trùng trong cùng ngày và cùng nhóm gồm hô hiệu (dùng tên tàu khi trống), giờ hoạt động, tuyến luồng và vị trí neo đậu. Với tàu di chuyển, khóa gồm cả vị trí đi và đến. `duplicate_of_stt` chỉ tới dòng đầu tiên trùng khóa. `missing_fields` liệt kê các ô trống, kể cả khi lịch không ghi tàu lai.

Chạy kiểm thử ngoại tuyến bằng `py -m unittest discover -s ingestion/tests -v`.
