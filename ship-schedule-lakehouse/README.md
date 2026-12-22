# Lakehouse lịch tàu Cảng vụ Hàng hải TP.HCM

Khung thư mục cho đồ án Xử lý Dữ liệu lớn. Các thư mục bên dưới dành cho mã nguồn và cấu hình. Dữ liệu Bronze, Silver và Gold sẽ nằm trên HDFS.

| Lớp | Thư mục | Phạm vi dự kiến |
| --- | --- | --- |
| 1. Ingestion | [ingestion/](ingestion/) | Thu thập lịch, kiểm tra từng đợt và nạp CSV vào Bronze |
| 2. Storage | [storage/](storage/) | Tổ chức đường dẫn HDFS cho Bronze và các bảng Delta Silver, Gold |
| 3. Processing | [processing/](processing/) | Dùng PySpark và Spark SQL trên YARN để chuẩn hóa từ Bronze sang Silver, tổng hợp từ Silver sang Gold |
| 4. Metadata, Catalog & Governance | [governance/](governance/) | Quản lý lược đồ, đăng ký bảng với Hive Metastore và lưu vết chất lượng dữ liệu |
| 5. Consumption | [consumption/](consumption/) | Trực quan hóa lịch tàu và dự báo lưu lượng theo giờ từ Gold |

Hạ tầng dùng chung nằm trong [infra/](infra/), gồm Docker Compose, Hadoop HDFS và YARN, Spark và Hive Metastore cho cụm 1 master và 2 worker.

## Luồng nạp dữ liệu dự kiến

Nguồn là [bảng kế hoạch điều động tàu của Cảng vụ](https://cangvuhanghaitphcm.gov.vn/index.aspx?page=shipschedule&cat=3146). Mỗi dòng biểu diễn một hoạt động theo lịch.

- [pipeline/](ingestion/pipeline/) điều phối lần chạy theo ngày hoặc khoảng ngày, gắn mã đợt `batch_id` và thời điểm nạp `ingest_ts`.
- [crawler/](ingestion/crawler/) lấy ba bảng tàu đến, tàu rời và tàu di chuyển. Ba tệp `tau_den.csv`, `tau_roi.csv` và `tau_di_chuyen.csv` được lưu tạm trong [staging/](ingestion/staging/) theo đợt.
- [validation/](ingestion/validation/) kiểm tra đủ ba nhóm theo ngày, đối chiếu số dòng và ghi nhận các trường thiếu hoặc khóa trùng vào nhật ký kiểm tra.
- [hdfs_loader/](ingestion/hdfs_loader/) nạp ba CSV gốc cùng thông tin đợt vào Bronze trên HDFS theo chế độ chỉ thêm mới. Việc hợp nhất lịch điều chỉnh thuộc bước [Bronze sang Silver](processing/bronze_to_silver/).
