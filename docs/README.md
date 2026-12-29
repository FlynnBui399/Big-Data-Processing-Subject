# Bàn giao Lakehouse lịch tàu

Dự án thu thập lịch tàu đến, tàu rời và tàu di chuyển của Cảng vụ Hàng hải TP.HCM. Spark xử lý dữ liệu trên Hadoop/YARN để tổng hợp lưu lượng theo giờ và tuyến, tra cứu từng lượt tàu và tạo chuỗi giờ cho mô hình dự báo.

## Bắt đầu

- **Xem kết quả nhanh.** Chạy Dashboard từ snapshot trong repo. [Hướng dẫn chạy](RUNBOOK.md#1-mở-dashboard-từ-snapshot)
- **Dựng lại pipeline.** Chạy từng bước từ Bronze đến Silver, Gold và đọc bản xuất mới. [Lệnh và mốc kiểm tra](RUNBOOK.md#2-dựng-cụm-local)
- **Đọc thiết kế.** Xem lược đồ, đường dẫn HDFS, bảng Delta và cách ghim phiên bản. [Đặc tả kỹ thuật](SPECIFICATION.md)
- **Vận hành trên ba máy.** Xem cấu hình mạng và vai trò từng nút. [Hướng dẫn cụm Hadoop](../infra/hadoop/README.md)

## Năm lớp theo đề bài

| Lớp | Thành phần và điểm vào |
| --- | --- |
| **Ingestion** | `python -m ingestion` thu thập hoặc kiểm tra batch, rồi nạp CSV, manifest và audit vào Bronze khi dùng `--hdfs`. [Ingestion](../ingestion/README.md) |
| **Storage** | HDFS lưu Bronze CSV và bảng Silver, Gold dưới dạng Delta. Spark/YARN xử lý các bước Bronze → Silver → Gold. [Job Silver](../processing/bronze_to_silver/job.py) · [Job Gold](../processing/silver_to_gold/job.py) |
| **Metadata** | Hive Metastore đăng ký tên, schema và vị trí bảng. Delta lưu lịch sử phiên bản, còn `ingestion_audit` ghi dấu vết các lần nạp. [Cấu hình Hive](../infra/hive/compose.yml) |
| **API** | Spark SQL/DataFrame đọc bảng qua catalog `ship_lakehouse`. `serving_client.py` cung cấp các hàm đọc snapshot Parquet cho ứng dụng. [Serving API](../consumption/serving_client.py) |
| **Consumption** | Streamlit hiển thị thống kê và tìm tàu. GRU đọc chuỗi giờ để dự báo lượt tàu ở giờ tiếp theo. [Dashboard](../consumption/dashboard/app.py) · [GRU](../consumption/forecasting/train_gru.py) |

## Trạng thái bàn giao

Ngày **28/12/2026**, luồng Bronze → Silver → Gold đã chạy lại trên một máy với cụm Docker có volume mới và image đã có sẵn. Cụm có hai DataNode và hai NodeManager. Lượt chạy với batch điều chỉnh gốc tạo Silver `v2`, qua bốn ca kiểm chứng của nhóm, rồi tái tạo ba bảng Gold khớp nội dung bản trong repo theo khóa. Phần kiểm chứng mới trên ba máy vật lý vẫn còn mở. [Mốc kiểm tra từng tầng](RUNBOOK.md#mốc-đã-xác-minh)

Bản clone có batch chuẩn **115.636 lượt trong 507 ngày** và snapshot phục vụ Dashboard. Batch điều chỉnh gốc để tái lập Silver `v2` cần được chia sẻ cùng manifest và audit. Với riêng batch chuẩn, có thể dừng ở Silver `v0` hoặc dùng `v0` làm đầu vào Gold. [Cách chọn phiên bản](RUNBOOK.md#4-tạo-silver-và-chọn-phiên-bản)

Khi tiếp quản, chạy Dashboard trước để biết kết quả cần đạt, rồi thực hiện từng bước trong hướng dẫn. Với thay đổi luồng xử lý, ghi mã batch, phiên bản Silver/Gold và YARN Application ID vào báo cáo kiểm tra để người khác đối chiếu được đầu ra. [Kế hoạch và phân công nhóm](reports/tasks/lakehouse-team-plan/README.md)
