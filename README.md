# Lakehouse lịch tàu Cảng vụ Hàng hải TP.HCM

Đồ án Xử lý Dữ liệu lớn theo kiến trúc 5 lớp. Phần Ingestion thu thập lịch tàu theo ngày, kiểm tra ba bảng và nạp từng đợt vào Bronze. Các thư mục còn lại mô tả cấu trúc triển khai của nhóm.

## Dữ liệu dùng chung

Thư mục [Dataset/](Dataset/) chứa **115.636 mục kế hoạch trong 507 ngày**, từ 01/08/2025 đến 20/12/2026. Mỗi dòng ghi một hoạt động dự kiến. Một tàu có thể xuất hiện ở nhiều dòng. Nhóm có thể dùng ngay ba tệp CSV cho bước xử lý, phân tích và trực quan hóa.

| Hoạt động | Tệp CSV | Số dòng | Cột giờ | Giờ cao điểm |
| --- | --- | ---: | --- | --- |
| Tàu đến | [tau_den.csv](Dataset/tau_den.csv) | 44.829 | Dự kiến đến VT | 10:00–10:59 |
| Tàu rời | [tau_roi.csv](Dataset/tau_roi.csv) | 44.536 | Dự kiến rời SG | 13:00–13:59 |
| Tàu di chuyển | [tau_di_chuyen.csv](Dataset/tau_di_chuyen.csv) | 26.271 | Giờ dời | 10:00–10:59 |

Cả ba tệp thuộc đợt [20261222T212424_4fff9eb8](ingestion/staging/20261222T212424_4fff9eb8/), bắt đầu lúc 21:24:24 ngày 22/12/2026 theo giờ Việt Nam. Thư mục đợt chứa cùng ba CSV kèm số liệu đối chiếu và nhật ký chất lượng. Khi tổng hợp, chỉ đọc CSV từ một trong hai thư mục để tránh đếm hai lần.

Nhóm dùng 115.546 mục làm mốc tính toán khi lập proposal. Hai lần thu thập độc lập ngày 22/12/2026 cho cùng 115.636 mục. Dùng số liệu thực tế của đợt trên để đối chiếu các bước xử lý. [Nguồn lịch tàu của Cảng vụ Hàng hải TP.HCM](https://cangvuhanghaitphcm.gov.vn/index.aspx?page=shipschedule&cat=3146)

Khi đọc Bronze trên HDFS, chọn đúng mã đợt cho từng ngày. Với bộ demo, đọc ba CSV trong `/lakehouse/bronze/ship_schedule/20261222T212424_4fff9eb8/`. Cộng tất cả đợt của cùng khoảng ngày sẽ đếm lặp các hoạt động.

### Cách lấy và đọc dữ liệu

Để lấy cả dự án và dữ liệu về máy lần đầu, chạy lệnh sau.

```sh
git clone https://github.com/FlynnBui399/Big-Data-Processing-Subject.git
```

- Đọc từng tệp theo tiêu đề cột, dùng UTF-8 có BOM, dấu phẩy phân cách và dấu ngoặc kép bao quanh ô chứa dấu phẩy. Cột `Tàu lai` có thể chứa nhiều tên trong một ô.
- Ghép `Ngày lịch` (`YYYY-MM-DD`) với cột giờ tương ứng trong bảng trên để xác định thời điểm hoạt động. `ingest_ts` là thời điểm bắt đầu thu thập dữ liệu của cả đợt.
- Dùng tổ hợp `batch_id`, tên tệp, `Ngày lịch` và `STT` để tra lại một dòng nguồn. Số thứ tự bắt đầu lại ở mỗi bảng theo ngày.

Xem [hướng dẫn Ingestion](ingestion/README.md) để chạy crawler, kiểm tra dữ liệu, tiếp tục đợt tải dở hoặc nạp lên HDFS. Các lần chạy mới ghi vào `ingestion/staging/<batch_id>/`. Bản dùng chung trong `Dataset/` được cập nhật riêng theo từng đợt đã kiểm tra.

## Kiến trúc dự án

| Lớp | Thư mục | Phạm vi dự kiến |
| --- | --- | --- |
| 1. Ingestion | [ingestion/](ingestion/) | Thu thập lịch, kiểm tra từng đợt và nạp CSV vào Bronze |
| 2. Storage | [storage/](storage/) | Tổ chức đường dẫn HDFS cho Bronze và các bảng Delta Silver, Gold |
| 3. Processing | [processing/](processing/) | Dùng PySpark và Spark SQL trên YARN để chuẩn hóa từ Bronze sang Silver, tổng hợp từ Silver sang Gold |
| 4. Metadata, Catalog & Governance | [governance/](governance/) | Quản lý lược đồ, đăng ký bảng với Hive Metastore và lưu vết chất lượng dữ liệu |
| 5. Consumption | [consumption/](consumption/) | Trực quan hóa lịch tàu và dự báo lưu lượng theo giờ từ Gold |

Hạ tầng [Hadoop + Spark + Delta Lake + Hive Metastore trên Docker](infra/HANDOFF.md) hỗ trợ chạy cả **1 máy 3 node (`lakehouse-local`)** khi phát triển lẫn **3 máy vật lý (`lakehouse-cluster`)** khi demo ([hướng dẫn chi tiết cụm Hadoop](infra/hadoop/README.md)). Kế hoạch chia việc từng ngày đến hạn nộp 27/12/2026 nằm tại [docs/reports/tasks/lakehouse-team-plan/](docs/reports/tasks/lakehouse-team-plan/README.md).
