# Phạm vi hoàn thiện đồ án Lakehouse lịch tàu

Ngày lập ban đầu 23/12/2026; cập nhật chốt hạn nộp **Chủ Nhật 27/12/2026** (múi giờ `Asia/Ho_Chi_Minh`). Cơ sở là mục 1–7 của [Proposal_BigData.docx](<C:/Users/lanph/OneDrive/Desktop/Note_intership_TMA/Big_data/Final_Project/Proposal_BigData.docx>), khung báo cáo và bảng phân công dự kiến trong [báo cáo cuối kỳ](<C:/Users/lanph/OneDrive/Desktop/Note_intership_TMA/Big_data/Final_Project/23110035_23110060_23110052_Final_Report.docx>) và [hướng dẫn giảng viên](<C:/Users/lanph/OneDrive/Desktop/Note_intership_TMA/Big_data/Big_Hive/Doc_From_teacher/HƯỚNG DẪN LÀM BÀI TẬP CUỐI KỲ MÔN XỬ LÝ DỮ LIỆU LỚN - HKI 2026-2027.docx>).

## Kết quả cần có (Tiêu chí nghiệm thu A–H)

| Mục | Phạm vi và tiêu chí đạt |
| --- | --- |
| A. Ingestion và Bronze | Tiếp nhận cả ba CSV theo đợt trên HDFS append-only (`/lakehouse/bronze/ship_schedule/<batch_id>/`). Giữ `batch_id`, `ingest_ts`, `_manifest.json`, `_audit.jsonl` và dữ liệu gốc nguyên trạng. Có minh chứng nạp lại cùng đợt (không ghi đè, hash khớp) và thu nhận lịch điều chỉnh ngày `2026-12-20` thành đợt riêng. |
| B. Hạ tầng cụm | Cụm Docker Compose/Swarm chạy trên 3 máy `dinhkhuong-master`, `xuanthanh-slave1`, `tanphat-slave2` qua mạng overlay `hadoop-multi`. HDFS có `Live datanodes (2)`, `dfs.replication = 2`, `hdfs fsck` báo `HEALTHY`. YARN có 2 NodeManager `RUNNING` (mỗi node 4096 MB RAM, 2 vCores) và có Application ID PySpark chạy `--master yarn` trạng thái `FINISHED / SUCCEEDED`. |
| C. Silver và cập nhật ACID | PySpark hợp nhất và chuẩn hóa 3 bảng thành Delta Silver phân vùng `year_month` (17 phân vùng `2025-08` → `2026-12`). Có `MERGE INTO` cho ngày điều chỉnh `2026-12-20`, chạy lại cùng batch nhất quán (idempotency), dữ liệu 19 ngày khác cùng tháng `2026-12` giữ nguyên, đọc được phiên bản cũ (Time Travel) và bị từ chối khi ghi sai kiểu/schema (Schema Enforcement). |
| D. Catalog và Governance | Hive Metastore chạy bền vững trên cụm, Spark Catalog truy vấn được các bảng Bronze, Silver, Audit, Gold đã đăng ký từ hai phiên Spark độc lập. Có định nghĩa schema, bảng `ingestion_audit`, truy vết `batch_id`/`STT`, lịch sử `_delta_log` (`DESCRIBE HISTORY`). Giải thích rõ giao diện Spark SQL/đọc bảng Gold mà BI và mô hình sử dụng để ánh xạ lớp API trong sơ đồ của giảng viên. |
| E. Gold và phân tích | Spark SQL tạo lượt tàu và tổng DWT theo giờ, ngày, thứ và tuyến luồng (`gold_traffic_hourly_route`), bảng tra cứu tàu (`gold_ship_details`) và bảng chuỗi thời gian (`gold_hourly_features`). Chuỗi toàn bộ lưu lượng có đúng **12.168 mốc giờ độc nhất** (507 ngày × 24 giờ, điền `0` cho giờ rỗng) và các đặc trưng lag/rolling chỉ nhìn về quá khứ. Số liệu khớp tuyệt đối với Silver cùng phiên bản. |
| F. Benchmark | Đo dung lượng (logic và có nhân bản `×2` trên HDFS) và thời gian truy vấn (tối thiểu 3 lượt, lấy trung vị, ghi điều kiện cache và Application ID) giữa CSV thô và Delta/Parquet phân vùng tháng trên cùng cụm, cùng tập bản ghi và kết quả đầu ra bằng nhau. Có lượt thử mở rộng tải nhân bản (`2×`, `5×`) tách biệt hoàn toàn khỏi batch phục vụ BI/dự báo. |
| G. BI và dự báo (~15%) | Dashboard Streamlit có heatmap giờ × thứ, xếp hạng tuyến theo lượt và DWT, tra cứu danh sách tàu theo giờ/tuyến. Một mô hình GRU cơ bản đọc đúng phiên bản Delta Gold cố định, chia tập Train/Val/Test theo thời gian, dự báo giờ kế tiếp cho tuyến trọng điểm, so `MAE`/`RMSE` với Naive Seasonal (`t - 168h`) trên cùng tập test và minh họa cảnh báo tắc nghẽn theo ngưỡng tính từ tập Train. Giữ tỷ trọng **~85% Big Data và ~15% BI/dự báo**. |
| H. Bàn giao và Demo | Báo cáo Word (`23110035_23110060_23110052_Final_Report.docx`) hoàn chỉnh đủ Chương 1–5, Kết luận, Tài liệu tham khảo, Phụ lục chạy lại, Bảng phân công thực tế đồng đều, chú thích rõ cặp số `115.546 / 115.636`. Kèm 3 CSV demo và mã nguồn project sạch. Cả 3 thành viên tham gia diễn tập và có phần demo riêng. |

## Dữ liệu đối chiếu và đặc thù đã kiểm tra thực tế

Chọn batch `20261222T212424_4fff9eb8` (507 ngày liên tiếp từ `2025-08-01` đến `2026-12-20`, 17 tháng `2025-08`..`2026-12`) làm đường chạy chính. Dùng `ingestion/staging/20261222T212424_4fff9eb8/` để nạp lên Bronze (đủ 3 CSV, `_manifest.json`, `_audit.jsonl`). Thư mục `Dataset/` chứa bản sao 3 CSV để đọc nhanh cục bộ. [Hướng dẫn Ingestion](../../../../../ingestion/README.md)

| Nhóm | Mốc proposal | Batch chạy demo | Dung lượng CSV thô | Giờ cao điểm và số mục trong batch |
| --- | ---: | ---: | ---: | --- |
| Tàu đến (`tau_den.csv`) | 44.799 | 44.829 | 8.435.846 bytes (8,05 MB) | 10h · 3.160 |
| Tàu rời (`tau_roi.csv`) | 44.508 | 44.536 | 8.339.702 bytes (7,95 MB) | 13h · 2.854 |
| Di chuyển (`tau_di_chuyen.csv`) | 26.239 | 26.271 | 5.031.809 bytes (4,80 MB) | 10h · 1.719 |
| **Tổng cộng** | **115.546** | **115.636** | **21.807.357 bytes (20,80 MB)** | *(chênh +90 dòng; trên HDFS rep=2 là ~41,60 MB)* |

### Các đặc thù dữ liệu đã đo trên toàn bộ 115.636 dòng (bắt buộc xử lý ở Silver/Gold)

1. **Tiền tố `* ` trong `Tên tàu`**: Có **51.456 dòng** (`20.436` đến, `20.845` rời, `10.175` di chuyển) bắt đầu bằng `* ` (ví dụ `* SEA TIGER 1` vs `SEA TIGER 1`). Silver cần lưu cờ `is_marked_star` và chuẩn hóa `vessel_name` để thống nhất danh sách tàu.
2. **Giá trị trống và giá trị giả trong `Hô hiệu`**: Có **35.828 dòng trống** và **48 dòng ghi giá trị giả** (`KHONG`, `KHÔNG`, `NIL`, `NONE`, `N/A`, `-`). Silver chuẩn hóa tất cả về `NULL` ở `call_sign`.
3. **Trường số có ô trống nhưng không sai kiểu**: `DWT` trống **188 dòng**, `Chiều dài` trống **6 dòng**, `Mớn nước` trống **84 dòng**; toàn bộ giá trị không rỗng đều parse được thành `DOUBLE` (0 lỗi định dạng). Gold phải thống nhất quy tắc `COALESCE(dwt, 0.0)` khi tính `total_dwt`.
4. **Cột `Thời gian rời VT` (chỉ có ở `tau_den.csv`)**: Trống **7.256 dòng**, toàn bộ giá trị có mặt đều hợp lệ `HH:MM`.
5. **Tách `Loại hàng hóa` có số nằm trong tên hàng**: Không có đơn vị chữ sau số ở cuối chuỗi, nhưng có tên hàng chứa số ở giữa như `XANG MOGAS 95 6884`, `XANG MOGAS 92 14550`. Regex bắt buộc phải tách **con số ở cuối chuỗi**, không tách số đầu tiên; `NIL`/rỗng → `NULL`; chỉ có chữ (`CONTAINER`, 716 dòng) → giữ `cargo_type`, `cargo_quantity = NULL`.
6. **13 giá trị `Tuyến luồng` (12 tuyến có tên + rỗng)**:
   - Top tuyến: `VŨNG TÀU - THỊ VẢI` (28.702), `SOÀI RẠP` (23.599), `SÀI GÒN - VŨNG TÀU` (22.967), *(rỗng)* (14.644), `SONG DINH` (13.145), `ĐỒNG TRANH - GÒ GIA` (5.047), `SÔNG DỪA` (3.919), `LUONG BEN DAM` (2.481), `CHUYÊN DỤNG LONG SƠN` (705), `ĐỒNG NAI` (242), `LUONG CON SON` (173), `KHU NEO VUNG TAU` (6), `SÔNG TIỀN` (6).
   - Một số tuyến không có dấu tiếng Việt (`SONG DINH`, `LUONG BEN DAM`, `LUONG CON SON`, `KHU NEO VUNG TAU`) và 14.644 dòng rỗng → Silver cần ánh xạ chuẩn sang `route_id` và `route_name`.
7. **183 cảnh báo trùng khóa `duplicate_of_stt`**: 182 dòng thiếu hô hiệu; **170 dòng khác nội dung nguồn** (khác DWT/chiều dài/đại lý, là tàu khác nhau như `SA LAN TU HANH`) và **13 dòng giống hệt toàn bộ cột nguồn trừ `STT`**. Silver phải bảo toàn 170 dòng khác nội dung và ghi rõ quy tắc xử lý + đối chiếu 13 dòng giống hệt trong `ingestion_audit`.
8. **Ngày điều chỉnh demo (`2026-12-20`)**: Batch gốc có 206 dòng (`88` đến, `65` rời, `53` di chuyển). Kiểm tra nguồn ngày 23/12/2026 ghi nhận tổng vẫn 206 dòng nhưng đổi đại lý ở `tau_den` STT 72 và đổi vị trí neo đậu đến ở `tau_di_chuyen` STT 27.

Ghi rõ mức chênh **+90** và vai trò của từng mốc (`115.546` làm mốc proposal, `115.636` làm mốc thực nghiệm) trong Word. Chốt mã batch và Delta version cho từng bảng kết quả benchmark, BI và dự báo.

## Phân công, ranh giới và tiến độ chốt hạn 27/12/2026

- **Trần Đình Khương (23110035)**: Cụm 3 máy Docker/HDFS/YARN, nạp Bronze + batch điều chỉnh, runtime PySpark/Delta/Hive Metastore, Benchmark CSV vs Delta & tải nhân bản, viết Chương 2–3 + Mục 4.5.2 + Lý thuyết hạ tầng.
- **Bùi Trần Tấn Phát (23110052)**: Hợp đồng schema Silver & Audit, pipeline Bronze → Silver, đăng ký bảng & kiểm chứng 4 cơ chế ACID/Governance trên cụm, đối chiếu số liệu tự động & soát truy vấn Benchmark, viết Mục 4.1, 4.2, 4.4, 4.5.1 + Lý thuyết Medallion/ACID/Table Formats/Processing/Catalog.
- **Trần Huỳnh Xuân Thanh (23110060)**: Pipeline Silver → Gold (3 bảng Gold + trục 12.168 giờ + lag/rolling), giao diện Serving/Dashboard Streamlit, mô hình GRU vs Naive Seasonal + cảnh báo tắc nghẽn, viết Mục 4.3 + Chương 5 + Lý thuyết DW/DL/Lakehouse/Platforms/Consumption + đầu mối gộp Word.

**Hạn nộp cứng: Chủ Nhật, 27/12/2026.** Quỹ thời gian còn lại tính từ tối Thứ Tư `23/12/2026` gồm **tối 23/12 + 4 ngày trọn vẹn (24, 25, 26, 27/12)**. Chi tiết kỹ thuật nằm trong [plan.md](plan.md) và lịch hành động từng buổi cho cả 3 người nằm trong [daily-plan.md](../daily-plan.md).
