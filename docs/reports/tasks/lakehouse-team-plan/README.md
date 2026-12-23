# Kế hoạch làm việc cho nhóm ba người (Hạn nộp: 27/12/2026)

**Hạn nộp cứng là Chủ Nhật 27/12/2026.** Tính từ tối Thứ Tư `23/12/2026`, nhóm còn **tối 23/12 + 4 ngày trọn vẹn (24, 25, 26, 27/12)** để hoàn tất cụm phân tán, đường ống `Bronze → Silver → Gold`, Benchmark, BI/GRU, Báo cáo Word và tổng duyệt Demo.

**Nguyên tắc chạy nước rút & Dual-Mode Docker:** Để không phải mở cả 3 máy Tailscale liên tục suốt ngày, nhóm dùng **1 bộ Docker Compose với 2 chế độ**: dev tự chủ cả 3 container trên 1 máy (**`-p lakehouse-local`**, mạng bridge `hadoop-local`) và ghép 3 máy thật qua Tailscale + Swarm (**`-p lakehouse-cluster`**, mạng overlay `hadoop-multi`). Chỉ cần ghép đủ 3 máy đúng **3 phiên ngắn**: (1) tối 23/12 hoặc sáng 24/12 test thông mạng Swarm, (2) ngày 25/12 chạy thật toàn trình `Bronze → Silver → Gold → Benchmark` lấy số liệu phân tán thật và giữ volume, (3) chiều 27/12 tổng duyệt Demo.

## Tóm tắt lịch 5 ngày cho 3 thành viên

| Ngày | Khương (`dinhkhuong-master`) | Phát (`tanphat-slave2`) | Thanh (`xuanthanh-slave1`) | Cổng cuối ngày |
| --- | --- | --- | --- | --- |
| **Tối 23/12** *(T4)* | Họp chốt hợp đồng; nối Tailscale 3 Ubuntu, init Swarm `hadoop-multi`, smoke 3 node `lakehouse-cluster` rồi `down` (giữ volume); tạo `hadoop-local` | Họp chốt hợp đồng; join `tanphat-slave2` 15 phút; tạo `silver_schema.json`, `route_mapping.json`, push fixture Silver; viết unit test | Họp chốt hợp đồng; join `xuanthanh-slave1` 15 phút; tạo `gold_ddl.sql`, dựng khung Gold/BI/GRU, cài môi trường Python local | **23:00**: Hợp đồng + fixture lên Git; rõ trạng thái Swarm 3 máy |
| **24/12** *(T5 — Dev tự chủ 1 máy)* | Tự chạy 3 node trên 1 máy (`lakehouse-local`): test nạp Bronze 507 ngày + lấy batch `20/12`; dựng Spark 3.5.3 + Delta 3.3.0 + HMS + YARN smoke (**LH-02**) | Sáng–Chiều: Hoàn thiện `bronze_to_silver` + chạy local đủ 115.636 dòng. Tối: Hoàn thiện `verify_acid.py` (4 ca ACID) + build sẵn image mới | Sáng–Chiều: Hoàn thiện `silver_to_gold` (3 bảng + 12.168 giờ kín + 6 biến lag/rolling). Tối: Chạy local 507 ngày + Streamlit v1 + build sẵn image mới | **22:30**: Spark/HMS + Bronze/Silver/Gold xanh 100% trên `lakehouse-local` |
| **25/12** *(T6 — Phiên ghép 3 máy thật)* | Sáng: Bật `lakehouse-cluster` cùng 2 bạn, chốt Bronze + Spark/HMS trên 3 máy thật (**LH-01/02**). Chiều: Chạy Benchmark CSV vs Delta + tải 2×/5× trên 3 máy (**LH-05**). Tối: Viết Word Chương 3 + 4.5.2 | Sáng: Chạy Silver + 4 ca ACID trên YARN 3 máy thật, đăng ký HMS, bàn giao Silver version (**LH-03**). Chiều: Soát Benchmark + đối chiếu 4.5.1. Tối: Viết Word 4.1, 4.2, 4.4 | Sáng: Hoàn thiện GRU + Naive Seasonal + cảnh báo P90/P95. Chiều: Chạy Gold trên YARN 3 máy thật, ghim Gold version (**LH-04**). Tối: Chốt Dashboard + GRU trên Gold thật (**LH-06**) | **22:30 (Soft Freeze)**: Toàn bộ LH-01..LH-06 đã chạy thật trên 3 máy, giữ volume `lakehouse-cluster_*` |
| **26/12** *(T7)* | Sáng: Merge + **11:00 Hard Code Freeze**; viết Lý thuyết `1.2.1–1.2.2`, `1.4.3`, `1.4.5` & Chương 2. Chiều: Xong Chương 3, 4.5.2, Phụ lục. Tối: Soát chéo Word | Sáng: Merge + **11:00 Hard Code Freeze**; viết Lý thuyết `1.2.3–1.2.4`, `1.3`, `1.4.1–1.4.2`, `1.4.4` & `2.3.2`. Chiều: Xong 4.1, 4.2, 4.4, 4.5.1, Phụ lục. Tối: Soát chéo Word | Sáng: Merge + **11:00 Hard Code Freeze**; viết Lý thuyết `1.1`, `1.2.5`, `1.4.4` & `2.3.3`. Chiều: Xong 4.3, Chương 5, Kết luận, Phụ lục. Tối: Gộp Word v1 | **22:30**: Có `Final_Report_v1.docx` đủ 100% chương mục & ảnh thật |
| **27/12** *(CN — Hạn nộp)* | Sáng: Sửa Word, chốt Demo phần 1. Chiều: Tổng duyệt 13:30–15:00, kiểm tra gói & nộp trước 18:00 | Sáng: Sửa Word, kiểm tra SHA-256 3 CSV, chốt Demo phần 2. Chiều: Tổng duyệt 13:30–15:00, rà A–H & nộp trước 18:00 | Sáng: Chốt format/Mục lục/PDF Word, chốt Demo phần 3. Chiều: Tổng duyệt 13:30–15:00, nén gói & nộp trước 18:00 | **18:00**: Đã nộp đủ Word + 3 CSV + Project; buffer tối 27/12 |

## Mốc xuất phát đã kiểm tra

- Nhánh GitHub `feature/hadoop-docker` ở `ea42d1a` có Ingestion, dữ liệu, Docker Hadoop 3.4.3 (YARN cấp `4096 MB RAM / 2 vCores` mỗi Slave) và bằng chứng thử trên một Docker Engine. Cụm qua ba máy vật lý và nạp batch lịch tàu lên HDFS là bước đầu tiên của `LH-01`. [Báo cáo kiểm chứng Docker](../hadoop-node-naming/README.md) · [Cách chạy cụm](../../../../infra/hadoop/README.md)
- Batch chuẩn `20261222T212424_4fff9eb8` phủ 507 ngày (`2025-08-01` → `2026-12-20`, 17 tháng `year_month`), tổng **115.636 mục** (`20,80 MB` CSV thô, ~`41,60 MB` với `replication = 2`), cao hơn **+90 mục** so với proposal (`115.546`). Đã đo trước toàn bộ đặc thù dữ liệu bẩn (`51.456` tiền tố `* `, `35.828` ô trống + `48` `KHONG` ở `Hô hiệu`, `XANG MOGAS 95 6884`, `13` tuyến luồng, `183` cảnh báo trùng khóa gồm `170` khác nội dung và `13` giống hệt). [Đối chiếu Ingestion](../../../../ingestion/README.md)
- Spark 3.5.3 + Delta 3.3.0, Hive Metastore bền vững, Silver, Gold, Benchmark và Consumption đều đã có hợp đồng kỹ thuật rõ ràng trong bộ kế hoạch để cả 3 thành viên bắt tay làm ngay.

## Tệp kế hoạch trong thư mục này

- **[Kế hoạch hành động chi tiết theo từng ngày & từng buổi cho 3 người (23/12 → 27/12)](daily-plan.md)** *(tài liệu tác chiến hằng ngày — mở đầu tiên mỗi sáng!)*
- [Kế hoạch tổng thể LH-01 → LH-07, Hợp đồng kỹ thuật, Phân công Word & Dự phòng rủi ro](superpowers/plan.md)
- [Đặc tả phạm vi, dữ liệu đã khảo sát và tiêu chí nghiệm thu A–H](superpowers/spec.md)
- [Hồ sơ quy trình và trạng thái đã kiểm tra](evidence/workflow.md)
- [SHA-256 của bundle](evidence/sha256.txt)
