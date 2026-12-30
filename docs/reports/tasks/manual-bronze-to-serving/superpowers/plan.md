# Manual Lakehouse CLI Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox syntax for tracking.

**Goal:** 44 tên CLI cho 25 bước chạy tay từ raw, 20 từ Bronze đến dữ liệu Consumption.

**Architecture:** pipeline.py định tuyến sang hàm theo lớp. Các lệnh độc lập trao đổi đường dẫn Parquet và biên nhận JSON ghim phiên bản Delta. Dùng lại quy tắc chuẩn hóa, nhật ký, SQL ghép và API đọc snapshot của dự án.

**Tech Stack:** Python, HDFS, Spark 3, YARN, Hive Metastore, Delta Lake, Parquet, unittest.

**Spec:** [spec.md](spec.md)

## Global Constraints

Bộ chuẩn 507 ngày, 100 thông báo đã duyệt. Xử lý ngoại tuyến, không thay đổi raw, giữ 33 tên cũ. Dùng nhánh tính năng ở checkout đã duyệt, để diff chưa commit. Mỗi đầu ra có đường dẫn dùng lại được. Gold độc lập với snapshot.

## Review Focus

1. Thiếu JSON, thời gian sai hoặc PDF sai danh mục phải dừng trước khi nạp.
2. Batch trộn, thiếu hoạt động và đọc lại nguồn sau chuẩn hóa phải bị phát hiện.
3. Thiếu giờ, thông báo trùng hoặc đếm cả tuyến làm sai chuỗi toàn cảng.
4. Đọc nhầm phiên bản Delta hoặc ghi đè snapshot đã dùng.
5. Tài liệu bị lệch cú pháp, số bước hoặc đường dẫn giữa máy host và YARN.

### Task 1: Raw và Bronze

**Files:** ingestion/manual.py, ingestion/context.py, pipeline.py, processing/test_pipeline_cli.py, ingestion/tests/test_manual.py.
**Interfaces:** prepare_ships, prepare_weather, prepare_notices, publish_context dùng --input, --arg và --output JSON. Chuẩn bị bằng thư mục mới, nhận cả ba CSV rời và batch hoàn chỉnh. Bản ghi chứa đường dẫn thư mục và số dòng.

- [ ] Viết ca kiểm tra đủ 44 tên, tệp lỗi, đối chiếu 3 CSV và nạp context. Chạy python -X utf8 -m unittest processing.test_pipeline_cli ingestion.tests.test_manual để thấy lỗi thiếu lệnh.
- [ ] Tái dùng validation, weather và danh mục PDF. Thử trên bộ raw thật trong thư mục tạm, xác nhận 48.672 và 100. Chạy lại test thấy OK.

### Task 2: Silver, Gold và xuất bản

**Files:** pipeline.py, processing/bronze_to_silver/job.py, processing/context.py, processing/manual.py, processing/test_pipeline_spark_cli.py.
**Interfaces:** union_activities nhận ba bảng đã chuẩn hóa. write_silver nhận bảng đã gắn khóa. silver_weather, silver_notices và build_port_context ghi Delta. verify_layers nhận biên nhận đã ghi và trả phiên bản cho export_consumption.

- [ ] Viết và chạy ca Spark và Python cho lỗi ghép sai, trùng, thiếu, phiên bản và bảo vệ đích trước khi thêm chức năng. Xác nhận lỗi tại hành vi mới.
- [ ] Tách logic ghi Silver và đọc bối cảnh để job cũ và CLI dùng chung. Ghi phiên bản vào JSON. Kiểm tra 115.636, 12.168 giờ, đối chiếu chuỗi ALL, xuất đúng phiên bản và định dạng serving_client. Chạy python3 -m unittest processing.test_pipeline_spark_cli trên Spark và kiểm tra test Python.

### Task 3: Chạy tay và bàn giao

**Files:** docs/RUNBOOK.md, docs/CONTEXT.md, README.md và evidence trong hồ sơ này.
**Interfaces:** Danh sách 44 hàm cùng ví dụ Bash/PowerShell sản xuất đúng đầu vào ở từng lớp.

- [ ] Kiểm tra cú pháp và đếm lệnh bằng trình phân tích tham số, thử chuỗi lệnh độc lập trên cụm Docker biệt lập. Đọc snapshot bằng consumption.serving_client với SHIP_SNAPSHOT. Kiểm tra đủ 4 Gold và 2 Silver bổ sung cùng audit.
- [ ] Chạy lại toàn bộ bộ test theo môi trường. Rà soát thay đổi, đường dẫn, liên kết, layout và SHA-256 trước bàn giao. Ghi rõ phần chưa xác minh.
