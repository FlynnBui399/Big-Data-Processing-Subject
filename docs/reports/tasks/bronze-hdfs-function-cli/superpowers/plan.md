# Kế hoạch triển khai lệnh gọi 33 hàm Bronze → Gold

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [x]`) syntax for tracking.

**Mục tiêu** là chọn một trong 33 hàm theo tên, nhập đường dẫn nguồn, lưu kết quả và dùng đường dẫn đó trong lệnh sau. Giữ lệnh `command_prefix` đã duyệt.

**Thiết kế** dùng `argparse`, danh sách tên cho phép và chuyển đổi đầu vào/đầu ra tại `pipeline.py`. Các module nghiệp vụ giữ trách nhiệm xử lý. `ingestion/hdfs.py` cung cấp điểm vào nhỏ cho cú pháp đã duyệt ban đầu.

**Công nghệ** là Python, Hadoop CLI và thư viện chuẩn.

**Đặc tả** [spec.md](spec.md).

## Ràng buộc

- Lệnh là `python3 -m ingestion.hdfs command_prefix dfs` và hỗ trợ `getconf`.
- Giữ nguyên hàm hiện có, API Python và phụ thuộc.
- `--help` hoạt động khi thiếu Hadoop. Đối số sai hoặc thiếu Hadoop kết thúc với mã lỗi.
- Giao diện chung gồm đúng 33 tên đã duyệt. `--input` và `--output` nối các kết quả qua tệp hoặc bảng. Dùng Parquet cho dữ liệu kiểu Spark và JSON cho tham số, chỉ số hoặc trạng thái.

## Trọng tâm kiểm tra

- Linux dùng chính đường dẫn `hdfs` do `PATH` phân giải. Dùng Python fixture mô phỏng `/opt/hadoop/bin/hdfs` để kiểm tra mảng JSON.
- Windows dùng Java và classpath theo hàm hiện có. Chạy với Hadoop cục bộ để kiểm tra rằng phần tử cuối là `org.apache.hadoop.fs.FsShell` cho `dfs` và `org.apache.hadoop.hdfs.tools.GetConf` cho `getconf`.
- `--help`, tên lệnh hoặc đối số không hợp lệ, và lỗi thiếu Hadoop nhận mã thoát như mô tả trong đặc tả.
- Hai chương trình độc lập phải đọc và ghi được Parquet theo đúng schema. Tra cứu tên lạ, đối số thiếu, đường dẫn có dấu cách, và đầu vào/đầu ra dạng JSON đều cần kiểm tra.

### Task 1: HDFS và điểm vào chung

- [x] Thêm các ca gọi CLI, JSON, `--help`, đối số lạ và thiếu Hadoop vào `processing/test_pipeline_cli.py`. Chạy trước thay đổi để thấy điểm vào CLI hiện chưa đáp ứng. [Lượt RED](../evidence/red-tests.txt)
- [x] Thêm `main()` vào `ingestion/hdfs.py` và chỉ gọi nó khi module được chạy bằng `-m`. Gửi nhóm lệnh hợp lệ vào chính hàm `command_prefix()`, in mảng JSON. Với lỗi từ trình chạy Hadoop, ghi thông báo sang stderr và kết thúc khác 0.
- [x] Chạy lại test điểm vào, `ingestion.tests.test_pipeline`, `ingestion.tests.test_collect_context` và `processing.test_context`. Dùng Hadoop Windows để chạy thật `dfs` và đọc JSON từ lệnh kế tiếp. Ca `getconf` được kiểm tra bằng fixture Linux. [Test Python](../evidence/python-tests.txt)

### Task 2: Giao diện riêng cho các hàm Spark và context

- [x] Viết test gọi `python -m pipeline --list` để kiểm tra đủ các tên được duyệt. Kiểm tra `command_prefix` ghi JSON rồi `hdfs` đọc tiền tố đó, và `check` đọc thống kê JSON. Kiểm tra ứng dụng thật nối CSV → Silver Parquet → Gold Parquet bằng batch chuẩn.
- [x] Triển khai `pipeline.py` với danh mục rõ tên, module và input chính. Dùng cùng giao diện đọc/ghi cho các loại kết quả, lấy tham số bổ sung từ JSON, chuyển tiếp tham số cho các job `main` và mở Spark theo môi trường hiện có.
- [x] Đưa `aggregate_hourly` và `context.publish` ra cấp module, giữ lệnh gọi từ job gốc. Cho `main` và `parse_args` nhận danh sách đối số để CLI mới gọi được. Ghim phiên bản Delta nếu có và bảo toàn trường hợp Parquet chưa gắn phiên bản.
- [x] Chạy lại test ingestion, Silver, Gold và context. Chạy chuỗi lệnh đọc HDFS/CSV, chuẩn hóa, ghi Parquet và tạo Gold. Chạy luồng Delta, Hive Metastore và context trên cụm thử biệt lập. [Parquet](../evidence/replay.txt) · [Delta và context](../evidence/replay-delta.txt)

### Task 3: Hướng dẫn và bàn giao

- [x] Ghi lệnh chạy, ví dụ nối tệp và đối số bắt buộc của cả 33 hàm trong tài liệu bàn giao. Danh mục `--list` có test đối chiếu 33 tên.
- [ ] Xem lại diff, xác minh phạm vi thay đổi, đường dẫn báo cáo, bố cục hồ sơ, kết quả kiểm tra thực tế và hash. Hoàn thiện báo cáo và nhật ký thực hiện.
