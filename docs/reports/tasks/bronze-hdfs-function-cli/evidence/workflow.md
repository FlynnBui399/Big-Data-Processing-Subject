# Nhật ký quy trình

## Phạm vi và quyết định

- Phạm vi được chốt trong trao đổi là lệnh `python3 -m ingestion.hdfs command_prefix dfs`.
- Đã đọc và áp dụng `using-superpowers`, `brainstorming` và `writing-plans` từ `C:/Users/lanph/.codex/plugins/cache/openai-curated-remote/superpowers/7.1.0/skills/`. Hai tệp kế hoạch canonical là `../superpowers/spec.md` và `../superpowers/plan.md`.
- Đã đọc đúng hàm trong `ingestion/hdfs.py` và gọi trực tiếp hàm từ Python trên máy. Windows phát hiện `C:/hadoop-3.5.0/bin/hdfs.cmd`; `command_prefix("dfs")` trả danh sách với trình chạy `java`, lớp cuối `org.apache.hadoop.fs.FsShell`. Đây là kiểm tra hàm hiện hữu trước khi thêm điểm vào terminal.
- Người dùng đã duyệt triển khai trực tiếp trong phiên và sau đó xác nhận mở rộng phạm vi đủ 33 hàm từ Bronze đến Gold. Spec và plan được cập nhật trước khi thêm test hoặc code. Đã đọc `executing-plans`, `using-git-worktrees`, `test-driven-development` và `writing-good-tests` cùng phiên bản 7.1.0.
- Ruling: Triển khai trực tiếp trên nhánh `feature/project-completion` tại checkout của người dùng, theo lựa chọn triển khai trực tiếp và để các lệnh có sẵn tại đường dẫn đang dùng. Giữ các thư mục audit khác và không push. Không dùng lệnh dọn toàn repo. Chi phí nếu giả định sai là các thay đổi CLI sẽ xuất hiện trong đúng checkout hiện tại dưới dạng diff chưa commit.
- Pre-flight: Task 1 xuất tiền tố HDFS dạng mảng JSON, Task 2 đọc lại mảng đó. Task 2 ghi bảng Spark bằng Parquet, Task 3 dùng lại đường dẫn Parquet trong các ví dụ.

## Thực hiện và rà soát

- Task 1. Đã chạy các ca [đỏ trước triển khai](red-tests.txt) rồi kiểm tra lệnh HDFS gốc, JSON nối lệnh, trợ giúp và mã lỗi. Fixture Linux kiểm tra cả hai nhóm lệnh. Windows chạy Hadoop thật với [chuyển hướng của PowerShell](windows-cli.txt).
- Task 2. Trên cụm Docker riêng, [chuỗi Parquet](replay.txt) đối chiếu tổng số lượt và cột phiên bản. [Chuỗi Delta](replay-delta.txt) đối chiếu Silver v0, ba bảng Gold và các chỉ số bối cảnh. [Log dọn cụm](docker-cleanup.txt) ghi nhận đã thu hồi container, volume và mạng thử.
- Nhật ký phiên trước ghi nhận đã dùng `requesting-code-review` và khởi chạy `cli_review`. Sau rà soát, [ca biên nhận](review-receipt-red.txt) phát hiện thiếu URI, [hai ca Spark](review-spark-red.txt) tái hiện đọc sai phiên bản Delta và kiểm tra nhầm thư mục đích khi lặp tùy chọn. Các ca này hiện đạt. [Ca PowerShell](powershell-red.txt) tái hiện lỗi UTF-16. Đọc JSON từ byte cho phép nhận diện mã hóa theo BOM.
- Task 3. Tài liệu tại [README](../README.md) và [runbook](../../../../RUNBOOK.md) mô tả đầu vào và kết quả. Chỉ thay đổi mã CLI, các điểm gọi lại hàm nghiệp vụ, test và hướng dẫn trong phạm vi này. Các hồ sơ audit khác thuộc công việc riêng.

## Tiếp tục sau gián đoạn ngày 30/12/2026

- Người dùng yêu cầu tiếp tục phần còn lại của [kế hoạch](../superpowers/plan.md) theo [đặc tả](../superpowers/spec.md). Đã đọc lại `using-superpowers` và `using-superpowers/references/codex-tools.md` trong thư mục kỹ năng 7.1.0 ở trên. Áp dụng `executing-plans` từ Task 3 với `task-start` và `task-done`. Đọc `test-driven-development` để đối chiếu các lần chạy đỏ đã lưu với kết quả mới. Áp dụng `verification-before-completion` để kiểm tra lại đầu ra, và `finishing-a-development-branch` để kiểm tra bộ test và trạng thái checkout theo quyết định đã ghi.
- Công việc ở dạng diff tại checkout, nên gói review chỉ so sánh hai commit sẽ bỏ sót mã CLI. Đối chiếu trực tiếp diff, tệp mới và log lỗi của lượt review trước. Dùng nhật ký này làm hồ sơ cho cả ba bước. Các bước triển khai và review của phiên trước được ghi theo bằng chứng còn lưu.
- [27 ca Python](resume-python.txt) chạy bằng `python -X utf8 -m unittest -bv processing.test_pipeline_cli ingestion.tests.test_pipeline ingestion.tests.test_collect_context processing.test_context`. [4 ca Spark](resume-spark.txt) chạy bằng `python3 -m unittest -v processing.bronze_to_silver.tests.test_transforms processing.silver_to_gold.tests.test_gold processing.test_pipeline_spark_cli` trong container Hadoop với Spark cục bộ. Cả hai lệnh thoát 0. PySpark có cảnh báo thu hồi socket.
- [Kiểm tra CLI](resume-cli.txt) đối chiếu 33 tên với tài liệu, trợ giúp, các đầu vào sai và hai lớp Java của Hadoop Windows. [Chạy lại trên Spark cục bộ](resume-parquet.txt) dùng bản gắn chỉ đọc của repo, hai tiến trình ghi và đọc Parquet riêng, sau đó kiểm tra số nhóm, tổng lượt và số phiên bản nguồn khác NULL. Kết quả lần lượt là 75.944, 115.636, 0. Đã đối chiếu cả 33 tên với các hàm Python. Luồng HDFS, Delta trên YARN và Hive dùng bằng chứng cụm của lượt trước.
- Đối chiếu `git diff --check`, liên kết tương đối, danh mục lệnh, cấu trúc hồ sơ và [SHA-256](sha256.txt) khi bàn giao. Đường dẫn trong danh sách hash tính từ gốc repo. Danh sách bao gồm mã, test, runbook và các tệp hồ sơ trừ chính tệp hash và cache Python.

Phần triển khai và kiểm chứng đã kết thúc trên nhánh hiện tại. Các thay đổi đang ở dạng tệp làm việc theo lựa chọn triển khai trực tiếp.
