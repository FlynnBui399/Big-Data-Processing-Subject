# Lệnh chạy từng hàm từ Bronze đến Gold

Người dùng đã chốt cách gọi `python3 -m ingestion.hdfs command_prefix dfs`. Lệnh phục vụ kiểm tra trực tiếp trong terminal của master. Khi dùng Python của Anaconda trên Windows, cú pháp module tương đương là `python -m ingestion.hdfs command_prefix dfs`.

## Hành vi

- Đối số đầu tiên chọn `command_prefix`. Đối số thứ hai là `dfs` hoặc `getconf`, hai nhóm lệnh mà hàm hiện có hỗ trợ trên cả Linux và Windows.
- CLI gọi chính `ingestion.hdfs.command_prefix()` và in một mảng JSON lên stdout. Có thể lưu mảng này bằng `> prefix.json` để dùng trong bước sau.
- `--help` hoạt động ngay cả khi máy chưa có Hadoop. Đối số không hợp lệ báo lỗi sử dụng. Nếu thiếu Hadoop, giữ thông báo từ hàm hiện có và trả mã thoát khác 0.
- Giữ nguyên API Python, công việc nạp file hiện tại và các phụ thuộc. Lệnh chỉ tìm trình chạy Hadoop và lấy classpath khi cần trên Windows.

## Cách triển khai

Thêm điểm vào module bằng `argparse` trong `ingestion/hdfs.py`, cạnh hàm đã có. Đây là cú pháp module người dùng đã đồng ý và tái sử dụng trực tiếp hàm. Một script riêng sẽ cần thêm tên file và một lệnh Hadoop trực tiếp sẽ không chạy hàm Python của repo.

## Phạm vi đã duyệt bổ sung

Người dùng yêu cầu triển khai đủ 33 hàm đã xác định: 4 thao tác HDFS, 15 hàm Bronze → Silver, 9 hàm Silver → Gold và 5 hàm xử lý Gold bổ sung. Dashboard, dự báo, test và benchmark nằm ngoài phạm vi giao diện này.

- Lệnh chung là `python3 -m pipeline TÊN_HÀM`. `--list` liệt kê toàn bộ 33 tên. Hai hàm `publish` và ba hàm `main` được phân biệt bằng tên mô-đun khi cần.
- `--input` dùng cho đầu vào chính. `--output` là đường dẫn kết quả. Bảng Spark mặc định ghi Parquet, và hỗ trợ CSV khi các cột tương thích. Giá trị, tham số hay trạng thái ghi bảng được lưu vào JSON hoặc in ra stdout khi không chỉ định tệp. Bảng đọc từ Parquet hoặc Delta có thể làm đầu vào cho lệnh sau.
- Dùng `--arg TÊN=GIÁ_TRỊ` cho các đối số bổ sung hoặc `--arguments TỆP.json` để lấy một nhóm đối số đã lưu. Dấu `--` chuyển tiếp tham số cho các hàm `main`, `parse_args` và lệnh HDFS. Dùng `--activity`, `--column`, `--silver-version` làm tuỳ chọn ngắn gọn cho các lời gọi thường dùng.
- Spark được mở tự động khi gọi phép xử lý có yêu cầu Spark. Trên master dùng cấu hình Spark/YARN của repo. Có `--local` cho ca thử dữ liệu bảng trên một máy. Phiên bản Silver được giữ nếu người dùng chỉ định hoặc đọc từ Delta. Parquet chưa gắn phiên bản Silver được ghi nguồn phiên bản trống.
- Các hàm trả về biểu thức cột Spark áp dụng biểu thức lên một cột đã chọn trong bảng đầu vào, để đầu ra có thể lưu lại. `load_route_maps` có thể lưu hai bảng ánh xạ vào JSON rồi dùng lại trong `normalize_table`. Hai hàm con được đưa lên cấp module để gọi từ CLI và từ job hiện có.
- Giữ các job gốc, nguyên tắc xử lý nghiệp vụ, hạ tầng và phụ thuộc. Các hàm nạp, đăng ký catalog, MERGE và xuất snapshot tiếp tục thực thi đúng tác dụng của chúng. Dùng thư mục snapshot mới khi chạy giao diện riêng để tránh thay nội dung cũ.
