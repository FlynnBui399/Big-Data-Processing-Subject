# Chạy từng lệnh đến đầu ra Consumption

Người dùng đã chọn tự chạy từng hàm với bộ đồ án, nhập từ raw có sẵn hoặc từ Bronze trên HDFS. Quyết định ở lượt “ok làm đi” bao gồm 33 tên cũ và 11 tên mới, 25 lượt gọi khi bắt đầu từ raw và 20 lượt khi đủ Bronze. Đích là bốn Gold Delta độc lập và một bước cuối xuất Parquet cho consumption/serving_client.py.

## Phương án

Các job gộp cũ giúp tái lập nhanh nhưng che kết quả trung gian. Phương án đã chọn là dùng từng lệnh python -m pipeline, chuyển đường dẫn, phiên bản và thống kê qua JSON, Parquet hoặc Delta. Giữ API cũ. Người dùng có thể dừng, kiểm tra bảng rồi chạy bước sau trong tiến trình mới, không ghép JSON bằng tay. Không cần chạy shell điều phối, tải lại Internet hay huấn luyện mô hình.

## Đầu vào và các lớp

- prepare_ships nhận ba CSV có batch_id và ingest_ts của Dataset, so khớp cấu trúc và dựng manifest/audit nếu thiếu. prepare_weather đọc bốn JSON bằng quy tắc Open-Meteo sẵn có. prepare_notices kiểm tra 100 PDF và JSON văn bản, dùng ngày/số hiệu trong danh mục đã duyệt kể cả bản scan. Tách dữ liệu do người dùng cung cấp khỏi thư mục đích mới. Không OCR hay suy đoán văn bản ngoài danh mục. Thư viện xử lý PDF chạy trên host nếu master thiếu.
- publish nạp batch tàu, publish_context nạp hai nguồn còn lại sau kiểm tra. Từ Bronze có thể dùng trực tiếp ba đường dẫn HDFS.
- Mỗi CSV qua read_bronze_csv và normalize_table. union_activities kiểm tra ba loại và batch. Dùng lại hàm gắn khóa cũ, write_silver dùng đúng bảng đã lưu với quy tắc Delta, audit và Hive hiện có. silver_weather và silver_notices tạo hai bảng riêng.
- Tạo riêng ba bảng Gold lịch tàu và dùng lệnh ghi Delta hiện có ba lần. build_port_context ghép Delta theo phiên bản từ ba đầu ra rồi ghi Gold thứ tư. verify_layers đối soát và tạo một tệp chỉ rõ các phiên bản. Không phụ thuộc snapshot giữa các bước.
- export_consumption đọc kết quả đã kiểm, xuất đủ bốn Gold, hai Silver bổ sung, audit cùng hai tệp metadata vào thư mục mới. Đọc đúng phiên bản dù đã có lượt ghi tiếp theo. Bộ chuẩn phải khớp 115.636 lượt, 12.168 giờ, 48.672 quan sát và 100 thông báo. Dashboard và dự báo dùng đường dẫn riêng qua SHIP_SNAPSHOT.

## Bàn giao

Dùng checkout hiện tại trên nhánh tính năng như đã thống nhất, giữ thay đổi chưa commit. Test ngoại tuyến với nguồn sẵn có và trên cụm thử cô lập nếu Docker sẵn sàng. Hướng dẫn tiếng Việt tách lệnh theo lớp, tên đầu ra, mốc đối soát, cách bắt đầu từ Bronze và xử lý lần chạy lại.
