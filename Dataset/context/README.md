# Hai nguồn bổ sung cho dự án lịch tàu

Khung đối chiếu từ 00:00 ngày 01/08/2025 đến 23:00 ngày 20/12/2026 theo giờ Việt Nam (UTC+7), gồm 507 ngày. Dữ liệu lịch tàu vẫn ở dự án gốc. Gói này chỉ chứa thời tiết và thông báo hàng hải.

## Thời tiết theo giờ

Nguồn [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api), mô hình ECMWF IFS, chọn ô lưới gần nhất. Ghi công Open-Meteo và ECMWF khi sử dụng dữ liệu thời tiết theo [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). CSV và Parquet được chuyển từ JSON gốc, thêm mã địa điểm và chuẩn hóa cột thời gian.

- Bốn tệp JSON trong weather/ lưu nguyên phản hồi cho Vũng Tàu, Nhà Bè, Cái Mép và cửa Soài Rạp. Đây là bốn điểm tham chiếu chọn để khảo sát. Dữ liệu mô hình đại diện cho ô lưới, có thể khác điều kiện tại từng tàu hay trạm đo.
- weather/locations.csv lưu tọa độ yêu cầu, tọa độ mà API trả về, đường dẫn truy vấn và SHA-256. weather/_manifest.json ghi đơn vị và quy mô.
- weather/weather_hourly.parquet và weather/weather_hourly.csv chứa cùng 48.672 dòng. Chỉ đọc một bản. Khóa duy nhất là (location_id, hour_vn). Trường hour_vn lưu giờ địa phương, không kèm độ lệch múi giờ.
- Mỗi điểm có đủ 12.168 giờ, khớp toàn bộ mốc giờ của series_id = ALL trong gold_hourly_features sau khi đổi hour_ts sang giờ Việt Nam. Tám trường gồm nhiệt độ (°C), độ ẩm tương đối (%), lượng mưa trong giờ vừa qua (mm), áp suất quy về mực biển (hPa), độ phủ mây (%), tốc độ gió (km/h), hướng gió (độ) và gió giật (km/h).
- Để ghép theo tuyến, cần xác định điểm đại diện trước. Ghép chỉ theo giờ sẽ nhân mỗi bản ghi lên bốn lần. Khi dự báo bằng GRU, chỉ dùng thông tin đã có tại thời điểm dự báo. Tránh lấy thời tiết lịch sử của giờ cần dự báo làm đầu vào.

## Thông báo hàng hải

100 văn bản do Cảng vụ Hàng hải Thành phố Hồ Chí Minh ban hành, tổng cộng 258 trang. Có 88 bản từ [Cảng vụ Hàng hải TP.HCM](https://cangvuhanghaitphcm.gov.vn/index.aspx?page=news&cat=30) và 12 bản từ [Xí nghiệp Khảo sát hàng hải miền Nam](https://mhe-south.vn/thong-bao-hang-hai). Đã loại bản đăng lặp, bình đồ đính kèm riêng và công văn ngoài phạm vi.

- maritime_notices/PDF/ chứa các tệp gốc đã đổi tên theo ngày ban hành và ký hiệu. Đường dẫn local_path trong manifest.csv tính từ thư mục maritime_notices/. Có thể dùng _manifest.json để đọc danh sách và số lượng theo tháng.
- Mỗi dòng manifest.csv là một văn bản. issued_date và document_id dựa trên trang đầu PDF. source_title là tiêu đề trên website và có thể khác văn bản. Xem cột notes khi có chênh lệch, ví dụ số 1533 và 2947. source_page dẫn đến trang đăng hoặc danh mục, pdf_url dẫn trực tiếp tới tệp. Dùng SHA-256 để kiểm tra tính toàn vẹn. Chưa xác thực chữ ký số.
- Có 61 bản trích được cụm tiêu đề từ trang đầu (title_readable). 39 bản còn lại cần xem trang hoặc OCR (review_or_ocr). Ngay cả khi có lớp chữ, số và ngày viết tay vẫn có thể bị bỏ sót.
- Các ngày ban hành trải từ 13/08/2025 tới 18/12/2026, có mặt trong cả 17 tháng. Đây là tập văn bản thu thập được, chưa xác nhận đầy đủ mọi thông báo. Ngày không có bản ghi vẫn có thể có hạn chế lưu thông.
- Phải đọc nội dung để xác định luồng, khu vực, loại tác động và từng khoảng hiệu lực trước khi ghép lịch tàu. Ví dụ, [số 2947](https://cangvuhanghaitphcm.gov.vn/index.aspx?page=detail&id=8792) ban hành ngày 19/11/2026 có hai đợt hạn chế riêng vào ngày 19 và 21/11/2026. Một số văn bản đề cập khu vực Côn Đảo hoặc thông số bến riêng, cần lọc theo tuyến phân tích.

## Kiểm tra

Đối chiếu với 20 PDF mẫu đã xác minh trước đó cho kết quả trùng cả số hiệu, ngày và SHA-256. Tệp SHA256SUMS.txt chứa mã băm của từng tệp dữ liệu và tài liệu trong gói. CSV dùng UTF-8 có BOM. Chưa nạp dữ liệu vào HDFS hay sửa các bảng Silver, Gold.
