# Hồ sơ lập kế hoạch

Ngày lập ban đầu 23/12/2026, múi giờ Việt Nam. Cập nhật bổ sung chi tiết trong tối 23/12/2026 theo yêu cầu chốt **hạn nộp cứng Chủ Nhật 27/12/2026** và triển khai kế hoạch hành động chi tiết từng ngày, từng buổi cho cả 3 thành viên.

## Nguồn và trạng thái đã kiểm tra trực tiếp

| Nguồn đối chiếu | Ghi chú kiểm tra |
| --- | --- |
| `Proposal_BigData.docx` (mục 1–7, SHA-256 `2B780DB7...2DF85CE7`) | Đọc đủ 5 trang: mục tiêu 85% Big Data / 15% BI & AI, bảng 1 (`115.546`), sơ đồ 5 lớp, mục lục dự kiến 5 chương. |
| `23110035_23110060_23110052_Final_Report.docx` (SHA-256 `FC4F549B...E84B71D7`) | Đọc đủ 21 trang: xác nhận cấu trúc mục lục chi tiết từ `1.1.1` đến `5.2.2`, Kết luận, Tài liệu tham khảo, Phụ lục và bảng phân công dự kiến 3 thành viên. |
| Hướng dẫn cuối kỳ HKI 2026–2027 của giảng viên (SHA-256 `7F2DB30B...B6AB359B`) | Đọc đủ 4 trang: yêu cầu nộp đủ Word (.docx có Bảng phân công & TLTK), tập dữ liệu demo, Project và 100% thành viên tham gia demo. |
| Git & hạ tầng Hadoop (`infra/hadoop/`) | HEAD `feature/hadoop-docker` ở `ea42d1a`. Kiểm tra trực tiếp `yarn-site.xml` xác nhận mỗi NodeManager cấp `4096 MB RAM` và `2 vCores` (`min=512MB, max=4096MB`), `dfs.replication = 2`, `fs.defaultFS = hdfs://dinhkhuong-master:9000`. |
| Bộ dữ liệu `Dataset/` & `_manifest.json` (`20261222T212424_4fff9eb8`) | Khảo sát trực tiếp toàn bộ `115.636` dòng của 3 CSV (`8.435.846 + 8.339.702 + 5.031.809 = 21.807.357 bytes` ≈ `20,80 MB`, 507 ngày, 17 tháng `2025-08` → `2026-12`). |

### Số liệu khảo sát thực tế phát hiện thêm từ 3 CSV (đã đưa vào hợp đồng Silver/Gold)

- `Tên tàu`: `51.456` dòng có tiền tố `* ` (`20.436` đến, `20.845` rời, `10.175` di chuyển).
- `Hô hiệu`: `35.828` dòng trống + `48` dòng chứa chuỗi giả (`KHONG`, v.v.) cần quy về `NULL`.
- `DWT` / `Chiều dài` / `Mớn nước`: `0` dòng sai định dạng số; số ô trống lần lượt là `188` / `6` / `84`.
- `Thời gian rời VT` (`tau_den.csv`): `7.256` dòng trống, `0` dòng sai định dạng `HH:MM`.
- `Loại hàng hóa`: `0` dòng có đơn vị chữ sau số ở cuối chuỗi, nhưng tồn tại tên hàng chứa số ở giữa (`XANG MOGAS 95 6884`, `XANG MOGAS 92 14550`), đòi hỏi regex tách số ở cuối chuỗi.
- `Tuyến luồng`: đúng `13` giá trị phân biệt gồm 12 tuyến có tên (một số không dấu như `SONG DINH`, `LUONG BEN DAM`, `LUONG CON SON`, `KHU NEO VUNG TAU`) và `14.644` dòng rỗng; tuyến lớn nhất là `VŨNG TÀU - THỊ VẢI` (`28.702` lượt).
- Ngày điều chỉnh mẫu `2026-12-20`: có `88` tàu đến, `65` tàu rời, `53` di chuyển (`206` dòng).
- Lịch thực tế tháng 12/2026 đã kiểm chứng bằng Python `datetime.date`: `23/12` (Thứ Tư), `24/12` (Thứ Năm), `25/12` (Thứ Sáu), `26/12` (Thứ Bảy), `27/12` (Chủ Nhật — Deadline).

## Quy trình và quyết định cập nhật kế hoạch hạn 27/12/2026

- Áp dụng `using-superpowers`, `writing-plans` và `verification-before-completion`.
- Nén tiến độ đề xuất ban đầu (7 ngày tương đối) thành **lịch tác chiến 5 ngày cố định (tối 23/12 → 27/12/2026)** với mục tiêu **Hard Code Freeze lúc 11:00 Thứ Bảy 26/12** và **nộp bài trước 18:00 Chủ Nhật 27/12** (giữ vùng đệm tối 27/12).
- Bổ sung hợp đồng kỹ thuật chi tiết trong [plan.md](../superpowers/plan.md): cấu hình bộ nhớ Spark on YARN vừa khít ngân sách `4096 MB / 2 vCores` mỗi Slave, lược đồ 30 cột Silver, bảng ánh xạ 13 tuyến luồng, quy tắc `event_key` bảo toàn 170 dòng thiếu hô hiệu và cập nhật đúng STT 72 & STT 27 ngày `2026-12-20`, lược đồ 3 bảng Gold (12.168 mốc giờ kín + 6 biến lag/rolling không rò rỉ tương lai), chia tập Train/Val/Test cố định cho GRU, bảng phân công 1-1 toàn bộ mục lục Word và 4 phương án dự phòng rủi ro.
- Tách tài liệu hành động hàng ngày [daily-plan.md](../daily-plan.md) chia theo từng ngày, từng buổi (Sáng/Chiều/Tối), từng thành viên (Khương/Phát/Thanh) kèm lệnh thực thi, cổng đồng bộ cuối ngày (Gate D1–D4), kịch bản Demo 15 phút và 8 câu hỏi phản biện dự kiến.
- Bổ sung quy ước chạy **Dual-Mode Docker Compose** (`-p lakehouse-local` + `HADOOP_NETWORK=hadoop-local` cho dev tự chủ 3 node trên 1 máy; `-p lakehouse-cluster` + `HADOOP_NETWORK=hadoop-multi` cho 3 phiên ghép 3 máy vật lý qua Tailscale/Swarm) đồng bộ giữa [infra/hadoop/README.md](../../../../../infra/hadoop/README.md), [plan.md](../superpowers/plan.md), [daily-plan.md](../daily-plan.md) và [README.md](../README.md) nhằm tránh xung đột `clusterID` và không phải chạy 3 máy online liên tục trong lúc dev.
- Cập nhật lại danh sách kiểm tra liên kết cục bộ và tệp băm [sha256.txt](sha256.txt) (chuẩn hóa LF) cho toàn bộ 5 tệp Markdown trong bundle.
