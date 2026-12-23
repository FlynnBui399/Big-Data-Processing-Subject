# Kế hoạch đồng bộ tên ba node Hadoop

> Thực thi theo `superpowers:executing-plans` hoặc `superpowers:subagent-driven-development` sau khi chủ dự án duyệt kế hoạch và chọn cách thực thi.

**Mục tiêu** Tạo bộ Docker Hadoop trong project, đồng bộ hostname trên ba máy với tên người dùng đã xác nhận.

**Kiến trúc** Mỗi máy chạy một container trên mạng `hadoop-multi`. Hadoop sử dụng DNS của mạng Docker và mount cấu hình theo mẫu cluster của giảng viên.

**Công nghệ** Docker, Bash, Hadoop 3.4.3, HDFS và YARN.

**Đặc tả** [spec.md](spec.md)

## Phạm vi và điểm kiểm tra

- `infra/hadoop/Dockerfile`, `compose.yml`, `entrypoint.sh`, `test.sh` và `config/{common,cluster}/` tạo thành bộ chạy cluster. Báo cáo ghi các lệnh build, chạy và kiểm tra dựa trên cùng ba hostname.
- Kiểm tra địa chỉ HDFS `hdfs://dinhkhuong-master:9000`, địa chỉ ResourceManager và JobHistory giữ nguyên cổng, timeout của worker dùng master mới, cùng danh sách hai slave theo đúng thứ tự.
- Kiểm tra cấu trúc XML, cú pháp Bash, việc dùng volume riêng, HDFS replication `2` và logic format lần đầu. Kiểm tra Docker Compose render đúng từng node, giữ tên mạng ngoài `hadoop-multi` và chỉ kích hoạt service được chọn.

## Các bước

- [x] Chạy kiểm tra hợp đồng tên trên mẫu của giảng viên để ghi nhận các tham chiếu không khớp.
- [x] Chạy kiểm tra Compose với tên ba node của nhóm để xác nhận project chưa cung cấp các service đó.
- [x] Thêm Dockerfile, Compose và cấu hình cluster tại `infra/hadoop/` theo mẫu của giảng viên. Giữ thông số Hadoop và topology đã thống nhất.
- [x] Chạy lại kiểm tra Compose, hostname/XML, Bash và kiểm thử Ingestion. Build image, chạy thử HDFS/YARN, WordCount và `fsck` trên mạng Docker thử nghiệm.
- [x] Rà soát độc lập cấu hình, kiểm tra trạng thái ba máy và xác định phạm vi đã kiểm chứng.
- [x] Hoàn thiện báo cáo, bằng chứng, hash và kiểm tra cấu trúc bundle cùng liên kết.
