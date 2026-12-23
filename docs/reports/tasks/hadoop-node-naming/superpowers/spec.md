# Đồng bộ tên ba node Hadoop

Mỗi node dùng cùng một tên cho container, hostname và tên mà Hadoop phân giải trên mạng `hadoop-multi`.

| Vai trò | Tên node | Đối số khởi động |
| --- | --- | --- |
| Master | `dinhkhuong-master` | `master` |
| Slave 1 | `xuanthanh-slave1` | `worker` |
| Slave 2 | `tanphat-slave2` | `worker` |

Tạo bộ Docker tại `infra/hadoop/` theo phần chạy cluster của bộ `hadoop-docker` do người dùng cung cấp. Docker Compose định nghĩa ba service trùng tên node, cho phép chọn đúng một service trên mỗi máy và dùng chung mạng overlay `hadoop-multi`. Mỗi container dùng một volume dữ liệu riêng. Tệp gốc của giảng viên là bản tham chiếu.

Đồng bộ `fs.defaultFS`, địa chỉ ResourceManager và JobHistory, địa chỉ chờ NameNode trong `entrypoint.sh`, danh sách `workers`, cùng các lệnh vận hành. Duy trì HDFS replication `2`, cấu hình YARN và điều kiện chỉ format NameNode khi khởi tạo volume mới.

Tiêu chí chấp nhận gồm image có thể build từ thư mục riêng, ba cấu hình Compose render đúng vai trò và volume, XML hợp lệ, ba tên nhất quán và script chạy được trên Linux. Kiểm tra thử trên một Docker Engine bằng mạng riêng và bài WordCount nếu Docker Engine cùng nguồn tải Hadoop hoạt động. Triển khai qua ba máy được kiểm chứng khi cả hai slave kết nối với master.
