# Cụm Hadoop của nhóm

Bộ Docker này kế thừa mô hình Hadoop 3.4.3 và Java 11 trong phần cluster của tài liệu *Cấu hình Hadoop trên Docker* của cô Minh Châu. Ba service sử dụng trực tiếp tên node của nhóm. HDFS giữ hai bản sao cho mỗi block, trên hai DataNode.

| Máy | Service và hostname | Thành phần Hadoop |
| --- | --- | --- |
| Đình Khương | `dinhkhuong-master` | NameNode, SecondaryNameNode, ResourceManager, JobHistoryServer |
| Xuân Thanh | `xuanthanh-slave1` | DataNode, NodeManager |
| Tấn Phát | `tanphat-slave2` | DataNode, NodeManager |

## 1. Nối ba máy

Sử dụng Docker Engine và Compose trên Ubuntu x64 của từng máy. Có thể dùng Ubuntu trong máy ảo. Nếu nhóm dùng Tailscale, cài Tailscale trong chính môi trường Ubuntu đang chạy Docker Engine, đưa cả ba vào cùng tailnet rồi kiểm tra `tailscale ping` giữa các máy.

Tại Ubuntu của Đình Khương, tạo Swarm và mạng dùng chung. Nếu dùng LAN, đặt `MASTER_IP` bằng IPv4 của Ubuntu mà hai slave truy cập được.

```bash
MASTER_IP=$(tailscale ip -4)
sudo docker swarm init --advertise-addr "$MASTER_IP" --listen-addr "$MASTER_IP:2377"
sudo docker network create --driver overlay --attachable \
  --opt com.docker.network.driver.mtu=1200 hadoop-multi
```

Trên mỗi slave, chạy lệnh `docker swarm join` in từ master với token worker. Dùng IP của Ubuntu slave làm địa chỉ được quảng bá. Chỉ chia sẻ token cho hai thành viên tham gia.

```bash
SLAVE_IP=$(tailscale ip -4)
sudo docker swarm join --advertise-addr "$SLAVE_IP" \
  --token '<TOKEN_WORKER>' '<IP_UBUNTU_MASTER>:2377'
```

Master chạy `sudo docker node ls` để xác nhận ba máy ở trạng thái `Ready`. Cho phép TCP `2377` đến master và TCP/UDP `7946`, UDP `4789` giữa ba máy trong mạng riêng. [Docker overlay](https://docs.docker.com/engine/network/drivers/overlay/)

## 2. Chạy một service trên mỗi máy

Chép cùng thư mục project đến ba máy. Mở terminal tại thư mục gốc project. Chạy lệnh của **Đình Khương trước**, sau đó hai người còn lại chạy lệnh tương ứng trên máy của mình.

```bash
# Máy Đình Khương
sudo docker compose -f infra/hadoop/compose.yml up -d --build dinhkhuong-master

# Máy Xuân Thanh
sudo docker compose -f infra/hadoop/compose.yml up -d --build xuanthanh-slave1

# Máy Tấn Phát
sudo docker compose -f infra/hadoop/compose.yml up -d --build tanphat-slave2
```

Lần build đầu tải Hadoop và Java. Mỗi máy lưu dữ liệu trong volume của service mình chạy. Từ thư mục gốc, `sudo docker compose -f infra/hadoop/compose.yml stop <tên-node>` dừng service và giữ volume. Khi khởi động lần sau, dùng lại cùng thư mục project và volume. Ba giao diện quản trị trên master có cổng loopback `9870` (HDFS), `8088` (YARN) và `19888` (JobHistory).

## 3. Kiểm tra từ máy master

```bash
sudo docker exec -u hadoopminhchau dinhkhuong-master hdfs dfsadmin -report
sudo docker exec -u hadoopminhchau dinhkhuong-master yarn node -list
sudo docker exec -u hadoopminhchau dinhkhuong-master test.sh
```

Kiểm tra `Live datanodes (2)` và hai NodeManager `RUNNING` để xác nhận các daemon đã đăng ký. Bài WordCount phải cho `Hadoop 1`, `Hello 2`, `World 1`. Mỗi lượt demo ghi vào một thư mục HDFS riêng.

Batch Ingestion có thể nạp Bronze từ một client cùng mạng Hadoop. Client cần phân giải được cả NameNode `dinhkhuong-master:9000` và hai DataNode. Spark on YARN, Delta Lake và Hive Metastore được triển khai ở các bước sau.
