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

## 2. Chạy một service trên mỗi máy (Chế độ cụm 3 máy `lakehouse-cluster`)

Chép cùng thư mục project đến ba máy. Mở terminal tại thư mục gốc project. Dùng tên project `-p lakehouse-cluster` và mạng `HADOOP_NETWORK=hadoop-multi` để tách hẳn bộ volume của cụm 3 máy thật khỏi bộ volume dev 1 máy (tránh lỗi `Incompatible clusterIDs`). Chạy lệnh của **Đình Khương trước**, sau đó hai người còn lại chạy lệnh tương ứng trên máy của mình.

```bash
# Máy Đình Khương
sudo HADOOP_NETWORK=hadoop-multi docker compose -p lakehouse-cluster \
  -f infra/hadoop/compose.yml up -d --build dinhkhuong-master

# Máy Xuân Thanh
sudo HADOOP_NETWORK=hadoop-multi docker compose -p lakehouse-cluster \
  -f infra/hadoop/compose.yml up -d --build xuanthanh-slave1

# Máy Tấn Phát
sudo HADOOP_NETWORK=hadoop-multi docker compose -p lakehouse-cluster \
  -f infra/hadoop/compose.yml up -d --build tanphat-slave2
```

Lần build đầu tải Hadoop và Java. Mỗi máy lưu dữ liệu trong volume riêng của project `lakehouse-cluster` (`lakehouse-cluster_master-data`, `lakehouse-cluster_slave1-data`, `lakehouse-cluster_slave2-data`).

- Để dừng tạm và giữ nguyên cụm 3 máy cho lần bật lại nhanh:
  `sudo HADOOP_NETWORK=hadoop-multi docker compose -p lakehouse-cluster -f infra/hadoop/compose.yml stop <tên-node>`
- Nếu cần chuyển máy về **chế độ dev 1 máy (`lakehouse-local`)**, dùng `down` (**tuyệt đối không thêm `-v`**) để gỡ container nhằm nhả tên `dinhkhuong-master`/`xuanthanh-slave1`/`tanphat-slave2` nhưng **vẫn giữ nguyên 100% volume dữ liệu cụm 3 máy**:
  `sudo HADOOP_NETWORK=hadoop-multi docker compose -p lakehouse-cluster -f infra/hadoop/compose.yml --profile master --profile slave1 --profile slave2 down`

Ba giao diện quản trị trên master có cổng loopback `9870` (HDFS), `8088` (YARN) và `19888` (JobHistory).

## 3. Tự chạy cả 3 node trên 1 máy khi phát triển (Chế độ `lakehouse-local`)

Trong lúc dev Spark, Delta Lake, Hive Metastore hoặc kiểm thử pipeline mà chưa cần ghép 3 máy vật lý qua Tailscale, mỗi thành viên có thể chạy đủ 1 Master + 2 Slave ngay trên 1 máy (nên chạy trong chính Ubuntu có Docker Engine để dùng chung image đã build). Không cần tạo 3 máy ảo Ubuntu lồng nhau.

```bash
# 1. Tạo mạng bridge cục bộ (chỉ cần làm 1 lần)
sudo docker network create hadoop-local

# 2. Bật đủ cả 3 node trên cùng 1 máy với project -p lakehouse-local (volume riêng)
sudo HADOOP_NETWORK=hadoop-local docker compose -p lakehouse-local \
  -f infra/hadoop/compose.yml \
  --profile master --profile slave1 --profile slave2 \
  up -d --build
```

Khi kết thúc phiên dev 1 máy (hoặc trước khi bật cụm 3 máy `lakehouse-cluster`), tắt và nhả tên container nhưng giữ nguyên volume dev:

```bash
sudo HADOOP_NETWORK=hadoop-local docker compose -p lakehouse-local \
  -f infra/hadoop/compose.yml \
  --profile master --profile slave1 --profile slave2 down
```

- **Quy tắc chuyển đổi an toàn:** Không bao giờ dùng chung `-p` giữa 1 máy và 3 máy; không bao giờ chạy `down -v` trừ khi chủ đích xóa trắng toàn bộ HDFS của chế độ đó.
- **Lưu ý RAM trên 1 máy:** Hiện `yarn-site.xml` cấp `4096 MB` mỗi NodeManager. Máy ≥ 16 GB RAM (cấp Docker/Ubuntu ≥ 8–10 GB) chạy trực tiếp không cần chỉnh; máy 8 GB RAM giữ nguyên `yarn-site.xml` và chỉ hạ tham số lúc `spark-submit` (`--driver-memory 1024m --executor-memory 1024m --conf spark.executor.memoryOverhead=384m`).

## 4. Kiểm tra từ máy master

```bash
sudo docker exec -u hadoopdinhkhuong dinhkhuong-master hdfs dfsadmin -report
sudo docker exec -u hadoopdinhkhuong dinhkhuong-master yarn node -list
sudo docker exec -u hadoopdinhkhuong dinhkhuong-master test.sh
```

Kiểm tra `Live datanodes (2)` và hai NodeManager `RUNNING` để xác nhận các daemon đã đăng ký. Bài WordCount phải cho `Hadoop 1`, `Hello 2`, `World 1`. Mỗi lượt demo ghi vào một thư mục HDFS riêng.

Batch Ingestion có thể nạp Bronze từ một client cùng mạng Hadoop. Client cần phân giải được cả NameNode `dinhkhuong-master:9000` và hai DataNode. Spark on YARN, Delta Lake và Hive Metastore được triển khai ở các bước sau.
