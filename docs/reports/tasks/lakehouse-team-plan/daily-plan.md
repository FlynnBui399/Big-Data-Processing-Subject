# Kế hoạch chi tiết từng ngày cho 3 thành viên (23/12 → 27/12/2026)

**Hạn nộp cứng:** Chủ Nhật, **27/12/2026** (mục tiêu hoàn tất và nộp trước **18:00**, chừa khung 18:00–23:59 làm vùng đệm xử lý phát sinh).  
**Tài liệu gốc đi kèm:** [Đặc tả & tiêu chí A–H](superpowers/spec.md) · [Kế hoạch tổng thể & Hợp đồng kỹ thuật](superpowers/plan.md)

**Nhân sự & định danh node:**
- **Trần Đình Khương (23110035)** · Master: `dinhkhuong-master` · Nhánh Git: `feature/cluster-bronze`
- **Bùi Trần Tấn Phát (23110052)** · Slave 2: `tanphat-slave2` · Nhánh Git: `feature/silver-delta`
- **Trần Huỳnh Xuân Thanh (23110060)** · Slave 1: `xuanthanh-slave1` · Nhánh Git: `feature/gold-serving`

> **Quy tắc lưu bằng chứng chung cho cả 3 người:** Mọi ảnh chụp màn hình (`*.png`), log terminal (`*.txt`/`*.log`), bảng kết quả (`*.csv`/`*.json`) dùng cho Báo cáo Word được đặt thống nhất theo quy ước `docs/reports/evidence/<người>/<mục_word>_<tên>.png` (ví dụ `docs/reports/evidence/khuong/3_3_2_hdfs_ui_9870.png`, `docs/reports/evidence/phat/4_4_2_merge_20261220.txt`, `docs/reports/evidence/thanh/5_1_1_heatmap.png`) để tối 26/12 Thanh gộp Word cực nhanh, không phải tìm ảnh rải rác trên Messenger/Zalo.

> **Quy tắc chạy hai chế độ cụm (Dual-Mode — Đọc kỹ trước khi chạy Docker):**
> - **Khi dev/test tự chủ trên 1 máy (`lakehouse-local`):** Không cần nối 3 máy Tailscale và không cần tạo 3 VM Ubuntu. Chạy cả 3 container trên 1 Ubuntu bằng mạng bridge `hadoop-local` và project `-p lakehouse-local`:
>   `sudo HADOOP_NETWORK=hadoop-local docker compose -p lakehouse-local -f infra/hadoop/compose.yml --profile master --profile slave1 --profile slave2 up -d --build`
> - **Khi ghép 3 máy thật qua Tailscale (`lakehouse-cluster`):** Tắt bản local bằng `down` (**KHÔNG `-v`** để giữ volume local), rồi chạy đúng 1 service/máy bằng mạng overlay `hadoop-multi` và project `-p lakehouse-cluster`. Tách `-p` bảo đảm 2 bộ volume không bao giờ đụng `clusterID`. Xem chi tiết tại [infra/hadoop/README.md](../../../../infra/hadoop/README.md).
> - **Lịch chỉ cần cả 3 máy online ghép Tailscale đúng 3 phiên:** (1) Tối 23/12 hoặc sáng 24/12 (~45 phút test thông mạng Swarm + chụp ảnh 3 máy), (2) Ngày 25/12 (chạy thật toàn trình Bronze → Silver → Gold → Benchmark trên 3 máy vật lý rồi giữ volume), (3) Chiều 27/12 (tổng duyệt Demo). Toàn bộ thời gian còn lại cả 3 người dev tự chủ 100%!

---

## NGÀY 1 — TỐI THỨ TƯ 23/12/2026 (19:00 – 23:00)

**Mục tiêu ngày 1:** Khởi động nhịp làm việc song song; chốt cứng toàn bộ hợp đồng kỹ thuật (Schema Silver, 13 tuyến luồng, 3 bảng Gold, tài nguyên Spark/YARN); tạo fixture để Phát & Thanh code độc lập; nối mạng 3 Ubuntu Docker Swarm và chạy thử cụm Hadoop 3 máy.

### 19:00 – 19:45 · Họp chung cả 3 người (45 phút — BẮT BUỘC)

- [ ] Cả 3 người kéo code mới nhất từ nhánh `feature/hadoop-docker` (commit `ea42d1a`) và kiểm tra chạy thử offline trên máy mình:
  ```bash
  git fetch origin
  git checkout feature/hadoop-docker
  git pull origin feature/hadoop-docker
  python3 -m unittest discover -s ingestion/tests -b -v
  ```
- [ ] Tạo 3 nhánh làm việc và 1 nhánh tích hợp:
  - Khương: `git checkout -b feature/cluster-bronze`
  - Phát: `git checkout -b feature/silver-delta`
  - Thanh: `git checkout -b feature/gold-serving`
  - Khương tạo sẵn nhánh chung `feature/lakehouse-integration` từ `ea42d1a` và push lên GitHub.
- [ ] Đọc lướt và ký chốt **Mục 2 trong [plan.md](superpowers/plan.md)**: 30 cột Silver, quy tắc `event_key`, 13 `route_id`, bảng `ingestion_audit`, 3 bảng Gold, trục `12.168` giờ, mốc chia Train/Val/Test và tên DB `ship_lakehouse`.
- [ ] Kiểm tra kết nối Ubuntu + Tailscale + Docker Engine giữa 3 máy ngay trong cuộc họp:
  ```bash
  # Chạy trên Ubuntu của từng máy (Khương, Thanh, Phát)
  tailscale status
  tailscale ip -4
  docker version
  docker compose version
  ```
  - Thử `tailscale ping <IP_Ubuntu_máy_khác>` theo cả 3 cặp (Master ↔ Slave 1, Master ↔ Slave 2, Slave 1 ↔ Slave 2). Ghi lại 3 IPv4 Ubuntu vào nhóm chat.

### 19:45 – 23:00 · Công việc chi tiết từng thành viên

#### Trần Đình Khương (Tối 23/12 — Bắt đầu LH-01)

- **Đầu vào:** 3 IPv4 Ubuntu trong tailnet (hoặc cùng mạng LAN) và `infra/hadoop/` đã có trong repo.
- **Việc cần làm:**
  - [ ] Mở tường lửa (nếu bật `ufw`) trên Ubuntu Master (và nhắc Thanh, Phát mở giống vậy trên Slave): TCP `2377` (Master), TCP/UDP `7946`, UDP `4789` (cả 3 máy).
  - [ ] Trên Ubuntu Master (`dinhkhuong-master`), khởi tạo Swarm và mạng overlay `hadoop-multi`:
    ```bash
    MASTER_IP=$(tailscale ip -4)
    sudo docker swarm init --advertise-addr "$MASTER_IP" --listen-addr "$MASTER_IP:2377"
    sudo docker network create --driver overlay --attachable \
      --opt com.docker.network.driver.mtu=1200 hadoop-multi
    sudo docker swarm join-token worker
    ```
  - [ ] Gửi lệnh `docker swarm join` cho Thanh và Phát chạy ngay (khoảng 20:15, mỗi bạn mất ~5 phút):
    ```bash
    # Trên Ubuntu của Thanh và Phát
    SLAVE_IP=$(tailscale ip -4)
    sudo docker swarm join --advertise-addr "$SLAVE_IP" \
      --token '<TOKEN_WORKER>' '<MASTER_IP>:2377'
    ```
  - [ ] Xác nhận trên Master bằng `sudo docker node ls` thấy đủ 3 node trạng thái `Ready` (chụp log lưu `docs/reports/evidence/khuong/3_3_0_docker_node_ls.txt`).
  - [ ] Khởi chạy cụm phân tán 3 máy thật bằng project riêng **`-p lakehouse-cluster`** theo thứ tự: Khương chạy `dinhkhuong-master` trước, chờ NameNode mở cổng `9000`, sau đó Thanh chạy `xuanthanh-slave1` và Phát chạy `tanphat-slave2`:
    ```bash
    # Master (Khương)
    sudo HADOOP_NETWORK=hadoop-multi docker compose -p lakehouse-cluster \
      -f infra/hadoop/compose.yml up -d --build dinhkhuong-master
    # Slave 1 (Thanh)
    sudo HADOOP_NETWORK=hadoop-multi docker compose -p lakehouse-cluster \
      -f infra/hadoop/compose.yml up -d --build xuanthanh-slave1
    # Slave 2 (Phát)
    sudo HADOOP_NETWORK=hadoop-multi docker compose -p lakehouse-cluster \
      -f infra/hadoop/compose.yml up -d --build tanphat-slave2
    ```
  - [ ] Chạy kiểm tra thông mạng cụm 3 máy ngay trong tối:
    ```bash
    sudo docker exec -u hadoopdinhkhuong dinhkhuong-master jps
    sudo docker exec -u hadoopdinhkhuong dinhkhuong-master hdfs dfsadmin -report
    sudo docker exec -u hadoopdinhkhuong dinhkhuong-master yarn node -list
    sudo docker exec -u hadoopdinhkhuong dinhkhuong-master test.sh
    ```
  - [ ] Ngay khi đã qua WordCount & chụp đủ ảnh 3 máy (`docker node ls`, `9870`, `8088`, `jps`), cả 3 máy chạy `down` (**không có `-v`**) trên `-p lakehouse-cluster` để giải phóng máy Thanh & Phát (giữ nguyên volume cụm thật cho ngày 25/12), và Khương tạo sẵn mạng `sudo docker network create hadoop-local` để sáng 24/12 dev tự chủ cả 3 node trên 1 máy!
  - [ ] Nếu phát sinh lỗi mạng (DataNode không kết nối được NameNode `9000`, hoặc WordCount timeout), ghi rõ triệu chứng (`docker logs`, `nc -zv dinhkhuong-master 9000` từ container slave) để sáng 24/12 xử lý dứt điểm trước 10:00.
- **Đầu ra & Bàn giao:** Trạng thái `docker node ls` (3 node `Ready`) và kết quả chạy thử 3 container Hadoop trên 3 máy thật (ảnh/log đầu tiên cho mục `3.3`).

#### Bùi Trần Tấn Phát (Tối 23/12 — Khởi động LH-03 & Bàn giao Fixture cho Thanh)

- **Đầu vào:** 3 tệp CSV trong `Dataset/` (`tau_den.csv`, `tau_roi.csv`, `tau_di_chuyen.csv`) và mục 2.3–2.4 của [plan.md](superpowers/plan.md).
- **Việc cần làm:**
  - [ ] Hỗ trợ Khương 10 phút join máy `tanphat-slave2` vào Swarm và build/up container `tanphat-slave2`.
  - [ ] Tạo bộ tài liệu hợp đồng chuẩn trong `governance/schemas/`:
    - `governance/schemas/silver_schema.json`: khai báo đúng 30 cột Silver (tên, kiểu Spark SQL, nullable, mô tả).
    - `governance/schemas/route_mapping.json`: ánh xạ đầy đủ 13 giá trị `Tuyến luồng` (bao gồm `""` → `UNKNOWN`, `SONG DINH` → `SONG_DINH` / `Sông Dinh`, v.v.).
    - `governance/schemas/audit_schema.json`: khai báo schema bảng `ingestion_audit`.
  - [ ] Viết script sinh **fixture Silver chuẩn** (`processing/bronze_to_silver/make_fixtures.py`) xuất ra:
    - `processing/bronze_to_silver/tests/fixtures/bronze_mini/` (3 CSV nhỏ gồm: 2 ngày đầy đủ `2025-11-07` có ca STT 57 vs 58 `SA LAN TU HANH` trùng khóa thiếu hô hiệu, `2026-12-20` bản gốc 206 dòng, 1 ngày có đủ các ca biên: `* ` tên tàu, `Hô hiệu = KHONG`, `XANG MOGAS 95 6884`, `CONTAINER` không số, `NIL`, `DWT` rỗng, `Thời gian rời VT` rỗng, `Tàu lai` 0/1/4 tàu, `Tuyến luồng` rỗng, và 1 cặp dòng giống hệt nguồn trừ STT).
    - `processing/bronze_to_silver/tests/fixtures/silver_sample_for_gold/` (tệp Parquet/JSON tuân thủ 100% 30 cột `silver_schema.json`, phủ đủ 3 `activity_type`, có ít nhất 2 ngày với vài giờ rỗng không có tàu để Thanh test điền 0 ở trục giờ!).
  - [ ] Tạo bộ test TDD ban đầu `processing/bronze_to_silver/tests/test_transforms.py` (kiểm tra parse giờ `Asia/Ho_Chi_Minh`, bỏ `* `, `KHONG` → `NULL`, regex `XANG MOGAS 95 6884`, đếm tàu lai, ánh xạ 13 tuyến, sinh `event_key` bảo toàn STT 57 vs 58, gắn cờ `is_exact_duplicate`).
  - [ ] Commit và push lên `feature/silver-delta` trước **22:45** để Thanh kéo về ngay trong tối/sáng hôm sau.
- **Đầu ra & Bàn giao:** Link commit chứa `governance/schemas/*.json` + `silver_sample_for_gold/` gửi cho Thanh.

#### Trần Huỳnh Xuân Thanh (Tối 23/12 — Khởi động LH-04 & Chuẩn bị môi trường)

- **Đầu vào:** Mục 2.5 trong [plan.md](superpowers/plan.md) và `Dataset/` (để đối chiếu phân bố tuyến/giờ).
- **Việc cần làm:**
  - [ ] Hỗ trợ Khương 10 phút join máy `xuanthanh-slave1` vào Swarm và build/up container `xuanthanh-slave1`.
  - [ ] Tạo môi trường Python local cho phát triển Gold + BI + GRU (`requirements-serving.txt`): `pyspark==3.5.3`, `delta-spark==3.3.0`, `streamlit`, `plotly`, `pandas`, `numpy`, `scikit-learn`, `torch` (bản CPU cho gọn nhẹ, hoặc `tensorflow-cpu`), `pytest`. Kiểm tra `import pyspark, delta, streamlit, torch` chạy không lỗi.
  - [ ] Tạo `governance/catalog/gold_ddl.sql` định nghĩa rõ cấu trúc 3 bảng `ship_lakehouse.gold_traffic_hourly_route`, `ship_lakehouse.gold_ship_details`, `ship_lakehouse.gold_hourly_features` (cột, kiểu, phân vùng, comment).
  - [ ] Tạo khung thư mục và thiết kế module:
    - `processing/silver_to_gold/` (`aggregations.py`, `timeseries.py`, `job.py`, `tests/test_gold.py`)
    - `consumption/serving_client.py` (lớp trừu tượng đọc Gold theo `version`, ánh xạ lớp API của giảng viên)
    - `consumption/dashboard/app.py` (khung 3 khu vực: KPI + Heatmap giờ × thứ, Xếp hạng tuyến theo lượt/DWT, Bảng tra cứu tàu + Tab Dự báo/Cảnh báo)
    - `consumption/forecasting/` (`dataset.py`, `train_gru.py`, `evaluate.py`)
  - [ ] Kéo fixture `silver_sample_for_gold/` từ nhánh Phát (sau 22:45) và chạy thử đọc bằng PySpark local để xác nhận 30 cột khớp 100% schema.
- **Đầu ra & Bàn giao:** `gold_ddl.sql`, khung code Gold/Consumption, môi trường Python local đã sẵn sàng.

### Cổng đồng bộ 23:00 (Gate D1)
- [ ] Phát đã push `governance/schemas/*.json` và fixture Silver; Thanh xác nhận đọc được đúng 30 cột.
- [ ] Khương báo cáo rõ trạng thái cụm 3 máy (đã pass WordCount hay còn lỗi cổng/MTU cụ thể).

---

## NGÀY 2 — THỨ NĂM 24/12/2026 (Sáng 08:00–12:00 · Chiều 13:30–17:30 · Tối 19:30–22:30)

**Mục tiêu ngày 2 (Ngày dev tự chủ trên 1 máy — không cần 3 máy online liên tục):**
- **Khương:** Sáng chốt bằng chứng thông mạng 3 máy (nếu tối 23/12 chưa xong) rồi chuyển sang chế độ **`lakehouse-local`** (tự bật đủ 1 Master + 2 Slave trên máy mình) để hoàn thiện nạp Bronze + batch `2026-12-20` và đóng hoàn toàn **LH-02** (Docker Spark 3.5.3 + Delta 3.3.0 + Hive Metastore bền vững + `spark-submit --master yarn` `SUCCEEDED` gắn mạng `${HADOOP_NETWORK:-hadoop-multi}`).
- **Phát:** Code xong 100% pipeline `bronze_to_silver` + `verify_acid.py` và chạy vượt qua toàn bộ 115.636 dòng + 4 kịch bản ACID ở local (hoặc trên `lakehouse-local` của riêng Phát).
- **Thanh:** Code xong 100% pipeline `silver_to_gold` (đủ 12.168 giờ + 6 biến lag/rolling) + Dashboard Streamlit v1 chạy mượt trên dữ liệu Silver local của Phát.

---

### BUỔI SÁNG 24/12 (08:00 – 12:00)

#### Trần Đình Khương (Sáng 24/12 — Chốt thông mạng 3 máy + Tự chạy 3 node `lakehouse-local` nạp Bronze)

- [ ] **08:00 – 09:30 · Chốt kiểm chứng thông mạng 3 máy vật lý (nếu tối 23/12 chưa hoàn tất):**
  - Nếu tối 23/12 còn vướng mạng overlay, xử lý dứt điểm theo Phương án dự phòng mục 6 của [plan.md](superpowers/plan.md) (kiểm tra `ufw`/MTU 1200 hoặc chuyển sang IPv4 chung mạng LAN/hotspot trước 10:00).
  - Thu thập đầy đủ bằng chứng cụm 3 máy vật lý cho **Mục 3.3** của Word (lưu vào `docs/reports/evidence/khuong/`):
    - `sudo docker node ls` (3 node `Ready`)
    - `jps` trên cả 3 container (Master: `NameNode`, `SecondaryNameNode`, `ResourceManager`, `JobHistoryServer`; Slave 1 & Slave 2: `DataNode`, `NodeManager`)
    - `hdfs dfsadmin -report` (hiển thị rõ `Live datanodes (2)` là `xuanthanh-slave1` và `tanphat-slave2`)
    - `yarn node -list` (hiển thị `Total Nodes: 2`, trạng thái `RUNNING`)
    - Chạy `test.sh` (WordCount qua YARN → `Hadoop 1`, `Hello 2`, `World 1`), lưu `application_...` và `hdfs fsck` báo `HEALTHY`.
    - Chụp màn hình 3 Web UI trên Master: `http://127.0.0.1:9870` (tab Overview & Datanodes), `http://127.0.0.1:8088` (tab Nodes & Applications), `http://127.0.0.1:19888` (JobHistory).
  - Sau khi xong, cho 3 máy `down` (không `-v`) khỏi `lakehouse-cluster` để Thanh & Phát làm việc độc lập.
- [ ] **09:30 – 11:00 · Bật cụm 3 node trên 1 máy (`lakehouse-local`) & Test nạp Bronze batch `20261222T212424_4fff9eb8`:**
  - Trên máy Ubuntu của Khương, chạy đủ 3 container trên mạng `hadoop-local`:
    ```bash
    sudo docker network inspect hadoop-local >/dev/null 2>&1 || sudo docker network create hadoop-local
    sudo HADOOP_NETWORK=hadoop-local docker compose -p lakehouse-local \
      -f infra/hadoop/compose.yml \
      --profile master --profile slave1 --profile slave2 up -d
    ```
  - Cài Python 3 + `requirements.txt` trên 1 client container cùng mạng `${HADOOP_NETWORK:-hadoop-multi}` hoặc mount thư mục repo vào `dinhkhuong-master` (vì container `dinhkhuong-master` đã có sẵn `hdfs` CLI và `core-site.xml` trỏ `hdfs://dinhkhuong-master:9000`!).
  - Chạy lệnh nạp batch chuẩn trên `lakehouse-local` (để kiểm chứng kịch bản nạp 100% trơn tru trước khi chạy trên 3 máy thật ngày 25/12):
    ```bash
    python3 -m ingestion --resume 20261222T212424_4fff9eb8 --hdfs
    ```
  - Kiểm tra và lưu log kiểm thử:
    ```bash
    hdfs dfs -ls -h /lakehouse/bronze/ship_schedule/20261222T212424_4fff9eb8/
    hdfs dfs -du -s -h /lakehouse/bronze/ship_schedule/20261222T212424_4fff9eb8/
    hdfs fsck /lakehouse/bronze/ship_schedule/20261222T212424_4fff9eb8/ -files -blocks -locations
    ```
    - Xác nhận đủ 5 tệp (`tau_den.csv`, `tau_roi.csv`, `tau_di_chuyen.csv`, `_manifest.json`, `_audit.jsonl`), dung lượng logic ~`20,80 MB` (replicated `×2` ~`41,60 MB`), `Status: HEALTHY`, `Average block replication: 2.0`, `Missing blocks: 0`.
- [ ] **11:00 – 12:00 · Kiểm chứng nạp lại Bronze & Thu thập batch điều chỉnh `2026-12-20`:**
  - Chạy lại đúng lệnh `python3 -m ingestion --resume 20261222T212424_4fff9eb8 --hdfs` → xác nhận in thông báo *"Đã kiểm tra lại đợt hiện có trên HDFS..."*, danh sách tệp & SHA-256 không đổi (minh chứng append-only & idempotent ở Bronze).
  - Thu nhận lịch ngày `2026-12-20` thành một đợt mới riêng và nạp thử lên HDFS `lakehouse-local`:
    ```bash
    python3 -m ingestion --start 2026-12-20 --hdfs
    ```
    - Ghi lại mã đợt điều chỉnh `<ADJUST_BATCH_ID>` (ví dụ `20261224T111500_xxxxxxxx`), xác nhận có 206 dòng (`88 / 65 / 53`) và so nhanh khác biệt với batch chuẩn ở `tau_den` STT 72 & `tau_di_chuyen` STT 27.
    - Nén/chia sẻ thư mục `ingestion/staging/<ADJUST_BATCH_ID>/` cho Phát để ghim cố định cho demo `MERGE INTO` lặp lại được cả ở local lẫn trên cụm 3 máy ngày 25/12!
- **Cột mốc 12:00:** Đã có bằng chứng thông mạng 3 máy + kịch bản Bronze & mã `<ADJUST_BATCH_ID>` đã kiểm chứng xong! Gửi mã & thư mục `<ADJUST_BATCH_ID>` cho Phát.

#### Bùi Trần Tấn Phát (Sáng 24/12 — Code `transforms.py` & Unit Test)

- [ ] **08:00 – 10:30 · Implement `processing/bronze_to_silver/transforms.py`:**
  - Hàm `read_bronze_csv(spark, batch_dir)` đọc 3 CSV bằng tùy chọn chuẩn PySpark:
    `header=True`, `encoding="UTF-8"`, `multiLine=False`, `quote='"'`, `escape='"'`, kèm xử lý BOM trên tên cột đầu (`\ufeffNgày lịch` → `Ngày lịch`)!
  - Hàm `normalize_table(df, activity_type, route_mapping_df)`:
    - Ghép `Ngày lịch` + cột giờ tương ứng (`Dự kiến đến VT` / `Dự kiến rời SG` / `Giờ dời`) → `event_ts` (`TIMESTAMP`, `Asia/Ho_Chi_Minh`) và `year_month = date_format(schedule_date, 'yyyy-MM')`.
    - Xử lý `leave_vt_ts` cho `ARRIVAL` (rỗng → `NULL`).
    - Xử lý `Tên tàu`: `is_marked_star = startswith(trim(col), '*')`, `vessel_name = upper(trim(regexp_replace(col, r'^\*+\s*', '')))`, giữ `vessel_name_raw`.
    - Xử lý `Hô hiệu`: chuẩn hóa rỗng và `{KHONG, KHÔNG, NIL, NONE, N/A, -}` → `NULL`.
    - Cast `DWT`, `Chiều dài`, `Mớn nước` sang `DOUBLE` (rỗng → `NULL`).
    - Tách `Loại hàng hóa` bằng regex cuối chuỗi `^(.*?)\s+(\d+(?:[.,]\d+)?)$`: kiểm tra chắc chắn `XANG MOGAS 95 6884` tách thành `('XANG MOGAS 95', 6884.0)`, `NIL` → `(NULL, NULL)`, `CONTAINER` → `('CONTAINER', NULL)`.
    - Tách `Tàu lai` bằng `,`, loại chuỗi rỗng, trim → `tug_boats` (`ARRAY<STRING>`) và `tug_count = size(tug_boats)`.
    - Chuẩn hóa `anchorage_from` / `anchorage_to` thống nhất cho 3 loại hoạt động.
    - Broadcast-join `route_mapping.json` → `route_id` (`UNKNOWN` nếu rỗng/lạ) và `route_name`.
  - Hàm `assign_event_keys_and_dup_flags(df)`:
    - Tạo `base_key = concat_ws('|', schedule_date, activity_type, coalesce(call_sign, vessel_name), date_format(event_ts, 'yyyy-MM-dd HH:mm'), route_id, cast(round(coalesce(dwt, -1.0), 1) as string), cast(round(coalesce(length_m, -1.0), 2) as string))`.
    - Dùng Window `PARTITION BY base_key ORDER BY source_stt` tính `occ_idx = row_number()`, sinh `event_key = sha2(concat_ws('|', base_key, occ_idx), 256)`.
    - Đánh dấu `is_exact_duplicate`: Window theo toàn bộ cột nguồn trừ `STT`, dòng có `row_number() > 1` gắn `true`.
- [ ] **10:30 – 12:00 · Chạy `pytest` trên `bronze_mini/`:**
  - Chạy `pytest processing/bronze_to_silver/tests/test_transforms.py -v` xác nhận đạt 100% mọi ca biên (đặc biệt: bảo toàn đủ 2 dòng STT 57 & 58 ngày `2025-11-07`, tách đúng `XANG MOGAS 95 6884`, giữ `event_key` KHÔNG đổi khi STT 72 đổi đại lý hay STT 27 đổi vị trí neo đậu đến!).

#### Trần Huỳnh Xuân Thanh (Sáng 24/12 — Code Gold BI Tables)

- [ ] **08:00 – 10:30 · Implement `processing/silver_to_gold/aggregations.py`:**
  - Hàm `build_traffic_hourly_route(silver_df, silver_version)`:
    - Tính `hour_ts = date_trunc('hour', event_ts)`, `hour_of_day = hour(event_ts)`, `weekday = dayofweek(schedule_date)` đổi về chuẩn ISO (`1=Thứ 2 .. 7=Chủ Nhật`, tránh nhầm lẫn mặc định Spark Chủ Nhật = 1!), `weekday_label` (`Thứ 2` .. `Chủ Nhật`).
    - Group by `(hour_ts, schedule_date, year_month, weekday, weekday_label, hour_of_day, route_id, route_name, activity_type)`: tính `event_count = count('*')`, `total_dwt = sum(coalesce(dwt, lit(0.0)))`, `avg_dwt = avg(dwt)`, `total_tug_count = sum(tug_count)`, gán `source_silver_version`.
  - Hàm `build_ship_details(silver_df, silver_version)`:
    - Chiếu đúng các cột cần cho bộ lọc Dashboard + `hour_ts`, `hour_of_day`, `source_silver_version`.
- [ ] **10:30 – 12:00 · Viết và chạy Unit Test `test_aggregations.py` trên fixture Silver của Phát:**
  - Xác nhận: `SUM(gold_traffic_hourly_route.event_count) == COUNT(silver)`, `SUM(total_dwt) == SUM(COALESCE(silver.dwt, 0.0))` (sai số `< 1e-6`), `weekday` đúng chuẩn ISO (`2025-08-01` là Thứ 6 = `5`, `2026-12-20` là Chủ Nhật = `7`).

---

### BUỔI CHIỀU 24/12 (13:30 – 17:30)

#### Trần Đình Khương (Chiều 24/12 — Dựng Spark 3.5.3 + Delta 3.3.0 + Hive Metastore · LH-02 phần 1)

- [ ] **13:30 – 15:30 · Đóng gói Runtime Spark + Python + Delta đồng nhất cho Master & 2 Slave:**
  - Thêm layer cài **Spark 3.5.3 (built for Hadoop 3, Scala 2.12)**, **Python 3** (`python3`, `python3-pip`), và các JAR cố định vào `infra/spark/` (hoặc mở rộng `infra/hadoop/Dockerfile` / tạo `infra/spark/Dockerfile` kế thừa `ship-schedule-hadoop:3.4.3` — **khuyến nghị kế thừa trực tiếp** để 2 NodeManager trên `xuanthanh-slave1` và `tanphat-slave2` có sẵn cùng đúng đường dẫn `/usr/bin/python3` và Spark/Delta libraries, tránh lỗi Executor không tìm thấy `python3` hoặc tải JAR chậm lúc chạy YARN!).
  - Tải sẵn (pre-bake vào `$SPARK_HOME/jars/`) các tệp JAR đã kiểm chứng tương thích Spark 3.5.3 + Scala 2.12 + Java 11:
    - `delta-spark_2.12-3.3.0.jar`
    - `delta-storage-3.3.0.jar`
    - `postgresql-42.7.4.jar` (để HMS kết nối PostgreSQL)
  - Tạo `infra/spark/spark-defaults.conf` theo đúng bộ cấu hình an toàn ở **Mục 2.2 của [plan.md](superpowers/plan.md)** (bổ sung `spark.pyspark.python=/usr/bin/python3`, `spark.pyspark.driver.python=/usr/bin/python3`, `spark.yarn.jars=hdfs://dinhkhuong-master:9000/spark-jars/*` để YARN cache JAR trên HDFS, giúp mỗi lần submit nhanh gấp 3–4 lần!).
  - Nạp `$SPARK_HOME/jars/*.jar` lên HDFS `/spark-jars/` một lần duy nhất.
- [ ] **15:30 – 17:30 · Dựng dịch vụ Hive Metastore (HMS) bền vững trong `infra/hive/` (hỗ trợ Dual-Mode `${HADOOP_NETWORK:-hadoop-multi}`):**
  - Tạo `infra/hive/compose.hive.yml` khai báo mạng ngoài `name: ${HADOOP_NETWORK:-hadoop-multi}` để chạy được y hệt trên cả `lakehouse-local` lẫn `lakehouse-cluster`:
    - Service `hms-postgres` (`postgres:15-alpine`, volume `hms-pgdata:/var/lib/postgresql/data`, DB `metastore`, user `hive`).
    - Service `hive-metastore` (`apache/hive:3.1.3`, mount `core-site.xml`, `hdfs-site.xml` và `hive-site.xml`, kết nối `jdbc:postgresql://hms-postgres:5432/metastore`, chạy `schematool -dbType postgres -initSchema` lần đầu idempotent, expose Thrift port `9083` nội bộ trên `${HADOOP_NETWORK:-hadoop-multi}`).
  - Tạo `infra/hive/hive-site.xml` cấu hình `hive.metastore.warehouse.dir=hdfs://dinhkhuong-master:9000/lakehouse/warehouse`.
  - Khởi động `hms-postgres` + `hive-metastore` trong project `lakehouse-local`, kiểm tra log không lỗi và kiểm tra `nc -zv hive-metastore 9083` thành công từ container `dinhkhuong-master`.
  - Push Dockerfile + `infra/spark/` + `infra/hive/` để Thanh và Phát pull về build sẵn image mới trên máy slave trước buổi ghép cụm ngày 25/12!

#### Bùi Trần Tấn Phát (Chiều 24/12 — Hoàn thiện `job.py` Silver + Chạy local toàn bộ 115.636 dòng)

- [ ] **13:30 – 15:30 · Viết `processing/bronze_to_silver/job.py` và `governance/catalog/register_tables.py`:**
  - Hỗ trợ 2 chế độ CLI rõ ràng:
    - `--mode init --batch-id 20261222T212424_4fff9eb8 --bronze-root ... --silver-path ... --audit-path ...`: đọc 3 CSV, chuẩn hóa, ghi Delta `silver_ship_events` phân vùng `year_month` (nếu đã nạp cùng `batch_id` hoặc chạy lại bằng `MERGE INTO` thì bảo đảm idempotent, không nhân đôi dòng!).
    - `--mode merge --batch-id <ADJUST_BATCH_ID> --full-day-snapshot`:
      1. Xác định tập `(schedule_date, activity_type)` có trong batch điều chỉnh (ví dụ `2026-12-20` cho cả 3 loại hoạt động).
      2. Thực thi `DeltaTable.merge(...)` có điều kiện phạm vi phân vùng (`target.year_month IN (...) AND target.schedule_date IN (...)`) để tối ưu partition pruning:
         - `whenMatchedUpdateAll()` (cập nhật đúng dòng đổi đại lý STT 72 hoặc vị trí neo đậu đến STT 27)
         - `whenNotMatchedInsertAll()` (thêm lịch mới xuất hiện trong bản điều chỉnh)
         - `whenNotMatchedBySourceDelete(condition="target.schedule_date IN (...) AND target.activity_type IN (...)")` (chỉ xóa lịch đã bị hủy thuộc đúng ngày/nhóm của snapshot đầy đủ, tuyệt đối không chạm 19 ngày khác cùng tháng `2026-12`!).
      3. Ghi 1 dòng kết quả đầy đủ (kèm `rows_inserted`, `rows_updated`, `rows_deleted`, `silver_delta_version`, `yarn_application_id`) vào `ship_lakehouse.ingestion_audit`.
  - Viết `governance/catalog/register_tables.py`: đăng ký `CREATE DATABASE IF NOT EXISTS ship_lakehouse`, tạo external tables cho 3 bảng Bronze CSV, bảng Delta `silver_ship_events` và bảng `ingestion_audit`.
- [ ] **15:30 – 17:30 · Chạy thử full 115.636 dòng trên PySpark local:**
  - Chạy `job.py` đọc `ingestion/staging/20261222T212424_4fff9eb8/` ghi ra `/tmp/local_lakehouse/silver/silver_ship_events`.
  - Xác nhận bằng Spark SQL:
    - Tổng số dòng = **115.636** (`ARRIVAL: 44.829`, `DEPARTURE: 44.536`, `SHIFTING: 26.271`).
    - Đúng **17** phân vùng `year_month` (`2025-08` → `2026-12`).
    - Giờ cao điểm: `ARRIVAL = 10h (3.160)`, `DEPARTURE = 13h (2.854)`, `SHIFTING = 10h (1.719)`.
    - Đúng `13` giá trị `route_id`, đúng `13` dòng `is_exact_duplicate = true`, `call_sign IS NULL` = `35.828 + 48 = 35.876` dòng, `is_marked_star = true` = `51.456` dòng.
  - Đóng gói nhanh 1 bản Silver local (hoặc script chạy 30 giây trên `Dataset/`) gửi Thanh để tối 24/12 Thanh test Gold trên đủ 507 ngày thật!

#### Trần Huỳnh Xuân Thanh (Chiều 24/12 — Hoàn thiện `timeseries.py` 12.168 giờ & `job.py`)

- [ ] **13:30 – 15:30 · Implement `processing/silver_to_gold/timeseries.py`:**
  - Tạo trục giờ kín bằng Spark SQL `explode(sequence(timestamp('2025-08-01 00:00:00'), timestamp('2026-12-20 23:00:00'), interval 1 hour)) AS hour_ts` (bắt buộc chạy với `spark.sql.session.timeZone = Asia/Ho_Chi_Minh`, kiểm tra `count() == 12168`).
  - Cross-join với danh sách `series_id` cố định (`ALL`, `VUNG_TAU_THI_VAI`, `SOAI_RAP`, `SAI_GON_VUNG_TAU`, `SONG_DINH`).
  - Left-join với tổng hợp theo giờ từ Silver (tính riêng `ALL` tổng tất cả tuyến và từng tuyến riêng), điền `0` cho `event_count`, `arrival_count`, `departure_count`, `shifting_count`, và `0.0` cho `total_dwt`.
  - Tính 6 đặc trưng **CHỈ NHÌN VỀ QUÁ KHỨ** bằng `Window.partitionBy("series_id").orderBy("hour_ts")`:
    - `lag_1h = lag("event_count", 1)`
    - `lag_24h = lag("event_count", 24)`
    - `lag_168h = lag("event_count", 168)`
    - `rolling_mean_3h = avg("event_count").over(w.rowsBetween(-3, -1))`
    - `rolling_mean_24h = avg("event_count").over(w.rowsBetween(-24, -1))`
    - `rolling_std_24h = stddev_samp("event_count").over(w.rowsBetween(-24, -1))`
- [ ] **15:30 – 17:30 · Viết `processing/silver_to_gold/job.py` & Unit Test `test_timeseries.py`:**
  - `job.py` nhận `--silver-version <V>` (bắt buộc đọc cố định qua `.option("versionAsOf", V)`), ghi 3 bảng Delta Gold và đăng ký vào `ship_lakehouse` qua HMS.
  - Test `test_timeseries.py` chứng minh:
    - Với `series_id = 'ALL'`, số dòng chính xác = **12.168**, không trùng `hour_ts`, `min = 2025-08-01 00:00:00`, `max = 2026-12-20 23:00:00`.
    - Giờ không có tàu được điền `event_count = 0` (không bị rớt dòng!).
    - Kiểm chứng thủ công tại 1 giờ `t`: thay đổi giá trị ở giờ `t` hoặc `t+1` KHÔNG làm thay đổi `lag_1h`, `rolling_mean_3h`, `rolling_mean_24h` của giờ `t` (bằng chứng 0% data leakage!).

---

### BUỔI TỐI 24/12 (19:30 – 22:30)

#### Trần Đình Khương (Tối 24/12 — Smoke test Spark on YARN + Delta + HMS trên `lakehouse-local` · Xong LH-02)

- [ ] **19:30 – 21:30 · Viết & Chạy `infra/spark/smoke_test.py` trên cụm 3-container `lakehouse-local`:**
  - Script `smoke_test.py` thực hiện:
    1. Tạo `SparkSession` kết nối `yarn` + Delta + `thrift://hive-metastore:9083`.
    2. `CREATE DATABASE IF NOT EXISTS ship_lakehouse`.
    3. Ghi bảng Delta thử `ship_lakehouse._smoke_delta` vào HDFS `/lakehouse/warehouse/ship_lakehouse.db/_smoke_delta`.
    4. Đóng Session 1, mở Session 2 hoàn toàn độc lập, chạy `SHOW TABLES IN ship_lakehouse` và `SELECT COUNT(*) FROM ship_lakehouse._smoke_delta` + `DESCRIBE HISTORY ship_lakehouse._smoke_delta`.
  - Chạy bằng `spark-submit --master yarn --deploy-mode client --properties-file infra/spark/spark-defaults.conf infra/spark/smoke_test.py`.
  - Xác nhận YARN Application ID trạng thái `FINISHED / SUCCEEDED` và 2 session đọc chung metadata HMS thành công.
- [ ] **21:30 – 22:30 · Bàn giao bộ Docker/Spark/HMS cho Phát & Thanh build sẵn trên máy Slave:**
  - Tạo `governance/catalog/spark_session.py` (hàm helper `get_spark(app_name, local=False)` dùng chung cho cả Khương, Phát, Thanh để không ai viết lệch cấu hình Delta/HMS/Timezone!).
  - Push toàn bộ `infra/spark/`, `infra/hive/`, `governance/catalog/spark_session.py` và lệnh `spark-submit` lên `feature/cluster-bronze` (và merge vào `feature/lakehouse-integration`).
  - **Quan trọng cho sáng 25/12:** Thanh và Phát pull nhánh về máy Ubuntu của mình và chạy sẵn `docker compose -f infra/hadoop/compose.yml build` ngay tối 24/12 để sáng 25/12 bật cụm 3 máy lên ngay trong 1 phút, không phải chờ tải Hadoop/Spark!
- **Cột mốc 22:30:** **HOÀN THÀNH LH-02 trên `lakehouse-local` (sẵn sàng triển khai lên 3 máy sáng 25/12)!**

#### Bùi Trần Tấn Phát (Tối 24/12 — Hoàn thiện `verify_acid.py` 4 ca ACID & Test local)

- [ ] **19:30 – 21:30 · Viết `processing/bronze_to_silver/verify_acid.py` tự động kiểm chứng đủ 4 ca ACID (Mục 4.4):**
  - **Ca 1 — Idempotency (`4.4.1`)**: Chạy nạp lại cùng batch `20261222T212424_4fff9eb8` → đối chiếu tổng dòng (`115.636 == 115.636`), số dòng từng loại hoạt động, và hash nội dung không đổi; ghi nhận `rows_inserted = 0`.
  - **Ca 2 — `MERGE INTO` ngày điều chỉnh (`4.4.2`)**: Chạy `--mode merge` với batch điều chỉnh `2026-12-20` của Khương (thật: STT 72 đổi đại lý, STT 27 đổi vị trí neo đậu đến) VÀ 1 ca test kiểm soát trên bản sao có thêm 1 lịch mới (INSERT) + bỏ 1 lịch hủy (DELETE) trong ngày `2026-12-20`. In bảng so sánh:
    - Ngày `2026-12-20`: đúng STT 72 & STT 27 cập nhật giá trị mới.
    - 19 ngày còn lại của tháng `2026-12` (`2026-12-01`..`2026-12-19`): số dòng từng ngày và `SHA-256` tổng hợp nội dung **trùng khớp 100% trước/sau MERGE**!
  - **Ca 3 — Schema Enforcement (`4.4.3`)**: Cố ý ghi DataFrame có cột `dwt = "KHONG_PHAI_SO"` (sai kiểu) và DataFrame thêm cột lạ `extra_col` (không bật `mergeSchema`) vào `silver_ship_events` → bắt `AnalysisException` / `DeltaAnalysisException`, xác nhận thao tác bị từ chối và phiên bản Delta không tăng!
  - **Ca 4 — Time Travel (`4.4.4`)**: Chạy `DESCRIBE HISTORY ship_lakehouse.silver_ship_events`, truy vấn `SELECT agent, anchorage_to FROM ship_lakehouse.silver_ship_events VERSION AS OF <v_before>` so với `VERSION AS OF <v_after>` trên đúng ngày `2026-12-20` STT 72 & STT 27, in rõ 2 giá trị cũ và mới cạnh nhau!
- [ ] **21:30 – 22:30 · Chạy thông `verify_acid.py` ở local + Chuẩn bị image Slave cho sáng 25/12:**
  - Chạy toàn bộ `verify_acid.py` trên bản Silver local, đảm bảo exit code `0`.
  - Kéo nhánh có `spark_session.py`, `infra/spark/`, `infra/hive/` của Khương về máy Ubuntu và chạy sẵn `sudo docker compose -f infra/hadoop/compose.yml build tanphat-slave2` (tùy chọn thử `lakehouse-local` trên máy mình) để 08:00 sáng 25/12 ghép 3 máy ngay trong 1 phút.

#### Trần Huỳnh Xuân Thanh (Tối 24/12 — Chạy Gold trên đủ 507 ngày local + Streamlit v1)

- [ ] **19:30 – 21:00 · Chạy `silver_to_gold/job.py` trên toàn bộ Silver local 507 ngày (115.636 dòng):**
  - Kiểm chứng toàn bộ chỉ tiêu đối chiếu:
    - Tổng `event_count` của `gold_traffic_hourly_route` = **115.636** (khớp 100% Silver).
    - Tổng `event_count` của `gold_hourly_features WHERE series_id = 'ALL'` = **115.636**, số dòng = đúng **12.168**, số giờ có `event_count = 0` được thống kê rõ ràng!
    - Giờ cao điểm từ Gold khớp tuyệt đối `ARRIVAL: 10h (3.160)`, `DEPARTURE: 13h (2.854)`, `SHIFTING: 10h (1.719)`.
    - Tổng `total_dwt` Gold khớp Silver theo quy tắc `COALESCE(dwt, 0.0)`.
- [ ] **21:00 – 22:30 · Dựng Dashboard Streamlit v1 (`consumption/dashboard/app.py`) + `serving_client.py`:**
  - `serving_client.py` đọc 3 bảng Gold qua giao diện Spark SQL/Delta có truyền `gold_version` cố định (kèm cơ chế cache snapshot Parquet có metadata `gold_version` + `batch_id` để giao diện web phản hồi tức thì khi demo!).
  - Giao diện Streamlit v1 chạy được cả 3 biểu đồ/bảng chính:
    1. **Heatmap giờ (0–23h) × thứ trong tuần (Thứ 2 → CN)** có bộ lọc `activity_type` và `route_name`.
    2. **Xếp hạng tuyến luồng** (biểu đồ cột đôi + bảng theo Tổng lượt tàu và Tổng DWT).
    3. **Tra cứu danh sách tàu** lọc theo khoảng ngày, khung giờ, tuyến luồng, loại hoạt động, tên tàu/hô hiệu.
  - Kéo bộ Docker/Spark/HMS mới của Khương về máy Ubuntu và chạy sẵn `sudo docker compose -f infra/hadoop/compose.yml build xuanthanh-slave1` để 08:00 sáng 25/12 ghép 3 máy ngay không phải chờ build.

### Cổng đồng bộ 22:30 (Gate D2 — QUAN TRỌNG NHẤT)
- [ ] **Khương** xác nhận toàn bộ Docker/Spark/Delta/HMS + nạp Bronze + batch `2026-12-20` + `smoke_test.py` (`--master yarn`) đạt 100% trên `lakehouse-local` và đã push bộ config Dual-Mode lên Git.
- [ ] **Phát** xác nhận `bronze_to_silver` + `verify_acid.py` đạt 100% ở local và đã build sẵn image `tanphat-slave2`.
- [ ] **Thanh** xác nhận `silver_to_gold` (12.168 giờ) + Streamlit v1 đạt 100% ở local và đã build sẵn image `xuanthanh-slave1`.

---

## NGÀY 3 — THỨ SÁU 25/12/2026 (Sáng 08:00–12:00 · Chiều 13:30–17:30 · Tối 19:30–22:30)

**Mục tiêu ngày 3 (PHIÊN GHÉP 3 MÁY THẬT `lakehouse-cluster` — Lấy toàn bộ bằng chứng phân tán thật cho Báo cáo Word):**
- **08:00 – 08:45 (Khởi động cụm 3 máy `lakehouse-cluster`):** Khương tắt `lakehouse-local` (`down` không `-v`), cả 3 bạn bật `lakehouse-cluster` trên mạng overlay `hadoop-multi` + `hms-postgres`/`hive-metastore`; Khương nạp nhanh Bronze 507 ngày + batch điều chỉnh `2026-12-20` + `/spark-jars/` và chạy 1 lượt `smoke_test.py` trên 3 máy thật (**Chốt bằng chứng LH-01 & LH-02 trên 3 máy vật lý!**).
- **08:45 – 12:00:** **Phát** đóng **LH-03** (Silver + Audit + 4 ca ACID + HMS trên YARN 3 máy thật), bàn giao Silver version cho Thanh & Khương.
- **Chiều:** **Thanh** đóng **LH-04** (Gold trên YARN 3 máy thật + HMS, ghim Gold version); **Khương** & **Phát** chạy **LH-05** (Benchmark CSV vs Delta + scale 2×/5× trên cụm 3 máy vật lý).
- **Tối:** Cả 3 máy dùng `stop` (hoặc `down` không `-v`) để **giữ nguyên 100% volume `lakehouse-cluster_*`** cho ngày Demo; **Thanh** đóng **LH-06** (Dashboard + GRU vs Naive Seasonal + cảnh báo trên Gold thật đã ghim); **Khương** & **Phát** bắt đầu viết Chương 3 & Chương 4 vào Word khi số liệu còn nóng!

---

### BUỔI SÁNG 25/12 (08:00 – 12:00)

#### Bùi Trần Tấn Phát (Sáng 25/12 — Chạy thật LH-03 trên cụm YARN & Bàn giao Silver Version)

- **Đầu vào:** Cụm Spark/Delta/HMS của Khương + đường dẫn HDFS Bronze chuẩn `20261222T212424_4fff9eb8` + mã batch điều chỉnh `<ADJUST_BATCH_ID>`.
- **Việc cần làm:**
  - [ ] **08:00 – 09:30 · Nạp Bronze → Silver thật qua `spark-submit --master yarn`:**
    ```bash
    spark-submit --master yarn --deploy-mode client \
      --properties-file infra/spark/spark-defaults.conf \
      processing/bronze_to_silver/job.py \
      --mode init \
      --batch-id 20261222T212424_4fff9eb8 \
      --bronze-root hdfs://dinhkhuong-master:9000/lakehouse/bronze/ship_schedule \
      --silver-path hdfs://dinhkhuong-master:9000/lakehouse/silver/silver_ship_events \
      --audit-path  hdfs://dinhkhuong-master:9000/lakehouse/silver/ingestion_audit
    ```
    - Đăng ký toàn bộ bảng Bronze (3 CSV external tables), `silver_ship_events`, `ingestion_audit` trên HMS bằng `register_tables.py`.
    - Kiểm tra từ một phiên Spark SQL độc lập: `SHOW TABLES IN ship_lakehouse;`, `SELECT COUNT(*), COUNT(DISTINCT year_month) FROM ship_lakehouse.silver_ship_events;`, `hdfs dfs -ls /lakehouse/silver/silver_ship_events` (thấy đủ 17 thư mục `year_month=2025-08` .. `year_month=2026-12` + `_delta_log`).
    - Ghi nhận **Silver Version 0** (bản chuẩn 507 ngày) và YARN Application ID `app_silver_init`.
  - [ ] **09:30 – 11:30 · Chạy đủ 4 kịch bản ACID trên cụm thật (`verify_acid.py` qua YARN):**
    - Ca 1 (Idempotency): nạp lại `20261222T212424_4fff9eb8` → lưu log chứng minh 115.636 dòng không nhân đôi.
    - Ca 2 (`MERGE INTO` ngày `2026-12-20`): chạy `--mode merge --batch-id <ADJUST_BATCH_ID>` → tạo **Silver Version mới** (ví dụ `Version 1`/`Version 2`), in bảng đối chiếu STT 72 (`tau_den`) & STT 27 (`tau_di_chuyen`) đã đổi đúng giá trị, và đối chiếu 19 ngày còn lại `2026-12-01..2026-12-19` giữ nguyên 100% số dòng & hash! (Chạy thêm ca kiểm thử DELETE/INSERT trên bảng sandbox `silver_ship_events_test` hoặc ghi rõ vào bằng chứng để không làm bẩn dữ liệu gốc!).
    - Ca 3 (Schema Enforcement): ghi sai kiểu `dwt = "ABC"` và cột thừa → chụp rõ lỗi `AnalysisException` từ Spark.
    - Ca 4 (Time Travel): chạy `DESCRIBE HISTORY ship_lakehouse.silver_ship_events` + truy vấn `VERSION AS OF 0` so với version sau MERGE.
    - Lưu toàn bộ log + ảnh YARN UI `8088` (`FINISHED / SUCCEEDED`) + ảnh HDFS UI `9870` (thư mục `year_month=*` và `_delta_log/`) vào `docs/reports/evidence/phat/`.
  - [ ] **11:30 – 12:00 · Bàn giao chính thức cho Thanh & Khương:**
    - Gửi vào nhóm chat: **Tên bảng `ship_lakehouse.silver_ship_events`**, **Silver Version chuẩn dành cho Gold/BI/GRU** (chốt rõ dùng `Version 0` hay `Version sau MERGE 20/12` — khuyến nghị ghim bản sau MERGE hoặc bản chuẩn V0 thống nhất một bản duy nhất cho toàn bộ Gold & Benchmark!), danh sách YARN Application IDs và commit nhánh `feature/silver-delta`.
- **Cột mốc 12:00:** **HOÀN THÀNH LH-03!**

#### Trần Đình Khương (Sáng 25/12 — Khởi động cụm 3 máy `lakehouse-cluster`, chốt LH-01/02 thật + Chuẩn bị Benchmark LH-05)

- [ ] **08:00 – 08:45 · Bật cụm 3 máy thật (`lakehouse-cluster`) & Chốt bằng chứng LH-01/LH-02 bản phân tán 3 máy:**
  - Tắt cụm dev 1 máy (`sudo HADOOP_NETWORK=hadoop-local docker compose -p lakehouse-local ... down` — không `-v`), sau đó cùng Thanh và Phát bật cụm 3 máy thật:
    ```bash
    # Master (Khương): Hadoop master + HMS PostgreSQL + Hive Metastore trên hadoop-multi
    sudo HADOOP_NETWORK=hadoop-multi docker compose -p lakehouse-cluster \
      -f infra/hadoop/compose.yml -f infra/hive/compose.hive.yml \
      up -d dinhkhuong-master hms-postgres hive-metastore
    # Slave 1 (Thanh): up -d xuanthanh-slave1 (cùng -p lakehouse-cluster, HADOOP_NETWORK=hadoop-multi)
    # Slave 2 (Phát):  up -d tanphat-slave2   (cùng -p lakehouse-cluster, HADOOP_NETWORK=hadoop-multi)
    ```
  - Nạp `/spark-jars/*`, nạp batch Bronze chuẩn `20261222T212424_4fff9eb8` (kèm test nạp lại idempotent + `hdfs fsck` `Live_repl=2`) và nạp batch điều chỉnh `<ADJUST_BATCH_ID>` lên HDFS cụm 3 máy thật.
  - Chạy `smoke_test.py` qua `spark-submit --master yarn` trên cụm 3 máy thật, lưu YARN Application ID `FINISHED / SUCCEEDED` + ảnh YARN UI `8088` vào `docs/reports/evidence/khuong/`. (**Chốt LH-01 & LH-02 bản 3 máy thật!**)
- [ ] **08:45 – 09:45 · Giám sát cụm khi Phát chạy Silver trên YARN:**
  - Theo dõi `yarn node -list`, `yarn application -list`, `hdfs fsck /lakehouse/silver`, xử lý ngay nếu gặp lỗi quyền HDFS (`/lakehouse/silver` chown `hadoopdinhkhuong`), thiếu RAM executor hoặc timeout.
- [ ] **09:45 – 12:00 · Hoàn thiện bộ script Benchmark `processing/benchmark/` (đã test thử logic trước trên `lakehouse-local`):**
  - `processing/benchmark/run_benchmark.py`:
    - Truy vấn chuẩn giống hệt nhau trên 2 định dạng (CSV thô tại `/lakehouse/bronze/ship_schedule/20261222T212424_4fff9eb8/` vs Delta Silver phân vùng tháng tại `/lakehouse/silver/silver_ship_events`):
      - **Query Q1 (Range + Aggregate — tận dụng Partition Pruning & Columnar Scan):** Lọc 3 tháng `year_month IN ('2026-10', '2026-11', '2026-12')` (tương đương `schedule_date BETWEEN '2026-10-01' AND '2026-12-20'`), nhóm theo `(hour_of_day, route_id, activity_type)`, tính `COUNT(*)` và `SUM(COALESCE(dwt, 0.0))`.
      - **Query Q2 (Single-month Point Filter):** Lọc đúng 1 tháng `2026-11` (`2026-11-01` → `2026-11-30`), tính top tuyến theo tổng DWT và số lượt.
    - Mỗi truy vấn chạy **1 lượt warm-up + tối thiểu 3 lượt đo độc lập** (hoặc 4 lượt ghi rõ cold run vs warm runs, `spark.catalog.clearCache()` giữa các lượt), xuất ra CSV gồm: `format`, `query_id`, `run_idx`, `elapsed_sec`, `row_count`, `result_hash`, `yarn_application_id`, và tính **trung vị (median)** + hệ số tăng tốc (`speedup`).
  - `processing/benchmark/scale_test.py`:
    - Sinh bản nhân bản **2× (231.272 dòng)** và **5× (578.180 dòng)** bằng cách dịch chuyển định danh ngày/batch tổng hợp, lưu tách riêng hoàn toàn tại `/lakehouse/benchmark/scale_2x/` và `/lakehouse/benchmark/scale_5x/` (cả CSV và Delta phân vùng tháng). Đo dung lượng và thời gian truy vấn Q1 ở mức `1×`, `2×`, `5×`!

#### Trần Huỳnh Xuân Thanh (Sáng 25/12 — Hoàn thiện pipeline Dự báo GRU + Naive Seasonal · LH-06 phần 1)

- [ ] **08:00 – 10:30 · Code `consumption/forecasting/` chạy thông trên Gold local:**
  - `consumption/forecasting/dataset.py`:
    - Đọc `gold_hourly_features` theo `series_id = 'VUNG_TAU_THI_VAI'` (và hỗ trợ tham số `--series-id ALL` để chạy thêm bảng phụ).
    - Khẳng định đủ **12.168 mốc giờ**, sắp xếp tăng dần theo `hour_ts`.
    - Cắt đúng 3 tập theo thời gian:
      - Train: `2025-08-01 00:00` → `2026-08-31 23:00` (bỏ 168 giờ đầu warm-up để tất cả đặc trưng lag/rolling hợp lệ → 9.336 mẫu).
      - Val: `2026-09-01 00:00` → `2026-10-31 23:00` (1.464 mẫu).
      - Test: `2026-11-01 00:00` → `2026-12-20 23:00` (1.200 mẫu).
    - Fit `StandardScaler` **CHỈ trên tập Train**, transform Val & Test. Tạo cửa sổ trượt đầu vào `lookback = 24` giờ (gồm `event_count`, `hour_sin`, `hour_cos`, `weekday_sin`, `weekday_cos`, `lag_24h`, `lag_168h`, `rolling_mean_24h` tính đến `t-1`) dự báo `y_t = event_count(t)`.
  - `consumption/forecasting/train_gru.py`:
    - Kiến trúc gọn nhẹ đúng tỷ trọng ~15%: `GRU(hidden_size=32, num_layers=1) → Linear(32, 1)`, `Adam(lr=1e-3)`, `MSELoss`/`HuberLoss`, `EarlyStopping` theo Val loss, cố định `seed = 42` để tái hiện 100%.
    - Lưu checkpoint model + tệp dự báo `predictions_test.csv` (`hour_ts, actual, pred_gru, pred_naive_168h`).
- [ ] **10:30 – 12:00 · Code `consumption/forecasting/evaluate.py` (Đánh giá & Ngưỡng cảnh báo):**
  - Tính `MAE` và `RMSE` của **GRU** so với **Naive Seasonal (`lag_168h` — cùng giờ tuần trước)** trên đúng cùng **1.200 giờ** của tập Test.
  - Tính ngưỡng cảnh báo tắc nghẽn **CHỈ từ tập Train** của tuyến `VUNG_TAU_THI_VAI`: `threshold_warn = quantile(train_y, 0.90)` và `threshold_high = quantile(train_y, 0.95)`.
  - Gắn cờ mức cảnh báo (`Bình thường / Cảnh báo / Nguy cơ tắc nghẽn cao`) cho từng giờ dự báo và xuất biểu đồ PNG sắc nét (`Actual vs GRU vs Naive Seasonal + Đường ngưỡng cảnh báo`).

---

### BUỔI CHIỀU 25/12 (13:30 – 17:30)

#### Trần Huỳnh Xuân Thanh (Chiều 25/12 — Chạy thật LH-04 Gold trên cụm YARN)

- **Đầu vào:** Bảng `ship_lakehouse.silver_ship_events` và Silver Version mà Phát vừa bàn giao lúc 11:30.
- **Việc cần làm:**
  - [ ] **13:30 – 15:30 · Chạy `silver_to_gold/job.py` trên cụm YARN thật:**
    ```bash
    spark-submit --master yarn --deploy-mode client \
      --properties-file infra/spark/spark-defaults.conf \
      processing/silver_to_gold/job.py \
      --silver-version <SILVER_VERSION> \
      --gold-root hdfs://dinhkhuong-master:9000/lakehouse/gold
    ```
    - Đăng ký 3 bảng Gold vào Hive Metastore (`ship_lakehouse.gold_traffic_hourly_route`, `ship_lakehouse.gold_ship_details`, `ship_lakehouse.gold_hourly_features`).
    - Mở phiên Spark SQL độc lập xác nhận đọc được cả 3 bảng Gold qua tên bảng Catalog.
  - [ ] **15:30 – 17:30 · Đối chiếu tự động Gold ↔ Silver & Ghim Gold Version:**
    - Chạy script kiểm tra tự động `processing/silver_to_gold/verify_gold.py`:
      - `gold_hourly_features` (`series_id = 'ALL'`): đúng **12.168** mốc giờ, `0` NULL ở `event_count`, tổng `event_count` = **115.636** (khớp 100% Silver).
      - `gold_traffic_hourly_route`: tổng `event_count` = **115.636**, tổng `total_dwt` khớp Silver sai số `< 1e-6`, giờ cao điểm khớp `10h (3.160) / 13h (2.854) / 10h (1.719)`.
      - Kiểm tra `DESCRIBE HISTORY` của 3 bảng Gold và **ghim cố định `GOLD_VERSION = 0`** làm phiên bản chuẩn cho toàn bộ Dashboard & GRU.
    - Lưu log đối chiếu + YARN Application ID `app_gold_build` + ảnh YARN UI `8088` & HDFS UI `9870` vào `docs/reports/evidence/thanh/`.
- **Cột mốc 17:30:** **HOÀN THÀNH LH-04!**

#### Trần Đình Khương (Chiều 25/12 — Chạy thật Benchmark CSV vs Delta & Scale 2×/5× · LH-05)

- **Đầu vào:** Bronze CSV chuẩn trên HDFS và Delta Silver 17 phân vùng `year_month` vừa tạo ở sáng 25/12.
- **Việc cần làm:**
  - [ ] **13:30 – 15:30 · Đo dung lượng & Tốc độ truy vấn 1× (≥3 lượt/định dạng):**
    - Đo dung lượng lưu trữ bằng `hdfs dfs -du -s`:
      ```bash
      hdfs dfs -du -s /lakehouse/bronze/ship_schedule/20261222T212424_4fff9eb8/tau_*.csv
      hdfs dfs -du -s /lakehouse/silver/silver_ship_events
      ```
      *(Ghi rõ cả cột 1 = Logical Size và cột 2 = Replicated Size `×2` trên HDFS, tính % tiết kiệm dung lượng nén Parquet/Delta so với CSV thô!)*
    - Chạy `processing/benchmark/run_benchmark.py` qua `spark-submit --master yarn` cho Q1 (3 tháng) và Q2 (1 tháng) trên cả CSV thô và Delta phân vùng tháng (mỗi định dạng chạy tối thiểu 3 lượt đo + 1 warm-up, lưu thời gian từng lượt, trung vị, Application ID và bảng đầu ra JSON/CSV để Phát đối chiếu).
  - [ ] **15:30 – 17:30 · Chạy thử tải mở rộng 2× và 5× trên `/lakehouse/benchmark/`:**
    - Chạy `processing/benchmark/scale_test.py --scales 2 5` qua YARN trên đường dẫn tách biệt `/lakehouse/benchmark/`.
    - Lưu bảng tổng hợp quy mô (`1×: 115.636`, `2×: 231.272`, `5×: 578.180`), dung lượng CSV vs Delta, thời gian truy vấn Q1 trung vị, trạng thái job (`SUCCEEDED`/`FAILED` nếu chạm trần RAM 4GB/slave) và điều kiện đo.
    - Xác nhận sau khi chạy xong, bảng `ship_lakehouse.silver_ship_events` và các bảng Gold KHÔNG bị ảnh hưởng (kiểm tra `DESCRIBE HISTORY` & tổng dòng vẫn là `115.636`).
    - Lưu toàn bộ log, CSV kết quả và biểu đồ cột so sánh (dung lượng + thời gian truy vấn) vào `docs/reports/evidence/khuong/`.

#### Bùi Trần Tấn Phát (Chiều 25/12 — Soát kết quả Benchmark & Script Đối chiếu 4.5.1)

- [ ] **13:30 – 15:30 · Viết & Chạy script đối chiếu toàn trình `4.5.1` (`processing/validation/reconcile_all.py`):**
  - Tự động đọc: (1) Mốc Proposal (`115.546`), (2) `_manifest.json` của batch `20261222T212424_4fff9eb8` (`115.636`), (3) `ship_lakehouse.silver_ship_events`, (4) `ship_lakehouse.gold_traffic_hourly_route` và `gold_hourly_features` (sau khi Thanh chạy xong lúc 16:00).
  - Xuất bảng Markdown/CSV đối chiếu đủ 3 nhóm (`Tàu đến`, `Tàu rời`, `Di chuyển`) về: Tổng dòng, Chênh lệch với Proposal (`+30 / +28 / +32 = +90`), Giờ cao điểm (`10h / 13h / 10h`), Số mục giờ cao điểm (`3.160 / 2.854 / 1.719`), Tổng DWT, và 183 cảnh báo trùng khóa (`170` khác nội dung + `13` giống hệt).
- [ ] **15:30 – 17:30 · Kiểm tra độc lập kết quả Benchmark của Khương:**
  - Chạy script so sánh từng dòng đầu ra Q1 và Q2 giữa định dạng CSV và Delta của Khương (`diff = 0`, cùng số nhóm, cùng `event_count`, cùng `total_dwt` sai số `< 1e-6`).
  - Xác nhận bảng số liệu `LH-05` hợp lệ để Khương chốt **HOÀN THÀNH LH-05!**
  - Dọn dẹp và mở PR merge `feature/silver-delta` vào `feature/lakehouse-integration`.

---

### BUỔI TỐI 25/12 (19:30 – 22:30)

#### Trần Huỳnh Xuân Thanh (Tối 25/12 — Chốt LH-06 trên Gold thật đã ghim)

- [ ] **19:30 – 21:00 · Chạy huấn luyện & Đánh giá GRU chốt kết quả trên Gold Version cố định:**
  - Chạy `train_gru.py` và `evaluate.py` đọc trực tiếp từ `ship_lakehouse.gold_hourly_features` tại `GOLD_VERSION = 0` (tuyến `VUNG_TAU_THI_VAI` và tùy chọn thêm bảng `ALL`).
  - Xuất và lưu vào `docs/reports/evidence/thanh/`:
    - Bảng thông số thực nghiệm: `batch_id`, `silver_version`, `gold_version`, khoảng ngày Train/Val/Test, số mẫu sau bỏ 168h đầu, siêu tham số GRU, ngưỡng cảnh báo P90/P95 tính từ Train.
    - Bảng so sánh `MAE` & `RMSE` giữa **GRU** và **Naive Seasonal (168h)** trên 1.200 giờ tập Test.
    - Biểu đồ dự báo vs thực tế kèm đường ngưỡng cảnh báo (14 ngày tiêu biểu trong tập Test để nhìn rõ chu kỳ ngày/tuần và các đỉnh vượt ngưỡng!).
- [ ] **21:00 – 22:30 · Hoàn thiện & Chụp ảnh Dashboard Streamlit trên Gold thật:**
  - Bổ sung Tab 4 ("Dự báo & Cảnh báo tắc nghẽn") vào `consumption/dashboard/app.py` hiển thị kết quả GRU + Naive Seasonal + danh sách khung giờ vượt ngưỡng cảnh báo.
  - Hiển thị rõ thanh thông tin metadata ở đầu/sidebar Dashboard: `Batch: 20261222T212424_4fff9eb8 | Silver v... | Gold v0 | Tổng: 115.636 lượt`.
  - Chạy `streamlit run consumption/dashboard/app.py`, kiểm tra toàn bộ bộ lọc hoạt động không lỗi, chụp 4–5 ảnh màn hình độ phân giải cao (Heatmap giờ × thứ, Xếp hạng tuyến theo lượt & DWT, Tra cứu danh sách tàu, Tab Dự báo & Cảnh báo) lưu vào `docs/reports/evidence/thanh/`.
  - Push toàn bộ code `feature/gold-serving` sẵn sàng merge sáng 26/12.
- **Cột mốc 22:30:** **HOÀN THÀNH LH-06!**

#### Trần Đình Khương (Tối 25/12 — Khởi viết Chương 3 & Mục 4.5.2 vào Word)

- [ ] Merge `feature/cluster-bronze` vào `feature/lakehouse-integration` (sau khi Phát soát xong Benchmark).
- [ ] Soạn bản nháp chi tiết **Chương 3 (`3.1`, `3.2`, `3.3`)** và **Mục 4.5.2 (Benchmark)** vào tệp Word riêng của Khương (`draft_khuong.docx` theo đúng style/heading của `23110035_23110060_23110052_Final_Report.docx`), chèn đủ ảnh `9870`, `8088`, log `docker node ls`, `jps`, `dfsadmin -report`, `fsck`, `yarn node -list`, bảng dung lượng/thời gian và biểu đồ scale 2×/5×.

#### Bùi Trần Tấn Phát (Tối 25/12 — Khởi viết Mục 4.1, 4.2, 4.4 vào Word)

- [ ] Soạn bản nháp chi tiết **Mục 4.1 (Ingestion & Bronze)**, **Mục 4.2 (Bronze → Silver trên YARN & HMS)** và **Mục 4.4 (4 cơ chế ACID/Governance: 4.4.1–4.4.4)** vào tệp Word riêng của Phát (`draft_phat.docx`), chèn đủ ảnh & bảng kết quả Idempotency, `MERGE INTO` ngày `2026-12-20`, `Schema Enforcement`, `Time Travel` và YARN Application IDs.

### Cổng đồng bộ 22:30 (Gate D3 — SOFT CODE FREEZE)
- [ ] Cả 6 mốc kỹ thuật **LH-01 → LH-06 ĐỀU ĐÃ CHẠY THẬT TRÊN CỤM 3 MÁY** và có đủ ảnh chụp + log + bảng số liệu lưu trong `docs/reports/evidence/`.
- [ ] Sáng 26/12 chỉ còn merge sạch + chạy hồi quy 1 lần, **TUYỆT ĐỐI KHÔNG thêm tính năng mới** từ trưa 26/12 trở đi!

---

## NGÀY 4 — THỨ BẢY 26/12/2026 (Sáng 08:00–12:00 · Chiều 13:30–17:30 · Tối 19:30–22:30)

**Mục tiêu ngày 4:** Chốt cứng mã nguồn (Hard Code Freeze lúc 11:00); viết hoàn thiện **100% nội dung Báo cáo Word** đủ 5 chương + Kết luận + Tài liệu tham khảo + Phụ lục; gộp thành `Final_Report_v1.docx` và rà soát chéo toàn bộ trong tối 26/12.

---

### BUỔI SÁNG 26/12 (08:00 – 12:00)

#### 08:00 – 11:00 · Cả 3 người: Tích hợp mã nguồn & HARD CODE FREEZE (11:00)

- [ ] **Khương, Phát, Thanh** lần lượt merge sạch 3 nhánh (`feature/cluster-bronze`, `feature/silver-delta`, `feature/gold-serving`) vào `feature/lakehouse-integration`, giải quyết xung đột (nếu có ở `README.md`, `governance/catalog/`, `requirements*.txt`).
- [ ] Chạy 1 lượt kiểm thử hồi quy nhanh trên nhánh tích hợp:
  - `python3 -m unittest discover -s ingestion/tests -b -v`
  - `pytest processing/bronze_to_silver/tests processing/silver_to_gold/tests -v`
  - Kiểm tra cụm vẫn giữ nguyên dữ liệu Silver/Gold đã đăng ký trên HMS (`SHOW TABLES IN ship_lakehouse;`) và Streamlit mở được ngay không lỗi.
- [ ] Cập nhật `README.md` gốc của repo dẫn tới hướng dẫn chạy từng lớp (Hadoop/Spark/HMS, Ingestion, Silver, Gold, Benchmark, Dashboard/GRU).
- [ ] **11:00 — HARD CODE FREEZE:** Gắn tag Git `v1.0-rc1`. Từ thời điểm này chỉ sửa bug nghiêm trọng phát hiện khi diễn tập.

#### 11:00 – 12:00 · Viết phần Lý thuyết Chương 1 & Thiết kế Chương 2 (Song song)

- **Khương:** Viết `1.2.1` (Ingestion Layer), `1.2.2` (Storage Layer), `1.4.3` (HDFS vs AWS S3 / Azure ADLS Gen2 / GCS), `1.4.5` (Biện luận lựa chọn công nghệ) và khởi viết `2.1` (bối cảnh bài toán + bảng khảo sát 3 CSV + giải thích chênh `+90` dòng với proposal).
- **Phát:** Viết `1.2.3` (Processing Layer), `1.2.4` (Metadata, Catalog & Governance — giải thích rõ cách ánh xạ lớp API của sơ đồ cô Minh Châu sang giao diện Spark SQL/Catalog), `1.3.1` (Medallion), `1.3.2` (ACID, Schema Enforcement, Time Travel, `_delta_log`), `1.4.1` (Parquet, Delta vs Iceberg vs Hudi), `1.4.2` (Spark vs Trino/Presto).
- **Thanh:** Viết `1.1.1` (DW & DL), `1.1.2` (Sự ra đời Lakehouse), `1.1.3` (Bảng so sánh DW vs DL vs Lakehouse), `1.2.5` (Consumption Layer), `1.4.4` phần Nền tảng đám mây/tích hợp (AWS Glue, Databricks, Microsoft Fabric).

---

### BUỔI CHIỀU 26/12 (13:30 – 17:30)

#### Trần Đình Khương (Chiều 26/12 — Hoàn thiện 100% phần Word của Khương)

- [ ] Hoàn thiện **Chương 2 (`2.1.1–2.1.3`, `2.2.1–2.2.2`, `2.3.1`)**: vẽ/cập nhật sơ đồ kiến trúc 5 lớp trên cụm 1 Master – 2 Slave (có nhánh API/SQL từ Catalog → Consumption) bằng hình sắc nét; giải thích chiến lược phân vùng `year_month` (17 tháng tránh small files trên HDFS).
- [ ] Hoàn thiện **Chương 3 (`3.1.1–3.3.3`)**: trình bày rõ `Dockerfile`, `entrypoint.sh` idempotent, `compose.yml` + mạng overlay `hadoop-multi`, `core/hdfs/yarn-site.xml`, `spark-defaults.conf` (giải thích bài toán cân đối RAM 4GB/2vCore), `hive-site.xml` + PostgreSQL HMS, kèm đầy đủ ảnh/log kiểm chứng `3.3`.
- [ ] Hoàn thiện **Mục 4.5.2 (Benchmark)** và **Phụ lục (phần dựng cụm 3 máy, Spark/HMS và nạp Bronze)**.
- [ ] Gửi tệp `draft_khuong.docx` + thư mục ảnh `docs/reports/evidence/khuong/` cho Thanh trước **17:30**.

#### Bùi Trần Tấn Phát (Chiều 26/12 — Hoàn thiện 100% phần Word của Phát)

- [ ] Hoàn thiện **Mục 1.4.4 (phần Hive Metastore & Apache Atlas)** và **Mục 2.3.2 (Lược đồ Bronze & Silver, bảng 30 cột, bảng 13 tuyến luồng, quy tắc `event_key` & 183 trùng khóa)**.
- [ ] Hoàn thiện **Mục 4.1 (`4.1.1–4.1.2`)**, **Mục 4.2 (`4.2.1–4.2.3`)**, **Mục 4.4 (`4.4.1–4.4.4`)** và **Mục 4.5.1 (Bảng đối chiếu tự động Proposal ↔ Batch thực nghiệm ↔ Silver ↔ Gold)**.
- [ ] Viết **Phụ lục (phần chạy Bronze → Silver, đăng ký Catalog và 4 lệnh kiểm chứng ACID)**.
- [ ] Gửi tệp `draft_phat.docx` + thư mục ảnh `docs/reports/evidence/phat/` cho Thanh trước **17:30**.

#### Trần Huỳnh Xuân Thanh (Chiều 26/12 — Hoàn thiện 100% phần Word của Thanh)

- [ ] Hoàn thiện **Mục 2.3.3 (Lược đồ 3 bảng Gold + công thức trục 12.168 giờ & 6 đặc trưng lag/rolling)**.
- [ ] Hoàn thiện **Mục 4.3 (`4.3.1–4.3.2`)** với số liệu đối chiếu khớp Silver, thống kê số giờ rỗng đã điền 0 và ảnh mẫu bảng Gold từ Spark SQL.
- [ ] Hoàn thiện **Chương 5 (`5.1.1–5.1.2`, `5.2.1–5.2.2`)** — kiểm soát độ dài gọn gàng giữ tỷ trọng toàn bài khoảng **85% Big Data / 15% BI & GRU**; ghi rõ `batch_id`, `silver_version`, `gold_version`, khoảng ngày Train/Val/Test, bảng MAE/RMSE GRU vs Naive Seasonal, ảnh Dashboard & biểu đồ cảnh báo tắc nghẽn.
- [ ] Viết **Kết luận và Hướng phát triển** (1. Kết quả đạt được, 2. Hạn chế, 3. Hướng phát triển như Apache Atlas/Streaming/Cloud Object Storage), **Tài liệu tham khảo** (đủ 3 link của giảng viên + Cảng vụ TP.HCM + tài liệu chính thức), và **Phụ lục (phần chạy Gold, Dashboard & GRU)**.

---

### BUỔI TỐI 26/12 (19:30 – 22:30)

#### Trần Huỳnh Xuân Thanh (19:30 – 21:00 · Gộp Word v1)

- [ ] Ghép `draft_khuong.docx`, `draft_phat.docx`, và phần của Thanh vào đúng khung `23110035_23110060_23110052_Final_Report.docx`.
- [ ] Cập nhật toàn bộ phần đầu báo cáo:
  - **Bảng phân công công việc**: điền cụ thể công việc thật, phần demo thật và tỷ lệ đóng góp đồng đều (ví dụ `100%` hoàn thành phần được giao / `~33,3%` khối lượng mỗi thành viên — xóa toàn bộ dấu `……`!).
  - **Lời mở đầu**: cập nhật chú thích rõ cặp số `115.546` (mốc proposal) và `115.636` (batch thực nghiệm `20261222T212424_4fff9eb8`, chênh `+90`).
  - **Danh mục từ viết tắt**: bổ sung thêm `HMS`, `API`, `URL`, `JSON`, `UTF-8`, `UI`, `MTU`, `RAM` nếu xuất hiện trong bài.
  - Đánh chú thích chuẩn (`Hình X.Y`, `Bảng X.Y`) cho mọi hình và bảng rồi bấm `Update Field` để tự sinh **Mục lục**, **Danh mục Hình ảnh**, **Danh mục Bảng biểu**.
- [ ] Xuất bản `Final_Report_v1.docx` gửi lên nhóm lúc **21:00**.

#### Trần Đình Khương & Bùi Trần Tấn Phát (21:00 – 22:30 · Rà soát chéo toàn bộ Word)

- [ ] **Khương** đọc rà soát phần của **Phát** và **Thanh**; **Phát** đọc rà soát phần của **Khương** và **Thanh**; **Thanh** rà soát bố cục và tham chiếu chéo.
- [ ] Kiểm tra bắt buộc 7 lỗi hay bị trừ điểm nhất:
  1. Có sót tiểu mục nào trống trong Mục lục `1.1.1 → 5.2.2` không?
  2. Mọi hình/bảng có rõ chữ, có chú thích và có được nhắc trong văn bản không?
  3. Số liệu `44.829 / 44.536 / 26.271 / 115.636`, `115.546 (+90)`, `12.168 giờ`, `batch_id`, `silver_version`, `gold_version` có thống nhất 100% xuyên suốt từ Lời mở đầu đến Chương 5 không?
  4. Phần ánh xạ lớp API trong sơ đồ của giảng viên đã giải thích rõ chưa?
  5. Tỷ trọng BI/GRU có bị phình quá 15–20% số trang không?
  6. Bảng phân công có đủ tên 3 người, đồng đều và đúng phần demo không?
  7. Tài liệu tham khảo có đủ 3 link hướng dẫn của cô Minh Châu + nguồn dữ liệu Cảng vụ không?
- [ ] Ghi danh sách các mục cần chỉnh vào 1 checklist ngắn gửi cả nhóm trước **22:30**.

### Cổng đồng bộ 22:30 (Gate D4)
- [ ] Đã có `Final_Report_v1.docx` hoàn chỉnh 100% chương mục + hình ảnh thật + danh sách lỗi biên tập nhỏ để sửa dứt điểm sáng 27/12.

---

## NGÀY 5 — CHỦ NHẬT 27/12/2026 (DEADLINE — Nộp trước 18:00)

**Mục tiêu ngày 5:** Sửa xong 100% lỗi rà soát Word, chốt kịch bản và tổng duyệt Demo 3 người trên cụm thật, kiểm tra đủ 3 thành phần gói nộp theo hướng dẫn giảng viên và **nộp bài trước 18:00**.

---

### BUỔI SÁNG 27/12 (08:00 – 11:30 · Chốt Word bản cuối & Kịch bản Demo)

- [ ] **08:00 – 10:00 · Sửa dứt điểm lỗi rà soát Word (Cả 3 người phối hợp trực tiếp):**
  - Khương & Phát gửi bổ sung đoạn sửa/ảnh rõ hơn (nếu có) trước 09:00.
  - Thanh cập nhật toàn bộ vào `23110035_23110060_23110052_Final_Report.docx`, kiểm tra ngắt trang (không để tiêu đề nằm trơ cuối trang, không có bảng vỡ xấu), cập nhật lại Mục lục / Danh mục Hình / Danh mục Bảng (`Ctrl+A` → `F9`), xuất thêm 1 bản `.pdf` đọc lướt từ trang bìa đến trang cuối để chắc chắn không lỗi font tiếng Việt.
- [ ] **10:00 – 11:30 · Lập tệp lệnh Demo 15 phút (`docs/reports/demo-runbook.md`) cho 3 thành viên:**
  - **Khương (Phút 0–5 — Cụm 3 máy, Bronze & Benchmark):**
    1. Chạy `sudo docker node ls`, `hdfs dfsadmin -report`, `yarn node -list` và mở UI `9870` (2 DataNode sống) + `8088` (2 NodeManager `RUNNING` + lịch sử job `FINISHED/SUCCEEDED`).
    2. Show thư mục Bronze `/lakehouse/bronze/ship_schedule/20261222T212424_4fff9eb8/` (5 tệp, `hdfs fsck` `Live_repl=2`) và chạy lại `python3 -m ingestion --resume 20261222T212424_4fff9eb8 --hdfs` chứng minh không ghi đè.
    3. Mở nhanh bảng kết quả Benchmark CSV vs Delta (dung lượng + thời gian + scale 2×/5×).
  - **Phát (Phút 5–10 — Silver, Catalog & 4 cơ chế ACID):**
    1. Mở Spark SQL: chạy `SHOW TABLES IN ship_lakehouse;`, `SELECT activity_type, COUNT(*) FROM ship_lakehouse.silver_ship_events GROUP BY activity_type;`, `SELECT * FROM ship_lakehouse.ingestion_audit ORDER BY run_ts DESC LIMIT 5;`.
    2. Chạy `DESCRIBE HISTORY ship_lakehouse.silver_ship_events;` và đối chiếu **Time Travel** (`VERSION AS OF 0` vs version sau `MERGE INTO` ngày `2026-12-20`) trên đúng STT 72 (`tau_den`) & STT 27 (`tau_di_chuyen`), kèm truy vấn chứng minh 19 ngày khác cùng tháng `2026-12` không đổi.
    3. Chạy lệnh thử ghi sai kiểu dữ liệu (`dwt = "ABC"`) cho thấy **Schema Enforcement** lập tức chặn lỗi.
  - **Thanh (Phút 10–15 — Gold 12.168 giờ, Dashboard & Dự báo GRU):**
    1. Chạy Spark SQL trên 3 bảng Gold: chứng minh `COUNT(*) = 12168` cho `series_id = 'ALL'`, tổng lượt khớp `115.636`, và show một vài giờ rỗng có `event_count = 0` + cột `lag_1h, lag_24h, lag_168h, rolling_mean_24h`.
    2. Mở trình duyệt **Streamlit Dashboard**: tương tác trực tiếp bộ lọc Heatmap giờ × thứ, bảng xếp hạng tuyến (lượt & DWT), tra cứu tàu theo khung giờ/tuyến.
    3. Mở Tab **Dự báo & Cảnh báo tắc nghẽn**: chỉ rõ `gold_version` cố định, bảng `MAE`/`RMSE` GRU vs Naive Seasonal (168h), và các khung giờ vượt ngưỡng P90/P95.

---

### BUỔI CHIỀU 27/12 (13:30 – 18:00 · Tổng duyệt Demo, Đóng gói & Nộp bài)

- [ ] **13:30 – 15:00 · Tổng duyệt Demo 3 người trên cụm thật (Full Dress Rehearsal):**
  - Bật lại cụm 3 máy thật **`-p lakehouse-cluster`** (`HADOOP_NETWORK=hadoop-multi`) trên 3 Ubuntu (`dinhkhuong-master`, `xuanthanh-slave1`, `tanphat-slave2`) + `hms-postgres` + `hive-metastore` + Streamlit trước 13:30 (toàn bộ dữ liệu Bronze/Silver/Gold/HMS nằm sẵn trong volume `lakehouse-cluster_*` từ ngày 25/12, không cần chạy lại từ đầu!).
  - Bấm giờ chạy liền mạch 15 phút theo đúng `demo-runbook.md` (5 phút/người). Kiểm tra mượt màn hình share, cỡ chữ terminal đủ lớn để giảng viên đọc rõ.
  - Tập trả lời nhanh **8 câu hỏi phản biện trọng tâm** (cả 3 người đều nắm được câu trả lời cốt lõi):
    1. *Vì sao chọn Delta Lake thay vì Apache Iceberg hay Hudi?* (Tích hợp tự nhiên nhất với PySpark 3.5, có `_delta_log`, `MERGE INTO`, `Time Travel`, phù hợp bài toán batch cập nhật lịch theo ngày của đồ án.)
    2. *Vì sao phân vùng Silver theo `year_month` (17 thư mục) thay vì `schedule_date` (507 thư mục)?* (Tổng CSV chỉ ~21 MB; chia 507 thư mục tạo hàng nghìn tệp nhỏ gây tốn RAM NameNode và chậm metadata scan — vấn đề small files trên HDFS.)
    3. *Lớp API trong sơ đồ kiến trúc của giảng viên nằm ở đâu trong hệ thống của nhóm?* (Được hiện thực hóa qua giao diện Spark SQL + Hive Metastore Thrift `9083` và module `consumption/serving_client.py` phục vụ đọc Gold theo version cố định cho BI & GRU.)
    4. *Vì sao dữ liệu thực nghiệm có 115.636 mục, lệch +90 mục so với 115.546 trong proposal?* (Giải thích trung thực: mốc proposal tính trước khi thu thập CSV; 2 lần crawl độc lập ngày 22/12/2026 đều cho cùng 115.636 mục và kiểm tra đối chiếu nguồn khớp 100%; giữ cả 2 con số kèm chú thích rõ.)
    5. *Xử lý 183 dòng trùng khóa trong dữ liệu nguồn như thế nào?* (182 dòng thiếu hô hiệu; tách rõ 170 dòng khác tàu thật như `SA LAN TU HANH` khác DWT/chiều dài/đại lý để không xóa nhầm, và đánh dấu `is_exact_duplicate` + ghi audit cho 13 dòng giống hệt toàn bộ cột nguồn trừ STT.)
    6. *Nếu lịch ngày 20/12 thay đổi nội dung nhưng giữ nguyên 206 dòng thì làm sao phát hiện và cập nhật?* (Bronze nạp thành batch riêng có `batch_id`/`ingest_ts`; Silver dùng `MERGE INTO` theo `event_key` không chứa `agent`/`anchorage_to` nên nhận diện chính xác UPDATE cho STT 72 & STT 27 mà không đụng 19 ngày còn lại của `2026-12`.)
    7. *Làm sao bảo đảm bảng chuỗi thời gian Gold không mất giờ rỗng và mô hình GRU không bị rò rỉ dữ liệu tương lai?* (Sinh trục kín `sequence(...)` đúng `507 × 24 = 12.168` giờ rồi left-join điền 0; các biến lag/rolling dùng `ROWS BETWEEN ... PRECEDING AND 1 PRECEDING`; chia tập chặt theo thời gian; scaler & ngưỡng P90/P95 chỉ fit trên Train.)
    8. *Trong trường hợp cụm mất điện hoặc một DataNode chết thì sao?* (`dfs.replication = 2` trên 2 DataNode giúp mỗi block còn bản sao trên Slave còn lại; dữ liệu Docker lưu trên named volumes và PostgreSQL HMS lưu bền vững nên khởi động lại không mất bảng/metadata.)

- [ ] **15:00 – 16:30 · Kiểm tra nghiệm thu A–H & Đóng gói sản phẩm nộp bài:**
  - Chốt nhánh tích hợp lên GitHub, gắn tag `v1.0-submission`, kiểm tra `git status` sạch.
  - Kiểm tra **đủ 3 thành phần nộp bài** theo *Hướng dẫn giảng viên HKI 2026–2027*:
    1. **Báo cáo Word:** `23110035_23110060_23110052_Final_Report.docx` (rà lại đủ mục lục, bảng phân công, tài liệu tham khảo, ảnh sắc nét).
    2. **Bộ 3 tệp CSV demo:** `tau_den.csv`, `tau_roi.csv`, `tau_di_chuyen.csv` — chạy xác minh `python3 -m ingestion --resume 20261222T212424_4fff9eb8` và đối chiếu SHA-256 của 3 file trong gói nộp khớp 100% với `_manifest.json`.
    3. **Mã nguồn Project + Hướng dẫn tái hiện:** nén sạch thư mục repo thành `23110035_23110060_23110052_Lakehouse_Project.zip` (loại bỏ `.venv`, `__pycache__`, `.pytest_cache`, các batch crawl rác tạm trong `.pending/`, giữ nguyên `README.md`, `infra/`, `ingestion/`, `processing/`, `governance/`, `consumption/`, `docs/reports/demo-runbook.md` và `Dataset/` hoặc link rõ theo giới hạn dung lượng hệ thống nộp bài).
  - Rà soát từng tiêu chí **A, B, C, D, E, F, G, H** trong [spec.md](superpowers/spec.md) — tất cả phải ở trạng thái ĐẠT có minh chứng kèm theo!

- [ ] **16:30 – 18:00 · Nộp bài & Xác nhận (Trước hạn tối 27/12):**
  - Tải đầy đủ gói nộp lên hệ thống của môn học (kèm link GitHub tag `v1.0-submission` trong báo cáo/mô tả nộp bài nếu file ZIP có giới hạn dung lượng).
  - Tải ngược lại tệp vừa nộp từ hệ thống về máy khác mở kiểm tra file Word không bị hỏng, file ZIP giải nén được bình thường.
  - Chụp ảnh xác nhận đã nộp thành công gửi vào nhóm chat. **HOÀN TẤT TRƯỚC HẠN 27/12/2026!**
