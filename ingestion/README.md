# Ingestion lịch tàu Cảng vụ Hàng hải TP.HCM

Pipeline thu thập ba bảng lịch tàu theo ngày, kiểm tra từng đợt và tùy chọn nạp vào Bronze trên HDFS. Nếu đã có repo và cần dùng dữ liệu cho bước tiếp theo, mở [Dataset/](../Dataset/) để lấy ba CSV của đợt 507 ngày. [Thông tin bộ dữ liệu và cách đọc](../README.md#dữ-liệu-dùng-chung)

## Chạy từ thư mục gốc

Mở terminal tại thư mục gốc `Big-Data-Processing-Subject`, nơi có `README.md` và `ingestion/`. Các lệnh dưới đây dùng PowerShell và Python 3.10 trở lên. Trên Linux dùng `python3` thay cho `py`.

Nếu terminal đang ở `ingestion/`, chạy `cd ..` trước các lệnh bên dưới.

### Kiểm tra đợt 507 ngày có sẵn trong repo

Sau khi cài thư viện, chạy lệnh sau để kiểm tra các tệp của [đợt 20261222T212424_4fff9eb8](staging/20261222T212424_4fff9eb8/) và xem số dòng từng bảng. Lệnh này dùng dữ liệu đã tải cùng repo.

```powershell
py -m pip install -r ingestion/requirements.txt
py -m ingestion --resume 20261222T212424_4fff9eb8
```

Thêm `--hdfs` vào cuối lệnh thứ hai để nạp chính đợt này lên Bronze khi cụm HDFS đang chạy.

### Demo một ngày

```powershell
py -m ingestion --start 2026-12-20
```

Đối chiếu kết quả với ngày 20/12/2026 trên [bảng kế hoạch điều động tàu của Cảng vụ TP.HCM](https://cangvuhanghaitphcm.gov.vn/index.aspx?page=shipschedule&cat=3146). Đợt mẫu có 88 lượt đến, 65 lượt rời và 53 lượt di chuyển. Mỗi dòng là một hoạt động dự kiến. Một tàu có thể xuất hiện nhiều lần.

### Nạp lên HDFS

Máy chạy pipeline cần có Java, lệnh `hdfs` và cấu hình `fs.defaultFS` trỏ tới cụm đang chạy. Kiểm tra cụm, nạp lại chính đợt demo rồi liệt kê tệp.

```powershell
hdfs dfsadmin -report
$batchId = Read-Host "Nhập mã Batch mà lệnh demo vừa in"
py -m ingestion --resume $batchId --hdfs /lakehouse/demo/ship_schedule
hdfs dfs -ls "/lakehouse/demo/ship_schedule/$batchId"
```

### Tải cả khoảng ngày của proposal

```powershell
py -m ingestion --start 2025-08-01 --end 2026-12-20 --hdfs
```

Bỏ `--hdfs` để chỉ ghi dữ liệu cục bộ. Lệnh `py -m ingestion --hdfs` lấy lịch hôm nay theo giờ Việt Nam, có thể dùng làm lệnh chạy định kỳ. Mỗi lần tải mới tạo một `batch_id` và lấy `ingest_ts` tại thời điểm bắt đầu đợt.

- Khi tải bị gián đoạn, chạy `py -m ingestion --resume MA_DOT --hdfs` với `MA_DOT` là mã đã in trên terminal. Các ngày đã tải đủ ba bảng được lưu trong `ingestion/staging/.pending/`. Nếu HDFS tạm ngừng, lệnh này dùng lại các CSV đã tạo.
- Khi lịch được điều chỉnh, chạy lại với `--start` và `--end` tương ứng để tạo đợt mới. Bronze giữ lịch sử từng đợt. Bước xử lý Silver sẽ hợp nhất lịch điều chỉnh.

## Luồng dữ liệu và mã nguồn

1. [Điều phối](__main__.py) và [lưu tiến độ](pipeline/collect.py) theo ngày. [Crawler](crawler/crawl_lich_tau.py) dùng `requests.Session` để mở biểu mẫu ASP.NET và gửi ngày cần xem. `lxml` đọc HTML, kiểm tra ngày trên tiêu đề và ô chọn ngày, sau đó lấy ba bảng.
2. [Kiểm tra dữ liệu](validation/audit.py) đối chiếu các cột, STT và số dòng của từng ngày với CSV đọc lại. Thiếu một nhóm hoặc sai ngày sẽ dừng việc công bố đợt. Dòng thiếu trường, sai định dạng giờ hoặc nghi trùng khóa được giữ trong CSV và đánh dấu trong nhật ký.
3. [Nạp HDFS](hdfs_loader/bronze.py) tải vào thư mục tạm, đọc lại các tệp và đối chiếu SHA-256 trước khi đổi tên thư mục. Khi chạy lại cùng mã đợt, pipeline kiểm tra dữ liệu đã có. Nếu khác nội dung, pipeline báo lỗi.

## Tệp đầu ra

Mở [ingestion/staging/](staging/) trên máy rồi chọn thư mục có mã `batch_id` mà terminal đã in. Với `--hdfs`, bản sao trên HDFS nằm tại `/lakehouse/bronze/ship_schedule/<batch_id>/` theo mặc định. Git theo dõi năm tệp của đợt dùng chung và bỏ qua các đợt khác. Lệnh `--resume` cần thư mục đợt đã có trên máy, kèm tệp kiểm tra hoặc tiến độ trong `.pending/`.

Mỗi đợt hoàn tất có ba CSV và hai tệp kiểm tra. Bảng dưới đây đối chiếu bản dùng chung `20261222T212424_4fff9eb8` với bảng 1 của proposal.

| Tệp | Cột giờ | Dữ liệu dùng chung | Mốc trong proposal |
| --- | --- | --- | --- |
| [tau_den.csv](../Dataset/tau_den.csv) | Dự kiến đến VT | 44.829 dòng, 3.160 mục lúc 10h | 44.799 dòng, 3.160 mục lúc 10h |
| [tau_roi.csv](../Dataset/tau_roi.csv) | Dự kiến rời SG | 44.536 dòng, 2.854 mục lúc 13h | 44.508 dòng, 2.851 mục lúc 13h |
| [tau_di_chuyen.csv](../Dataset/tau_di_chuyen.csv) | Giờ dời | 26.271 dòng, 1.719 mục lúc 10h | 26.239 dòng, 1.718 mục lúc 10h |

- `_manifest.json` ghi nguồn, mã đợt, số dòng theo ngày, giờ cao điểm và SHA-256 của các tệp. Khi chạy đủ khoảng ngày của proposal, `proposal_match` cho biết từng bảng có khớp cả ba chỉ tiêu hay không.
- `_audit.jsonl` ghi một dòng JSON cho từng mục cần rà soát, tra theo ngày, bảng và STT.

Các CSV dùng UTF-8 BOM, giữ 14, 13 và 14 cột nguồn tương ứng, thêm `Ngày lịch`, `batch_id` và `ingest_ts`. Mốc đối chiếu lấy từ bảng 1 của proposal. Nếu Cảng vụ điều chỉnh lịch, pipeline báo chênh lệch và giữ dữ liệu vừa thu thập.

Khóa kiểm tra trùng trong cùng ngày và cùng nhóm gồm hô hiệu (dùng tên tàu khi trống), giờ hoạt động, tuyến luồng và vị trí neo đậu. Với tàu di chuyển, khóa gồm cả vị trí đi và đến. `duplicate_of_stt` chỉ tới dòng đầu tiên trùng khóa. `missing_fields` liệt kê các ô trống, kể cả khi lịch không ghi tàu lai.

Chạy kiểm thử ngoại tuyến bằng `py -m unittest discover -s ingestion/tests -v`.
