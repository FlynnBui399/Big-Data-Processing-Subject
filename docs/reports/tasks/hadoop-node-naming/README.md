# Đồng bộ tên ba node Hadoop

Đã thêm Dockerfile, Docker Compose và cấu hình HDFS/YARN tại [infra/hadoop](../../../../infra/hadoop/README.md), dùng trực tiếp `dinhkhuong-master`, `xuanthanh-slave1` và `tanphat-slave2` trên ba máy.

Mỗi máy chạy một service trên mạng Docker overlay `hadoop-multi` với một volume riêng. Image `ship-schedule-hadoop:3.4.3` đã build thành công từ Ubuntu 24.04, Java 11 và tarball Hadoop đã kiểm tra SHA-512. [Log build](evidence/docker-build.log)

Trên một Docker Engine, cụm thử ghi nhận `Live datanodes (2)`, hai NodeManager `RUNNING` và job WordCount qua YARN trả `Hadoop 1`, `Hello 2`, `World 1`. `fsck` báo `HEALTHY`, ba block thử đều có hai bản sao. Các tài nguyên thử đã được dọn sau khi kiểm tra. [Log chạy cụm thử](evidence/docker-smoke.log)

Kiểm tra cú pháp Bash, Compose, XML và hostname đạt. Bộ kiểm thử Ingestion đạt 9/9 và batch hiện có đọc lại đủ 507 ngày. [Kiểm tra cấu hình](evidence/docker-config-checks.txt) · [Kiểm thử Ingestion](evidence/ingestion-tests.txt) · [Kiểm tra batch](evidence/ingestion-batch.txt)

Mốc còn lại là chạy trên ba máy vật lý qua Tailscale và overlay. Kết quả runtime ở trên dùng ba container trên một máy.

- [Đặc tả](superpowers/spec.md)
- [Kế hoạch](superpowers/plan.md)
- [Hồ sơ quy trình và kiểm tra](evidence/workflow.md)
- [SHA-256 của cấu hình và bằng chứng](evidence/sha256.txt)
