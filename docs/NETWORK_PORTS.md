# Cổng và mạng nội bộ

| Đích TCP | Nguồn được phép | Mục đích |
|---|---|---|
| Hai VM 22 | IP quản trị đã duyệt /32 hoặc mạng quản trị | SSH và tunnel |
| Kafka 22 | IP riêng Application /32 | Chỉ cần khi bật UC03 SSH |
| Kafka 29091, 29092, 29093 | IP riêng Application /32 | Listener HOST của broker 1, 2, 3 |
| Application 28083 | IP riêng Kafka /32 | Kafbat đọc Connect REST |
| Kafka 127.0.0.1:8080 | Loopback, tunnel | Kafbat |
| Application 127.0.0.1:18001 | Loopback, tunnel | Dashboard, REST và WS |
| Kafka 19092, 9093 | Mạng Docker của Kafka | INTERNAL, CONTROLLER |
| Kafka 9092 | Container broker | HOST được ánh xạ thành ba cổng riêng |
| Application 5432, 8083, 7070 | Mạng Docker Application | PostgreSQL, Connect, Streams |

Trên Azure, IP Kafka là 10.0.0.4, IP Application là 10.0.0.5. Ở Windows cluster, ba port broker và Connect chỉ bind loopback. Stock View PostgreSQL cũ dùng loopback 25433. Overlay hai VM bỏ publish PostgreSQL.

## NSG đề xuất

Xem Effective security rules của cả subnet và NIC. Ví dụ dùng priority 100 cho SSH quản trị, 110 cho SSH điều khiển, 120 cho ba cổng Kafka, 130 cho Connect, đúng nguồn và đích trong bảng. Sau các allow, đặt deny từ các nguồn khác đến những cổng trên và cổng quản trị trước AllowVNetInBound mặc định. Nếu NSG chung subnet, ghi chính xác IP đích từng VM. Rà soát cả outbound và firewall hệ điều hành. Giữ phiên quản trị dự phòng, xác minh tunnel trước khi siết quyền. Không tự động áp rule từ repository.

Không cấp Internet inbound cho Kafka, Controller, Connect, PostgreSQL, Dashboard, Kafbat, Docker API hoặc Streams. Cấu hình hiện tại dùng PLAINTEXT trong mạng lab. Connect REST có quyền thay đổi connector nên cần giới hạn cả nguồn nội bộ. Không dùng mô hình này cho dữ liệu production chưa có xác thực và mã hóa.

Tham khảo [quy tắc NSG và thứ tự ưu tiên của Azure](https://learn.microsoft.com/en-us/azure/virtual-network/network-security-groups-overview).
