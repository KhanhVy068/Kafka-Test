# NT132 · Inventory consistency

Dịch vụ Java 21 đọc hai topic Debezium JSON không bọc schema, chuẩn hóa khóa product_id và so sánh hai KTable theo tồn kho và version. Dùng Kafka Streams 4.1.2, RocksDB và Wall-clock Punctuation. Không truy cập PostgreSQL hoặc Docker API.

Tại root repository, chạy `docker build --target build -t nt132-streams-test ./kafka-streams` để biên dịch và chạy TopologyTest trong Maven. Khi có JDK và Maven cũng có thể dùng `cd kafka-streams && mvn test`.

Cấu hình runtime và volume nằm trong `kafka-application/docker-compose.streams.yml`. Health nội bộ dùng GET /status và GET /ready trên cổng 7070. Giữ nguyên application ID, số partition và thư mục state giữa các lần khởi động. Không dùng chung thư mục state cho hai instance.

Xem [hướng dẫn triển khai, khôi phục và đối soát](../HUONG_DAN_GIAI_DOAN_12.md).
