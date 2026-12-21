# Kafbat UI

## Docker Desktop

Trong thư mục `kafbat-ui`, chạy sau khi mạng cluster đã tồn tại.

```bash
docker compose -p nt132-kafbat-local --env-file .env.example -f docker-compose.yml -f docker-compose.cluster.yml up -d
```

Mở http://127.0.0.1:8080 và kiểm tra Brokers, Topics, Consumers và Kafka Connect.
Overlay sử dụng DNS Docker và REST nội bộ của Connect.

## VM và cloud

Kafbat chạy trên VM Kafka, dùng cả hai file Compose và mạng của cluster **trên chính VM này**. Đặt KAFKA_CONNECT_URL theo IP riêng của VM Application. Dùng SSH tunnel đến cổng loopback. Xem [triển khai hai VM](../docs/DEPLOY_AZURE.md).
