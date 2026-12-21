# Windows 10/11 · Git Bash

Mở Docker Desktop ở chế độ Linux containers. Dùng Python 3.11 trở lên, Git Bash, Node 22.12+ và Compose có !override. Các lệnh bắt đầu tại root repository. Không chạy hai Dashboard cùng project. Với máy đang có dữ liệu, giữ nguyên .env.cluster, project, mạng và volume.

## Khởi động hoặc cập nhật

```bash
cd kafka-infrastructure/cluster-local
python cluster.py config
python cluster.py up
python cluster.py quorum --wait 180
# Chỉ khi lab mới thiếu sáu topic gốc
# python cluster.py topics
python cluster.py verify
cd ../../kafka-application
source scripts/select.sh local-cluster
# Cú pháp cũ tương đương
# source scripts/select.sh distributed nt132-kafka-cluster .env.cluster
```

Máy mới có volume trống mới chạy `python connect_cluster.py --target local-cluster --apply` và `bash scripts/setup.sh`. Đừng sinh secret thay thế nếu mất file env của volume cũ. Khi nhận mã mới, build trong thời gian bảo trì sau khi kết thúc demo và dừng Dashboard cũ bằng Ctrl+C.

```bash
bash dashboard/backend/run.sh install
(cd dashboard/frontend && npm ci && npm run build)
# Chỉ cần khi cập nhật image ứng dụng hoặc Java
(source scripts/stack.sh && LIMIT=1800 dc build inventory inventory-streams)
```

Sau khi bật lại máy, bỏ qua bước build nếu không đổi mã. Trong terminal đã chọn local-cluster, chạy tiếp.

```bash
bash scripts/start.sh
bash scripts/status.sh
bash scripts/verify.sh
python ../kafka-infrastructure/cluster-local/cluster.py verify --uc01
(cd ../kafbat-ui && docker compose -p nt132-kafbat-local --env-file .env.example -f docker-compose.yml -f docker-compose.cluster.yml up -d)
bash dashboard/frontend/run.sh
```

Mở [Dashboard](http://127.0.0.1:18001/ui/) và [Kafbat](http://127.0.0.1:8080). Trong terminal thứ hai ở kafka-application, chọn lại target và chạy `bash dashboard/backend/run.sh verify`. Dashboard dùng URL tương đối và WebSocket cùng origin.

## Local một broker

Chọn `source scripts/select.sh local-single`. Mặc định là nt132-kafka-test-4b và .env.test4b. Máy mới dùng `python connect_cluster.py --target local-single --apply` và setup.sh. Máy đã có dữ liệu dùng start.sh. Không khởi động cluster-local. Chế độ này dùng broker:9092 nội bộ, không có Streams hai nguồn hoặc failover ba broker. Tránh chạy đồng thời các lab trùng cổng.

## Dừng

Kết thúc demo, chờ khôi phục và kiểm tra ISR. Dừng Dashboard rồi chạy từ kafka-application với đúng target.

```bash
(cd ../kafbat-ui && docker compose -p nt132-kafbat-local --env-file .env.example -f docker-compose.yml -f docker-compose.cluster.yml stop)
bash scripts/stop.sh
python ../kafka-infrastructure/cluster-local/cluster.py stop
```

Với local-single chỉ dừng Dashboard và chạy stop.sh.
