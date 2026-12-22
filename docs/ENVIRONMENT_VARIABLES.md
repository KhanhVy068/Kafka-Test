# Cấu hình môi trường

| Target | Project Application mặc định | File Application | Overlay thêm sau bốn file cơ sở |
|---|---|---|---|
| local-single | nt132-kafka-test-4b | .env.test4b | Không |
| local-cluster | nt132-kafka-cluster | .env.cluster | distributed, cluster, streams |
| distributed | nt132-kafka | .env.vm | distributed, vm, streams |
| azure | nt132-kafka-azure | .env.azure | distributed, vm, streams |

Bốn file cơ sở lần lượt là docker-compose.yml, docker-compose.local.yml, docker-compose.cdc.yml và docker-compose.cdc.local.yml. Python tạo danh sách đối số, Bash đọc từng dòng. Chọn bằng `source scripts/select.sh TARGET [PROJECT] [FILE]`. File tùy chỉnh phải ở thư mục ứng dụng và khớp .env.tên. Không source file dotenv. Chọn lại trong từng terminal. Kiểm tra biến đã export từ phiên cũ vì Compose ưu tiên biến shell.

| Nhóm biến | Cách đặt |
|---|---|
| DEPLOYMENT_TARGET, STACK_MODE, STACK_ENV, COMPOSE_PROJECT_NAME | select.sh xuất tự động. STACK_MODE distributed cũng được dùng cho cluster local nằm ngoài Compose ứng dụng |
| KAFKA_CLUSTER_ID | ID KRaft riêng ổn định cho từng cụm. Hai VM cùng môi trường dùng cùng ID. Local giữ nguyên giá trị hiện có |
| KAFKA_BIND_IP, KAFKA_ADVERTISED_HOST | Cùng IPv4 riêng trên VM Kafka, loopback trên Windows |
| KAFKA_BROKER_1_PORT, KAFKA_BROKER_2_PORT, KAFKA_BROKER_3_PORT | Ba port khác nhau, mặc định 29091–29093 |
| KAFKA_NETWORK | Tên mạng dùng chung Kafka và Kafbat trên VM Kafka. Chỉ Application local-cluster mới nối mạng này |
| VM_KAFKA_BOOTSTRAP, KAFKA_BOOTSTRAP_SERVERS | Danh sách ba host:port, phân cách dấu phẩy. Overlay dùng VM_KAFKA_BOOTSTRAP cho mọi client |
| STREAMS_BOOTSTRAP_SERVERS | Trống để kế thừa VM_KAFKA_BOOTSTRAP. Nếu đặt phải cùng danh sách |
| CDC_REPLICATION_FACTOR, STREAMS_REPLICATION_FACTOR, STREAMS_MIN_ISR | 3, 3, 2 trên cluster. EXPECTED_TOPIC_RF=3 ở overlay. Min ISR được kiểm tra qua metadata và cấu hình topic |
| STREAMS_APPLICATION_ID, STREAMS_STATE_DIR, STREAMS_PROCESSING_GUARANTEE | nt132-inventory-consistency-v1, /state, exactly_once_v2. Không đổi khi restart |
| DISCREPANCY_THRESHOLD_MS, DISCREPANCY_CHECK_INTERVAL_MS | 10000, 1000 |
| KAFKA_VM_HOST, APPLICATION_VM_HOST | IP riêng của hai VM khác nhau. KAFKA_VM_HOST cũng là đích SSH cố định của Broker Control |
| CDC_CONNECT_PORT, KAFKA_CONNECT_URL | 28083 phía Application, URL HTTP riêng tương ứng trong Kafbat |
| KAFKA_BOOTSTRAP_SERVER | Biến số ít của Kafbat dùng broker1:19092,broker2:19092,broker3:19092 |
| DASHBOARD_BIND_HOST, DASHBOARD_PORT, KAFBAT_UI_PORT | 127.0.0.1, 18001, 8080. Giữ cùng port hai đầu tunnel cho kiểm tra Origin |
| BROKER_CONTROL_MODE | local trên cluster Windows, observe mặc định hai VM, ssh sau khi cài và xác minh |
| BROKER_SSH_IDENTITY, BROKER_KNOWN_HOSTS | Đường dẫn tuyệt đối ngoài repository trên VM Application. Không điền nội dung khóa |

Ba thư mục cluster-local, kafka-application và kafbat-ui có bộ file mẫu **riêng**. Không sao chép env ứng dụng chứa secret sang Kafka. Trong Application, bảy trường mật khẩu có hậu tố _PASSWORD thuộc Inventory, Stock View, PostgreSQL admin, Payment, Notification và hai CDC reader. Dùng connect_cluster.py cho lần tạo mới. Với môi trường cũ thiếu trường, đối chiếu template rồi bổ sung đúng trường còn thiếu. Không thay mật khẩu role đã tồn tại bằng cách tạo lại file.
