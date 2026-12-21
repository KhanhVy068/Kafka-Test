# Triển khai Azure hoặc Ubuntu hai máy

Đây là quy trình **thực hiện thủ công**. Các lệnh giả định repo đã chứa mã mới ở cùng một commit. Điền URL Git và tên đăng nhập thật khi được hỏi. Không gắn token vào URL. Mở terminal riêng cho từng máy.

## 1. Chuẩn bị

**[AZURE PORTAL]** Kiểm tra rg-nt132-kafka ở East Asia, vnet-nt132-kafka, subnet-nt132, vm-kafka 10.0.0.4 và vm-application 10.0.0.5. Đối chiếu [NSG](NETWORK_PORTS.md) và ghi nhận địa chỉ SSH quản trị có thể truy cập từ Windows. IP riêng không tự trở thành địa chỉ truy cập từ Internet. Cần đường quản trị có sẵn như VPN hoặc jump host nếu không có đường trực tiếp. Xác minh fingerprint máy chủ qua kênh tin cậy.

**[WINDOWS - GIT BASH]** Dùng cấu hình SSH quản trị hiện có và chỉ kết nối thủ công sau khi xác minh máy đích. Giữ các biến bên dưới cho bước tunnel.

```bash
read -rp "SSH quản trị Kafka (user@host hoặc alias): " KADMIN
read -rp "SSH quản trị Application (user@host hoặc alias): " AADMIN
ssh "$KADMIN"
# Terminal khác, sau khi đặt AADMIN tương ứng
# ssh "$AADMIN"
```

**[AZURE VM KAFKA]** và **[AZURE VM APPLICATION]** Chạy trên từng VM mới, với tài khoản triển khai được phép dùng Docker. Không dùng tài khoản Broker Control để triển khai.

```bash
sudo apt-get update
sudo apt-get install -y python3 python3-venv openssh-client
docker info >/dev/null
docker compose version
docker buildx version
read -rp 'URL clone GitHub: ' REPO
git clone "$REPO" "$HOME/nt132"
cd "$HOME/nt132"
git rev-parse HEAD
```

So sánh hai mã commit. Dùng Docker Compose hỗ trợ !override (từ 2.24.4). Không clone chồng lên thư mục đã chứa env hoặc báo cáo. Nếu tài khoản không có quyền Docker, nhờ quản trị viên cấu hình quyền triển khai trước.

## 2. Kafka trước, Application sau

**[AZURE VM KAFKA]** Đặt hàm shell này trong mỗi terminal Kafka. Các lệnh tương đối chạy từ cluster-local.

```bash
cd "$HOME/nt132/kafka-infrastructure/cluster-local"
kafka_lab() { python3 cluster.py "$@" --env-file .env.azure --project nt132-cluster-azure; }
umask 077
if [ ! -e .env.azure ]; then
  cid=$(docker run --rm apache/kafka:4.1.2 /opt/kafka/bin/kafka-storage.sh random-uuid) &&
  [[ "$cid" =~ ^[a-zA-Z0-9_-]{22}$ ]] &&
  sed "s/^KAFKA_CLUSTER_ID=.*/KAFKA_CLUSTER_ID=$cid/" .env.azure.example > .env.azure
fi
grep '^KAFKA_CLUSTER_ID=' .env.azure
kafka_lab config
kafka_lab up
kafka_lab quorum --wait 180
kafka_lab topics
kafka_lab verify
```

Chỉ tạo ID nếu **cụm mới, chưa có volume**. Nếu mất env của cụm cũ, khôi phục cấu hình cũ trước. Sao chép duy nhất giá trị Cluster ID cho Application. Giữ nguyên node ID và project. Lệnh topics chỉ yêu cầu tạo sáu topic gốc khi thiếu. Application tạo thêm ba topic UC01.

**[AZURE VM APPLICATION]** Tạo file riêng chỉ cho lần triển khai mới. Dùng trình soạn thảo để đặt KAFKA_CLUSTER_ID giống bên Kafka, kiểm tra hai IP và danh sách broker, giữ BROKER_CONTROL_MODE=observe ban đầu.

```bash
cd "$HOME/nt132/kafka-application"
umask 077
python3 connect_cluster.py --target azure --apply
editor .env.azure
source scripts/select.sh azure
bash scripts/setup.sh
bash scripts/verify.sh
bash dashboard/backend/run.sh install
```

Nếu lệnh editor chưa có, dùng trình soạn thảo đang cài trên VM. Application dùng mạng Compose riêng. Không tạo external network Kafka trên máy này. Kiểm tra connector, task 0, Streams ready và P01–P10 trước khi mở Dashboard.

**[AZURE VM KAFKA]** Sau khi ứng dụng sẵn sàng, kiểm tra đủ chín topic.

```bash
kafka_lab verify --uc01
```

## 3. Dashboard và Kafbat

**[WINDOWS - GIT BASH]** Để tránh yêu cầu Node trên server, build giao diện bằng Node 22.12+ từ đúng commit tại root repo rồi chuyển riêng tài sản tĩnh. Không gửi thư mục cấu hình. Dùng bước này khi chủ dự án cho phép chuyển bản build.

```bash
(cd kafka-application/dashboard/frontend && npm ci && npm run build)
tar -C kafka-application/dashboard/frontend -czf "$TEMP/nt132-ui.tar.gz" dist
scp "$TEMP/nt132-ui.tar.gz" "$AADMIN:nt132-ui.tar.gz"
```

**[AZURE VM APPLICATION]** Chạy một worker duy nhất. Nếu dùng Node phù hợp trên VM có thể thay bước chuyển và giải nén bằng `(cd dashboard/frontend && npm ci && npm run build)`.

```bash
cd "$HOME/nt132/kafka-application"
tar -xzf "$HOME/nt132-ui.tar.gz" -C dashboard/frontend
source scripts/select.sh azure
bash dashboard/frontend/run.sh
```

Giữ terminal mở hoặc dùng tmux do quản trị viên quản lý. Terminal khác trên VM này chạy `cd "$HOME/nt132/kafka-application" && source scripts/select.sh azure && bash dashboard/backend/run.sh verify`.

**[AZURE VM KAFKA]** Kafbat dùng mạng broker nội bộ và Connect qua IP riêng máy Application.

```bash
cd "$HOME/nt132/kafbat-ui"
cp -n .env.azure.example .env.azure
kafbat_lab() { docker compose -p nt132-kafbat-azure --env-file .env.azure -f docker-compose.yml -f docker-compose.cluster.yml "$@"; }
kafbat_lab config -q
kafbat_lab up -d
curl -fsS http://10.0.0.5:28083/connectors
curl -fsS http://127.0.0.1:8080/api/clusters
```

**[WINDOWS - GIT BASH]** Chạy mỗi tunnel trong terminal riêng đã đặt biến tương ứng. Nếu local đang chiếm cổng, ưu tiên chuyển DASHBOARD_PORT và KAFBAT_UI_PORT trong env VM và dùng cùng số cổng ở hai đầu. Điều chỉnh lệnh theo thực tế.

```bash
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:18001:127.0.0.1:18001 "$AADMIN"
# Terminal khác
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:8080:127.0.0.1:8080 "$KADMIN"
```

Mở [Dashboard](http://127.0.0.1:18001/ui/) và [Kafbat](http://127.0.0.1:8080/). Xác minh đúng project, ba broker, leader, ISR, sáu nhóm và hai connector. Connect REST chỉ phục vụ nội bộ. Với observe, UC03 hiển thị metadata và khóa các nút điều khiển.

## 4. Bật UC03 SSH có giới hạn

Chỉ cài trên lab riêng sau khi quản trị viên đã duyệt mã nguồn helper và cấu hình mạng. Dùng một cặp khóa **mới** chỉ cho tính năng này. Không dùng lại khóa quản trị. Các lệnh sau là hướng dẫn, chưa được thực thi trên Azure.

**[AZURE VM APPLICATION]** Chạy bằng đúng người sẽ mở Dashboard. Giữ khóa riêng ngoài repo, giới hạn quyền đọc. Client dùng BatchMode, không dùng agent, nên cần cơ chế cấp khóa phi tương tác được quản trị viên chấp thuận.

```bash
install -d -m 700 "$HOME/.nt132-control"
test -e "$HOME/.nt132-control/id" || ssh-keygen -t ed25519 -f "$HOME/.nt132-control/id" -C nt132-broker-control
cat "$HOME/.nt132-control/id.pub"
```

**[AZURE VM KAFKA]** Chuyển **chỉ dòng public key .pub** bằng kênh quản trị tin cậy vào $HOME/nt132-control.pub. Kiểm tra fingerprint với bên Application. Lấy host public key Kafka qua phiên quản trị đã xác minh.

```bash
cd "$HOME/nt132/kafka-infrastructure/cluster-local"
cid=$(sed -n 's/^KAFKA_CLUSTER_ID=//p' .env.azure)
ssh-keygen -lf "$HOME/nt132-control.pub"
sudo bash ../broker-control/install.sh nt132-cluster-azure "$cid" 10.0.0.5 "$HOME/nt132-control.pub"
sudo systemctl status nt132-recover.timer --no-pager
sudo ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub
sudo cat /etc/ssh/ssh_host_ed25519_key.pub
```

Installer từ chối ghi đè tài khoản hoặc cấu hình đã có. Tài khoản hệ thống nt132-control không thuộc nhóm docker. authorized_keys do root quản lý, khóa có from theo IP nguồn, restrict và forced command. Sudo chỉ chạy helper không đối số. Helper dùng JSON giới hạn, kiểm tra nhãn Compose, node, Cluster ID, quorum, ISR, leader orders.created và khóa độc quyền trên VM Kafka. Chỉ cho phép phục hồi khi token, container ID và thời điểm thoát khớp. Timer chạy mỗi khoảng 15 giây, thử phục hồi sau hạn 240 giây tính từ trước khi dừng. Không tự khởi động container khác hoặc dừng bởi quản trị viên.

**[AZURE VM APPLICATION]** Dán dòng host public key Kafka đã xác minh. Kiểm tra lại fingerprint trước khi bật SSH. Dùng đường dẫn tuyệt đối trong env, không dùng dấu ngã hoặc biến shell.

```bash
read -rp 'Host public key Kafka đã xác minh: ' PUB
printf '10.0.0.4 %s\n' "$PUB" > "$HOME/.nt132-control/known_hosts"
chmod 600 "$HOME/.nt132-control/id" "$HOME/.nt132-control/known_hosts"
ssh-keygen -lf "$HOME/.nt132-control/known_hosts"
cd "$HOME/nt132/kafka-application"
realpath "$HOME/.nt132-control/id" "$HOME/.nt132-control/known_hosts"
editor .env.azure
```

Đặt BROKER_SSH_IDENTITY và BROKER_KNOWN_HOSTS theo hai đường dẫn, BROKER_CONTROL_MODE=ssh. Tắt Dashboard cũ khi không có demo rồi chạy lại. Kiểm tra qua `curl -fsS http://127.0.0.1:18001/api/v1/uc03/check`. Chỉ tiếp tục khi READY. Nếu thiếu quyền hoặc sai host key, giữ observe. Không tắt StrictHostKeyChecking. Xem [OpenSSH authorized_keys](https://man.openbsd.org/sshd) và [kiểm tra host key](https://man.openbsd.org/ssh_config).

## 5. Restart, shutdown và Ubuntu không dùng Azure

**[AZURE PORTAL]** Bật Kafka trước. Nếu địa chỉ riêng đã đổi, cập nhật đồng bộ các env, giới hạn nguồn SSH, host key và NSG trước khi chạy. Không tạo Cluster ID mới.

**[AZURE VM KAFKA]** Khai báo lại hàm kafka_lab ở đúng thư mục, chạy `kafka_lab up && kafka_lab quorum --wait 180 && kafka_lab verify`.

**[AZURE PORTAL]** Bật Application.

**[AZURE VM APPLICATION]** Chạy trong kafka-application.

```bash
source scripts/select.sh azure
bash scripts/start.sh && bash scripts/verify.sh && bash dashboard/frontend/run.sh
```

**[AZURE VM KAFKA]** Chạy kafka_lab verify --uc01 rồi khai báo lại kafbat_lab trong kafbat-ui và chạy kafbat_lab up -d. Mở lại hai tunnel Windows. Container có restart policy có thể tự khởi động khi Docker lên, luôn kiểm tra readiness.

**Dừng an toàn.** Kết thúc demo, kiểm tra không còn recovery đang chờ, Consumer hoạt động, đủ ISR. Dừng Kafbat bằng kafbat_lab stop trên Kafka. Dừng Dashboard bằng Ctrl+C và chạy bash scripts/stop.sh trong terminal đã chọn azure ở Application. Tiếp đó chạy kafka_lab stop ở thư mục cluster-local trên Kafka. Trên Portal deallocate Application trước Kafka. Giữ lại disk, cấu hình, volume và báo cáo.

**Ubuntu distributed.** Dùng cùng các bước, bỏ phần Portal. Thay .env.azure bằng .env.vm và .env.azure.example bằng .env.vm.example ở cả ba thư mục. Đổi project thành nt132-cluster-distributed và nt132-kafbat-distributed, tùy chọn --target distributed và select.sh distributed. Application mặc định dùng nt132-kafka. Đặt IP riêng thật trong tất cả danh sách bootstrap, bind, URL Connect, giới hạn from và known_hosts. Không dùng lại file VM một broker cũ mà chưa đối chiếu template, RF, ID và dữ liệu.
