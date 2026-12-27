# NT132 Kafka | Hướng dẫn 

**Lần đầu chạy trên Windows, làm mục 1 và 2.** Từ lần thứ hai, chỉ cần mục 2. Muốn dùng hệ thống Azure của nhóm, chuyển thẳng đến mục 4.

Xem cách đọc lag, đối chiếu Kafbat và trình diễn năm Use Case trong [hướng dẫn Kafka Live Monitor](docs/KAFKA_LIVE_MONITOR.md).

| Bạn muốn làm gì? | Mở ở đâu? | Cần bật gì? |
|---|---|---|
| Chạy và sửa code cá nhân | Git Bash trên Windows | Docker Desktop |
| Dùng hệ thống chung | Hai cửa sổ Git Bash trên Windows | Tailscale và hai VM Azure |
| Thử nghiệm trên hai VM tự tạo | Terminal Ubuntu của từng VM | Hai VM và Docker Engine trên cả hai |
| Cập nhật bản demo chung | SSH vào VM phụ trách dịch vụ | Quyền triển khai của nhóm |

**Chọn máy trước, chọn cấu hình sau.** Mở Git Bash thì lệnh chạy trên Windows. SSH vào VM thì lệnh chạy trên VM đó. Lệnh `source scripts/select.sh` chỉ chọn cấu hình Application cho terminal hiện tại. Gõ `hostname` và `pwd` nếu chưa rõ mình đang đứng ở đâu.

## 1. Chuẩn bị Windows lần đầu

Cài Git Bash, Docker Desktop, Python, Node.js kèm npm và VS Code. Bật Docker Desktop, đợi Docker Engine sẵn sàng. Mở thư mục dự án có cả `kafka-infrastructure`, `kafka-application`, `kafka-streams` và `kafbat-ui`. Nhấp chuột phải trong thư mục và chọn **Open Git Bash here**.

Nếu đã có source, không cần clone lại. Nếu chưa có, trên GitHub chọn **Code → HTTPS**, sao chép URL rồi chạy `git clone URL_CUA_NHOM` với URL vừa lấy. Mở Git Bash trong thư mục vừa tải.

```bash
docker info
docker compose version
python --version
node --version
npm --version
ls
```

**Kiểm tra phiên bản source và cấu hình trước khi build.**

```bash
cat docs/DEPLOY_LOCAL.md
ls -a kafka-application/.env*
cat kafka-application/scripts/select.sh
```

- Dùng bản chuẩn hóa hỗ trợ `local-cluster`. Nếu script chỉ có `local` và `distributed`, lấy bản mới từ nhóm trước khi tiếp tục.
- Nếu thiếu `.env.cluster`, làm phần khởi tạo trong `docs/DEPLOY_LOCAL.md` của đúng phiên bản. File mẫu có thể còn thiếu mật khẩu. Kiểm tra hướng dẫn của `connect_cluster.py` trong repo. Không chép thông tin Azure vào máy cá nhân.
- Chạy các khối dưới đây lần lượt trong cùng cửa sổ. Nếu có lỗi, xử lý trước khi chạy khối tiếp theo.

## 2. Chạy Local Cluster trên Windows

### 2.1. Khởi động ba broker

Từ thư mục gốc dự án, chạy trong Git Bash.

```bash
cd kafka-infrastructure/cluster-local
python cluster.py up
python cluster.py quorum --wait 180
python cluster.py verify
```

Tiếp tục khi có `PASS: 3 controllers, 3 brokers` và bước kiểm tra topic thành công.

### 2.2. Chọn môi trường máy thật

```bash
cd ../../kafka-application
source scripts/select.sh local-cluster
```

Kiểm tra dòng kết quả có `local-cluster` và `.env.cluster`. Nếu mở cửa sổ khác, vào lại thư mục `kafka-application` và chọn lại môi trường.

### 2.3. Cài và build lần đầu

Bỏ qua mục này nếu đã build và chưa đổi code hoặc thư viện.

```bash
bash dashboard/backend/run.sh install
(cd dashboard/frontend && npm ci && npm run build)
(source scripts/stack.sh && LIMIT=1800 dc build)
```

Lệnh cuối build các dịch vụ có khai báo build trong cấu hình Compose đã chọn. Nếu thiếu image của tác vụ riêng, đối chiếu phần build trong `docs/DEPLOY_LOCAL.md`.

### 2.4. Chạy Application và kiểm tra dữ liệu

```bash
bash scripts/start.sh </dev/null
bash scripts/verify.sh </dev/null
python ../kafka-infrastructure/cluster-local/cluster.py verify --uc01
```

Nếu **database mới** báo `found 0/10 demo products`, tạo dữ liệu mẫu một lần rồi đợi CDC đồng bộ.

```bash
(source scripts/stack.sh && dc exec -T inventory python -m scripts.seed_demo_products)
bash scripts/verify.sh </dev/null
```

Kết quả cần có 9 topic demo, 15 partition, RF và ISR đều bằng 3. Hai connector cùng các task ở trạng thái RUNNING, Streams báo ready và Inventory khớp Stock View.

### 2.5. Mở hai giao diện

Vẫn ở `kafka-application`, chạy Kafbat trước, Dashboard sau.

```bash
(cd ../kafbat-ui && docker compose -p nt132-kafbat-local \
  --env-file .env.example -f docker-compose.yml \
  -f docker-compose.cluster.yml up -d)
bash dashboard/frontend/run.sh
```

Giữ terminal mở khi thấy Uvicorn chạy. Mở [Dashboard Local](http://127.0.0.1:18001/ui/) và [Kafbat Local](http://127.0.0.1:8080/).

| Trang | Nội dung kiểm tra |
|---|---|
| UC01 | Cập nhật tồn kho, dừng và bật lại Stock View Consumer để xem cảnh báo sai lệch và đồng bộ |
| UC02 | Gửi đơn Flash Sale và theo dõi lượng đơn còn chờ xử lý |
| UC03 | Theo dõi chuyển Leader và phục hồi ISR khi một broker dừng |
| UC04 | Phát lại sự kiện và đối chiếu kết quả |
| UC05 | Theo dõi phân phối kết quả thanh toán |

**Dừng Local** bằng Ctrl+C ở terminal Dashboard. Trong Docker Desktop → Containers, Stop lần lượt các nhóm Kafbat Local, Application Local và Kafka Cluster Local. Giữ lại volume để dùng dữ liệu lần sau.

## 3. Sửa code và đưa thay đổi lên GitHub

Từ thư mục gốc của bản Git, chạy `git status`. Nếu có thay đổi chưa lưu, xử lý chúng trước khi đổi nhánh. Ví dụ tạo nhánh sửa UC01 khi đang có thư mục làm việc sạch.

```bash
git switch main
git pull --ff-only origin main
git switch -c feature/uc01-dashboard
cd kafka-application
source scripts/select.sh local-cluster
```

Sửa code bằng VS Code. Chỉ chạy dòng tương ứng với phần đã sửa.

| Đã sửa | Lệnh trong kafka-application |
|---|---|
| React | `(cd dashboard/frontend && npm run build)` rồi tải lại trang |
| Dashboard Python | Dừng Dashboard bằng Ctrl+C rồi chạy `bash dashboard/frontend/run.sh` |
| Inventory | `(source scripts/stack.sh && LIMIT=1800 dc build inventory)` |
| Kafka Streams | `(source scripts/stack.sh && LIMIT=1800 dc build inventory-streams)` |

Sau khi build image, chạy lại `bash scripts/start.sh </dev/null` để áp dụng, rồi `bash scripts/verify.sh </dev/null`. Kiểm thử use case đã sửa. Ví dụ gửi thay đổi UC01 từ thư mục `kafka-application`.

```bash
git status
git add dashboard/frontend/src/Consistency.tsx
git diff --cached
git commit -m "Cập nhật giao diện đối chiếu tồn kho UC01"
git push -u origin HEAD
```

Thay đường dẫn và nội dung commit cho phù hợp. Tạo Pull Request vào main. Không đưa file môi trường thật, private key hoặc mật khẩu lên Git. Việc push chưa cập nhật hai VM Azure.

## 4. Tham gia mạng và sử dụng Azure

### 4.1. Mỗi thành viên làm một lần

1. Chấp nhận lời mời của nhóm, cài [Tailscale](https://tailscale.com/download) và đăng nhập đúng tài khoản đã được mời. Chọn mạng của nhóm. Vai trò Member là đủ.
2. Trong Git Bash trên Windows, tạo khóa riêng. Nếu đã có khóa cùng tên, giữ khóa cũ và bỏ qua lệnh tạo mới.
3. Gửi duy nhất dòng public key trong file `.pub` cho người quản trị. Nhận username Ubuntu và dấu vân tay SSH của từng VM để đối chiếu khi kết nối lần đầu.

```bash
mkdir -p ~/.ssh
ssh-keygen -t ed25519 -f ~/.ssh/nt132_key
cat ~/.ssh/nt132_key.pub
```

Quản trị viên cần cấp quyền TCP 22 qua Tailscale và cài public key vào đúng tài khoản trên cả hai VM. Quyền sửa code, quyền quản trị Docker và quyền bật VM Azure được cấp riêng.

### 4.2. Mỗi lần dùng Cloud

Người có quyền Azure mở **Virtual Machines**, Start `vm-kafka` rồi `vm-application`. Đợi khoảng 3–5 phút. Hệ thống đã cấu hình tự khởi động. Thành viên bật Tailscale và chạy `tailscale status`. Không cần bật Docker Desktop.

**Dừng Dashboard Local trước** để giải phóng cổng 18001. Thay `member2` bằng tài khoản được cấp trong cả hai lệnh.

**Git Bash 1 trên Windows · Kafbat**

```bash
ssh -N -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 \
  -i ~/.ssh/nt132_key -L 127.0.0.1:18080:127.0.0.1:8080 \
  member2@100.66.76.0
```

**Git Bash 2 trên Windows · Dashboard**

```bash
ssh -N -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 \
  -i ~/.ssh/nt132_key -L 127.0.0.1:18001:127.0.0.1:18001 \
  member2@100.125.115.2
```

Hai cửa sổ có thể im lặng vì `-N` chỉ mở đường hầm. Giữ cả hai mở. Truy cập [Dashboard Azure](http://127.0.0.1:18001/ui/) và [Kafbat Azure](http://127.0.0.1:18080/). Ctrl+C đóng từng đường hầm. Dữ liệu Cloud dùng chung, nên thống nhất trước khi dừng Consumer, dừng Broker hoặc chạy tải.

Muốn vào Terminal Ubuntu để làm việc, mở Git Bash khác và chạy một trong hai lệnh sau nếu tài khoản được cấp shell.

```bash
ssh -i ~/.ssh/nt132_key member2@100.66.76.0
ssh -i ~/.ssh/nt132_key member2@100.125.115.2
```

## 5. Hai máy ảo Ubuntu tự tạo

Đây là lựa chọn riêng cho nhóm thử nghiệm hạ tầng. Bật hai VM trong VirtualBox hoặc VMware, kiểm tra IP bằng `hostname -I` và Docker bằng `docker info` trên từng VM. Dùng IP riêng của hai VM vừa tạo trong các file `.env.vm`.

| Thứ tự | Máy và thư mục | Việc cần làm |
|---|---|---|
| 1 | VM Kafka · kafka-infrastructure/cluster-local | Chọn file môi trường và tên project của cụm VM, chạy up, quorum và verify |
| 2 | VM Application · kafka-application | Chọn target VM trong phiên bản đang dùng, chạy start.sh và verify.sh |
| 3 | VM Kafka · kafbat-ui | Dùng đúng mạng Docker của ba broker và URL Connect trên VM Application |
| 4 | VM Application · kafka-application | Chạy Dashboard rồi chuyển tiếp cổng qua SSH như mục 4 với địa chỉ của VM tự tạo |

Ví dụ cho **cụm VM mới** đã chuẩn bị file cấu hình. Nếu cụm đã có sẵn, dùng đúng tên project trong `docker compose ls -a` để tránh tạo cụm khác.

```bash
cd ~/Kafka-Test/kafka-infrastructure/cluster-local
python3 cluster.py up --env-file .env.vm --project nt132-cluster-vm
python3 cluster.py quorum --env-file .env.vm --project nt132-cluster-vm --wait 180
python3 cluster.py verify --env-file .env.vm --project nt132-cluster-vm
```

Trên VM Application, xem `scripts/select.sh` và `scripts/deployment.py` để lấy tên target tương ứng với `.env.vm`. Xác nhận đúng file sau khi chọn rồi chạy mục 2.4 với Python 3 trên Ubuntu. Lệnh kiểm tra cluster phải chạy tại VM Kafka kèm `--env-file .env.vm --project nt132-cluster-vm --uc01`. Mục này là hướng dẫn theo vai trò máy, chưa kiểm thử trên cặp VM tự tạo.

## 6. Cập nhật Cloud sau khi merge · Người phụ trách triển khai

Kết thúc phiên demo trước khi cập nhật. Đăng nhập đúng tài khoản triển khai trên VM liên quan. Trong `~/Kafka-Test`, kiểm tra `git status` và `git branch --show-current`. Khi ở main và không có thay đổi cục bộ, chạy `git pull --ff-only origin main`.

**VM Application** · Chọn Azure rồi build phần đã sửa theo mục 3. Ví dụ dưới đây áp dụng cho Inventory.

```bash
cd ~/Kafka-Test/kafka-application
source scripts/select.sh azure
(source scripts/stack.sh && LIMIT=1800 dc build inventory)
bash scripts/start.sh </dev/null
timeout -k 5s 90s bash scripts/verify.sh </dev/null
```

Nếu chỉ sửa giao diện React, build frontend rồi chạy `sudo systemctl restart nt132-dashboard`. Nếu chỉ sửa Dashboard Python, khởi động lại service sau khi cập nhật thư viện cần thiết.

**VM Kafka** · Chỉ áp dụng thay đổi hạ tầng sau khi xem xét tác động tới dữ liệu và broker. Kiểm tra theo đúng project Azure.

```bash
cd ~/Kafka-Test/kafka-infrastructure/cluster-local
python3 cluster.py quorum --env-file .env.azure --project nt132-cluster-azure --wait 180
python3 cluster.py verify --env-file .env.azure --project nt132-cluster-azure --uc01
```

Hai lệnh trên chỉ kiểm tra. Xem `docs/DEPLOY_AZURE.md` để áp dụng thay đổi cấu hình cụm. Sau khi nhóm dùng xong, người quản trị Stop hai VM trên Azure và kiểm tra trạng thái **Stopped (deallocated)**.

## 7. Xử lý nhanh khi gặp lỗi

| Dấu hiệu | Kiểm tra trước |
|---|---|
| Missing .env.azure | Gõ hostname. Chạy script Application trên vm-application, không chạy trong thư mục cùng tên ở vm-kafka |
| No running broker | Đối chiếu docker compose ls -a với tên project và file môi trường đã chọn |
| verify.sh đứng lâu | Chạy lại với chuyển hướng đầu vào như mục 2.4. Trên Ubuntu có thể dùng timeout như mục 6 |
| SSH báo Permission denied | Đối chiếu username, tên private key và public key đã đăng ký trên VM đó |
| Address already in use | Đóng tunnel cũ hoặc Dashboard Local đang giữ cùng cổng |
| UC03 Cloud chỉ cho quan sát | Nhờ người quản trị kiểm tra Broker Control và SSH giữa hai VM |

**Phạm vi xác minh** · Lệnh Local Cluster dựa trên báo cáo chuẩn hóa của nhóm. Hai VM Azure đã có log khởi động và kiểm tra thành công. Quy trình trên máy Windows mới chưa được chạy lại với bản Git hiện tại. Khi phiên bản khác nhau, đối chiếu tài liệu trong cùng bản source trước khi thay đổi cấu hình.
