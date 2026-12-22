# UC03 · Chuyển Leader và khôi phục ISR

## Chạy trên Minato

Dùng Git Bash tại thư mục gốc. Khi thiết lập mới, thực hiện [hướng dẫn local](DEPLOY_LOCAL.md) trước. Không tạo lại tệp môi trường khi đã có dữ liệu. Nếu cổng 18001 đang chuyển tiếp tới Azure, dành cổng 18002 cho cụm local.

```bash
cd kafka-application
source scripts/select.sh local-cluster
export DASHBOARD_PORT=18002
bash dashboard/frontend/run.sh
```

1. Mở [UC03 local](http://127.0.0.1:18002/ui/#3). Kiểm tra tên project ở cuối trang là `nt132-kafka-cluster`.
2. Chọn **Kiểm tra hệ thống**. Chờ **Hệ thống sẵn sàng**. Ghi nhận Leader của partition mục tiêu, ba broker hoạt động và ISR 3/3.
3. Chọn **Tự động**, P0, 300 đơn, 3 đơn/giây và thời gian dừng 25 giây. Nhấn **Bắt đầu demo** một lần. Thời gian phát dự kiến khoảng 100 giây để quan sát cả lúc broker dừng. Mỗi phiên tạo mã riêng. Khi để trống, tồn kho bằng số đơn nhân số lượng mỗi đơn. Ngưỡng tự động là 10% tổng đơn, làm tròn xuống, tối thiểu 1 và tối đa 100 ACK.
4. Theo dõi Leader cũ và mới, hai broker còn hoạt động, ISR 2/3. ACK và số đơn đã xử lý cần tiếp tục tăng khi broker dừng. Có thể có khoảng chờ bầu Leader. Với chế độ thủ công, chỉ dừng Leader của partition đã chọn trong lúc phát đơn. Hết thời gian dừng, hệ thống yêu cầu khởi động lại.
5. Đợi đối soát. Chỉ kết luận thành công khi kết quả PASS, cụm có ba broker, ISR 3/3, không thiếu hay trùng ID và tồn kho khớp Stock View. Leader sau phục hồi có thể khác Leader ban đầu. Giữ Dashboard chạy tới khi xác nhận phục hồi.

## Triển khai Azure trong thời gian nhóm đã thống nhất

Người được cấp quyền triển khai thực hiện sau khi PR vào main. Dùng Tailscale để SSH tới hai VM bằng tài khoản được cấp. Tài khoản chạy dịch vụ trên máy của nhóm là `azureuser`. Thư mục triển khai hiện tại là `~/Kafka-Test`. Không dùng khóa của thành viên khác. Tách kết nối quản trị với kết nối Broker Control nội bộ.

Trên mỗi VM có mã cần cập nhật, kiểm tra nhánh và thay đổi chưa lưu trước khi kéo main. Nếu có thay đổi riêng, dừng để đối chiếu. Không reset volume, topic, offset hay Cluster ID.

```bash
cd ~/Kafka-Test
git status --short --branch
git switch main
git pull --ff-only origin main
git rev-parse --short HEAD
```

**Kích hoạt lần đầu.** Làm theo [mục 4 của hướng dẫn Azure](DEPLOY_AZURE.md#4-bật-uc03-ssh-có-giới-hạn), thay đường dẫn dự án `$HOME/nt132` bằng `$HOME/Kafka-Test`. Chỉ cài helper sau khi quản trị viên duyệt. Dùng khóa chuyên dụng của dịch vụ Dashboard. Trên VM Kafka, xác minh IP nguồn của VM Application và fingerprint khóa công khai trước khi cài. Kiểm tra `systemctl is-active nt132-recover.timer`. Trên VM Application, xác minh host key qua kênh quản trị và điền đường dẫn tuyệt đối cho `BROKER_KNOWN_HOSTS`, `BROKER_SSH_IDENTITY` ngoài repo. Chỉ sau đó đổi `BROKER_CONTROL_MODE` từ `observe` sang `ssh` trong `.env.azure`. Không commit cấu hình riêng. Không cần khởi động lại cụm Kafka khi chỉ thay Dashboard.

**VM Application** · Khi không còn phiên demo hoặc yêu cầu phục hồi đang chờ, cập nhật Dashboard.

```bash
cd ~/Kafka-Test/kafka-application
source scripts/select.sh azure
(cd dashboard/frontend && npm ci && npm run build) && sudo systemctl restart nt132-dashboard
systemctl is-active nt132-dashboard
timeout -k 5s 90s bash scripts/verify.sh </dev/null
curl -fsS http://127.0.0.1:18001/api/v1/uc03/check
```

Chờ bộ theo dõi nhận đủ metadata rồi kiểm tra lại nếu vừa khởi động. Phải nhận `READY` trước khi chạy trên lab Azure. Nếu Kafka ONLINE nhưng Broker Control chỉ quan sát, kiểm tra chế độ điều khiển, agent, SSH nội bộ, quorum và Cluster ID. Nếu có yêu cầu phục hồi, kiểm tra watchdog và biên nhận của phiên, không xóa biên nhận. Nếu chưa xác minh được kết nối, giữ `observe` và khởi động lại Dashboard sau khi phiên đang chạy kết thúc.
