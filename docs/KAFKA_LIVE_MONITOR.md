# Giám sát Kafka khi trình diễn

Dashboard theo dõi Kafka trong mạng Compose của môi trường đã chọn. Dùng [hướng dẫn Local Cluster](DEPLOY_LOCAL.md) hoặc [hướng dẫn Azure hai VM](DEPLOY_AZURE.md) để xác định đúng project, Kafka bootstrap và Dashboard.

## Một snapshot cho các màn hình

`dashboard/backend/cluster.py` duy trì một tiến trình `monitoring.stream` trong một container ứng dụng đang chạy. Tiến trình dùng lại một `AdminClient`. Mỗi chu kỳ đọc metadata, trạng thái và assignment của các group nghiệp vụ, committed offsets và hai mốc offset của mỗi partition có liên quan. Các group dùng chung kết quả ListOffsets. Cấu hình Min ISR được đọc theo lô và giữ tối đa 10 giây. Controller KRaft lấy từ quorum hoặc trạng thái Kafka Streams, do Controller ID trong phản hồi metadata có thể chỉ về broker trả lời.

Các bản ghi partition chứa topic, partition, Leader, follower, replicas, ISR, RF và Min ISR. `group_offsets` chứa commit, đầu và cuối log, lag và thông tin member theo group/topic/partition. `snapshot_id` tăng theo mẫu trong backend. `sampled_at` ghi thời điểm bắt đầu thu thập theo UTC. Dashboard dùng chung `/ws/monitor` và đọc `GET /api/v1/monitor` khi WebSocket không phản hồi. Hai đường truyền dùng cùng bộ nhớ đệm. Dashboard bỏ qua snapshot cũ đến trễ.

Phiên Flash Sale do Dashboard mở nhận mẫu Kafka từ host qua stdin của tiến trình hiện có. Các lệnh Flash Sale độc lập vẫn đo bằng AdminClient trong môi trường chạy lệnh. ACK theo partition đến từ delivery callback Kafka. Inventory, thanh toán, thông báo, hoàn kho lấy từ các bảng nghiệp vụ theo mã phiên.

| Chỉ số | Phạm vi |
| --- | --- |
| Lag partition | End Offset trừ Committed Offset của cùng topic, partition và group, với commit nằm trong giới hạn log đang giữ. |
| Lag topic | Tổng lag các partition của topic trong group đang chọn. Chế độ mặc định cần đủ dữ liệu cho các partition của topic. |
| Total Lag group | Cộng các partition có commit mà Kafka trả về cho group, kể cả topic ngoài danh sách demo. |
| Lag theo cách hiển thị Kafbat | Trong chế độ đối chiếu, Lag topic cộng theo các partition đã commit. Ví dụ có hai partition và chỉ một partition có commit thì tổng có thể hiện dù hàng còn lại hiển thị —. |
| Tổng lag giám sát | Cộng các cặp group/topic nghiệp vụ đã cấu hình, không gồm group replay. Hiển thị — nếu một phần phạm vi chưa có đủ dữ liệu. |
| Pending Orders | Kafka ACK phiên trừ Inventory đã xử lý cùng phiên. Hiển thị — nếu còn delivery chưa xác nhận hoặc bộ đếm chưa nhất quán. |
| Tỷ lệ ACK | ACK của partition chia tổng ACK của phiên. Có thể xem khi phiên đã có ACK trên topic đơn hàng. |
| ISR partition | Danh sách broker đang đồng bộ và tỷ lệ so với RF của partition. |
| Tổng replica trong ISR của topic | Tổng độ dài danh sách ISR của các partition trong topic. |
| URP | Số partition có ISR nhỏ hơn RF. Đọc nhãn để phân biệt topic đã chọn và toàn bộ các topic nghiệp vụ được giám sát. |
| Offline partitions | Partition mà Kafka chưa trả về Leader khả dụng trong phạm vi ghi trên nhãn. |

OFFSET hiện tại là vị trí commit, cũng là vị trí đọc tiếp của group sau khi được gán lại. Thanh tiến trình biểu diễn vị trí đó trong khoảng log còn được giữ. Các partition chưa commit hiển thị —. Observer UC01 đọc record thật bằng manual assignment và tắt auto-commit. Bộ giám sát offset dùng AdminClient, không subscribe vào consumer group.

## Điều khiển trình chiếu

1. Bật **Demo Mode**. Chọn **Toàn màn hình** để dùng bố cục 16:9. Chọn topic và group để lọc bảng Kafka. Các màn hình vẫn ghi tên phạm vi của các biểu đồ nghiệp vụ.
2. Bấm **Freeze** để giữ mẫu quan sát trong trình duyệt. Producer và Consumer tiếp tục chạy. **Resume** chuyển tới snapshot mới nhất. **Refresh** kết nối lại luồng và đọc cache qua REST. Snapshot đang ghim vẫn được giữ đến khi Resume hoặc chọn mốc khác.
3. Chọn **Lịch sử snapshot** để xem lại tối đa 180 mẫu Kafka của tab. Báo cáo cuối UC02 và UC03 đọc lịch sử phiên từ nguồn lưu trữ sẵn có. Chọn **Hiệu ứng** để bật hoặc tắt phần làm nổi bật Leader vừa thay đổi.
4. Trạng thái **LIVE** cần kết nối đến dữ liệu Kafka và một mẫu đủ mới. **FROZEN** báo mẫu đã ghim. **STALE** báo mẫu vượt ngưỡng `max(5 giây, 3 × chu kỳ)`. **DISCONNECTED** báo mất đường truyền hoặc chưa nhận được mẫu Kafka.

## Đối chiếu với Kafbat v1.5.0

1. Kiểm tra bootstrap Kafka của Dashboard và Kafbat trong cấu hình của từng môi trường. Hai bên có thể dùng listener khác nhau của cùng cụm. Đối chiếu Cluster ID của Dashboard với kết quả `kafka-metadata-quorum.sh --bootstrap-server <bootstrap> describe --status` trên cụm mà Kafbat kết nối.
2. Mở **Kafbat UI**, vào **Consumer Groups**, chọn cùng group rồi mở rộng cùng topic. Chọn **Refresh rate → 2 sec** trong trang chi tiết group, đây là mức ngắn nhất của v1.5.0. Bật **Đối chiếu Kafbat** trong Demo Mode để xem thứ tự Partition, Consumer ID, Host, Consumer Lag, Current Offset và End Offset.
3. So cùng partition và ghi nhận thời điểm lấy mẫu. Trang group dùng dữ liệu có thể lấy từ cache thống kê. Bộ cập nhật lag gọi API lag với chu kỳ người dùng chọn. Khi các cột offset tĩnh còn cũ, tải lại trang chi tiết. Kafbat có thể hiển thị giá trị chênh lệch khác khi commit nằm ngoài khoảng log còn giữ hoặc các partition chưa đầy đủ dữ liệu. Dashboard hiển thị — cho offset ngoài biên khi tính lag.

Mã nguồn của phiên bản đối chiếu. [ConsumerGroupService](https://github.com/kafbat/kafka-ui/blob/v1.5.0/api/src/main/java/io/kafbat/ui/service/ConsumerGroupService.java) · [RefreshRateSelect](https://github.com/kafbat/kafka-ui/blob/v1.5.0/frontend/src/components/common/RefreshRateSelect/RefreshRateSelect.tsx) · [TopicContents](https://github.com/kafbat/kafka-ui/blob/v1.5.0/frontend/src/components/ConsumerGroups/Details/TopicContents/TopicContents.tsx)

## Kịch bản demo

| Use Case | Thao tác và tín hiệu cần chỉ ra |
| --- | --- |
| UC01 · CDC và Streams | Chọn sản phẩm và ghi lại tồn kho. Dừng Stock View Consumer rồi sửa tồn Inventory. Quan sát CDC, topic và offset, chờ ngưỡng cảnh báo cấu hình và xem STOCK_MISMATCH. Khởi động lại Stock View Consumer, chờ consumer đọc bù và xem CONSISTENT sau khi Inventory, Stock View và version khớp. |
| UC02 · Flash Sale | Chọn preset 1.000/50, 5.000/100 hoặc 5.000/200 và sản phẩm có đủ tồn. Phát đơn, theo dõi ACK của từng partition bên cạnh commit, end và lag thực của group. Đổi giữa topic đơn hàng, topic thanh toán và tổng group. Xem biểu đồ ACK/s, xử lý/s và bảng bốn mốc sau khi phiên xong. |
| UC03 · Broker Failover | Kiểm tra Broker Control. Chọn preset 300/3/25 hoặc 500/5/40, partition và chế độ tự động hoặc thủ công. Khi broker dừng, quan sát Leader trước và mới, ISR giảm và ACK, xử lý trong cửa sổ quan sát sự cố. Chờ phục hồi ISR và mở đối soát Order ID. Broker trở lại có thể giữ vai trò follower. |
| UC04 · Replay | Bật lỗi và đặt đơn giữ kho thành công. Ghi lại group, partition, Event ID và offset. Tắt lỗi, chuẩn bị dữ liệu rồi Reset offset. Quan sát vị trí commit quay về sự kiện đã lưu trong khi Stock View giữ nguyên giá trị ở bước chuẩn bị. Bấm Replay và đối chiếu stock, offset commit sau replay và kết quả đồng bộ. |
| UC05 · Consumer Group | Đặt đơn có kết quả thanh toán và quan sát hai group đọc cùng topic. Dừng Notification rồi đặt thêm đơn. Quan sát Notification OFFLINE và lag tăng nếu đã có commit, Inventory tiếp tục xử lý. Bật lại Notification và chờ cả các partition của topic về lag 0 để thấy Đã bắt kịp. |

Mốc chuyển Leader và phục hồi ISR trong UC03 đo đến lúc Dashboard quan sát được thay đổi. ACK và số xử lý trong sự cố là chênh lệch giữa các mẫu hợp lệ quan sát trong lúc broker offline, có thể bỏ qua các thay đổi sát ranh giới. Chỉ thay đổi tốc độ phát bằng cấu hình phiên demo.

## Cập nhật Local Cluster

Kết thúc phiên đang chạy và dừng tiến trình Dashboard cũ. Trong Git Bash ở thư mục `kafka-application`, giữ file env hiện tại và chạy:

```bash
source scripts/select.sh local-cluster
bash dashboard/backend/run.sh install
(cd dashboard/frontend && npm ci && npm run build)
(source scripts/stack.sh && LIMIT=1200 dc build inventory)
bash scripts/start.sh
bash dashboard/frontend/run.sh
```

Các biến tùy chọn của Dashboard trong file env đã chọn hoặc môi trường tiến trình.

| Biến | Mặc định |
| --- | --- |
| `KAFKA_MONITOR_INTERVAL_SECONDS` | `1`, nhận giá trị từ 0,25 đến 60. Đặt `2` nếu cần gần với chu kỳ tối thiểu của Kafbat. |
| `KAFBAT_UI_URL` | `http://localhost:8080`. Dùng URL gốc mà trình duyệt của người thuyết trình truy cập được. |
| `KAFBAT_CLUSTER_NAME` | `nt132-cluster-local` cho Local Cluster, `nt132-kafka` cho môi trường khác. Ghi đúng tên cấu hình Kafbat để sử dụng liên kết sâu. |

## Cập nhật Azure

Thực hiện trong cửa sổ bảo trì trên VM Application sau khi đối soát phiên trước. Dùng `source scripts/select.sh azure` thay cho `local-cluster` trong các lệnh cập nhật trên. Giữ nguyên bootstrap riêng, file `.env.azure`, project và các volume. Build image ứng dụng trên VM Application để tiến trình AdminClient trong container dùng mã mới. Cấu hình URL Kafbat theo cổng của SSH tunnel hoặc URL đã có. Đối chiếu Cluster ID trước khi chạy UC03. [Hướng dẫn Azure hai VM](DEPLOY_AZURE.md) · [Broker Control](UC03_RUNBOOK.md)

## Giới hạn và kiểm tra

- Log End Offset, metadata và commit đi qua các Kafka API độc lập. Snapshot có cùng nhãn thời gian quan sát và có thể bắt gặp commit mới hơn end trong lúc tải cao. Lag của hàng đó để trống đến mẫu hợp lệ tiếp theo.
- Khi broker hoặc group không phản hồi, các trường liên quan có thể thiếu. Snapshot mới nhất còn giữ trên trình duyệt hiển thị cùng tuổi mẫu và trạng thái kết nối. Phiên UC04 được quan sát qua tối đa bốn group replay gần nhất trong tiến trình Dashboard.
- Lịch sử monitor trong tab được giới hạn và mất khi tải lại trang. Các snapshot Flash Sale cũ thiếu timestamp của Kafka và các phiên UC04 cũ có thể thiếu Stock View lỗi. Giao diện để trống các trường đó.
- Test Python từ `kafka-application` với `python -m pytest tests dashboard/backend`. Build từ `dashboard/frontend` với `npm run build`. Chạy `node test-live-monitor.mjs` từ frontend khi có một Dashboard local, với `DASHBOARD_TEST_URL` và `BROWSER_EXECUTABLE`.
