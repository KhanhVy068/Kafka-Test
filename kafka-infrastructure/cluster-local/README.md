# NT132 · Bước 1–5 trên Windows
Giải nén ZIP ở gốc repo. Không cần chạy kit/install.py. Bật Docker Desktop ở chế độ Linux containers, dùng Git Bash và Python 3.9+. Từ gốc repo, kiểm tra git status và tạo nhánh feature/kafka-cluster-ha nếu chưa có. Sau đó chạy từng dòng.

    cd kafka-infrastructure/cluster-local
    python cluster.py config
    python cluster.py up
    python cluster.py quorum
    python cluster.py topics
    python cluster.py verify

Chờ Kafka khởi động sau up. Nếu chưa có leader, đợi rồi chạy lại quorum. Chỉ tạo topic khi đủ ba broker. LeaderId thuộc KRaft. Leader ở bảng verify thuộc từng partition. Followers là các replica ngoài Leader. ISR là tập bản sao đồng bộ, có cả Leader. Thứ tự ID có thể khác nhau. Kết quả mong đợi gồm 4 topic nghiệp vụ có P0 và P1, 2 topic CDC chỉ P0. RF3 tạo 30 bản sao tính cả Leader. Cả 10 partition phải có đủ ba ID trong ISR.

    python cluster.py ps
    python cluster.py logs
    python cluster.py stop

Lệnh stop giữ volume. Chạy lại up để tiếp tục. Nếu cổng đã bận, kiểm tra docker ps. Nếu cần đổi cổng, sửa cả ports và HOST trong advertised listeners tương ứng. Không đổi CLUSTER_ID khi sử dụng lại volume. Không chạy down -v. Project nt132-cluster-local độc lập với cụm cũ, không chuyển dữ liệu. Không chạy chung với project khác cùng tên.

Windows dùng 127.0.0.1:29091,127.0.0.1:29092,127.0.0.1:29093. Container ở mạng nt132-cluster-local-net dùng broker1:19092,broker2:19092,broker3:19092. Bước 6 cần ghép mạng Docker cho client, thay bootstrap và bỏ phụ thuộc broker cũ. Chưa chạy Application hoặc script setup cũ để kiểm tra cụm mới. Chỉ dùng cấu hình này trên máy lab, không dùng trực tiếp trên cloud.

Đã kiểm tra cấu trúc YAML và dùng dữ liệu mô phỏng để kiểm tra Python. Cần chạy Docker Desktop để xác nhận hoạt động thực tế.
