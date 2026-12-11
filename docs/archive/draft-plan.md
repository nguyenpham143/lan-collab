# Kế Hoạch Thực Thi & Phân Chia Giai Đoạn Chốt (Unified Implementation Plan — Golang)

**Dự án:** Distributed and Streaming-based Client-Server Collaboration Application  
**Quy mô thực hiện:** Nhóm 4 Thành viên — Thời gian thực tế: **Sprint 2 Tuần (14 Ngày)**  
**Ngôn ngữ:** Go (Golang, chỉ dùng Standard Library, không dùng `net/http` hay thư viện ngoài)  
**Tài liệu thiết kế tham chiếu:** [system-design-draft.md](file:///d:/HK261/Mang%20may%20tinh/BTL1_MMT/docs/draft/system-design-draft.md)

---

## 1. Lộ trình 5 Giai đoạn Thực thi (Milestones)

### Giai đoạn 1: Đặc tả Giao thức, Đóng gói Nhị phân, Bảo mật & Cắt/Ghép File (Rubric Steps 1 & 8)
- **Thời lượng dự kiến:** Ngày 1 – Ngày 3
- **Mục tiêu:** Hoàn thiện tài liệu thiết kế giao thức và xây dựng toàn bộ Lớp 2 (`internal/protocol/`) hoàn toàn độc lập với Socket để cả nhóm viết Unit Test và tái sử dụng.
- **Đầu vào:** Đặc tả Header 24-byte, khuôn dạng JSON Framing và cơ chế AES-256-GCM trong [system-design-draft.md](file:///d:/HK261/Mang%20may%20tinh/BTL1_MMT/docs/draft/system-design-draft.md).
- **Các file cần tạo trong `src/`:**
  - `src/go.mod`: Khởi tạo `module lancollab`.
  - `src/cmd/gencert/main.go`: Sinh cặp chứng chỉ TLS tự ký (`server.crt`, `server.key`) bằng `crypto/x509` và `crypto/ecdsa`.
  - `src/internal/protocol/constants.go`: Khai báo cổng `9000/9001`, `Magic = 0x4C43`, `Version = 1`, mã `MsgType`, cờ `Flags`, `MaxChunkSize = 1024`.
  - `src/internal/protocol/control_msg.go`: Định nghĩa các struct JSON cho kênh TLS (`HelloMsg`, `AuthReq`, `AuthRes`, `PeerUpdate`) và hàm `WriteControlMsg` / `ReadControlMsg` (4-byte length prefix + kiểm tra giới hạn $\le 64\text{ KB}$).
  - `src/internal/protocol/udp_packet.go`: Cài đặt struct `UDPPacket` với Header nhị phân cố định 24-byte, phương thức `Marshal()`, `Unmarshal()` và hàm kiểm tra lỗi `Checksum` (CRC-16 / Internet Checksum).
  - `src/internal/protocol/crypto.go`: Cấu hình `tls.Config` (hỗ trợ `KeyLogWriter` xuất `SSLKEYLOGFILE` cho Wireshark), hàm băm mật khẩu có Salt, và hàm `EncryptPayload` / `DecryptPayload` bằng `AES-256-GCM` (sinh `Nonce` ngẫu nhiên 12-byte và xác thực Header qua `AAD`).
  - `src/internal/protocol/file_chunker.go`: Hàm cắt file thành các mảnh `1024 B`, tính `SHA-256`, và struct `FileReassembler` ghép file theo khóa `(SenderID, StreamID)`.
- **Tiêu chí Kiểm thử (Verify):**
  - Chạy `go test -v ./tests -run TestProtocol` (trong `src/tests/protocol_test.go`): Kiểm tra đóng gói/giải mã 24-byte Header và JSON Framing; thử lật 1 bit bất kỳ trong Header hoặc Payload để xác nhận `Checksum` và `AES-GCM` phát hiện lỗi; kiểm tra cắt và ghép file 5 MB khớp mã băm `SHA-256`.

---

### Giai đoạn 2: Kênh Điều khiển TCP+TLS, Xác thực & Quản lý Phiên Đa luồng (Rubric Steps 2, 3, 4, 7)
- **Thời lượng dự kiến:** Ngày 4 – Ngày 6 *(Thành viên 4 bắt đầu dựng giao diện Web UI song song trên Mock Controller từ Ngày 4)*
- **Mục tiêu:** Thiết lập kết nối TCP bọc TLS giữa nhiều Client và Server, xử lý bắt tay `HELLO`, đăng ký/đăng nhập mật khẩu, cấp `sender_id` (`user_id`) + `session_key`, đồng bộ danh sách Online Peers và thu hồi phiên khi Client ngắt kết nối đột ngột.
- **Đầu vào:** Package `internal/protocol` và chứng chỉ từ `cmd/gencert`.
- **Các file cần tạo trong `src/`:**
  - `src/internal/transport/tls_control.go`: Wrapper bọc `net.Conn` (TLS) hỗ trợ `SendMsg` (có `sync.Mutex`) và `RecvMsg` (có `SetReadDeadline`).
  - `src/internal/server/auth_store.go`: Lưu trữ và kiểm tra tài khoản trong `users.json` (mật khẩu băm kèm Salt, an toàn đa luồng với `sync.RWMutex`).
  - `src/internal/server/session_mgr.go`: Quản lý bảng `ActivePeers` (`SenderID`, `Username`, `IP`, `TCPPort`, `UDPAddr`, `SessionKey`, `OutboundQueue`, `LastSeen`), hàm quét Timeout khi mất `HEARTBEAT` quá `10s`, và phát thông báo `PEER_UPDATE` không chặn (non-blocking).
  - `src/internal/server/server.go`: Lắng nghe TLS trên cổng `9000` (mỗi Client 1 Goroutine có `defer recover()`), thực thi FSM `WAIT_HELLO -> WAIT_AUTH -> ONLINE`, xử lý `Ctrl+C` đóng Server an toàn.
  - `src/internal/client/controller.go` (phần Control), `src/internal/client/console_ui.go`, `src/cmd/server/main.go` & `src/cmd/client/main.go`: Điểm khởi chạy Server và Client (`-ui console`) để kiểm thử ngay với 4 cửa sổ Terminal.
- **Tiêu chí Kiểm thử (Verify):**
  - Khởi chạy Server và mở 4 cửa sổ Terminal chạy `cmd/client` đăng nhập đồng thời; kiểm tra bảng trạng thái trên Server khớp với `netstat` và giải mã gói `HELLO`/`HELLO_ACK` trên Wireshark qua `SSLKEYLOGFILE`.
  - Thử nhập sai mật khẩu 3 lần (bị từ chối), thử tắt ngang 1 cửa sổ Client (`Ctrl+C`): Server không bị crash và 3 Client còn lại nhận được `PEER_UPDATE` ngay lập tức.

---

### Giai đoạn 3: Engine RDT-over-UDP, Selective Repeat, CUBIC & Hop-by-Hop Router (Rubric Steps 4, 5, 6, 7, 8)
- **Thời lượng dự kiến:** Ngày 7 – Ngày 10
- **Mục tiêu:** Xây dựng tầng truyền tải tin cậy trên Raw UDP (`:9001`) với **Selective Repeat (Individual ACK)** (*Kurose & Ross §3.4.4*), ước lượng RTT động (*§3.5.3*), Flow Control (`rwnd` - *§3.5.5*), CUBIC (`cwnd` - *§3.7*), chống HoL Blocking theo `StreamID` (*§3.5*) và định tuyến Hop-by-Hop trên Server.
- **Đầu vào:** Sơ đồ trạng thái RDT Sender FSM và Sequence Diagram trong [system-design-draft.md](file:///d:/HK261/Mang%20may%20tinh/BTL1_MMT/docs/draft/system-design-draft.md).
- **Các file cần tạo/cập nhật trong `src/`:**
  - `src/internal/transport/rtt.go`: Struct `RTTEstimator` tính `EstimatedRTT`, `DevRTT`, `TimeoutInterval` theo công thức Kurose & Ross (bỏ qua gói có cờ `RETRANS` và nhân đôi `TimeoutInterval` khi timeout liên tiếp).
  - `src/internal/transport/congestion.go`: Struct `CubicController` điều chỉnh cửa sổ `cwnd` (Slow Start, giảm nhân $\beta = 0.7$ khi mất gói, tăng bậc ba `math.Cbrt`) và kiểm tra điều kiện gửi `total_in_flight <= min(cwnd, peer_rwnd)`.
  - `src/internal/transport/rdt_udp.go`: Struct `RDTConn` quản lý cửa sổ gửi `[send_base, send_base + N - 1]` cho từng `StreamID`, bộ nhận Selective Repeat gửi `PACKET_ACK(ack_num = seq_num)` cho từng gói nhận đúng, Ticker kiểm tra truyền lại theo `TimeoutInterval`, và bộ phân luồng `StreamID` (`Stream 1` sắp xếp thứ tự đẩy ra `ChatChan`, `Stream 2+` đưa vào `FileReassembler` để loại bỏ HoL Blocking).
  - `src/internal/server/router.go`: Nhận gói UDP trên cổng `9001`, tra cứu phiên theo `sender_id`, giải mã bằng `SessionKey` của người gửi, gửi `PACKET_ACK` chặng 1; sau đó giữ nguyên `sender_id` gốc, mã hóa lại bằng `SessionKey` của người nhận (Unicast hoặc toàn bộ Peers nếu là Broadcast) và đẩy vào `RDTConn` chặng 2.
- **Tiêu chí Kiểm thử (Verify):**
  - Chạy `go test -v ./tests -run TestRDTLossAndHoL`: Bơm lỗi giả lập rớt $15\%$ gói UDP khi truyền đồng thời 1 file `10 MB` (`Stream 2`) và 20 tin nhắn Chat (`Stream 1`).
  - Xác nhận: Tin nhắn Chat đến đích ngay lập tức không bị nghẽn bởi các mảnh file bị rớt; file `10 MB` ghép thành công, khớp $100\%$ mã băm `SHA-256` và bên nhận gửi trả bản tin `FILE_DONE`.

---

### Giai đoạn 4: Tích hợp Client Controller & Giao diện Web Client-side JS (Rubric Step 9)
- **Thời lượng dự kiến:** Ngày 10 – Ngày 12 *(Ghép nối Web UI đã dựng từ Ngày 4 vào `controller.go` thực tế)*
- **Mục tiêu:** Tích hợp toàn bộ luồng dữ liệu UDP/TLS ở Client với giao diện Web trực quan bằng HTML/CSS/Vanilla JS được phục vụ bởi HTTP/1.1 Server viết tay trên `net.Listener`.
- **Đầu vào:** Các package `internal/protocol`, `internal/transport`, `internal/server` từ Giai đoạn 1–3.
- **Các file cần tạo/hoàn thiện trong `src/`:**
  - `src/internal/client/controller.go` (phần Data): Kết nối kênh RDT-UDP, quản lý gửi/nhận Chat, tiến trình gửi/nhận File (% tiến độ, tốc độ, trạng thái `cwnd`/RTT).
  - `src/internal/client/http_bridge.go`: HTTP/1.1 Server mỏng viết bằng `net.Listener` + `bufio.Reader` tại `127.0.0.1:8080+` (không dùng `net/http`), phục vụ file tĩnh từ `static/`, đẩy sự kiện thời gian thực qua **Server-Sent Events (`GET /events`)** và xử lý lệnh qua `POST /api/login`, `/api/chat`, `/api/file`.
  - `src/internal/client/static/index.html`, `style.css`, `app.js`: Giao diện hiển thị danh sách Online Users, khung Chat Global & Direct Message, nút chọn gửi File kèm **Progress Bar**, và bảng thông số mạng trực tiếp (RTT, `cwnd`, `rwnd`, số gói truyền lại).
- **Tiêu chí Kiểm thử (Verify):**
  - Mở 3 trình duyệt cho 3 Client kết nối vào Server: thực hiện chat chung, chat riêng và gửi các file `.pdf`, `.png`, `.zip`; quan sát thanh Progress Bar chạy mượt tới $100\%$ ở cả hai đầu gửi và nhận.

---

### Giai đoạn 5: Kiểm thử Chịu tải 10–20 Clients, Bắt gói Wireshark & Hoàn thiện Báo cáo (Rubric Step 10)
- **Thời lượng dự kiến:** Ngày 13 – Ngày 14
- **Mục tiêu:** Chứng minh khả năng chịu tải 20 Clients đồng thời, kiểm tra Race Condition, chụp bằng chứng gói tin Wireshark và hoàn thiện báo cáo kỹ thuật.
- **Đầu vào:** Hệ thống hoàn chỉnh từ Giai đoạn 4.
- **Các file cần tạo/hoàn thiện:**
  - `src/cmd/simtest/main.go` & `src/tests/server_concurrency_test.go`: Khởi chạy tự động 20 Clients đăng nhập, broadcast tin nhắn và truyền file đồng thời; chạy kiểm thử với `go test -race ./tests/...` và `go vet ./...`.
  - `src/README.md`: Hướng dẫn chi tiết cách build binary (`go build`), tạo chứng chỉ TLS, chạy Server/Client trên mạng LAN và chạy bộ test.
  - Chuyển tài liệu thiết kế chính thức sang `docs/design/` và viết báo cáo tổng kết vào `report/`.
- **Tiêu chí Kiểm thử (Verify):**
  - 20 Clients hoạt động đồng thời không xảy ra deadlock, crash hay data race; file `.pcapng` bắt trên Wireshark cho thấy rõ bắt tay TLS, Header 24-byte UDP tăng dần `seq_num` và phần Payload đã được mã hóa AES-256-GCM.

---

## 2. Bảng Phân công Nhiệm vụ Đề xuất (Nhóm 4 Thành viên)

| Thành viên | Vai trò Phụ trách | Các File Code Chính (`src/`) | Giai đoạn Trọng tâm |
| :--- | :--- | :--- | :---: |
| **Thành viên 1** | **Transport & RDT-UDP Lead** | `internal/transport/{rdt_udp,rtt,congestion}.go`, `tests/rdt_loss_test.go` | Giai đoạn 3 & 5 |
| **Thành viên 2** | **Protocol, File & Security Lead** | `internal/protocol/{constants,udp_packet,crypto,file_chunker}.go`, `cmd/gencert/main.go`, `tests/protocol_test.go` | Giai đoạn 1 & 5 |
| **Thành viên 3** | **Server, Concurrency & Relay Lead** | `internal/protocol/control_msg.go`, `internal/transport/tls_control.go`, `internal/server/{server,auth_store,session_mgr,router}.go`, `cmd/server/main.go`, `tests/server_concurrency_test.go` | Giai đoạn 2 & 3 |
| **Thành viên 4** | **Client Core, Web UI & QA Lead** | `internal/client/{controller,http_bridge,console_ui}.go`, `internal/client/static/*`, `cmd/client/main.go`, `cmd/simtest/main.go`, `README.md` | Giai đoạn 4 & 5 |

---

## 3. Đối chiếu Đảm bảo 10/10 Điểm Rubric

| Bước trong Rubric (10 Điểm) | Giai đoạn | Module Đáp ứng & Bằng chứng Kiểm thử |
| :--- | :---: | :--- |
| **Step 1 (1đ):** Setup & Protocol Design trước khi code | 1 | [system-design-draft.md](file:///d:/HK261/Mang%20may%20tinh/BTL1_MMT/docs/draft/system-design-draft.md) (Header nhị phân, MsgType, FSM, Sequence Diagram) |
| **Step 2 (1đ):** Basic Client-Server TCP Handshake | 2 | Kết nối TCP+TLS `:9000` và trao đổi `HELLO` / `HELLO_ACK` |
| **Step 3 (1đ):** Authentication & State Management | 2 | `auth_store.go` (`SHA-256`) + `session_mgr.go` theo dõi User, IP, TCP/UDP Port |
| **Step 4 (1đ):** Concurrency Implementation | 2, 3 | Goroutines + Channels xử lý 20 Clients đồng thời (`go test -race`) |
| **Step 5 (1đ):** Time-sensitive Streaming & No HoL Blocking | 3 | Định tuyến Broadcast/Unicast qua `router.go`, tách `Stream 1` (Chat) và `Stream 2+` (File) |
| **Step 6 (1đ):** Reliable File Transfer over UDP | 1, 3 | Cắt chunk `1024B`, Selective Repeat (Individual ACK), Checksum, RTT động, `rwnd`, `CUBIC`, `SHA-256` |
| **Step 7 (1đ):** Network Resilience & Error Handling | 2, 3 | Deadlines, `defer recover()`, UDP `HEARTBEAT` timeout 10s, truyền lại khi rớt gói |
| **Step 8 (1đ):** Security Layer | 1, 2, 3 | TLS bảo vệ trao đổi khóa + `AES-256` mã hóa Payload cho mọi gói UDP |
| **Step 9 (1đ):** HTTP-based UI with Client-side JS only | 4 | `http_bridge.go` viết tay trên `net.Listener` + Vanilla JS (Chat, Progress Bar, Peers) |
| **Step 10 (1đ):** Testing & Code Quality | 5 | Kiến trúc 3 lớp sạch sẽ, pass bộ test rớt gói & 20 Clients, `README.md` & Report |
