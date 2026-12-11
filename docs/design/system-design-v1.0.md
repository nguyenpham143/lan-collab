# Tài Liệu Thiết Kế Hệ Thống & Giao Thức — Phiên Bản v1.0

**Dự án:** Distributed and Streaming-based Client-Server Collaboration Application (BTL1 — Mạng Máy Tính)  
**Ngôn ngữ & Công nghệ:** Go (Golang, chỉ dùng Standard Library) + HTML/CSS/Vanilla JavaScript  
**Quy mô thực hiện:** Nhóm 4 Sinh viên Năm 3 — Thời gian thực thi: 2 Tuần

---

## 1. Mục đích, Mục tiêu & Giới hạn Phạm vi (Intent, Goals & Non-Goals)

### 1.1. Mục đích cốt lõi (Intent & The Why)
Xây dựng một ứng dụng cộng tác thời gian thực theo mô hình **Client-Server tập trung (Relay)** chạy trong mạng nội bộ (LAN/Localhost), cho phép nhiều người dùng đăng nhập, thấy danh sách người đang trực tuyến, nhắn tin (chung và riêng), và gửi file dung lượng lớn một cách tin cậy trên nền giao thức tự thiết kế qua **Raw TCP và Raw UDP Sockets**.

Trọng tâm lớn nhất của thiết kế này là **tính minh bạch học thuật và tính khả thi**: mọi cơ chế mạng đều bám sát 1–1 với giáo trình *Kurose & Ross (8th Edition, Chương 2, 3, 8)* để cả 4 thành viên đều hiểu sâu bản chất, dễ dàng cài đặt trong 2 tuần và tự tin giải thích từng dòng code khi bảo vệ trước giảng viên.

### 1.2. Mục tiêu (Goals — Đảm bảo trọn vẹn 10/10 điểm Rubric)
1. **Thiết kế Giao thức Tầng Application rõ ràng (Step 1 — 1đ):** Định nghĩa khung gói tin nhị phân UDP cố định **24 bytes**, khung bản tin điều khiển TCP, sơ đồ trạng thái (FSM) và Sequence Diagram trước khi viết code.
2. **Bắt tay & Xác thực qua kênh TCP/TLS (Steps 2 & 3 — 2đ):** Thiết lập kết nối TCP (bọc TLS bằng chứng chỉ tự sinh trong bộ nhớ), thực hiện bắt tay `HELLO` / `HELLO_ACK`, đăng nhập tài khoản, cấp `UserID` (`SenderID`), khóa phiên `SessionKey` (AES-256) và đồng bộ danh sách người dùng trực tuyến (`Active Peer List`).
3. **Xử lý đồng thời đa kết nối (Step 4 — 1đ):** Server chịu tải mượt mà tối thiểu **10–20 Clients** kết nối, chat và truyền file cùng lúc bằng `goroutines` và `channels` của Go mà không khóa luồng chính.
4. **Nhắn tin Streaming không bị Head-of-Line (HoL) Blocking (Step 5 — 1đ):** Hỗ trợ cả Chat chung (Broadcast) và Chat riêng (Unicast) qua UDP; tách biệt luồng xử lý theo `StreamID` để khi một gói File bị rớt và đang chờ truyền lại, các gói tin nhắn Chat vẫn được hiển thị ngay lập tức.
5. **Truyền File tin cậy trên UDP (Step 6 — 1đ):** Cắt file thành các mảnh `1024 bytes`, đánh số thứ tự `SeqNum`, truyền qua UDP bằng cơ chế **Selective Repeat (Individual ACK)** kết hợp kiểm tra lỗi bit (`Checksum`), ước lượng **RTT động**, kiểm soát luồng (`rwnd`), kiểm soát tắc nghẽn (**CUBIC `cwnd`**), và đối chiếu toàn vẹn file bằng mã băm **`SHA-256`**.
6. **Chịu lỗi mạng & Ngắt kết nối an toàn (Step 7 — 1đ):** Xử lý mất gói (Timeout/Retransmission), bắt mọi lỗi đứt kết nối đột ngột (`EOF`, `ConnectionReset`, `BrokenPipe`) và cơ chế `HEARTBEAT` định kỳ mà không bao giờ làm sập Server.
7. **Bảo mật dữ liệu trên đường truyền (Step 8 — 1đ):** Toàn bộ Payload trên UDP được mã hóa bằng **`AES-256-GCM`** để chống nghe lén khi bắt gói trên Wireshark.
8. **Giao diện Web Client-side JS trực quan (Step 9 — 1đ):** Cung cấp giao diện trình duyệt thuần HTML/CSS/Vanilla JS hiển thị danh sách Online Users, khung Chat, thanh tiến trình gửi/nhận file (`Progress Bar`) và thông số mạng thời gian thực.
9. **Kiến trúc tách 3 lớp & Kiểm thử mô phỏng mạng (Step 10 — 1đ):** Tách bạch rõ *Network Transport Logic*, *Protocol & Data Processing*, và *User Interface*; có công cụ kiểm thử tự động với kịch bản rớt gói và đa Client.

### 1.3. Phi mục tiêu & Chống mục tiêu (Non-Goals & Anti-Goals)
Để bảo vệ tiến độ 2 tuần của nhóm, các tính năng sau **chủ động bị loại bỏ** khỏi phạm vi dự án:
- **Không ghép nhiều Frame động vào 1 gói UDP (No Multi-Frame Coalescing):** Mỗi gói UDP chỉ mang đúng 1 bản tin hoặc 1 mảnh dữ liệu của 1 `StreamID`.
- **Không cài đặt nhiều thuật toán Congestion Control cạnh tranh:** Chỉ cài đặt duy nhất bộ điều khiển cửa sổ **CUBIC rút gọn** (không viết thêm NewReno hay BBR).
- **Không làm tính năng Resume `.part` khi sập nguồn hay Auto-Reconnect ngầm:** Nếu đứt kết nối hoàn toàn, hệ thống thu hồi tài nguyên an toàn và thông báo trạng thái `Disconnected` lên giao diện cho người dùng đăng nhập lại.
- **Không mở cổng UDP thứ hai cho LAN Broadcast Discovery và không cần công cụ tạo chứng chỉ rời bên ngoài (`gencert`):** Mọi kết nối đều đi qua 1 cổng TCP `9000` và 1 cổng UDP `9001` của Server; chứng chỉ TLS được Server tự sinh trong bộ nhớ lúc khởi chạy.
- **Anti-Goal (Điều tối kỵ):** Không sử dụng bất kỳ thư viện ngoài nào ngoài Go Standard Library; không dùng `net/http` hay WebSockets cho cầu nối giao diện; không viết code gây deadlock hoặc làm crash Server khi một Client bị tắt đột ngột.

---

## 2. Ràng buộc Kỹ thuật & Các Quyết định Đã Chốt (Constraints & Decisions)

### 2.1. Các Quyết định do Nhóm Đã Chốt
1. **Ngôn ngữ thực thi:** Go (Golang), chỉ sử dụng thư viện chuẩn (Standard Library).
2. **Mô hình Kênh Đôi (Dual-Plane):**
   - **Kênh TCP (`:9000`):** Dùng cho Bắt tay khởi tạo phiên, Đăng nhập, Cấp khóa AES và Cập nhật danh sách người dùng trực tuyến.
   - **Kênh UDP (`:9001`):** Dùng cho Heartbeat, Nhắn tin Chat (Unicast/Broadcast) và Truyền File tin cậy theo cơ chế cửa sổ trượt.
3. **Mức độ phức tạp của Đăng nhập & Bảo mật:** Giữ ở mức cơ bản, gọn nhẹ, đủ 100% yêu cầu Rubric (Server tự sinh chứng chỉ TLS trong RAM, tự lưu/đăng ký tài khoản trong bộ nhớ khi người dùng đăng nhập lần đầu, dùng khóa `SessionKey` 32-byte mã hóa Payload UDP bằng `AES-GCM`).
4. **Cơ chế Truyền tải qua Server Relay:** Mọi gói UDP đi theo 2 chặng độc lập (**Hop-by-Hop**): `Client A ↔ Server` và `Server ↔ Client B`. Mỗi chặng tự xác nhận `PACKET_ACK` và mã hóa bằng khóa `SessionKey` riêng của từng Client.

### 2.2. Các Mặc định Kỹ thuật do Kiến trúc sư Thiết lập (`[Architect Defaults]`)
1. **`[Mặc định]` Kích thước Chunk & Giới hạn Gói UDP:** Mỗi mảnh file (`FILE_CHUNK`) có kích thước dữ liệu gốc tối đa **`1024 bytes`**. Cộng thêm `24 bytes Header` + `12 bytes Nonce` + `16 bytes GCM Tag`, tổng gói UDP tối đa là **`1076 bytes`** (luôn nhỏ hơn ngưỡng MTU Ethernet `1500 bytes` để không bao giờ bị phân mảnh ở tầng IP).
2. **`[Mặc định]` Quy ước đánh số `StreamID`:**
   - `StreamID = 0`: Bản tin điều khiển UDP (`HEARTBEAT`).
   - `StreamID = 1`: Bản tin nhắn tin thời gian thực (`CHAT_MSG`, `FILE_DONE`).
   - `StreamID >= 2`: Mỗi tiến trình gửi một File mới sẽ tăng `StreamID` lên 1 đơn vị (`2, 3, 4...`).
3. **`[Mặc định]` Tham số Cửa sổ & Thời gian chờ:**
   - Cửa sổ tắc nghẽn khởi tạo `cwnd = 4` gói, ngưỡng `ssthresh = 16` gói, cửa sổ tối đa `MaxWindow = 64` gói.
   - Bộ đệm nhận tối đa mỗi luồng `MaxRecvBuffer = 64` gói (trường `rwnd` 1 byte báo số chỗ trống từ `0..64`).
   - Chu kỳ gửi `HEARTBEAT` là `3 giây`; quá `10 giây` không có tín hiệu thì Server coi Client đã Offline.
   - Ngưỡng `TimeoutInterval (RTO)` khởi tạo bằng `200 ms`, được cập nhật động theo `EstimatedRTT` và giới hạn trong khoảng `[50 ms, 2000 ms]`.

---

## 3. Kiến trúc Hệ thống & Tổ chức Mã nguồn (`repo/`)

### 3.1. Sơ đồ Kiến trúc 3 Lớp & 2 Mặt phẳng Giao tiếp

```mermaid
flowchart TD
    subgraph ClientNode["Client Application (3-Layer Architecture)"]
        UI["Layer 3: Web UI (HTML / Vanilla JS)<br/>Online Users, Chat, File Progress Bar, Network Stats"]
        Bridge["Local HTTP/1.1 Bridge (127.0.0.1:8080+)<br/>Hand-written trên net.Listener + bufio (REST & SSE)"]

        subgraph Layer2["Layer 2: Data & Protocol Processing"]
            Ctrl["Client Controller<br/>Quản lý trạng thái phiên, điều phối Chat & File"]
            Proto["Protocol Framing<br/>TCP: 4B Length + JSON | UDP: 24B Header + CRC16"]
            Sec["Security Module<br/>In-memory TLS, SHA-256, AES-256-GCM"]
            FileMgr["File Chunker & Reassembler<br/>Cắt/Ghép chunk 1024B theo (SenderID, StreamID)"]
        end

        subgraph Layer1["Layer 1: Network Transport Logic (Raw Sockets)"]
            TLS_Conn["TCP/TLS Control Channel (:9000)<br/>Handshake, Login, Peer Updates"]
            UDP_Engine["RDT-UDP Engine (:9001)<br/>Selective Repeat, EstimatedRTT, rwnd, CUBIC cwnd"]
        end

        UI <-->|"HTTP POST / SSE"| Bridge
        Bridge <--> Ctrl
        Ctrl <--> Proto
        Ctrl <--> FileMgr
        Proto <--> Sec
        Sec <--> TLS_Conn
        Sec <--> UDP_Engine
        FileMgr <--> UDP_Engine
    end

    subgraph ServerNode["Collaboration Server / Relay"]
        TLS_Srv["TCP/TLS Control Server (:9000)<br/>1 Goroutine / Client, In-memory Auth"]
        SessionDB["Session & Presence Manager<br/>UserID -> IP, Ports, SessionKey, LastSeen"]
        UDP_Srv["Server RDT-UDP Endpoint (:9001)<br/>Hop-by-Hop ACK & AES Re-encryption"]
        Router["Message & File Relay Router<br/>Unicast & Broadcast Forwarding"]

        TLS_Srv <--> SessionDB
        UDP_Srv <--> Router
        Router <--> SessionDB
    end

    TLS_Conn <-->|"1. Control Plane (TCP + TLS)<br/>HELLO, AUTH, PEER_UPDATE, LOGOUT"| TLS_Srv
    UDP_Engine <-->|"2. Data Plane (Raw UDP + AES-256)<br/>HEARTBEAT, CHAT, FILE_CHUNK, PACKET_ACK"| UDP_Srv
```

### 3.2. Cấu trúc Thư mục Mã nguồn (`repo/` — Go Module)
Mã nguồn đặt trong thư mục `repo/` được chia thành **4 package nội bộ độc lập** tương ứng với 4 thành viên trong nhóm:

```text
repo/
├── go.mod                        # module lancollab (Go 1.22+)
├── README.md                     # Hướng dẫn build, chạy Server/Client và kiểm thử
├── cmd/
│   ├── server/main.go            # Khởi chạy Collaboration Server (:9000 TCP, :9001 UDP)
│   ├── client/main.go            # Khởi chạy Client (-server <ip> -ui http|console)
│   └── simtest/main.go           # Kịch bản tự động chạy 15-20 Clients & giả lập rớt gói
├── internal/
│   ├── protocol/                 # [MODULE 1 - LỚP 2: GIAO THỨC, MÃ HÓA & CẮT/GHÉP FILE]
│   │   ├── constants.go          # Hằng số cổng, MsgType, Flags, kích thước Chunk/Window
│   │   ├── control_msg.go        # Struct JSON cho kênh TCP/TLS + Framing 4-byte Length
│   │   ├── udp_packet.go         # Đóng gói/Giải mã Header nhị phân UDP 24-byte & CRC-16
│   │   ├── crypto.go             # Tự sinh TLS Cert trong RAM, AES-256-GCM, SHA-256
│   │   └── file_chunker.go       # Cắt file thành chunk 1024B, ghép file theo (SenderID, StreamID)
│   ├── transport/                # [MODULE 2 - LỚP 1: TRUYỀN TẢI TIN CẬY RDT-UDP & TCP]
│   │   ├── tls_control.go        # Đọc/Ghi bản tin JSON có độ dài trên kết nối TCP+TLS
│   │   ├── rtt.go                # Tính EstimatedRTT, DevRTT, TimeoutInterval (Karn's Rule)
│   │   ├── congestion.go         # Bộ điều khiển cửa sổ CUBIC (cwnd) & Flow Control (rwnd)
│   │   └── rdt_udp.go            # Engine UDP: Selective Repeat, Individual ACK, Stream Multiplexer
│   ├── server/                   # [MODULE 3 - SERVER: QUẢN LÝ PHIÊN, ĐA LUỒNG & ĐỊNH TUYẾN]
│   │   ├── server.go             # Lắng nghe TLS :9000 & UDP :9001, quản lý Goroutines
│   │   ├── session_mgr.go        # Bảng Users & ActivePeers trong RAM, quét Timeout Heartbeat
│   │   └── router.go             # Định tuyến Hop-by-Hop (Giải mã khóa A -> Mã hóa khóa B & phát tiếp)
│   └── client/                   # [MODULE 4 - CLIENT & LỚP 3: ĐIỀU PHỐI & GIAO DIỆN WEB]
│       ├── controller.go         # Điều phối luồng Control TLS, RDT-UDP, Chat & File Transfer
│       ├── console_ui.go         # Giao diện dòng lệnh phục vụ test nhanh
│       ├── http_bridge.go        # HTTP/1.1 Server viết tay trên net.Listener + bufio (SSE + JSON API)
│       └── static/               # Giao diện Web Client-side JS thuần (nhúng qua //go:embed)
│           ├── index.html
│           ├── style.css
│           └── app.js
└── tests/                        # [BỘ KIỂM THỬ TỰ ĐỘNG]
    ├── protocol_test.go          # Kiểm thử đóng gói 24B Header, Checksum, AES-GCM, File Chunker
    ├── rdt_loss_test.go          # Kiểm thử truyền File & chống HoL Blocking khi rớt 15% gói UDP
    └── concurrency_test.go       # Kiểm thử 20 Clients hoạt động đồng thời (go test -race)
```

---

## 4. Đặc tả Giao thức Tầng Application (Step 1 — Protocol Specification)

### 4.1. Khuôn dạng Bản tin Kênh Điều khiển (TCP + TLS `:9000`)
Mọi bản tin trên kênh TCP/TLS bắt đầu bằng **4 bytes độ dài (`uint32`, Big-Endian, $N \le 65536$)** theo sau là chuỗi JSON UTF-8:

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                   Length N (uint32, Big-Endian)               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|             UTF-8 JSON Payload (N bytes): {"type": ...}       ~
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

### 4.2. Khuôn dạng Gói tin Kênh Dữ liệu UDP (24-Byte Fixed Header + AES-256-GCM)
Mỗi gói UDP bắt đầu bằng **Header nhị phân cố định 24 bytes (6 hàng $\times$ 4 bytes)** theo chuẩn Big-Endian (`encoding/binary.BigEndian`):

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|         magic (0x4C43)        |  version (8b) | msg_type (8b) |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|   flags (8b)  |   rwnd (8b)   |         stream_id (16b)       |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|        sender_id (16b)        |         target_id (16b)       |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                         seq_num (32b)                         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                         ack_num (32b)                         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       payload_len (16b)       |          checksum (16b)       |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
~             AES-256 Encrypted Payload (0 .. 1052 B)           ~
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

| Byte Offset | Trường (Field) | Kiểu dữ liệu | Kích thước | Mô tả kỹ thuật (Đối chiếu Giáo trình Kurose & Ross) |
| :---: | :--- | :---: | :---: | :--- |
| `0 - 1` | `magic` | `uint16` | 2 B | Hằng số `0x4C43` (`"LC"`), giúp loại bỏ ngay các gói UDP lạ. |
| `2` | `version` | `uint8` | 1 B | Phiên bản giao thức (`0x01`). |
| `3` | `msg_type` | `uint8` | 1 B | Loại bản tin UDP (quy định tại Bảng 4.3). |
| `4` | `flags` | `uint8` | 1 B | Bitmask: `0x01` (`ACK`), `0x02` (`EOM` - Kết thúc bản tin/file), `0x04` (`BCAST` - Broadcast), `0x08` (`RETRANS` - Gói truyền lại). |
| `5` | `rwnd` | `uint8` | 1 B | **Receive Window** (`0..64` gói còn trống trong bộ đệm nhận — **Flow Control** *§3.5.5*). |
| `6 - 7` | `stream_id` | `uint16` | 2 B | Định danh luồng: `0` = Heartbeat, `1` = Chat, `2..65535` = Phiên truyền File (Chống HoL Blocking - *§3.5*). |
| `8 - 9` | `sender_id` | `uint16` | 2 B | ID người gửi do Server cấp lúc đăng nhập (dùng để Demultiplexing trên Server - *§3.2*). |
| `10 - 11` | `target_id` | `uint16` | 2 B | ID người nhận (`0` = Server, `0xFFFF` = Broadcast toàn phòng). |
| `12 - 15` | `seq_num` | `uint32` | 4 B | Số thứ tự gói tin tăng đơn điệu trên từng cặp `(sender_id, stream_id)` (*§3.4*). |
| `16 - 19` | `ack_num` | `uint32` | 4 B | Số thứ tự của gói tin được xác nhận theo chuẩn **Selective Repeat Individual ACK** (*§3.4.4*). |
| `20 - 21` | `payload_len` | `uint16` | 2 B | Độ dài phần dữ liệu đã mã hóa đi kèm theo sau ($0 \le \text{len} \le 1052$ B). |
| `22 - 23` | `checksum` | `uint16` | 2 B | Mã kiểm tra lỗi **CRC-16 / Internet Checksum** tính trên toàn bộ gói tin (với ô `checksum = 0` khi tính - *§3.3.2*). |

### 4.3. Danh mục Bản tin Toàn Hệ thống

| Nhóm                  | Bản tin               |       Kênh        | Nội dung Payload & Chức năng                                                                               |
| :-------------------- | :-------------------- | :---------------: | :--------------------------------------------------------------------------------------------------------- |
| **Control (TCP+TLS)** | `HELLO`               |    TLS `:9000`    | `{"type":"HELLO", "version":1, "udp_port":51000}` — Client mở phiên.                                       |
| **Control (TCP+TLS)** | `HELLO_ACK`           |    TLS `:9000`    | `{"type":"HELLO_ACK", "heartbeat_sec":3}` — Server xác nhận bắt tay.                                       |
| **Control (TCP+TLS)** | `AUTH_REQ`            |    TLS `:9000`    | `{"type":"AUTH_REQ", "username":"alice", "password":"123"}` — Đăng nhập/Tự đăng ký.                        |
| **Control (TCP+TLS)** | `AUTH_RES`            |    TLS `:9000`    | `{"type":"AUTH_RES", "ok":true, "user_id":1, "session_key":"...", "peers":[...]}`                          |
| **Control (TCP+TLS)** | `PEER_UPDATE`         |    TLS `:9000`    | `{"type":"PEER_UPDATE", "peers":[{"id":1,"name":"alice","ip":"...","udp_port":...}]}`                      |
| **Control (TCP+TLS)** | `LOGOUT`              |    TLS `:9000`    | `{"type":"LOGOUT"}` — Thoát chủ động; Server phản hồi và đóng phiên.                                       |
| **Data (UDP)**        | `HEARTBEAT` (`0x10`)  | UDP (`Stream 0`)  | Payload rỗng; gửi định kỳ mỗi `3s` để giữ trạng thái Online và cập nhật cổng UDP.                          |
| **Data (UDP)**        | `CHAT_MSG` (`0x11`)   | UDP (`Stream 1`)  | Chuỗi JSON `{"from":"alice", "text":"...", "ts":...}` đã mã hóa AES-GCM.                                   |
| **Data (UDP)**        | `FILE_INIT` (`0x20`)  | UDP (`Stream 2+`) | Metadata JSON `{"filename":"a.pdf", "size":1048576, "total_chunks":1024, "sha256":"..."}` (`seq_num = 0`). |
| **Data (UDP)**        | `FILE_CHUNK` (`0x21`) | UDP (`Stream 2+`) | Mảnh dữ liệu nhị phân thứ `seq_num` ($1 \dots N$, mỗi mảnh $\le 1024$ bytes trước mã hóa).                 |
| **Data (UDP)**        | `FILE_END` (`0x22`)   | UDP (`Stream 2+`) | Báo hiệu kết thúc truyền file (`seq_num = N + 1`, bật cờ `EOM`), kích hoạt kiểm tra `SHA-256`.             |
| **Data (UDP)**        | `FILE_DONE` (`0x23`)  | UDP (`Stream 1`)  | Bên nhận báo kết quả kiểm tra `SHA-256` (`{"stream_id":2, "ok":true}`) về cho người gửi.                   |
| **Reliability (UDP)** | `PACKET_ACK` (`0x30`) | UDP (`Stream 1+`) | Payload rỗng; xác nhận đã nhận đúng gói `ack_num = seq_num` kèm giá trị `rwnd` hiện tại.                   |

---

## 5. Sơ đồ Trạng thái (FSM) & Sequence Diagram

### 5.1. Sơ đồ Trạng thái Vòng đời Phiên Kết nối (Session Lifecycle FSM)

```mermaid
stateDiagram-v2
    [*] --> DISCONNECTED

    DISCONNECTED --> TLS_CONNECTING : User Login / Dial TCP + TLS (:9000)
    TLS_CONNECTING --> WAIT_HELLO_ACK : TLS Handshake OK / Send HELLO
    TLS_CONNECTING --> DISCONNECTED : TLS Error or Timeout / Close Socket

    WAIT_HELLO_ACK --> AUTHENTICATING : Rcv HELLO_ACK / Send AUTH_REQ
    WAIT_HELLO_ACK --> DISCONNECTED : Timeout / Close Socket

    AUTHENTICATING --> ONLINE : Rcv AUTH_RES OK / Save SessionKey & Start UDP Engine
    AUTHENTICATING --> DISCONNECTED : Rcv AUTH_RES Fail / Close Socket

    ONLINE --> ONLINE : Every 3s or App Data / Send HEARTBEAT, CHAT, FILE
    ONLINE --> CLOSING : User Quit / Send LOGOUT
    ONLINE --> DISCONNECTED : Socket Error or Server Timeout / Clean Up Goroutines

    CLOSING --> DISCONNECTED : Rcv LOGOUT Echo or 1s Timeout / Close TLS & UDP Sockets
```

### 5.2. Sơ đồ Trạng thái Truyền Tin Cậy Selective Repeat trên UDP (RDT Sender FSM — Kurose §3.4.4)

```mermaid
stateDiagram-v2
    [*] --> WAIT_FOR_DATA

    WAIT_FOR_DATA --> SEND_PACKET : App Chunk Ready (Window Open) / Encrypt, Checksum, Send UDP
    SEND_PACKET --> WAIT_FOR_DATA : in_flight < min(cwnd, peer_rwnd) / Buffer Packet & Start Timer
    SEND_PACKET --> WINDOW_FULL : in_flight >= min(cwnd, peer_rwnd) / Wait for ACK

    WINDOW_FULL --> WAIT_FOR_DATA : Rcv PACKET_ACK (ack_num) / Mark ACKed, Slide send_base, Update RTT & cwnd
    WAIT_FOR_DATA --> WAIT_FOR_DATA : Rcv PACKET_ACK (ack_num) / Mark ACKed, Slide send_base, Update RTT & cwnd

    WAIT_FOR_DATA --> RETRANSMIT : Packet Timeout (RTO Expired) / Resend Packet with RETRANS Flag
    WINDOW_FULL --> RETRANSMIT : Packet Timeout (RTO Expired) / Resend Packet with RETRANS Flag

    RETRANSMIT --> WAIT_FOR_DATA : Retransmit Done / Reduce cwnd = 0.7 * cwnd & Double RTO
```

### 5.3. Sequence Diagram (Bắt tay, Nhắn tin & Truyền File Selective Repeat qua Server Relay)

```mermaid
sequenceDiagram
    autonumber
    participant CA as Client A (Sender)
    participant S as Server (TLS Control + UDP Relay)
    participant CB as Client B (Receiver)

    Note over CA,CB: 1. Handshake & Authentication (TCP + TLS Port 9000)
    CA->>S: TLS HELLO (version=1, udp_port=51001)
    S-->>CA: TLS HELLO_ACK (heartbeat=3s)
    CA->>S: TLS AUTH_REQ (user=alice, password=123)
    S-->>CA: TLS AUTH_RES (ok=true, user_id=1, session_key=KeyA)
    S-->>CB: TLS PEER_UPDATE (online_peers=Alice, Bob)
    CA->>S: UDP HEARTBEAT (Stream=0, Sender=1)

    Note over CA,CB: 2. Hop-by-Hop Streaming Chat (UDP Port 9001 - Stream 1)
    CA->>S: UDP CHAT_MSG (Stream=1, Seq=1, Target=2, AES_KeyA)
    S-->>CA: UDP PACKET_ACK (Stream=1, Ack=1, Rwnd=64)
    Note over S: Server decrypts with KeyA and re-encrypts with KeyB
    S->>CB: UDP CHAT_MSG (Stream=1, Seq=1, Sender=1, AES_KeyB)
    CB-->>S: UDP PACKET_ACK (Stream=1, Ack=1, Rwnd=64)

    Note over CA,CB: 3. Selective Repeat File Transfer & HoL-Free Chat (Stream 2 vs Stream 1)
    CA->>S: UDP FILE_INIT (Stream=2, Seq=0, Target=2, Meta=demo.pdf, SHA256)
    S-->>CA: UDP PACKET_ACK (Stream=2, Ack=0)
    CA--xS: UDP FILE_CHUNK (Stream=2, Seq=1) - PACKET LOST
    CA->>S: UDP FILE_CHUNK (Stream=2, Seq=2)
    CA->>S: UDP CHAT_MSG (Stream=1, Seq=2, Text=Sending file...)
    Note right of S: Stream 1 Chat is ordered & forwarded immediately (No HoL Blocking)
    S->>CB: UDP CHAT_MSG (Stream=1, Seq=2, Text=Sending file...)
    S-->>CA: UDP PACKET_ACK (Stream=2, Ack=2) - Individual ACK for Seq=2
    Note left of CA: TimeoutInterval expires for Seq=1 -> Only resend Seq=1
    CA->>S: UDP FILE_CHUNK (Stream=2, Seq=1, Flag=RETRANS)
    S-->>CA: UDP PACKET_ACK (Stream=2, Ack=1) - Window slides past 1 and 2
    S->>CB: UDP Forward Chunks (Stream=2, Sender=1, Seq=0..2, FILE_END)
    CB-->>S: UDP PACKET_ACK (Stream=2, Ack=2)
    CB->>S: UDP FILE_DONE (Stream=1, Target=1, Status=SHA256_OK)
    S->>CA: UDP FILE_DONE (Stream=1, Sender=2, Status=SHA256_OK)
```

---

## 6. Cơ chế Hoạt động Chi tiết của các Module Cốt lõi

### 6.1. Mã hóa Payload AES-256-GCM & Kiểm tra Lỗi Checksum (`internal/protocol/`)
- **Đóng gói & Mã hóa:** Khi gửi một gói có Payload (`CHAT_MSG`, `FILE_INIT`, `FILE_CHUNK`, `FILE_END`, `FILE_DONE`), hàm `EncryptPayload(sessionKey, headerBytes[:22], plaintext)` sinh một `Nonce` ngẫu nhiên 12 bytes (`crypto/rand`), gọi `aesGCM.Seal(nonce, nonce, plaintext, headerBytes[:22])` để ghép `12B Nonce + Ciphertext + 16B Tag`. Sau đó điền `payload_len` và tính `CRC-16 Checksum` trên toàn bộ gói tin.
- **Giải mã & Kiểm tra:** Khi nhận gói UDP, bên nhận kiểm tra `CRC-16 Checksum` trước (nếu sai bit do đường truyền thì hủy gói ngay theo *Kurose §3.3.2*), sau đó tách `12B Nonce` đầu Payload để gọi `aesGCM.Open()` giải mã và xác thực Header.

### 6.2. Truyền Tin Cậy Selective Repeat, RTT Động & CUBIC (`internal/transport/`)
- **Cửa sổ trượt Selective Repeat (*Kurose §3.4.4*):**
  - Mỗi luồng `(SenderID, StreamID)` có biến `send_base` (gói nhỏ nhất chưa được ACK) và `next_seq`.
  - Khi nhận gói dữ liệu hợp lệ có `seq_num` nằm trong cửa sổ nhận `[rcv_base, rcv_base + MaxRecvBuffer - 1]`, bên nhận gửi trả ngay một gói `PACKET_ACK` có `ack_num = seq_num` và `rwnd = số chỗ trống còn lại`. Nếu `seq_num == rcv_base`, các gói liên tiếp đã nhận trong bộ đệm sẽ được đẩy lên tầng ứng dụng và `rcv_base` trượt lên.
- **Ước lượng RTT & Timeout (*Kurose §3.5.3*):**
  - Khi nhận `PACKET_ACK` cho một gói gửi lần đầu (không bật cờ `RETRANS`), tính `SampleRTT = now - SentTime`:
    $$\text{EstimatedRTT} = 0.875 \cdot \text{EstimatedRTT} + 0.125 \cdot \text{SampleRTT}$$
    $$\text{DevRTT} = 0.75 \cdot \text{DevRTT} + 0.25 \cdot |\text{SampleRTT} - \text{EstimatedRTT}|$$
    $$\text{TimeoutInterval} = \text{clamp}(\text{EstimatedRTT} + 4 \cdot \text{DevRTT}, \; 50\text{ ms}, \; 2000\text{ ms})$$
  - Một `time.Ticker` (`20 ms`) quét các gói đang chờ ACK: gói nào có `now - SentTime > TimeoutInterval` sẽ được gửi lại riêng lẻ với cờ `RETRANS` và nhân đôi `TimeoutInterval` tạm thời.
- **Điều khiển Tắc nghẽn CUBIC & Flow Control (*Kurose §3.5.5, §3.7*):**
  - Tổng số gói đang chờ ACK trên kết nối bị chặn bởi: `in_flight < min(int(cwnd), int(peer_rwnd))`.
  - Khi nhận ACK mới: nếu `cwnd < ssthresh` thì tăng `cwnd += 1.0` (*Slow Start*); nếu `cwnd >= ssthresh` thì tăng theo hàm CUBIC $W(t) = 0.4(t - K)^3 + W_{\max}$ với $K = \sqrt[3]{W_{\max} \cdot 0.3 / 0.4}$.
  - Khi có gói bị Timeout: đặt $W_{\max} = \text{cwnd}$, $\text{ssthresh} = \max(2.0, 0.7 \times \text{cwnd})$, và $\text{cwnd} = \text{ssthresh}$.

### 6.3. Định tuyến Hop-by-Hop & Chống HoL Blocking (`internal/server/` & `internal/client/`)
- **Chống HoL Blocking:** Luồng đọc UDP phân loại gói đã nhận theo thứ tự của từng `(SenderID, StreamID)` độc lập. Gói thuộc `StreamID = 1` (`CHAT_MSG`) đi vào `ChatChannel` hiển thị ngay; gói thuộc `StreamID >= 2` (`FILE_INIT`, `FILE_CHUNK`, `FILE_END`) đi vào `FileReassembler` của đúng cặp `(SenderID, StreamID)` đó.
- **Định tuyến Hop-by-Hop trên Server:**
  - Khi Client A gửi một gói dữ liệu lên Server (Chặng 1), `RDTConn` của A trên Server gửi trả `PACKET_ACK` cho A và giải mã lấy dữ liệu gốc.
  - Nếu là `CHAT_MSG` hoặc `FILE_DONE`: Server đóng gói lại với `sender_id = A`, mã hóa bằng `SessionKey` của người nhận B (hoặc lặp qua tất cả Online Peers nếu `target_id == 0xFFFF`) và đẩy vào hàng đợi gửi `RDTConn` của từng người nhận (Chặng 2).
  - Nếu là luồng truyền File (`FILE_INIT`, `FILE_CHUNK`, `FILE_END` tới `target_id = B`): Ngay khi mỗi mảnh dữ liệu hợp lệ từ A đến Server, Server giải mã bằng `Key_A`, giữ nguyên `sender_id = A`, `stream_id` và `seq_num`, mã hóa lại bằng `Key_B` rồi đưa vào cửa sổ gửi `RDTConn` xuống cho B.

---

## 7. Phần Để Mở Cho Người Lập Trình (What's Left to the Builder)

Các chi tiết cài đặt nội bộ dưới đây được giao toàn quyền quyết định cho người lập trình ở bước lập kế hoạch chi tiết (`/plan`) và viết code:
1. **Cấu trúc dữ liệu nội bộ trong Go:** Tự do chọn kiểu `map`, `slice`, hay `channel` cụ thể bên trong `RDTConn`, `SessionManager` và `FileReassembler` miễn đảm bảo an toàn đa luồng (`sync.Mutex` / `sync.RWMutex`).
2. **Giao diện HTML/CSS và Đường dẫn API cục bộ:** Tự do thiết kế bố cục giao diện trong `static/` và đặt tên các endpoint JSON giữa `app.js` và `http_bridge.go` (ví dụ: `POST /api/login`, `POST /api/chat`, `POST /api/send-file`, `GET /events` hoặc `GET /api/poll`), miễn hiển thị đủ: Danh sách Online Users, Chat chung/riêng, Thanh tiến trình gửi/nhận File (`Progress Bar`) và Thông số mạng (`RTT`, `cwnd`, `rwnd`).
3. **Cách truyền đường dẫn File cần gửi:** Để đơn giản hóa việc đọc file trên máy local, giao diện Web có thể cho người dùng chọn file qua `<input type="file">` (gửi nội dung hoặc tên file về `http_bridge.go`) hoặc nhập đường dẫn file trên máy cục bộ.
4. **Cơ chế Bơm lỗi (Fault Injection) khi Test:** Tự do cài đặt một biến tỷ lệ rớt gói giả lập (`DropRate float64`) ngay trong hàm gửi/nhận UDP của `rdt_udp.go` để viết Unit Test `rdt_loss_test.go` và chạy demo trực tiếp mà không cần viết thêm chương trình Proxy trung gian riêng biệt.
