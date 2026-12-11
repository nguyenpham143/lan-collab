# Thiết Kế Hệ Thống & Giao Thức Chốt (Unified System Design — Golang)

**Dự án:** Distributed and Streaming-based Client-Server Collaboration Application  
**Ngôn ngữ & Nền tảng:** Go (Golang 1.22+, chỉ sử dụng Standard Library, không dùng thư viện ngoài, không dùng `net/http`)

---

## 1. Kiến trúc Hệ thống Tổng quan (System Architecture)

Hệ thống kết hợp mô hình **Dual-Plane (2 Mặt phẳng giao tiếp)**, cơ chế **Hop-by-Hop Reliability & Encryption qua Server Relay**, và kiến trúc phần mềm **Tách biệt 3 Lớp (3-Tier Decoupling)**:

- **Control Plane (Mặt phẳng Điều khiển — TCP + TLS, Port `9000`):** Đảm nhiệm bắt tay khởi tạo phiên (`HELLO` / `HELLO_ACK`), đăng nhập/đăng ký mật khẩu (`AUTH_REQ` / `AUTH_RES` gửi qua đường hầm TLS, lưu băm kèm Salt tại Server), cấp định danh phiên `sender_id` (`user_id`) và khóa đối xứng `session_key` (AES-256), đồng bộ danh sách người dùng trực tuyến (`PEER_LIST` / `PEER_UPDATE`) và ngắt kết nối chủ động (`LOGOUT`). Hỗ trợ xuất `SSLKEYLOGFILE` (`KeyLogWriter`) để phục vụ giải mã gói tin TLS trên Wireshark khi kiểm thử.
- **Data/Streaming Plane (Mặt phẳng Dữ liệu — Custom RDT over Raw UDP, Port `9001`):** Đảm nhiệm duy trì trạng thái trực tuyến (`HEARTBEAT`), truyền tin nhắn thời gian thực Unicast/Broadcast (`CHAT_MSG`), và truyền file tin cậy (`FILE_INIT`, `FILE_CHUNK`, `FILE_END`, `FILE_DONE`). Mỗi kết nối Client ↔ Server vận hành độc lập theo từng chặng (**Hop-by-Hop**):
  - Phân luồng độc lập theo `StreamID` (`Stream 0` = Control/Heartbeat, `Stream 1` = Chat, `Stream 2+` = File Transfers) để **triệt tiêu hoàn toàn Head-of-Line (HoL) Blocking** (*Kurose & Ross §3.5 / QUIC*).
  - Đảm bảo độ tin cậy bằng **Selective Repeat (Individual ACK)** (*Kurose & Ross §3.4.4*), kiểm tra lỗi bit đường truyền bằng **Checksum (CRC-16)** (*§3.3.2*), ước lượng **RTT động kèm gấp đôi Timeout khi mất gói liên tiếp** (*§3.5.3*), kiểm soát luồng (**Flow Control `rwnd`** - *§3.5.5*), kiểm soát tắc nghẽn (**CUBIC Congestion Control `cwnd`** - *§3.7*), và bảo mật/chống giả mạo gói tin bằng **AES-256-GCM** (sử dụng `Nonce` ngẫu nhiên 12-byte cho mỗi lần gửi và xác thực toàn bộ 24-byte Header qua `AAD` - *§8.2, §8.3*).

```mermaid
flowchart TD
    subgraph ClientNode["Client Application (3-Layer Architecture)"]
        UI["Layer 3: Web UI (HTML / Vanilla JS)<br/>Online Users, Chat, Progress Bar, Network Stats"]
        Bridge["Local HTTP/1.1 Bridge (127.0.0.1:8080+)<br/>net.Listener + bufio (REST API & SSE)"]

        subgraph Layer2["Layer 2: Data & Protocol Processing"]
            Ctrl["Client Controller<br/>Session State, Chat & File Coordinator"]
            Proto["Protocol Framing<br/>TCP: 4B Length + JSON | UDP: 24B Header + Checksum"]
            Sec["Security & Integrity<br/>TLS Config, SHA-256 Hash, AES-256-GCM"]
            FileMgr["File Chunker & Reassembler<br/>1024B Chunks by (SenderID, StreamID)"]
        end

        subgraph Layer1["Layer 1: Network Transport (Raw Sockets)"]
            TLS_Conn["TLS Control Channel (TCP :9000)<br/>Handshake, Auth, Peer List"]
            UDP_Engine["RDT-UDP Engine (UDP :9001)<br/>Selective Repeat, EstimatedRTT, rwnd, CUBIC cwnd"]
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
        TLS_Srv["TLS Control Server (:9000)<br/>Goroutine per Client, SHA-256 Auth"]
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

---

## 2. Cấu trúc Tổ chức Mã nguồn (`src/` — Go Module)

Toàn bộ mã nguồn trong `src/` sử dụng **Go Standard Library** (`net`, `crypto/tls`, `crypto/aes`, `crypto/cipher`, `crypto/sha256`, `encoding/binary`, `encoding/json`, `bufio`, `sync`), biên dịch thành các file thực thi độc lập không phụ thuộc thư viện bên ngoài:

```text
src/
├── go.mod                        # module lancollab (Go 1.22+)
├── README.md                     # Hướng dẫn tạo cert, build, chạy Server/Client và kiểm thử
├── cmd/
│   ├── server/main.go            # Điểm khởi chạy Collaboration Server
│   ├── client/main.go            # Điểm khởi chạy Client (-ui http | console)
│   ├── gencert/main.go           # Công cụ sinh chứng chỉ TLS tự ký (Server Cert & Key)
│   └── simtest/main.go           # Công cụ mô phỏng 10-20 Clients & bơm lỗi rớt gói UDP
├── internal/
│   ├── protocol/                 # [LỚP 2: DATA & PROTOCOL PROCESSING]
│   │   ├── constants.go          # Hằng số cổng, MsgType, Flags, kích thước Chunk/Window
│   │   ├── control_msg.go        # Struct JSON cho kênh TCP/TLS + Framing 4-byte Length
│   │   ├── udp_packet.go         # Đóng gói/Giải mã Header nhị phân UDP 24-byte & CRC-16
│   │   ├── crypto.go             # TLS Config, băm mật khẩu SHA-256, mã hóa AES-256-GCM
│   │   └── file_chunker.go       # Cắt file thành chunk 1024B, ghép mảnh theo (SenderID, StreamID), SHA-256
│   ├── transport/                # [LỚP 1: NETWORK TRANSPORT LOGIC]
│   │   ├── tls_control.go        # Đọc/Ghi bản tin JSON có độ dài trên kết nối TCP+TLS
│   │   ├── rtt.go                # Tính EstimatedRTT, DevRTT, TimeoutInterval (Karn's Rule)
│   │   ├── congestion.go         # Bộ điều khiển tắc nghẽn CUBIC (cwnd) & Flow Control (rwnd)
│   │   └── rdt_udp.go            # Engine UDP: Cửa sổ trượt Selective Repeat, Individual ACK, Multiplexer
│   ├── server/                   # [SERVER / RELAY NODE]
│   │   ├── server.go             # Lắng nghe TLS :9000 & UDP :9001, quản lý Goroutines
│   │   ├── auth_store.go         # Xác thực người dùng (users.json với Salt + SHA-256)
│   │   ├── session_mgr.go        # Bảng trạng thái Online Peers, quét Timeout Heartbeat
│   │   └── router.go             # Định tuyến Hop-by-Hop (Giải mã khóa A -> Mã hóa khóa B & phát tiếp)
│   └── client/                   # [CLIENT NODE & LỚP 3: UI]
│       ├── controller.go         # Điều phối luồng Control TLS, RDT-UDP, Chat & File Transfer
│       ├── console_ui.go         # Giao diện dòng lệnh phục vụ debug nhanh
│       ├── http_bridge.go        # HTTP/1.1 Server viết tay trên net.Listener + bufio (SSE + JSON API)
│       └── static/               # Giao diện Web Client-side JS thuần (nhúng qua //go:embed)
│           ├── index.html
│           ├── style.css
│           └── app.js
└── tests/                        # [KIỂM THỬ ĐƠN VỊ & TÍCH HỢP]
    ├── protocol_test.go          # Kiểm thử đóng gói Header, Framing, AES-GCM tamper detection
    ├── rdt_loss_test.go          # Kiểm thử truyền File & chống HoL Blocking khi rớt 15% gói UDP
    └── server_concurrency_test.go# Kiểm thử 20 Clients đăng nhập và chat đồng thời (-race)
```

---

## 3. Đặc tả Giao thức Tầng Application (Protocol Specification)

### 3.1. Khuôn dạng Bản tin Kênh Điều khiển (TCP + TLS)
Mọi bản tin điều khiển trên kênh TCP/TLS gồm **4 bytes độ dài (`uint32`, Big-Endian)** theo sau bởi chuỗi JSON UTF-8 ($N \le 65536$ bytes):

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                   Length N (uint32, Big-Endian)               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|             UTF-8 JSON Payload (N bytes): {"type": ...}       ~
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

### 3.2. Khuôn dạng Gói tin Kênh Dữ liệu UDP (24-Byte Fixed Header + AES-256)
Mỗi gói UDP là **một đơn vị truyền tải độc lập** (không nhồi nhiều frame phức tạp). Phần Header cố định đúng **24 bytes (6 hàng $\times$ 4 bytes)** để ở dạng rõ (plaintext) giúp quan sát trực tiếp trên Wireshark, đi kèm trường **`checksum` (CRC-16 / Internet Checksum)** để phát hiện lỗi bit (*Kurose & Ross §3.3.2*):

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
~             AES-256 Encrypted Payload (0 .. 1100 B)           ~
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

| Byte Offset | Trường (Field) | Kiểu dữ liệu | Kích thước | Mô tả kỹ thuật (Đối chiếu Giáo trình Kurose & Ross) |
| :---: | :--- | :---: | :---: | :--- |
| `0 - 1` | `magic` | `uint16` | 2 B | Hằng số `0x4C43` (`"LC"`), loại bỏ nhanh các gói UDP lạ. |
| `2` | `version` | `uint8` | 1 B | Phiên bản giao thức (`0x01`). |
| `3` | `msg_type` | `uint8` | 1 B | Loại bản tin UDP (`HEARTBEAT`, `CHAT_MSG`, `FILE_INIT`, `FILE_CHUNK`, `FILE_END`, `PACKET_ACK`). |
| `4` | `flags` | `uint8` | 1 B | Bitmask: `0x01` (`ACK`), `0x02` (`EOM` - Kết thúc bản tin/file), `0x04` (`BCAST` - Broadcast), `0x08` (`RETRANS` - Gói truyền lại). |
| `5` | `rwnd` | `uint8` | 1 B | **Receive Window** (`0..255` gói còn trống trong bộ đệm nhận — **Flow Control** *§3.5.5*). |
| `6 - 7` | `stream_id` | `uint16` | 2 B | Định danh luồng: `0` = Heartbeat, `1` = Chat, `2..65535` = Phiên truyền File (Chống HoL Blocking - *§3.5*). |
| `8 - 9` | `sender_id` | `uint16` | 2 B | ID phiên người gửi do Server cấp khi `AUTH_RES` (dùng để Demultiplexing trên Server - *§3.2*). |
| `10 - 11` | `target_id` | `uint16` | 2 B | ID người nhận (`0` = Server, `0xFFFF` = Broadcast toàn mạng). |
| `12 - 15` | `seq_num` | `uint32` | 4 B | Số thứ tự gói tin tăng đơn điệu trên từng `(sender_id, stream_id)` (*§3.4*). |
| `16 - 19` | `ack_num` | `uint32` | 4 B | Số thứ tự của gói tin vừa nhận đúng theo chuẩn **Selective Repeat Individual ACK** (*§3.4.4*). |
| `20 - 21` | `payload_len` | `uint16` | 2 B | Độ dài phần dữ liệu đi kèm theo sau ($0 \le \text{len} \le 1100$ B). |
| `22 - 23` | `checksum` | `uint16` | 2 B | Mã kiểm tra lỗi **CRC-16 / Internet Checksum** tính trên toàn bộ gói tin (*§3.3.2*). |

> **Cấu trúc Bảo mật & Kích thước Gói UDP:**
> - **Cơ chế Nonce & Xác thực Header:** Mỗi lần gửi một gói UDP (kể cả khi truyền lại), hàm `AES-256-GCM` sinh một **`Nonce` ngẫu nhiên 12 bytes** (`crypto/rand`) đặt ở đầu phần Payload mã hóa (tuyệt đối không tái sử dụng Nonce), đồng thời truyền 22 bytes đầu của Header vào tham số `additionalData` (`AAD`) của `GCM`. Trong đó, trường `checksum` (CRC-16) kiểm tra lỗi bit ngẫu nhiên trên đường truyền vật lý (*Kurose §3.3.2*), còn `AES-GCM Tag (16 B) + AAD` bảo vệ tính bí mật và chống kẻ tấn công sửa đổi Header/Payload (*Kurose §8.2, §8.3*).
> - **Tổng kích thước gói UDP:** `24 B Header` + `12 B Nonce` + `Ciphertext (tối đa 1024 B)` + `16 B GCM Tag` $\le 1076\text{ Bytes}$ (nhỏ hơn ngưỡng MTU Ethernet $1500\text{ Bytes}$, tránh hoàn toàn phân mảnh IP).

### 3.3. Danh mục Bản tin Toàn Hệ thống

| Nhóm | Bản tin | Kênh | Ý nghĩa & Nội dung Payload |
| :--- | :--- | :---: | :--- |
| **Control (TCP+TLS)** | `HELLO` / `HELLO_ACK` | TLS `:9000` | Bắt tay khởi tạo phiên, trao đổi phiên bản và cổng `udp_port` của Client. |
| **Control (TCP+TLS)** | `AUTH_REQ` | TLS `:9000` | Gửi `action` (`login`/`register`), `username`, `password` (bọc trong đường hầm TLS). |
| **Control (TCP+TLS)** | `AUTH_RES` | TLS `:9000` | Trả về `ok`, `sender_id` (`user_id`), khóa `session_key` (AES-256) và danh sách `peers`. |
| **Control (TCP+TLS)** | `PEER_UPDATE` | TLS `:9000` | Server đẩy danh sách `peers` mới nhất qua hàng đợi gửi (outbound queue) của từng Client. |
| **Control (TCP+TLS)** | `LOGOUT` | TLS `:9000` | Client thông báo thoát chủ động; Server phản hồi `LOGOUT` (echo) và đóng phiên an toàn. |
| **Data (UDP)** | `HEARTBEAT` (`0x10`) | UDP (`Stream 0`) | Client gửi mỗi `3s` để duy trì trạng thái Online và cập nhật địa chỉ UDP trên Server. |
| **Data (UDP)** | `CHAT_MSG` (`0x11`) | UDP (`Stream 1`) | Tin nhắn văn bản UTF-8 (Unicast tới `target_id` hoặc Broadcast `0xFFFF`). |
| **Data (UDP)** | `FILE_INIT` (`0x20`) | UDP (`Stream 2+`) | Metadata JSON: `filename`, `filesize`, `total_chunks`, `sha256` (`seq_num = 0`). |
| **Data (UDP)** | `FILE_CHUNK` (`0x21`) | UDP (`Stream 2+`) | Mảnh dữ liệu nhị phân thứ `seq_num` ($1 \dots N$, mỗi mảnh $\le 1024$ bytes). |
| **Data (UDP)** | `FILE_END` (`0x22`) | UDP (`Stream 2+`) | Bản tin kết thúc truyền file (mang cờ `EOM`), kích hoạt kiểm tra toàn vẹn `SHA-256`. |
| **Data (UDP)** | `FILE_DONE` (`0x23`) | UDP (`Stream 1`) | Bên nhận báo ngược lại cho bên gửi kết quả kiểm tra `SHA-256` (`ok` / `corrupt`). |
| **Reliability (UDP)** | `PACKET_ACK` (`0x30`) | UDP (`Stream 1+`) | Xác nhận từng gói (**Individual ACK** `ack_num = seq_num`) kèm cửa sổ nhận `rwnd`. |

---

## 4. Sơ đồ Trạng thái (FSM / State Diagrams) & Sequence Diagram

### 4.1. Sơ đồ Trạng thái Vòng đời Phiên Kết nối (Session Lifecycle FSM)

```mermaid
stateDiagram-v2
    [*] --> DISCONNECTED

    DISCONNECTED --> TLS_CONNECTING : User Login / Dial TCP + TLS
    TLS_CONNECTING --> WAIT_HELLO_ACK : TLS Handshake OK / Send HELLO
    TLS_CONNECTING --> DISCONNECTED : TLS Error or Timeout / Close Socket

    WAIT_HELLO_ACK --> AUTHENTICATING : Rcv HELLO_ACK / Send AUTH_REQ
    WAIT_HELLO_ACK --> DISCONNECTED : Timeout / Close Socket

    AUTHENTICATING --> ONLINE : Rcv AUTH_RES OK / Save SessionKey & Start UDP
    AUTHENTICATING --> DISCONNECTED : Rcv AUTH_RES Fail / Close Socket

    ONLINE --> ONLINE : Every 3s or App Data / Send HEARTBEAT, CHAT, FILE
    ONLINE --> CLOSING : User Quit / Send LOGOUT
    ONLINE --> DISCONNECTED : Connection Lost / Clean Up Resources

    CLOSING --> DISCONNECTED : Rcv LOGOUT Echo / Close TLS & UDP Sockets
```

### 4.2. Sơ đồ Trạng thái Truyền Tin Cậy Selective Repeat trên UDP (RDT Sender FSM — Kurose §3.4.4)

```mermaid
stateDiagram-v2
    [*] --> WAIT_FOR_DATA

    WAIT_FOR_DATA --> SEND_PACKET : App Chunk Ready (Window Open) / Encrypt, Checksum, Send UDP
    SEND_PACKET --> WAIT_FOR_DATA : Window Not Full / Buffer Packet & Start Timer
    SEND_PACKET --> WINDOW_FULL : Window Full / Wait for ACK

    WINDOW_FULL --> WAIT_FOR_DATA : Rcv PACKET_ACK / Mark ACKed, Slide send_base, Update RTT & cwnd
    WAIT_FOR_DATA --> WAIT_FOR_DATA : Rcv PACKET_ACK / Mark ACKed, Slide send_base, Update RTT & cwnd

    WAIT_FOR_DATA --> RETRANSMIT : Packet Timeout (RTO Expired) / Resend Packet with RETRANS Flag
    WINDOW_FULL --> RETRANSMIT : Packet Timeout (RTO Expired) / Resend Packet with RETRANS Flag

    RETRANSMIT --> WAIT_FOR_DATA : Retransmit Done / Reduce cwnd = 0.7 * cwnd & Double RTO
```

### 4.3. Sequence Diagram (Handshake, Chat & Truyền File Selective Repeat qua Server Relay)

```mermaid
sequenceDiagram
    autonumber
    participant CA as Client A (Sender)
    participant S as Server (TLS Control + UDP Relay)
    participant CB as Client B (Receiver)

    Note over CA,CB: 1. Handshake & Authentication (TCP + TLS Port 9000)
    CA->>S: TLS HELLO (version=1, udp_port=51001)
    S-->>CA: TLS HELLO_ACK (heartbeat=3s)
    CA->>S: TLS AUTH_REQ (user=alice, password=secret)
    S-->>CA: TLS AUTH_RES (ok=true, sender_id=1, session_key=KeyA)
    S-->>CB: TLS PEER_UPDATE (online_peers=Alice, Bob)
    CA->>S: UDP HEARTBEAT (Stream=0, Sender=1, AES_KeyA)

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
    S->>CB: UDP Forward Chunks (Stream=2, Sender=1, Seq=1..2, FILE_END)
    CB-->>S: UDP PACKET_ACK (Stream=2, Ack=2)
    CB->>S: UDP FILE_DONE (Stream=1, Target=1, Status=SHA256_OK)
    S->>CA: UDP FILE_DONE (Stream=1, Sender=2, Status=SHA256_OK)
```

---

## 5. Thiết kế Chi tiết các Cơ chế Kỹ thuật Cốt lõi (Bám sát Giáo trình Kurose & Ross v8.0)

1. **Độ tin cậy & Mã hóa Theo Từng Chặng (Hop-by-Hop Reliability & Re-encryption — Chương 2 & 8):**
   - Mỗi Client $i$ thiết lập một khóa đối xứng `SessionKey_i` (AES-256) qua kênh TLS và một phiên truyền tin cậy RDT độc lập với Server.
   - Khi Client A gửi bản tin Unicast (tới B) hoặc Broadcast (tới mọi người), chặng 1 (`Client A ↔ Server`) xác nhận `PACKET_ACK` trực tiếp. Sau đó Server giải mã Payload bằng `SessionKey_A`, giữ nguyên trường `sender_id = A` và `stream_id` (hoặc cấp `seq_num` theo từng luồng `(sender_id, stream_id)` về phía B), mã hóa lại bằng `SessionKey_B` rồi đưa vào cửa sổ gửi chặng 2 (`Server ↔ Client B`). Khi B ghép xong file và kiểm tra `SHA-256`, B gửi bản tin `FILE_DONE` báo kết quả về cho A.
2. **Loại bỏ Head-of-Line (HoL) Blocking bằng Đa luồng `Stream_ID` (Chương 3 — Mục 3.5 QUIC):**
   - Bộ nhận UDP phân tách bộ đệm theo khóa tổng hợp `(SenderID, StreamID)`. Mỗi luồng có biến `send_base` và `rcv_base` độc lập.
   - `Stream 1` (`CHAT_MSG`) được sắp xếp đúng thứ tự trong phạm vi `Stream 1` và đẩy lên giao diện ngay lập tức mà không bao giờ phải chờ các gói bị rớt của `Stream 2+` (`FILE_CHUNK`).
3. **Selective Repeat với Individual ACK & Ước lượng RTT Động (Chương 3 — Mục 3.4.4 & 3.5.3):**
   - Đúng theo mô hình **Selective Repeat** trong *Kurose & Ross Hình 3.23 – 3.26*: bên nhận lưu các gói đến vượt thứ tự vào bộ đệm cửa sổ nhận và gửi trả `PACKET_ACK(ack_num = seq_num)` cho từng gói nhận đúng. Bên gửi đánh dấu từng gói đã nhận ACK trong cửa sổ `[send_base, send_base + N - 1]`; khi `send_base` được ACK thì trượt cửa sổ lên gói chưa ACK nhỏ nhất tiếp theo, và chỉ truyền lại đúng gói nào bị quá hạn `TimeoutInterval`.
   - Với các gói nhận ACK lần đầu (không mang cờ `RETRANS` theo *Karn's Rule*), bên gửi cập nhật RTT theo công thức *Kurose & Ross §3.5.3*:
     $$\text{EstimatedRTT} = 0.875 \cdot \text{EstimatedRTT} + 0.125 \cdot \text{SampleRTT}$$
     $$\text{DevRTT} = 0.75 \cdot \text{DevRTT} + 0.25 \cdot |\text{SampleRTT} - \text{EstimatedRTT}|$$
     $$\text{TimeoutInterval} = \text{clamp}(\text{EstimatedRTT} + 4 \cdot \text{DevRTT}, \; 50\text{ ms}, \; 2000\text{ ms})$$
     Khi một gói bị Timeout liên tiếp, `TimeoutInterval` được nhân đôi (*Exponential Backoff* — *Kurose §3.5.3*).
4. **Kiểm soát Luồng (`rwnd`) & Kiểm soát Tắc nghẽn (`CUBIC cwnd`) (Chương 3 — Mục 3.5.5 & 3.7):**
   - **Flow Control:** Bên nhận thông báo số slot trống còn lại trong bộ đệm nhận qua trường `rwnd` (8-bit, từ `0..255` gói) của mỗi gói `PACKET_ACK`.
   - **Congestion Control:** Bên gửi duy trì cửa sổ tắc nghẽn `cwnd` cho toàn kết nối UDP (khởi tạo `4` gói). Khi nhận ACK, `cwnd` tăng theo hàm bậc ba CUBIC $W(t) = C(t - K)^3 + W_{\max}$ (hoặc Slow Start khi $cwnd < ssthresh$). Khi xảy ra Timeout mất gói, $W_{\max} = cwnd$ và $cwnd = \max(2, \lfloor 0.7 \times cwnd \rfloor)$. Tổng số gói đang bay trên kết nối (`total_in_flight`) luôn thỏa mãn: $\text{total\_in\_flight} \le \min(\text{cwnd}, \text{peer\_rwnd})$.
5. **Giao diện Web Client-side JS qua HTTP/1.1 Server Viết Tay (Chương 2 — Mục 2.2):**
   - Để tuân thủ nghiêm ngặt quy định không dùng HTTP framework, `internal/client/http_bridge.go` sử dụng trực tiếp `net.Listener` (`127.0.0.1:8080+`) và `bufio.Reader` để đọc dòng Request HTTP/1.1 theo đúng cấu trúc bản tin HTTP trong *Chương 2*, phục vụ các file tĩnh `index.html`, `style.css`, `app.js` và giao tiếp với trình duyệt qua JSON API / SSE.
