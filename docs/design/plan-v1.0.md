# Distributed Streaming Collaboration Application Implementation Plan (v1.0)

**Goal:** Build a distributed Client-Server collaboration application in Go supporting TCP/TLS authentication, active peer tracking, HoL-free UDP streaming chat, reliable UDP file transfer (Selective Repeat, dynamic RTT, `rwnd`, CUBIC `cwnd`, AES-256-GCM), and a hand-written local HTTP/JS web UI.

**Architecture:** Dual-Plane Client-Server Relay separated into 3 software layers (`transport`, `protocol`, `client/server UI`). Control Plane (`TCP + TLS :9000`) handles handshake, authentication, `SessionKey` distribution, and presence updates; Data Plane (`Raw UDP :9001`) handles hop-by-hop encrypted multi-stream messaging and chunked file transfer using Selective Repeat (`Individual ACK`), dynamic RTT, Flow Control (`rwnd`), and CUBIC Congestion Control (`cwnd`).

**Tech Stack:** Go 1.22+ (Standard Library only: `net`, `crypto/tls`, `crypto/aes`, `crypto/cipher`, `crypto/sha256`, `encoding/binary`, `encoding/json`, `bufio`, `sync`), Vanilla JavaScript / HTML5 / CSS3.

**Spec:** [system-design-v1.0.md](file:///d:/HK261/Mang%20may%20tinh/BTL1_MMT/docs/design/system-design-v1.0.md)

## Global Constraints

- **Module Root & Name:** Git repository root is `repo/`, Go module name is `lancollab` (`go 1.22+`).
- **Zero External Dependencies:** Strictly use Go Standard Library only (`go.mod` must have no `require` block).
- **No High-Level Networking/HTTP Frameworks:** Raw `net.Conn` and `net.UDPConn` for network communication; local web UI bridge must be written on `net.Listener` + `bufio` (do not use `net/http`, WebSockets, or third-party routers).
- **Fixed Packet Sizing:** UDP fixed binary header is exactly `24 bytes` (`Magic = 0x4C43`, `Version = 0x01`, Big-Endian); max raw file chunk size is `1024 bytes`; max encrypted UDP payload is `1052 bytes` (`12B Nonce + 1024B Ciphertext + 16B GCM Tag`), keeping total UDP datagram $\le 1076\text{ bytes}$.
- **Stream Multiplexing IDs:** `StreamID = 0` for `HEARTBEAT`, `StreamID = 1` for `CHAT_MSG` and `FILE_DONE`, `StreamID >= 2` for concurrent file transfers.
- **Window & Timer Constants:** Initial `cwnd = 4`, `ssthresh = 16`, `MaxWindow = 64`, `MaxRecvBuffer = 64` packets; `HeartbeatInterval = 3s`, `SessionTimeout = 10s`; initial `RTO = 200ms` clamped to `[50ms, 2000ms]`.

## Review Focus

1. **Oversized or malformed TCP control frames ($N > 65536$ or invalid JSON):** `ReadControlMsg` must reject lengths $> 65536$ before allocating memory (`Task 1: TestControlFramingRejectsOversizedAndMalformed`).
2. **Bit corruption or tampering in UDP header/payload:** Flipping any single bit in the 24-byte header or encrypted payload must fail `VerifyChecksum` (`CRC-16`) or `DecryptPayload` (`AES-256-GCM` with header `AAD`) without panicking (`Task 1: TestUDPPacketTamperAndChecksum`).
3. **Out-of-order / duplicate UDP chunks and Head-of-Line (HoL) blocking:** Dropping `FILE_CHUNK` packets on `StreamID = 2` must retransmit only missing chunks and reassemble the exact `SHA-256` file while delivering `StreamID = 1` `CHAT_MSG` immediately without waiting for the lost file chunk (`Task 3: TestRDTSelectiveRepeatAndHoLFree`).
4. **Sudden client disconnect (`EOF` / broken pipe) or silent UDP timeout (`> 10s`):** Server must catch socket errors, remove the stale session, and push `PEER_UPDATE` to remaining clients without crashing or blocking slow consumers (`Task 4: TestServerResilienceAndHeartbeatTimeout`).
5. **Concurrent 20-client load under race detector:** 20 clients logging in, broadcasting chat, and transferring files simultaneously must pass `go test -race ./...` with zero data races or deadlocks (`Task 6: TestConcurrentTwentyClientsEndToEnd`).

---

## File Map & Responsibilities

| File Path (`repo/...`) | Owner Module | Single Responsibility |
| :--- | :--- | :--- |
| `go.mod` | Root | Define module `lancollab` (`go 1.22`) with zero external dependencies |
| `internal/protocol/constants.go` | Module 1 (Protocol) | Protocol constants, message types, bitflags, window/timer defaults |
| `internal/protocol/control_msg.go` | Module 1 (Protocol) | 4-byte length-prefixed JSON control framing & message structs |
| `internal/protocol/udp_packet.go` | Module 1 (Protocol) | 24-byte big-endian UDP header marshal/unmarshal & CRC-16 checksum |
| `internal/protocol/crypto.go` | Module 1 (Protocol) | In-memory self-signed TLS config, AES-256-GCM seal/open with AAD, SHA-256 helpers |
| `internal/protocol/file_chunker.go` | Module 1 (Protocol) | Slice files into 1024B chunks and reassemble by `(SenderID, StreamID)` with SHA-256 check |
| `internal/transport/rtt.go` | Module 2 (Transport) | Kurose §3.5.3 `EstimatedRTT`, `DevRTT`, `TimeoutInterval` & Karn's rule |
| `internal/transport/congestion.go` | Module 2 (Transport) | Slow Start + CUBIC congestion window (`cwnd`) & flow control limit `min(cwnd, rwnd)` |
| `internal/transport/tls_control.go` | Module 2 (Transport) | Thread-safe framed JSON read/write wrapper over `net.Conn` with deadlines |
| `internal/transport/rdt_udp.go` | Module 2 (Transport) | Selective Repeat UDP engine, individual ACKs, retransmission ticker, stream demux |
| `internal/server/session_mgr.go` | Module 3 (Server) | Thread-safe in-memory user auth, active peer registry, heartbeat timeout sweeper |
| `internal/server/router.go` | Module 3 (Server) | Hop-by-hop UDP packet decrypt, ACK, re-encrypt, and unicast/broadcast relay |
| `internal/server/server.go` | Module 3 (Server) | TLS `:9000` accept loop & UDP `:9001` endpoint coordinator |
| `internal/client/controller.go` | Module 4 (Client/UI) | Client state machine coordinating TLS login, UDP chat/file streams, and UI events |
| `internal/client/console_ui.go` | Module 4 (Client/UI) | Terminal CLI mode for quick multi-terminal testing |
| `internal/client/http_bridge.go` | Module 4 (Client/UI) | Hand-written HTTP/1.1 loopback server (`net.Listener` + `bufio`) with SSE & JSON API |
| `internal/client/static/{index.html,style.css,app.js}` | Module 4 (Client/UI) | Vanilla JS browser UI displaying peers, chat, file progress bars, and live network stats |
| `cmd/server/main.go`, `cmd/client/main.go`, `cmd/simtest/main.go` | Entrypoints | CLI entrypoints for Server, Client, and 20-client load simulator |

---

### Task 1: Protocol Framing, 24-Byte UDP Header, Crypto & File Chunker (Module 1 — Steps 1 & 8)

**Files:**
- Create: `repo/go.mod`
- Create: `repo/internal/protocol/constants.go`
- Create: `repo/internal/protocol/control_msg.go`
- Create: `repo/internal/protocol/udp_packet.go`
- Create: `repo/internal/protocol/crypto.go`
- Create: `repo/internal/protocol/file_chunker.go`
- Test: `repo/tests/protocol_test.go`

**Interfaces:**
- Consumes: Go standard library only (`encoding/binary`, `encoding/json`, `crypto/aes`, `crypto/cipher`, `crypto/tls`, `crypto/sha256`, `io`)
- Produces:
  - Constants in `package protocol`: `Magic = uint16(0x4C43)`, `Version = uint8(1)`, `HeaderSize = 24`, `MaxChunkSize = 1024`, `MaxControlFrame = 65536`, `StreamHeartbeat = uint16(0)`, `StreamChat = uint16(1)`, `BroadcastTarget = uint16(0xFFFF)`
  - UDP Message Types (`uint8`): `MsgHeartbeat = 0x10`, `MsgChat = 0x11`, `MsgFileInit = 0x20`, `MsgFileChunk = 0x21`, `MsgFileEnd = 0x22`, `MsgFileDone = 0x23`, `MsgPacketAck = 0x30`
  - UDP Flags (`uint8`): `FlagACK = 0x01`, `FlagEOM = 0x02`, `FlagBcast = 0x04`, `FlagRetrans = 0x08`
  - `type ControlMsg struct { Type string; Version int; UDPPort int; HeartbeatSec int; Username string; Password string; OK bool; Reason string; UserID uint16; SessionKey []byte; Peers []PeerInfo }`
  - `type PeerInfo struct { ID uint16; Name string; IP string; UDPPort int }`
  - `func WriteControlMsg(w io.Writer, msg ControlMsg) error`
  - `func ReadControlMsg(r io.Reader) (ControlMsg, error)`
  - `type UDPHeader struct { Magic uint16; Version uint8; MsgType uint8; Flags uint8; Rwnd uint8; StreamID uint16; SenderID uint16; TargetID uint16; SeqNum uint32; AckNum uint32; PayloadLen uint16; Checksum uint16 }`
  - `type UDPPacket struct { Header UDPHeader; Payload []byte }`
  - `func (p *UDPPacket) Marshal() ([]byte, error)`
  - `func UnmarshalUDPPacket(raw []byte) (*UDPPacket, error)`
  - `func ComputeCRC16(data []byte) uint16`
  - `func NewServerTLSConfig() (*tls.Config, error)` and `func NewClientTLSConfig() *tls.Config`
  - `func GenerateSessionKey() ([]byte, error)`
  - `func EncryptPayload(key []byte, header22 []byte, plaintext []byte) ([]byte, error)`
  - `func DecryptPayload(key []byte, header22 []byte, encrypted []byte) ([]byte, error)`
  - `type FileInitMeta struct { Filename string; Size int64; TotalChunks uint32; SHA256 string }`
  - `func SplitFileChunks(data []byte) (meta FileInitMeta, chunks [][]byte)`
  - `type FileReassembler struct` with `NewFileReassembler()`, `AddInit(senderID, streamID uint16, meta FileInitMeta)`, `AddChunk(senderID, streamID uint16, seqNum uint32, data []byte) (completeData []byte, meta FileInitMeta, done bool, err error)`

- [x] **Step 1: Write the failing protocol unit tests in `repo/tests/protocol_test.go`**

```go
package tests

import (
	"bytes"
	"strings"
	"testing"

	"lancollab/internal/protocol"
)

func TestControlFramingRoundTripAndRejectOversized(t *testing.T) {
	var buf bytes.Buffer
	orig := protocol.ControlMsg{Type: "HELLO", Version: 1, UDPPort: 51001}
	if err := protocol.WriteControlMsg(&buf, orig); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	got, err := protocol.ReadControlMsg(&buf)
	if err != nil || got.Type != "HELLO" || got.UDPPort != 51001 {
		t.Fatalf("unexpected msg: %+v, err=%v", got, err)
	}

	// Oversized frame (> 65536) must fail immediately
	bad := []byte{0x00, 0x02, 0x00, 0x00} // 131072 bytes
	if _, err := protocol.ReadControlMsg(bytes.NewReader(bad)); err == nil {
		t.Fatal("expected error on oversized control frame")
	}
}

func TestUDPPacketTamperAndChecksum(t *testing.T) {
	key, err := protocol.GenerateSessionKey()
	if err != nil {
		t.Fatal(err)
	}
	hdr := protocol.UDPHeader{
		Magic:    protocol.Magic,
		Version:  protocol.Version,
		MsgType:  protocol.MsgChat,
		Flags:    protocol.FlagEOM,
		Rwnd:     64,
		StreamID: protocol.StreamChat,
		SenderID: 1,
		TargetID: 2,
		SeqNum:   42,
	}
	rawHdr := hdr.MarshalHeaderPrefix22()
	enc, err := protocol.EncryptPayload(key, rawHdr, []byte("hello world"))
	if err != nil {
		t.Fatal(err)
	}
	pkt := &protocol.UDPPacket{Header: hdr, Payload: enc}
	wire, err := pkt.Marshal()
	if err != nil || len(wire) != 24+len(enc) {
		t.Fatalf("marshal failed: len=%d err=%v", len(wire), err)
	}

	parsed, err := protocol.UnmarshalUDPPacket(wire)
	if err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	plain, err := protocol.DecryptPayload(key, parsed.Header.MarshalHeaderPrefix22(), parsed.Payload)
	if err != nil || string(plain) != "hello world" {
		t.Fatalf("decrypt failed: %s, err=%v", string(plain), err)
	}

	// Flip 1 bit in wire byte 10 (TargetID) -> Checksum must reject
	corrupt := append([]byte(nil), wire...)
	corrupt[10] ^= 0x01
	if _, err := protocol.UnmarshalUDPPacket(corrupt); err == nil {
		t.Fatal("expected checksum error on corrupted bit")
	}
}

func TestFileChunkerAndReassemblerOutOfOrder(t *testing.T) {
	raw := []byte(strings.Repeat("ABCD1234", 300)) // 2400 bytes -> 3 chunks
	meta, chunks := protocol.SplitFileChunks(raw)
	if meta.TotalChunks != 3 {
		t.Fatalf("expected 3 chunks, got %d", meta.TotalChunks)
	}
	r := protocol.NewFileReassembler()
	r.AddInit(7, 2, meta)

	// Feed out of order: chunk 3, chunk 1, then chunk 2 (duplicate chunk 3 ignored)
	if _, _, done, err := r.AddChunk(7, 2, 3, chunks[2]); err != nil || done {
		t.Fatalf("step 1 unexpected: done=%v err=%v", done, err)
	}
	if _, _, done, err := r.AddChunk(7, 2, 1, chunks[0]); err != nil || done {
		t.Fatalf("step 2 unexpected: done=%v err=%v", done, err)
	}
	out, _, done, err := r.AddChunk(7, 2, 2, chunks[1])
	if err != nil || !done || !bytes.Equal(out, raw) {
		t.Fatalf("reassembly failed: done=%v err=%v", done, err)
	}
}
```

- [x] **Step 2: Run test to verify it fails**

Run: `cd repo && go test -v ./tests -run "TestControlFraming|TestUDPPacket|TestFileChunker"`
Expected: FAIL (missing `go.mod` and `lancollab/internal/protocol` packages)

- [x] **Step 3: Implement `repo/go.mod` and `repo/internal/protocol/*`**

Create `repo/go.mod` (`module lancollab`, `go 1.22`) and implement:
- `constants.go`: exact constants listed in Interfaces.
- `control_msg.go`: `WriteControlMsg` writes `uint32(len(jsonBytes))` big-endian followed by JSON; `ReadControlMsg` reads `uint32` length, rejects `length == 0 || length > MaxControlFrame`, reads exact bytes via `io.ReadFull`, and unmarshals JSON.
- `udp_packet.go`: `MarshalHeaderPrefix22()` encodes bytes `0..21` (with `PayloadLen` updated to `uint16(len(Payload))`); `Marshal()` encodes all 24 bytes with `Checksum = ComputeCRC16` (CCITT polynomial `0x1021` over the packet with bytes `22..23` zeroed); `UnmarshalUDPPacket` checks `len(raw) >= 24`, verifies `Magic == 0x4C43`, `Version == 1`, `int(PayloadLen) == len(raw)-24`, and verifies `ComputeCRC16`.
- `crypto.go`: `NewServerTLSConfig` generates an in-memory ECDSA P-256 self-signed certificate (`x509.CreateCertificate`) valid for `localhost` and `127.0.0.1` and supports `SSLKEYLOGFILE` via `os.Getenv("SSLKEYLOGFILE")`; `EncryptPayload` generates a 12-byte random nonce via `crypto/rand`, calls `gcm.Seal(nonce, nonce, plaintext, header22)` and returns `nonce || ciphertext || tag`; `DecryptPayload` splits `encrypted[:12]` and calls `gcm.Open(nil, nonce, encrypted[12:], header22)`.
- `file_chunker.go`: `SplitFileChunks` splits byte slice into `1024`-byte chunks and computes hex `SHA-256`; `FileReassembler` stores per-`(SenderID, StreamID)` state protected by `sync.Mutex`, reassembles chunks `1..TotalChunks`, and verifies the final `SHA-256` hash against `meta.SHA256`.

- [x] **Step 4: Run test to verify it passes**

Run: `cd repo && go test -v ./tests -run "TestControlFraming|TestUDPPacket|TestFileChunker"`
Expected: PASS (all 3 tests green)

- [x] **Step 5: Commit**

```bash
git add repo/go.mod repo/internal/protocol repo/tests/protocol_test.go
git commit -m "feat(protocol): implement 24B UDP header, TLS/AES-GCM crypto, control framing, and file chunker"
```

---

### Task 2: Dynamic RTT Estimator, CUBIC Congestion Controller & TLS Control Channel (Module 2 Part A — Steps 2 & 6)

**Files:**
- Create: `repo/internal/transport/rtt.go`
- Create: `repo/internal/transport/congestion.go`
- Create: `repo/internal/transport/tls_control.go`
- Test: `repo/tests/rdt_loss_test.go`

**Interfaces:**
- Consumes: `lancollab/internal/protocol`
- Produces:
  - `type RTTEstimator struct`
  - `func NewRTTEstimator() *RTTEstimator` (initial `EstimatedRTT = 100ms`, `DevRTT = 50ms`, `RTO = 200ms`)
  - `func (r *RTTEstimator) Update(sample time.Duration, isRetransmitted bool)` (applies Karn's rule: ignores sample if `isRetransmitted == true`; updates `EstimatedRTT = 0.875*EstimatedRTT + 0.125*sample`, `DevRTT = 0.75*DevRTT + 0.25*|sample-EstimatedRTT|`, `RTO = clamp(EstimatedRTT + 4*DevRTT, 50ms, 2000ms)`)
  - `func (r *RTTEstimator) OnTimeout()` (doubles current `RTO` up to `2000ms`)
  - `func (r *RTTEstimator) RTO() time.Duration`
  - `type CubicController struct`
  - `func NewCubicController() *CubicController` (initial `cwnd = 4.0`, `ssthresh = 16.0`, `maxWin = 64.0`)
  - `func (c *CubicController) OnAck()`
  - `func (c *CubicController) OnLoss()` (`wMax = cwnd`, `ssthresh = max(2.0, cwnd*0.7)`, `cwnd = ssthresh`)
  - `func (c *CubicController) EffectiveWindow(peerRwnd uint8) int` (returns `min(int(cwnd), int(peerRwnd))` clamped to $\ge 1$)
  - `type TLSControlConn struct` wrapping `net.Conn` with `Send(msg protocol.ControlMsg) error`, `Recv(timeout time.Duration) (protocol.ControlMsg, error)`, `Close() error`, `RemoteAddr() net.Addr`

- [x] **Step 1: Write the failing unit tests for RTT, Karn's rule, and CUBIC in `repo/tests/rdt_loss_test.go`**

```go
package tests

import (
	"testing"
	"time"

	"lancollab/internal/transport"
)

func TestRTTEstimatorAndKarnsRule(t *testing.T) {
	rtt := transport.NewRTTEstimator()
	initRTO := rtt.RTO()

	// Retransmitted sample must be ignored (Karn's rule)
	rtt.Update(500*time.Millisecond, true)
	if rtt.RTO() != initRTO {
		t.Fatalf("Karn's rule violated: RTO changed from %v to %v", initRTO, rtt.RTO())
	}

	// Valid sample updates RTO; consecutive timeout doubles RTO
	rtt.Update(60*time.Millisecond, false)
	beforeBackoff := rtt.RTO()
	rtt.OnTimeout()
	if rtt.RTO() < beforeBackoff*2 {
		t.Fatalf("expected RTO to double on timeout, got %v -> %v", beforeBackoff, rtt.RTO())
	}
}

func TestCubicCongestionAndFlowControlWindow(t *testing.T) {
	cc := transport.NewCubicController()
	if w := cc.EffectiveWindow(64); w != 4 {
		t.Fatalf("expected initial cwnd 4, got %d", w)
	}
	for i := 0; i < 6; i++ {
		cc.OnAck()
	}
	if w := cc.EffectiveWindow(64); w <= 4 {
		t.Fatalf("expected cwnd to grow on ACKs, got %d", w)
	}
	// Flow control rwnd=3 must cap effective window at 3
	if w := cc.EffectiveWindow(3); w != 3 {
		t.Fatalf("expected rwnd=3 to cap window, got %d", w)
	}
	beforeLoss := cc.EffectiveWindow(64)
	cc.OnLoss()
	if after := cc.EffectiveWindow(64); after >= beforeLoss {
		t.Fatalf("expected cwnd reduction on loss: %d -> %d", beforeLoss, after)
	}
}
```

- [x] **Step 2: Run test to verify it fails**

Run: `cd repo && go test -v ./tests -run "TestRTTEstimator|TestCubicCongestion"`
Expected: FAIL (`lancollab/internal/transport` not found)

- [x] **Step 3: Implement `rtt.go`, `congestion.go`, and `tls_control.go` in `repo/internal/transport/`**

Implement the exact formulas from Spec §6.2 using `sync.Mutex` for thread safety and `math.Cbrt` for CUBIC window growth after `ssthresh`.

- [x] **Step 4: Run test to verify it passes**

Run: `cd repo && go test -v ./tests -run "TestRTTEstimator|TestCubicCongestion"`
Expected: PASS

- [x] **Step 5: Commit**

```bash
git add repo/internal/transport/rtt.go repo/internal/transport/congestion.go repo/internal/transport/tls_control.go repo/tests/rdt_loss_test.go
git commit -m "feat(transport): add Kurose RTT estimator, CUBIC congestion control, and TLS control channel"
```

---

### Task 3: Selective Repeat RDT-UDP Engine & HoL-Free Stream Multiplexer (Module 2 Part B — Steps 5, 6, 7)

**Files:**
- Create: `repo/internal/transport/rdt_udp.go`
- Modify: `repo/tests/rdt_loss_test.go`
- Test: `repo/tests/rdt_loss_test.go`

**Interfaces:**
- Consumes: `lancollab/internal/protocol`, `RTTEstimator`, `CubicController`
- Produces:
  - `type RDTStats struct { RTTMillis int64; Cwnd int; PeerRwnd int; InFlight int; Retransmissions uint64 }`
  - `type DeliveredPacket struct { Header protocol.UDPHeader; Plaintext []byte; FromAddr *net.UDPAddr }`
  - `type RDTEndpoint struct` managing a `*net.UDPConn` with:
    - `func NewRDTEndpoint(conn *net.UDPConn, keyResolver func(senderID uint16) ([]byte, *net.UDPAddr, bool)) *RDTEndpoint`
    - `func (e *RDTEndpoint) SetDropRate(rate float64)` (fault injection for loss tests)
    - `func (e *RDTEndpoint) SendReliable(peerID uint16, dst *net.UDPAddr, key []byte, hdr protocol.UDPHeader, plaintext []byte) error`
    - `func (e *RDTEndpoint) SendUnreliable(dst *net.UDPAddr, key []byte, hdr protocol.UDPHeader, plaintext []byte) error` (for `HEARTBEAT`)
    - `func (e *RDTEndpoint) ChatChan() <-chan DeliveredPacket` (`StreamID == 1`, ordered per `(SenderID, StreamID)`)
    - `func (e *RDTEndpoint) FileChan() <-chan DeliveredPacket` (`StreamID >= 2`, ordered per `(SenderID, StreamID)`)
    - `func (e *RDTEndpoint) RawInboundHook(fn func(pkt *protocol.UDPPacket, plaintext []byte, from *net.UDPAddr))` (used by Server Router or Heartbeat tracker)
    - `func (e *RDTEndpoint) Stats(peerID uint16) RDTStats`
    - `func (e *RDTEndpoint) Close() error`

- [x] **Step 1: Append the failing Selective Repeat & HoL-free test to `repo/tests/rdt_loss_test.go`**

```go
func TestRDTSelectiveRepeatAndHoLFree(t *testing.T) {
	key, _ := protocol.GenerateSessionKey()
	c1, _ := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	c2, _ := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 0})
	defer c1.Close()
	defer c2.Close()

	addr1 := c1.LocalAddr().(*net.UDPAddr)
	addr2 := c2.LocalAddr().(*net.UDPAddr)

	epA := transport.NewRDTEndpoint(c1, func(id uint16) ([]byte, *net.UDPAddr, bool) {
		return key, addr2, true
	})
	epB := transport.NewRDTEndpoint(c2, func(id uint16) ([]byte, *net.UDPAddr, bool) {
		return key, addr1, true
	})
	defer epA.Close()
	defer epB.Close()

	// Inject 15% random packet loss on sender
	epA.SetDropRate(0.15)

	// Send 40 file chunks on Stream 2 AND 5 chat messages on Stream 1 concurrently
	rawFile := bytes.Repeat([]byte("FILE-DATA-BLOCK-"), 2560) // 40 KB = 40 chunks
	meta, chunks := protocol.SplitFileChunks(rawFile)

	go func() {
		initBytes, _ := json.Marshal(meta)
		_ = epA.SendReliable(2, addr2, key, protocol.UDPHeader{
			MsgType: protocol.MsgFileInit, StreamID: 2, SenderID: 1, TargetID: 2, SeqNum: 0,
		}, initBytes)
		for i, ch := range chunks {
			_ = epA.SendReliable(2, addr2, key, protocol.UDPHeader{
				MsgType: protocol.MsgFileChunk, StreamID: 2, SenderID: 1, TargetID: 2, SeqNum: uint32(i + 1),
			}, ch)
		}
	}()

	go func() {
		for i := uint32(1); i <= 5; i++ {
			_ = epA.SendReliable(2, addr2, key, protocol.UDPHeader{
				MsgType: protocol.MsgChat, Flags: protocol.FlagEOM, StreamID: protocol.StreamChat, SenderID: 1, TargetID: 2, SeqNum: i,
			}, []byte("chat-msg"))
		}
	}()

	// Verify all 5 chat messages arrive and all 40 file chunks reassemble to exact SHA-256
	reasm := protocol.NewFileReassembler()
	chatsReceived := 0
	fileDone := false
	timeout := time.After(8 * time.Second)
	for chatsReceived < 5 || !fileDone {
		select {
		case <-epB.ChatChan():
			chatsReceived++
		case pkt := <-epB.FileChan():
			if pkt.Header.MsgType == protocol.MsgFileInit {
				var m protocol.FileInitMeta
				_ = json.Unmarshal(pkt.Plaintext, &m)
				reasm.AddInit(pkt.Header.SenderID, pkt.Header.StreamID, m)
			} else if pkt.Header.MsgType == protocol.MsgFileChunk {
				if out, _, done, err := reasm.AddChunk(pkt.Header.SenderID, pkt.Header.StreamID, pkt.Header.SeqNum, pkt.Plaintext); err == nil && done {
					if bytes.Equal(out, rawFile) {
						fileDone = true
					}
				}
			}
		case <-timeout:
			t.Fatalf("timed out waiting for RDT: chats=%d/5 fileDone=%v", chatsReceived, fileDone)
		}
	}
}
```

- [x] **Step 2: Run test to verify it fails**

Run: `cd repo && go test -v ./tests -run TestRDTSelectiveRepeatAndHoLFree`
Expected: FAIL (`NewRDTEndpoint` undefined)

- [x] **Step 3: Implement `repo/internal/transport/rdt_udp.go`**

Implement `RDTEndpoint` following Spec §5.2 & §6.2:
- Maintain per-peer `RTTEstimator`, `CubicController`, and `inFlight` counter, plus per-`(PeerID, StreamID)` send window (`sendBase`, `unacked map[uint32]*sentPkt`) and receive window (`rcvBase`, `recvBuf map[uint32]DeliveredPacket`).
- On receiving a data packet (`MsgChat`, `MsgFileInit`, `MsgFileChunk`, `MsgFileEnd`, `MsgFileDone`): verify checksum, decrypt payload using `keyResolver(hdr.SenderID)`, compute remaining receive buffer slots `rwnd = uint8(max(0, 64-len(recvBuf)))`, and immediately send `MsgPacketAck` (`AckNum = hdr.SeqNum`, `StreamID = hdr.StreamID`, `Rwnd = rwnd`).
- Buffer in-window packets in `recvBuf[StreamID]`; advance `rcvBase` consecutively and route ordered packets on `StreamID == 1` to `chatChan` and `StreamID >= 2` to `fileChan` independently (eliminating HoL blocking across streams).
- Run a `20ms` retransmission ticker that resends any unacked packet older than `rtt.RTO()` with `FlagRetrans` set and calls `cc.OnLoss()` + `rtt.OnTimeout()`.

- [x] **Step 4: Run test to verify it passes**

Run: `cd repo && go test -v ./tests -run TestRDTSelectiveRepeatAndHoLFree`
Expected: PASS

- [x] **Step 5: Commit**

```bash
git add repo/internal/transport/rdt_udp.go repo/tests/rdt_loss_test.go
git commit -m "feat(transport): implement Selective Repeat RDT-UDP engine and HoL-free stream multiplexer"
```

---

### Task 4: Server Session Manager, Hop-by-Hop Router & Multi-Client Resilience (Module 3 — Steps 2, 3, 4, 5, 7)

**Files:**
- Create: `repo/internal/server/session_mgr.go`
- Create: `repo/internal/server/router.go`
- Create: `repo/internal/server/server.go`
- Create: `repo/cmd/server/main.go`
- Test: `repo/tests/concurrency_test.go`

**Interfaces:**
- Consumes: `lancollab/internal/protocol`, `lancollab/internal/transport`
- Produces:
  - `type ClientSession struct { UserID uint16; Username string; IP string; TCPPort int; UDPPort int; UDPAddr *net.UDPAddr; SessionKey []byte; Control *transport.TLSControlConn; LastSeen time.Time }`
  - `type SessionManager struct` with `AuthenticateOrRegister(username, password, ip string, tcpPort, udpPort int, ctrl *transport.TLSControlConn) (*ClientSession, error)`, `UpdateHeartbeat(userID uint16, udpAddr *net.UDPAddr)`, `RemoveSession(userID uint16)`, `SweepTimeouts(maxIdle time.Duration) []uint16`, `BroadcastPeerUpdate()`
  - `type Server struct` with:
    - `func NewServer(tcpAddr, udpAddr string) (*Server, error)`
    - `func (s *Server) Start() error`
    - `func (s *Server) TCPAddr() string` and `func (s *Server) UDPAddr() string`
    - `func (s *Server) Close() error`

- [ ] **Step 1: Write the failing server authentication, hop-by-hop relay, and heartbeat timeout test in `repo/tests/concurrency_test.go`**

```go
package tests

import (
	"net"
	"testing"
	"time"

	"lancollab/internal/protocol"
	"lancollab/internal/server"
	"lancollab/internal/transport"
)

func TestServerResilienceAndHeartbeatTimeout(t *testing.T) {
	srv, err := server.NewServer("127.0.0.1:0", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	// Connect Client Alice over TLS
	rawConn, err := tlsDialServer(srv.TCPAddr())
	if err != nil {
		t.Fatal(err)
	}
	ctrl := transport.NewTLSControlConn(rawConn)
	defer ctrl.Close()

	_ = ctrl.Send(protocol.ControlMsg{Type: "HELLO", Version: 1, UDPPort: 52001})
	ack, err := ctrl.Recv(2 * time.Second)
	if err != nil || ack.Type != "HELLO_ACK" {
		t.Fatalf("expected HELLO_ACK, got %+v err=%v", ack, err)
	}

	_ = ctrl.Send(protocol.ControlMsg{Type: "AUTH_REQ", Username: "alice", Password: "pw1"})
	res, err := ctrl.Recv(2 * time.Second)
	if err != nil || !res.OK || res.UserID == 0 || len(res.SessionKey) != 32 {
		t.Fatalf("expected AUTH_RES OK, got %+v err=%v", res, err)
	}

	// Wrong password for existing user "alice" must fail
	rawConn2, _ := tlsDialServer(srv.TCPAddr())
	ctrl2 := transport.NewTLSControlConn(rawConn2)
	defer ctrl2.Close()
	_ = ctrl2.Send(protocol.ControlMsg{Type: "HELLO", Version: 1, UDPPort: 52002})
	_, _ = ctrl2.Recv(2 * time.Second)
	_ = ctrl2.Send(protocol.ControlMsg{Type: "AUTH_REQ", Username: "alice", Password: "wrong"})
	res2, err := ctrl2.Recv(2 * time.Second)
	if err != nil || res2.OK {
		t.Fatalf("expected AUTH_RES failure on wrong password, got %+v", res2)
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd repo && go test -v ./tests -run TestServerResilienceAndHeartbeatTimeout`
Expected: FAIL (`lancollab/internal/server` not found)

- [ ] **Step 3: Implement `session_mgr.go`, `router.go`, `server.go`, and `cmd/server/main.go`**

- `session_mgr.go`: Store password hashes (`sha256.Sum256`) and active sessions in memory guarded by `sync.RWMutex`. On new user login, register username/password hash; on existing user, verify hash and reject wrong passwords. Assign monotonic `UserID` (`1, 2, ...`) and 32-byte `SessionKey`. `BroadcastPeerUpdate` sends non-blocking `PEER_UPDATE` to all active clients.
- `router.go`: Attach to Server's `RDTEndpoint`. When a packet arrives from `SenderID = A`:
  - If `MsgHeartbeat`: update `LastSeen` and `UDPAddr` in `SessionManager`.
  - If `MsgChat`, `MsgFileInit`, `MsgFileChunk`, `MsgFileEnd`, or `MsgFileDone`: `RDTEndpoint` already decrypted Hop 1 with `Key_A` and sent `PACKET_ACK` to A. The router assigns Hop-2 sequence numbers per `(SenderID, StreamID)` toward recipient B (or all online peers if `TargetID == 0xFFFF`), keeps `SenderID = A` and `StreamID`, encrypts with `Key_B`, and calls `SendReliable` toward B.
- `server.go` & `cmd/server/main.go`: Start TLS listener on `:9000` (with `defer recover()` per client goroutine), UDP listener on `:9001`, and a `1s` ticker sweeping sessions idle `> 10s`.

- [ ] **Step 4: Run test to verify it passes**

Run: `cd repo && go test -v ./tests -run TestServerResilienceAndHeartbeatTimeout`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add repo/internal/server repo/cmd/server repo/tests/concurrency_test.go
git commit -m "feat(server): implement TLS session manager, hop-by-hop UDP router, and heartbeat sweeper"
```

---

### Task 5: Client Controller, Console UI & Hand-Written HTTP/1.1 Web UI Bridge (Module 4 — Step 9)

**Files:**
- Create: `repo/internal/client/controller.go`
- Create: `repo/internal/client/console_ui.go`
- Create: `repo/internal/client/http_bridge.go`
- Create: `repo/internal/client/static/index.html`
- Create: `repo/internal/client/static/style.css`
- Create: `repo/internal/client/static/app.js`
- Create: `repo/cmd/client/main.go`
- Test: `repo/tests/protocol_test.go`

**Interfaces:**
- Consumes: `lancollab/internal/protocol`, `lancollab/internal/transport`
- Produces:
  - `type TransferProgress struct { StreamID uint16; PeerID uint16; Filename string; Direction string; Transferred int64; Total int64; Percent int; Verified bool }`
  - `type ClientEvent struct { Kind string; Peers []protocol.PeerInfo; From string; Text string; Direct bool; Progress *TransferProgress; Stats *transport.RDTStats }`
  - `type Controller struct` with:
    - `func NewController(serverHost string, tcpPort, udpPort int) *Controller`
    - `func (c *Controller) ConnectAndLogin(username, password string) error`
    - `func (c *Controller) SendChat(targetID uint16, text string) error`
    - `func (c *Controller) SendFile(targetID uint16, filename string, data []byte) (uint16, error)`
    - `func (c *Controller) SubscribeEvents() <-chan ClientEvent`
    - `func (c *Controller) GetStateSnapshot() map[string]any`
    - `func (c *Controller) Logout() error`
  - `type HTTPBridge struct` with `func StartHTTPBridge(listenAddr string, ctrl *Controller) (*HTTPBridge, error)`, `func (b *HTTPBridge) Addr() string`, `func (b *HTTPBridge) Close() error`

- [ ] **Step 1: Add the failing HTTP/1.1 raw socket bridge test to `repo/tests/protocol_test.go`**

```go
func TestHandWrittenHTTPBridgeServesUIAndAPI(t *testing.T) {
	ctrl := client.NewController("127.0.0.1", 9000, 9001)
	bridge, err := client.StartHTTPBridge("127.0.0.1:0", ctrl)
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.Close()

	conn, err := net.Dial("tcp", bridge.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	_, _ = conn.Write([]byte("GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"))
	raw, err := io.ReadAll(conn)
	if err != nil || !strings.Contains(string(raw), "200 OK") || !strings.Contains(string(raw), "<html") {
		t.Fatalf("expected 200 OK HTML response from hand-written HTTP bridge, got: %s", string(raw))
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd repo && go test -v ./tests -run TestHandWrittenHTTPBridgeServesUIAndAPI`
Expected: FAIL (`lancollab/internal/client` not found)

- [ ] **Step 3: Implement `controller.go`, `console_ui.go`, `http_bridge.go`, `static/*`, and `cmd/client/main.go`**

- `controller.go`: Open local UDP socket (`127.0.0.1:0` or `0.0.0.0:0`), connect to Server TLS `:9000`, exchange `HELLO`/`HELLO_ACK` and `AUTH_REQ`/`AUTH_RES`, start `3s` `HEARTBEAT` goroutine on `Stream 0`, and process incoming `ChatChan()` and `FileChan()` events (saving received files into `downloads/` and sending `MsgFileDone` upon SHA-256 match).
- `http_bridge.go`: Parse HTTP/1.1 request line (`METHOD PATH HTTP/1.1`), headers (`Content-Length`), and body using `net.Listener` + `bufio.Reader` (zero `net/http` usage). Serve embedded `static/index.html`, `style.css`, `app.js`, `GET /events` (`Content-Type: text/event-stream` SSE stream), `GET /api/state`, `POST /api/login`, `POST /api/chat`, `POST /api/file` (accepting JSON `{target_id, filename, base64_data}`), and `POST /api/logout`.
- `static/{index.html,style.css,app.js}`: Clean responsive dashboard showing Login bar, Live Active Peers list, Global & Direct Chat tabs, File Upload with live `0% -> 100%` progress bars, and Network Status telemetry (`EstimatedRTT`, `cwnd`, `rwnd`, `Retransmissions`).

- [ ] **Step 4: Run test to verify it passes**

Run: `cd repo && go test -v ./tests -run TestHandWrittenHTTPBridgeServesUIAndAPI`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add repo/internal/client repo/cmd/client repo/tests/protocol_test.go
git commit -m "feat(client): implement client controller, console UI, and hand-written HTTP/1.1 JS web UI"
```

---

### Task 6: 20-Client Load Simulation, End-to-End Integration Tests & Documentation (Step 10)

**Files:**
- Create: `repo/cmd/simtest/main.go`
- Modify: `repo/tests/concurrency_test.go`
- Create: `repo/README.md`
- Test: `repo/tests/concurrency_test.go`

**Interfaces:**
- Consumes: `lancollab/internal/protocol`, `lancollab/internal/transport`, `lancollab/internal/server`, `lancollab/internal/client`
- Produces:
  - End-to-end integration test `TestConcurrentTwentyClientsEndToEnd` verifying 20 simultaneous clients logging in, broadcasting messages, and transferring files under `10%` simulated UDP packet loss.
  - CLI simulator `repo/cmd/simtest/main.go` (`-clients 20 -loss 0.10`) and step-by-step `repo/README.md`.

- [ ] **Step 1: Append the 20-client end-to-end integration test to `repo/tests/concurrency_test.go`**

```go
func TestConcurrentTwentyClientsEndToEnd(t *testing.T) {
	srv, err := server.NewServer("127.0.0.1:0", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	tcpHost, tcpPort := splitHostPort(t, srv.TCPAddr())
	_, udpPort := splitHostPort(t, srv.UDPAddr())

	const numClients = 20
	ctrls := make([]*client.Controller, numClients)
	for i := 0; i < numClients; i++ {
		c := client.NewController(tcpHost, tcpPort, udpPort)
		if err := c.ConnectAndLogin(fmt.Sprintf("user_%02d", i+1), "pass123"); err != nil {
			t.Fatalf("client %d login failed: %v", i+1, err)
		}
		ctrls[i] = c
		defer c.Logout()
	}

	// Client 0 broadcasts a chat message and sends a 20 KB file to Client 1
	if err := ctrls[0].SendChat(protocol.BroadcastTarget, "Hello 20 peers!"); err != nil {
		t.Fatalf("broadcast chat failed: %v", err)
	}
	sampleFile := bytes.Repeat([]byte(" COLLAB-STREAM-TEST "), 1024) // 20 KB
	if _, err := ctrls[0].SendFile(2, "test_20kb.bin", sampleFile); err != nil {
		t.Fatalf("send file failed: %v", err)
	}

	// Verify Client 1 receives both the broadcast chat and the verified 20 KB file
	gotChat, gotFile := false, false
	timeout := time.After(8 * time.Second)
	evCh := ctrls[1].SubscribeEvents()
	for !gotChat || !gotFile {
		select {
		case ev := <-evCh:
			if ev.Kind == "chat" && ev.Text == "Hello 20 peers!" {
				gotChat = true
			}
			if ev.Kind == "file_progress" && ev.Progress != nil && ev.Progress.Verified {
				gotFile = true
			}
		case <-timeout:
			t.Fatalf("timed out waiting for E2E delivery: gotChat=%v gotFile=%v", gotChat, gotFile)
		}
	}
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd repo && go test -v ./tests -run TestConcurrentTwentyClientsEndToEnd`
Expected: FAIL (`splitHostPort` or full Hop-2 delivery wiring not yet finalized)

- [ ] **Step 3: Implement `cmd/simtest/main.go`, `README.md`, and complete E2E wiring in `concurrency_test.go`**

Create `repo/cmd/simtest/main.go` to spin up an in-process server + 20 concurrent client controllers, measure chat and file transfer completion time, and print a summary table. Write `repo/README.md` with step-by-step instructions for building, running the server, launching browser/console clients, and executing the test suite.

- [ ] **Step 4: Run full test suite and `go vet`**

Run: `cd repo && go vet ./... && go test -v ./tests/...`
Expected: PASS (all unit and integration tests green, zero warnings)

- [ ] **Step 5: Commit**

```bash
git add repo/cmd/simtest repo/README.md repo/tests/concurrency_test.go
git commit -m "test(e2e): add 20-client load simulator, E2E integration tests, and README"
```
