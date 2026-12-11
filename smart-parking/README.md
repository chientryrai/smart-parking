# Smart Parking System — Monorepo (v2.0)

Hệ thống bãi đỗ xe thông minh 3 tầng đã được hợp nhất và tinh giản thành một kho lưu trữ duy nhất:
**Node (ESP32)** -> **ESP-NOW (Multi-hop)** -> **Gateway (ESP32-S3 AP + TCP Server)** <- **TCP Client (Raspberry Pi C++ Server + SQLite + HTTP API)**.

## Cấu trúc thư mục

```text
smart-parking/
├── common/
│   └── protocol.h               # Giao thức V1 dùng chung cho cả 3 tầng (header-only)
├── firmware/
│   ├── platformio.ini           # 3 môi trường: node_esp32, gateway_s3, native
│   ├── lib/
│   │   ├── espnow_link/         # Driver ESP-NOW dùng chung cho Node & Gateway
│   │   ├── node_core/           # Cảm biến FC-51 debounce, Sender ACK/retry, Relay multi-hop
│   │   └── gateway_core/        # Hàng đợi TCP, chống trùng và đối chiếu ACK
│   ├── src/
│   │   ├── node/                # Firmware Node ESP32 (FC-51 + MFRC522)
│   │   └── gateway/             # Firmware Gateway ESP32-S3 (Wi-Fi AP + TCP + ESP-NOW)
│   └── test/test_all/           # Bộ Unity test hợp nhất cho Node & Gateway
├── server/
│   ├── Makefile
│   ├── main.cpp                 # Server C++17 (TCP client + SQLite WAL + HTTP API)
│   ├── schema.sql
│   ├── iot-pi-server.service
│   └── install.sh
└── tests_e2e/
    ├── pi_ack_emulator.py       # Giả lập Server ACK để test độc lập Gateway
    └── integration_test.py      # Kiểm thử tích hợp Server + SQLite + HTTP API
```

## 1. Build & nạp Firmware (PlatformIO)

```bash
cd firmware

# Nạp cho Node ESP32 (chỉnh NODE_ID trong platformio.ini cho từng Node)
pio run -e node_esp32 -t upload
pio device monitor -e node_esp32

# Nạp cho Gateway ESP32-S3
pio run -e gateway_s3 -t upload
pio device monitor -e gateway_s3

# Chạy toàn bộ Unit Test trên máy tính (không cần cắm mạch)
pio test -e native
```

## 2. Build & cài đặt Server trên Raspberry Pi

```bash
cd server

# Cài đặt tự động kèm dịch vụ systemd
chmod +x install.sh
./install.sh

# Hoặc biên dịch và chạy thủ công
make
GATEWAY_IP=192.168.4.1 GATEWAY_PORT=5000 HTTP_PORT=8081 ./pi_server
```

**API HTTP (mặc định cổng 8081):**
- `GET /` — giao diện quản lý (không bao gồm camera)
- `GET /health`
- `GET /api/slots`
- `GET /api/slots/history` — các lần trạng thái cảm biến thay đổi (ghi từ lúc cập nhật server)
- `GET /api/events` — toàn bộ lịch sử RFID, không giới hạn 100 dòng
- `GET /api/settings` — tên bãi và biển số gán theo UID
- `PUT /api/lot-names` với JSON `{"node_id":257,"name":"Bãi Khu B"}` (tên rỗng để xóa)
- `PUT /api/uid-plates` với JSON `{"uid":"A1B2C3D4","plate":"59-X1 882.91"}` (biển số rỗng để xóa)
- `DELETE /api/events` — xóa toàn bộ lịch sử RFID sau khi xác nhận trên giao diện

## 3. Kiểm thử tích hợp đầu-cuối

```bash
# Sau khi đã build server/pi_server
python3 tests_e2e/integration_test.py

# Hoặc giả lập Server phản hồi ACK cho Gateway (không ghi DB)
python3 tests_e2e/pi_ack_emulator.py
```

Giao diện được cài cùng server tại `http://<pi-ip>:8081/`; tên bãi và biển số
được lưu trong SQLite nên dùng chung giữa các trình duyệt. Trạng thái chỗ đỗ
chỉ đọc từ cảm biến, còn chức năng camera sẽ được bổ sung sau.
