#include <Arduino.h>
#include "gateway_config.h"
#include "gateway_core.h"
#include "gateway_net.h"
#include "espnow_link.h"

namespace {
gateway::GatewayCore core;
iot::EspNowLink      radio;
uint32_t             last_stats = 0;

void handle_radio(const iot::Packet& p); // forward declaration (dinh nghia ben duoi)

// ---- Gia lap du lieu cho cac khoi KHONG co phan cung that (B, C, ...) ----
// Khoi A dung node that (NODE_ID=0x0101, xem platformio.ini) va di qua ESP-NOW
// that, KHONG dong cham gi trong phan nay. Moi id duoi day la mot "khoi" gia,
// duoc dua thang vao hang doi cua gateway nhu the no vua nhan duoc qua radio.
constexpr uint16_t FAKE_NODE_IDS[]  = {0x0102, 0x0103}; // khoi B, khoi C
constexpr uint32_t FAKE_PERIOD_MS   = 5000;             // moi khoi gui moi 5s
uint32_t            fake_msg_id     = 0x00010000;       // tach khong gian id voi node that
uint32_t            last_fake       = 0;
uint8_t              fake_slot_state[sizeof(FAKE_NODE_IDS) / sizeof(FAKE_NODE_IDS[0])][4] = {};

void feed_fake_blocks(uint32_t now) {
    if (now - last_fake < FAKE_PERIOD_MS) return;
    last_fake = now;

    for (size_t i = 0; i < sizeof(FAKE_NODE_IDS) / sizeof(FAKE_NODE_IDS[0]); ++i) {
        const uint16_t node_id = FAKE_NODE_IDS[i];
        // Doi ngau nhien 1 slot trong 4 slot cua khoi gia nay
        const uint8_t slot_id = static_cast<uint8_t>((random(4)) + 1);
        uint8_t&      st      = fake_slot_state[i][slot_id - 1];
        st = (st == iot::SLOT_OCCUPIED) ? iot::SLOT_VACANT : iot::SLOT_OCCUPIED;

        iot::Packet p{};
        p.version        = iot::PROTOCOL_VERSION;
        p.type           = iot::TYPE_SLOT_STATE;
        p.message_id     = ++fake_msg_id;
        p.source_id      = node_id;
        p.hop_count       = 0;
        p.payload_length = 2;
        p.payload[0]     = slot_id;
        p.payload[1]     = st;

        handle_radio(p); // forward declared below; dua vao hang doi giong goi radio that
    }
}

void handle_radio(const iot::Packet& p) {
    if (p.type == iot::TYPE_ACK) return;
    const auto res = core.accept_node_packet(p);
    if (res == gateway::EnqueueResult::QUEUED) {
        Serial.printf("Queued type=%u src=%04X msg=%lu\n",
                      p.type, p.source_id, static_cast<unsigned long>(p.message_id));
    } else if (res == gateway::EnqueueResult::DUPLICATE) {
        Serial.println("Duplicate dropped");
    } else if (res == gateway::EnqueueResult::FULL) {
        Serial.println("TCP queue full; packet dropped");
    } else {
        Serial.println("Invalid packet rejected");
    }
}

void handle_server(const iot::Packet& p) {
    if (!core.ack_matches_forwarded(p)) return;
    Serial.printf("ACK msg=%lu dest=%04X -> ESP-NOW\n",
                  static_cast<unsigned long>(p.message_id), iot::ack_destination(p));
    radio.send(p);
}
} // namespace

void setup() {
    Serial.begin(115200);
    delay(300);
    Serial.println("\n=== IoT Parking Gateway ESP32-S3 v2 ===");
    const bool net_ok   = gateway::net_begin(gateway_config::ap_ssid, gateway_config::ap_password,
                                             gateway_config::channel, gateway_config::tcp_port);
    const bool radio_ok = radio.begin(gateway_config::channel, /*ap_mode=*/true, /*queue_depth=*/12);
    Serial.printf("Gateway ready | NET=%s ESP-NOW=%s\n", net_ok ? "OK" : "FAIL", radio_ok ? "OK" : "FAIL");
}

void loop() {
    gateway::net_tick();
    feed_fake_blocks(millis()); // bom du lieu gia cho khoi B, C... (khong dung ESP-NOW)

    iot::Packet incoming{};
    while (radio.receive(incoming)) handle_radio(incoming);
    while (gateway::tcp_receive_packet(incoming)) handle_server(incoming);

    if (gateway::tcp_connected()) {
        iot::Packet outgoing{};
        if (core.peek_for_tcp(outgoing) && gateway::tcp_send_packet(outgoing)) {
            iot::Packet committed{};
            core.pop_for_tcp(committed);
        }
    }

    const uint32_t now = millis();
    if (now - last_stats > 10000) {
        last_stats = now;
        Serial.printf("GW stats | q=%u drop=%u rx_drop=%u tcp_err=%u\n",
                      static_cast<unsigned>(core.queued()),
                      static_cast<unsigned>(core.dropped()),
                      static_cast<unsigned>(radio.dropped_rx_count()),
                      static_cast<unsigned>(gateway::tcp_rx_errors()));
    }
    delay(2);
}
