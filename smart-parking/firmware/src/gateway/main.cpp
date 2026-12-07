#include <Arduino.h>
#include "gateway_config.h"
#include "gateway_core.h"
#include "gateway_net.h"
#include "espnow_link.h"

namespace {
gateway::GatewayCore core;
iot::EspNowLink      radio;
uint32_t             last_stats = 0;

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
