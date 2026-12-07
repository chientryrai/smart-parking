#include "gateway_net.h"
#ifdef ARDUINO
#include <Arduino.h>
#include <WiFi.h>
#include <cstring>
#include <memory>

namespace gateway {
namespace {
std::unique_ptr<WiFiServer> server;
WiFiClient client;
uint8_t    rxbuf[512];
size_t     used   = 0;
uint32_t   errors = 0;

void drop_client() {
    client.stop();
    used = 0;
}
} // namespace

bool net_begin(const char* ssid, const char* pass, uint8_t channel, uint16_t tcp_port) {
    WiFi.mode(WIFI_AP_STA);
    WiFi.setSleep(false);
    IPAddress ip(192, 168, 4, 1), mask(255, 255, 255, 0);
    WiFi.softAPConfig(ip, ip, mask);
    const bool ap_ok = WiFi.softAP(ssid, pass, channel, 0, 4);

    server.reset(new WiFiServer(tcp_port));
    server->begin();
    server->setNoDelay(true);
    Serial.printf("AP=%s (%s ch=%u) TCP=%u\n", ap_ok ? "OK" : "FAIL",
                  WiFi.softAPIP().toString().c_str(), channel, tcp_port);
    return ap_ok;
}

void net_tick() {
    if (!server) return;
    if (!client || !client.connected()) {
        drop_client();
        WiFiClient incoming = server->available();
        if (incoming) {
            client = incoming;
            client.setNoDelay(true);
            Serial.printf("Pi TCP connected: %s\n", client.remoteIP().toString().c_str());
        }
    }
    if (!client || !client.connected()) return;

    while (client.available()) {
        if (used >= sizeof(rxbuf)) { ++errors; drop_client(); return; }
        if (used >= iot::HEADER_SIZE) {
            const uint16_t plen  = static_cast<uint16_t>(rxbuf[9]) |
                                   (static_cast<uint16_t>(rxbuf[10]) << 8);
            const size_t   frame = static_cast<size_t>(iot::HEADER_SIZE) + plen;
            if (plen > iot::MAX_PAYLOAD_SIZE || frame > iot::MAX_PACKET_SIZE) {
                ++errors;
                drop_client();
                return;
            }
            if (used >= frame) break;
        }
        const int c = client.read();
        if (c < 0) break;
        rxbuf[used++] = static_cast<uint8_t>(c);
    }
}

bool tcp_connected() {
    return client && client.connected();
}

bool tcp_send_packet(const iot::Packet& p) {
    if (!tcp_connected()) return false;
    uint8_t buf[iot::MAX_PACKET_SIZE];
    size_t  len = 0;
    if (!iot::encode_packet(p, buf, sizeof(buf), len)) return false;

    size_t sent = 0;
    while (sent < len && client.connected()) {
        const size_t w = client.write(buf + sent, len - sent);
        if (w == 0) { drop_client(); return false; }
        sent += w;
    }
    return sent == len;
}

bool tcp_receive_packet(iot::Packet& p) {
    if (!tcp_connected() || used < iot::HEADER_SIZE) return false;
    const uint16_t plen  = static_cast<uint16_t>(rxbuf[9]) |
                           (static_cast<uint16_t>(rxbuf[10]) << 8);
    const size_t   frame = static_cast<size_t>(iot::HEADER_SIZE) + plen;
    if (plen > iot::MAX_PAYLOAD_SIZE || frame > iot::MAX_PACKET_SIZE || used < frame) return false;

    const bool ok = iot::decode_packet(rxbuf, frame, p);
    std::memmove(rxbuf, rxbuf + frame, used - frame);
    used -= frame;
    return ok;
}

uint32_t tcp_rx_errors() {
    return errors;
}

} // namespace gateway
#endif
