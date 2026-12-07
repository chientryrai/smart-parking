#include "espnow_link.h"
#ifdef ARDUINO
#include <Arduino.h>
#include <WiFi.h>
#include <esp_now.h>
#include <esp_wifi.h>
#include <esp_arduino_version.h>
#include <freertos/FreeRTOS.h>
#include <freertos/queue.h>
#include <cstring>

namespace {
constexpr uint8_t kBroadcastMac[6] = {0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF};

struct RxFrame {
    uint16_t len;
    uint8_t  bytes[iot::MAX_PACKET_SIZE];
};

QueueHandle_t     rx_queue   = nullptr;
volatile uint32_t rx_dropped = 0;

void enqueue_rx(const uint8_t* data, int len) {
    if (!data || len <= 0 || len > static_cast<int>(iot::MAX_PACKET_SIZE) || !rx_queue) return;
    RxFrame f{};
    f.len = static_cast<uint16_t>(len);
    std::memcpy(f.bytes, data, static_cast<size_t>(len));
    if (xQueueSend(rx_queue, &f, 0) != pdTRUE) ++rx_dropped;
}

#if ESP_ARDUINO_VERSION_MAJOR >= 3
void on_recv(const esp_now_recv_info_t*, const uint8_t* d, int l) { enqueue_rx(d, l); }
#else
void on_recv(const uint8_t*, const uint8_t* d, int l) { enqueue_rx(d, l); }
#endif
} // namespace

namespace iot {

bool EspNowLink::begin(uint8_t channel, bool ap_mode, size_t queue_depth) {
    ready_ = false;
    if (!rx_queue) rx_queue = xQueueCreate(queue_depth, sizeof(RxFrame));
    if (!rx_queue) return false;

    if (ap_mode) {
        WiFi.mode(WIFI_AP_STA);
    } else {
        WiFi.mode(WIFI_STA);
        WiFi.disconnect(false, true);
    }
    if (esp_wifi_set_channel(channel, WIFI_SECOND_CHAN_NONE) != ESP_OK) return false;
    if (esp_now_init() != ESP_OK) return false;
    if (esp_now_register_recv_cb(on_recv) != ESP_OK) return false;

    esp_now_peer_info_t peer{};
    std::memcpy(peer.peer_addr, kBroadcastMac, sizeof(kBroadcastMac));
    peer.channel = channel;
    peer.ifidx   = WIFI_IF_STA;
    peer.encrypt = false;
    if (!esp_now_is_peer_exist(kBroadcastMac) && esp_now_add_peer(&peer) != ESP_OK) return false;

    ready_ = true;
    return true;
}

bool EspNowLink::send(const Packet& packet) {
    if (!ready_) return false;
    uint8_t buf[MAX_PACKET_SIZE];
    size_t  len = 0;
    if (!encode_packet(packet, buf, sizeof(buf), len)) return false;
    return esp_now_send(kBroadcastMac, buf, len) == ESP_OK;
}

bool EspNowLink::receive(Packet& packet) {
    if (!rx_queue) return false;
    RxFrame f{};
    if (xQueueReceive(rx_queue, &f, 0) != pdTRUE) return false;
    return decode_packet(f.bytes, f.len, packet);
}

uint32_t EspNowLink::dropped_rx_count() const {
    return rx_dropped;
}

} // namespace iot
#else
namespace iot {
bool     EspNowLink::begin(uint8_t, bool, size_t) { ready_ = true; return true; }
bool     EspNowLink::send(const Packet&) { return false; }
bool     EspNowLink::receive(Packet&) { return false; }
uint32_t EspNowLink::dropped_rx_count() const { return 0; }
} // namespace iot
#endif
