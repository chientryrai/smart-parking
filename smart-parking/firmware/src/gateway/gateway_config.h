#pragma once
#include <cstdint>

#ifndef GATEWAY_ID
#define GATEWAY_ID 0x0002
#endif
#ifndef ESPNOW_CHANNEL
#define ESPNOW_CHANNEL 1
#endif
#ifndef AP_SSID
#define AP_SSID "ParkingGateway"
#endif
#ifndef AP_PASSWORD
#define AP_PASSWORD "parking1234"
#endif
#ifndef TCP_PORT
#define TCP_PORT 5000
#endif

namespace gateway_config {
constexpr uint16_t id            = GATEWAY_ID;
constexpr uint8_t  channel       = ESPNOW_CHANNEL;
constexpr uint16_t tcp_port      = TCP_PORT;
constexpr char     ap_ssid[]     = AP_SSID;
constexpr char     ap_password[] = AP_PASSWORD;
} // namespace gateway_config
