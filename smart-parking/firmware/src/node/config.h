#pragma once
#include <cstdint>

#ifndef NODE_ID
#define NODE_ID 0x0101
#endif
#ifndef ESPNOW_CHANNEL
#define ESPNOW_CHANNEL 1
#endif
#ifndef FC51_ACTIVE_LOW
#define FC51_ACTIVE_LOW 1
#endif
#ifndef SENSOR_DEBOUNCE_MS
#define SENSOR_DEBOUNCE_MS 50
#endif
#ifndef ACK_TIMEOUT_MS
#define ACK_TIMEOUT_MS 1000
#endif
#ifndef MAX_RETRIES
#define MAX_RETRIES 3
#endif
#ifndef RELAY_MAX_HOPS
#define RELAY_MAX_HOPS 5
#endif

namespace node_config {
constexpr uint16_t node_id         = NODE_ID;
constexpr uint8_t  sensor_pins[4]  = {32, 33, 25, 26};
constexpr uint8_t  rfid_ss_pin     = 5;
constexpr uint8_t  rfid_rst_pin    = 22;
constexpr uint8_t  espnow_channel  = ESPNOW_CHANNEL;
constexpr bool     fc51_active_low = FC51_ACTIVE_LOW != 0;
} // namespace node_config
