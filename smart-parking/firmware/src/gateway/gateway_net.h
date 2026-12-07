#pragma once
#include "protocol.h"
#include <cstdint>

namespace gateway {
bool     net_begin(const char* ssid, const char* pass, uint8_t channel, uint16_t tcp_port);
void     net_tick();
bool     tcp_connected();
bool     tcp_send_packet(const iot::Packet& p);
bool     tcp_receive_packet(iot::Packet& p);
uint32_t tcp_rx_errors();
} // namespace gateway
