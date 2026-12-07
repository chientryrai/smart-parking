#pragma once
#include "protocol.h"
#include <cstddef>
#include <cstdint>

namespace iot {

class EspNowLink {
public:
    bool     begin(uint8_t channel, bool ap_mode, size_t queue_depth = 8);
    bool     is_ready() const { return ready_; }
    bool     send(const Packet& packet);
    bool     receive(Packet& packet);
    uint32_t dropped_rx_count() const;

private:
    bool ready_ = false;
};

} // namespace iot
