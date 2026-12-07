#pragma once
#include "protocol.h"
#include <cstddef>
#include <cstdint>

namespace gateway {

constexpr size_t QUEUE_CAPACITY  = 16;
constexpr size_t DEDUPE_CAPACITY = 32;

enum class EnqueueResult : uint8_t { QUEUED = 0, DUPLICATE, INVALID, FULL };

class GatewayCore {
public:
    EnqueueResult accept_node_packet(const iot::Packet& p);
    bool          peek_for_tcp(iot::Packet& p) const;
    bool          pop_for_tcp(iot::Packet& p);
    bool          ack_matches_forwarded(const iot::Packet& ack) const;
    bool          build_ack(uint32_t message_id, uint16_t destination, iot::Packet& ack) const;

    size_t queued()  const { return count_; }
    size_t dropped() const { return dropped_; }
    void   reset();

private:
    struct Forwarded {
        bool     valid      = false;
        uint8_t  type       = 0;
        uint16_t node       = 0;
        uint32_t message_id = 0;
    };

    iot::Packet queue_[QUEUE_CAPACITY]{};
    size_t      head_    = 0;
    size_t      tail_    = 0;
    size_t      count_   = 0;
    size_t      dropped_ = 0;

    Forwarded forwarded_[DEDUPE_CAPACITY]{};
    size_t    forwarded_next_  = 0;
    size_t    forwarded_count_ = 0;

    bool in_queue_duplicate(uint16_t source, uint32_t msg, uint8_t type) const;
};

} // namespace gateway
