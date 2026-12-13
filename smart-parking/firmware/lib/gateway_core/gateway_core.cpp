#include "gateway_core.h"

namespace gateway {

bool GatewayCore::in_queue_duplicate(uint16_t source, uint32_t msg, uint8_t type) const {
    for (size_t i = 0; i < count_; ++i) {
        const iot::Packet& p = queue_[(head_ + i) % QUEUE_CAPACITY];
        if (p.source_id == source && p.message_id == msg && p.type == type) {
            return true;
        }
    }
    return false;
}

EnqueueResult GatewayCore::accept_node_packet(const iot::Packet& p) {
    if (!iot::validate_packet(p) ||
        (p.type != iot::TYPE_SLOT_STATE && p.type != iot::TYPE_RFID_EVENT)) {
        return EnqueueResult::INVALID;
    }
    if (in_queue_duplicate(p.source_id, p.message_id, p.type)) {
        return EnqueueResult::DUPLICATE;
    }
    if (count_ >= QUEUE_CAPACITY) {
        ++dropped_;
        return EnqueueResult::FULL;
    }
    queue_[tail_] = p;
    tail_ = (tail_ + 1) % QUEUE_CAPACITY;
    ++count_;
    return EnqueueResult::QUEUED;
}

bool GatewayCore::peek_for_tcp(iot::Packet& p) const {
    if (count_ == 0) return false;
    p = queue_[head_];
    return true;
}

bool GatewayCore::pop_for_tcp(iot::Packet& p) {
    if (count_ == 0) return false;
    p = queue_[head_];
    Forwarded& forwarded = forwarded_[forwarded_next_];
    forwarded.valid = true;
    forwarded.type = p.type;
    forwarded.node = p.source_id;
    forwarded.message_id = p.message_id;
    forwarded_next_ = (forwarded_next_ + 1) % DEDUPE_CAPACITY;
    if (forwarded_count_ < DEDUPE_CAPACITY) ++forwarded_count_;
    head_ = (head_ + 1) % QUEUE_CAPACITY;
    --count_;
    return true;
}

bool GatewayCore::ack_matches_forwarded(const iot::Packet& ack) const {
    if (!iot::validate_packet(ack) || ack.type != iot::TYPE_ACK) return false;
    const uint16_t dest = iot::ack_destination(ack);
    for (size_t i = 0; i < forwarded_count_; ++i) {
        const Forwarded& f = forwarded_[i];
        if (f.valid && f.node == dest && f.message_id == ack.message_id &&
            (f.type == iot::TYPE_SLOT_STATE || f.type == iot::TYPE_RFID_EVENT)) {
            return true;
        }
    }
    return false;
}

bool GatewayCore::build_ack(uint32_t message_id, uint16_t destination, iot::Packet& ack) const {
    return iot::make_ack(message_id, destination, ack);
}

void GatewayCore::reset() {
    head_ = tail_ = count_ = dropped_ = forwarded_next_ = forwarded_count_ = 0;
    for (auto& f : forwarded_) f = Forwarded{};
}

} // namespace gateway
