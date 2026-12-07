#include "node_core.h"

namespace iot {

// --- NodeSensorLayer ---
void NodeSensorLayer::update(uint32_t now_ms, const std::array<bool, SENSOR_COUNT>& raw_occupied) {
    for (size_t i = 0; i < SENSOR_COUNT; ++i) {
        auto& s = sensors_[i];
        const bool reading = raw_occupied[i];
        if (!s.candidate_valid || reading != s.candidate_occupied) {
            s.candidate_occupied = reading;
            s.candidate_valid    = true;
            s.candidate_since_ms = now_ms;
            continue;
        }
        if (static_cast<uint32_t>(now_ms - s.candidate_since_ms) < debounce_ms_) {
            continue;
        }
        const uint8_t confirmed = reading ? SLOT_OCCUPIED : SLOT_VACANT;
        if (s.stable_state != confirmed) {
            s.stable_state = confirmed;
            queue_change(static_cast<uint8_t>(i + 1), confirmed);
        }
    }
}

uint8_t NodeSensorLayer::state(uint8_t slot_id) const {
    if (slot_id == 0 || slot_id > SENSOR_COUNT) return SLOT_UNKNOWN;
    return sensors_[slot_id - 1].stable_state;
}

bool NodeSensorLayer::take_change(SlotChange& out) {
    if (pending_count_ == 0) return false;
    out = pending_[0];
    for (size_t i = 1; i < pending_count_; ++i) {
        pending_[i - 1] = pending_[i];
    }
    --pending_count_;
    return true;
}

void NodeSensorLayer::queue_change(uint8_t slot_id, uint8_t state) {
    for (size_t i = 0; i < pending_count_; ++i) {
        if (pending_[i].slot_id == slot_id) {
            pending_[i].state = state;
            return;
        }
    }
    if (pending_count_ < pending_.size()) {
        pending_[pending_count_++] = SlotChange{slot_id, state};
    }
}

// --- NodeSender ---
NodeSender::NodeSender(uint16_t node_id, uint32_t ack_timeout_ms, uint8_t max_retries)
    : node_id_(node_id),
      node_id_valid_(is_valid_node_id(node_id)),
      timeout_ms_(ack_timeout_ms),
      max_retries_(max_retries) {}

uint32_t NodeSender::allocate_id() {
    uint32_t id = next_id_++;
    if (id == 0) id = next_id_++;
    if (next_id_ == 0) next_id_ = 1;
    return id;
}

SendStatus NodeSender::begin_slot_state(uint8_t slot_id, uint8_t state, uint32_t now_ms) {
    if (!node_id_valid_ || slot_id < 1 || slot_id > 4 ||
        (state != SLOT_VACANT && state != SLOT_OCCUPIED)) {
        return SendStatus::INVALID_ARGUMENT;
    }
    if (state_ == SenderState::WAITING_ACK) return SendStatus::BUSY;

    packet_ = Packet{};
    packet_.type           = TYPE_SLOT_STATE;
    packet_.message_id     = allocate_id();
    packet_.source_id      = node_id_;
    packet_.payload_length = 2;
    packet_.payload[0]     = slot_id;
    packet_.payload[1]     = state;

    retries_used_ = 0;
    last_send_ms_ = now_ms;
    state_        = SenderState::WAITING_ACK;
    return SendStatus::READY;
}

SendStatus NodeSender::begin_rfid_event(const uint8_t* uid, uint8_t uid_len,
                                        uint8_t event_type, uint32_t now_ms) {
    if (!node_id_valid_ || !uid || !is_valid_uid_len(uid_len) || event_type != 1) {
        return SendStatus::INVALID_ARGUMENT;
    }
    if (state_ == SenderState::WAITING_ACK) return SendStatus::BUSY;

    packet_ = Packet{};
    packet_.type           = TYPE_RFID_EVENT;
    packet_.message_id     = allocate_id();
    packet_.source_id      = node_id_;
    packet_.payload_length = static_cast<uint16_t>(uid_len + 2);
    packet_.payload[0]     = uid_len;
    std::memcpy(packet_.payload + 1, uid, uid_len);
    packet_.payload[uid_len + 1] = event_type;

    retries_used_ = 0;
    last_send_ms_ = now_ms;
    state_        = SenderState::WAITING_ACK;
    return SendStatus::READY;
}

SenderAction NodeSender::tick(uint32_t now_ms) {
    if (state_ != SenderState::WAITING_ACK) {
        return state_ == SenderState::FAILED ? SenderAction::FAILED : SenderAction::NONE;
    }
    if (static_cast<uint32_t>(now_ms - last_send_ms_) < timeout_ms_) {
        return SenderAction::NONE;
    }
    if (retries_used_ >= max_retries_) {
        state_ = SenderState::FAILED;
        return SenderAction::FAILED;
    }
    ++retries_used_;
    last_send_ms_ = now_ms;
    return SenderAction::SEND_RETRY;
}

bool NodeSender::accept_ack(const Packet& ack) {
    if (state_ != SenderState::WAITING_ACK || !validate_packet(ack) || ack.type != TYPE_ACK) {
        return false;
    }
    if (ack.message_id != packet_.message_id || ack_destination(ack) != node_id_) {
        return false;
    }
    state_ = SenderState::SUCCEEDED;
    return true;
}

void NodeSender::reset_transaction() {
    if (state_ == SenderState::WAITING_ACK) return;
    state_        = SenderState::IDLE;
    retries_used_ = 0;
    packet_       = Packet{};
}

// --- NetworkRelayLayer ---
RelayResult NetworkRelayLayer::receive(const Packet& incoming) {
    RelayResult r{};
    r.packet = incoming;
    if (!validate_packet(incoming)) {
        r.decision = RelayDecision::DROP_INVALID;
        return r;
    }
    if (incoming.hop_count >= max_hops_) {
        r.decision = RelayDecision::DROP_HOP_LIMIT;
        return r;
    }

    const uint16_t ack_dest = ack_destination(incoming);
    for (const auto& e : cache_) {
        if (e.valid && e.source == incoming.source_id &&
            e.message_id == incoming.message_id &&
            e.type == incoming.type &&
            e.ack_destination == ack_dest) {
            r.decision = RelayDecision::DROP_DUPLICATE;
            return r;
        }
    }

    cache_[next_slot_] = CacheEntry{true, incoming.type, incoming.source_id, ack_dest, incoming.message_id};
    next_slot_ = (next_slot_ + 1) % cache_.size();
    if (used_ < cache_.size()) ++used_;

    r.packet.hop_count = static_cast<uint8_t>(incoming.hop_count + 1);
    r.decision         = RelayDecision::FORWARD;
    return r;
}

void NetworkRelayLayer::clear_cache() {
    cache_.fill(CacheEntry{});
    next_slot_ = 0;
    used_      = 0;
}

} // namespace iot
