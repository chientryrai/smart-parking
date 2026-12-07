#pragma once
#include "protocol.h"
#include <array>
#include <cstddef>
#include <cstdint>

namespace iot {

constexpr size_t  SENSOR_COUNT     = 4;
constexpr size_t  RFID_UID_MAX     = 10;
constexpr uint8_t RELAY_HARD_LIMIT = 5;
constexpr size_t  RELAY_CACHE_SIZE = 32;

struct SlotChange {
    uint8_t slot_id = 0;
    uint8_t state   = SLOT_UNKNOWN;
};

struct RfidEvent {
    std::array<uint8_t, RFID_UID_MAX> uid{};
    uint8_t uid_length = 0;
    uint8_t event_type = 1;
};

enum class SendStatus    : uint8_t { READY = 0, BUSY, INVALID_ARGUMENT };
enum class SenderState   : uint8_t { IDLE = 0, WAITING_ACK, SUCCEEDED, FAILED };
enum class SenderAction  : uint8_t { NONE = 0, SEND_INITIAL, SEND_RETRY, FAILED };
enum class RelayDecision : uint8_t { FORWARD = 0, DROP_DUPLICATE, DROP_INVALID, DROP_HOP_LIMIT };

struct RelayResult {
    RelayDecision decision = RelayDecision::DROP_INVALID;
    Packet        packet{};
};

class NodeSensorLayer {
public:
    explicit NodeSensorLayer(uint32_t debounce_ms = 50) : debounce_ms_(debounce_ms) {}
    void    update(uint32_t now_ms, const std::array<bool, SENSOR_COUNT>& raw_occupied);
    uint8_t state(uint8_t slot_id) const;
    bool    take_change(SlotChange& out);
    bool    has_pending_change() const { return pending_count_ != 0; }
    void    clear_pending_changes()    { pending_count_ = 0; }

private:
    struct SensorState {
        bool     candidate_occupied = false;
        bool     candidate_valid    = false;
        uint32_t candidate_since_ms = 0;
        uint8_t  stable_state       = SLOT_UNKNOWN;
    };
    uint32_t debounce_ms_;
    std::array<SensorState, SENSOR_COUNT> sensors_{};
    std::array<SlotChange, SENSOR_COUNT>  pending_{};
    size_t pending_count_ = 0;
    void queue_change(uint8_t slot_id, uint8_t state);
};

class NodeSender {
public:
    explicit NodeSender(uint16_t node_id, uint32_t ack_timeout_ms = 1000, uint8_t max_retries = 3);
    SendStatus   begin_slot_state(uint8_t slot_id, uint8_t state, uint32_t now_ms);
    SendStatus   begin_rfid_event(const uint8_t* uid, uint8_t uid_len, uint8_t event_type, uint32_t now_ms);
    SenderAction tick(uint32_t now_ms);
    bool         accept_ack(const Packet& ack);
    void         reset_transaction();

    const Packet& packet()          const { return packet_; }
    SenderState   state()           const { return state_; }
    uint8_t       retries_used()    const { return retries_used_; }
    uint32_t      next_message_id() const { return next_id_; }

private:
    uint16_t    node_id_;
    bool        node_id_valid_;
    uint32_t    timeout_ms_;
    uint8_t     max_retries_;
    uint32_t    next_id_      = 1;
    Packet      packet_{};
    SenderState state_        = SenderState::IDLE;
    uint32_t    last_send_ms_ = 0;
    uint8_t     retries_used_ = 0;
    uint32_t    allocate_id();
};

class NetworkRelayLayer {
public:
    explicit NetworkRelayLayer(uint8_t max_hops = RELAY_HARD_LIMIT)
        : max_hops_(max_hops > RELAY_HARD_LIMIT ? RELAY_HARD_LIMIT : max_hops) {}
    RelayResult receive(const Packet& incoming);
    void        clear_cache();
    size_t      cache_size() const { return used_; }

private:
    struct CacheEntry {
        bool     valid           = false;
        uint8_t  type            = 0;
        uint16_t source          = 0;
        uint16_t ack_destination = 0;
        uint32_t message_id      = 0;
    };
    std::array<CacheEntry, RELAY_CACHE_SIZE> cache_{};
    size_t  next_slot_ = 0;
    size_t  used_      = 0;
    uint8_t max_hops_;
};

} // namespace iot
