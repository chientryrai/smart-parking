#pragma once
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace iot {

constexpr uint16_t SERVER_ID        = 0x0001;
constexpr uint16_t BROADCAST_ID     = 0xFFFF;
constexpr uint8_t  PROTOCOL_VERSION = 1;

constexpr uint8_t TYPE_SLOT_STATE = 0x01;
constexpr uint8_t TYPE_RFID_EVENT = 0x02;
constexpr uint8_t TYPE_ACK        = 0x03;

constexpr uint8_t SLOT_UNKNOWN  = 0;
constexpr uint8_t SLOT_VACANT   = 1;
constexpr uint8_t SLOT_OCCUPIED = 2;

constexpr uint16_t HEADER_SIZE      = 11;
constexpr uint16_t MAX_PACKET_SIZE  = 250;
constexpr uint16_t MAX_PAYLOAD_SIZE = MAX_PACKET_SIZE - HEADER_SIZE; // 239

struct Packet {
    uint8_t  version        = PROTOCOL_VERSION;
    uint8_t  type           = 0;
    uint32_t message_id     = 0;
    uint16_t source_id      = 0;
    uint8_t  hop_count      = 0;
    uint16_t payload_length = 0;
    uint8_t  payload[MAX_PAYLOAD_SIZE]{};
};

inline bool is_valid_node_id(uint16_t id) {
    return id >= 0x0100 && id <= 0xFFFE;
}

inline bool is_valid_uid_len(uint8_t len) {
    return len == 4 || len == 7 || len == 10;
}

inline uint16_t ack_destination(const Packet& p) {
    if (p.type != TYPE_ACK || p.payload_length != 2) return 0;
    return static_cast<uint16_t>(p.payload[0]) |
           (static_cast<uint16_t>(p.payload[1]) << 8);
}

inline bool make_ack(uint32_t message_id, uint16_t destination, Packet& out) {
    if (message_id == 0 || !is_valid_node_id(destination)) return false;
    out = Packet{};
    out.version        = PROTOCOL_VERSION;
    out.type           = TYPE_ACK;
    out.message_id     = message_id;
    out.source_id      = SERVER_ID;
    out.hop_count      = 0;
    out.payload_length = 2;
    out.payload[0]     = static_cast<uint8_t>(destination & 0xFF);
    out.payload[1]     = static_cast<uint8_t>(destination >> 8);
    return true;
}

inline bool validate_packet(const Packet& p) {
    if (p.version != PROTOCOL_VERSION || p.message_id == 0 || p.payload_length > MAX_PAYLOAD_SIZE) {
        return false;
    }
    if (p.type == TYPE_SLOT_STATE) {
        return is_valid_node_id(p.source_id) &&
               p.payload_length == 2 &&
               p.payload[0] >= 1 && p.payload[0] <= 4 &&
               (p.payload[1] == SLOT_VACANT || p.payload[1] == SLOT_OCCUPIED);
    }
    if (p.type == TYPE_RFID_EVENT) {
        return is_valid_node_id(p.source_id) &&
               p.payload_length >= 6 &&
               is_valid_uid_len(p.payload[0]) &&
               p.payload_length == static_cast<uint16_t>(p.payload[0] + 2) &&
               p.payload[p.payload_length - 1] == 1;
    }
    if (p.type == TYPE_ACK) {
        return p.source_id == SERVER_ID &&
               p.payload_length == 2 &&
               is_valid_node_id(ack_destination(p));
    }
    return false;
}

inline bool encode_packet(const Packet& p, uint8_t* out, size_t cap, size_t& out_len) {
    if (!out || p.payload_length > MAX_PAYLOAD_SIZE ||
        cap < static_cast<size_t>(HEADER_SIZE) + static_cast<size_t>(p.payload_length)) {
        return false;
    }
    out[0]  = p.version;
    out[1]  = p.type;
    out[2]  = static_cast<uint8_t>(p.message_id & 0xFF);
    out[3]  = static_cast<uint8_t>((p.message_id >> 8) & 0xFF);
    out[4]  = static_cast<uint8_t>((p.message_id >> 16) & 0xFF);
    out[5]  = static_cast<uint8_t>((p.message_id >> 24) & 0xFF);
    out[6]  = static_cast<uint8_t>(p.source_id & 0xFF);
    out[7]  = static_cast<uint8_t>(p.source_id >> 8);
    out[8]  = p.hop_count;
    out[9]  = static_cast<uint8_t>(p.payload_length & 0xFF);
    out[10] = static_cast<uint8_t>(p.payload_length >> 8);
    if (p.payload_length > 0) {
        std::memcpy(out + HEADER_SIZE, p.payload, p.payload_length);
    }
    out_len = static_cast<size_t>(HEADER_SIZE) + static_cast<size_t>(p.payload_length);
    return true;
}

inline bool decode_packet(const uint8_t* data, size_t len, Packet& out) {
    if (!data || len < HEADER_SIZE || len > MAX_PACKET_SIZE) return false;
    const uint16_t plen = static_cast<uint16_t>(data[9]) |
                          (static_cast<uint16_t>(data[10]) << 8);
    if (plen > MAX_PAYLOAD_SIZE ||
        len != static_cast<size_t>(HEADER_SIZE) + static_cast<size_t>(plen)) {
        return false;
    }
    out = Packet{};
    out.version        = data[0];
    out.type           = data[1];
    out.message_id     = static_cast<uint32_t>(data[2]) |
                         (static_cast<uint32_t>(data[3]) << 8) |
                         (static_cast<uint32_t>(data[4]) << 16) |
                         (static_cast<uint32_t>(data[5]) << 24);
    out.source_id      = static_cast<uint16_t>(data[6]) |
                         (static_cast<uint16_t>(data[7]) << 8);
    out.hop_count      = data[8];
    out.payload_length = plen;
    if (plen > 0) {
        std::memcpy(out.payload, data + HEADER_SIZE, plen);
    }
    return true;
}

} // namespace iot
