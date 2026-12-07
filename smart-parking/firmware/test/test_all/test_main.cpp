#include <unity.h>
#include "protocol.h"
#include "node_core.h"
#include "gateway_core.h"

using namespace iot;
using namespace gateway;

static Packet make_slot(uint16_t src, uint32_t mid, uint8_t slot, uint8_t state) {
    Packet p{};
    p.type           = TYPE_SLOT_STATE;
    p.message_id     = mid;
    p.source_id      = src;
    p.payload_length = 2;
    p.payload[0]     = slot;
    p.payload[1]     = state;
    return p;
}

// --- Protocol tests ---
void test_packet_round_trip() {
    Packet src{};
    src.type           = TYPE_RFID_EVENT;
    src.message_id     = 0x12345678;
    src.source_id      = 0x0101;
    src.hop_count      = 3;
    src.payload_length = 6;
    src.payload[0]     = 4;
    src.payload[1]     = 0xAA; src.payload[2] = 0xBB; src.payload[3] = 0xCC; src.payload[4] = 0xDD;
    src.payload[5]     = 1;

    uint8_t buf[MAX_PACKET_SIZE]{};
    size_t  len = 0;
    TEST_ASSERT_TRUE(encode_packet(src, buf, sizeof(buf), len));
    TEST_ASSERT_EQUAL_UINT(17, len);

    Packet dec{};
    TEST_ASSERT_TRUE(decode_packet(buf, len, dec));
    TEST_ASSERT_TRUE(validate_packet(dec));
    TEST_ASSERT_EQUAL_UINT32(src.message_id, dec.message_id);
    TEST_ASSERT_EQUAL_UINT16(src.source_id, dec.source_id);
    TEST_ASSERT_EQUAL_UINT8(src.hop_count, dec.hop_count);
    TEST_ASSERT_EQUAL_UINT16(src.payload_length, dec.payload_length);
    TEST_ASSERT_EQUAL_UINT8_ARRAY(src.payload, dec.payload, src.payload_length);
}

void test_bad_length_and_bounds_rejected() {
    uint8_t truncated[11] = {1, TYPE_SLOT_STATE, 1, 0, 0, 0, 1, 1, 0, 2, 0};
    Packet  dec{};
    TEST_ASSERT_FALSE(decode_packet(truncated, sizeof(truncated), dec));

    Packet oversize{};
    oversize.payload_length = 240;
    uint8_t out[MAX_PACKET_SIZE]{};
    size_t  len = 0;
    TEST_ASSERT_FALSE(encode_packet(oversize, out, sizeof(out), len));
}

// --- Node sensor, sender & relay tests ---
void test_sensor_debounce_and_latest_state() {
    NodeSensorLayer sensor(50);
    std::array<bool, SENSOR_COUNT> r{true, false, false, false};
    sensor.update(0, r);
    TEST_ASSERT_FALSE(sensor.has_pending_change());
    sensor.update(49, r);
    TEST_ASSERT_FALSE(sensor.has_pending_change());
    sensor.update(50, r);
    SlotChange c{};
    TEST_ASSERT_TRUE(sensor.take_change(c));
    TEST_ASSERT_EQUAL_UINT8(1, c.slot_id);
    TEST_ASSERT_EQUAL_UINT8(SLOT_OCCUPIED, c.state);
}

void test_sender_slot_retry_and_rollover() {
    NodeSender sender(0x0101, 100, 2);
    TEST_ASSERT_EQUAL(SendStatus::READY, sender.begin_slot_state(1, SLOT_OCCUPIED, 0xFFFFFFC0u));
    TEST_ASSERT_EQUAL(SendStatus::BUSY, sender.begin_slot_state(2, SLOT_VACANT, 0xFFFFFFC0u));
    TEST_ASSERT_EQUAL(SenderAction::NONE, sender.tick(0x00000023u)); // +99ms wrap-safe
    TEST_ASSERT_EQUAL(SenderAction::SEND_RETRY, sender.tick(0x00000024u)); // +100ms
    TEST_ASSERT_EQUAL(SenderAction::SEND_RETRY, sender.tick(0x00000088u));
    TEST_ASSERT_EQUAL(SenderAction::FAILED, sender.tick(0x000000ECu));
    TEST_ASSERT_EQUAL(SenderState::FAILED, sender.state());
}

void test_sender_rfid_and_ack_filtering() {
    NodeSender sender(0x0101);
    uint8_t    bad_uid[5]{};
    TEST_ASSERT_EQUAL(SendStatus::INVALID_ARGUMENT, sender.begin_rfid_event(bad_uid, 5, 1, 0));

    uint8_t uid[7] = {1, 2, 3, 4, 5, 6, 7};
    TEST_ASSERT_EQUAL(SendStatus::READY, sender.begin_rfid_event(uid, 7, 1, 10));
    TEST_ASSERT_EQUAL_UINT8(TYPE_RFID_EVENT, sender.packet().type);
    TEST_ASSERT_EQUAL_UINT16(9, sender.packet().payload_length);

    Packet wrong_ack{};
    TEST_ASSERT_TRUE(make_ack(sender.packet().message_id, 0x0102, wrong_ack));
    TEST_ASSERT_FALSE(sender.accept_ack(wrong_ack));
    TEST_ASSERT_EQUAL(SenderState::WAITING_ACK, sender.state());

    Packet good_ack{};
    TEST_ASSERT_TRUE(make_ack(sender.packet().message_id, 0x0101, good_ack));
    TEST_ASSERT_TRUE(sender.accept_ack(good_ack));
    TEST_ASSERT_EQUAL(SenderState::SUCCEEDED, sender.state());
}

void test_relay_multihop_dedup_and_ack() {
    NetworkRelayLayer relay(5);
    Packet p = make_slot(0x0101, 7, 1, SLOT_OCCUPIED);
    auto r1 = relay.receive(p);
    TEST_ASSERT_EQUAL(RelayDecision::FORWARD, r1.decision);
    TEST_ASSERT_EQUAL_UINT8(1, r1.packet.hop_count);
    TEST_ASSERT_EQUAL(RelayDecision::DROP_DUPLICATE, relay.receive(p).decision);

    Packet ack{};
    TEST_ASSERT_TRUE(make_ack(99, 0x0102, ack));
    auto ra = relay.receive(ack);
    TEST_ASSERT_EQUAL(RelayDecision::FORWARD, ra.decision);
    TEST_ASSERT_EQUAL_UINT8(1, ra.packet.hop_count);
    TEST_ASSERT_EQUAL_UINT16(0x0102, ack_destination(ra.packet));

    Packet maxed = make_slot(0x0101, 9, 3, SLOT_OCCUPIED);
    maxed.hop_count = 5;
    TEST_ASSERT_EQUAL(RelayDecision::DROP_HOP_LIMIT, relay.receive(maxed).decision);
}

// --- GatewayCore tests ---
void test_gateway_queue_dedup_retry_and_ack() {
    GatewayCore g;
    Packet p = make_slot(0x0101, 1, 1, SLOT_OCCUPIED);
    Packet o{};

    TEST_ASSERT_EQUAL(EnqueueResult::QUEUED, g.accept_node_packet(p));
    TEST_ASSERT_EQUAL(EnqueueResult::DUPLICATE, g.accept_node_packet(p));
    TEST_ASSERT_TRUE(g.peek_for_tcp(o));
    TEST_ASSERT_EQUAL_UINT32(1, o.message_id);
    TEST_ASSERT_TRUE(g.pop_for_tcp(o));
    // Retry allowed after forwarded/popped
    TEST_ASSERT_EQUAL(EnqueueResult::QUEUED, g.accept_node_packet(p));

    // Invalid slot rejected
    TEST_ASSERT_EQUAL(EnqueueResult::INVALID, g.accept_node_packet(make_slot(0x0101, 2, 0, SLOT_OCCUPIED)));

    // ACK matching
    Packet ack{}, unrelated{};
    TEST_ASSERT_TRUE(g.build_ack(1, 0x0101, ack));
    TEST_ASSERT_TRUE(g.ack_matches_forwarded(ack));
    TEST_ASSERT_TRUE(g.build_ack(0x777, 0x0102, unrelated));
    TEST_ASSERT_FALSE(g.ack_matches_forwarded(unrelated));
    TEST_ASSERT_FALSE(g.build_ack(0, 0x0101, ack));
    TEST_ASSERT_FALSE(g.build_ack(2, 0x00FF, ack));
}

void test_gateway_queue_capacity() {
    GatewayCore g;
    for (uint32_t i = 1; i <= QUEUE_CAPACITY; ++i) {
        TEST_ASSERT_EQUAL(EnqueueResult::QUEUED, g.accept_node_packet(make_slot(0x0103, i, 1, SLOT_VACANT)));
    }
    TEST_ASSERT_EQUAL(EnqueueResult::FULL, g.accept_node_packet(make_slot(0x0103, 99, 2, SLOT_OCCUPIED)));
    Packet o{};
    TEST_ASSERT_TRUE(g.pop_for_tcp(o));
    TEST_ASSERT_EQUAL(EnqueueResult::QUEUED, g.accept_node_packet(make_slot(0x0103, 99, 2, SLOT_OCCUPIED)));
}

int main() {
    UNITY_BEGIN();
    RUN_TEST(test_packet_round_trip);
    RUN_TEST(test_bad_length_and_bounds_rejected);
    RUN_TEST(test_sensor_debounce_and_latest_state);
    RUN_TEST(test_sender_slot_retry_and_rollover);
    RUN_TEST(test_sender_rfid_and_ack_filtering);
    RUN_TEST(test_relay_multihop_dedup_and_ack);
    RUN_TEST(test_gateway_queue_dedup_retry_and_ack);
    RUN_TEST(test_gateway_queue_capacity);
    return UNITY_END();
}
