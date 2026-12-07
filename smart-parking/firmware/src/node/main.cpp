#include <Arduino.h>
#include <SPI.h>
#include <MFRC522.h>
#include <array>
#include <cstring>
#include "config.h"
#include "node_core.h"
#include "espnow_link.h"

namespace {
constexpr size_t RFID_QUEUE_CAPACITY = 8;

MFRC522                rfid(node_config::rfid_ss_pin, node_config::rfid_rst_pin);
iot::NodeSensorLayer   sensors(SENSOR_DEBOUNCE_MS);
iot::NodeSender        sender(node_config::node_id, ACK_TIMEOUT_MS, MAX_RETRIES);
iot::NetworkRelayLayer relay(RELAY_MAX_HOPS);
iot::EspNowLink        radio;

std::array<iot::RfidEvent, RFID_QUEUE_CAPACITY> rfid_queue{};
size_t   rfid_head    = 0;
size_t   rfid_count   = 0;
uint32_t rfid_dropped = 0;

bool occupied_from_pin(uint8_t pin) {
    const int level = digitalRead(pin);
    return node_config::fc51_active_low ? (level == LOW) : (level == HIGH);
}

void transmit(const iot::Packet& packet) {
    if (!radio.send(packet)) Serial.println("ESP-NOW transmit failed");
}

bool enqueue_rfid(const iot::RfidEvent& event) {
    if (rfid_count >= RFID_QUEUE_CAPACITY) { ++rfid_dropped; return false; }
    rfid_queue[(rfid_head + rfid_count) % RFID_QUEUE_CAPACITY] = event;
    ++rfid_count;
    return true;
}

bool dequeue_rfid(iot::RfidEvent& event) {
    if (rfid_count == 0) return false;
    event     = rfid_queue[rfid_head];
    rfid_head = (rfid_head + 1) % RFID_QUEUE_CAPACITY;
    --rfid_count;
    return true;
}

void process_packet(const iot::Packet& incoming) {
    if (incoming.source_id == node_config::node_id) return;
    if (incoming.type == iot::TYPE_ACK) {
        sender.accept_ack(incoming);
        if (iot::ack_destination(incoming) == node_config::node_id) return;
    }
    const auto decision = relay.receive(incoming);
    if (decision.decision == iot::RelayDecision::FORWARD) transmit(decision.packet);
}

void poll_radio() {
    iot::Packet packet{};
    for (uint8_t i = 0; i < 4 && radio.receive(packet); ++i) {
        process_packet(packet);
    }
}

void poll_sensors() {
    std::array<bool, iot::SENSOR_COUNT> readings{};
    for (size_t i = 0; i < iot::SENSOR_COUNT; ++i) {
        readings[i] = occupied_from_pin(node_config::sensor_pins[i]);
    }
    sensors.update(millis(), readings);
}

void poll_rfid() {
    if (!rfid.PICC_IsNewCardPresent() || !rfid.PICC_ReadCardSerial()) return;
    const uint8_t uid_len = static_cast<uint8_t>(rfid.uid.size);
    if (iot::is_valid_uid_len(uid_len)) {
        iot::RfidEvent event{};
        event.uid_length = uid_len;
        event.event_type = 1;
        std::memcpy(event.uid.data(), rfid.uid.uidByte, uid_len);
        if (!enqueue_rfid(event)) Serial.println("RFID queue full; dropped");
    } else {
        Serial.println("RFID UID length rejected");
    }
    rfid.PICC_HaltA();
    rfid.PCD_StopCrypto1();
}

void schedule_sender() {
    if (sender.state() == iot::SenderState::WAITING_ACK) return;

    iot::SlotChange change{};
    if (sensors.take_change(change)) {
        if (sender.begin_slot_state(change.slot_id, change.state, millis()) == iot::SendStatus::READY) {
            transmit(sender.packet());
            return;
        }
        Serial.println("Failed to start SLOT_STATE transaction");
    }

    iot::RfidEvent event{};
    if (dequeue_rfid(event)) {
        if (sender.begin_rfid_event(event.uid.data(), event.uid_length, event.event_type, millis()) == iot::SendStatus::READY) {
            transmit(sender.packet());
            return;
        }
        Serial.println("Failed to start RFID_EVENT transaction");
    }
}
} // namespace

void setup() {
    Serial.begin(115200);
    delay(250);
    for (uint8_t pin : node_config::sensor_pins) pinMode(pin, INPUT);
    SPI.begin();
    rfid.PCD_Init();
    const bool ok = radio.begin(node_config::espnow_channel, /*ap_mode=*/false, /*queue_depth=*/8);
    Serial.printf("Node boot | ID=0x%04X | ch=%u | ESP-NOW=%s\n",
                  node_config::node_id, node_config::espnow_channel, ok ? "OK" : "FAIL");
}

void loop() {
    poll_radio();
    poll_sensors();

    const auto action = sender.tick(millis());
    if (action == iot::SenderAction::SEND_RETRY) {
        transmit(sender.packet());
    } else if (action == iot::SenderAction::FAILED) {
        Serial.printf("TX failed | type=0x%02X | msg=%lu\n",
                      sender.packet().type, static_cast<unsigned long>(sender.packet().message_id));
        sender.reset_transaction();
    }
    if (sender.state() == iot::SenderState::SUCCEEDED) {
        Serial.printf("TX ACKed | type=0x%02X | msg=%lu\n",
                      sender.packet().type, static_cast<unsigned long>(sender.packet().message_id));
        sender.reset_transaction();
    }

    poll_rfid();
    schedule_sender();

    static uint32_t last_stats = 0;
    if (millis() - last_stats > 10000) {
        last_stats = millis();
        if (const uint32_t rx_drop = radio.dropped_rx_count()) {
            Serial.printf("RX dropped=%lu\n", static_cast<unsigned long>(rx_drop));
        }
        if (rfid_dropped) {
            Serial.printf("RFID dropped=%lu\n", static_cast<unsigned long>(rfid_dropped));
        }
    }
    delay(3);
}
