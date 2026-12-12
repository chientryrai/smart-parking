PRAGMA journal_mode=WAL;
PRAGMA synchronous=FULL;
CREATE TABLE IF NOT EXISTS slots(
    node_id INTEGER NOT NULL,
    slot_id INTEGER NOT NULL,
    state INTEGER NOT NULL CHECK(state BETWEEN 0 AND 2),
    updated_at TEXT NOT NULL,
    PRIMARY KEY(node_id, slot_id)
);
CREATE TABLE IF NOT EXISTS rfid_events(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    node_id INTEGER NOT NULL,
    uid TEXT NOT NULL,
    event_type INTEGER NOT NULL,
    received_at TEXT NOT NULL,
    message_id INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS message_dedup(
    node_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL,
    type INTEGER NOT NULL,
    payload BLOB NOT NULL,
    received_at TEXT NOT NULL,
    PRIMARY KEY(node_id, message_id)
);
CREATE TABLE IF NOT EXISTS lot_names(
    node_id INTEGER PRIMARY KEY,
    name TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS uid_plates(
    uid TEXT PRIMARY KEY,
    plate TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS node_layout(
    node_id INTEGER PRIMARY KEY,
    slot_count INTEGER NOT NULL CHECK(slot_count BETWEEN 1 AND 50)
);
