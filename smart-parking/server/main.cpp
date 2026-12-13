#include "protocol.h"
#include <sqlite3.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <fstream>
#include <map>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <cctype>
#include <vector>

using namespace iot;

namespace {

std::atomic<bool> running{true};
sqlite3*          db = nullptr;
std::mutex        db_mutex;

void handle_signal(int) {
    running = false;
}

bool exec_sql(const char* sql) {
    char* err = nullptr;
    if (sqlite3_exec(db, sql, nullptr, nullptr, &err) != SQLITE_OK) {
        std::cerr << "SQLite error: " << (err ? err : "unknown") << "\n";
        sqlite3_free(err);
        return false;
    }
    return true;
}

std::string utc_now() {
    std::time_t t = std::time(nullptr);
    std::tm     tm{};
    gmtime_r(&t, &tm);
    char buf[32];
    std::strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%SZ", &tm);
    return buf;
}

void set_socket_timeout(int fd, int sec) {
    timeval tv{sec, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
}

bool read_exact(int fd, uint8_t* buf, size_t n) {
    size_t off = 0;
    while (off < n && running) {
        ssize_t r = recv(fd, buf + off, n - off, 0);
        if (r > 0) {
            off += static_cast<size_t>(r);
        } else if (r == 0) {
            return false;
        } else {
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
            return false;
        }
    }
    return off == n;
}

bool write_exact(int fd, const uint8_t* buf, size_t n) {
    size_t off = 0;
    while (off < n && running) {
        ssize_t r = send(fd, buf + off, n - off, 0);
        if (r > 0) {
            off += static_cast<size_t>(r);
        } else {
            if (errno == EINTR) continue;
            return false;
        }
    }
    return off == n;
}

bool read_packet(int fd, Packet& out) {
    uint8_t raw[MAX_PACKET_SIZE];
    if (!read_exact(fd, raw, HEADER_SIZE)) return false;
    const uint16_t plen = static_cast<uint16_t>(raw[9]) |
                          (static_cast<uint16_t>(raw[10]) << 8);
    if (plen > MAX_PAYLOAD_SIZE) return false;
    if (plen > 0 && !read_exact(fd, raw + HEADER_SIZE, plen)) return false;
    return decode_packet(raw, static_cast<size_t>(HEADER_SIZE) + plen, out);
}

bool persist_packet(const Packet& p) {
    if (p.type == TYPE_SLOT_STATE) {
        sqlite3_stmt* s = nullptr;
        const char*   q = "INSERT INTO slots(node_id,slot_id,state,updated_at) VALUES(?,?,?,?) "
                          "ON CONFLICT(node_id,slot_id) DO UPDATE SET state=excluded.state,updated_at=excluded.updated_at";
        if (sqlite3_prepare_v2(db, q, -1, &s, nullptr) != SQLITE_OK) return false;
        const std::string ts = utc_now();
        sqlite3_bind_int(s, 1, p.source_id);
        sqlite3_bind_int(s, 2, p.payload[0]);
        sqlite3_bind_int(s, 3, p.payload[1]);
        sqlite3_bind_text(s, 4, ts.c_str(), -1, SQLITE_TRANSIENT);
        const bool ok = sqlite3_step(s) == SQLITE_DONE;
        sqlite3_finalize(s);
        return ok;
    }
    if (p.type == TYPE_RFID_EVENT) {
        const uint8_t uid_len = p.payload[0];
        std::ostringstream uid;
        for (size_t i = 1; i <= uid_len; ++i) {
            uid << std::uppercase << std::hex << std::setw(2) << std::setfill('0')
                << static_cast<int>(p.payload[i]);
        }
        sqlite3_stmt* s = nullptr;
        const char*   q = "INSERT INTO rfid_events(node_id,uid,event_type,received_at,message_id) VALUES(?,?,1,?,?)";
        if (sqlite3_prepare_v2(db, q, -1, &s, nullptr) != SQLITE_OK) return false;
        const std::string u  = uid.str();
        const std::string ts = utc_now();
        sqlite3_bind_int(s, 1, p.source_id);
        sqlite3_bind_text(s, 2, u.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(s, 3, ts.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_int64(s, 4, static_cast<sqlite3_int64>(p.message_id));
        const bool ok = sqlite3_step(s) == SQLITE_DONE;
        sqlite3_finalize(s);
        return ok;
    }
    return false;
}

void gateway_session(int fd) {
    set_socket_timeout(fd, 1);
    std::cout << "Connected to Gateway TCP\n";

    while (running) {
        Packet p{};
        if (!read_packet(fd, p)) break;
        if (!validate_packet(p) || (p.type != TYPE_SLOT_STATE && p.type != TYPE_RFID_EVENT)) {
            continue;
        }

        bool accepted = false;
        {
            std::lock_guard<std::mutex> lock(db_mutex);
            exec_sql("BEGIN IMMEDIATE;");
            sqlite3_stmt* s = nullptr;
            const char*   q = "SELECT type,payload FROM message_dedup WHERE node_id=? AND message_id=?";
            sqlite3_prepare_v2(db, q, -1, &s, nullptr);
            sqlite3_bind_int(s, 1, p.source_id);
            sqlite3_bind_int64(s, 2, static_cast<sqlite3_int64>(p.message_id));

            if (sqlite3_step(s) == SQLITE_ROW) {
                const int      old_type = sqlite3_column_int(s, 0);
                const auto*    blob     = static_cast<const uint8_t*>(sqlite3_column_blob(s, 1));
                const int      n        = sqlite3_column_bytes(s, 1);
                accepted = (old_type == p.type && n == static_cast<int>(p.payload_length) &&
                            (n == 0 || std::memcmp(blob, p.payload, static_cast<size_t>(n)) == 0));
                sqlite3_finalize(s);
                exec_sql(accepted ? "COMMIT;" : "ROLLBACK;");
            } else {
                sqlite3_finalize(s);
                accepted = persist_packet(p);
                if (accepted) {
                    sqlite3_prepare_v2(db,
                        "INSERT INTO message_dedup(node_id,message_id,type,payload,received_at) VALUES(?,?,?,?,?)",
                        -1, &s, nullptr);
                    const std::string ts = utc_now();
                    sqlite3_bind_int(s, 1, p.source_id);
                    sqlite3_bind_int64(s, 2, static_cast<sqlite3_int64>(p.message_id));
                    sqlite3_bind_int(s, 3, p.type);
                    sqlite3_bind_blob(s, 4, p.payload, static_cast<int>(p.payload_length), SQLITE_TRANSIENT);
                    sqlite3_bind_text(s, 5, ts.c_str(), -1, SQLITE_TRANSIENT);
                    accepted = sqlite3_step(s) == SQLITE_DONE;
                    sqlite3_finalize(s);
                }
                exec_sql(accepted ? "COMMIT;" : "ROLLBACK;");
            }
        }

        if (accepted) {
            Packet  ack{};
            uint8_t buf[MAX_PACKET_SIZE];
            size_t  len = 0;
            if (!make_ack(p.message_id, p.source_id, ack) ||
                !encode_packet(ack, buf, sizeof(buf), len) ||
                !write_exact(fd, buf, len)) {
                break;
            }
            std::cout << "Committed node=" << p.source_id
                      << " msg=" << p.message_id
                      << " type=" << static_cast<int>(p.type) << " ACK sent\n";
        } else {
            std::cerr << "Rejected packet node=" << p.source_id
                      << " msg=" << p.message_id << "\n";
        }
    }

    std::cout << "Gateway TCP disconnected\n";
    close(fd);
}

int create_listener(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_port        = htons(static_cast<uint16_t>(port));
    addr.sin_addr.s_addr = INADDR_ANY;
    if (bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0 || listen(fd, 8) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

std::string json_escape(const std::string& value) {
    std::ostringstream out;
    for (unsigned char ch : value) {
        switch (ch) {
        case '"': out << "\\\""; break;
        case '\\': out << "\\\\"; break;
        case '\b': out << "\\b"; break;
        case '\f': out << "\\f"; break;
        case '\n': out << "\\n"; break;
        case '\r': out << "\\r"; break;
        case '\t': out << "\\t"; break;
        default:
            if (ch < 0x20) {
                out << "\\u" << std::hex << std::setw(4) << std::setfill('0')
                    << static_cast<int>(ch) << std::dec;
            } else {
                out << static_cast<char>(ch);
            }
        }
    }
    return out.str();
}

bool query_json(const char* sql, std::string& result) {
    sqlite3_stmt* s = nullptr;
    if (sqlite3_prepare_v2(db, sql, -1, &s, nullptr) != SQLITE_OK) return false;
    std::ostringstream out;
    out << "[";
    bool first = true;
    int step = SQLITE_OK;
    while ((step = sqlite3_step(s)) == SQLITE_ROW) {
        if (!first) out << ",";
        first = false;
        out << "{";
        for (int i = 0; i < sqlite3_column_count(s); ++i) {
            if (i) out << ",";
            const char* name = sqlite3_column_name(s, i);
            out << "\"" << json_escape(name ? name : "") << "\":";
            switch (sqlite3_column_type(s, i)) {
            case SQLITE_INTEGER:
                out << sqlite3_column_int64(s, i);
                break;
            case SQLITE_FLOAT:
                out << std::setprecision(15) << sqlite3_column_double(s, i);
                break;
            default: {
                const unsigned char* text = sqlite3_column_text(s, i);
                out << "\"" << json_escape(text ? reinterpret_cast<const char*>(text) : "") << "\"";
                break;
            }
            }
        }
        out << "}";
    }
    sqlite3_finalize(s);
    if (step != SQLITE_DONE) return false;
    out << "]";
    result = out.str();
    return true;
}

bool parse_json_string(const std::string& text, size_t& pos, std::string& value) {
    if (pos >= text.size() || text[pos++] != '"') return false;
    value.clear();
    while (pos < text.size()) {
        const unsigned char ch = static_cast<unsigned char>(text[pos++]);
        if (ch == '"') return true;
        if (ch < 0x20) return false;
        if (ch != '\\') {
            value.push_back(static_cast<char>(ch));
            continue;
        }
        if (pos >= text.size()) return false;
        const char escaped = text[pos++];
        switch (escaped) {
        case '"': value.push_back('"'); break;
        case '\\': value.push_back('\\'); break;
        case '/': value.push_back('/'); break;
        case 'b': value.push_back('\b'); break;
        case 'f': value.push_back('\f'); break;
        case 'n': value.push_back('\n'); break;
        case 'r': value.push_back('\r'); break;
        case 't': value.push_back('\t'); break;
        case 'u': {
            auto read_code_unit = [&text, &pos](uint32_t& code) {
                if (pos + 4 > text.size()) return false;
                code = 0;
                for (int i = 0; i < 4; ++i) {
                    const char digit = text[pos++];
                    code <<= 4;
                    if (digit >= '0' && digit <= '9') code |= static_cast<uint32_t>(digit - '0');
                    else if (digit >= 'a' && digit <= 'f') code |= static_cast<uint32_t>(digit - 'a' + 10);
                    else if (digit >= 'A' && digit <= 'F') code |= static_cast<uint32_t>(digit - 'A' + 10);
                    else return false;
                }
                return true;
            };
            uint32_t code = 0;
            if (!read_code_unit(code)) return false;
            if (code >= 0xD800 && code <= 0xDBFF) {
                if (pos + 2 > text.size() || text[pos++] != '\\' || text[pos++] != 'u') return false;
                uint32_t low = 0;
                if (!read_code_unit(low) || low < 0xDC00 || low > 0xDFFF) return false;
                code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
            } else if (code >= 0xDC00 && code <= 0xDFFF) {
                return false;
            }
            if (code <= 0x7F) value.push_back(static_cast<char>(code));
            else if (code <= 0x7FF) {
                value.push_back(static_cast<char>(0xC0 | (code >> 6)));
                value.push_back(static_cast<char>(0x80 | (code & 0x3F)));
            } else if (code <= 0xFFFF) {
                value.push_back(static_cast<char>(0xE0 | (code >> 12)));
                value.push_back(static_cast<char>(0x80 | ((code >> 6) & 0x3F)));
                value.push_back(static_cast<char>(0x80 | (code & 0x3F)));
            } else {
                value.push_back(static_cast<char>(0xF0 | (code >> 18)));
                value.push_back(static_cast<char>(0x80 | ((code >> 12) & 0x3F)));
                value.push_back(static_cast<char>(0x80 | ((code >> 6) & 0x3F)));
                value.push_back(static_cast<char>(0x80 | (code & 0x3F)));
            }
            break;
        }
        default: return false;
        }
    }
    return false;
}

bool parse_json_object(const std::string& text, std::map<std::string, std::string>& fields) {
    size_t pos = 0;
    auto skip_space = [&text, &pos]() {
        while (pos < text.size() && std::isspace(static_cast<unsigned char>(text[pos]))) ++pos;
    };
    skip_space();
    if (pos >= text.size() || text[pos++] != '{') return false;
    skip_space();
    if (pos < text.size() && text[pos] == '}') {
        ++pos;
        skip_space();
        return pos == text.size();
    }
    while (pos < text.size()) {
        std::string key;
        if (!parse_json_string(text, pos, key)) return false;
        skip_space();
        if (pos >= text.size() || text[pos++] != ':') return false;
        skip_space();
        std::string value;
        if (pos < text.size() && text[pos] == '"') {
            if (!parse_json_string(text, pos, value)) return false;
        } else {
            const size_t start = pos;
            if (pos < text.size() && text[pos] == '-') ++pos;
            while (pos < text.size() && std::isdigit(static_cast<unsigned char>(text[pos]))) ++pos;
            if (pos == start || (text[start] == '-' && pos == start + 1)) return false;
            value = text.substr(start, pos - start);
        }
        if (!fields.emplace(key, value).second) return false;
        skip_space();
        if (pos < text.size() && text[pos] == '}') {
            ++pos;
            skip_space();
            return pos == text.size();
        }
        if (pos >= text.size() || text[pos++] != ',') return false;
        skip_space();
    }
    return false;
}

std::string trim(std::string value) {
    const size_t first = value.find_first_not_of(" \t\r\n");
    if (first == std::string::npos) return "";
    const size_t last = value.find_last_not_of(" \t\r\n");
    return value.substr(first, last - first + 1);
}

struct HttpRequest {
    std::string method;
    std::string target;
    std::string body;
};

bool read_http_request(int fd, HttpRequest& request) {
    constexpr size_t MAX_HEADER_SIZE = 16384;
    constexpr size_t MAX_BODY_SIZE = 65536;
    std::string data;
    char chunk[4096];
    size_t header_end = std::string::npos;
    while ((header_end = data.find("\r\n\r\n")) == std::string::npos) {
        if (data.size() >= MAX_HEADER_SIZE) return false;
        const ssize_t count = recv(fd, chunk, sizeof(chunk), 0);
        if (count <= 0) return false;
        data.append(chunk, static_cast<size_t>(count));
    }

    std::istringstream headers(data.substr(0, header_end));
    std::string line;
    if (!std::getline(headers, line)) return false;
    if (!line.empty() && line.back() == '\r') line.pop_back();
    std::istringstream request_line(line);
    std::string version;
    if (!(request_line >> request.method >> request.target >> version) ||
        version.compare(0, 5, "HTTP/") != 0) return false;

    size_t content_length = 0;
    while (std::getline(headers, line)) {
        if (!line.empty() && line.back() == '\r') line.pop_back();
        const size_t colon = line.find(':');
        if (colon == std::string::npos) return false;
        std::string name = line.substr(0, colon);
        std::transform(name.begin(), name.end(), name.begin(),
                       [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
        const std::string value = trim(line.substr(colon + 1));
        if (name == "content-length") {
            try {
                size_t used = 0;
                const unsigned long long parsed = std::stoull(value, &used);
                if (used != value.size() || parsed > MAX_BODY_SIZE) return false;
                content_length = static_cast<size_t>(parsed);
            } catch (const std::exception&) {
                return false;
            }
        } else if (name == "transfer-encoding") {
            return false;
        }
    }

    const size_t body_start = header_end + 4;
    while (data.size() - body_start < content_length) {
        const ssize_t count = recv(fd, chunk, sizeof(chunk), 0);
        if (count <= 0) return false;
        data.append(chunk, static_cast<size_t>(count));
    }
    request.body = data.substr(body_start, content_length);
    return true;
}

struct HttpResponse {
    int status = 200;
    std::string type = "application/json; charset=utf-8";
    std::string body;
};

void respond_json(HttpResponse& response, int status, const std::string& body) {
    response.status = status;
    response.body = body;
}

bool get_settings_json(std::string& result) {
    sqlite3_stmt* s = nullptr;
    if (sqlite3_prepare_v2(db, "SELECT node_id,name FROM lot_names ORDER BY node_id", -1, &s, nullptr) != SQLITE_OK) {
        return false;
    }
    std::ostringstream lots;
    lots << "{";
    bool first = true;
    int step = SQLITE_OK;
    while ((step = sqlite3_step(s)) == SQLITE_ROW) {
        if (!first) lots << ",";
        first = false;
        const std::string node = std::to_string(sqlite3_column_int(s, 0));
        const unsigned char* name = sqlite3_column_text(s, 1);
        lots << "\"" << node << "\":\"" << json_escape(name ? reinterpret_cast<const char*>(name) : "") << "\"";
    }
    sqlite3_finalize(s);
    if (step != SQLITE_DONE) return false;
    lots << "}";

    if (sqlite3_prepare_v2(db, "SELECT uid,plate FROM uid_plates ORDER BY uid", -1, &s, nullptr) != SQLITE_OK) {
        return false;
    }
    std::ostringstream plates;
    plates << "{";
    first = true;
    while ((step = sqlite3_step(s)) == SQLITE_ROW) {
        if (!first) plates << ",";
        first = false;
        const unsigned char* uid = sqlite3_column_text(s, 0);
        const unsigned char* plate = sqlite3_column_text(s, 1);
        plates << "\"" << json_escape(uid ? reinterpret_cast<const char*>(uid) : "") << "\":\""
               << json_escape(plate ? reinterpret_cast<const char*>(plate) : "") << "\"";
    }
    sqlite3_finalize(s);
    if (step != SQLITE_DONE) return false;
    plates << "}";

    if (sqlite3_prepare_v2(db, "SELECT node_id,slot_count FROM node_layout ORDER BY node_id", -1, &s, nullptr) != SQLITE_OK) {
        return false;
    }
    std::ostringstream layout;
    layout << "{";
    first = true;
    while ((step = sqlite3_step(s)) == SQLITE_ROW) {
        if (!first) layout << ",";
        first = false;
        const std::string node = std::to_string(sqlite3_column_int(s, 0));
        const int count = sqlite3_column_int(s, 1);
        layout << "\"" << node << "\":" << count;
    }
    sqlite3_finalize(s);
    if (step != SQLITE_DONE) return false;
    layout << "}";

    result = "{\"lot_names\":" + lots.str() + ",\"uid_plates\":" + plates.str() +
             ",\"node_layout\":" + layout.str() + "}";
    return true;
}

bool update_lot_name(const std::map<std::string, std::string>& fields, bool& invalid) {
    invalid = true;
    const auto node_field = fields.find("node_id");
    const auto name_field = fields.find("name");
    if (node_field == fields.end() || name_field == fields.end()) return false;
    char* end = nullptr;
    const long node_id = std::strtol(node_field->second.c_str(), &end, 10);
    if (!end || *end != '\0' || node_id < 0x0100 || node_id > 0xFFFE) return false;
    const std::string name = trim(name_field->second);
    if (name.size() > 128) return false;
    invalid = false;

    sqlite3_stmt* s = nullptr;
    const char* sql = name.empty()
        ? "DELETE FROM lot_names WHERE node_id=?"
        : "INSERT INTO lot_names(node_id,name) VALUES(?,?) ON CONFLICT(node_id) DO UPDATE SET name=excluded.name";
    if (sqlite3_prepare_v2(db, sql, -1, &s, nullptr) != SQLITE_OK) return false;
    sqlite3_bind_int(s, 1, static_cast<int>(node_id));
    if (!name.empty()) sqlite3_bind_text(s, 2, name.c_str(), -1, SQLITE_TRANSIENT);
    const bool ok = sqlite3_step(s) == SQLITE_DONE;
    sqlite3_finalize(s);
    return ok;
}

// Cau hinh "khu" (node) va so cho do trong khu do: luu vao node_layout,
// dong thoi tao san cac dong slots (state=0 = chua co du lieu) de dashboard
// hien thi ngay ca khi phan cung/du lieu gia chua gui gi ve.
bool update_node_layout(const std::map<std::string, std::string>& fields, bool& invalid) {
    invalid = true;
    const auto node_field  = fields.find("node_id");
    const auto count_field = fields.find("slot_count");
    if (node_field == fields.end() || count_field == fields.end()) return false;

    char* end = nullptr;
    const long node_id = std::strtol(node_field->second.c_str(), &end, 0); // ho tro ca "0x0102" va "258"
    if (!end || *end != '\0' || node_id < 0x0100 || node_id > 0xFFFE) return false;

    const std::string count_str = trim(count_field->second);
    const bool remove = count_str.empty();
    long slot_count = 0;
    if (!remove) {
        char* end2 = nullptr;
        slot_count = std::strtol(count_str.c_str(), &end2, 10);
        if (!end2 || *end2 != '\0' || slot_count < 1 || slot_count > 50) return false;
    }
    invalid = false;

    if (!exec_sql("BEGIN IMMEDIATE;")) return false;

    bool ok = true;
    if (remove) {
        sqlite3_stmt* s = nullptr;
        ok = ok && sqlite3_prepare_v2(db, "DELETE FROM slots WHERE node_id=?", -1, &s, nullptr) == SQLITE_OK;
        if (ok) { sqlite3_bind_int(s, 1, static_cast<int>(node_id)); ok = sqlite3_step(s) == SQLITE_DONE; }
        sqlite3_finalize(s); s = nullptr;

        ok = ok && sqlite3_prepare_v2(db, "DELETE FROM node_layout WHERE node_id=?", -1, &s, nullptr) == SQLITE_OK;
        if (ok) { sqlite3_bind_int(s, 1, static_cast<int>(node_id)); ok = sqlite3_step(s) == SQLITE_DONE; }
        sqlite3_finalize(s);
    } else {
        sqlite3_stmt* s = nullptr;
        ok = ok && sqlite3_prepare_v2(
            db,
            "INSERT INTO node_layout(node_id,slot_count) VALUES(?,?) "
            "ON CONFLICT(node_id) DO UPDATE SET slot_count=excluded.slot_count",
            -1, &s, nullptr) == SQLITE_OK;
        if (ok) {
            sqlite3_bind_int(s, 1, static_cast<int>(node_id));
            sqlite3_bind_int(s, 2, static_cast<int>(slot_count));
            ok = sqlite3_step(s) == SQLITE_DONE;
        }
        sqlite3_finalize(s); s = nullptr;

        // Tao san cac slot 1..slot_count neu chua ton tai (khong ghi de state da co)
        ok = ok && sqlite3_prepare_v2(
            db,
            "INSERT OR IGNORE INTO slots(node_id,slot_id,state,updated_at) VALUES(?,?,0,datetime('now'))",
            -1, &s, nullptr) == SQLITE_OK;
        if (ok) {
            for (long slot_id = 1; slot_id <= slot_count && ok; ++slot_id) {
                sqlite3_reset(s);
                sqlite3_bind_int(s, 1, static_cast<int>(node_id));
                sqlite3_bind_int(s, 2, static_cast<int>(slot_id));
                ok = sqlite3_step(s) == SQLITE_DONE;
            }
        }
        sqlite3_finalize(s); s = nullptr;

        // Xoa bot cac slot thua neu giam so cho do cau hinh
        ok = ok && sqlite3_prepare_v2(db, "DELETE FROM slots WHERE node_id=? AND slot_id>?", -1, &s, nullptr) == SQLITE_OK;
        if (ok) {
            sqlite3_bind_int(s, 1, static_cast<int>(node_id));
            sqlite3_bind_int(s, 2, static_cast<int>(slot_count));
            ok = sqlite3_step(s) == SQLITE_DONE;
        }
        sqlite3_finalize(s);
    }

    if (ok) exec_sql("COMMIT;");
    else exec_sql("ROLLBACK;");
    return ok;
}

bool update_uid_plate(const std::map<std::string, std::string>& fields, bool& invalid) {
    invalid = true;
    const auto uid_field = fields.find("uid");
    const auto plate_field = fields.find("plate");
    if (uid_field == fields.end() || plate_field == fields.end()) return false;
    std::string uid = uid_field->second;
    std::transform(uid.begin(), uid.end(), uid.begin(),
                   [](unsigned char ch) { return static_cast<char>(std::toupper(ch)); });
    if ((uid.size() != 8 && uid.size() != 14 && uid.size() != 20) ||
        !std::all_of(uid.begin(), uid.end(), [](unsigned char ch) { return std::isxdigit(ch) != 0; })) {
        return false;
    }
    const std::string plate = trim(plate_field->second);
    if (plate.size() > 32) return false;
    invalid = false;

    sqlite3_stmt* s = nullptr;
    const char* sql = plate.empty()
        ? "DELETE FROM uid_plates WHERE uid=?"
        : "INSERT INTO uid_plates(uid,plate) VALUES(?,?) ON CONFLICT(uid) DO UPDATE SET plate=excluded.plate";
    if (sqlite3_prepare_v2(db, sql, -1, &s, nullptr) != SQLITE_OK) return false;
    sqlite3_bind_text(s, 1, uid.c_str(), -1, SQLITE_TRANSIENT);
    if (!plate.empty()) sqlite3_bind_text(s, 2, plate.c_str(), -1, SQLITE_TRANSIENT);
    const bool ok = sqlite3_step(s) == SQLITE_DONE;
    sqlite3_finalize(s);
    return ok;
}

bool read_dashboard(std::string& html) {
    const char* configured = std::getenv("DASHBOARD_FILE");
    std::vector<std::string> candidates;
    if (configured && *configured) candidates.emplace_back(configured);
    else {
        candidates.emplace_back("../giao dien/giaodienquanly.html");
        candidates.emplace_back("giao dien/giaodienquanly.html");
        candidates.emplace_back("giaodienquanly.html");
    }
    for (const std::string& path : candidates) {
        std::ifstream file(path, std::ios::binary);
        if (!file) continue;
        std::ostringstream content;
        content << file.rdbuf();
        if (!file.good() && !file.eof()) return false;
        html = content.str();
        return true;
    }
    return false;
}

HttpResponse handle_http_request(const HttpRequest& request) {
    HttpResponse response;
    std::string path = request.target.substr(0, request.target.find('?'));
    if (request.method == "GET" && path == "/health") {
        response.body = "{\"status\":\"ok\",\"service\":\"iot-pi-server\"}";
    } else if (request.method == "GET" && path == "/") {
        if (!read_dashboard(response.body)) {
            std::cerr << "Dashboard file not found; configure DASHBOARD_FILE\n";
            respond_json(response, 500, "{\"error\":\"dashboard_not_configured\"}");
        } else {
            response.type = "text/html; charset=utf-8";
        }
    } else if (request.method == "GET" && path == "/api/slots") {
        std::lock_guard<std::mutex> lock(db_mutex);
        if (!query_json("SELECT node_id,slot_id,state,updated_at FROM slots ORDER BY node_id,slot_id", response.body)) {
            respond_json(response, 500, "{\"error\":\"database_query_failed\"}");
        }
    } else if (request.method == "GET" && path == "/api/events") {
        std::lock_guard<std::mutex> lock(db_mutex);
        if (!query_json("SELECT id,node_id,uid,event_type,received_at,message_id FROM rfid_events ORDER BY id DESC", response.body)) {
            respond_json(response, 500, "{\"error\":\"database_query_failed\"}");
        }
    } else if (request.method == "GET" && path == "/api/settings") {
        std::lock_guard<std::mutex> lock(db_mutex);
        if (!get_settings_json(response.body)) {
            respond_json(response, 500, "{\"error\":\"database_query_failed\"}");
        }
    } else if (request.method == "PUT" && (path == "/api/lot-names" || path == "/api/uid-plates" || path == "/api/node-layout")) {
        std::map<std::string, std::string> fields;
        if (!parse_json_object(request.body, fields)) {
            respond_json(response, 400, "{\"error\":\"invalid_json\"}");
        } else {
            std::lock_guard<std::mutex> lock(db_mutex);
            bool invalid = false;
            const bool ok = path == "/api/lot-names"
                ? update_lot_name(fields, invalid)
                : path == "/api/uid-plates"
                    ? update_uid_plate(fields, invalid)
                    : update_node_layout(fields, invalid);
            if (ok) response.body = "{\"status\":\"ok\"}";
            else if (invalid) respond_json(response, 400, "{\"error\":\"invalid_setting\"}");
            else respond_json(response, 500, "{\"error\":\"setting_update_failed\"}");
        }
    } else if (request.method == "DELETE" && path == "/api/events") {
        std::lock_guard<std::mutex> lock(db_mutex);
        const bool ok = exec_sql("BEGIN IMMEDIATE; DELETE FROM rfid_events; DELETE FROM sqlite_sequence WHERE name='rfid_events'; COMMIT;");
        if (ok) response.body = "{\"status\":\"ok\"}";
        else {
            exec_sql("ROLLBACK;");
            respond_json(response, 500, "{\"error\":\"database_delete_failed\"}");
        }
    } else if (path == "/api/slots" || path == "/api/events" || path == "/api/settings" ||
               path == "/api/lot-names" || path == "/api/uid-plates" || path == "/api/node-layout" ||
               path == "/health" || path == "/") {
        respond_json(response, 405, "{\"error\":\"method_not_allowed\"}");
    } else {
        respond_json(response, 404, "{\"error\":\"not_found\"}");
    }
    return response;
}

void send_http_response(int fd, const HttpResponse& response) {
    const char* reason = response.status == 200 ? "OK" :
                         response.status == 400 ? "Bad Request" :
                         response.status == 404 ? "Not Found" :
                         response.status == 405 ? "Method Not Allowed" :
                         "Internal Server Error";
    const std::string headers = "HTTP/1.1 " + std::to_string(response.status) + " " + reason +
        "\r\nContent-Type: " + response.type +
        "\r\nContent-Length: " + std::to_string(response.body.size()) +
        "\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n";
    write_exact(fd, reinterpret_cast<const uint8_t*>(headers.data()), headers.size());
    write_exact(fd, reinterpret_cast<const uint8_t*>(response.body.data()), response.body.size());
}

void http_client(int fd) {
    set_socket_timeout(fd, 2);
    HttpRequest request;
    HttpResponse response;
    if (!read_http_request(fd, request)) {
        respond_json(response, 400, "{\"error\":\"invalid_http_request\"}");
    } else {
        response = handle_http_request(request);
    }
    send_http_response(fd, response);
    close(fd);
}

void http_loop(int listen_fd) {
    pollfd pfd{listen_fd, POLLIN, 0};
    while (running) {
        if (poll(&pfd, 1, 500) <= 0) continue;
        int client_fd = accept(listen_fd, nullptr, nullptr);
        if (client_fd >= 0) std::thread(http_client, client_fd).detach();
    }
}

int connect_gateway(const std::string& host, int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(static_cast<uint16_t>(port));
    if (inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1 ||
        connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

} // namespace

int main() {
    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);
    std::signal(SIGPIPE, SIG_IGN);

    if (sqlite3_open("parking.db", &db) != SQLITE_OK) {
        std::cerr << "Cannot open SQLite\n";
        return 1;
    }

    if (!exec_sql(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;"
        "CREATE TABLE IF NOT EXISTS slots("
        " node_id INTEGER NOT NULL, slot_id INTEGER NOT NULL,"
        " state INTEGER NOT NULL CHECK(state BETWEEN 0 AND 2),"
        " updated_at TEXT NOT NULL, PRIMARY KEY(node_id,slot_id));"
        "CREATE TABLE IF NOT EXISTS rfid_events("
        " id INTEGER PRIMARY KEY AUTOINCREMENT, node_id INTEGER NOT NULL,"
        " uid TEXT NOT NULL, event_type INTEGER NOT NULL,"
        " received_at TEXT NOT NULL, message_id INTEGER NOT NULL);"
        "CREATE TABLE IF NOT EXISTS message_dedup("
        " node_id INTEGER NOT NULL, message_id INTEGER NOT NULL,"
        " type INTEGER NOT NULL, payload BLOB NOT NULL,"
        " received_at TEXT NOT NULL, PRIMARY KEY(node_id,message_id));"
        "CREATE TABLE IF NOT EXISTS lot_names("
        " node_id INTEGER PRIMARY KEY, name TEXT NOT NULL);"
        "CREATE TABLE IF NOT EXISTS uid_plates("
        " uid TEXT PRIMARY KEY, plate TEXT NOT NULL);"
        "CREATE TABLE IF NOT EXISTS node_layout("
        " node_id INTEGER PRIMARY KEY,"
        " slot_count INTEGER NOT NULL CHECK(slot_count BETWEEN 1 AND 50));"
    )) {
        sqlite3_close(db);
        return 1;
    }

    const int         http_port    = std::getenv("HTTP_PORT")    ? std::atoi(std::getenv("HTTP_PORT"))    : 8081;
    const std::string gateway_ip   = std::getenv("GATEWAY_IP")   ? std::getenv("GATEWAY_IP")              : "192.168.4.1";
    const int         gateway_port = std::getenv("GATEWAY_PORT") ? std::atoi(std::getenv("GATEWAY_PORT")) : 5000;

    const int http_fd = create_listener(http_port);
    if (http_fd < 0) {
        std::cerr << "HTTP listener failed on port " << http_port << "\n";
        sqlite3_close(db);
        return 2;
    }

    std::thread http_thread(http_loop, http_fd);
    std::cout << "IoT Pi Server HTTP :" << http_port
              << " | Gateway " << gateway_ip << ":" << gateway_port << "\n";

    while (running) {
        const int gw_fd = connect_gateway(gateway_ip, gateway_port);
        if (gw_fd < 0) {
            for (int i = 0; i < 20 && running; ++i) {
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
            continue;
        }
        gateway_session(gw_fd);
    }

    close(http_fd);
    http_thread.join();
    sqlite3_close(db);
    return 0;
}
