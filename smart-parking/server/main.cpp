#include "protocol.h"
#include <sqlite3.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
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

std::string query_json(const char* sql) {
    std::ostringstream out;
    sqlite3_stmt*      s = nullptr;
    sqlite3_prepare_v2(db, sql, -1, &s, nullptr);
    out << "[";
    bool first = true;
    while (sqlite3_step(s) == SQLITE_ROW) {
        if (!first) out << ",";
        first = false;
        out << "{";
        for (int i = 0; i < sqlite3_column_count(s); ++i) {
            if (i) out << ",";
            const char*          name = sqlite3_column_name(s, i);
            const unsigned char* val  = sqlite3_column_text(s, i);
            out << "\"" << name << "\":\"" << (val ? reinterpret_cast<const char*>(val) : "") << "\"";
        }
        out << "}";
    }
    sqlite3_finalize(s);
    out << "]";
    return out.str();
}

void http_client(int fd) {
    set_socket_timeout(fd, 2);
    char buf[2048]{};
    recv(fd, buf, sizeof(buf) - 1, 0);
    const std::string req(buf);

    std::string body = "{\"status\":\"ok\",\"service\":\"iot-pi-server\"}";
    std::string type = "application/json";

    if (req.find("GET /api/slots") != std::string::npos) {
        std::lock_guard<std::mutex> lock(db_mutex);
        body = query_json("SELECT node_id,slot_id,state,updated_at FROM slots ORDER BY node_id,slot_id");
    } else if (req.find("GET /api/events") != std::string::npos) {
        std::lock_guard<std::mutex> lock(db_mutex);
        body = query_json("SELECT id,node_id,uid,event_type,received_at,message_id FROM rfid_events ORDER BY id DESC LIMIT 100");
    } else if (req.find("GET / ") != std::string::npos) {
        body = "<!doctype html><html><head><meta charset='utf-8'><title>IoT Parking Server</title></head>"
               "<body><h1>IoT Parking Server</h1><p>Local API</p><ul>"
               "<li><a href='/api/slots'>Slots</a></li>"
               "<li><a href='/api/events'>RFID events</a></li>"
               "<li><a href='/health'>Health</a></li></ul></body></html>";
        type = "text/html";
    }

    const std::string response = "HTTP/1.1 200 OK\r\nContent-Type: " + type +
                                 "\r\nContent-Length: " + std::to_string(body.size()) +
                                 "\r\nConnection: close\r\n\r\n" + body;
    write_exact(fd, reinterpret_cast<const uint8_t*>(response.data()), response.size());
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

    exec_sql(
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
    );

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
