#include "partition.h"
#include <stdexcept>
#include <iostream>  // For errors & debug prints
#include <algorithm>  // For std::max
#include <cstddef>  // For size_t

Partition::Partition(const std::string& path) : next_offset(0), db(nullptr), db_path(path) {
    std::filesystem::create_directories("logs");
    init_db();
    load_messages();
}

Partition::~Partition() {
    if (db) sqlite3_close(db);
}

void Partition::init_db() {
    if (sqlite3_open(db_path.c_str(), &db) != SQLITE_OK) {
        throw std::runtime_error("Failed to open DB: " + std::string(sqlite3_errmsg(db)));
    }
    // Create table if not exists
    const char* sql = "CREATE TABLE IF NOT EXISTS messages ("
                      "offset INTEGER PRIMARY KEY, "
                      "key TEXT, "
                      "value TEXT, "
                      "timestamp INTEGER"
                      ");";
    char* err_msg = nullptr;
    if (sqlite3_exec(db, sql, nullptr, nullptr, &err_msg) != SQLITE_OK) {
        sqlite3_free(err_msg);
        throw std::runtime_error("DB init failed");
    }
    sqlite3_free(err_msg);
}

void Partition::insert_message(const Message& msg) {
    std::string sql = "INSERT INTO messages (offset, key, value, timestamp) VALUES (?, ?, ?, ?);";
    sqlite3_stmt* stmt;
    if (sqlite3_prepare_v2(db, sql.c_str(), -1, &stmt, nullptr) != SQLITE_OK) {
        throw std::runtime_error("Insert prepare failed: " + std::string(sqlite3_errmsg(db)));
    }
    sqlite3_bind_int64(stmt, 1, msg.offset);
    sqlite3_bind_text(stmt, 2, msg.key.c_str(), -1, SQLITE_STATIC);
    sqlite3_bind_text(stmt, 3, msg.value.c_str(), -1, SQLITE_STATIC);
    sqlite3_bind_int64(stmt, 4, msg.timestamp);
    if (sqlite3_step(stmt) != SQLITE_DONE) {
        sqlite3_finalize(stmt);
        throw std::runtime_error("Insert failed: " + std::string(sqlite3_errmsg(db)));
    }
    sqlite3_finalize(stmt);
}

void Partition::load_messages() {
    const char* sql = "SELECT offset, key, value, timestamp FROM messages ORDER BY offset ASC;";
    sqlite3_stmt* stmt;
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr) == SQLITE_OK) {
       int max_off = -1;
        while (sqlite3_step(stmt) == SQLITE_ROW) {
            int off = sqlite3_column_int(stmt, 0);
            const unsigned char* k_raw = sqlite3_column_text(stmt, 1);
            const unsigned char* v_raw = sqlite3_column_text(stmt, 2);
            int64_t ts = sqlite3_column_int64(stmt, 3);
            std::string k = k_raw ? reinterpret_cast<const char*>(k_raw) : "";
            std::string v = v_raw ? reinterpret_cast<const char*>(v_raw) : "";
            Message msg(k, v, ts, off);
            messages.push_back(msg);
            max_off = std::max(max_off, off);
        }
        next_offset = (max_off >= 0 ? max_off + 1 : 0);
        sqlite3_finalize(stmt);
        std::cout << "Loaded " << messages.size() << " messages from DB" << std::endl;
    } else {
        throw std::runtime_error("Load prepare failed: " + std::string(sqlite3_errmsg(db)));
    }
}

void Partition::append(const Message& msg) {
    std::lock_guard<std::mutex> lock(mutex);
    Message msg_copy = msg;
    msg_copy.offset = next_offset++;
    messages.push_back(msg_copy);
    insert_message(msg_copy);
}

Message Partition::read(int offset) const {
    std::lock_guard<std::mutex> lock(mutex);
    // Fix: Check against actual deque size (prevents assertion if next_offset diverges)
    size_t deq_size = messages.size();
    if (offset < 0 || offset >= static_cast<int>(deq_size)) {
        // Debug print (remove after testing)
        std::cerr << "Read failed: offset=" << offset << ", deq_size=" << deq_size << ", next_offset=" << next_offset << std::endl;
        throw std::out_of_range("Offset out of range");
    }
    return messages[offset];
}

int Partition::size() const {
    std::lock_guard<std::mutex> lock(mutex);
    return static_cast<int>(messages.size());  // Use actual size for consistency
}

bool Partition::empty() const {
    return size() == 0;
}