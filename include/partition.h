#ifndef PARTITION_H
#define PARTITION_H

#include "message.h"
#include <deque>
#include <memory>
#include <mutex>
#include <sqlite3.h>  // For DB
#include <string>
#include <filesystem>  // For dir creation (C++17)

class Partition {
private:
    std::deque<Message> messages;
    int next_offset;
    mutable std::mutex mutex;
    
    // DB members
    sqlite3* db;
    std::string db_path;
    void init_db();
    void insert_message(const Message& msg);
    void load_messages();

public:
    Partition(const std::string& path = "logs/partition.db");  // Ctor with path
    ~Partition();  // Close DB
    void append(const Message& msg);
    Message read(int offset) const;
    int size() const;
    bool empty() const;
};

#endif  // PARTITION_H