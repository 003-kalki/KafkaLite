// src/message.cpp
#include "message.h"
#include <sstream>
#include <iomanip>

Message::Message(const std::string& k, const std::string& v, int64_t ts, int off)
    : key(k), value(v), timestamp(ts ? ts : std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count()), offset(off) {}

std::string Message::serialize() const {
    std::ostringstream oss;
    oss << key << '|' << value << '|' << timestamp << '|' << offset;
    return oss.str();
}

Message Message::deserialize(const std::string& data) {
    std::istringstream iss(data);
    std::string key, value;
    int64_t ts;
    int off;
    std::getline(iss, key, '|');
    std::getline(iss, value, '|');
    iss >> ts;
    iss.ignore();  // skip '|'
    iss >> off;
    return Message(key, value, ts, off);
}