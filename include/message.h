// include/message.h
#ifndef MESSAGE_H
#define MESSAGE_H

#include <string>
#include <chrono>

class Message {
public:
    std::string key;
    std::string value;
    int64_t timestamp;  // milliseconds since epoch
    int offset;         // assigned by partition

    Message(const std::string& k = "", const std::string& v = "", int64_t ts = 0, int off = -1);
    std::string serialize() const;
    static Message deserialize(const std::string& data);
};

#endif  // MESSAGE_H