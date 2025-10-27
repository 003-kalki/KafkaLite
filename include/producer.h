// include/producer.h
#ifndef PRODUCER_H
#define PRODUCER_H

#include "topic.h"
#include "message.h"
#include <string>
#include <memory>

class Producer {
private:
    std::unordered_map<std::string, std::shared_ptr<Topic>> topic_refs;

public:
    Producer();
    void send(const std::string& topic_name, const Message& msg, int partition_hint = -1);
    void register_topic(const std::string& topic_name, std::shared_ptr<Topic> topic);
};

#endif  // PRODUCER_H