// src/producer.cpp
#include "producer.h"
#include <stdexcept>

Producer::Producer() {}

void Producer::send(const std::string& topic_name, const Message& msg, int partition_hint) {
    auto it = topic_refs.find(topic_name);
    if (it == topic_refs.end()) {
        throw std::runtime_error("Topic not registered: " + topic_name);
    }
    it->second->produce(msg, partition_hint);
}

void Producer::register_topic(const std::string& topic_name, std::shared_ptr<Topic> topic) {
    topic_refs[topic_name] = topic;
}