#include "broker.h"
#include <stdexcept>
#include <sstream>

Broker::Broker() {}

bool Broker::create_topic(const std::string& name, int num_partitions) {
    if (topics.find(name) != topics.end()) {
        return false;  // Already exists
    }
    try {
        topics[name] = std::make_unique<Topic>(name, num_partitions);
        return true;
    } catch (const std::invalid_argument&) {
        return false;
    }
}

std::shared_ptr<Topic> Broker::get_topic(const std::string& name) {
    auto it = topics.find(name);
    if (it == topics.end()) {
        throw std::runtime_error("Topic not found: " + name);
    }
    return std::shared_ptr<Topic>(it->second.release());  // Transfer ownership
}

Producer Broker::create_producer() {
    return Producer();
}

Consumer Broker::create_consumer() {
    return Consumer("default-group");  // Explicit default to match new ctor
}
std::string Broker::get_metrics() const {
    std::ostringstream oss;
    int total_partitions = 0;
    for (const auto& [n, t] : topics) {
        total_partitions += t->get_num_partitions();
    }
    oss << "{\"topics\":" << topics.size() << ",\"total_partitions\":" << total_partitions << "}";
    return oss.str();
}