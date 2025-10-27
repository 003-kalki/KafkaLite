#ifndef CONSUMER_H
#define CONSUMER_H

#include "topic.h"
#include "message.h"
#include <string>
#include <vector>
#include <unordered_map>
#include <memory>

class Consumer {
private:
    std::unordered_map<std::string, std::shared_ptr<Topic>> topic_refs;
    std::unordered_map<int, int> offsets;  // partition_id -> current offset
    std::string group_id;

public:
    // Single ctor with default (covers no-arg case)
    Consumer(const std::string& gid = "default-group");
    std::vector<Message> poll(const std::string& topic_name, int partition_id, int max_messages = 10);
    void register_topic(const std::string& topic_name, std::shared_ptr<Topic> topic);
    void commit_offset(const std::string& topic_name, int partition_id, int offset);
    void join_group(const std::string& topic_name);  // Calls topic->join_group
    std::vector<Message> poll_group(const std::string& topic_name, int max_msgs_per_thread = 10);  // Threaded poll
};

#endif  // CONSUMER_H