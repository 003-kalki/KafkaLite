#include "consumer.h"
#include <stdexcept>
#include <thread>
#include <vector>
#include <future>
#include <mutex>   // For all_msgs_mutex
#include <functional>  // For std::hash

// Only the default-param ctor (no empty one)
Consumer::Consumer(const std::string& gid) : group_id(gid) {}

std::vector<Message> Consumer::poll(const std::string& topic_name, int partition_id, int max_messages) {
    auto topic_it = topic_refs.find(topic_name);
    if (topic_it == topic_refs.end()) {
        throw std::runtime_error("Topic not registered: " + topic_name);
    }
    auto& topic = topic_it->second;
    auto offset_it = offsets.find(partition_id);
    int offset = (offset_it != offsets.end()) ? offset_it->second : 0;

    std::vector<Message> msgs;
    for (int i = 0; i < max_messages; ++i) {
        try {
            if (group_id != "default-group") {
                // Group mode: Use shared offsets
                Message msg = topic->consume(group_id, partition_id, offset);
                msgs.push_back(msg);
            } else {
                // Local mode: Existing logic
                Message msg = topic->consume(partition_id, offset);
                msgs.push_back(msg);
            }
        } catch (const std::out_of_range&) {
            break;  // No more messages
        }
    }
    if (!msgs.empty() && group_id == "default-group") {  // Only update local for non-group
        offsets[partition_id] = offset;
    }
    return msgs;
}

void Consumer::register_topic(const std::string& topic_name, std::shared_ptr<Topic> topic) {
    topic_refs[topic_name] = topic;
}

void Consumer::commit_offset(const std::string& topic_name, int partition_id, int offset) {
    (void)topic_name;  // Suppress warning
    offsets[partition_id] = offset;
}

void Consumer::join_group(const std::string& topic_name) {
    auto topic_it = topic_refs.find(topic_name);
    if (topic_it != topic_refs.end()) {
        topic_it->second->join_group(group_id, "consumer-" + std::to_string(std::hash<std::string>{}(group_id + topic_name)));  // Unique member ID
    }
}

std::vector<Message> Consumer::poll_group(const std::string& topic_name, int max_msgs_per_thread) {
    auto topic_it = topic_refs.find(topic_name);
    if (topic_it == topic_refs.end()) {
        throw std::runtime_error("Topic not registered: " + topic_name);
    }
    auto& topic = topic_it->second;
    std::string member_id = "consumer-" + std::to_string(std::hash<std::string>{}(group_id + topic_name));
    std::vector<int> pids = topic->get_assigned_partitions(group_id, member_id);

    std::vector<Message> all_msgs;
    std::vector<std::thread> threads;
    std::mutex all_msgs_mutex;  // For collecting results

    for (int pid : pids) {
        threads.emplace_back([this, topic_name, pid, max_msgs_per_thread, &all_msgs, &all_msgs_mutex]() {
            auto msgs = poll(topic_name, pid, max_msgs_per_thread);  // Existing poll (now group-aware)
            std::lock_guard<std::mutex> lock(all_msgs_mutex);
            all_msgs.insert(all_msgs.end(), msgs.begin(), msgs.end());
        });
    }

    for (auto& t : threads) t.join();
    return all_msgs;  // Combined from all threads
}