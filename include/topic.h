#ifndef TOPIC_H
#define TOPIC_H

#include "partition.h"
#include "message.h"
#include <string>
#include <vector>
#include <memory>
#include <mutex>  // For std::mutex
#include <unordered_map>  // For maps
#include <unordered_set>  // Added: For sets in group_assignments

class Topic {
private:
    std::string name;
    int num_partitions;
    std::vector<std::unique_ptr<Partition>> partitions;
    mutable std::mutex mutex;
    mutable std::unordered_map<std::string, std::unordered_map<std::string, std::unordered_set<int>>> group_assignments;  // group -> (member -> partitions)
    mutable std::unordered_map<std::string, std::unordered_map<int, int>> group_offsets;  // Added: group -> pid -> offset

public:
    // Primary ctor with optional DB path (defaults to "logs/")
    Topic(const std::string& topic_name, int partitions_count, const std::string& base_db_path = "logs/");
    
    void produce(const Message& msg, int partition_id = -1);  // -1 for round-robin
    Message consume(int partition_id, int& offset);  // updates offset
    Message consume(const std::string& group_id, int partition_id, int& offset);  // Added: Overload for group
    int get_num_partitions() const;
    const std::string& get_name() const;
    void join_group(const std::string& group_id, const std::string& member_id);  // Rebalance on join
    std::vector<int> get_assigned_partitions(const std::string& group_id, const std::string& member_id) const;
    void leave_group(const std::string& group_id, const std::string& member_id);  // Rebalance remaining
};

#endif  // TOPIC_H