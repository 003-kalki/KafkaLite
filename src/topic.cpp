#include "topic.h"
#include <stdexcept>
#include <functional>  // for std::hash
#include <unordered_set>
#include <algorithm>
#include <random>
#include <numeric>  // For std::iota

// Ctor
Topic::Topic(const std::string& topic_name, int partitions_count, const std::string& base_db_path)
    : name(topic_name), num_partitions(partitions_count) {
    if (partitions_count <= 0) {
        throw std::invalid_argument("Number of partitions must be positive");
    }
    for (int i = 0; i < num_partitions; ++i) {
        std::string db_file = base_db_path + name + "-" + std::to_string(i) + ".db";
        partitions.emplace_back(std::make_unique<Partition>(db_file));
    }
}

void Topic::produce(const Message& msg, int partition_id) {
    std::lock_guard<std::mutex> lock(mutex);
    int pid = partition_id;
    if (pid == -1) {
        if (msg.key.empty()) {
            static int rr = 0;
            pid = rr++ % num_partitions;
        } else {
            std::hash<std::string> hasher;
            pid = hasher(msg.key) % num_partitions;
        }
    } else if (pid < 0 || pid >= num_partitions) {
        throw std::out_of_range("Invalid partition ID");
    }
    partitions[pid]->append(msg);
}

// Original consume (non-group, local offset)
Message Topic::consume(int partition_id, int& offset) {
    std::lock_guard<std::mutex> lock(mutex);
    if (partition_id < 0 || partition_id >= num_partitions) {
        throw std::out_of_range("Invalid partition ID");
    }
    try {
        Message msg = partitions[partition_id]->read(offset);
        ++offset;
        return msg;
    } catch (const std::out_of_range&) {
        offset = partitions[partition_id]->size();  // advance to end
        throw;
    }
}

// New group consume (shared offset per group/pid)
Message Topic::consume(const std::string& group_id, int partition_id, int& offset) {
    std::lock_guard<std::mutex> lock(mutex);
    if (partition_id < 0 || partition_id >= num_partitions) {
        throw std::out_of_range("Invalid partition ID");
    }
    // Use shared group offset
    auto& g_off = group_offsets[group_id][partition_id];
    offset = g_off;  // Start from shared
    try {
        Message msg = partitions[partition_id]->read(offset);
        ++offset;
        g_off = offset;  // Advance shared
        return msg;
    } catch (const std::out_of_range&) {
        offset = partitions[partition_id]->size();
        g_off = offset;
        throw;
    }
}

int Topic::get_num_partitions() const {
    return num_partitions;
}

const std::string& Topic::get_name() const {
    return name;
}

void Topic::join_group(const std::string& group_id, const std::string& member_id) {
    std::lock_guard<std::mutex> lock(mutex);
    auto& group_map = group_assignments[group_id];
    if (group_map.find(member_id) != group_map.end()) return;

    std::vector<std::string> members;
    for (const auto& [m, _] : group_map) members.push_back(m);
    members.push_back(member_id);

    std::vector<int> parts(num_partitions);
    std::iota(parts.begin(), parts.end(), 0);
    std::random_device rd;
    std::mt19937 g(rd());
    std::shuffle(parts.begin(), parts.end(), g);

    group_map.clear();
    int idx = 0;
    int per_mem = num_partitions / members.size();
    int remainder = num_partitions % members.size();
    for (const auto& mem : members) {
        auto& assignment = group_map[mem];
        for (int j = 0; j < per_mem; ++j) {
            if (idx < num_partitions) {
                assignment.insert(parts[idx++]);
            }
        }
        if (remainder > 0) {
            assignment.insert(parts[idx++]);
            remainder--;
        }
    }
}

std::vector<int> Topic::get_assigned_partitions(const std::string& group_id, const std::string& member_id) const {
    std::lock_guard<std::mutex> lock(mutex);
    const auto& group_map = group_assignments.at(group_id);
    const auto& assignment = group_map.at(member_id);
    return std::vector<int>(assignment.begin(), assignment.end());
}

void Topic::leave_group(const std::string& group_id, const std::string& member_id) {
    std::lock_guard<std::mutex> lock(mutex);
    auto& group_map = group_assignments[group_id];
    group_map.erase(member_id);
    if (group_map.empty()) {
        group_assignments.erase(group_id);
        return;
    }
    std::vector<std::string> survivors;
    for (const auto& [m, _] : group_map) survivors.push_back(m);
    group_map.clear();
    for (const auto& mem : survivors) {
        join_group(group_id, mem);  // Rebalance
    }
}