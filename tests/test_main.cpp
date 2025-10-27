#include <gtest/gtest.h>
#include "message.h"
#include "partition.h"
#include "topic.h"
#include "consumer.h"
#include <memory>  // Added: For std::make_shared

TEST(MessageTest, SerializeDeserialize) {
    Message msg("key1", "val1");
    auto ser = msg.serialize();
    auto des = Message::deserialize(ser);
    EXPECT_EQ(des.key, "key1");
    EXPECT_EQ(des.value, "val1");
}

TEST(PartitionTest, AppendReadPersist) {
    Partition p("logs/test.db");
    Message msg("k", "v");
    p.append(msg);
    EXPECT_EQ(p.read(0).value, "v");
    // Restart: New Partition loads from DB
    Partition p2("logs/test.db");
    EXPECT_EQ(p2.read(0).value, "v");
}

TEST(TopicTest, ProduceConsume) {
    Topic t("test", 1);
    Message msg("k", "v");
    t.produce(msg);
    int offset = 0;
    Message read = t.consume(0, offset);
    EXPECT_EQ(read.value, "v");
}

TEST(ConsumerGroupTest, RebalanceSplit) {
    Topic t("test", 2);
    std::string mock_member_id = "mock-consumer";  // Simplified for test (hash in real)
    t.join_group("group", mock_member_id);  // Initial join
    auto pids1 = t.get_assigned_partitions("group", mock_member_id);
    EXPECT_EQ(pids1.size(), 2);  // Initial: All partitions

    // Simulate second member: Re-join triggers rebalance
    std::string mock_member2_id = "mock-consumer2";
    t.join_group("group", mock_member2_id);
    auto pids2 = t.get_assigned_partitions("group", mock_member2_id);
    EXPECT_EQ(pids2.size(), 1);  // After rebalance: ~1 each for 2 members/2 PIDs
}

// Add more: Topic routing, consumer poll, etc. (10+ tests)

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}