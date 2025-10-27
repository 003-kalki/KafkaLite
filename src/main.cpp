#include "broker.h"
#include "message.h"
#include <iostream>
#include <thread>
#include <chrono>
#include <iomanip>  // For fixed precision in throughput

int main() {
    try {
        Broker broker;
        auto topic = std::make_shared<Topic>("test-topic", 2);  // Direct for demo

        Producer prod = broker.create_producer();
        prod.register_topic("test-topic", topic);

        // Produce some messages
        for (int i = 0; i < 5; ++i) {
            Message msg("key" + std::to_string(i), "value" + std::to_string(i));
            prod.send("test-topic", msg);
            std::cout << "Produced: " << msg.value << std::endl;
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }

        // Multi-threaded consumer group demo
        Consumer cons("perf-group");
        cons.register_topic("test-topic", topic);
        cons.join_group("test-topic");  // Assign partitions

        auto start = std::chrono::high_resolution_clock::now();
        auto msgs = cons.poll_group("test-topic", 10);  // Threaded poll
        auto end = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end - start);

        std::cout << "Consumed " << msgs.size() << " messages in " << duration.count() << "ms via group (throughput: " 
                  << std::fixed << std::setprecision(2) << (msgs.size() * 1000.0 / duration.count()) << " msgs/sec)" << std::endl;
        for (const auto& m : msgs) {
            std::cout << "  Offset " << m.offset << ": " << m.value << std::endl;
        }

        // Second consumer: Demonstrates rebalancing
        Consumer cons2("perf-group");
        cons2.register_topic("test-topic", topic);
        cons2.join_group("test-topic");  // Triggers rebalance (splits with cons)

        auto start2 = std::chrono::high_resolution_clock::now();
        auto msgs2 = cons2.poll_group("test-topic", 10);  // Gets its share
        auto end2 = std::chrono::high_resolution_clock::now();
        auto duration2 = std::chrono::duration_cast<std::chrono::milliseconds>(end2 - start2);

        std::cout << "Cons2 consumed " << msgs2.size() << " messages in " << duration2.count() << "ms (throughput: " 
                  << std::fixed << std::setprecision(2) << (msgs2.size() * 1000.0 / duration2.count()) << " msgs/sec)" << std::endl;
        for (const auto& m : msgs2) {
            std::cout << "  Offset " << m.offset << ": " << m.value << std::endl;
        }

    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << std::endl;
        return 1;
    }

    return 0;
}