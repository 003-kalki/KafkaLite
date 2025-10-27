#ifndef BROKER_H
#define BROKER_H

#include "topic.h"
#include "producer.h"
#include "consumer.h"
#include <string>
#include <unordered_map>
#include <memory>

class Broker {
private:
    std::unordered_map<std::string, std::unique_ptr<Topic>> topics;

public:
    Broker();
    bool create_topic(const std::string& name, int num_partitions = 3);
    std::shared_ptr<Topic> get_topic(const std::string& name);
    Producer create_producer();
    Consumer create_consumer();  // Declaration only
    std::string get_metrics() const;
};

#endif  // BROKER_H