# ZephyrStream: Simplified Kafka-Like Message Queue
A C++ distributed queue with partitioning, persistence, and basic AI tagging.

## Setup
- Install vcpkg and deps: `.\vcpkg\vcpkg install boost-asio:x64-windows armadillo:x64-windows mlpack:x64-windows`
- Build: `cd build && cmake .. -G "Visual Studio 17 2022" -A x64 && cmake --build . --config Release`
- Run: `.\Release\my_kafka.exe`

## Features
- Topics with hashed partitions.
- Thread-safe producers/consumers.
- Disk persistence in logs/.
- KNN sentiment tagging (mlpack).