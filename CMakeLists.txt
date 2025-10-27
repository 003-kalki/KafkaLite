cmake_minimum_required(VERSION 3.10)
project(ZephyrStream)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Manual SQLite (static lib from amalgamation)
add_library(sqlite3 STATIC third_party/sqlite/sqlite3.c)
target_include_directories(sqlite3 PUBLIC third_party/sqlite)

# Create executable with all source files
add_executable(ZephyrStream
    src/main.cpp
    src/broker.cpp
    src/consumer.cpp
    src/producer.cpp
    src/message.cpp
    src/partition.cpp
    src/topic.cpp
)

# Include directories
target_include_directories(ZephyrStream PRIVATE include third_party/sqlite)

# Link SQLite
target_link_libraries(ZephyrStream PRIVATE sqlite3)

# Compiler flags (for MinGW)
if(MINGW)
    target_compile_options(ZephyrStream PRIVATE -Wall -Wextra -g)
endif()
if(MSVC)
    target_compile_options(ZephyrStream PRIVATE /W4 /Zi)
endif()

include(FetchContent)
FetchContent_Declare(
    googletest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG v1.14.0
)
FetchContent_MakeAvailable(googletest)

# Test executable
enable_testing()
add_executable(ZephyrStreamTests tests/test_main.cpp src/message.cpp src/partition.cpp src/topic.cpp src/consumer.cpp)
target_include_directories(ZephyrStreamTests PRIVATE include third_party/sqlite)
target_link_libraries(ZephyrStreamTests PRIVATE gtest gtest_main sqlite3)
add_test(NAME ZephyrStreamTests COMMAND ZephyrStreamTests)