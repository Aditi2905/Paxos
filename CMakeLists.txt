cmake_minimum_required(VERSION 3.16)

project(Paxos LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

enable_testing()

find_package(GTest REQUIRED)

# Header-only Paxos interface
add_library(paxos INTERFACE)
target_include_directories(paxos
    INTERFACE
        ${PROJECT_SOURCE_DIR}/include
)

# Collect all test files
file(GLOB_RECURSE TEST_SOURCES
    CONFIGURE_DEPENDS
    tests/*.cpp
)

add_executable(PaxosTests ${TEST_SOURCES})

target_link_libraries(PaxosTests
    PRIVATE
        paxos
        GTest::GTest
        GTest::Main
)

include(GoogleTest)
gtest_discover_tests(PaxosTests)