cmake_minimum_required(VERSION 3.20)
project(tcpserver-d CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_compile_options(-O3 -march=native -Wall -Wextra -Wpedantic)

# ── Static library ──────────────────────────────────────────────────────────
add_library(tcpserver_lib STATIC
    src/connection.cpp
    src/event_loop.cpp
    src/server.cpp
)
target_include_directories(tcpserver_lib PUBLIC src)

# ── Main executable ─────────────────────────────────────────────────────────
add_executable(tcpserver src/main.cpp)
target_link_libraries(tcpserver PRIVATE tcpserver_lib)

# ── Tests (Google Test via FetchContent) ────────────────────────────────────
include(FetchContent)
FetchContent_Declare(
    googletest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG        v1.14.0
)
set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

enable_testing()

add_executable(tcpserver_tests
    tests/test_connection.cpp
    tests/test_integration.cpp
)
target_link_libraries(tcpserver_tests PRIVATE
    tcpserver_lib
    GTest::gtest_main
)
target_include_directories(tcpserver_tests PRIVATE src)

include(GoogleTest)
gtest_discover_tests(tcpserver_tests)
