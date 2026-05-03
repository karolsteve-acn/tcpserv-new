cmake_minimum_required(VERSION 3.20)
project(tcpserver-a CXX)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_compile_options(-O3 -march=native -Wall -Wextra -Wpedantic)

# ── Kernel version check ──────────────────────────────────────────────────────
execute_process(
    COMMAND uname -r
    OUTPUT_VARIABLE KERNEL_VERSION
    OUTPUT_STRIP_TRAILING_WHITESPACE
)
string(REGEX MATCH "^([0-9]+)\\.([0-9]+)" _kv_match "${KERNEL_VERSION}")
if(_kv_match)
    set(KERNEL_MAJOR ${CMAKE_MATCH_1})
    set(KERNEL_MINOR ${CMAKE_MATCH_2})
    if(KERNEL_MAJOR LESS 5 OR (KERNEL_MAJOR EQUAL 5 AND KERNEL_MINOR LESS 19))
        message(WARNING
            "Kernel ${KERNEL_VERSION} detected. "
            "IORING_OP_MULTISHOT_ACCEPT requires kernel >= 5.19. "
            "Build will succeed but multishot accept will not work at runtime."
        )
    else()
        message(STATUS "Kernel ${KERNEL_VERSION} OK (>= 5.19)")
    endif()
else()
    message(WARNING "Could not determine kernel version.")
endif()

# ── Static library: core logic ────────────────────────────────────────────────
add_library(tcpserver_a_lib STATIC
    src/io_uring.cpp
    src/connection.cpp
    src/event_loop.cpp
    src/server.cpp
)
target_include_directories(tcpserver_a_lib PUBLIC src)

# ── Main executable ───────────────────────────────────────────────────────────
add_executable(tcpserver_a src/main.cpp)
target_link_libraries(tcpserver_a PRIVATE tcpserver_a_lib)

# ── Google Test via FetchContent ──────────────────────────────────────────────
include(FetchContent)
FetchContent_Declare(
    googletest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG        v1.14.0
)
set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

enable_testing()

add_executable(tcpserver_a_tests
    tests/test_io_uring.cpp
    tests/test_connection.cpp
    tests/test_integration.cpp
)
target_link_libraries(tcpserver_a_tests PRIVATE
    tcpserver_a_lib
    GTest::gtest_main
    GTest::gmock_main
)
include(GoogleTest)
gtest_discover_tests(tcpserver_a_tests)
