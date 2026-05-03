#pragma once
#include <cstdint>
#include <cstddef>
#include <vector>

enum class ConnState { CONNECTING, CONNECTED, DISCONNECTING, DISCONNECTED };

class EventLoop;

struct Connection {
    int      fd{-1};
    ConnState state{ConnState::CONNECTING};
    int64_t  last_activity_ms{0};
    std::vector<uint8_t> write_buffer;
    size_t   write_offset{0};
    bool     shutdown_started{false};
    int64_t  shutdown_time_ms{0};
    EventLoop* owner_loop{nullptr};

    bool has_pending_write() const;
    void append_write(const uint8_t* data, size_t len);
    void consume_write(size_t n);
};
