#pragma once
#include <atomic>
#include <functional>
#include <memory>
#include <netinet/in.h>
#include <unordered_map>
#include "connection.h"

class EventLoop {
public:
    using ConnectCb    = std::function<void(Connection&)>;
    using DataCb       = std::function<void(Connection&, const uint8_t*, size_t)>;
    using DisconnectCb = std::function<void(Connection&)>;

    explicit EventLoop(int port);
    ~EventLoop();

    void on_connect(ConnectCb cb)       { on_connect_ = std::move(cb); }
    void on_data(DataCb cb)             { on_data_ = std::move(cb); }
    void on_disconnect(DisconnectCb cb) { on_disconnect_ = std::move(cb); }

    void run();
    void stop();

    void send(Connection* conn, const uint8_t* data, size_t len);

    int server_port() const {
        if (server_fd_ < 0) return 0;
        sockaddr_in addr{};
        socklen_t len = sizeof(addr);
        ::getsockname(server_fd_, reinterpret_cast<sockaddr*>(&addr), &len);
        return ntohs(addr.sin_port);
    }

    void set_inactivity_timeout_ms(int64_t ms) { inactivity_timeout_ms_ = ms; }
    void set_shutdown_timeout_ms(int64_t ms)   { shutdown_timeout_ms_ = ms; }

private:
    int port_;
    int epoll_fd_{-1};
    int server_fd_{-1};
    int timer_fd_{-1};
    int wake_pipe_[2]{-1, -1};
    std::atomic<bool> quit_{false};

    int64_t inactivity_timeout_ms_{30'000};
    int64_t shutdown_timeout_ms_{5'000};

    std::unordered_map<int, std::unique_ptr<Connection>> connections_;

    ConnectCb    on_connect_;
    DataCb       on_data_;
    DisconnectCb on_disconnect_;

    void epoll_add(int fd, uint32_t events, void* ptr);
    void epoll_mod(int fd, uint32_t events, void* ptr);
    void epoll_del(int fd);

    void handle_accept();
    void handle_event(Connection* conn, uint32_t revents);
    void handle_read(Connection* conn);
    void handle_write(Connection* conn);
    void handle_close(Connection* conn);
    void handle_error(Connection* conn);
    void check_timeouts();
    void begin_close_sequence(Connection* conn);
    void force_close(Connection* conn);
};

int create_server_socket(int port);
