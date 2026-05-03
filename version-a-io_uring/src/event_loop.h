#pragma once
#include "io_uring.h"
#include "connection.h"
#include <atomic>
#include <functional>
#include <unordered_map>
#include <memory>
#include <vector>
#include <netinet/in.h>

class EventLoop {
public:
    using ConnectCb    = std::function<void(Connection&)>;
    using DataCb       = std::function<void(Connection&, const uint8_t*, size_t)>;
    using DisconnectCb = std::function<void(Connection&)>;

    void set_on_connect(ConnectCb cb)       { on_connect_    = std::move(cb); }
    void set_on_data(DataCb cb)             { on_data_       = std::move(cb); }
    void set_on_disconnect(DisconnectCb cb) { on_disconnect_ = std::move(cb); }
    void set_inactivity_timeout_ms(int64_t ms) { inactivity_timeout_ms_ = ms; }

    void run(int port);
    void stop();
    void send(Connection& conn, const uint8_t* data, size_t len);

private:
    void handle_cqe(io_uring_cqe* cqe);
    void begin_close(Connection* conn);
    void check_timeouts();

    int server_fd_{-1};
    IoUring ring_;
    std::atomic<bool> quit_{false};

    sockaddr_in client_addr_{};
    socklen_t   client_addrlen_{sizeof(sockaddr_in)};
    int64_t     inactivity_timeout_ms_{30000};

    std::unordered_map<int, std::unique_ptr<Connection>> connections_;
    std::unordered_map<int, std::vector<uint8_t>>        recv_buffers_;

    ConnectCb    on_connect_;
    DataCb       on_data_;
    DisconnectCb on_disconnect_;
};

int     create_server_socket(int port);
int64_t now_ms();
