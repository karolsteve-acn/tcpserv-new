#pragma once
#include <functional>
#include <memory>
#include <thread>
#include <vector>
#include "connection.h"
#include "event_loop.h"

class Server {
public:
    using ConnectCb    = std::function<void(Connection&)>;
    using DataCb       = std::function<void(Connection&, const uint8_t*, size_t)>;
    using DisconnectCb = std::function<void(Connection&)>;

    void on_connect(ConnectCb cb)          { on_connect_ = std::move(cb); }
    void on_data(DataCb cb)                { on_data_ = std::move(cb); }
    void on_disconnect(DisconnectCb cb)    { on_disconnect_ = std::move(cb); }

    void start(int port);
    void stop();
    void send(Connection& conn, const uint8_t* data, size_t len);

    int port() const {
        if (loops_.empty()) return 0;
        return loops_[0]->server_port();
    }

private:
    std::vector<std::unique_ptr<EventLoop>> loops_;
    std::vector<std::thread> threads_;
    ConnectCb    on_connect_;
    DataCb       on_data_;
    DisconnectCb on_disconnect_;
};
