#pragma once
#include "event_loop.h"
#include <thread>
#include <vector>
#include <memory>

class Server {
public:
    using ConnectCb    = std::function<void(Connection&)>;
    using DataCb       = std::function<void(Connection&, const uint8_t*, size_t)>;
    using DisconnectCb = std::function<void(Connection&)>;

    void on_connect(ConnectCb cb);
    void on_data(DataCb cb);
    void on_disconnect(DisconnectCb cb);
    void send(Connection& conn, const uint8_t* data, size_t len);
    void start(int port);
    void stop();
    int port() const;

private:
    int port_{0};
    ConnectCb    connect_cb_;
    DataCb       data_cb_;
    DisconnectCb disconnect_cb_;
    std::vector<std::unique_ptr<EventLoop>> loops_;
    std::vector<std::thread> threads_;
};
