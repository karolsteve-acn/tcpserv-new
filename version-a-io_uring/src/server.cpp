#include "server.h"
#include <thread>

void Server::on_connect(ConnectCb cb)       { connect_cb_    = std::move(cb); }
void Server::on_data(DataCb cb)             { data_cb_       = std::move(cb); }
void Server::on_disconnect(DisconnectCb cb) { disconnect_cb_ = std::move(cb); }

void Server::start(int port) {
    port_ = port;
    unsigned n = std::thread::hardware_concurrency();
    if (n == 0) n = 1;

    for (unsigned i = 0; i < n; ++i) {
        auto loop = std::make_unique<EventLoop>();

        if (connect_cb_)    loop->set_on_connect(connect_cb_);
        if (data_cb_)       loop->set_on_data(data_cb_);
        if (disconnect_cb_) loop->set_on_disconnect(disconnect_cb_);

        EventLoop* raw = loop.get();
        loops_.push_back(std::move(loop));

        threads_.emplace_back([raw, port]() {
            raw->run(port);
        });
    }
}

void Server::stop() {
    for (auto& loop : loops_) loop->stop();
    for (auto& t : threads_)  if (t.joinable()) t.join();
    loops_.clear();
    threads_.clear();
}

void Server::send(Connection& conn, const uint8_t* data, size_t len) {
    if (conn.owner_loop)
        conn.owner_loop->send(conn, data, len);
}

int Server::port() const { return port_; }
