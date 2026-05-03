#include "server.h"
#include <thread>

void Server::start(int port) {
    unsigned int n = std::thread::hardware_concurrency();
    if (n == 0) n = 1;

    loops_.reserve(n);
    threads_.reserve(n);

    for (unsigned int i = 0; i < n; ++i) {
        auto loop = std::make_unique<EventLoop>(port);

        if (on_connect_)    loop->on_connect(on_connect_);
        if (on_data_)       loop->on_data(on_data_);
        if (on_disconnect_) loop->on_disconnect(on_disconnect_);

        EventLoop* raw = loop.get();
        loops_.push_back(std::move(loop));
        threads_.emplace_back([raw]() { raw->run(); });
    }
}

void Server::stop() {
    for (auto& loop : loops_)
        loop->stop();
    for (auto& t : threads_)
        if (t.joinable()) t.join();
}

void Server::send(Connection& conn, const uint8_t* data, size_t len) {
    for (auto& loop : loops_)
        loop->send(&conn, data, len);
}
