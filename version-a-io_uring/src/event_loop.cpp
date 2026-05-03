#include "event_loop.h"

#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <fcntl.h>
#include <unistd.h>
#include <stdexcept>
#include <cstring>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <vector>

int64_t now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(
        steady_clock::now().time_since_epoch()).count();
}

int create_server_socket(int port) {
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0)
        throw std::runtime_error(std::string("socket() failed: ") + strerror(errno));

    int opt = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) != 0) {
        close(fd);
        throw std::runtime_error(std::string("SO_REUSEADDR failed: ") + strerror(errno));
    }
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt)) != 0) {
        close(fd);
        throw std::runtime_error(std::string("SO_REUSEPORT failed: ") + strerror(errno));
    }

    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port        = htons((uint16_t)port);

    if (bind(fd, (sockaddr*)&addr, sizeof(addr)) != 0) {
        close(fd);
        throw std::runtime_error(std::string("bind() failed on port ") +
                                 std::to_string(port) + ": " + strerror(errno));
    }

    if (listen(fd, 65535) != 0) {
        close(fd);
        throw std::runtime_error(std::string("listen() failed: ") + strerror(errno));
    }

    return fd;
}

void EventLoop::run(int port) {
    server_fd_ = create_server_socket(port);
    ring_.setup(4096);

    ring_.prep_multishot_accept(server_fd_, &client_addr_, &client_addrlen_,
        encode_user_data(OpType::ACCEPT, server_fd_));

    ring_.prep_timeout(1'000'000'000ULL,
        encode_user_data(OpType::TIMEOUT, 0));

    ring_.submit();

    io_uring_cqe* cqes[256];

    while (!quit_.load(std::memory_order_relaxed)) {
        ring_.submit_and_wait(1, 100);
        int count = ring_.peek_completions(cqes, 256);
        for (int i = 0; i < count; ++i) {
            handle_cqe(cqes[i]);
        }
        ring_.advance_cq((unsigned)count);
    }

    for (auto& [fd, conn] : connections_) {
        conn->state = ConnState::DISCONNECTED;
        ::close(fd);
    }
    connections_.clear();
    recv_buffers_.clear();
    ::close(server_fd_);
    server_fd_ = -1;
}

void EventLoop::stop() {
    quit_.store(true, std::memory_order_relaxed);
}

void EventLoop::send(Connection& conn, const uint8_t* data, size_t len) {
    if (connections_.find(conn.fd) == connections_.end()) return;
    conn.append_write(data, len);
    if (conn.write_buffer.size() - conn.write_offset > 1024 * 1024) {
        begin_close(&conn);
        return;
    }
    ring_.prep_send(conn.fd,
        conn.write_buffer.data() + conn.write_offset,
        conn.write_buffer.size() - conn.write_offset,
        encode_user_data(OpType::SEND, conn.fd));
    ring_.submit();
}

void EventLoop::handle_cqe(io_uring_cqe* cqe) {
    OpType  op = decode_op(cqe->user_data);
    int32_t fd = decode_fd(cqe->user_data);

    switch (op) {

    case OpType::ACCEPT: {
        if (cqe->res < 0) {
            if (cqe->res != -EAGAIN && cqe->res != -EINTR) {
                std::fprintf(stderr, "ACCEPT error: %s\n", strerror(-cqe->res));
            }
            if (!(cqe->flags & IORING_CQE_F_MORE)) {
                ring_.prep_multishot_accept(server_fd_, &client_addr_,
                    &client_addrlen_,
                    encode_user_data(OpType::ACCEPT, server_fd_));
                ring_.submit();
            }
            break;
        }
        int new_fd = cqe->res;

        int flag = 1;
        setsockopt(new_fd, IPPROTO_TCP, TCP_NODELAY, &flag, sizeof(flag));

        auto conn          = std::make_unique<Connection>();
        conn->fd           = new_fd;
        conn->state        = ConnState::CONNECTED;
        conn->last_activity_ms = now_ms();
        conn->owner_loop   = this;

        connections_[new_fd] = std::move(conn);

        if (on_connect_) on_connect_(*connections_[new_fd]);

        recv_buffers_[new_fd].resize(65536);
        ring_.prep_recv(new_fd,
            recv_buffers_[new_fd].data(), 65536,
            encode_user_data(OpType::RECV, new_fd));
        ring_.submit();
        break;
    }

    case OpType::RECV: {
        auto it = connections_.find(fd);
        if (it == connections_.end()) break;
        Connection* conn = it->second.get();

        if (cqe->res > 0) {
            conn->last_activity_ms = now_ms();
            if (on_data_) {
                on_data_(*conn, recv_buffers_[fd].data(), (size_t)cqe->res);
            }
            ring_.prep_recv(fd, recv_buffers_[fd].data(), 65536,
                encode_user_data(OpType::RECV, fd));
            ring_.submit();
        } else {
            begin_close(conn);
        }
        break;
    }

    case OpType::SEND: {
        auto it = connections_.find(fd);
        if (it == connections_.end()) break;
        Connection* conn = it->second.get();

        if (cqe->res < 0) {
            begin_close(conn);
            break;
        }

        conn->consume_write((size_t)cqe->res);

        if (conn->has_pending_write()) {
            ring_.prep_send(fd,
                conn->write_buffer.data() + conn->write_offset,
                conn->write_buffer.size() - conn->write_offset,
                encode_user_data(OpType::SEND, fd));
            ring_.submit();
        }
        break;
    }

    case OpType::CLOSE: {
        auto it = connections_.find(fd);
        if (it != connections_.end()) {
            it->second->state = ConnState::DISCONNECTED;
            connections_.erase(it);
        }
        recv_buffers_.erase(fd);
        break;
    }

    case OpType::TIMEOUT: {
        if (cqe->res != 0 && cqe->res != -ETIME) {
            std::fprintf(stderr, "TIMEOUT CQE unexpected result: %s\n",
                         strerror(-cqe->res));
        }
        check_timeouts();
        ring_.prep_timeout(1'000'000'000ULL,
            encode_user_data(OpType::TIMEOUT, 0));
        ring_.submit();
        break;
    }
    }
}

void EventLoop::begin_close(Connection* conn) {
    if (conn->shutdown_started) return;

    conn->state            = ConnState::DISCONNECTING;
    conn->shutdown_started = true;
    conn->shutdown_time_ms = now_ms();

    if (on_disconnect_) on_disconnect_(*conn);

    ring_.prep_close(conn->fd, encode_user_data(OpType::CLOSE, conn->fd));
    ring_.submit();
}

void EventLoop::check_timeouts() {
    int64_t now = now_ms();

    std::vector<int> to_force_close;

    for (auto& [cfd, conn] : connections_) {
        if (!conn->shutdown_started) {
            if (now - conn->last_activity_ms > inactivity_timeout_ms_) {
                begin_close(conn.get());
            }
        } else {
            if (now - conn->shutdown_time_ms > 5000) {
                to_force_close.push_back(cfd);
            }
        }
    }

    for (int cfd : to_force_close) {
        connections_.erase(cfd);
        recv_buffers_.erase(cfd);
    }
}
