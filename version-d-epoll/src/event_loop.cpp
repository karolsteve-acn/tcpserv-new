#include "event_loop.h"
#include <arpa/inet.h>
#include <cassert>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/timerfd.h>
#include <unistd.h>
#include <stdexcept>
#include <system_error>

static int64_t now_ms() {
    timespec ts{};
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000LL + ts.tv_nsec / 1'000'000LL;
}

int create_server_socket(int port) {
    int fd = ::socket(AF_INET,
                      SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC,
                      0);
    if (fd < 0)
        throw std::system_error(errno, std::generic_category(), "socket()");

    int yes = 1;
    if (::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) != 0)
        throw std::system_error(errno, std::generic_category(), "setsockopt SO_REUSEADDR");
    if (::setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &yes, sizeof(yes)) != 0)
        throw std::system_error(errno, std::generic_category(), "setsockopt SO_REUSEPORT");

    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port        = htons(static_cast<uint16_t>(port));

    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0)
        throw std::system_error(errno, std::generic_category(), "bind()");

    if (::listen(fd, 65535) != 0)
        throw std::system_error(errno, std::generic_category(), "listen()");

    return fd;
}

EventLoop::EventLoop(int port) : port_(port) {
    server_fd_ = create_server_socket(port);
    if (::pipe(wake_pipe_) != 0)
        throw std::system_error(errno, std::generic_category(), "pipe()");
}

EventLoop::~EventLoop() {
    if (server_fd_ >= 0)     ::close(server_fd_);
    if (timer_fd_  >= 0)     ::close(timer_fd_);
    if (epoll_fd_  >= 0)     ::close(epoll_fd_);
    if (wake_pipe_[0] >= 0)  ::close(wake_pipe_[0]);
    if (wake_pipe_[1] >= 0)  ::close(wake_pipe_[1]);
}

void EventLoop::epoll_add(int fd, uint32_t events, void* ptr) {
    epoll_event ev{};
    ev.events   = events;
    ev.data.ptr = ptr;
    if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &ev) != 0) {
        ::close(fd);
        throw std::system_error(errno, std::generic_category(), "epoll_ctl ADD fatal");
    }
}

void EventLoop::epoll_mod(int fd, uint32_t events, void* ptr) {
    epoll_event ev{};
    ev.events   = events;
    ev.data.ptr = ptr;
    if (::epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, fd, &ev) != 0) {
        std::fprintf(stderr, "[EventLoop] epoll_ctl MOD fd=%d: %s\n",
                     fd, std::strerror(errno));
    }
}

void EventLoop::epoll_del(int fd) {
    if (::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr) != 0) {
        std::fprintf(stderr, "[EventLoop] epoll_ctl DEL fd=%d: %s\n",
                     fd, std::strerror(errno));
    }
}

void EventLoop::run() {
    epoll_fd_  = ::epoll_create1(EPOLL_CLOEXEC);
    if (epoll_fd_ < 0)
        throw std::system_error(errno, std::generic_category(), "epoll_create1");

    // server socket — edge-triggered read
    epoll_add(server_fd_, EPOLLIN | EPOLLET,
              reinterpret_cast<void*>(static_cast<intptr_t>(server_fd_)));

    // wake pipe read-end — for stop()
    epoll_add(wake_pipe_[0], EPOLLIN,
              reinterpret_cast<void*>(static_cast<intptr_t>(wake_pipe_[0])));

    // timerfd — fires every 1s for check_timeouts()
    timer_fd_ = ::timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
    if (timer_fd_ < 0)
        throw std::system_error(errno, std::generic_category(), "timerfd_create");

    itimerspec ts{};
    ts.it_interval.tv_sec  = 1;
    ts.it_interval.tv_nsec = 0;
    ts.it_value.tv_sec     = 1;
    ts.it_value.tv_nsec    = 0;
    int r = ::timerfd_settime(timer_fd_, 0, &ts, nullptr);
    assert(r == 0 && "timerfd_settime failed");

    epoll_add(timer_fd_, EPOLLIN,
              reinterpret_cast<void*>(static_cast<intptr_t>(timer_fd_)));

    static constexpr int kMaxEvents = 1024;
    epoll_event events[kMaxEvents];

    while (!quit_.load(std::memory_order_relaxed)) {
        int n = ::epoll_wait(epoll_fd_, events, kMaxEvents, -1);
        if (n < 0) {
            if (errno == EINTR) continue;
            std::fprintf(stderr, "[EventLoop] epoll_wait: %s\n", std::strerror(errno));
            break;
        }

        for (int i = 0; i < n; ++i) {
            auto* ev = &events[i];
            auto  fd = static_cast<int>(
                reinterpret_cast<intptr_t>(ev->data.ptr));

            if (fd == server_fd_) {
                handle_accept();
            } else if (fd == wake_pipe_[0]) {
                goto done;
            } else if (timer_fd_ >= 0 && fd == timer_fd_) {
                uint64_t exp = 0;
                (void)::read(timer_fd_, &exp, sizeof(exp));
                check_timeouts();
            } else {
                auto it = connections_.find(fd);
                if (it != connections_.end())
                    handle_event(it->second.get(), ev->events);
            }
        }
    }
    done:;
}
void EventLoop::stop() {
    quit_.store(true, std::memory_order_relaxed);
    uint8_t byte = 1;
    (void)::write(wake_pipe_[1], &byte, 1);
}
void EventLoop::send(Connection* conn, const uint8_t* data, size_t len) {
    if (connections_.find(conn->fd) == connections_.end()) return;
    if (conn->state != ConnState::CONNECTED) return;
    if (conn->shutdown_started) return;

    if (conn->has_pending_write()) {
        conn->append_write(data, len);
        return;
    }

    ssize_t sent = ::send(conn->fd, data, len, MSG_NOSIGNAL | MSG_DONTWAIT);
    if (sent < 0) {
        if (errno != EAGAIN && errno != EWOULDBLOCK) {
            handle_close(conn);
            return;
        }
        sent = 0;
    }

    size_t remaining = len - static_cast<size_t>(sent);
    if (remaining > 0) {
        conn->append_write(data + sent, remaining);
        epoll_mod(conn->fd,
                  EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET,
                  reinterpret_cast<void*>(static_cast<intptr_t>(conn->fd)));
    }

    conn->last_activity_ms = now_ms();
}

void EventLoop::handle_accept() {
    for (;;) {
        sockaddr_in addr{};
        socklen_t addrlen = sizeof(addr);
        int client_fd = ::accept4(server_fd_,
                                  reinterpret_cast<sockaddr*>(&addr),
                                  &addrlen,
                                  SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (client_fd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                break;
            std::fprintf(stderr, "[EventLoop] accept4: %s\n", std::strerror(errno));
            break;
        }

        int yes = 1;
        ::setsockopt(client_fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));

        timespec ts{};
        clock_gettime(CLOCK_MONOTONIC, &ts);
        int64_t now = ts.tv_sec * 1000LL + ts.tv_nsec / 1'000'000LL;

        auto conn = std::make_unique<Connection>();
        conn->fd               = client_fd;
        conn->state            = ConnState::CONNECTED;
        conn->last_activity_ms = now;

        Connection* raw = conn.get();
        connections_.emplace(client_fd, std::move(conn));

        try {
            epoll_add(client_fd, EPOLLIN | EPOLLRDHUP | EPOLLET,
                      reinterpret_cast<void*>(static_cast<intptr_t>(client_fd)));
        } catch (...) {
            connections_.erase(client_fd);
            throw;
        }

        if (on_connect_) on_connect_(*raw);
    }
}
void EventLoop::handle_event(Connection* conn, uint32_t revents) {
    // CRITICAL: check disconnect flags BEFORE EPOLLIN
    if (revents & (EPOLLRDHUP | EPOLLHUP)) {
        handle_close(conn);
        return;
    }
    if (revents & EPOLLERR) {
        handle_error(conn);
        return;
    }
    if (revents & EPOLLIN)  handle_read(conn);
    if (revents & EPOLLOUT) handle_write(conn);
}
void EventLoop::handle_read(Connection* conn) {
    static constexpr size_t kBufSize = 65536;
    uint8_t buf[kBufSize];

    for (;;) {
        ssize_t n = ::recv(conn->fd, buf, kBufSize, MSG_DONTWAIT);
        if (n > 0) {
            conn->last_activity_ms = now_ms();
            if (on_data_) on_data_(*conn, buf, static_cast<size_t>(n));
        } else if (n == 0) {
            handle_close(conn);
            return;
        } else {
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                break;
            handle_close(conn);
            return;
        }
    }
}
void EventLoop::handle_write(Connection* conn) {
    static constexpr size_t kBackpressureLimit = 1 * 1024 * 1024;

    if (conn->write_buffer.size() > kBackpressureLimit) {
        std::fprintf(stderr,
                     "[EventLoop] write buffer overflow fd=%d — closing\n",
                     conn->fd);
        handle_close(conn);
        return;
    }

    while (conn->has_pending_write()) {
        const uint8_t* ptr  = conn->write_buffer.data() + conn->write_offset;
        size_t          avail = conn->write_buffer.size() - conn->write_offset;

        ssize_t n = ::send(conn->fd, ptr, avail, MSG_NOSIGNAL | MSG_DONTWAIT);
        if (n > 0) {
            conn->consume_write(static_cast<size_t>(n));
            conn->last_activity_ms = now_ms();
        } else if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                break;
            handle_close(conn);
            return;
        } else {
            break;
        }
    }

    if (!conn->has_pending_write()) {
        epoll_mod(conn->fd,
                  EPOLLIN | EPOLLRDHUP | EPOLLET,
                  reinterpret_cast<void*>(static_cast<intptr_t>(conn->fd)));
    }
}
void EventLoop::handle_close(Connection* conn) {
    if (conn->state == ConnState::DISCONNECTING ||
        conn->state == ConnState::DISCONNECTED)
        return;
    begin_close_sequence(conn);
}
void EventLoop::handle_error(Connection* conn) {
    int err = 0;
    socklen_t len = sizeof(err);
    ::getsockopt(conn->fd, SOL_SOCKET, SO_ERROR, &err, &len);
    if (err != 0)
        std::fprintf(stderr, "[EventLoop] socket error fd=%d: %s\n",
                     conn->fd, std::strerror(err));
    handle_close(conn);
}
void EventLoop::check_timeouts() {
    int64_t now = now_ms();

    std::vector<int> to_begin_close;
    std::vector<int> to_force_close;

    for (auto& [fd, conn] : connections_) {
        if (conn->shutdown_started) {
            if (now - conn->shutdown_time_ms > shutdown_timeout_ms_)
                to_force_close.push_back(fd);
        } else {
            if (now - conn->last_activity_ms > inactivity_timeout_ms_)
                to_begin_close.push_back(fd);
        }
    }

    for (int fd : to_begin_close) {
        auto it = connections_.find(fd);
        if (it != connections_.end())
            begin_close_sequence(it->second.get());
    }

    for (int fd : to_force_close) {
        auto it = connections_.find(fd);
        if (it != connections_.end())
            force_close(it->second.get());
    }
}
void EventLoop::begin_close_sequence(Connection* conn) {
    epoll_del(conn->fd);
    conn->state = ConnState::DISCONNECTING;
    if (on_disconnect_) on_disconnect_(*conn);
    ::shutdown(conn->fd, SHUT_WR);
    conn->shutdown_started  = true;
    conn->shutdown_time_ms  = now_ms();
}
void EventLoop::force_close(Connection* conn) {
    ::close(conn->fd);
    connections_.erase(conn->fd);
}
