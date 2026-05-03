#include <gtest/gtest.h>
#include "connection.h"

// ── Initial state ──────────────────────────────────────────────────────────
TEST(Connection, InitialState) {
    Connection c;
    EXPECT_EQ(c.fd, -1);
    EXPECT_EQ(c.state, ConnState::CONNECTING);
    EXPECT_EQ(c.last_activity_ms, 0);
    EXPECT_EQ(c.write_offset, 0u);
    EXPECT_FALSE(c.shutdown_started);
    EXPECT_EQ(c.shutdown_time_ms, 0);
    EXPECT_TRUE(c.write_buffer.empty());
}

// ── has_pending_write ──────────────────────────────────────────────────────
TEST(Connection, NoPendingWriteWhenEmpty) {
    Connection c;
    EXPECT_FALSE(c.has_pending_write());
}

TEST(Connection, HasPendingWriteAfterAppend) {
    Connection c;
    const uint8_t data[] = {1, 2, 3};
    c.append_write(data, 3);
    EXPECT_TRUE(c.has_pending_write());
}

// ── append_write ───────────────────────────────────────────────────────────
TEST(Connection, AppendWriteStoresBytes) {
    Connection c;
    const uint8_t data[] = {10, 20, 30, 40};
    c.append_write(data, 4);
    ASSERT_EQ(c.write_buffer.size(), 4u);
    EXPECT_EQ(c.write_buffer[0], 10);
    EXPECT_EQ(c.write_buffer[3], 40);
    EXPECT_EQ(c.write_offset, 0u);
}

TEST(Connection, AppendWriteAccumulates) {
    Connection c;
    const uint8_t a[] = {1, 2};
    const uint8_t b[] = {3, 4, 5};
    c.append_write(a, 2);
    c.append_write(b, 3);
    EXPECT_EQ(c.write_buffer.size(), 5u);
    EXPECT_EQ(c.write_buffer[4], 5);
}

// ── consume_write ──────────────────────────────────────────────────────────
TEST(Connection, ConsumeWritePartial) {
    Connection c;
    const uint8_t data[] = {1, 2, 3, 4, 5};
    c.append_write(data, 5);
    c.consume_write(3);
    EXPECT_EQ(c.write_offset, 3u);
    EXPECT_TRUE(c.has_pending_write());
}

TEST(Connection, ConsumeWriteFull_ClearsBuffer) {
    Connection c;
    const uint8_t data[] = {1, 2, 3};
    c.append_write(data, 3);
    c.consume_write(3);
    EXPECT_FALSE(c.has_pending_write());
    EXPECT_EQ(c.write_offset, 0u);
    EXPECT_TRUE(c.write_buffer.empty());
}

TEST(Connection, ConsumeWriteFullAfterPartial_ClearsBuffer) {
    Connection c;
    const uint8_t data[] = {1, 2, 3, 4};
    c.append_write(data, 4);
    c.consume_write(2);
    EXPECT_EQ(c.write_offset, 2u);
    c.consume_write(2);
    EXPECT_FALSE(c.has_pending_write());
    EXPECT_EQ(c.write_offset, 0u);
    EXPECT_TRUE(c.write_buffer.empty());
}

// ── State transitions ──────────────────────────────────────────────────────
TEST(Connection, StateTransitions) {
    Connection c;
    c.state = ConnState::CONNECTING;
    EXPECT_EQ(c.state, ConnState::CONNECTING);
    c.state = ConnState::CONNECTED;
    EXPECT_EQ(c.state, ConnState::CONNECTED);
    c.state = ConnState::DISCONNECTING;
    EXPECT_EQ(c.state, ConnState::DISCONNECTING);
    c.state = ConnState::DISCONNECTED;
    EXPECT_EQ(c.state, ConnState::DISCONNECTED);
}

#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include "event_loop.h"

// ── create_server_socket ───────────────────────────────────────────────────
TEST(ServerSocket, ReturnsFdGreaterThanZero) {
    int fd = create_server_socket(0);
    EXPECT_GT(fd, 0);
    ::close(fd);
}

TEST(ServerSocket, FdIsNonBlocking) {
    int fd = create_server_socket(0);
    ASSERT_GT(fd, 0);
    int flags = ::fcntl(fd, F_GETFL, 0);
    EXPECT_TRUE(flags & O_NONBLOCK);
    ::close(fd);
}

TEST(ServerSocket, FdIsCloexec) {
    int fd = create_server_socket(0);
    ASSERT_GT(fd, 0);
    int flags = ::fcntl(fd, F_GETFD, 0);
    EXPECT_TRUE(flags & FD_CLOEXEC);
    ::close(fd);
}

TEST(ServerSocket, SocketIsListening) {
    int fd = create_server_socket(0);
    ASSERT_GT(fd, 0);
    int val = 0;
    socklen_t len = sizeof(val);
    int r = ::getsockopt(fd, SOL_SOCKET, SO_ACCEPTCONN, &val, &len);
    EXPECT_EQ(r, 0);
    EXPECT_NE(val, 0);
    ::close(fd);
}

TEST(ServerSocket, ReusePortEnabled) {
    int fd = create_server_socket(0);
    ASSERT_GT(fd, 0);
    sockaddr_in addr{};
    socklen_t addrlen = sizeof(addr);
    ::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &addrlen);
    int port = ntohs(addr.sin_port);
    EXPECT_GT(port, 0);
    int fd2 = create_server_socket(port);
    EXPECT_GT(fd2, 0);
    ::close(fd);
    ::close(fd2);
}

#include <sys/epoll.h>
#include <unistd.h>

// ── epoll helpers ──────────────────────────────────────────────────────────
class EpollHelperTest : public ::testing::Test {
protected:
    int epoll_fd_{-1};
    int pipe_r_{-1}, pipe_w_{-1};

    void SetUp() override {
        epoll_fd_ = ::epoll_create1(EPOLL_CLOEXEC);
        ASSERT_GT(epoll_fd_, 0);
        int pfd[2];
        ASSERT_EQ(::pipe(pfd), 0);
        pipe_r_ = pfd[0];
        pipe_w_ = pfd[1];
    }
    void TearDown() override {
        if (pipe_r_ >= 0) ::close(pipe_r_);
        if (pipe_w_ >= 0) ::close(pipe_w_);
        if (epoll_fd_ >= 0) ::close(epoll_fd_);
    }
};

TEST_F(EpollHelperTest, AddDoesNotThrow) {
    epoll_event ev{};
    ev.events   = EPOLLIN | EPOLLET;
    ev.data.ptr = nullptr;
    EXPECT_EQ(::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, pipe_r_, &ev), 0);
}

TEST_F(EpollHelperTest, ModDoesNotThrow) {
    epoll_event ev{};
    ev.events   = EPOLLIN | EPOLLET;
    ev.data.ptr = nullptr;
    ASSERT_EQ(::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, pipe_r_, &ev), 0);
    ev.events = EPOLLIN | EPOLLOUT | EPOLLET;
    EXPECT_EQ(::epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, pipe_r_, &ev), 0);
}

TEST_F(EpollHelperTest, DelDoesNotThrow) {
    epoll_event ev{};
    ev.events   = EPOLLIN | EPOLLET;
    ev.data.ptr = nullptr;
    ASSERT_EQ(::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, pipe_r_, &ev), 0);
    EXPECT_EQ(::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, pipe_r_, nullptr), 0);
}

TEST_F(EpollHelperTest, DoubleDel_DoesNotCrash) {
    epoll_event ev{};
    ev.events   = EPOLLIN | EPOLLET;
    ev.data.ptr = nullptr;
    ASSERT_EQ(::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, pipe_r_, &ev), 0);
    EXPECT_EQ(::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, pipe_r_, nullptr), 0);
    int r = ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, pipe_r_, nullptr);
    EXPECT_EQ(r, -1);
    EXPECT_EQ(errno, ENOENT);
}

TEST_F(EpollHelperTest, AddOnInvalidFd_ReturnsMinus1) {
    epoll_event ev{};
    ev.events   = EPOLLIN;
    ev.data.ptr = nullptr;
    int r = ::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, 99999, &ev);
    EXPECT_EQ(r, -1);
    EXPECT_TRUE(errno == EBADF || errno == ENOENT);
}
