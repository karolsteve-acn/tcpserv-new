#include <gtest/gtest.h>
#include "event_loop.h"
#include "server.h"
#include <thread>
#include <chrono>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <atomic>
#include <mutex>
#include <vector>
#include <cstring>

static int free_port() {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = 0;
    bind(fd, (sockaddr*)&addr, sizeof(addr));
    socklen_t len = sizeof(addr);
    getsockname(fd, (sockaddr*)&addr, &len);
    int port = ntohs(addr.sin_port);
    close(fd);
    return port;
}

static int connect_to(int port) {
    int c = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_port   = htons((uint16_t)port);
    inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
    if (connect(c, (sockaddr*)&sa, sizeof(sa)) != 0) { close(c); return -1; }
    return c;
}

TEST(Integration, EventLoopStartsAndStops) {
    int port = free_port();
    EventLoop loop;
    std::thread t([&]{ loop.run(port); });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    loop.stop();
    t.join();
    SUCCEED();
}

TEST(Integration, OnConnectFires) {
    int port = free_port();
    EventLoop loop;
    std::atomic<int> connect_count{0};
    loop.set_on_connect([&](Connection&) { ++connect_count; });

    std::thread t([&]{ loop.run(port); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    int client = connect_to(port);
    ASSERT_GT(client, 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_EQ(connect_count.load(), 1);

    close(client);
    loop.stop();
    t.join();
}

TEST(Integration, OnDataFiresWithCorrectBytes) {
    int port = free_port();
    EventLoop loop;
    std::vector<uint8_t> received;
    std::mutex recv_mu;

    loop.set_on_data([&](Connection&, const uint8_t* d, size_t n) {
        std::lock_guard<std::mutex> lk(recv_mu);
        received.insert(received.end(), d, d + n);
    });

    std::thread t([&]{ loop.run(port); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    int client = connect_to(port);
    ASSERT_GT(client, 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    const char* msg = "hello";
    ASSERT_EQ((int)send(client, msg, 5, 0), 5);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    {
        std::lock_guard<std::mutex> lk(recv_mu);
        ASSERT_EQ(received.size(), 5u);
        EXPECT_EQ(memcmp(received.data(), msg, 5), 0);
    }

    close(client);
    loop.stop();
    t.join();
}

TEST(Integration, OnDisconnectFiresAfterClientClose) {
    int port = free_port();
    EventLoop loop;
    std::atomic<bool> disconnected{false};
    loop.set_on_disconnect([&](Connection&) { disconnected.store(true); });

    std::thread t([&]{ loop.run(port); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    int client = connect_to(port);
    ASSERT_GT(client, 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    close(client);

    for (int i = 0; i < 20 && !disconnected.load(); ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    EXPECT_TRUE(disconnected.load());

    loop.stop();
    t.join();
}

TEST(Integration, Echo1MB) {
    int port = free_port();
    EventLoop loop;

    loop.set_on_data([&](Connection& conn, const uint8_t* d, size_t n) {
        loop.send(conn, d, n);
    });

    std::thread t([&]{ loop.run(port); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    int client = connect_to(port);
    ASSERT_GT(client, 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    const size_t TOTAL = 1024 * 1024;
    std::vector<uint8_t> payload(TOTAL);
    for (size_t i = 0; i < TOTAL; ++i) payload[i] = (uint8_t)(i & 0xFF);

    size_t sent_total = 0;
    while (sent_total < TOTAL) {
        ssize_t r = ::send(client, payload.data() + sent_total, TOTAL - sent_total, 0);
        ASSERT_GT(r, 0);
        sent_total += (size_t)r;
    }

    std::vector<uint8_t> echo_buf(TOTAL);
    size_t recv_total = 0;
    while (recv_total < TOTAL) {
        ssize_t r = ::recv(client, echo_buf.data() + recv_total, TOTAL - recv_total, 0);
        ASSERT_GT(r, 0);
        recv_total += (size_t)r;
    }

    EXPECT_EQ(memcmp(payload.data(), echo_buf.data(), TOTAL), 0);

    close(client);
    loop.stop();
    t.join();
}

TEST(Integration, InactivityTimeout) {
    int port = free_port();
    EventLoop loop;
    loop.set_inactivity_timeout_ms(1000);

    std::atomic<bool> connected{false};
    std::atomic<bool> disconnected{false};
    loop.set_on_connect([&](Connection&) { connected.store(true); });
    loop.set_on_disconnect([&](Connection&) { disconnected.store(true); });

    std::thread t([&]{ loop.run(port); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    int client = connect_to(port);
    ASSERT_GT(client, 0);

    for (int i = 0; i < 20 && !connected.load(); ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    EXPECT_TRUE(connected.load());

    for (int i = 0; i < 200 && !disconnected.load(); ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    EXPECT_TRUE(disconnected.load());

    close(client);
    loop.stop();
    t.join();
}

TEST(Integration, ServerStartAndStop) {
    int port = free_port();
    Server server;
    std::atomic<int> connect_count{0};
    server.on_connect([&](Connection&) { ++connect_count; });

    server.start(port);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    std::vector<int> clients;
    for (int i = 0; i < 100; ++i) {
        int c = connect_to(port);
        if (c > 0) clients.push_back(c);
    }

    for (int i = 0; i < 100 && connect_count.load() < (int)clients.size(); ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    EXPECT_EQ(connect_count.load(), (int)clients.size());

    for (int c : clients) close(c);

    auto t0 = std::chrono::steady_clock::now();
    server.stop();
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t0).count();
    EXPECT_LT(elapsed, 1000);
}

TEST(Integration, ThousandConcurrentConnections) {
    int port = free_port();
    Server server;

    std::atomic<int> connect_count{0};
    std::atomic<int> disconnect_count{0};

    server.on_connect([&](Connection&) { ++connect_count; });
    server.on_disconnect([&](Connection&) { ++disconnect_count; });
    server.on_data([&server](Connection& conn, const uint8_t* d, size_t n) {
        server.send(conn, d, n);
    });

    server.start(port);
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    const int N = 1000;
    std::vector<int> fds(N, -1);

    for (int i = 0; i < N; ++i) {
        fds[i] = connect_to(port);
        ASSERT_GE(fds[i], 0) << "connect failed for client " << i;
    }

    for (int i = 0; i < 500 && connect_count.load() < N; ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    EXPECT_EQ(connect_count.load(), N);

    const char* ping = "ping\n";
    for (int i = 0; i < N; ++i) {
        ASSERT_EQ((int)::send(fds[i], ping, 5, 0), 5) << "send failed for client " << i;
    }

    char buf[6]{};
    for (int i = 0; i < N; ++i) {
        size_t total = 0;
        while (total < 5) {
            ssize_t r = ::recv(fds[i], buf + total, 5 - total, 0);
            ASSERT_GT(r, 0) << "recv failed for client " << i;
            total += (size_t)r;
        }
        EXPECT_EQ(memcmp(buf, ping, 5), 0) << "echo mismatch for client " << i;
    }

    for (int i = 0; i < N; ++i) { close(fds[i]); fds[i] = -1; }

    for (int i = 0; i < 500 && disconnect_count.load() < N; ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    EXPECT_EQ(disconnect_count.load(), N);

    server.stop();
}
