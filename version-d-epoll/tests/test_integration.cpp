#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>
#include <atomic>
#include <chrono>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#include "event_loop.h"
#include "server.h"

// Helper: connect a plain TCP socket to 127.0.0.1:port
static int connect_to(int port) {
    int s = ::socket(AF_INET, SOCK_STREAM, 0);
    if (s < 0) return -1;
    sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_port        = htons(static_cast<uint16_t>(port));
    addr.sin_addr.s_addr = inet_addr("127.0.0.1");
    if (::connect(s, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        ::close(s);
        return -1;
    }
    return s;
}

// ── Accept test ────────────────────────────────────────────────────────────
TEST(Integration, OnConnectCalledWithin100ms) {
    EventLoop loop(0);
    std::atomic<int> connect_count{0};
    loop.on_connect([&](Connection&) {
        connect_count.fetch_add(1, std::memory_order_relaxed);
    });

    std::thread t([&]() { loop.run(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    int port = loop.server_port();
    ASSERT_GT(port, 0);

    int client_fd = connect_to(port);
    ASSERT_GT(client_fd, 0);

    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(100);
    while (connect_count.load() == 0 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }

    EXPECT_EQ(connect_count.load(), 1);

    ::close(client_fd);
    loop.stop();
    t.join();
}

// ── on_data test ───────────────────────────────────────────────────────────
TEST(Integration, OnDataCalledWithCorrectBytes) {
    EventLoop loop(0);
    std::atomic<bool> data_received{false};
    std::vector<uint8_t> received_data;
    std::mutex data_mutex;

    loop.on_data([&](Connection&, const uint8_t* buf, size_t len) {
        std::lock_guard<std::mutex> lk(data_mutex);
        received_data.insert(received_data.end(), buf, buf + len);
        data_received.store(true, std::memory_order_relaxed);
    });

    std::thread t([&]() { loop.run(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    int port = loop.server_port();
    ASSERT_GT(port, 0);

    int client_fd = connect_to(port);
    ASSERT_GT(client_fd, 0);

    const char msg[] = "hello tcp";
    ::send(client_fd, msg, sizeof(msg) - 1, 0);

    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(200);
    while (!data_received.load() &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }

    EXPECT_TRUE(data_received.load());
    {
        std::lock_guard<std::mutex> lk(data_mutex);
        ASSERT_EQ(received_data.size(), 9u);
        EXPECT_EQ(std::string(received_data.begin(), received_data.end()),
                  "hello tcp");
    }

    ::close(client_fd);
    loop.stop();
    t.join();
}

// ── EPOLLRDHUP disconnect test ─────────────────────────────────────────────
TEST(Integration, OnDisconnectCalledWithin100msAfterClientClose_RDHUP) {
    EventLoop loop(0);
    std::atomic<int> disconnect_count{0};

    loop.on_disconnect([&](Connection&) {
        disconnect_count.fetch_add(1, std::memory_order_relaxed);
    });

    std::thread t([&]() { loop.run(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    int port = loop.server_port();
    ASSERT_GT(port, 0);

    int client_fd = connect_to(port);
    ASSERT_GT(client_fd, 0);

    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    ::close(client_fd);

    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(100);
    while (disconnect_count.load() == 0 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }

    EXPECT_EQ(disconnect_count.load(), 1);

    loop.stop();
    t.join();
}

// ── Write path test: 1MB echo ──────────────────────────────────────────────
TEST(Integration, Send1MBFromServer_ClientReceivesAll) {
    static constexpr size_t kOneMB = 1 * 1024 * 1024;

    EventLoop loop(0);

    loop.on_data([&](Connection& conn, const uint8_t* buf, size_t len) {
        loop.send(&conn, buf, len);
    });

    std::thread t([&]() { loop.run(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    int port = loop.server_port();
    ASSERT_GT(port, 0);

    int client_fd = connect_to(port);
    ASSERT_GT(client_fd, 0);

    std::vector<uint8_t> payload(kOneMB);
    for (size_t i = 0; i < kOneMB; ++i)
        payload[i] = static_cast<uint8_t>(i & 0xFF);

    size_t sent = 0;
    while (sent < kOneMB) {
        ssize_t n = ::send(client_fd, payload.data() + sent,
                           kOneMB - sent, MSG_NOSIGNAL);
        ASSERT_GT(n, 0);
        sent += static_cast<size_t>(n);
    }

    std::vector<uint8_t> received;
    received.reserve(kOneMB);
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (received.size() < kOneMB &&
           std::chrono::steady_clock::now() < deadline) {
        uint8_t buf[65536];
        ssize_t n = ::recv(client_fd, buf, sizeof(buf), MSG_DONTWAIT);
        if (n > 0) {
            received.insert(received.end(), buf, buf + n);
        } else if (n == 0) {
            break;
        } else if (errno != EAGAIN && errno != EWOULDBLOCK) {
            break;
        } else {
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
    }

    ASSERT_EQ(received.size(), kOneMB);
    EXPECT_EQ(received, payload);

    ::close(client_fd);
    loop.stop();
    t.join();
}

// ── Inactivity timeout test ────────────────────────────────────────────────
TEST(Integration, InactivityTimeout_ClosesConnectionWithin2s) {
    EventLoop loop(0);
    loop.set_inactivity_timeout_ms(1000);
    loop.set_shutdown_timeout_ms(500);

    std::atomic<int> disconnect_count{0};
    loop.on_disconnect([&](Connection&) {
        disconnect_count.fetch_add(1, std::memory_order_relaxed);
    });

    std::thread t([&]() { loop.run(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    int port = loop.server_port();
    ASSERT_GT(port, 0);

    int client_fd = connect_to(port);
    ASSERT_GT(client_fd, 0);

    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (disconnect_count.load() == 0 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    EXPECT_EQ(disconnect_count.load(), 1)
        << "Expected disconnect within 2s due to inactivity timeout";

    ::close(client_fd);
    loop.stop();
    t.join();
}

// ── Server class: 100 concurrent connections ──────────────────────────────
TEST(Integration, Server_100Clients_ConnectAndDisconnect) {
    Server server;
    std::atomic<int> connect_count{0};
    std::atomic<int> disconnect_count{0};

    server.on_connect([&](Connection&) {
        connect_count.fetch_add(1, std::memory_order_relaxed);
    });
    server.on_disconnect([&](Connection&) {
        disconnect_count.fetch_add(1, std::memory_order_relaxed);
    });

    server.start(0);
    int port = server.port();
    ASSERT_GT(port, 0);

    static constexpr int kClients = 100;
    std::vector<int> fds(kClients, -1);

    for (int i = 0; i < kClients; ++i) {
        fds[i] = connect_to(port);
        ASSERT_GT(fds[i], 0) << "Failed to connect client " << i;
    }

    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
    while (connect_count.load() < kClients &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_EQ(connect_count.load(), kClients);

    for (int fd : fds) ::close(fd);

    deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
    while (disconnect_count.load() < kClients &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_EQ(disconnect_count.load(), kClients);

    server.stop();
}

// ── 1000 concurrent connections echo test ─────────────────────────────────
TEST(Integration, EchoServer_1000ConcurrentConnections) {
    static constexpr int kClients = 1000;

    Server server;
    std::atomic<int> connect_count{0};
    std::atomic<int> disconnect_count{0};

    server.on_connect([&](Connection&) {
        connect_count.fetch_add(1, std::memory_order_relaxed);
    });
    server.on_data([&](Connection& c, const uint8_t* data, size_t len) {
        server.send(c, data, len);
    });
    server.on_disconnect([&](Connection&) {
        disconnect_count.fetch_add(1, std::memory_order_relaxed);
    });

    server.start(0);
    int port = server.port();
    ASSERT_GT(port, 0);

    std::vector<int> fds(kClients, -1);
    for (int i = 0; i < kClients; ++i) {
        fds[i] = connect_to(port);
        ASSERT_GT(fds[i], 0) << "Failed to open connection " << i;
    }

    {
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (connect_count.load() < kClients &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        ASSERT_EQ(connect_count.load(), kClients)
            << "Timed out waiting for 1000 on_connect callbacks";
    }

    const char kMsg[] = "ping\n";
    const size_t kMsgLen = sizeof(kMsg) - 1;

    for (int fd : fds) {
        ssize_t n = ::send(fd, kMsg, kMsgLen, MSG_NOSIGNAL);
        ASSERT_EQ(static_cast<size_t>(n), kMsgLen)
            << "Failed to send ping on fd " << fd;
    }

    std::vector<std::string> received(kClients);
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);

    bool all_done = false;
    while (!all_done && std::chrono::steady_clock::now() < deadline) {
        all_done = true;
        for (int i = 0; i < kClients; ++i) {
            if (received[i].size() >= kMsgLen) continue;
            all_done = false;
            char buf[64];
            ssize_t n = ::recv(fds[i], buf, sizeof(buf), MSG_DONTWAIT);
            if (n > 0) {
                received[i].append(buf, static_cast<size_t>(n));
            } else if (n == 0) {
                ADD_FAILURE() << "Connection " << i << " closed unexpectedly";
            }
        }
        if (!all_done)
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }

    for (int i = 0; i < kClients; ++i) {
        EXPECT_EQ(received[i], std::string(kMsg))
            << "Client " << i << " did not receive correct echo";
    }

    for (int fd : fds) ::close(fd);

    {
        auto disc_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
        while (disconnect_count.load() < kClients &&
               std::chrono::steady_clock::now() < disc_deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        EXPECT_EQ(disconnect_count.load(), kClients)
            << "Not all on_disconnect callbacks fired within 3s";
    }

    server.stop();
}
