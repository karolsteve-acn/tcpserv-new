#include "server.h"

#include <cstdio>
#include <cstdlib>
#include <csignal>
#include <signal.h>
#include <thread>
#include <unistd.h>

int main(int argc, char* argv[]) {
    int port = 9000;
    if (argc >= 2) port = atoi(argv[1]);

    std::printf("[tcpserver-a] Starting echo server on port %d\n", port);
    std::printf("[tcpserver-a] Threads: %u  (thread-per-core)\n",
                std::thread::hardware_concurrency());
    std::printf("[tcpserver-a] I/O backend: raw io_uring (no liburing)\n");
    std::printf("[tcpserver-a] Press Ctrl-C to stop.\n\n");

    Server server;

    server.on_connect([](Connection& conn) {
        std::printf("[connect] fd=%d\n", conn.fd);
    });

    server.on_disconnect([](Connection& conn) {
        std::printf("[disconnect] fd=%d\n", conn.fd);
    });

    server.on_data([&server](Connection& conn, const uint8_t* data, size_t len) {
        server.send(conn, data, len);
    });

    sigset_t sigset;
    sigemptyset(&sigset);
    sigaddset(&sigset, SIGINT);
    sigaddset(&sigset, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &sigset, nullptr);

    server.start(port);

    int sig = 0;
    sigwait(&sigset, &sig);
    std::printf("\n[tcpserver-a] Signal %d received — shutting down...\n", sig);

    server.stop();
    std::printf("[tcpserver-a] Clean exit.\n");
    return 0;
}
