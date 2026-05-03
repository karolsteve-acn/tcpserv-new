#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include "server.h"

int main(int argc, char** argv) {
    int port = (argc > 1) ? std::atoi(argv[1]) : 9090;

    Server server;

    server.on_connect([](Connection& c) {
        std::printf("[server] connect  fd=%d\n", c.fd);
        std::fflush(stdout);
    });

    server.on_data([&server](Connection& c, const uint8_t* data, size_t len) {
        server.send(c, data, len);
    });

    server.on_disconnect([](Connection& c) {
        std::printf("[server] disconnect fd=%d\n", c.fd);
        std::fflush(stdout);
    });

    server.start(port);

    std::printf("Listening on port %d (%u threads)\n",
                port,
                std::thread::hardware_concurrency());
    std::fflush(stdout);

    sigset_t set;
    sigemptyset(&set);
    sigaddset(&set, SIGINT);
    sigaddset(&set, SIGTERM);
    sigprocmask(SIG_BLOCK, &set, nullptr);
    int sig = 0;
    sigwait(&set, &sig);

    std::printf("\nCaught signal %d, shutting down...\n", sig);
    server.stop();
    return 0;
}
