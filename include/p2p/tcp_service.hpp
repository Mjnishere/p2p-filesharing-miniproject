#pragma once
// A TCP server that runs in the background: one thread accepts
// connections, and every connection gets its own thread running `handler`.
// Used by both the peer (to serve pieces) and the tracker.

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <thread>
#include <unordered_set>

#include "p2p/socket.hpp"

namespace p2p {

class TcpService {
public:
    using Handler = std::function<void(const Socket&)>;

    TcpService() = default;
    ~TcpService();
    TcpService(const TcpService&) = delete;
    TcpService& operator=(const TcpService&) = delete;

    // Bind to `port` (0 = any free port) right away, so errors like "port
    // in use" are thrown here, then start the accept thread.
    void start(std::uint16_t port, Handler handler, int idle_timeout_seconds = 60);
    std::uint16_t port() const { return port_; }
    bool running() const { return running_; }

    // Stop accepting, disconnect every open connection, and wait until all
    // connection threads have finished. Safe to call more than once.
    void stop();

private:
    void accept_loop();

    Socket listener_;
    std::uint16_t port_ = 0;
    Handler handler_;
    int idle_timeout_ = 60;
    std::thread acceptor_;
    std::atomic<bool> running_{false};

    // [OS] Shared between the accept thread, connection threads and stop():
    // every access goes through mu_. The condition variable lets stop()
    // sleep until the last connection thread has removed itself.
    std::mutex mu_;
    std::condition_variable all_done_;
    std::unordered_set<int> active_fds_;
};

}  // namespace p2p
