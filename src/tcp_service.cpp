#include "p2p/tcp_service.hpp"

#include <poll.h>
#include <sys/socket.h>

#include <cerrno>
#include <exception>
#include <utility>

namespace p2p {

TcpService::~TcpService() { stop(); }

void TcpService::start(std::uint16_t port, Handler handler, int idle_timeout_seconds) {
    listener_ = tcp_listen(port);
    port_ = local_port(listener_);
    handler_ = std::move(handler);
    idle_timeout_ = idle_timeout_seconds;
    running_ = true;
    acceptor_ = std::thread([this] { accept_loop(); });
}

void TcpService::accept_loop() {
    while (running_) {
        // [OS] poll() waits for "a connection is ready" with a timeout, so
        // the loop re-checks running_ every 200 ms and stop() never hangs
        // in a blocking accept(). poll() exists on Linux and macOS alike
        // (unlike Linux-only epoll).
        pollfd pfd{listener_.fd(), POLLIN, 0};
        const int ready = ::poll(&pfd, 1, 200);
        if (ready <= 0) continue;  // timeout, or EINTR
        Socket conn;
        try {
            conn = tcp_accept(listener_);
        } catch (const std::exception&) {
            continue;  // client gave up between poll() and accept()
        }
        set_timeouts(conn, idle_timeout_);  // a silent client can't hold a thread forever
        const int fd = conn.fd();
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (!running_) break;
            active_fds_.insert(fd);
        }
        // [OS] One thread per connection: a slow downloader doesn't block
        // anyone else. The thread owns its socket (moved into the lambda).
        std::thread([this, fd, s = std::move(conn)]() mutable {
            try {
                handler_(s);
            } catch (const std::exception&) {
                // A broken client only ends its own connection.
            }
            {
                // Deregister BEFORE closing, so stop() never calls shutdown()
                // on a descriptor number the OS has already reused.
                std::lock_guard<std::mutex> lock(mu_);
                active_fds_.erase(fd);
                all_done_.notify_all();  // while locked: `this` is still alive
            }
            s.close();
        }).detach();
    }
}

void TcpService::stop() {
    if (!running_.exchange(false)) return;
    if (acceptor_.joinable()) acceptor_.join();
    std::unique_lock<std::mutex> lock(mu_);
    // shutdown() wakes up any thread blocked in recv() on that socket.
    for (int fd : active_fds_) ::shutdown(fd, SHUT_RDWR);
    all_done_.wait(lock, [this] { return active_fds_.empty(); });
    lock.unlock();
    listener_.close();
}

}  // namespace p2p
