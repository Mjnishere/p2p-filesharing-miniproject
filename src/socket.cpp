#include "p2p/socket.hpp"

#include "p2p/platform.hpp"

#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string>
#include <utility>

namespace p2p {

namespace {
[[noreturn]] void throw_errno(const std::string& what) {
    throw std::runtime_error(what + ": " + std::strerror(errno));
}
}  // namespace

Socket::Socket(int fd) : fd_(fd) {
    // Every socket (from socket(), accept() or socketpair()) passes through
    // here, so this one call covers them all.
    if (fd_ >= 0 && !platform::disable_sigpipe(fd_)) {
        const int saved = errno;
        close();
        errno = saved;
        throw_errno("setsockopt(SO_NOSIGPIPE)");
    }
}

Socket::~Socket() { close(); }

Socket::Socket(Socket&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}

Socket& Socket::operator=(Socket&& other) noexcept {
    if (this != &other) {
        close();
        fd_ = std::exchange(other.fd_, -1);
    }
    return *this;
}

void Socket::close() {
    if (fd_ >= 0) {
        ::close(fd_);  // [OS] system call: release the kernel file descriptor
        fd_ = -1;
    }
}

Socket tcp_listen(std::uint16_t port, int backlog) {
    // [CN] AF_INET = IPv4, SOCK_STREAM = TCP (reliable, ordered byte stream).
    Socket s(::socket(AF_INET, SOCK_STREAM, 0));
    if (!s.valid()) throw_errno("socket");

    // [CN] SO_REUSEADDR lets us restart the server immediately instead of
    // waiting for the old port to leave the TIME_WAIT state.
    int yes = 1;
    ::setsockopt(s.fd(), SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);  // listen on all interfaces
    addr.sin_port = htons(port);               // [CN] host -> network byte order

    if (::bind(s.fd(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0)
        throw_errno("bind");
    // [CN] listen(): kernel now completes TCP 3-way handshakes for us and
    // queues up to `backlog` finished connections waiting for accept().
    if (::listen(s.fd(), backlog) < 0) throw_errno("listen");
    return s;
}

Socket tcp_accept(const Socket& listener) {
    for (;;) {
        int fd = ::accept(listener.fd(), nullptr, nullptr);
        if (fd >= 0) return Socket(fd);
        if (errno == EINTR) continue;  // [OS] interrupted by a signal: retry
        throw_errno("accept");
    }
}

namespace {

// [CN] connect() with a deadline: switch the socket to non-blocking, start
// the TCP handshake, and poll() until it completes or time runs out.
bool connect_with_timeout(const Socket& s, const sockaddr* addr, socklen_t len, int timeout_ms,
                          std::string& err) {
    if (timeout_ms < 0) {
        if (::connect(s.fd(), addr, len) == 0) return true;
        err = std::strerror(errno);
        return false;
    }
    const int flags = ::fcntl(s.fd(), F_GETFL, 0);
    ::fcntl(s.fd(), F_SETFL, flags | O_NONBLOCK);
    bool ok = false;
    if (::connect(s.fd(), addr, len) == 0) {
        ok = true;
    } else if (errno == EINPROGRESS) {
        pollfd pfd{s.fd(), POLLOUT, 0};
        const int ready = ::poll(&pfd, 1, timeout_ms);
        if (ready == 0) {
            err = "connection timed out";
        } else if (ready > 0) {
            int so_error = 0;
            socklen_t sl = sizeof(so_error);
            ::getsockopt(s.fd(), SOL_SOCKET, SO_ERROR, &so_error, &sl);
            ok = (so_error == 0);
            if (!ok) err = std::strerror(so_error);
        } else {
            err = std::strerror(errno);
        }
    } else {
        err = std::strerror(errno);
    }
    ::fcntl(s.fd(), F_SETFL, flags);  // back to blocking for normal use
    return ok;
}

}  // namespace

Socket tcp_connect(const std::string& host, std::uint16_t port, int timeout_ms) {
    // [CN] DNS / name resolution: turn "localhost" into an IP address.
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* res = nullptr;
    const std::string port_str = std::to_string(port);
    int rc = ::getaddrinfo(host.c_str(), port_str.c_str(), &hints, &res);
    if (rc != 0)
        throw std::runtime_error("getaddrinfo: " + std::string(gai_strerror(rc)));

    // Try each resolved address until one connects.
    std::string last_err = "no addresses";
    for (addrinfo* ai = res; ai != nullptr; ai = ai->ai_next) {
        Socket s(::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol));
        if (!s.valid()) { last_err = std::strerror(errno); continue; }
        if (connect_with_timeout(s, ai->ai_addr, ai->ai_addrlen, timeout_ms, last_err)) {
            ::freeaddrinfo(res);
            return s;
        }
    }
    ::freeaddrinfo(res);
    throw std::runtime_error("connect to " + host + ":" + port_str + ": " + last_err);
}

std::string remote_ip(const Socket& s) {
    sockaddr_in addr{};
    socklen_t len = sizeof(addr);
    if (::getpeername(s.fd(), reinterpret_cast<sockaddr*>(&addr), &len) < 0)
        throw_errno("getpeername");
    char buf[INET_ADDRSTRLEN] = {};
    if (::inet_ntop(AF_INET, &addr.sin_addr, buf, sizeof(buf)) == nullptr) throw_errno("inet_ntop");
    return buf;
}

std::string local_ip(const Socket& s) {
    sockaddr_in addr{};
    socklen_t len = sizeof(addr);
    if (::getsockname(s.fd(), reinterpret_cast<sockaddr*>(&addr), &len) < 0)
        throw_errno("getsockname");
    char buf[INET_ADDRSTRLEN] = {};
    if (::inet_ntop(AF_INET, &addr.sin_addr, buf, sizeof(buf)) == nullptr) throw_errno("inet_ntop");
    return buf;
}

void set_timeouts(const Socket& s, int seconds) {
    timeval tv{};
    tv.tv_sec = seconds;
    ::setsockopt(s.fd(), SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    ::setsockopt(s.fd(), SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
}

std::uint16_t local_port(const Socket& s) {
    sockaddr_in addr{};
    socklen_t len = sizeof(addr);
    if (::getsockname(s.fd(), reinterpret_cast<sockaddr*>(&addr), &len) < 0)
        throw_errno("getsockname");
    return ntohs(addr.sin_port);
}

}  // namespace p2p
