#pragma once
// RAII wrapper around a POSIX socket file descriptor + TCP helpers.

#include <cstdint>
#include <string>

namespace p2p {

// [OOP] RAII: the constructor takes ownership of a file descriptor and the
// destructor closes it, so sockets can never leak, even on exceptions.
// [OS] A socket is just a file descriptor (an int index into the kernel's
// per-process fd table); close() releases the kernel resource.
class Socket {
public:
    Socket() = default;
    // Takes ownership of `fd`. On macOS also sets SO_NOSIGPIPE, so every
    // socket in the program is protected from SIGPIPE (see platform.hpp).
    explicit Socket(int fd);
    ~Socket();

    // [OOP] Move-only: copying would mean two objects closing the same fd.
    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
    Socket(Socket&& other) noexcept;
    Socket& operator=(Socket&& other) noexcept;

    int fd() const { return fd_; }
    bool valid() const { return fd_ >= 0; }
    void close();

private:
    int fd_ = -1;
};

// [CN] Create a listening TCP socket bound to 0.0.0.0:port.
// Pass port 0 to let the kernel choose a free port (useful in tests).
Socket tcp_listen(std::uint16_t port, int backlog = 16);

// [CN] Block until a client connects; returns the new connected socket.
Socket tcp_accept(const Socket& listener);

// [CN] Connect to host:port (host may be a name like "localhost" or an IP).
// timeout_ms < 0 waits as long as the OS does (can be minutes for an
// unreachable host); otherwise give up after timeout_ms milliseconds.
Socket tcp_connect(const std::string& host, std::uint16_t port, int timeout_ms = -1);

// Return the local port a socket is bound to (after tcp_listen with port 0).
std::uint16_t local_port(const Socket& s);

// IP address of the other end of a connected socket, e.g. "127.0.0.1".
std::string remote_ip(const Socket& s);
// Our own IP address on a connected socket: the address the other end
// reached us at (useful to tell a peer "this is me").
std::string local_ip(const Socket& s);

// [CN] Give up on send()/recv() after `seconds` of no progress, so a peer
// that stops responding can't block us forever. 0 = wait forever.
void set_timeouts(const Socket& s, int seconds);

}  // namespace p2p
