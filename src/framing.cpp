#include "p2p/framing.hpp"

#include "p2p/platform.hpp"

#include <arpa/inet.h>
#include <sys/socket.h>

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string>

namespace p2p {

void send_all(const Socket& s, const void* data, std::size_t len) {
    const char* p = static_cast<const char*>(data);
    // [CN] TCP is a byte stream: send() may accept only part of the buffer
    // (e.g. when the kernel send buffer is full), so we loop until done.
    while (len > 0) {
        // [OS] If the peer has gone away we want EPIPE, not SIGPIPE killing
        // the process: MSG_NOSIGNAL on Linux, SO_NOSIGPIPE on macOS.
        ssize_t n = ::send(s.fd(), p, len, platform::kSendFlags);
        if (n < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) throw std::runtime_error("send: timed out");
            throw std::runtime_error(std::string("send: ") + std::strerror(errno));
        }
        p += n;
        len -= static_cast<std::size_t>(n);
    }
}

bool recv_all(const Socket& s, void* data, std::size_t len) {
    char* p = static_cast<char*>(data);
    std::size_t got = 0;
    // [CN] recv() may return fewer bytes than asked: one message can arrive
    // split across several TCP segments. Keep reading until we have `len`.
    while (got < len) {
        ssize_t n = ::recv(s.fd(), p + got, len - got, 0);
        if (n < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) throw std::runtime_error("recv: timed out");
            throw std::runtime_error(std::string("recv: ") + std::strerror(errno));
        }
        if (n == 0) {  // peer closed the connection (TCP FIN)
            if (got == 0) return false;
            throw std::runtime_error("recv: connection closed mid-message");
        }
        got += static_cast<std::size_t>(n);
    }
    return true;
}

void send_message(const Socket& s, const std::string& payload) {
    send_message(s, payload.data(), payload.size());
}

void send_message(const Socket& s, const void* data, std::size_t len) {
    if (len > kMaxFrameSize)
        throw std::runtime_error("send_message: payload too large");
    // [CN] Length prefix in network byte order (big-endian) so machines with
    // different endianness agree on the number.
    std::uint32_t len_be = htonl(static_cast<std::uint32_t>(len));
    send_all(s, &len_be, sizeof(len_be));
    send_all(s, data, len);
}

bool recv_message(const Socket& s, std::string& out) {
    std::uint32_t len_be = 0;
    if (!recv_all(s, &len_be, sizeof(len_be))) return false;
    std::uint32_t len = ntohl(len_be);  // [CN] network -> host byte order
    if (len > kMaxFrameSize)
        throw std::runtime_error("recv_message: frame too large (" +
                                 std::to_string(len) + " bytes)");
    out.resize(len);
    if (len > 0 && !recv_all(s, out.data(), len))
        throw std::runtime_error("recv_message: connection closed mid-message");
    return true;
}

}  // namespace p2p
