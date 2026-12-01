// Tests for length-prefixed framing and TCP helpers.
#include <arpa/inet.h>
#include <sys/socket.h>

#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>

#include "p2p/framing.hpp"
#include "p2p/socket.hpp"

static int g_failures = 0;

#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::cerr << __FILE__ << ":" << __LINE__ << " FAILED: " #cond "\n"; \
            ++g_failures;                                                        \
        }                                                                        \
    } while (0)

// A connected pair of sockets inside one process: no network needed.
static void make_pair(p2p::Socket& a, p2p::Socket& b) {
    int fds[2];
    if (::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) != 0)
        throw std::runtime_error("socketpair failed");
    a = p2p::Socket(fds[0]);
    b = p2p::Socket(fds[1]);
}

static void test_roundtrip() {
    p2p::Socket a, b;
    make_pair(a, b);
    std::string got;
    p2p::send_message(a, "hello");
    CHECK(p2p::recv_message(b, got));
    CHECK(got == "hello");

    p2p::send_message(a, "");  // empty message is legal
    CHECK(p2p::recv_message(b, got));
    CHECK(got.empty());
}

static void test_wire_format() {
    // The first 4 bytes on the wire must be the length in big-endian.
    p2p::Socket a, b;
    make_pair(a, b);
    p2p::send_message(a, "abc");
    unsigned char raw[7];
    CHECK(p2p::recv_all(b, raw, sizeof(raw)));
    CHECK(raw[0] == 0 && raw[1] == 0 && raw[2] == 0 && raw[3] == 3);
    CHECK(raw[4] == 'a' && raw[5] == 'b' && raw[6] == 'c');
}

static void test_message_boundaries() {
    // Two messages sent back-to-back must come out as two separate messages.
    p2p::Socket a, b;
    make_pair(a, b);
    p2p::send_message(a, "first");
    p2p::send_message(a, "second");
    std::string m1, m2;
    CHECK(p2p::recv_message(b, m1) && m1 == "first");
    CHECK(p2p::recv_message(b, m2) && m2 == "second");
}

static void test_large_message() {
    // Bigger than the socket buffer: forces partial sends/recvs, so the
    // writer must run on another thread or it would block forever.
    p2p::Socket a, b;
    make_pair(a, b);
    std::string big(4 * 1024 * 1024, 'x');
    for (std::size_t i = 0; i < big.size(); ++i) big[i] = static_cast<char>('a' + i % 26);
    std::thread writer([&] { p2p::send_message(a, big); });
    std::string got;
    CHECK(p2p::recv_message(b, got));
    writer.join();
    CHECK(got == big);
}

static void test_peer_closed() {
    p2p::Socket a, b;
    make_pair(a, b);
    a.close();
    std::string got;
    CHECK(!p2p::recv_message(b, got));  // clean close -> false, no exception
}

static void test_oversized_length_rejected() {
    p2p::Socket a, b;
    make_pair(a, b);
    std::uint32_t huge = htonl(p2p::kMaxFrameSize + 1);
    p2p::send_all(a, &huge, sizeof(huge));
    std::string got;
    bool threw = false;
    try { p2p::recv_message(b, got); } catch (const std::runtime_error&) { threw = true; }
    CHECK(threw);
}

static void test_truncated_message() {
    p2p::Socket a, b;
    make_pair(a, b);
    std::uint32_t len = htonl(10);
    p2p::send_all(a, &len, sizeof(len));
    p2p::send_all(a, "abc", 3);  // promised 10 bytes, sent 3, then hang up
    a.close();
    std::string got;
    bool threw = false;
    try { p2p::recv_message(b, got); } catch (const std::runtime_error&) { threw = true; }
    CHECK(threw);
}

static void test_tcp_loopback() {
    // Real TCP over 127.0.0.1: server thread echoes "ACK: " + message.
    p2p::Socket listener = p2p::tcp_listen(0);  // kernel picks a free port
    const std::uint16_t port = p2p::local_port(listener);
    CHECK(port != 0);

    std::thread server([&] {
        p2p::Socket c = p2p::tcp_accept(listener);
        std::string msg;
        while (p2p::recv_message(c, msg)) p2p::send_message(c, "ACK: " + msg);
    });

    {
        p2p::Socket conn = p2p::tcp_connect("127.0.0.1", port);
        std::string reply;
        p2p::send_message(conn, "hello peer");
        CHECK(p2p::recv_message(conn, reply) && reply == "ACK: hello peer");
        p2p::send_message(conn, "again");
        CHECK(p2p::recv_message(conn, reply) && reply == "ACK: again");
    }  // conn closes here -> server loop ends
    server.join();
}

static void test_send_to_closed_peer_throws() {
    // Without SIGPIPE protection (MSG_NOSIGNAL / SO_NOSIGPIPE) this test
    // would kill the whole test process instead of failing politely.
    p2p::Socket a, b;
    make_pair(a, b);
    b.close();
    bool threw = false;
    try {
        // Keep writing: the first send may still succeed into the buffer.
        for (int i = 0; i < 100; ++i) p2p::send_message(a, std::string(4096, 'x'));
    } catch (const std::runtime_error&) {
        threw = true;
    }
    CHECK(threw);
}

static void test_socket_move() {
    p2p::Socket a, b;
    make_pair(a, b);
    int fd = a.fd();
    p2p::Socket moved = std::move(a);
    CHECK(moved.fd() == fd);
    CHECK(!a.valid());  // NOLINT: checking moved-from state on purpose
}

int main() {
    test_roundtrip();
    test_wire_format();
    test_message_boundaries();
    test_large_message();
    test_peer_closed();
    test_oversized_length_rejected();
    test_truncated_message();
    test_tcp_loopback();
    test_send_to_closed_peer_throws();
    test_socket_move();
    if (g_failures == 0) std::cout << "All framing tests passed\n";
    return g_failures == 0 ? 0 : 1;
}
