// Multicast discovery: packet validation, the peer table with a fake clock,
// and real UDP multicast between several Discovery instances on this machine.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "check.hpp"
#include "p2p/discovery.hpp"
#include "p2p/wire.hpp"

using namespace p2p;
using namespace std::chrono_literals;
using Kind = DiscoveryEvent::Kind;

static std::string hello(const std::string& id, std::uint16_t port) {
    return encode_discovery_packet({DiscoveryType::Hello, id, port});
}
static std::string bye(const std::string& id, std::uint16_t port) {
    return encode_discovery_packet({DiscoveryType::Bye, id, port});
}

static void test_packet_round_trip() {
    DiscoveryPacket p;
    CHECK(decode_discovery_packet(hello("abc123", 7001), p));
    CHECK(p.type == DiscoveryType::Hello && p.peer_id == "abc123" && p.tcp_port == 7001);
    CHECK(decode_discovery_packet(bye("abc123", 7001), p) && p.type == DiscoveryType::Bye);
    CHECK(hello("abc123", 7001).substr(0, 6) == std::string("P2PD\x01\x01", 6));
}

static void test_malformed_packets() {
    PeerTable t("me", 10s);
    const auto now = DiscoveryClock::now();
    const std::string good = hello("peerB", 7002);

    std::string wrong_version = good;  wrong_version[4] = 2;
    std::string wrong_type = good;     wrong_type[5] = 9;
    std::string wrong_magic = good;    wrong_magic[0] = 'X';
    std::string zero_port = hello("peerB", 1);
    zero_port[zero_port.size() - 1] = 0;
    ByteWriter lying;  // string length says 50, only 5 bytes follow
    for (char c : std::string("P2PD\x01\x01", 6)) lying.u8(static_cast<std::uint8_t>(c));
    lying.u16(50);
    const std::vector<std::string> bad = {
        "",
        "hello world",
        wrong_magic,
        wrong_version,
        wrong_type,
        good.substr(0, good.size() - 1),             // truncated
        good + "x",                                  // extra byte
        zero_port,                                   // port 0
        hello("", 7002),                             // empty peer id
        hello(std::string(65, 'a'), 7002),           // peer id too long
        hello("bad id", 7002),                       // space in id
        hello("evil\nid", 7002),                     // newline in id
        lying.data() + "abcde",
        std::string(1000, '\x01'),                   // oversized
    };
    for (const std::string& pkt : bad) CHECK(!t.on_packet(pkt, "10.0.0.2", now).has_value());
    CHECK(t.malformed() == bad.size());
    CHECK(t.peers().empty());  // none of them added a peer
}

static void test_table_with_fake_clock() {
    PeerTable t("me", 10s);
    const auto t0 = DiscoveryClock::now();

    // Our own HELLO (looped back by IP_MULTICAST_LOOP) is ignored.
    CHECK(!t.on_packet(hello("me", 7000), "10.0.0.1", t0).has_value());
    CHECK(t.peers().empty());

    auto e = t.on_packet(hello("B", 7002), "10.0.0.2", t0);
    CHECK(e && e->kind == Kind::Discovered && e->peer.ip == "10.0.0.2" && e->peer.tcp_port == 7002);
    CHECK(!t.on_packet(hello("B", 7002), "10.0.0.2", t0 + 3s).has_value());  // refresh: no event
    t.on_packet(hello("C", 7003), "10.0.0.3", t0);

    // Timeout: B was last seen at t0+3 s, C at t0.
    CHECK(t.expire(t0 + 9s).empty());
    auto gone = t.expire(t0 + 10500ms);  // C silent 10.5 s
    CHECK(gone.size() == 1 && gone[0].kind == Kind::TimedOut && gone[0].peer.peer_id == "C");
    CHECK(t.peers().size() == 1);
    gone = t.expire(t0 + 13500ms);       // B silent 10.5 s
    CHECK(gone.size() == 1 && gone[0].peer.peer_id == "B");
    CHECK(t.peers().empty());

    // BYE drops a peer at once, but only from the peer's own IP.
    t.on_packet(hello("D", 7004), "10.0.0.4", t0 + 20s);
    CHECK(!t.on_packet(bye("D", 7004), "10.0.0.66", t0 + 21s).has_value());  // spoofed
    CHECK(t.peers().size() == 1);
    e = t.on_packet(bye("D", 7004), "10.0.0.4", t0 + 21s);
    CHECK(e && e->kind == Kind::Left && e->peer.peer_id == "D");
    CHECK(t.peers().empty());
    CHECK(!t.on_packet(bye("D", 7004), "10.0.0.4", t0 + 21s).has_value());  // duplicate BYE: ignored

    // A peer that restarts its server on another port is updated, not duplicated.
    t.on_packet(hello("E", 7005), "10.0.0.5", t0 + 30s);
    t.on_packet(hello("E", 8005), "10.0.0.5", t0 + 31s);
    CHECK(t.peers().size() == 1 && t.peers()[0].tcp_port == 8005);
}

static void test_resolve_interface() {
    CHECK(resolve_interface_address("192.168.7.9") == "192.168.7.9");
    CHECK(resolve_interface_address("lo") == "127.0.0.1" || resolve_interface_address("lo0") == "127.0.0.1");
    CHECK_THROWS(std::runtime_error, resolve_interface_address("no-such-iface0"));
}

// ---------- real multicast on this machine ----------

// Collects events from a Discovery's background thread.
struct Recorder {
    std::mutex mu;
    std::vector<DiscoveryEvent> events;
    void operator()(const DiscoveryEvent& e) {
        std::lock_guard<std::mutex> lock(mu);
        events.push_back(e);
    }
    bool saw(Kind k, const std::string& id) {
        std::lock_guard<std::mutex> lock(mu);
        for (const auto& e : events)
            if (e.kind == k && e.peer.peer_id == id) return true;
        return false;
    }
};

static bool wait_until(const std::function<bool()>& cond, std::chrono::milliseconds limit) {
    const auto end = std::chrono::steady_clock::now() + limit;
    while (std::chrono::steady_clock::now() < end) {
        if (cond()) return true;
        std::this_thread::sleep_for(20ms);
    }
    return cond();
}

static void test_real_multicast() {
    DiscoveryConfig cfg;
    cfg.port = static_cast<std::uint16_t>(20000 + ::getpid() % 20000);  // don't disturb a running demo
    cfg.hello_interval = 200ms;
    cfg.peer_timeout = 1000ms;

    Recorder ra, rb, rc;
    Discovery a(cfg, "peerA", 7001, std::ref(ra));
    Discovery b(cfg, "peerB", 7002, std::ref(rb));
    Discovery c(cfg, "peerC", 7003, std::ref(rc));
    try {
        a.start();
    } catch (const std::exception& e) {
        std::cout << "SKIPPED real multicast tests: " << e.what() << "\n";
        return;
    }
    b.start();
    c.start();

    // Discovery: three peers sharing UDP port cfg.port on one machine
    // (SO_REUSEPORT) all see each other (IP_MULTICAST_LOOP).
    CHECK(wait_until([&] { return a.peers().size() == 2 && b.peers().size() == 2 && c.peers().size() == 2; }, 3s));
    CHECK(ra.saw(Kind::Discovered, "peerB") && ra.saw(Kind::Discovered, "peerC"));
    for (const auto& p : a.peers()) CHECK(p.peer_id != "peerA");  // never ourselves
    const auto bs = a.peers();
    CHECK(!bs.empty() && bs[0].tcp_port >= 7002);

    // BYE: B quits cleanly, A drops it at once (well before the 1 s timeout).
    const auto before_bye = std::chrono::steady_clock::now();
    b.stop();
    CHECK(wait_until([&] { return ra.saw(Kind::Left, "peerB"); }, 2s));
    CHECK(std::chrono::steady_clock::now() - before_bye < 800ms);

    // Malformed packet straight onto the group: counted and ignored.
    {
        const int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
        sockaddr_in to{};
        to.sin_family = AF_INET;
        ::inet_pton(AF_INET, cfg.group.c_str(), &to.sin_addr);
        to.sin_port = htons(cfg.port);
        const unsigned char loop = 1;
        ::setsockopt(fd, IPPROTO_IP, IP_MULTICAST_LOOP, &loop, sizeof(loop));
        const std::string junk = "P2PD\x09garbage";
        ::sendto(fd, junk.data(), junk.size(), 0, reinterpret_cast<sockaddr*>(&to), sizeof(to));
        ::close(fd);
    }
    CHECK(wait_until([&] { return a.malformed_packets() >= 1; }, 2s));
    CHECK(a.peers().size() == 1);  // still just C

    // Timeout: C "crashes" (no BYE); A drops it after ~1 s of silence.
    c.stop(/*send_bye=*/false);
    CHECK(!ra.saw(Kind::Left, "peerC"));
    CHECK(wait_until([&] { return ra.saw(Kind::TimedOut, "peerC"); }, 3s));
    CHECK(a.peers().empty());
    a.stop();
}

int main() {
    test_packet_round_trip();
    test_malformed_packets();
    test_table_with_fake_clock();
    test_resolve_interface();
    test_real_multicast();
    if (g_failures == 0) std::cout << "All discovery tests passed\n";
    return g_failures == 0 ? 0 : 1;
}
