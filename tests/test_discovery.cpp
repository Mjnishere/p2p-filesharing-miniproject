// Discovery: packet validation, the peer table with a fake clock (duplicates,
// gossip ages, tombstones), PEERS reply encoding, and real UDP multicast and
// broadcast between several Discovery instances on this machine.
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

static void test_duplicate_hellos() {
    // The same HELLO arrives twice: once by multicast, once by broadcast
    // (and the broadcast copy may come from another local interface's IP).
    PeerTable t("me", 10s);
    const auto t0 = DiscoveryClock::now();
    auto e = t.on_packet(hello("B", 7002), "10.0.0.2", t0, FoundVia::Multicast);
    CHECK(e && e->kind == Kind::Discovered && e->peer.via == FoundVia::Multicast);
    CHECK(!t.on_packet(hello("B", 7002), "10.0.0.2", t0, FoundVia::Broadcast).has_value());
    CHECK(!t.on_packet(hello("B", 7002), "172.17.0.1", t0 + 1ms, FoundVia::Broadcast).has_value());
    CHECK(t.peers().size() == 1);
    CHECK(t.peers()[0].ip == "10.0.0.2");  // address kept from the channel it was found on
    CHECK(t.peers()[0].via == FoundVia::Multicast);

    // Found by broadcast first: the multicast copy is the duplicate.
    e = t.on_packet(hello("C", 7003), "10.0.0.3", t0, FoundVia::Broadcast);
    CHECK(e && e->peer.via == FoundVia::Broadcast);
    CHECK(!t.on_packet(hello("C", 7003), "10.0.0.3", t0, FoundVia::Multicast).has_value());
    // ...and over TCP too (a keep-alive HELLO): still one peer, no event.
    CHECK(!t.on_contact("C", "127.0.0.1", 7003, t0).has_value());
    CHECK(t.peers().size() == 2);

    // Both BYE copies: the first removes it, the second is ignored.
    e = t.on_packet(bye("B", 7002), "10.0.0.2", t0 + 2s, FoundVia::Multicast);
    CHECK(e && e->kind == Kind::Left);
    CHECK(!t.on_packet(bye("B", 7002), "10.0.0.2", t0 + 2s, FoundVia::Broadcast).has_value());
    CHECK(t.peers().size() == 1);
}

static void test_gossip_ages() {
    PeerTable t("me", 10s);
    const auto t0 = DiscoveryClock::now();

    // Direct TCP contact: found via connect.
    auto e = t.on_contact("B", "10.0.0.2", 7002, t0);
    CHECK(e && e->peer.via == FoundVia::Connect && e->peer.learned_from.empty());
    CHECK(!t.on_contact("bad id", "10.0.0.9", 7009, t0).has_value());  // validated
    CHECK(!t.on_contact("me", "10.0.0.1", 7000, t0).has_value());      // ourselves

    // B's list: A (seen 4 s ago), ourselves, and Z (too old to be alive).
    const auto ev = t.on_gossip({{"A", "10.0.0.1", 7001, 4000}, {"me", "10.0.0.5", 7000, 0},
                                 {"Z", "10.0.0.26", 7026, 10000}},
                                "B", t0);
    CHECK(ev.size() == 1 && ev[0].peer.peer_id == "A" && ev[0].peer.via == FoundVia::Connect &&
          ev[0].peer.learned_from == "B");
    CHECK(t.peers().size() == 2);

    // The age is kept: A expires 10 s after it was really seen (t0 - 4 s),
    // not 10 s after we heard about it.
    CHECK(t.expire(t0 + 5s).empty());
    t.on_contact("B", "10.0.0.2", 7002, t0 + 6500ms);  // B stays alive
    auto gone = t.expire(t0 + 6500ms);
    CHECK(gone.size() == 1 && gone[0].peer.peer_id == "A" && gone[0].kind == Kind::TimedOut);

    // Tombstone: B's slightly stale list still names A (seen 9 s ago);
    // that is older than when we dropped A, so A is NOT re-added.
    CHECK(t.on_gossip({{"A", "10.0.0.1", 7001, 9000}}, "B", t0 + 7s).empty());
    CHECK(t.peers().size() == 1);
    // But news newer than the drop is accepted (A was alive after all).
    CHECK(t.on_gossip({{"A", "10.0.0.1", 7001, 100}}, "B", t0 + 7s).size() == 1);

    // Fresher gossip refreshes last_seen; older gossip doesn't.
    const auto before = t.peers();
    t.on_gossip({{"A", "10.0.0.1", 7001, 5000}}, "B", t0 + 8s);
    for (const auto& p : t.peers())
        if (p.peer_id == "A")
            for (const auto& q : before)
                if (q.peer_id == "A") CHECK(p.last_seen == q.last_seen);

    // A peer that only we know second-hand takes its real address when it
    // contacts us directly.
    t.on_contact("A", "192.168.1.7", 7001, t0 + 8s);
    for (const auto& p : t.peers())
        if (p.peer_id == "A") CHECK(p.ip == "192.168.1.7" && p.learned_from.empty());

    // Our table as gossip: ages measured from `now`.
    const auto g = t.gossip(t0 + 9s);
    CHECK(g.size() == 2);
    for (const auto& x : g) CHECK(x.age_ms <= 3000);

    // BYE drops A; gossip from before the BYE can't bring it back.
    t.on_packet(hello("A", 7001), "192.168.1.7", t0 + 9s, FoundVia::Multicast);
    CHECK(t.on_packet(bye("A", 7001), "192.168.1.7", t0 + 9500ms, FoundVia::Multicast).has_value());
    CHECK(t.on_gossip({{"A", "192.168.1.7", 7001, 1000}}, "B", t0 + 10s).empty());
}

static void test_peers_reply_encoding() {
    const std::vector<GossipEntry> in = {{"B", "10.0.0.2", 7002, 0}, {"A", "10.0.0.1", 7001, 4321}};
    const auto out = decode_peers_reply(encode_peers_reply(in));
    CHECK(out.size() == 2 && out[1].peer_id == "A" && out[1].ip == "10.0.0.1" && out[1].tcp_port == 7001 &&
          out[1].age_ms == 4321);
    CHECK(encode_peers_request("abc", 7000).substr(0, 1) == std::string(1, '\x04'));
    CHECK(encode_tcp_hello("abc", 7000).substr(0, 1) == std::string(1, '\x05'));

    auto with = [](const GossipEntry& e) { return encode_peers_reply({e}); };
    const std::string good = with({"B", "10.0.0.2", 7002, 0});
    CHECK_THROWS(std::runtime_error, decode_peers_reply(""));
    CHECK_THROWS(std::runtime_error, decode_peers_reply("\x03nope"));                 // error status
    CHECK_THROWS(std::runtime_error, decode_peers_reply(good + "x"));                 // extra byte
    CHECK_THROWS(std::runtime_error, decode_peers_reply(good.substr(0, good.size() - 1)));  // truncated
    CHECK_THROWS(std::runtime_error, decode_peers_reply(with({"bad id", "10.0.0.2", 7002, 0})));
    CHECK_THROWS(std::runtime_error, decode_peers_reply(with({"B", "not-an-ip", 7002, 0})));
    CHECK_THROWS(std::runtime_error, decode_peers_reply(with({"B", "10.0.0.2", 0, 0})));
    ByteWriter huge;  // claims 1,000,000 entries
    huge.u8(0);
    huge.u32(1000000);
    CHECK_THROWS(std::runtime_error, decode_peers_reply(huge.data()));
}

static void test_resolve_interface() {
    CHECK(resolve_interface_address("192.168.7.9") == "192.168.7.9");
    CHECK(resolve_interface_address("lo") == "127.0.0.1" || resolve_interface_address("lo0") == "127.0.0.1");
    CHECK_THROWS(std::runtime_error, resolve_interface_address("no-such-iface0"));
    for (const auto& b : broadcast_addresses()) CHECK(b.substr(0, 4) != "127.");
    CHECK(broadcast_addresses("no-such-iface0").empty());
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
    bool saw(Kind k, const std::string& id) { return count(k, id) > 0; }
    int count(Kind k, const std::string& id) {
        std::lock_guard<std::mutex> lock(mu);
        int n = 0;
        for (const auto& e : events) n += (e.kind == k && e.peer.peer_id == id) ? 1 : 0;
        return n;
    }
    bool saw_via(const std::string& id, FoundVia via) {
        std::lock_guard<std::mutex> lock(mu);
        for (const auto& e : events)
            if (e.kind == Kind::Discovered && e.peer.peer_id == id && e.peer.via == via) return true;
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
    // Every HELLO is sent by multicast AND broadcast, many times over: still
    // exactly one "discovered" event per peer.
    std::this_thread::sleep_for(600ms);
    CHECK(ra.count(Kind::Discovered, "peerB") == 1 && ra.count(Kind::Discovered, "peerC") == 1);
    CHECK(rb.count(Kind::Discovered, "peerA") == 1 && rc.count(Kind::Discovered, "peerA") == 1);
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

static void test_real_broadcast() {
    // Multicast switched OFF: peers must find each other by subnet broadcast alone.
    if (broadcast_addresses().empty()) {
        std::cout << "SKIPPED broadcast test: no broadcast-capable network interface\n";
        return;
    }
    DiscoveryConfig cfg;
    cfg.port = static_cast<std::uint16_t>(21000 + ::getpid() % 20000);
    cfg.hello_interval = 200ms;
    cfg.peer_timeout = 1000ms;
    cfg.multicast = false;

    Recorder ra, rb, rc;
    Discovery a(cfg, "bcastA", 7001, std::ref(ra));
    Discovery b(cfg, "bcastB", 7002, std::ref(rb));
    Discovery c(cfg, "bcastC", 7003, std::ref(rc));
    a.start();
    b.start();
    c.start();
    CHECK(!a.broadcast_targets().empty());
    CHECK(wait_until([&] { return a.peers().size() == 2 && b.peers().size() == 2 && c.peers().size() == 2; }, 3s));
    CHECK(ra.saw_via("bcastB", FoundVia::Broadcast) && ra.saw_via("bcastC", FoundVia::Broadcast));
    CHECK(rb.saw_via("bcastA", FoundVia::Broadcast));
    for (const auto& p : a.peers()) CHECK(p.via == FoundVia::Broadcast);

    // BYE by broadcast: dropped at once.
    const auto t = std::chrono::steady_clock::now();
    b.stop();
    CHECK(wait_until([&] { return ra.saw(Kind::Left, "bcastB") && rc.saw(Kind::Left, "bcastB"); }, 2s));
    CHECK(std::chrono::steady_clock::now() - t < 800ms);
    a.stop();
    c.stop();
}

int main() {
    test_packet_round_trip();
    test_malformed_packets();
    test_table_with_fake_clock();
    test_duplicate_hellos();
    test_gossip_ages();
    test_peers_reply_encoding();
    test_resolve_interface();
    test_real_multicast();
    test_real_broadcast();
    if (g_failures == 0) std::cout << "All discovery tests passed\n";
    return g_failures == 0 ? 0 : 1;
}
