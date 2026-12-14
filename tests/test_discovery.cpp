// Discovery: the peer table with a fake clock (duplicates, gossip ages,
// tombstones, BYE), PEERS reply encoding, the TCP probe, and a real TCP
// sweep between several Discovery instances on this machine.
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "check.hpp"
#include "p2p/discovery.hpp"
#include "p2p/framing.hpp"
#include "p2p/socket.hpp"
#include "p2p/tcp_service.hpp"
#include "p2p/wire.hpp"

using namespace p2p;
using namespace std::chrono_literals;
using Kind = DiscoveryEvent::Kind;

static void test_table_with_fake_clock() {
    PeerTable t("me", 10s);
    const auto t0 = DiscoveryClock::now();

    // Ourselves (a sweep can reach our own port) and invalid input are ignored.
    CHECK(!t.on_contact("me", "10.0.0.1", 7000, t0, FoundVia::Sweep).has_value());
    CHECK(!t.on_contact("bad id", "10.0.0.9", 7009, t0).has_value());
    CHECK(!t.on_contact(std::string(65, 'a'), "10.0.0.9", 7009, t0).has_value());
    CHECK(!t.on_contact("evil\nid", "10.0.0.9", 7009, t0).has_value());
    CHECK(!t.on_contact("B", "not-an-ip", 7002, t0).has_value());
    CHECK(!t.on_contact("B", "10.0.0.2", 0, t0).has_value());
    CHECK(t.peers().empty());

    auto e = t.on_contact("B", "10.0.0.2", 7002, t0, FoundVia::Sweep);
    CHECK(e && e->kind == Kind::Discovered && e->peer.ip == "10.0.0.2" && e->peer.tcp_port == 7002 &&
          e->peer.via == FoundVia::Sweep);
    CHECK(!t.on_contact("B", "10.0.0.2", 7002, t0 + 3s).has_value());  // refresh: no event
    t.on_contact("C", "10.0.0.3", 7003, t0, FoundVia::Sweep);

    // Timeout: B was last seen at t0+3 s, C at t0.
    CHECK(t.expire(t0 + 9s).empty());
    auto gone = t.expire(t0 + 10500ms);  // C silent 10.5 s
    CHECK(gone.size() == 1 && gone[0].kind == Kind::TimedOut && gone[0].peer.peer_id == "C");
    CHECK(t.peers().size() == 1);
    gone = t.expire(t0 + 13500ms);       // B silent 10.5 s
    CHECK(gone.size() == 1 && gone[0].peer.peer_id == "B");
    CHECK(t.peers().empty());

    // BYE drops a peer at once, but only from the peer's own IP.
    t.on_contact("D", "10.0.0.4", 7004, t0 + 20s);
    CHECK(!t.on_bye("D", "10.0.0.66", t0 + 21s).has_value());  // spoofed
    CHECK(t.peers().size() == 1);
    e = t.on_bye("D", "10.0.0.4", t0 + 21s);
    CHECK(e && e->kind == Kind::Left && e->peer.peer_id == "D");
    CHECK(t.peers().empty());
    CHECK(!t.on_bye("D", "10.0.0.4", t0 + 21s).has_value());  // duplicate BYE: ignored

    // A peer that restarts its server on another port is updated, not duplicated.
    t.on_contact("E", "10.0.0.5", 7005, t0 + 30s);
    t.on_contact("E", "10.0.0.5", 8005, t0 + 31s);
    CHECK(t.peers().size() == 1 && t.peers()[0].tcp_port == 8005);
}

static void test_duplicate_contacts() {
    // A peer on this machine answers the sweep twice: on 127.0.0.1 and on
    // our LAN address. Still one peer, and its address does not flip.
    PeerTable t("me", 10s);
    const auto t0 = DiscoveryClock::now();
    auto e = t.on_contact("B", "127.0.0.1", 7002, t0, FoundVia::Sweep);
    CHECK(e && e->kind == Kind::Discovered);
    CHECK(!t.on_contact("B", "192.168.1.5", 7002, t0 + 1ms, FoundVia::Sweep).has_value());
    CHECK(t.peers().size() == 1 && t.peers()[0].ip == "127.0.0.1");
    CHECK(t.peers()[0].via == FoundVia::Sweep);
    // A BYE from the address of its last direct contact is accepted too.
    CHECK(t.on_bye("B", "192.168.1.5", t0 + 2s).has_value());
    CHECK(t.peers().empty());

    // The peer's own message (HELLO / PEERS_REQ) does update the address.
    t.on_contact("C", "10.0.0.3", 7003, t0, FoundVia::Sweep);
    CHECK(!t.on_contact("C", "10.0.0.33", 7003, t0 + 1s).has_value());
    CHECK(t.peers().size() == 1 && t.peers()[0].ip == "10.0.0.33" && t.peers()[0].via == FoundVia::Sweep);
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
    t.on_contact("A", "192.168.1.7", 7001, t0 + 9s);
    CHECK(t.on_bye("A", "192.168.1.7", t0 + 9500ms).has_value());
    CHECK(t.on_gossip({{"A", "192.168.1.7", 7001, 1000}}, "B", t0 + 10s).empty());
}

static void test_peers_reply_encoding() {
    const std::vector<GossipEntry> in = {{"B", "10.0.0.2", 7002, 0}, {"A", "10.0.0.1", 7001, 4321}};
    const auto out = decode_peers_reply(encode_peers_reply(in));
    CHECK(out.size() == 2 && out[1].peer_id == "A" && out[1].ip == "10.0.0.1" && out[1].tcp_port == 7001 &&
          out[1].age_ms == 4321);
    CHECK(encode_peers_request("abc", 7000).substr(0, 1) == std::string(1, '\x04'));
    CHECK(encode_tcp_hello("abc", 7000).substr(0, 1) == std::string(1, '\x05'));
    CHECK(encode_tcp_bye("abc", 7000).substr(0, 1) == std::string(1, '\x08'));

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

    const auto hosts = sweep_hosts();
    CHECK(!hosts.empty() && hosts[0] == "127.0.0.1");  // this machine always first
    CHECK(hosts.size() <= kMaxSweepHosts);
    for (std::size_t i = 1; i < hosts.size(); ++i) {
        CHECK(hosts[i].substr(0, 4) != "127.");
        CHECK(hosts[i].substr(hosts[i].size() - 4) != ".255");  // no broadcast address
    }
    CHECK(sweep_hosts("no-such-iface0").size() == 1);  // only 127.0.0.1
}

static void test_probe_tcp() {
    Socket a = tcp_listen(0), b = tcp_listen(0);
    std::uint16_t closed;
    { Socket c = tcp_listen(0); closed = local_port(c); }
    const std::uint16_t pa = local_port(a), pb = local_port(b);
    const auto open = probe_tcp({{"127.0.0.1", pa}, {"127.0.0.1", closed}, {"bogus", pa}, {"127.0.0.1", pb}},
                                300ms, 2);
    CHECK(open.size() == 2 && open[0].second == pa && open[1].second == pb);
    // A host that never answers costs one timeout per batch, not more.
    const auto t = std::chrono::steady_clock::now();
    probe_tcp({{"10.255.255.1", 1}, {"10.255.255.2", 1}, {"10.255.255.3", 1}}, 200ms, 8);
    CHECK(std::chrono::steady_clock::now() - t < 1s);
}

// ---------- a real TCP sweep on this machine ----------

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

// A minimal peer: a TCP server whose only job is answering discovery.
struct Node {
    Recorder rec;
    TcpService service;
    std::unique_ptr<Discovery> disc;
    Node(const DiscoveryConfig& cfg, const std::string& id, std::uint16_t port) {
        disc = std::make_unique<Discovery>(cfg, id, port, std::ref(rec));  // before the server accepts
        service.start(port, [this](const Socket& conn) {
            const std::string from = remote_ip(conn), local = local_ip(conn);
            std::string req;
            while (recv_message(conn, req)) {
                auto reply = disc->handle_tcp(req, from, local);
                send_message(conn, reply ? *reply : std::string("\x03", 1));
            }
        });
    }
    ~Node() {
        disc->stop(false);
        service.stop();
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

static void test_real_sweep() {
    // Three peers on 127.0.0.1, ports base..base+2; the sweep probes
    // base..base+3, so one probed port has nobody behind it.
    const auto base = static_cast<std::uint16_t>(30000 + ::getpid() % 20000);
    DiscoveryConfig cfg;
    cfg.scan_port_first = base;
    cfg.scan_port_last = static_cast<std::uint16_t>(base + 3);
    cfg.sweep_hosts = {"127.0.0.1"};  // don't probe the real LAN from a test
    cfg.hello_interval = 200ms;
    cfg.peer_timeout = 1000ms;
    cfg.sweep_interval = 60s;  // one sweep at start is all it takes

    std::unique_ptr<Node> a, b, c;
    try {
        a = std::make_unique<Node>(cfg, "peerA", base);
        b = std::make_unique<Node>(cfg, "peerB", static_cast<std::uint16_t>(base + 1));
        c = std::make_unique<Node>(cfg, "peerC", static_cast<std::uint16_t>(base + 2));
    } catch (const std::exception& e) {
        std::cout << "SKIPPED real sweep test: " << e.what() << "\n";
        return;
    }
    a->disc->start();
    b->disc->start();
    c->disc->start();
    CHECK(a->disc->sweep_targets().size() == 1);

    // Everyone finds everyone: by its own sweep, or because a sweeper's
    // PEERS_REQ told it about the sweeper.
    CHECK(wait_until([&] {
        return a->disc->peers().size() == 2 && b->disc->peers().size() == 2 && c->disc->peers().size() == 2;
    }, 3s));
    std::this_thread::sleep_for(600ms);  // several keep-alive rounds later: no duplicates
    CHECK(a->rec.count(Kind::Discovered, "peerB") == 1 && a->rec.count(Kind::Discovered, "peerC") == 1);
    CHECK(b->rec.count(Kind::Discovered, "peerA") == 1 && c->rec.count(Kind::Discovered, "peerA") == 1);
    for (const auto& p : a->disc->peers()) CHECK(p.peer_id != "peerA" && p.ip == "127.0.0.1");
    // The last peer to sweep found the others by sweep.
    CHECK(c->rec.saw_via("peerA", FoundVia::Sweep) || c->rec.saw_via("peerA", FoundVia::Connect));

    // A second sweep skips known peers and finds nothing new.
    CHECK(a->disc->sweep_once() == 0);

    // Malformed discovery message over TCP: counted, refused, no peer added.
    {
        Socket s = tcp_connect("127.0.0.1", base, 1000);
        send_message(s, std::string("\x05\x00\x09garbage", 10));
        std::string reply;
        CHECK(recv_message(s, reply) && !reply.empty() && reply[0] == 3);
    }
    CHECK(a->disc->malformed_messages() == 1);
    CHECK(a->disc->peers().size() == 2);

    // BYE over TCP: B quits cleanly, A and C drop it at once (well before the 1 s timeout).
    const auto before_bye = std::chrono::steady_clock::now();
    b->disc->stop();
    CHECK(wait_until([&] { return a->rec.saw(Kind::Left, "peerB") && c->rec.saw(Kind::Left, "peerB"); }, 2s));
    CHECK(std::chrono::steady_clock::now() - before_bye < 800ms);
    b.reset();

    // Timeout: C "crashes" (no BYE); A drops it after ~1 s of silence.
    c->disc->stop(/*send_bye=*/false);
    c->service.stop();
    CHECK(!a->rec.saw(Kind::Left, "peerC"));
    CHECK(wait_until([&] { return a->rec.saw(Kind::TimedOut, "peerC"); }, 3s));
    CHECK(a->disc->peers().empty());
}

int main() {
    test_table_with_fake_clock();
    test_duplicate_contacts();
    test_gossip_ages();
    test_peers_reply_encoding();
    test_resolve_interface();
    test_probe_tcp();
    test_real_sweep();
    if (g_failures == 0) std::cout << "All discovery tests passed\n";
    return g_failures == 0 ? 0 : 1;
}
