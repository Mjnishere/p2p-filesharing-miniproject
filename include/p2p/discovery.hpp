#pragma once
// Automatic peer discovery over TCP only: no tracker, no UDP. Two ways to
// find peers:
//
// 1) TCP sweep (default; replaces the old UDP broadcast/multicast): TCP
//    cannot broadcast, so a peer "broadcasts" by knocking on every door
//    itself. It lists every host address of each local IPv4 subnet (e.g.
//    192.168.1.1 .. 192.168.1.254) plus 127.0.0.1, and tries a TCP connect to
//    each of them on a small range of peer ports (default 6881-6890). Hundreds
//    of non-blocking connects run at once with a short timeout, so a /24 is
//    swept in a few seconds. Every address that accepts gets a PEERS_REQ: the
//    reply names the peer and everyone it knows, and the request tells it
//    about us, so discovery is mutual. The sweep runs at start and again
//    every sweep_interval (to heal splits).
// 2) connect (for peers on other subnets, or with the sweep switched off):
//    "--connect ip:port" or the "connect" command asks one known peer for its
//    whole peer table (PEERS_REQ), adds everyone, and greets each newcomer
//    with a TCP HELLO so they learn about us too. Every 10 s we re-ask a
//    random known peer, so news keeps spreading (gossip).
//
// Liveness: every hello_interval each peer sends a TCP HELLO to every peer it
// knows (keep-alive). A peer silent for peer_timeout is dropped; a peer that
// quits sends a TCP BYE to everyone it knows so it is dropped at once.
//
// [CN] TCP messages, sent to a peer's normal TCP port (one frame each):
//   PEERS_REQ [4][peer_id:str][tcp_port:u16]  "I am peer_id; who do you know?"
//     reply   [0][count:u32] count x [peer_id:str][ip:str][tcp_port:u16][age_ms:u32]
//             (first entry = the responder itself, age 0)
//   HELLO     [5][peer_id:str][tcp_port:u16]  "I exist, my server is on tcp_port"
//     reply   [0]
//   BYE       [8][peer_id:str][tcp_port:u16]  "I am leaving"
//     reply   [0]

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "p2p/common.hpp"

namespace p2p {

using DiscoveryClock = std::chrono::steady_clock;

struct DiscoveryConfig {
    std::string iface;  // interface name ("eth0", "en0") or its IPv4 address; empty = all interfaces
    std::chrono::milliseconds hello_interval{3000};  // TCP keep-alive HELLO to every known peer
    std::chrono::milliseconds peer_timeout{10000};
    std::chrono::milliseconds sync_interval{10000};  // re-ask a random peer for its table
    // TCP sweep ("broadcast" done with TCP connects).
    bool sweep = true;
    std::uint16_t scan_port_first = kDefaultPort;      // peer ports probed on each host:
    std::uint16_t scan_port_last = kDefaultPort + 9;   //   first..last inclusive
    std::vector<std::string> sweep_hosts;  // hosts to probe; empty = local subnets + 127.0.0.1
    std::chrono::milliseconds sweep_interval{30000};
    std::chrono::milliseconds probe_timeout{300};  // per TCP connect attempt
    std::size_t probe_parallel = 256;               // connects in flight at once
};

// How a peer was first found (shown in the [E2] log lines and "peers").
enum class FoundVia : std::uint8_t { Sweep, Connect };
const char* to_string(FoundVia via);

bool valid_peer_id(const std::string& id);

struct DiscoveredPeer {
    std::string peer_id;
    std::string ip;           // from the TCP connection
    std::uint16_t tcp_port = 0;
    DiscoveryClock::time_point last_seen;  // last sign of life (direct or via gossip)
    FoundVia via = FoundVia::Sweep;        // how we first found it
    std::string learned_from;              // second-hand: whose peer list named it ("" = direct contact)
    std::string contact_ip;                // IP of its last direct TCP contact (a BYE must come from it)
};

struct DiscoveryEvent {
    enum class Kind { Discovered, Left, TimedOut };
    Kind kind;
    DiscoveredPeer peer;
};

// One line of a PEERS_REQ reply. age_ms = how long ago the sender last had
// a sign of life from that peer. Ages, not "alive" flags, are passed on, so
// a dead peer can't be kept alive by peers repeating it to each other: its
// age only grows, and it times out everywhere.
struct GossipEntry {
    std::string peer_id;
    std::string ip;
    std::uint16_t tcp_port = 0;
    std::uint32_t age_ms = 0;
};

std::string encode_peers_request(const std::string& peer_id, std::uint16_t tcp_port);
std::string encode_tcp_hello(const std::string& peer_id, std::uint16_t tcp_port);
std::string encode_tcp_bye(const std::string& peer_id, std::uint16_t tcp_port);
std::string encode_peers_reply(const std::vector<GossipEntry>& entries);
// Throws std::runtime_error for a malformed reply (bad id, bad IP, port 0,
// too many entries, truncated, extra bytes, error status).
std::vector<GossipEntry> decode_peers_reply(const std::string& reply);

// The table of known peers. Thread-safe. Times are passed in so tests can
// fast-forward the clock instead of waiting 10 s.
class PeerTable {
public:
    PeerTable(std::string self_id, std::chrono::milliseconds timeout);

    // Direct TCP contact from/with a peer: found by our sweep (via Sweep), or
    // a HELLO / PEERS_REQ / reply to our PEERS_REQ (via Connect). Invalid
    // id/ip/port is ignored. Returns an event for a new peer.
    std::optional<DiscoveryEvent> on_contact(const std::string& peer_id, const std::string& ip,
                                             std::uint16_t tcp_port, DiscoveryClock::time_point now,
                                             FoundVia via = FoundVia::Connect);
    // A BYE from `from_ip`. Only the peer itself (its known or last contact
    // IP) may say goodbye for its ID.
    std::optional<DiscoveryEvent> on_bye(const std::string& peer_id, const std::string& from_ip,
                                         DiscoveryClock::time_point now);
    // Merge a peer list received from `learned_from`. Returns Discovered
    // events for peers that were new to us.
    std::vector<DiscoveryEvent> on_gossip(const std::vector<GossipEntry>& entries,
                                          const std::string& learned_from, DiscoveryClock::time_point now);
    // Drop peers silent for longer than the timeout.
    std::vector<DiscoveryEvent> expire(DiscoveryClock::time_point now);

    // Our table as a PEERS_REQ reply (without ourselves).
    std::vector<GossipEntry> gossip(DiscoveryClock::time_point now) const;
    std::vector<DiscoveredPeer> peers() const;  // sorted by (ip, port)

private:
    const std::string self_id_;
    const std::chrono::milliseconds timeout_;
    // [DS][OS] Hash map peer_id -> peer, guarded by a mutex: the discovery
    // threads write it while command threads read it.
    mutable std::mutex mu_;
    std::unordered_map<std::string, DiscoveredPeer> peers_;
    // [DS] "Tombstones": peer_id -> when we removed it (BYE or timeout).
    // Gossip about it that is older than that is ignored, so a peer that
    // just left is not re-added from someone else's slightly stale list.
    std::unordered_map<std::string, DiscoveryClock::time_point> removed_;
};

// Resolve --iface: an IPv4 address is returned as is; an interface name
// ("eth0", "en0") is looked up with getifaddrs(). Throws if not found.
std::string resolve_interface_address(const std::string& iface);

// [CN] The hosts a TCP sweep probes: 127.0.0.1 first (peers on this machine),
// then every host address of each IPv4 interface's subnet that is up and not
// loopback (192.168.1.23/24 -> 192.168.1.1 .. 192.168.1.254, without
// 192.168.1.23 itself). Subnets larger than /24 are narrowed to our own /24
// so a sweep stays a few hundred connects. With `iface` (name or IPv4
// address) only that interface. At most kMaxSweepHosts addresses.
constexpr std::size_t kMaxSweepHosts = 1024;
std::vector<std::string> sweep_hosts(const std::string& iface = "");

// [CN] Try a TCP connect to every target at once (non-blocking sockets +
// poll), at most `parallel` in flight, each given `timeout`. Returns the
// targets that accepted, in input order.
std::vector<std::pair<std::string, std::uint16_t>> probe_tcp(
    const std::vector<std::pair<std::string, std::uint16_t>>& targets, std::chrono::milliseconds timeout,
    std::size_t parallel);

// Result of a "connect": who answered, and how many peers were new.
struct ConnectResult {
    std::string peer_id;  // the peer we connected to
    std::size_t learned = 0;
};

// The running discovery service:
//  - the sweep thread probes the local subnets for peers over TCP at start
//    and every sweep_interval;
//  - the sync thread sends a TCP HELLO (keep-alive) to every known peer each
//    hello_interval, expires silent peers, and re-asks a random peer for its
//    table every sync_interval.
class Discovery {
public:
    using EventHandler = std::function<void(const DiscoveryEvent&)>;

    Discovery(DiscoveryConfig cfg, std::string peer_id, std::uint16_t tcp_port, EventHandler on_event);
    ~Discovery();
    Discovery(const Discovery&) = delete;
    Discovery& operator=(const Discovery&) = delete;

    // Work out the sweep targets and start the threads. Throws if --iface
    // names no interface.
    void start();
    // Stop the threads. send_bye = false simulates a crash (tests).
    void stop(bool send_bye = true);

    // Ask the peer at host:port for its peer table (PEERS_REQ), add everyone
    // and say HELLO to each newcomer. On success the address is remembered
    // (see remember()). Throws on network/protocol errors.
    ConnectResult connect(const std::string& host, std::uint16_t port);
    // Remember host:port to retry whenever we know no peers (for --connect
    // targets that are not up yet).
    void remember(const std::string& host, std::uint16_t port);

    // Answer a PEERS_REQ, HELLO or BYE that arrived on our TCP server.
    // Returns nothing if `request` is not a discovery message (let
    // PieceServer answer it). from_ip = the requester's IP; local_ip = ours
    // on that connection.
    std::optional<std::string> handle_tcp(const std::string& request, const std::string& from_ip,
                                          const std::string& local_ip);

    std::vector<DiscoveredPeer> peers() const { return table_.peers(); }
    std::uint64_t malformed_messages() const { return malformed_; }
    const std::vector<std::string>& sweep_targets() const { return sweep_hosts_; }
    // Run one sweep now (blocking). Returns the number of new peers.
    std::size_t sweep_once();

private:
    ConnectResult ask(const std::string& host, std::uint16_t port, FoundVia via, bool remember_addr);
    void sweep_loop();
    void sync_loop();
    void emit(const std::vector<DiscoveryEvent>& events);
    // Send one id+port message (HELLO or BYE) to each peer, in parallel.
    void tell(const std::vector<DiscoveredPeer>& peers, const std::string& message);

    DiscoveryConfig cfg_;
    std::string peer_id_;
    std::uint16_t tcp_port_;
    EventHandler on_event_;
    PeerTable table_;
    std::vector<std::string> sweep_hosts_;
    std::vector<std::string> own_ips_;  // our addresses, skipped together with tcp_port_
    std::thread sweep_thread_, sync_thread_;
    std::atomic<bool> running_{false};
    std::atomic<std::uint64_t> malformed_{0};

    std::mutex sync_mu_;
    std::condition_variable sync_cv_;  // wakes both threads on stop()
    std::vector<std::pair<std::string, std::uint16_t>> bootstrap_;  // guarded by sync_mu_
};

}  // namespace p2p
