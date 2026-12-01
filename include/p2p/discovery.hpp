#pragma once
// Automatic peer discovery: no tracker needed. Three ways to find peers:
//
// 1) UDP multicast (default): every peer joins group 239.255.42.99, UDP port
//    9099, and sends a HELLO every 3 s. Everyone in the group receives it,
//    takes the sender's IP from the packet, and records "peer X is at
//    IP:tcp_port, seen now". A peer silent for 10 s is dropped; a peer that
//    quits sends BYE so it is dropped at once.
// 2) UDP broadcast (fallback, on by default): every HELLO and BYE is ALSO sent
//    to each interface's subnet broadcast address (e.g. 192.168.1.255), for
//    networks that drop multicast but pass broadcast. A peer usually gets
//    both copies; the table is keyed by peer_id, so it counts as one peer.
// 3) connect (fallback for when multicast AND broadcast are blocked, or the
//    peers are on different subnets): "--connect ip:port" or the "connect"
//    command asks one known peer over TCP for its whole peer table
//    (PEERS_REQ), adds everyone, and greets each newcomer with a TCP HELLO
//    so they learn about us too. Every 10 s we re-ask a random known peer,
//    so news keeps spreading (gossip) and everyone ends up knowing everyone.
//
// [CN] UDP datagram format (one HELLO or BYE per packet, big-endian):
//   [magic "P2PD":4][version=1:u8][type:u8 1=HELLO 2=BYE][peer_id:str][tcp_port:u16]
// Anything else (wrong magic/version/type, bad length, bad peer_id, port 0,
// extra bytes) is ignored and counted as malformed.
//
// [CN] TCP messages, sent to a peer's normal TCP port (one frame each):
//   PEERS_REQ [4][peer_id:str][tcp_port:u16]  "I am peer_id; who do you know?"
//     reply   [0][count:u32] count x [peer_id:str][ip:str][tcp_port:u16][age_ms:u32]
//             (first entry = the responder itself, age 0)
//   HELLO     [5][peer_id:str][tcp_port:u16]  "I exist, my server is on tcp_port"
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

#include "p2p/socket.hpp"

namespace p2p {

using DiscoveryClock = std::chrono::steady_clock;

struct DiscoveryConfig {
    std::string group = "239.255.42.99";  // 239.255.0.0/16 = "organisation-local" multicast
    std::uint16_t port = 9099;
    std::string iface;  // interface name ("eth0", "en0") or its IPv4 address; empty = OS default
    std::chrono::milliseconds hello_interval{3000};
    std::chrono::milliseconds peer_timeout{10000};
    std::chrono::milliseconds sync_interval{10000};  // re-ask a random peer for its table
    int ttl = 1;  // 1 = never leave the local network segment
    bool multicast = true;  // send/receive on the multicast group
    bool broadcast = true;  // also send/receive on subnet broadcast addresses
};

// How a peer was first found (shown in the [E2] log lines and "peers").
enum class FoundVia : std::uint8_t { Multicast, Broadcast, Connect };
const char* to_string(FoundVia via);

enum class DiscoveryType : std::uint8_t { Hello = 1, Bye = 2 };

struct DiscoveryPacket {
    DiscoveryType type = DiscoveryType::Hello;
    std::string peer_id;
    std::uint16_t tcp_port = 0;
};

std::string encode_discovery_packet(const DiscoveryPacket& p);
// Strict validation; returns false for anything malformed.
bool decode_discovery_packet(const std::string& datagram, DiscoveryPacket& out);
bool valid_peer_id(const std::string& id);

struct DiscoveredPeer {
    std::string peer_id;
    std::string ip;           // from the UDP packet's source / the TCP connection
    std::uint16_t tcp_port = 0;
    DiscoveryClock::time_point last_seen;  // last sign of life (direct or via gossip)
    FoundVia via = FoundVia::Multicast;    // how we first found it
    std::string learned_from;              // via Connect: whose peer list named it ("" = it contacted us / we contacted it)
    DiscoveryClock::time_point last_udp{}; // last HELLO received over UDP (epoch = never)
    std::string udp_ip;                    // source IP of that HELLO (a BYE must come from it)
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
std::string encode_peers_reply(const std::vector<GossipEntry>& entries);
// Throws std::runtime_error for a malformed reply (bad id, bad IP, port 0,
// too many entries, truncated, extra bytes, error status).
std::vector<GossipEntry> decode_peers_reply(const std::string& reply);

// The table of known peers. Thread-safe. Times are passed in so tests can
// fast-forward the clock instead of waiting 10 s.
class PeerTable {
public:
    PeerTable(std::string self_id, std::chrono::milliseconds timeout);

    // Apply one received datagram from `from_ip`, which arrived via `via`
    // (Multicast or Broadcast). Returns an event if the table changed in an
    // interesting way (new peer, peer left). A duplicate (same HELLO over
    // the other channel) only refreshes the entry.
    std::optional<DiscoveryEvent> on_packet(const std::string& datagram, const std::string& from_ip,
                                            DiscoveryClock::time_point now,
                                            FoundVia via = FoundVia::Multicast);
    // Direct TCP contact from/with a peer (HELLO, PEERS_REQ, or the
    // responder of our PEERS_REQ). Invalid id/port is ignored.
    std::optional<DiscoveryEvent> on_contact(const std::string& peer_id, const std::string& ip,
                                             std::uint16_t tcp_port, DiscoveryClock::time_point now);
    // Merge a peer list received from `learned_from`. Returns Discovered
    // events for peers that were new to us.
    std::vector<DiscoveryEvent> on_gossip(const std::vector<GossipEntry>& entries,
                                          const std::string& learned_from, DiscoveryClock::time_point now);
    // Drop peers silent for longer than the timeout.
    std::vector<DiscoveryEvent> expire(DiscoveryClock::time_point now);

    // Our table as a PEERS_REQ reply (without ourselves).
    std::vector<GossipEntry> gossip(DiscoveryClock::time_point now) const;
    std::vector<DiscoveredPeer> peers() const;  // sorted by (ip, port)
    std::uint64_t malformed() const { return malformed_; }

private:
    std::optional<DiscoveryEvent> touch(const std::string& peer_id, const std::string& ip, std::uint16_t tcp_port,
                                        DiscoveryClock::time_point now, FoundVia via);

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
    std::atomic<std::uint64_t> malformed_{0};
};

// Resolve --iface: an IPv4 address is returned as is; an interface name
// ("eth0", "en0") is looked up with getifaddrs(). Throws if not found.
std::string resolve_interface_address(const std::string& iface);

// [CN] Subnet broadcast addresses (address | ~netmask, e.g. 192.168.1.255)
// of every IPv4 interface that is up, supports broadcast and is not
// loopback. With `iface` (name or IPv4 address) only that interface.
// May be empty (e.g. a machine with only loopback, or only /32 VPN links).
std::vector<std::string> broadcast_addresses(const std::string& iface = "");

// Result of a "connect": who answered, and how many peers were new.
struct ConnectResult {
    std::string peer_id;  // the peer we connected to
    std::size_t learned = 0;
};

// The running discovery service:
//  - the UDP thread sends HELLO every hello_interval (multicast + broadcast),
//    receives HELLO/BYE from others, and expires silent peers;
//  - the sync thread re-asks a random peer for its table every
//    sync_interval, and sends a TCP HELLO (keep-alive) to peers it has not
//    heard over UDP lately (they can't hear our UDP either, probably).
class Discovery {
public:
    using EventHandler = std::function<void(const DiscoveryEvent&)>;

    Discovery(DiscoveryConfig cfg, std::string peer_id, std::uint16_t tcp_port, EventHandler on_event);
    ~Discovery();
    Discovery(const Discovery&) = delete;
    Discovery& operator=(const Discovery&) = delete;

    // Open the UDP socket (if multicast or broadcast is on), join the
    // group, start the threads. Throws if the socket can't be set up.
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

    // Answer a PEERS_REQ or HELLO that arrived on our TCP server. Returns
    // nothing if `request` is not a discovery message (let PieceServer
    // answer it). from_ip = the requester's IP; local_ip = ours on that
    // connection.
    std::optional<std::string> handle_tcp(const std::string& request, const std::string& from_ip,
                                          const std::string& local_ip);

    std::vector<DiscoveredPeer> peers() const { return table_.peers(); }
    std::uint64_t malformed_packets() const { return table_.malformed(); }
    const std::vector<std::string>& broadcast_targets() const { return broadcast_; }

private:
    void udp_loop();
    void sync_loop();
    void send(DiscoveryType type);
    void emit(const std::vector<DiscoveryEvent>& events);
    void greet(const std::vector<DiscoveredPeer>& peers);  // TCP HELLO, in parallel

    DiscoveryConfig cfg_;
    std::string peer_id_;
    std::uint16_t tcp_port_;
    EventHandler on_event_;
    PeerTable table_;
    Socket sock_;  // UDP; invalid when both multicast and broadcast are off
    std::vector<std::string> broadcast_;
    std::thread udp_thread_, sync_thread_;
    std::atomic<bool> running_{false};

    std::mutex sync_mu_;
    std::condition_variable sync_cv_;  // wakes the sync thread on stop()
    std::vector<std::pair<std::string, std::uint16_t>> bootstrap_;  // guarded by sync_mu_
};

}  // namespace p2p
