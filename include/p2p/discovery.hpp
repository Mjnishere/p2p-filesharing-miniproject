#pragma once
// Automatic peer discovery with UDP multicast: no tracker needed.
//
// Every peer joins the multicast group 239.255.42.99, UDP port 9099, and
// sends a HELLO every 3 s. Everyone in the group receives it, takes the
// sender's IP from the packet, and records "peer X is at IP:tcp_port, seen
// now". A peer silent for 10 s is dropped; a peer that quits sends BYE so
// it is dropped at once.
//
// [CN] Datagram format (one HELLO or BYE per UDP packet, big-endian):
//   [magic "P2PD":4][version=1:u8][type:u8 1=HELLO 2=BYE][peer_id:str][tcp_port:u16]
// Anything else (wrong magic/version/type, bad length, bad peer_id, port 0,
// extra bytes) is ignored and counted as malformed.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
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
    int ttl = 1;  // 1 = never leave the local network segment
};

enum class DiscoveryType : std::uint8_t { Hello = 1, Bye = 2 };

struct DiscoveryPacket {
    DiscoveryType type = DiscoveryType::Hello;
    std::string peer_id;
    std::uint16_t tcp_port = 0;
};

std::string encode_discovery_packet(const DiscoveryPacket& p);
// Strict validation; returns false for anything malformed.
bool decode_discovery_packet(const std::string& datagram, DiscoveryPacket& out);

struct DiscoveredPeer {
    std::string peer_id;
    std::string ip;           // taken from the UDP packet's source address
    std::uint16_t tcp_port = 0;
    DiscoveryClock::time_point last_seen;
};

struct DiscoveryEvent {
    enum class Kind { Discovered, Left, TimedOut };
    Kind kind;
    DiscoveredPeer peer;
};

// The table of known peers. Thread-safe. Times are passed in so tests can
// fast-forward the clock instead of waiting 10 s.
class PeerTable {
public:
    PeerTable(std::string self_id, std::chrono::milliseconds timeout);

    // Apply one received datagram from `from_ip`. Returns an event if the
    // table changed in an interesting way (new peer, peer left).
    std::optional<DiscoveryEvent> on_packet(const std::string& datagram, const std::string& from_ip,
                                            DiscoveryClock::time_point now);
    // Drop peers silent for longer than the timeout.
    std::vector<DiscoveryEvent> expire(DiscoveryClock::time_point now);
    std::vector<DiscoveredPeer> peers() const;  // sorted by (ip, port)
    std::uint64_t malformed() const { return malformed_; }

private:
    const std::string self_id_;
    const std::chrono::milliseconds timeout_;
    // [DS][OS] Hash map peer_id -> peer, guarded by a mutex: the discovery
    // thread writes it while command threads read it.
    mutable std::mutex mu_;
    std::unordered_map<std::string, DiscoveredPeer> peers_;
    std::atomic<std::uint64_t> malformed_{0};
};

// Resolve --iface: an IPv4 address is returned as is; an interface name
// ("eth0", "en0") is looked up with getifaddrs(). Throws if not found.
std::string resolve_interface_address(const std::string& iface);

// The running discovery service: one background thread that sends HELLO
// every hello_interval, receives HELLO/BYE from others, and expires peers.
class Discovery {
public:
    using EventHandler = std::function<void(const DiscoveryEvent&)>;

    Discovery(DiscoveryConfig cfg, std::string peer_id, std::uint16_t tcp_port, EventHandler on_event);
    ~Discovery();
    Discovery(const Discovery&) = delete;
    Discovery& operator=(const Discovery&) = delete;

    // Open the UDP socket, join the group, start the thread. Throws if the
    // socket can't be set up (e.g. no multicast-capable interface).
    void start();
    // Stop the thread. send_bye = false simulates a crash (tests).
    void stop(bool send_bye = true);

    std::vector<DiscoveredPeer> peers() const { return table_.peers(); }
    std::uint64_t malformed_packets() const { return table_.malformed(); }

private:
    void loop();
    void send(DiscoveryType type);

    DiscoveryConfig cfg_;
    std::string peer_id_;
    std::uint16_t tcp_port_;
    EventHandler on_event_;
    PeerTable table_;
    Socket sock_;
    std::thread thread_;
    std::atomic<bool> running_{false};
};

}  // namespace p2p
