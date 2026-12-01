#include "p2p/discovery.hpp"

#include <arpa/inet.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/uio.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <iterator>
#include <random>
#include <stdexcept>
#include <utility>

#include "p2p/framing.hpp"
#include "p2p/piece_transfer.hpp"
#include "p2p/platform.hpp"
#include "p2p/wire.hpp"

namespace p2p {

namespace {

const std::string kMagic = "P2PD";
constexpr std::uint8_t kVersion = 1;
constexpr std::size_t kMaxDatagram = 128;  // a valid packet is at most 4+1+1+2+64+2 = 74 bytes
constexpr std::uint32_t kMaxGossipEntries = 4096;
constexpr int kTcpConnectTimeoutMs = 1500;
constexpr int kTcpIoTimeoutSeconds = 3;

[[noreturn]] void fail(const std::string& what) {
    throw std::runtime_error("discovery: " + what + ": " + std::strerror(errno));
}

bool valid_ipv4(const std::string& ip) {
    in_addr tmp{};
    return ::inet_pton(AF_INET, ip.c_str(), &tmp) == 1;
}

bool is_loopback(const std::string& ip) { return ip.compare(0, 4, "127.") == 0; }

std::string ok_reply() { return std::string(1, static_cast<char>(PieceStatus::Ok)); }
std::string bad_request(const std::string& why) {
    return std::string(1, static_cast<char>(PieceStatus::BadRequest)) + why;
}

std::string id_port_message(MessageType type, const std::string& peer_id, std::uint16_t tcp_port) {
    ByteWriter w;
    w.u8(static_cast<std::uint8_t>(type));
    w.str(peer_id);
    w.u16(tcp_port);
    return w.data();
}

}  // namespace

const char* to_string(FoundVia via) {
    switch (via) {
        case FoundVia::Multicast: return "multicast";
        case FoundVia::Broadcast: return "broadcast";
        case FoundVia::Connect: return "connect";
    }
    return "?";
}

bool valid_peer_id(const std::string& id) {
    if (id.empty() || id.size() > 64) return false;
    return std::all_of(id.begin(), id.end(), [](char c) {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '-' || c == '_';
    });
}

// ---------------- UDP packets ----------------

std::string encode_discovery_packet(const DiscoveryPacket& p) {
    ByteWriter w;
    for (char c : kMagic) w.u8(static_cast<std::uint8_t>(c));
    w.u8(kVersion);
    w.u8(static_cast<std::uint8_t>(p.type));
    w.str(p.peer_id);
    w.u16(p.tcp_port);
    return w.data();
}

bool decode_discovery_packet(const std::string& datagram, DiscoveryPacket& out) {
    // [CN] UDP gives no guarantees about who sends what: anyone on the LAN
    // can send any bytes to this group. Validate every field; never trust it.
    if (datagram.size() > kMaxDatagram) return false;
    try {
        ByteReader r(datagram);
        for (char c : kMagic)
            if (r.u8() != static_cast<std::uint8_t>(c)) return false;
        if (r.u8() != kVersion) return false;
        const std::uint8_t type = r.u8();
        if (type != static_cast<std::uint8_t>(DiscoveryType::Hello) &&
            type != static_cast<std::uint8_t>(DiscoveryType::Bye))
            return false;
        DiscoveryPacket p;
        p.type = static_cast<DiscoveryType>(type);
        p.peer_id = r.str();
        p.tcp_port = r.u16();
        r.expect_end();
        if (!valid_peer_id(p.peer_id) || p.tcp_port == 0) return false;
        out = std::move(p);
        return true;
    } catch (const std::exception&) {
        return false;  // truncated / extra bytes
    }
}

// ---------------- TCP messages ----------------

std::string encode_peers_request(const std::string& peer_id, std::uint16_t tcp_port) {
    return id_port_message(MessageType::PeersRequest, peer_id, tcp_port);
}

std::string encode_tcp_hello(const std::string& peer_id, std::uint16_t tcp_port) {
    return id_port_message(MessageType::Hello, peer_id, tcp_port);
}

std::string encode_peers_reply(const std::vector<GossipEntry>& entries) {
    ByteWriter w;
    w.u8(static_cast<std::uint8_t>(PieceStatus::Ok));
    w.u32(static_cast<std::uint32_t>(entries.size()));
    for (const GossipEntry& e : entries) {
        w.str(e.peer_id);
        w.str(e.ip);
        w.u16(e.tcp_port);
        w.u32(e.age_ms);
    }
    return w.data();
}

std::vector<GossipEntry> decode_peers_reply(const std::string& reply) {
    if (reply.empty()) throw std::runtime_error("empty PEERS reply");
    if (static_cast<std::uint8_t>(reply[0]) != static_cast<std::uint8_t>(PieceStatus::Ok))
        throw std::runtime_error("peer refused PEERS_REQ: " + reply.substr(1));
    const std::string body = reply.substr(1);
    ByteReader r(body);
    const std::uint32_t count = r.u32();
    if (count > kMaxGossipEntries) throw std::runtime_error("PEERS reply lists too many peers");
    std::vector<GossipEntry> out;  // [CN] never pre-allocate from a count the network sent
    for (std::uint32_t i = 0; i < count; ++i) {
        GossipEntry e;
        e.peer_id = r.str();
        e.ip = r.str();
        e.tcp_port = r.u16();
        e.age_ms = r.u32();
        if (!valid_peer_id(e.peer_id) || !valid_ipv4(e.ip) || e.tcp_port == 0)
            throw std::runtime_error("PEERS reply has a malformed entry");
        out.push_back(std::move(e));
    }
    r.expect_end();
    return out;
}

// ---------------- table ----------------

PeerTable::PeerTable(std::string self_id, std::chrono::milliseconds timeout)
    : self_id_(std::move(self_id)), timeout_(timeout) {}

std::optional<DiscoveryEvent> PeerTable::touch(const std::string& peer_id, const std::string& ip,
                                               std::uint16_t tcp_port, DiscoveryClock::time_point now,
                                               FoundVia via) {
    // Caller holds mu_. A direct sign of life: the peer itself spoke to us.
    removed_.erase(peer_id);
    const bool udp = via != FoundVia::Connect;
    auto it = peers_.find(peer_id);
    if (it == peers_.end()) {
        DiscoveredPeer peer;
        peer.peer_id = peer_id;
        peer.ip = ip;
        peer.tcp_port = tcp_port;
        peer.last_seen = now;
        peer.via = via;
        if (udp) {
            peer.last_udp = now;
            peer.udp_ip = ip;
        }
        peers_.emplace(peer_id, peer);
        return DiscoveryEvent{DiscoveryEvent::Kind::Discovered, peer};
    }
    // [DS] Duplicate (the same HELLO over multicast AND broadcast, or a
    // repeat over TCP): the key is peer_id, so it's the same entry, refreshed.
    DiscoveredPeer& p = it->second;
    p.last_seen = std::max(p.last_seen, now);
    if (udp) {
        p.last_udp = now;
        p.udp_ip = ip;
    }
    // Address changes are taken only from the channel the peer was found
    // on, so the two copies of a HELLO (which may come from two different
    // local interfaces) can't make the address flip back and forth. A peer
    // that moves (new DHCP lease) or restarts its server still updates it.
    // An address we only had second-hand (from someone's peer list) is
    // replaced by the one the peer itself just used.
    if (via == p.via || !p.learned_from.empty()) {
        p.ip = ip;
        p.tcp_port = tcp_port;
        p.learned_from.clear();
    }
    return std::nullopt;
}

std::optional<DiscoveryEvent> PeerTable::on_packet(const std::string& datagram, const std::string& from_ip,
                                                   DiscoveryClock::time_point now, FoundVia via) {
    DiscoveryPacket p;
    if (!decode_discovery_packet(datagram, p)) {
        ++malformed_;
        return std::nullopt;
    }
    if (p.peer_id == self_id_) return std::nullopt;  // our own HELLO, looped back

    std::lock_guard<std::mutex> lock(mu_);
    if (p.type == DiscoveryType::Bye) {
        // Only the peer itself (same IP) may say goodbye for its ID.
        auto it = peers_.find(p.peer_id);
        if (it == peers_.end() || (it->second.ip != from_ip && it->second.udp_ip != from_ip)) return std::nullopt;
        DiscoveryEvent e{DiscoveryEvent::Kind::Left, it->second};
        peers_.erase(it);
        removed_[p.peer_id] = now;
        return e;
    }
    return touch(p.peer_id, from_ip, p.tcp_port, now, via);
}

std::optional<DiscoveryEvent> PeerTable::on_contact(const std::string& peer_id, const std::string& ip,
                                                    std::uint16_t tcp_port, DiscoveryClock::time_point now) {
    if (peer_id == self_id_ || !valid_peer_id(peer_id) || tcp_port == 0 || !valid_ipv4(ip)) return std::nullopt;
    std::lock_guard<std::mutex> lock(mu_);
    return touch(peer_id, ip, tcp_port, now, FoundVia::Connect);
}

std::vector<DiscoveryEvent> PeerTable::on_gossip(const std::vector<GossipEntry>& entries,
                                                 const std::string& learned_from, DiscoveryClock::time_point now) {
    std::vector<DiscoveryEvent> out;
    std::lock_guard<std::mutex> lock(mu_);
    for (const GossipEntry& g : entries) {
        if (g.peer_id == self_id_ || !valid_peer_id(g.peer_id) || g.tcp_port == 0) continue;
        const std::chrono::milliseconds age(g.age_ms);
        if (age >= timeout_) continue;  // already too old to be alive
        // [CN] Second-hand news keeps its age: "B saw A 4 s ago" makes A's
        // last_seen = now - 4 s here, never "now". Without this, A, B and C
        // could keep a crashed peer alive forever by repeating it to each other.
        const DiscoveryClock::time_point seen = now - age;
        auto gone = removed_.find(g.peer_id);
        if (gone != removed_.end() && seen <= gone->second) continue;  // news from before it left

        auto it = peers_.find(g.peer_id);
        if (it == peers_.end()) {
            DiscoveredPeer peer;
            peer.peer_id = g.peer_id;
            peer.ip = g.ip;
            peer.tcp_port = g.tcp_port;
            peer.last_seen = seen;
            peer.via = FoundVia::Connect;
            peer.learned_from = learned_from;
            peers_.emplace(g.peer_id, peer);
            out.push_back({DiscoveryEvent::Kind::Discovered, peer});
        } else if (seen > it->second.last_seen) {
            it->second.last_seen = seen;  // fresher news than ours; address unchanged
        }
    }
    return out;
}

std::vector<DiscoveryEvent> PeerTable::expire(DiscoveryClock::time_point now) {
    // [CN] "Soft state": an entry only lives while it keeps being refreshed.
    // A crashed peer, a pulled cable or a lost BYE all end the same way:
    // the HELLOs stop and the entry times out. No explicit cleanup needed.
    std::vector<DiscoveryEvent> out;
    std::lock_guard<std::mutex> lock(mu_);
    for (auto it = peers_.begin(); it != peers_.end();) {
        if (now - it->second.last_seen > timeout_) {
            out.push_back({DiscoveryEvent::Kind::TimedOut, it->second});
            removed_[it->first] = now;
            it = peers_.erase(it);
        } else {
            ++it;
        }
    }
    // A tombstone older than the timeout is useless: any gossip that old is
    // rejected by the age check anyway.
    for (auto it = removed_.begin(); it != removed_.end();)
        it = (now - it->second > timeout_) ? removed_.erase(it) : std::next(it);
    return out;
}

std::vector<GossipEntry> PeerTable::gossip(DiscoveryClock::time_point now) const {
    std::vector<GossipEntry> out;
    std::lock_guard<std::mutex> lock(mu_);
    for (const auto& kv : peers_) {
        const auto age = std::chrono::duration_cast<std::chrono::milliseconds>(now - kv.second.last_seen).count();
        out.push_back({kv.first, kv.second.ip, kv.second.tcp_port,
                       static_cast<std::uint32_t>(std::max<long long>(0, age))});
    }
    return out;
}

std::vector<DiscoveredPeer> PeerTable::peers() const {
    std::vector<DiscoveredPeer> out;
    {
        std::lock_guard<std::mutex> lock(mu_);
        for (const auto& kv : peers_) out.push_back(kv.second);
    }
    std::sort(out.begin(), out.end(), [](const DiscoveredPeer& a, const DiscoveredPeer& b) {
        return a.ip != b.ip ? a.ip < b.ip : a.tcp_port < b.tcp_port;
    });
    return out;
}

// ---------------- interface lookup ----------------

std::string resolve_interface_address(const std::string& iface) {
    if (valid_ipv4(iface)) return iface;  // already an IPv4 address

    // [CN] getifaddrs() lists every network interface with its addresses
    // (Linux and macOS). Find the IPv4 address of the one named `iface`.
    ifaddrs* list = nullptr;
    if (::getifaddrs(&list) != 0) fail("getifaddrs");
    std::string found, names;
    for (ifaddrs* ifa = list; ifa != nullptr; ifa = ifa->ifa_next) {
        if (ifa->ifa_addr == nullptr || ifa->ifa_addr->sa_family != AF_INET) continue;
        char buf[INET_ADDRSTRLEN] = {};
        ::inet_ntop(AF_INET, &reinterpret_cast<sockaddr_in*>(ifa->ifa_addr)->sin_addr, buf, sizeof(buf));
        names += std::string(names.empty() ? "" : ", ") + ifa->ifa_name + " (" + buf + ")";
        if (found.empty() && iface == ifa->ifa_name) found = buf;
    }
    ::freeifaddrs(list);
    if (found.empty())
        throw std::runtime_error("no IPv4 interface named \"" + iface + "\". Available: " + names);
    return found;
}

std::vector<std::string> broadcast_addresses(const std::string& iface) {
    ifaddrs* list = nullptr;
    if (::getifaddrs(&list) != 0) fail("getifaddrs");
    std::vector<std::string> out;
    for (ifaddrs* ifa = list; ifa != nullptr; ifa = ifa->ifa_next) {
        if (ifa->ifa_addr == nullptr || ifa->ifa_addr->sa_family != AF_INET || ifa->ifa_netmask == nullptr)
            continue;
        const unsigned flags = ifa->ifa_flags;
        if (!(flags & IFF_UP) || !(flags & IFF_BROADCAST) || (flags & IFF_LOOPBACK)) continue;
        const in_addr addr = reinterpret_cast<sockaddr_in*>(ifa->ifa_addr)->sin_addr;
        char addr_text[INET_ADDRSTRLEN] = {};
        ::inet_ntop(AF_INET, &addr, addr_text, sizeof(addr_text));
        if (!iface.empty() && iface != ifa->ifa_name && iface != addr_text) continue;

        // [CN] Subnet broadcast address = our address with every host bit
        // set to 1: 192.168.1.23/24 -> 192.168.1.255. Computed from the
        // netmask (works the same on Linux and macOS). /31 and /32 links
        // (VPNs, point-to-point) have no broadcast address.
        const std::uint32_t a = ntohl(addr.s_addr);
        const std::uint32_t m = ntohl(reinterpret_cast<sockaddr_in*>(ifa->ifa_netmask)->sin_addr.s_addr);
        if (m >= 0xFFFFFFFEu) continue;
        in_addr b{};
        b.s_addr = htonl(a | ~m);
        char buf[INET_ADDRSTRLEN] = {};
        ::inet_ntop(AF_INET, &b, buf, sizeof(buf));
        if (std::find(out.begin(), out.end(), buf) == out.end()) out.push_back(buf);
    }
    ::freeifaddrs(list);
    return out;
}

// ---------------- service ----------------

Discovery::Discovery(DiscoveryConfig cfg, std::string peer_id, std::uint16_t tcp_port, EventHandler on_event)
    : cfg_(std::move(cfg)),
      peer_id_(std::move(peer_id)),
      tcp_port_(tcp_port),
      on_event_(std::move(on_event)),
      table_(peer_id_, cfg_.peer_timeout) {}

Discovery::~Discovery() { stop(); }

void Discovery::start() {
    if (running_) return;
    in_addr iface{};
    iface.s_addr = htonl(INADDR_ANY);
    if (!cfg_.iface.empty()) ::inet_pton(AF_INET, resolve_interface_address(cfg_.iface).c_str(), &iface);

    if (cfg_.multicast || cfg_.broadcast) {
        Socket s(::socket(AF_INET, SOCK_DGRAM, 0));  // [CN] SOCK_DGRAM = UDP
        if (!s.valid()) fail("socket");
        // [CN] Several peers on ONE machine must all receive the group's
        // packets on port 9099. SO_REUSEADDR + SO_REUSEPORT let every one of
        // them bind the same port; the kernel then delivers each multicast
        // (and broadcast) datagram to all of them.
        int yes = 1;
        if (::setsockopt(s.fd(), SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) < 0) fail("SO_REUSEADDR");
        if (::setsockopt(s.fd(), SOL_SOCKET, SO_REUSEPORT, &yes, sizeof(yes)) < 0) fail("SO_REUSEPORT");

        sockaddr_in bind_addr{};
        bind_addr.sin_family = AF_INET;
        bind_addr.sin_addr.s_addr = htonl(INADDR_ANY);  // receives multicast AND broadcast
        bind_addr.sin_port = htons(cfg_.port);
        if (::bind(s.fd(), reinterpret_cast<sockaddr*>(&bind_addr), sizeof(bind_addr)) < 0) fail("bind");
        // Report each datagram's destination address, to tell multicast from broadcast.
        if (!platform::enable_destination_address(s.fd())) fail("destination address option");

        if (cfg_.multicast) {
            in_addr group{};
            if (::inet_pton(AF_INET, cfg_.group.c_str(), &group) != 1 || !IN_MULTICAST(ntohl(group.s_addr)))
                throw std::invalid_argument("not an IPv4 multicast address: " + cfg_.group);
            // [CN] IGMP join: tell the kernel (and the LAN's switches) that we
            // want datagrams sent to the group address, on the chosen interface.
            ip_mreq mreq{};
            mreq.imr_multiaddr = group;
            mreq.imr_interface = iface;
            if (::setsockopt(s.fd(), IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq, sizeof(mreq)) < 0)
                fail("joining group " + cfg_.group);
            if (!cfg_.iface.empty() &&
                ::setsockopt(s.fd(), IPPROTO_IP, IP_MULTICAST_IF, &iface, sizeof(iface)) < 0)
                fail("IP_MULTICAST_IF");
            // TTL and LOOP take an unsigned char on macOS (Linux accepts both).
            // TTL 1: packets never cross a router. LOOP 1: our own machine
            // receives what we send, so several peers on one computer see each other.
            const unsigned char ttl = static_cast<unsigned char>(cfg_.ttl), loopback = 1;
            if (::setsockopt(s.fd(), IPPROTO_IP, IP_MULTICAST_TTL, &ttl, sizeof(ttl)) < 0) fail("IP_MULTICAST_TTL");
            if (::setsockopt(s.fd(), IPPROTO_IP, IP_MULTICAST_LOOP, &loopback, sizeof(loopback)) < 0)
                fail("IP_MULTICAST_LOOP");
        }
        if (cfg_.broadcast) {
            // [CN] The kernel refuses to send to a broadcast address (EACCES)
            // unless the program asks for it explicitly with SO_BROADCAST.
            if (::setsockopt(s.fd(), SOL_SOCKET, SO_BROADCAST, &yes, sizeof(yes)) < 0) fail("SO_BROADCAST");
            broadcast_ = broadcast_addresses(cfg_.iface);
        }
        sock_ = std::move(s);
    }

    running_ = true;
    udp_thread_ = std::thread([this] { udp_loop(); });
    sync_thread_ = std::thread([this] { sync_loop(); });
}

void Discovery::send(DiscoveryType type) {
    if (!sock_.valid()) return;
    const std::string pkt = encode_discovery_packet({type, peer_id_, tcp_port_});
    auto send_to = [&](const std::string& ip) {
        sockaddr_in to{};
        to.sin_family = AF_INET;
        ::inet_pton(AF_INET, ip.c_str(), &to.sin_addr);
        to.sin_port = htons(cfg_.port);
        // A failed send (e.g. network briefly down) is not fatal: UDP is
        // best-effort and the next HELLO goes out in hello_interval anyway.
        (void)::sendto(sock_.fd(), pkt.data(), pkt.size(), 0, reinterpret_cast<sockaddr*>(&to), sizeof(to));
    };
    // The same packet on every channel: receivers merge the copies by peer_id.
    if (cfg_.multicast) send_to(cfg_.group);
    if (cfg_.broadcast)
        for (const std::string& b : broadcast_) send_to(b);
}

void Discovery::emit(const std::vector<DiscoveryEvent>& events) {
    if (!on_event_) return;
    for (const auto& e : events) on_event_(e);
}

void Discovery::udp_loop() {
    auto next_hello = DiscoveryClock::now();
    char buf[2048];
    while (running_) {
        auto now = DiscoveryClock::now();
        if (now >= next_hello) {
            send(DiscoveryType::Hello);
            next_hello = now + cfg_.hello_interval;
        }
        emit(table_.expire(now));

        // [OS] poll() with a short timeout: wakes for an incoming packet, for
        // the next HELLO, or to notice stop() within 200 ms. With no UDP
        // socket (connect-only mode) it is just a sleep.
        const auto until_hello =
            std::chrono::duration_cast<std::chrono::milliseconds>(next_hello - now).count();
        const int wait_ms = static_cast<int>(std::max<long long>(0, std::min<long long>(200, until_hello)));
        pollfd pfd{sock_.fd(), POLLIN, 0};
        if (::poll(&pfd, sock_.valid() ? 1 : 0, wait_ms) <= 0) continue;

        // recvmsg() instead of recvfrom(): it also returns control data,
        // where the kernel tells us the datagram's destination address.
        sockaddr_in from{};
        iovec iov{buf, sizeof(buf)};
        alignas(cmsghdr) char control[platform::kDestAddrControlSize];
        msghdr msg{};
        msg.msg_name = &from;
        msg.msg_namelen = sizeof(from);
        msg.msg_iov = &iov;
        msg.msg_iovlen = 1;
        msg.msg_control = control;
        msg.msg_controllen = sizeof(control);
        const ssize_t n = ::recvmsg(sock_.fd(), &msg, 0);
        if (n < 0) continue;

        // [CN] Sent to a multicast group (224.0.0.0/4) -> multicast;
        // anything else that reaches this port is one of the broadcast copies.
        FoundVia via = cfg_.multicast ? FoundVia::Multicast : FoundVia::Broadcast;
        in_addr dst{};
        if (platform::destination_address(msg, dst))
            via = IN_MULTICAST(ntohl(dst.s_addr)) ? FoundVia::Multicast : FoundVia::Broadcast;
        // A channel switched off is off for receiving too (on Linux a socket
        // can see group traffic joined by another socket on the same port).
        if ((via == FoundVia::Multicast && !cfg_.multicast) || (via == FoundVia::Broadcast && !cfg_.broadcast))
            continue;

        // The sender's address comes from the IP header, not from the
        // packet's contents, so a peer can't claim to be somewhere else.
        char ip[INET_ADDRSTRLEN] = {};
        ::inet_ntop(AF_INET, &from.sin_addr, ip, sizeof(ip));
        const auto event = table_.on_packet(std::string(buf, static_cast<std::size_t>(n)), ip,
                                            DiscoveryClock::now(), via);
        // [DAA] Greet newcomers right away instead of waiting for the next
        // 3 s tick: mutual discovery takes one round trip (milliseconds).
        if (event && event->kind == DiscoveryEvent::Kind::Discovered) next_hello = DiscoveryClock::now();
        if (event) emit({*event});
    }
}

void Discovery::greet(const std::vector<DiscoveredPeer>& peers) {
    // One short-lived thread per peer, so one unreachable peer (1.5 s
    // connect timeout) doesn't delay the others.
    std::vector<std::thread> threads;
    for (const DiscoveredPeer& p : peers) {
        threads.emplace_back([this, p] {
            try {
                Socket conn = tcp_connect(p.ip, p.tcp_port, kTcpConnectTimeoutMs);
                set_timeouts(conn, kTcpIoTimeoutSeconds);
                send_message(conn, encode_tcp_hello(peer_id_, tcp_port_));
                std::string reply;
                recv_message(conn, reply);
            } catch (const std::exception&) {
                // Unreachable now: it will time out of the table if it stays so.
            }
        });
    }
    for (auto& t : threads) t.join();
}

ConnectResult Discovery::connect(const std::string& host, std::uint16_t port) {
    Socket conn = tcp_connect(host, port, 3000);
    set_timeouts(conn, 5);
    send_message(conn, encode_peers_request(peer_id_, tcp_port_));
    std::string reply;
    if (!recv_message(conn, reply)) throw std::runtime_error("peer closed the connection without a peer list");
    const std::vector<GossipEntry> entries = decode_peers_reply(reply);
    if (entries.empty()) throw std::runtime_error("peer sent an empty peer list (it must list itself)");
    const std::string ip = remote_ip(conn);  // where we really reached it
    conn.close();

    remember(host, port);
    ConnectResult result{entries[0].peer_id, 0};
    if (entries[0].peer_id == peer_id_) return result;  // we connected to ourselves

    const auto now = DiscoveryClock::now();
    std::vector<DiscoveryEvent> events;
    if (auto e = table_.on_contact(entries[0].peer_id, ip, entries[0].tcp_port, now)) events.push_back(*e);
    const std::vector<DiscoveryEvent> learned =
        table_.on_gossip(std::vector<GossipEntry>(entries.begin() + 1, entries.end()), entries[0].peer_id, now);
    events.insert(events.end(), learned.begin(), learned.end());
    emit(events);
    result.learned = events.size();

    // Say HELLO to everyone new from the list, so they learn about us too
    // (the peer we connected to already knows us from our PEERS_REQ).
    std::vector<DiscoveredPeer> newcomers;
    for (const auto& e : learned) newcomers.push_back(e.peer);
    greet(newcomers);
    return result;
}

void Discovery::remember(const std::string& host, std::uint16_t port) {
    std::lock_guard<std::mutex> lock(sync_mu_);
    const auto addr = std::make_pair(host, port);
    if (std::find(bootstrap_.begin(), bootstrap_.end(), addr) == bootstrap_.end()) bootstrap_.push_back(addr);
}

std::optional<std::string> Discovery::handle_tcp(const std::string& request, const std::string& from_ip,
                                                 const std::string& local_ip) {
    if (request.empty()) return std::nullopt;
    const auto type = static_cast<std::uint8_t>(request[0]);
    if (type != static_cast<std::uint8_t>(MessageType::PeersRequest) &&
        type != static_cast<std::uint8_t>(MessageType::Hello))
        return std::nullopt;

    std::string id;
    std::uint16_t port = 0;
    try {
        ByteReader r(request);
        r.u8();
        id = r.str();
        port = r.u16();
        r.expect_end();
    } catch (const std::exception&) {
        return bad_request("malformed discovery message");
    }
    if (!valid_peer_id(id) || port == 0) return bad_request("bad peer id or port");

    // The sender itself is talking to us: direct contact, IP from the connection.
    const auto now = DiscoveryClock::now();
    if (auto e = table_.on_contact(id, from_ip, port, now)) emit({*e});
    if (type == static_cast<std::uint8_t>(MessageType::Hello)) return ok_reply();

    // PEERS_REQ: ourselves first, then everyone we know (except the asker).
    std::vector<GossipEntry> entries{{peer_id_, local_ip, tcp_port_, 0}};
    for (GossipEntry& g : table_.gossip(now)) {
        if (g.peer_id == id) continue;
        // A peer we know as 127.0.0.1 runs on OUR machine; a remote asker
        // must be told our real address instead.
        if (is_loopback(g.ip) && !is_loopback(from_ip)) g.ip = local_ip;
        entries.push_back(std::move(g));
    }
    return encode_peers_reply(entries);
}

void Discovery::sync_loop() {
    std::mt19937 rng(std::random_device{}());
    auto next_sync = DiscoveryClock::now() + cfg_.sync_interval;
    std::unique_lock<std::mutex> lock(sync_mu_);
    while (running_) {
        // [OS] Sleep one HELLO interval, but wake at once on stop().
        if (sync_cv_.wait_for(lock, cfg_.hello_interval, [this] { return !running_; })) break;
        const auto bootstrap = bootstrap_;
        lock.unlock();  // no lock during network I/O (connect() takes it too)

        const auto now = DiscoveryClock::now();
        const std::vector<DiscoveredPeer> known = table_.peers();

        // 1) Keep-alive: peers we haven't heard over UDP lately probably
        //    can't hear our UDP HELLOs either, so tell them over TCP.
        std::vector<DiscoveredPeer> quiet;
        for (const DiscoveredPeer& p : known)
            if (p.last_udp == DiscoveryClock::time_point{} || now - p.last_udp > 2 * cfg_.hello_interval)
                quiet.push_back(p);
        greet(quiet);

        // 2) Every sync_interval: re-ask one random peer for its table, so
        //    news (new peers) keeps spreading even without multicast/broadcast.
        //    Knowing nobody at all? Retry the addresses given to "connect".
        if (now >= next_sync) {
            next_sync = now + cfg_.sync_interval;
            try {
                if (!known.empty()) {
                    // [DAA] Random choice: over a few rounds every peer is asked,
                    // with no coordination; news spreads like a rumour (gossip).
                    const auto& p = known[std::uniform_int_distribution<std::size_t>(0, known.size() - 1)(rng)];
                    connect(p.ip, p.tcp_port);
                } else {
                    for (const auto& b : bootstrap) {
                        try { connect(b.first, b.second); } catch (const std::exception&) {}
                    }
                }
            } catch (const std::exception&) {
                // That peer didn't answer; another one is picked next time.
            }
        }
        lock.lock();
    }
}

void Discovery::stop(bool send_bye) {
    {
        std::lock_guard<std::mutex> lock(sync_mu_);
        if (!running_.exchange(false)) return;
    }
    sync_cv_.notify_all();
    if (udp_thread_.joinable()) udp_thread_.join();
    if (sync_thread_.joinable()) sync_thread_.join();
    if (send_bye) {
        // UDP can lose packets; a second copy makes a lost BYE unlikely.
        // A duplicate is harmless: the receiver has already forgotten us.
        send(DiscoveryType::Bye);
        send(DiscoveryType::Bye);
    }
    sock_.close();
}

}  // namespace p2p
