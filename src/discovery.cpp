#include "p2p/discovery.hpp"

#include <arpa/inet.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <utility>

#include "p2p/wire.hpp"

namespace p2p {

namespace {

const std::string kMagic = "P2PD";
constexpr std::uint8_t kVersion = 1;
constexpr std::size_t kMaxDatagram = 128;  // a valid packet is at most 4+1+1+2+64+2 = 74 bytes

bool valid_peer_id(const std::string& id) {
    if (id.empty() || id.size() > 64) return false;
    return std::all_of(id.begin(), id.end(), [](char c) {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '-' || c == '_';
    });
}

[[noreturn]] void fail(const std::string& what) {
    throw std::runtime_error("discovery: " + what + ": " + std::strerror(errno));
}

}  // namespace

// ---------------- packets ----------------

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

// ---------------- table ----------------

PeerTable::PeerTable(std::string self_id, std::chrono::milliseconds timeout)
    : self_id_(std::move(self_id)), timeout_(timeout) {}

std::optional<DiscoveryEvent> PeerTable::on_packet(const std::string& datagram, const std::string& from_ip,
                                                   DiscoveryClock::time_point now) {
    DiscoveryPacket p;
    if (!decode_discovery_packet(datagram, p)) {
        ++malformed_;
        return std::nullopt;
    }
    if (p.peer_id == self_id_) return std::nullopt;  // our own HELLO, looped back

    std::lock_guard<std::mutex> lock(mu_);
    auto it = peers_.find(p.peer_id);
    if (p.type == DiscoveryType::Bye) {
        // Only the peer itself (same IP) may say goodbye for its ID.
        if (it == peers_.end() || it->second.ip != from_ip) return std::nullopt;
        DiscoveryEvent e{DiscoveryEvent::Kind::Left, it->second};
        peers_.erase(it);
        return e;
    }
    if (it == peers_.end()) {
        DiscoveredPeer peer{p.peer_id, from_ip, p.tcp_port, now};
        peers_.emplace(p.peer_id, peer);
        return DiscoveryEvent{DiscoveryEvent::Kind::Discovered, peer};
    }
    it->second.ip = from_ip;  // a peer may move (new DHCP lease) or restart its server
    it->second.tcp_port = p.tcp_port;
    it->second.last_seen = now;
    return std::nullopt;  // just a refresh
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
            it = peers_.erase(it);
        } else {
            ++it;
        }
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
    in_addr tmp{};
    if (::inet_pton(AF_INET, iface.c_str(), &tmp) == 1) return iface;  // already an IPv4 address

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
    in_addr group{};
    if (::inet_pton(AF_INET, cfg_.group.c_str(), &group) != 1 || !IN_MULTICAST(ntohl(group.s_addr)))
        throw std::invalid_argument("not an IPv4 multicast address: " + cfg_.group);
    in_addr iface{};
    iface.s_addr = htonl(INADDR_ANY);
    if (!cfg_.iface.empty()) ::inet_pton(AF_INET, resolve_interface_address(cfg_.iface).c_str(), &iface);

    Socket s(::socket(AF_INET, SOCK_DGRAM, 0));  // [CN] SOCK_DGRAM = UDP
    if (!s.valid()) fail("socket");
    // [CN] Several peers on ONE machine must all receive the group's
    // packets on port 9099. SO_REUSEADDR + SO_REUSEPORT let every one of
    // them bind the same port; the kernel then delivers each multicast
    // datagram to all of them.
    int yes = 1;
    if (::setsockopt(s.fd(), SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) < 0) fail("SO_REUSEADDR");
    if (::setsockopt(s.fd(), SOL_SOCKET, SO_REUSEPORT, &yes, sizeof(yes)) < 0) fail("SO_REUSEPORT");

    sockaddr_in bind_addr{};
    bind_addr.sin_family = AF_INET;
    bind_addr.sin_addr.s_addr = htonl(INADDR_ANY);
    bind_addr.sin_port = htons(cfg_.port);
    if (::bind(s.fd(), reinterpret_cast<sockaddr*>(&bind_addr), sizeof(bind_addr)) < 0) fail("bind");

    // [CN] IGMP join: tell the kernel (and the LAN's switches) that we want
    // datagrams sent to the group address, on the chosen interface.
    ip_mreq mreq{};
    mreq.imr_multiaddr = group;
    mreq.imr_interface = iface;
    if (::setsockopt(s.fd(), IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq, sizeof(mreq)) < 0)
        fail("joining group " + cfg_.group);
    if (!cfg_.iface.empty() &&
        ::setsockopt(s.fd(), IPPROTO_IP, IP_MULTICAST_IF, &iface, sizeof(iface)) < 0)
        fail("IP_MULTICAST_IF");
    // TTL and LOOP take an unsigned char on macOS (Linux accepts both).
    // TTL 1: packets never cross a router. LOOP 1: our own machine receives
    // what we send, so several peers on one computer can see each other.
    const unsigned char ttl = static_cast<unsigned char>(cfg_.ttl), loopback = 1;
    if (::setsockopt(s.fd(), IPPROTO_IP, IP_MULTICAST_TTL, &ttl, sizeof(ttl)) < 0) fail("IP_MULTICAST_TTL");
    if (::setsockopt(s.fd(), IPPROTO_IP, IP_MULTICAST_LOOP, &loopback, sizeof(loopback)) < 0) fail("IP_MULTICAST_LOOP");

    sock_ = std::move(s);
    running_ = true;
    thread_ = std::thread([this] { loop(); });
}

void Discovery::send(DiscoveryType type) {
    sockaddr_in to{};
    to.sin_family = AF_INET;
    ::inet_pton(AF_INET, cfg_.group.c_str(), &to.sin_addr);
    to.sin_port = htons(cfg_.port);
    const std::string pkt = encode_discovery_packet({type, peer_id_, tcp_port_});
    // A failed send (e.g. network briefly down) is not fatal: UDP is
    // best-effort and the next HELLO goes out in hello_interval anyway.
    (void)::sendto(sock_.fd(), pkt.data(), pkt.size(), 0, reinterpret_cast<sockaddr*>(&to), sizeof(to));
}

void Discovery::loop() {
    auto next_hello = DiscoveryClock::now();
    char buf[2048];
    while (running_) {
        auto now = DiscoveryClock::now();
        if (now >= next_hello) {
            send(DiscoveryType::Hello);
            next_hello = now + cfg_.hello_interval;
        }
        for (const auto& e : table_.expire(now))
            if (on_event_) on_event_(e);

        // [OS] poll() with a short timeout: wakes for an incoming packet, for
        // the next HELLO, or to notice stop() within 200 ms.
        const auto until_hello =
            std::chrono::duration_cast<std::chrono::milliseconds>(next_hello - now).count();
        const int wait_ms = static_cast<int>(std::max<long long>(0, std::min<long long>(200, until_hello)));
        pollfd pfd{sock_.fd(), POLLIN, 0};
        if (::poll(&pfd, 1, wait_ms) <= 0) continue;

        sockaddr_in from{};
        socklen_t from_len = sizeof(from);
        const ssize_t n = ::recvfrom(sock_.fd(), buf, sizeof(buf), 0, reinterpret_cast<sockaddr*>(&from), &from_len);
        if (n < 0) continue;
        // The sender's address comes from the IP header, not from the
        // packet's contents, so a peer can't claim to be somewhere else.
        char ip[INET_ADDRSTRLEN] = {};
        ::inet_ntop(AF_INET, &from.sin_addr, ip, sizeof(ip));
        const auto event = table_.on_packet(std::string(buf, static_cast<std::size_t>(n)), ip,
                                            DiscoveryClock::now());
        // [DAA] Greet newcomers right away instead of waiting for the next
        // 3 s tick: mutual discovery takes one round trip (milliseconds).
        if (event && event->kind == DiscoveryEvent::Kind::Discovered)
            next_hello = DiscoveryClock::now();
        if (event && on_event_) on_event_(*event);
    }
}

void Discovery::stop(bool send_bye) {
    if (!running_.exchange(false)) return;
    if (thread_.joinable()) thread_.join();
    if (send_bye) {
        // UDP can lose packets; a second copy makes a lost BYE unlikely.
        // A duplicate is harmless: the receiver has already forgotten us.
        send(DiscoveryType::Bye);
        send(DiscoveryType::Bye);
    }
    sock_.close();
}

}  // namespace p2p
