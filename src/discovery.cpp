#include "p2p/discovery.hpp"

#include <arpa/inet.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <netinet/in.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <iterator>
#include <random>
#include <stdexcept>
#include <utility>

#include "p2p/framing.hpp"
#include "p2p/piece_transfer.hpp"
#include "p2p/wire.hpp"

namespace p2p {

namespace {

constexpr std::uint32_t kMaxGossipEntries = 4096;
constexpr int kTcpConnectTimeoutMs = 1500;
constexpr int kTcpIoTimeoutSeconds = 3;
constexpr int kProbeIoTimeoutSeconds = 1;  // a swept port may not be a peer at all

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
        case FoundVia::Sweep: return "sweep";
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

// ---------------- TCP messages ----------------

std::string encode_peers_request(const std::string& peer_id, std::uint16_t tcp_port) {
    return id_port_message(MessageType::PeersRequest, peer_id, tcp_port);
}

std::string encode_tcp_hello(const std::string& peer_id, std::uint16_t tcp_port) {
    return id_port_message(MessageType::Hello, peer_id, tcp_port);
}

std::string encode_tcp_bye(const std::string& peer_id, std::uint16_t tcp_port) {
    return id_port_message(MessageType::Bye, peer_id, tcp_port);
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

std::optional<DiscoveryEvent> PeerTable::on_contact(const std::string& peer_id, const std::string& ip,
                                                    std::uint16_t tcp_port, DiscoveryClock::time_point now,
                                                    FoundVia via) {
    if (peer_id == self_id_ || !valid_peer_id(peer_id) || tcp_port == 0 || !valid_ipv4(ip)) return std::nullopt;
    std::lock_guard<std::mutex> lock(mu_);
    // A direct sign of life: the peer itself spoke to us over TCP.
    removed_.erase(peer_id);
    auto it = peers_.find(peer_id);
    if (it == peers_.end()) {
        DiscoveredPeer peer;
        peer.peer_id = peer_id;
        peer.ip = ip;
        peer.tcp_port = tcp_port;
        peer.last_seen = now;
        peer.via = via;
        peer.contact_ip = ip;
        peers_.emplace(peer_id, peer);
        return DiscoveryEvent{DiscoveryEvent::Kind::Discovered, peer};
    }
    // [DS] Duplicate (a peer on this machine answers the sweep on 127.0.0.1
    // AND on our LAN address, or a repeat HELLO): the key is peer_id, so it's
    // the same entry, refreshed.
    DiscoveredPeer& p = it->second;
    p.last_seen = std::max(p.last_seen, now);
    p.contact_ip = ip;
    // The address is taken from the peer's own messages (HELLO, PEERS_REQ,
    // our connect), so a peer that moves (new DHCP lease) or restarts its
    // server is updated. A sweep hit never changes a known address: the same
    // peer answering on 127.0.0.1 and on the LAN address must not make it
    // flip back and forth. An address we only had second-hand (from someone's
    // peer list) is replaced by one the peer itself just used.
    if (via == FoundVia::Connect || !p.learned_from.empty()) {
        p.ip = ip;
        p.tcp_port = tcp_port;
        p.learned_from.clear();
    }
    return std::nullopt;
}

std::optional<DiscoveryEvent> PeerTable::on_bye(const std::string& peer_id, const std::string& from_ip,
                                                DiscoveryClock::time_point now) {
    std::lock_guard<std::mutex> lock(mu_);
    // Only the peer itself (same IP) may say goodbye for its ID.
    auto it = peers_.find(peer_id);
    if (it == peers_.end() || (it->second.ip != from_ip && it->second.contact_ip != from_ip)) return std::nullopt;
    DiscoveryEvent e{DiscoveryEvent::Kind::Left, it->second};
    peers_.erase(it);
    removed_[peer_id] = now;
    return e;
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

std::vector<std::string> sweep_hosts(const std::string& iface) {
    std::vector<std::string> out{"127.0.0.1"};  // peers on this very machine
    ifaddrs* list = nullptr;
    if (::getifaddrs(&list) != 0) fail("getifaddrs");
    for (ifaddrs* ifa = list; ifa != nullptr; ifa = ifa->ifa_next) {
        if (ifa->ifa_addr == nullptr || ifa->ifa_addr->sa_family != AF_INET || ifa->ifa_netmask == nullptr)
            continue;
        const unsigned flags = ifa->ifa_flags;
        if (!(flags & IFF_UP) || (flags & IFF_LOOPBACK)) continue;
        const in_addr addr = reinterpret_cast<sockaddr_in*>(ifa->ifa_addr)->sin_addr;
        char addr_text[INET_ADDRSTRLEN] = {};
        ::inet_ntop(AF_INET, &addr, addr_text, sizeof(addr_text));
        if (!iface.empty() && iface != ifa->ifa_name && iface != addr_text) continue;

        // [CN] Subnet = our address with the host bits cleared; its hosts
        // are network+1 .. broadcast-1 (192.168.1.0/24 -> .1 .. .254).
        // /31 and /32 links (VPNs, point-to-point) have no neighbours to sweep.
        const std::uint32_t a = ntohl(addr.s_addr);
        std::uint32_t m = ntohl(reinterpret_cast<sockaddr_in*>(ifa->ifa_netmask)->sin_addr.s_addr);
        if (m >= 0xFFFFFFFEu) continue;
        if (m < 0xFFFFFF00u) m = 0xFFFFFF00u;  // bigger than /24: only our own /24
        const std::uint32_t net = a & m, last = a | ~m;
        for (std::uint32_t h = net + 1; h < last && out.size() < kMaxSweepHosts; ++h) {
            if (h == a) continue;  // ourselves: covered by 127.0.0.1
            in_addr host{};
            host.s_addr = htonl(h);
            char buf[INET_ADDRSTRLEN] = {};
            ::inet_ntop(AF_INET, &host, buf, sizeof(buf));
            if (std::find(out.begin(), out.end(), buf) == out.end()) out.push_back(buf);
        }
    }
    ::freeifaddrs(list);
    return out;
}

namespace {

// Every IPv4 address of this machine (to skip our own port in a sweep).
std::vector<std::string> own_addresses() {
    std::vector<std::string> out{"127.0.0.1"};
    ifaddrs* list = nullptr;
    if (::getifaddrs(&list) != 0) return out;
    for (ifaddrs* ifa = list; ifa != nullptr; ifa = ifa->ifa_next) {
        if (ifa->ifa_addr == nullptr || ifa->ifa_addr->sa_family != AF_INET) continue;
        char buf[INET_ADDRSTRLEN] = {};
        ::inet_ntop(AF_INET, &reinterpret_cast<sockaddr_in*>(ifa->ifa_addr)->sin_addr, buf, sizeof(buf));
        out.push_back(buf);
    }
    ::freeifaddrs(list);
    return out;
}

}  // namespace

std::vector<std::pair<std::string, std::uint16_t>> probe_tcp(
    const std::vector<std::pair<std::string, std::uint16_t>>& targets, std::chrono::milliseconds timeout,
    std::size_t parallel) {
    std::vector<bool> open(targets.size(), false);
    if (parallel == 0) parallel = 1;
    for (std::size_t start = 0; start < targets.size(); start += parallel) {
        const std::size_t end = std::min(targets.size(), start + parallel);
        // [CN] Start every handshake of this batch at once: a non-blocking
        // connect() returns immediately (EINPROGRESS) while the kernel sends
        // the SYNs. poll() then waits for all of them together, so a batch
        // costs one timeout, not one timeout per address.
        std::vector<Socket> socks;
        std::vector<pollfd> fds;
        std::vector<std::size_t> index;
        for (std::size_t i = start; i < end; ++i) {
            sockaddr_in to{};
            to.sin_family = AF_INET;
            to.sin_port = htons(targets[i].second);
            if (::inet_pton(AF_INET, targets[i].first.c_str(), &to.sin_addr) != 1) continue;
            Socket s(::socket(AF_INET, SOCK_STREAM, 0));
            if (!s.valid()) break;  // out of file descriptors: skip the rest of this batch
            ::fcntl(s.fd(), F_SETFL, ::fcntl(s.fd(), F_GETFL, 0) | O_NONBLOCK);
            if (::connect(s.fd(), reinterpret_cast<sockaddr*>(&to), sizeof(to)) == 0) {
                open[i] = true;  // connected at once (loopback can do that)
            } else if (errno == EINPROGRESS) {
                fds.push_back({s.fd(), POLLOUT, 0});
                index.push_back(i);
                socks.push_back(std::move(s));
            }
            // anything else (e.g. ENETUNREACH, ECONNREFUSED): nobody there
        }
        // Wait until every handshake has finished (accepted or refused) or
        // the timeout ends the batch; whatever is still pending is not a peer.
        const auto deadline = DiscoveryClock::now() + timeout;
        std::size_t pending = fds.size();
        while (pending > 0) {
            const auto left =
                std::chrono::duration_cast<std::chrono::milliseconds>(deadline - DiscoveryClock::now());
            if (left.count() <= 0) break;
            const int ready = ::poll(fds.data(), static_cast<nfds_t>(fds.size()), static_cast<int>(left.count()));
            if (ready < 0 && errno == EINTR) continue;
            if (ready <= 0) break;
            for (std::size_t k = 0; k < fds.size(); ++k) {
                if (fds[k].fd < 0 || fds[k].revents == 0) continue;
                int err = 0;
                socklen_t len = sizeof(err);
                ::getsockopt(fds[k].fd, SOL_SOCKET, SO_ERROR, &err, &len);
                if (err == 0) open[index[k]] = true;  // handshake done: something listens there
                fds[k].fd = -1;                       // poll() ignores negative fds
                --pending;
            }
        }
        // `socks` closes every probe socket here (RAII).
    }
    std::vector<std::pair<std::string, std::uint16_t>> out;
    for (std::size_t i = 0; i < targets.size(); ++i)
        if (open[i]) out.push_back(targets[i]);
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
    if (!cfg_.iface.empty()) resolve_interface_address(cfg_.iface);  // throws for an unknown interface
    if (cfg_.scan_port_first == 0 || cfg_.scan_port_last < cfg_.scan_port_first)
        throw std::invalid_argument("bad scan port range");
    if (cfg_.sweep) sweep_hosts_ = cfg_.sweep_hosts.empty() ? sweep_hosts(cfg_.iface) : cfg_.sweep_hosts;
    own_ips_ = own_addresses();

    running_ = true;
    if (cfg_.sweep) sweep_thread_ = std::thread([this] { sweep_loop(); });
    sync_thread_ = std::thread([this] { sync_loop(); });
}

void Discovery::emit(const std::vector<DiscoveryEvent>& events) {
    if (!on_event_) return;
    for (const auto& e : events) on_event_(e);
}

std::size_t Discovery::sweep_once() {
    // Every (host, port) pair, minus ourselves and peers we already know
    // (the keep-alive HELLOs take care of those).
    std::vector<std::pair<std::string, std::uint16_t>> targets;
    const std::vector<DiscoveredPeer> known = table_.peers();
    for (const std::string& host : sweep_hosts_) {
        for (std::uint32_t port = cfg_.scan_port_first; port <= cfg_.scan_port_last; ++port) {
            const auto p = static_cast<std::uint16_t>(port);
            if (p == tcp_port_ && std::find(own_ips_.begin(), own_ips_.end(), host) != own_ips_.end()) continue;
            const bool is_known = std::any_of(known.begin(), known.end(), [&](const DiscoveredPeer& d) {
                return d.tcp_port == p && (d.ip == host || d.contact_ip == host);
            });
            if (!is_known) targets.emplace_back(host, p);
        }
    }
    // Probe batch by batch (127.0.0.1 comes first), and ask each batch's
    // hits right away instead of after the whole sweep: on a big network the
    // sweep takes seconds, but nearby peers are found in milliseconds.
    std::atomic<std::size_t> learned{0};
    std::vector<std::thread> threads;
    const std::size_t batch = std::max<std::size_t>(1, cfg_.probe_parallel);
    for (std::size_t i = 0; i < targets.size() && running_; i += batch) {
        const std::vector<std::pair<std::string, std::uint16_t>> chunk(
            targets.begin() + static_cast<std::ptrdiff_t>(i),
            targets.begin() + static_cast<std::ptrdiff_t>(std::min(targets.size(), i + batch)));
        // Something listens there: ask it for its peer table, one thread per
        // address so a port that is not a peer (and never answers) can't
        // stall the others. Not a peer = the reply is not a PEERS reply: ignored.
        for (const auto& t : probe_tcp(chunk, cfg_.probe_timeout, batch)) {
            threads.emplace_back([this, t, &learned] {
                try {
                    learned += ask(t.first, t.second, FoundVia::Sweep, false).learned;
                } catch (const std::exception&) {
                }
            });
        }
    }
    for (auto& th : threads) th.join();
    return learned;
}

void Discovery::sweep_loop() {
    std::unique_lock<std::mutex> lock(sync_mu_);
    while (running_) {
        lock.unlock();  // no lock during network I/O
        sweep_once();
        lock.lock();
        if (sync_cv_.wait_for(lock, cfg_.sweep_interval, [this] { return !running_; })) break;
    }
}

void Discovery::tell(const std::vector<DiscoveredPeer>& peers, const std::string& message) {
    // One short-lived thread per peer, so one unreachable peer (1.5 s
    // connect timeout) doesn't delay the others.
    std::vector<std::thread> threads;
    for (const DiscoveredPeer& p : peers) {
        threads.emplace_back([p, &message] {
            try {
                Socket conn = tcp_connect(p.ip, p.tcp_port, kTcpConnectTimeoutMs);
                set_timeouts(conn, kTcpIoTimeoutSeconds);
                send_message(conn, message);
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
    return ask(host, port, FoundVia::Connect, true);
}

ConnectResult Discovery::ask(const std::string& host, std::uint16_t port, FoundVia via, bool remember_addr) {
    const bool probe = via == FoundVia::Sweep;
    Socket conn = tcp_connect(host, port, probe ? kTcpConnectTimeoutMs : 3000);
    set_timeouts(conn, probe ? kProbeIoTimeoutSeconds : 5);
    send_message(conn, encode_peers_request(peer_id_, tcp_port_));
    std::string reply;
    if (!recv_message(conn, reply)) throw std::runtime_error("peer closed the connection without a peer list");
    const std::vector<GossipEntry> entries = decode_peers_reply(reply);
    if (entries.empty()) throw std::runtime_error("peer sent an empty peer list (it must list itself)");
    const std::string ip = remote_ip(conn);  // where we really reached it
    conn.close();

    if (remember_addr) remember(host, port);
    ConnectResult result{entries[0].peer_id, 0};
    if (entries[0].peer_id == peer_id_) return result;  // we reached ourselves

    const auto now = DiscoveryClock::now();
    std::vector<DiscoveryEvent> events;
    if (auto e = table_.on_contact(entries[0].peer_id, ip, entries[0].tcp_port, now, via)) events.push_back(*e);
    const std::vector<DiscoveryEvent> learned =
        table_.on_gossip(std::vector<GossipEntry>(entries.begin() + 1, entries.end()), entries[0].peer_id, now);
    events.insert(events.end(), learned.begin(), learned.end());
    emit(events);
    result.learned = events.size();

    // Say HELLO to everyone new from the list, so they learn about us too
    // (the peer we asked already knows us from our PEERS_REQ).
    std::vector<DiscoveredPeer> newcomers;
    for (const auto& e : learned) newcomers.push_back(e.peer);
    tell(newcomers, encode_tcp_hello(peer_id_, tcp_port_));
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
        type != static_cast<std::uint8_t>(MessageType::Hello) && type != static_cast<std::uint8_t>(MessageType::Bye))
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
        ++malformed_;
        return bad_request("malformed discovery message");
    }
    if (!valid_peer_id(id) || port == 0) {
        ++malformed_;
        return bad_request("bad peer id or port");
    }

    const auto now = DiscoveryClock::now();
    if (type == static_cast<std::uint8_t>(MessageType::Bye)) {
        if (auto e = table_.on_bye(id, from_ip, now)) emit({*e});
        return ok_reply();  // a BYE for a peer we don't know is simply ignored
    }
    // The sender itself is talking to us: direct contact, IP from the connection.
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
    auto next_hello = DiscoveryClock::now() + cfg_.hello_interval;
    auto next_sync = DiscoveryClock::now() + cfg_.sync_interval;
    const auto tick = std::min<std::chrono::milliseconds>(std::chrono::milliseconds(200), cfg_.hello_interval);
    std::unique_lock<std::mutex> lock(sync_mu_);
    while (running_) {
        // [OS] Sleep a short tick, but wake at once on stop().
        if (sync_cv_.wait_for(lock, tick, [this] { return !running_; })) break;
        const auto bootstrap = bootstrap_;
        lock.unlock();  // no lock during network I/O (connect() takes it too)

        auto now = DiscoveryClock::now();
        // [CN] "Soft state": an entry only lives while it keeps being
        // refreshed. A crashed peer, a pulled cable or a lost BYE all end
        // the same way: the HELLOs stop and the entry times out.
        emit(table_.expire(now));

        if (now >= next_hello) {
            next_hello = now + cfg_.hello_interval;
            const std::vector<DiscoveredPeer> known = table_.peers();

            // 1) Keep-alive: a TCP HELLO to every peer we know.
            tell(known, encode_tcp_hello(peer_id_, tcp_port_));

            // 2) Every sync_interval: re-ask one random peer for its table,
            //    so news (new peers) keeps spreading between sweeps.
            //    Knowing nobody at all? Retry the addresses given to "connect".
            now = DiscoveryClock::now();
            if (now >= next_sync) {
                next_sync = now + cfg_.sync_interval;
                try {
                    if (!known.empty()) {
                        // [DAA] Random choice: over a few rounds every peer is
                        // asked, with no coordination; news spreads like a rumour.
                        const auto& p =
                            known[std::uniform_int_distribution<std::size_t>(0, known.size() - 1)(rng)];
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
    if (sweep_thread_.joinable()) sweep_thread_.join();
    if (sync_thread_.joinable()) sync_thread_.join();
    // [CN] TCP BYE to everyone we know. TCP confirms delivery (the reply),
    // so a single copy is enough.
    if (send_bye) tell(table_.peers(), encode_tcp_bye(peer_id_, tcp_port_));
}

}  // namespace p2p
