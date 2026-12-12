#include "p2p/catalog.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>

#include <algorithm>
#include <random>
#include <stdexcept>
#include <utility>

#include "p2p/discovery.hpp"
#include "p2p/framing.hpp"
#include "p2p/metainfo.hpp"
#include "p2p/piece_transfer.hpp"
#include "p2p/socket.hpp"
#include "p2p/wire.hpp"

namespace p2p {

namespace {

constexpr int kConnectTimeoutMs = 1500;
constexpr int kIoTimeoutSeconds = 3;

bool valid_ipv4(const std::string& ip) {
    in_addr tmp{};
    return ::inet_pton(AF_INET, ip.c_str(), &tmp) == 1;
}

bool is_loopback(const std::string& ip) { return ip.compare(0, 4, "127.") == 0; }

std::string ok_reply() { return std::string(1, static_cast<char>(PieceStatus::Ok)); }
std::string bad_request(const std::string& why) {
    return std::string(1, static_cast<char>(PieceStatus::BadRequest)) + why;
}

std::string raw(const Sha256Digest& d) { return std::string(reinterpret_cast<const char*>(d.data()), d.size()); }

// [CN] Never trust the network: check every field of a received entry.
void check_holder(const std::string& id) {
    if (!valid_peer_id(id)) throw std::runtime_error("catalog: bad holder id");
}

void check_file(const FileInfo& f) {
    if (!is_safe_filename(f.name) || f.name.size() > 255) throw std::runtime_error("catalog: unsafe file name");
    // A file of `size` bytes has at most `size` pieces (each at least 1
    // byte); an empty file has none, a non-empty one at least one.
    if ((f.size == 0) != (f.piece_count == 0) || f.piece_count > f.size)
        throw std::runtime_error("catalog: impossible size / piece count");
}

std::uint32_t read_count(ByteReader& r) {
    const std::uint32_t n = r.u32();
    if (n > kMaxCatalogEntries) throw std::runtime_error("catalog: too many entries");
    return n;
}

void write_record(ByteWriter& w, const CatalogRecord& c) {
    write_file_info(w, c.info);
    w.str(c.holder_id);
    w.str(c.ip);
    w.u16(c.port);
    w.u64(c.version);
    w.u32(c.age_ms);
}

CatalogRecord read_record(ByteReader& r) {
    CatalogRecord c;
    c.info = read_file_info(r);
    c.holder_id = r.str();
    c.ip = r.str();
    c.port = r.u16();
    c.version = r.u64();
    c.age_ms = r.u32();
    check_file(c.info);
    check_holder(c.holder_id);
    if (!valid_ipv4(c.ip) || c.port == 0) throw std::runtime_error("catalog: bad holder address");
    if (c.version == 0) throw std::runtime_error("catalog: version 0");
    return c;
}

std::vector<CatalogRecord> read_records(ByteReader& r) {
    std::vector<CatalogRecord> out;  // [CN] never pre-allocate from a count the network sent
    for (std::uint32_t n = read_count(r); n > 0; --n) out.push_back(read_record(r));
    return out;
}

void write_records(ByteWriter& w, const std::vector<CatalogRecord>& recs) {
    if (recs.size() > kMaxCatalogEntries) throw std::length_error("catalog: too many entries to send");
    w.u32(static_cast<std::uint32_t>(recs.size()));
    for (const auto& c : recs) write_record(w, c);
}

std::string header(MessageType type, const std::string& sender_id, std::uint16_t port, ByteWriter& body) {
    ByteWriter w;
    w.u8(static_cast<std::uint8_t>(type));
    w.str(sender_id);
    w.u16(port);
    return w.data() + body.data();
}

void check_size(const std::string& frame) {
    if (frame.size() > kMaxCatalogMessage) throw std::runtime_error("catalog: message too big");
}

}  // namespace

// ---------------- wire ----------------

std::string encode_catalog_digest(const std::string& sender_id, std::uint16_t sender_port,
                                  const std::vector<DigestItem>& items) {
    if (items.size() > kMaxCatalogEntries) throw std::length_error("catalog: digest too long");
    ByteWriter w;
    w.u32(static_cast<std::uint32_t>(items.size()));
    for (const DigestItem& d : items) {
        w.digest(d.file_id);
        w.str(d.holder_id);
        w.u64(d.version);
        w.u32(d.age_ms);
    }
    return header(MessageType::CatalogDigest, sender_id, sender_port, w);
}

std::string encode_catalog_update(const std::string& sender_id, std::uint16_t sender_port,
                                  const std::vector<CatalogRecord>& records) {
    ByteWriter w;
    write_records(w, records);
    return header(MessageType::CatalogUpdate, sender_id, sender_port, w);
}

CatalogRequest decode_catalog_request(const std::string& frame) {
    check_size(frame);
    ByteReader r(frame);
    CatalogRequest q;
    q.type = r.u8();
    q.sender_id = r.str();
    q.sender_port = r.u16();
    if (!valid_peer_id(q.sender_id) || q.sender_port == 0) throw std::runtime_error("catalog: bad sender");
    if (q.type == static_cast<std::uint8_t>(MessageType::CatalogDigest)) {
        for (std::uint32_t n = read_count(r); n > 0; --n) {
            DigestItem d;
            d.file_id = r.digest();
            d.holder_id = r.str();
            d.version = r.u64();
            d.age_ms = r.u32();
            check_holder(d.holder_id);
            if (d.version == 0) throw std::runtime_error("catalog: version 0");
            q.digest.push_back(std::move(d));
        }
    } else if (q.type == static_cast<std::uint8_t>(MessageType::CatalogUpdate)) {
        q.records = read_records(r);
    } else {
        throw std::runtime_error("catalog: not a catalog message");
    }
    r.expect_end();
    return q;
}

std::string encode_digest_reply(const std::vector<CatalogRecord>& records, const std::vector<CatalogKey>& wants) {
    if (wants.size() > kMaxCatalogEntries) throw std::length_error("catalog: too many wants");
    ByteWriter w;
    w.u8(static_cast<std::uint8_t>(PieceStatus::Ok));
    write_records(w, records);
    w.u32(static_cast<std::uint32_t>(wants.size()));
    for (const CatalogKey& k : wants) {
        w.digest(k.file_id);
        w.str(k.holder_id);
    }
    return w.data();
}

void decode_digest_reply(const std::string& reply, std::vector<CatalogRecord>& records,
                         std::vector<CatalogKey>& wants) {
    check_size(reply);
    if (reply.empty()) throw std::runtime_error("catalog: empty reply");
    if (static_cast<std::uint8_t>(reply[0]) != static_cast<std::uint8_t>(PieceStatus::Ok))
        throw std::runtime_error("peer refused CATALOG_DIGEST: " + reply.substr(1));
    const std::string body = reply.substr(1);
    ByteReader r(body);
    records = read_records(r);
    wants.clear();
    for (std::uint32_t n = read_count(r); n > 0; --n) {
        CatalogKey k;
        k.file_id = r.digest();
        k.holder_id = r.str();
        check_holder(k.holder_id);
        wants.push_back(std::move(k));
    }
    r.expect_end();
}

// ---------------- Catalog ----------------

Catalog::Catalog(std::string self_id, std::chrono::milliseconds timeout)
    : self_id_(std::move(self_id)), timeout_(timeout) {
    // [DS] Versions start at the wall clock in ms, so they are also rough
    // timestamps, and a holder's later files always get higher numbers.
    next_version_ = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                                   std::chrono::system_clock::now().time_since_epoch())
                                                   .count());
}

std::string Catalog::key(const Sha256Digest& file_id, const std::string& holder) { return raw(file_id) + holder; }

std::uint32_t Catalog::age_ms(CatalogClock::time_point now, CatalogClock::time_point then) {
    const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(now - then).count();
    return static_cast<std::uint32_t>(std::clamp<long long>(ms, 0, 0xFFFFFFFFLL));
}

bool Catalog::blocked(const std::string& holder, CatalogClock::time_point seen) const {
    auto gone = removed_.find(holder);
    return gone != removed_.end() && seen <= gone->second;
}

void Catalog::set_local(const std::vector<FileInfo>& files) {
    std::lock_guard<std::mutex> lock(mu_);
    for (const FileInfo& f : files) {
        const std::string k = raw(f.file_id);
        if (local_.count(k) == 0) local_.emplace(k, Local{f, ++next_version_});
    }
}

std::vector<DigestItem> Catalog::digest(CatalogClock::time_point now) const {
    std::vector<DigestItem> out;
    std::lock_guard<std::mutex> lock(mu_);
    for (const auto& kv : local_) out.push_back({kv.second.info.file_id, self_id_, kv.second.version, 0});
    for (const auto& kv : entries_)
        out.push_back({kv.second.info.file_id, kv.second.holder_id, kv.second.version, age_ms(now, kv.second.confirmed)});
    return out;
}

void Catalog::compare(const std::vector<DigestItem>& theirs, const std::string& their_id,
                      CatalogClock::time_point now, std::vector<CatalogRecord>& send,
                      std::vector<CatalogKey>& want) {
    send.clear();
    want.clear();
    // [DAA] Index their digest in a hash map once: then each of our n
    // entries is checked in O(1), so the whole comparison is O(n + m).
    std::unordered_map<std::string, const DigestItem*> idx;
    for (const DigestItem& d : theirs) idx[key(d.file_id, d.holder_id)] = &d;

    std::lock_guard<std::mutex> lock(mu_);
    // 1) What do they have that we lack or have older?
    for (const DigestItem& d : theirs) {
        if (d.holder_id == self_id_) continue;  // we know our own files best
        if (std::chrono::milliseconds(d.age_ms) >= timeout_) continue;
        const auto seen = now - std::chrono::milliseconds(d.age_ms);
        if (blocked(d.holder_id, seen)) continue;
        auto it = entries_.find(key(d.file_id, d.holder_id));
        if (it == entries_.end()) {
            if (entries_.size() + local_.size() + want.size() < kMaxCatalogEntries) want.push_back({d.file_id, d.holder_id});
        } else if (d.version > it->second.version) {
            want.push_back({d.file_id, d.holder_id});
        } else if (d.version == it->second.version && seen > it->second.confirmed) {
            // [DBMS] Same row, fresher news: only the age changes (cheap, no full entry needed).
            it->second.confirmed = seen;
        }
    }
    // 2) What do we have that they lack or have older?
    auto behind = [&](const Sha256Digest& id, const std::string& holder, std::uint64_t version) {
        auto t = idx.find(key(id, holder));
        return t == idx.end() || t->second->version < version;
    };
    for (const auto& kv : local_) {
        if (send.size() >= kMaxCatalogEntries) break;
        if (behind(kv.second.info.file_id, self_id_, kv.second.version))
            send.push_back({kv.second.info, self_id_, "", 0, kv.second.version, 0});
    }
    for (const auto& kv : entries_) {
        if (send.size() >= kMaxCatalogEntries) break;
        const Entry& e = kv.second;
        if (e.holder_id == their_id) continue;  // they know their own files best
        if (behind(e.info.file_id, e.holder_id, e.version))
            send.push_back({e.info, e.holder_id, e.ip, e.port, e.version, age_ms(now, e.confirmed)});
    }
}

std::vector<CatalogRecord> Catalog::records(const std::vector<CatalogKey>& keys, CatalogClock::time_point now) const {
    std::vector<CatalogRecord> out;
    std::lock_guard<std::mutex> lock(mu_);
    for (const CatalogKey& k : keys) {
        if (out.size() >= kMaxCatalogEntries) break;
        if (k.holder_id == self_id_) {
            auto it = local_.find(raw(k.file_id));
            if (it != local_.end()) out.push_back({it->second.info, self_id_, "", 0, it->second.version, 0});
            continue;
        }
        auto it = entries_.find(key(k.file_id, k.holder_id));
        if (it != entries_.end()) {
            const Entry& e = it->second;
            out.push_back({e.info, e.holder_id, e.ip, e.port, e.version, age_ms(now, e.confirmed)});
        }
    }
    return out;
}

std::vector<CatalogEvent> Catalog::merge(const std::vector<CatalogRecord>& recs, const std::string& via,
                                         CatalogClock::time_point now) {
    std::vector<CatalogEvent> events;
    std::lock_guard<std::mutex> lock(mu_);
    for (const CatalogRecord& c : recs) {
        if (c.holder_id == self_id_) continue;  // nobody else decides what we have
        const std::chrono::milliseconds age(c.age_ms);
        if (age >= timeout_) { ++rejected_; continue; }  // holder silent too long: dead news
        // [DS] Second-hand news keeps its age, so a dead holder can't be kept
        // alive by peers repeating its entries to each other.
        const auto seen = now - age;
        if (blocked(c.holder_id, seen)) { ++rejected_; continue; }  // from before it left

        const std::string k = key(c.info.file_id, c.holder_id);
        auto it = entries_.find(k);
        if (it == entries_.end()) {
            if (entries_.size() + local_.size() >= kMaxCatalogEntries) { ++rejected_; continue; }
            entries_.emplace(k, Entry{c.info, c.holder_id, c.ip, c.port, c.version, seen});
            events.push_back({CatalogEvent::Kind::Learned, c.info, {c.holder_id, c.ip, c.port}, via});
        } else if (c.version > it->second.version) {
            // [DBMS] Last writer wins: the holder's newer version replaces the row.
            it->second = Entry{c.info, c.holder_id, c.ip, c.port, c.version, std::max(seen, it->second.confirmed)};
        } else if (c.version == it->second.version && seen > it->second.confirmed) {
            it->second.confirmed = seen;  // same row, fresher news
        }
        // Older version: ignored.
    }
    return events;
}

std::vector<CatalogEvent> Catalog::remove_holder(const std::string& holder, CatalogClock::time_point now) {
    std::vector<CatalogEvent> events;
    std::lock_guard<std::mutex> lock(mu_);
    removed_[holder] = now;
    for (auto it = entries_.begin(); it != entries_.end();) {
        if (it->second.holder_id == holder) {
            const Entry& e = it->second;
            events.push_back({CatalogEvent::Kind::Removed, e.info, {e.holder_id, e.ip, e.port}, ""});
            it = entries_.erase(it);
        } else {
            ++it;
        }
    }
    return events;
}

std::vector<CatalogEvent> Catalog::expire(CatalogClock::time_point now) {
    // [DS] Soft state, as in discovery: an entry lives only while its holder
    // keeps vouching for it. No "delete" message is needed when a peer dies.
    std::vector<CatalogEvent> events;
    std::lock_guard<std::mutex> lock(mu_);
    for (auto it = entries_.begin(); it != entries_.end();) {
        if (now - it->second.confirmed > timeout_) {
            const Entry& e = it->second;
            events.push_back({CatalogEvent::Kind::Expired, e.info, {e.holder_id, e.ip, e.port}, ""});
            it = entries_.erase(it);
        } else {
            ++it;
        }
    }
    // A tombstone older than the timeout is useless: news that old is
    // refused by the age check anyway.
    for (auto it = removed_.begin(); it != removed_.end();)
        it = (now - it->second > timeout_) ? removed_.erase(it) : std::next(it);
    return events;
}

std::vector<CatalogFile> Catalog::files(CatalogClock::time_point now) const {
    // [DAA] Group the (file, holder) rows by file: hash map file_id -> file.
    std::unordered_map<std::string, CatalogFile> by_file;
    {
        std::lock_guard<std::mutex> lock(mu_);
        for (const auto& kv : local_) {
            CatalogFile& f = by_file[kv.first];
            f.info = kv.second.info;
            f.holders.push_back({{self_id_, "", 0}, kv.second.version, 0, true});
        }
        for (const auto& kv : entries_) {
            const Entry& e = kv.second;
            auto it = by_file.find(raw(e.info.file_id));
            if (it == by_file.end()) it = by_file.emplace(raw(e.info.file_id), CatalogFile{e.info, {}}).first;
            it->second.holders.push_back({{e.holder_id, e.ip, e.port}, e.version, age_ms(now, e.confirmed), false});
        }
    }
    std::vector<CatalogFile> out;
    for (auto& kv : by_file) {
        auto& h = kv.second.holders;
        std::sort(h.begin(), h.end(), [](const CatalogHolder& a, const CatalogHolder& b) {
            return a.self != b.self ? a.self : a.addr.peer_id < b.addr.peer_id;
        });
        out.push_back(std::move(kv.second));
    }
    std::sort(out.begin(), out.end(), [](const CatalogFile& a, const CatalogFile& b) {
        return a.info.name != b.info.name ? a.info.name < b.info.name : a.info.file_id < b.info.file_id;
    });
    return out;
}

std::size_t Catalog::size() const {
    std::lock_guard<std::mutex> lock(mu_);
    return entries_.size() + local_.size();
}

// ---------------- CatalogService ----------------

CatalogService::CatalogService(CatalogConfig cfg, std::string self_id, std::uint16_t tcp_port, PeersFn peers,
                               FilesFn files, EventHandler on_event)
    : cfg_(cfg),
      self_id_(std::move(self_id)),
      tcp_port_(tcp_port),
      peers_(std::move(peers)),
      files_(std::move(files)),
      on_event_(std::move(on_event)),
      catalog_(self_id_, cfg.timeout) {}

CatalogService::~CatalogService() { stop(); }

void CatalogService::start() {
    std::lock_guard<std::mutex> lock(mu_);
    if (running_) return;
    running_ = true;
    thread_ = std::thread([this] { loop(); });
}

void CatalogService::stop() {
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (!running_) return;
        running_ = false;
    }
    cv_.notify_all();
    if (thread_.joinable()) thread_.join();
}

void CatalogService::emit(const std::vector<CatalogEvent>& events) {
    if (!on_event_) return;
    for (const auto& e : events) on_event_(e);
}

void CatalogService::refresh_local() {
    if (files_) catalog_.set_local(files_());
}

void CatalogService::forget_holder(const std::string& peer_id) {
    emit(catalog_.remove_holder(peer_id, CatalogClock::now()));
}

std::vector<CatalogFile> CatalogService::files() const { return catalog_.files(CatalogClock::now()); }

void CatalogService::fix_outgoing(std::vector<CatalogRecord>& recs, const std::string& local_ip,
                                  const std::string& peer_ip) const {
    for (CatalogRecord& c : recs) {
        if (c.holder_id == self_id_) {
            c.ip = local_ip;  // the address the other side reached us at
            c.port = tcp_port_;
        } else if (is_loopback(c.ip) && !is_loopback(peer_ip)) {
            c.ip = local_ip;  // that holder runs on our machine
        }
    }
}

void CatalogService::fix_incoming(std::vector<CatalogRecord>& recs, const std::string& sender_id,
                                  const std::string& sender_ip, std::uint16_t sender_port) {
    for (CatalogRecord& c : recs) {
        if (c.holder_id == sender_id) {
            // [CN] As in discovery: the sender's address comes from the TCP
            // connection, not from what the message claims.
            c.ip = sender_ip;
            c.port = sender_port;
            c.age_ms = 0;  // it is telling us itself, right now
        }
    }
}

std::optional<std::string> CatalogService::handle_tcp(const std::string& request, const std::string& from_ip,
                                                      const std::string& local_ip) {
    if (request.empty()) return std::nullopt;
    const auto type = static_cast<std::uint8_t>(request[0]);
    if (type != static_cast<std::uint8_t>(MessageType::CatalogDigest) &&
        type != static_cast<std::uint8_t>(MessageType::CatalogUpdate))
        return std::nullopt;

    CatalogRequest q;
    try {
        q = decode_catalog_request(request);
    } catch (const std::exception& e) {
        // [CN] A malformed or oversized message is rejected WHOLE: nothing
        // from it is applied, the sender gets an error status.
        return bad_request(e.what());
    }
    if (q.sender_id == self_id_) return bad_request("catalog: that is my own id");
    const auto now = CatalogClock::now();

    if (q.type == static_cast<std::uint8_t>(MessageType::CatalogUpdate)) {
        fix_incoming(q.records, q.sender_id, from_ip, q.sender_port);
        emit(catalog_.merge(q.records, q.sender_id, now));
        return ok_reply();
    }

    // CATALOG_DIGEST: refresh ages, send what they lack, ask for what we lack.
    refresh_local();
    // The sender's own entries in its digest are fresh (age 0) by definition.
    for (DigestItem& d : q.digest)
        if (d.holder_id == q.sender_id) d.age_ms = 0;
    std::vector<CatalogRecord> send;
    std::vector<CatalogKey> want;
    catalog_.compare(q.digest, q.sender_id, now, send, want);
    fix_outgoing(send, local_ip, from_ip);
    return encode_digest_reply(send, want);
}

void CatalogService::sync_with(const PeerAddress& peer) {
    // [OS] RAII socket: closed on every path out of this function, even
    // when a malformed reply throws, so a gossip round never leaks an fd.
    Socket conn = tcp_connect(peer.ip, peer.port, kConnectTimeoutMs);
    set_timeouts(conn, kIoTimeoutSeconds);
    const std::string their_ip = remote_ip(conn);
    const std::string my_ip = local_ip(conn);

    refresh_local();
    send_message(conn, encode_catalog_digest(self_id_, tcp_port_, catalog_.digest(CatalogClock::now())));
    std::string reply;
    if (!recv_message(conn, reply)) throw std::runtime_error("catalog: peer closed the connection");
    std::vector<CatalogRecord> recs;
    std::vector<CatalogKey> want;
    decode_digest_reply(reply, recs, want);

    const auto now = CatalogClock::now();
    fix_incoming(recs, peer.peer_id, their_ip, peer.port);
    emit(catalog_.merge(recs, peer.peer_id, now));

    if (want.empty()) return;
    std::vector<CatalogRecord> give = catalog_.records(want, now);
    fix_outgoing(give, my_ip, their_ip);
    send_message(conn, encode_catalog_update(self_id_, tcp_port_, give));
    if (!recv_message(conn, reply) || reply.empty() ||
        static_cast<std::uint8_t>(reply[0]) != static_cast<std::uint8_t>(PieceStatus::Ok))
        throw std::runtime_error("catalog: peer refused CATALOG_UPDATE");
}

void CatalogService::loop() {
    std::mt19937 rng(std::random_device{}());
    std::unique_lock<std::mutex> lock(mu_);
    while (running_) {
        // [OS] Sleep one interval, but wake at once on stop().
        if (cv_.wait_for(lock, cfg_.interval, [this] { return !running_; })) break;
        lock.unlock();  // no lock during network I/O

        emit(catalog_.expire(CatalogClock::now()));
        std::vector<PeerAddress> peers = peers_ ? peers_() : std::vector<PeerAddress>{};
        // [DAA] Randomised gossip: each round, talk to `fanout` peers chosen
        // at random. A rumour then reaches all N peers in O(log N) rounds
        // with high probability, with no coordinator and O(fanout) work
        // per peer per round, however big the network.
        std::shuffle(peers.begin(), peers.end(), rng);
        if (peers.size() > cfg_.fanout) peers.resize(cfg_.fanout);
        // [OS] One short-lived thread per target, so one unreachable peer
        // (1.5 s connect timeout) doesn't delay the others; all are joined
        // before the next round.
        std::vector<std::thread> threads;
        for (const PeerAddress& p : peers) {
            threads.emplace_back([this, p] {
                try {
                    sync_with(p);
                } catch (const std::exception&) {
                    // [DS] Unreachable or misbehaving: skip it. Another peer
                    // will be picked next round; gossip tolerates failures.
                }
            });
        }
        for (auto& t : threads) t.join();
        lock.lock();
    }
}

}  // namespace p2p
