#include "p2p/tracker.hpp"

#include <algorithm>
#include <cstdlib>
#include <stdexcept>

#include "p2p/framing.hpp"
#include "p2p/metainfo.hpp"
#include "p2p/wire.hpp"

namespace p2p {

namespace {

constexpr std::uint32_t kMaxFilesPerAnnounce = 100000;

std::string key_of(const Sha256Digest& id) {
    return std::string(reinterpret_cast<const char*>(id.data()), id.size());
}

void write_file_info(ByteWriter& w, const FileInfo& f) {
    w.digest(f.file_id);
    w.str(f.name);
    w.u64(f.size);
    w.u32(f.piece_count);
}

FileInfo read_file_info(ByteReader& r) {
    FileInfo f;
    f.file_id = r.digest();
    f.name = r.str();
    f.size = r.u64();
    f.piece_count = r.u32();
    return f;
}

std::string ok_reply(const ByteWriter& body) {
    return std::string(1, static_cast<char>(TrackerStatus::Ok)) + body.data();
}

std::string error_reply(const std::string& text) {
    return std::string(1, static_cast<char>(TrackerStatus::BadRequest)) + text;
}

}  // namespace

// ---------------- TrackerState ----------------

TrackerState::TrackerState(std::chrono::seconds peer_timeout) : timeout_(peer_timeout) {}

void TrackerState::remove_peer_locked(const std::string& peer_id) {
    auto it = peers_.find(peer_id);
    if (it == peers_.end()) return;
    for (const Sha256Digest& id : it->second.files) {
        auto f = files_.find(key_of(id));
        if (f == files_.end()) continue;
        f->second.holders.erase(peer_id);
        if (f->second.holders.empty()) files_.erase(f);  // nobody has it any more
    }
    peers_.erase(it);
}

void TrackerState::expire_locked(Clock::time_point now) {
    // [DAA] Lazy expiry: instead of a timer per peer, every operation first
    // sweeps out peers silent for longer than the timeout. O(peers) per
    // call, no extra thread, and a dead peer is never handed out.
    std::vector<std::string> dead;
    for (const auto& kv : peers_)
        if (now - kv.second.last_seen > timeout_) dead.push_back(kv.first);
    for (const auto& id : dead) remove_peer_locked(id);
}

void TrackerState::announce(const PeerAddress& peer, const std::vector<FileInfo>& files,
                            Clock::time_point now) {
    std::lock_guard<std::mutex> lock(mu_);
    expire_locked(now);
    remove_peer_locked(peer.peer_id);  // an announce replaces the old file list
    PeerRecord rec{peer, now, {}};
    for (const FileInfo& f : files) {
        FileRecord& fr = files_[key_of(f.file_id)];
        if (fr.holders.empty()) fr.info = f;  // first announcer's name/size win
        if (fr.holders.insert(peer.peer_id).second) rec.files.push_back(f.file_id);
    }
    peers_[peer.peer_id] = std::move(rec);
}

std::vector<FileListing> TrackerState::list_files(Clock::time_point now) {
    std::lock_guard<std::mutex> lock(mu_);
    expire_locked(now);
    std::vector<FileListing> out;
    for (const auto& kv : files_)
        out.push_back({kv.second.info, static_cast<std::uint32_t>(kv.second.holders.size())});
    std::sort(out.begin(), out.end(),
              [](const FileListing& a, const FileListing& b) { return a.info.name < b.info.name; });
    return out;
}

std::vector<PeerAddress> TrackerState::lookup(const Sha256Digest& file_id, Clock::time_point now) {
    std::lock_guard<std::mutex> lock(mu_);
    expire_locked(now);
    std::vector<PeerAddress> out;
    auto f = files_.find(key_of(file_id));
    if (f == files_.end()) return out;
    for (const std::string& peer_id : f->second.holders) out.push_back(peers_.at(peer_id).addr);
    return out;
}

std::vector<PeerListing> TrackerState::list_peers(Clock::time_point now) {
    std::lock_guard<std::mutex> lock(mu_);
    expire_locked(now);
    std::vector<PeerListing> out;
    for (const auto& kv : peers_) {
        const auto age = std::chrono::duration_cast<std::chrono::seconds>(now - kv.second.last_seen);
        out.push_back({kv.second.addr, static_cast<std::uint32_t>(kv.second.files.size()),
                       static_cast<std::uint32_t>(age.count())});
    }
    std::sort(out.begin(), out.end(), [](const PeerListing& a, const PeerListing& b) {
        return a.addr.port != b.addr.port ? a.addr.port < b.addr.port : a.addr.ip < b.addr.ip;
    });
    return out;
}

bool TrackerState::leave(const std::string& peer_id, const std::string& from_ip) {
    // [CN] Peer IDs are public (PEERS lists them), so a LEAVE is only
    // accepted from the same IP address the peer announced from.
    std::lock_guard<std::mutex> lock(mu_);
    auto it = peers_.find(peer_id);
    if (it == peers_.end() || it->second.addr.ip != from_ip) return false;
    remove_peer_locked(peer_id);
    return true;
}

std::string TrackerState::handle_request(const std::string& request, const std::string& observed_ip) {
    try {
        ByteReader r(request);
        const auto type = static_cast<TrackerMessage>(r.u8());
        ByteWriter w;
        switch (type) {
            case TrackerMessage::Announce: {
                PeerAddress peer;
                peer.peer_id = r.str();
                peer.ip = observed_ip;
                peer.port = r.u16();
                const std::uint32_t count = r.u32();
                if (peer.peer_id.empty() || peer.peer_id.size() > 64) return error_reply("bad peer id");
                if (peer.port == 0) return error_reply("bad port");
                if (count > kMaxFilesPerAnnounce) return error_reply("too many files");
                std::vector<FileInfo> files;
                for (std::uint32_t i = 0; i < count; ++i) {
                    FileInfo f = read_file_info(r);
                    if (!is_safe_filename(f.name)) return error_reply("bad file name");
                    files.push_back(std::move(f));
                }
                r.expect_end();
                announce(peer, files);
                return ok_reply(w);
            }
            case TrackerMessage::List: {
                r.expect_end();
                const auto listing = list_files();
                w.u32(static_cast<std::uint32_t>(listing.size()));
                for (const auto& l : listing) {
                    write_file_info(w, l.info);
                    w.u32(l.seeders);
                }
                return ok_reply(w);
            }
            case TrackerMessage::Lookup: {
                const Sha256Digest id = r.digest();
                r.expect_end();
                const auto peers = lookup(id);
                w.u32(static_cast<std::uint32_t>(peers.size()));
                for (const auto& p : peers) {
                    w.str(p.peer_id);
                    w.str(p.ip);
                    w.u16(p.port);
                }
                return ok_reply(w);
            }
            case TrackerMessage::Peers: {
                r.expect_end();
                const auto peers = list_peers();
                w.u32(static_cast<std::uint32_t>(peers.size()));
                for (const auto& p : peers) {
                    w.str(p.addr.peer_id);
                    w.str(p.addr.ip);
                    w.u16(p.addr.port);
                    w.u32(p.file_count);
                    w.u32(p.seconds_since_seen);
                }
                return ok_reply(w);
            }
            case TrackerMessage::Leave: {
                const std::string peer_id = r.str();
                r.expect_end();
                if (!leave(peer_id, observed_ip)) return error_reply("unknown peer, or not your peer id");
                return ok_reply(w);
            }
        }
        return error_reply("unknown message type");
    } catch (const std::exception& e) {
        return error_reply(e.what());  // truncated / malformed request
    }
}

// ---------------- client side ----------------

TrackerAddress parse_tracker_address(const std::string& text) {
    TrackerAddress a;
    const auto colon = text.rfind(':');
    if (colon == std::string::npos) {
        a.host = text;
        return a;
    }
    a.host = text.substr(0, colon);
    const long port = std::strtol(text.c_str() + colon + 1, nullptr, 10);
    if (a.host.empty() || port <= 0 || port > 65535)
        throw std::invalid_argument("bad tracker address \"" + text + "\" (expected host:port)");
    a.port = static_cast<std::uint16_t>(port);
    return a;
}

namespace {

// Send one request, return the reply body (after the OK status byte).
std::string tracker_call(const TrackerAddress& tracker, const ByteWriter& request) {
    Socket conn = tcp_connect(tracker.host, tracker.port);
    set_timeouts(conn, 10);
    send_message(conn, request.data());
    std::string reply;
    if (!recv_message(conn, reply) || reply.empty())
        throw std::runtime_error("tracker closed the connection");
    if (static_cast<std::uint8_t>(reply[0]) != static_cast<std::uint8_t>(TrackerStatus::Ok))
        throw std::runtime_error("tracker error: " + reply.substr(1));
    return reply.substr(1);
}

ByteWriter request_of(TrackerMessage type) {
    ByteWriter w;
    w.u8(static_cast<std::uint8_t>(type));
    return w;
}

}  // namespace

void tracker_announce(const TrackerAddress& tracker, const std::string& peer_id, std::uint16_t port,
                      const std::vector<FileInfo>& files) {
    ByteWriter w = request_of(TrackerMessage::Announce);
    w.str(peer_id);
    w.u16(port);
    w.u32(static_cast<std::uint32_t>(files.size()));
    for (const auto& f : files) write_file_info(w, f);
    tracker_call(tracker, w);
}

std::vector<FileListing> tracker_list(const TrackerAddress& tracker) {
    const std::string body = tracker_call(tracker, request_of(TrackerMessage::List));
    ByteReader r(body);
    std::vector<FileListing> out;
    // Read entries one by one (never pre-allocate from a count we were
    // sent): a lying count just hits "truncated" instead of eating memory.
    for (std::uint32_t n = r.u32(); n > 0; --n) {
        FileListing l;
        l.info = read_file_info(r);
        l.seeders = r.u32();
        out.push_back(std::move(l));
    }
    r.expect_end();
    return out;
}

std::vector<PeerAddress> tracker_lookup(const TrackerAddress& tracker, const Sha256Digest& file_id) {
    ByteWriter w = request_of(TrackerMessage::Lookup);
    w.digest(file_id);
    const std::string body = tracker_call(tracker, w);
    ByteReader r(body);
    std::vector<PeerAddress> out;
    for (std::uint32_t n = r.u32(); n > 0; --n) {
        PeerAddress p;
        p.peer_id = r.str();
        p.ip = r.str();
        p.port = r.u16();
        out.push_back(std::move(p));
    }
    r.expect_end();
    return out;
}

void tracker_leave(const TrackerAddress& tracker, const std::string& peer_id) {
    ByteWriter w = request_of(TrackerMessage::Leave);
    w.str(peer_id);
    tracker_call(tracker, w);
}

std::vector<PeerListing> tracker_peers(const TrackerAddress& tracker) {
    const std::string body = tracker_call(tracker, request_of(TrackerMessage::Peers));
    ByteReader r(body);
    std::vector<PeerListing> out;
    for (std::uint32_t n = r.u32(); n > 0; --n) {
        PeerListing p;
        p.addr.peer_id = r.str();
        p.addr.ip = r.str();
        p.addr.port = r.u16();
        p.file_count = r.u32();
        p.seconds_since_seen = r.u32();
        out.push_back(std::move(p));
    }
    r.expect_end();
    return out;
}

}  // namespace p2p
