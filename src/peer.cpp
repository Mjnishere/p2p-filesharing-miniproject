#include "p2p/peer.hpp"

#include <algorithm>
#include <cctype>
#include <random>
#include <stdexcept>
#include <utility>

#include "p2p/sha256.hpp"
#include "p2p/socket.hpp"

namespace fs = std::filesystem;

namespace p2p {

FileInfo to_file_info(const Metainfo& m) {
    return FileInfo{m.file_id, m.name, m.size, m.piece_count()};
}

std::string make_peer_id() {
    std::random_device rd;
    Sha256Digest d{};
    for (auto& b : d) b = static_cast<std::uint8_t>(rd());
    return Sha256::to_hex(d).substr(0, 16);
}

FileInfo resolve_query(const std::vector<FileListing>& listing, const std::string& query) {
    std::string lower = query;
    std::transform(lower.begin(), lower.end(), lower.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    const bool hex = !lower.empty() && std::all_of(lower.begin(), lower.end(), [](char c) {
        return std::isxdigit(static_cast<unsigned char>(c)) != 0;
    });

    // 1) File ID, or a prefix of one (at least 6 hex characters).
    if (hex && lower.size() >= 6) {
        std::vector<const FileListing*> hits;
        for (const auto& l : listing)
            if (Sha256::to_hex(l.info.file_id).compare(0, lower.size(), lower) == 0) hits.push_back(&l);
        if (hits.size() == 1) return hits[0]->info;
        if (hits.size() > 1) throw std::runtime_error("ID prefix \"" + query + "\" matches several files; type more of it");
    }
    // 2) Exact file name.
    std::vector<const FileListing*> hits;
    for (const auto& l : listing)
        if (l.info.name == query) hits.push_back(&l);
    if (hits.size() == 1) return hits[0]->info;
    if (hits.size() > 1) {
        std::string ids;
        for (const auto* h : hits) ids += "\n  " + Sha256::to_hex(h->info.file_id);
        throw std::runtime_error("several different files are named \"" + query +
                                 "\"; use one of these IDs:" + ids);
    }
    throw std::runtime_error("no file \"" + query + "\" on the network (try 'list')");
}

// ---------------- Peer ----------------

Peer::Peer(PeerConfig config) : cfg_(std::move(config)), peer_id_(make_peer_id()) {}

Peer::~Peer() { stop(); }

void Peer::say(const std::string& msg) const {
    if (cfg_.log) cfg_.log(msg);
}

void Peer::start() {
    if (started_) return;
    fs::create_directories(cfg_.folder);
    files_.add_folder(cfg_.folder);
    // [OS] The server runs in its own threads, so we keep serving pieces to
    // others while this thread waits for the user's next command.
    service_.start(cfg_.port, [this](const Socket& conn) { files_.serve_connection(conn); });
    started_ = true;
    announce_now();
    announcer_ = std::thread([this] { announce_loop(); });
}

void Peer::stop() {
    if (!started_) return;
    {
        std::lock_guard<std::mutex> lock(announce_mu_);
        stopping_ = true;
    }
    announce_cv_.notify_all();
    if (announcer_.joinable()) announcer_.join();
    service_.stop();
    started_ = false;
}

void Peer::announce_loop() {
    std::unique_lock<std::mutex> lock(announce_mu_);
    while (!stopping_) {
        // [OS] Sleep for the interval, but wake immediately if stop() is
        // called: wait_for returns true as soon as stopping_ becomes true.
        if (announce_cv_.wait_for(lock, cfg_.announce_interval, [this] { return stopping_; })) break;
        lock.unlock();
        announce_now();  // don't hold the lock during network I/O
        lock.lock();
    }
}

std::vector<FileInfo> Peer::local_files() const {
    std::vector<FileInfo> out;
    for (const SharedFile* f : files_.files()) out.push_back(to_file_info(f->meta));
    return out;
}

bool Peer::announce_now() {
    try {
        tracker_announce(cfg_.tracker, peer_id_, port(), local_files());
        if (!tracker_ok_.exchange(true)) say("Tracker is reachable again");
        return true;
    } catch (const std::exception& e) {
        if (tracker_ok_.exchange(false))
            say("Tracker unreachable (" + std::string(e.what()) + "); will keep retrying");
        return false;
    }
}

FileInfo Peer::share(const fs::path& file) {
    if (!fs::is_regular_file(file)) throw std::invalid_argument("not a file: " + file.string());
    Metainfo meta = create_metainfo(file);
    const FileInfo info = to_file_info(meta);
    if (files_.find(meta.file_id) != nullptr) {
        say("Already sharing " + meta.name);
        return info;
    }
    save_metainfo(meta, cfg_.folder / (meta.name + ".meta"));
    files_.add_file(fs::absolute(file), std::move(meta));
    announce_now();
    return info;
}

std::vector<FileListing> Peer::list() const { return tracker_list(cfg_.tracker); }

std::vector<PeerListing> Peer::peers() const { return tracker_peers(cfg_.tracker); }

GetResult Peer::get(const std::string& query) {
    const FileInfo wanted = resolve_query(tracker_list(cfg_.tracker), query);
    if (files_.find(wanted.file_id) != nullptr)
        throw std::runtime_error("you already have " + wanted.name);

    std::vector<PeerAddress> holders = tracker_lookup(cfg_.tracker, wanted.file_id);
    holders.erase(std::remove_if(holders.begin(), holders.end(),
                                 [this](const PeerAddress& p) { return p.peer_id == peer_id_; }),
                  holders.end());
    if (holders.empty()) throw std::runtime_error("no other peer is sharing " + wanted.name);

    // [DAA] Random order spreads downloads over all seeders instead of
    // everyone hammering the first one in the list.
    std::shuffle(holders.begin(), holders.end(), std::mt19937(std::random_device{}()));

    std::string last_error;
    for (const PeerAddress& src : holders) {
        const std::string where = src.ip + ":" + std::to_string(src.port);
        try {
            say("Connecting to peer " + where + " ...");
            Socket conn = tcp_connect(src.ip, src.port);
            set_timeouts(conn, 15);
            Metainfo meta = fetch_metainfo(conn, wanted.file_id);  // GET_META
            if (fs::exists(cfg_.folder / meta.name))
                throw std::invalid_argument("a different file named \"" + meta.name +
                                            "\" already exists in " + cfg_.folder.string());
            say("Downloading " + meta.name + " (" + std::to_string(meta.size) + " bytes, " +
                std::to_string(meta.piece_count()) + " pieces) from " + where);

            const std::uint32_t total = meta.piece_count();
            const std::uint32_t step = std::max<std::uint32_t>(1, total / 10);
            std::uint32_t done = 0;
            DownloadOptions opt;
            opt.on_event = [&](const PieceEvent& e) {
                if (e.kind == PieceEvent::Kind::ResumeVerified || e.kind == PieceEvent::Kind::Downloaded) {
                    ++done;
                    if (done % step == 0 || done == total)
                        say("  " + std::to_string(done) + "/" + std::to_string(total) + " pieces");
                } else if (e.kind == PieceEvent::Kind::HashMismatch) {
                    say("  piece " + std::to_string(e.index) + " failed its hash check, retrying");
                }
            };
            PieceDownloadResult stats = download_pieces(conn, meta, cfg_.folder, opt);

            // Done and verified: become a seeder for this file too.
            save_metainfo(meta, cfg_.folder / (meta.name + ".meta"));
            const FileInfo info = to_file_info(meta);
            files_.add_file(stats.saved_path, std::move(meta));
            announce_now();
            return GetResult{info, stats.saved_path, src, stats};
        } catch (const std::invalid_argument&) {
            throw;  // our side refuses (unsafe name / would overwrite): no point retrying
        } catch (const std::exception& e) {
            last_error = where + ": " + e.what();
            say("  peer " + where + " failed: " + e.what() + " (progress is kept)");
        }
    }
    throw std::runtime_error("could not download " + wanted.name + " from any peer (last error: " +
                             last_error + ")");
}

}  // namespace p2p
