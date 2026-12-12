#include "p2p/peer.hpp"

#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <random>
#include <stdexcept>
#include <thread>
#include <unordered_map>
#include <utility>

#include "p2p/framing.hpp"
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

std::pair<std::string, std::uint16_t> parse_host_port(const std::string& text) {
    const auto colon = text.rfind(':');
    const std::string host = colon == std::string::npos ? "" : text.substr(0, colon);
    char* end = nullptr;
    const long port = colon == std::string::npos ? 0 : std::strtol(text.c_str() + colon + 1, &end, 10);
    if (host.empty() || port <= 0 || port > 65535 || end == nullptr || *end != '\0')
        throw std::invalid_argument("bad address \"" + text + "\" (expected ip:port, e.g. 192.168.1.20:6881)");
    return {host, static_cast<std::uint16_t>(port)};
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
    service_.start(cfg_.port, [this](const Socket& conn) { serve(conn); });
    started_ = true;

    if (uses_tracker()) {
        announce_now();
        announcer_ = std::thread([this] { announce_loop(); });
        return;
    }
    // [E3] The catalog exists before discovery starts, so discovery's
    // "peer left" events can always reach it.
    catalog_ = std::make_unique<CatalogService>(
        cfg_.catalog, peer_id_, port(),
        [this] {  // gossip partners: everyone discovery knows
            std::vector<PeerAddress> out;
            if (discovery_ready_)
                for (const DiscoveredPeer& d : discovery_->peers()) out.push_back({d.peer_id, d.ip, d.tcp_port});
            return out;
        },
        [this] { return local_files(); },
        [this](const CatalogEvent& e) {
            const std::string file = e.info.name + " (" + Sha256::to_hex(e.info.file_id).substr(0, 16) + ")";
            const std::string who = "peer " + e.holder.peer_id + " at " + e.holder.ip + ":" + std::to_string(e.holder.port);
            switch (e.kind) {
                case CatalogEvent::Kind::Learned: say("[E3] catalog: learned " + file + " on " + who + ", from peer " + e.via); break;
                case CatalogEvent::Kind::Removed: say("[E3] catalog: dropped " + file + " on " + who + " (peer left)"); break;
                case CatalogEvent::Kind::Expired: say("[E3] catalog: dropped " + file + " on " + who + " (no fresh news)"); break;
            }
        });
    catalog_->refresh_local();
    catalog_ready_ = true;

    discovery_ = std::make_unique<Discovery>(cfg_.discovery, peer_id_, port(), [this](const DiscoveryEvent& e) {
        const std::string who = e.peer.peer_id + " at " + e.peer.ip + ":" + std::to_string(e.peer.tcp_port);
        std::string how = std::string("via ") + to_string(e.peer.via);
        if (!e.peer.learned_from.empty()) how += " (listed by " + e.peer.learned_from + ")";
        switch (e.kind) {
            case DiscoveryEvent::Kind::Discovered: say("[E2] discovered peer " + who + " " + how); break;
            case DiscoveryEvent::Kind::Left: say("[E2] peer " + who + " left (BYE)"); break;
            case DiscoveryEvent::Kind::TimedOut: say("[E2] peer " + who + " left (silent too long)"); break;
        }
        // [DS] A peer that left takes its catalog entries with it, at once,
        // and leaves a tombstone so older gossip can't bring them back.
        if (e.kind != DiscoveryEvent::Kind::Discovered && catalog_ready_) catalog_->forget_holder(e.peer.peer_id);
    });
    try {
        discovery_->start();
    } catch (...) {
        service_.stop();
        started_ = false;
        throw;
    }
    discovery_ready_ = true;
    catalog_->start();

    // --connect: ask these peers for their peer tables now. A failure is not
    // fatal: the address is remembered and retried while we know nobody.
    for (const std::string& addr : cfg_.connect) {
        const auto hp = parse_host_port(addr);
        discovery_->remember(hp.first, hp.second);
        try {
            const ConnectResult r = discovery_->connect(hp.first, hp.second);
            say("[E2] connected to " + addr + " (peer " + r.peer_id + "): learned " + std::to_string(r.learned) +
                " new peer(s)");
        } catch (const std::exception& e) {
            say("[E2] could not connect to " + addr + ": " + e.what() + " (will retry)");
        }
    }
}

void Peer::serve(const Socket& conn) {
    // [CN] One TCP port, two kinds of message: discovery (PEERS_REQ, HELLO)
    // goes to Discovery, everything else (pieces, .meta, file lists) to
    // the PieceServer. The first byte of each frame says which.
    std::string request;
    std::string from, local;
    try {
        from = remote_ip(conn);
        local = local_ip(conn);
    } catch (const std::exception&) {
        return;
    }
    while (recv_message(conn, request)) {
        std::optional<std::string> reply;
        if (discovery_ready_) reply = discovery_->handle_tcp(request, from, local);
        if (!reply && catalog_ready_) reply = catalog_->handle_tcp(request, from, local);
        send_message(conn, reply ? *reply : files_.handle_request(request));
    }
}

ConnectResult Peer::connect(const std::string& address) {
    if (!discovery_ready_) throw std::runtime_error("connect works only without --tracker");
    const auto hp = parse_host_port(address);
    return discovery_->connect(hp.first, hp.second);
}

std::vector<std::string> Peer::broadcast_targets() const {
    return discovery_ready_ ? discovery_->broadcast_targets() : std::vector<std::string>{};
}

void Peer::stop(bool send_goodbye) {
    if (!started_) return;
    if (uses_tracker()) {
        {
            std::lock_guard<std::mutex> lock(announce_mu_);
            stopping_ = true;
        }
        announce_cv_.notify_all();
        if (announcer_.joinable()) announcer_.join();  // no announce can race the LEAVE
        if (send_goodbye) {
            try {
                tracker_leave(*cfg_.tracker, peer_id_);
            } catch (const std::exception&) {
                // Tracker down: it will forget us after 90 s anyway.
            }
        }
    } else if (discovery_) {
        if (catalog_) catalog_->stop();  // no gossip round can race the BYE
        discovery_->stop(send_goodbye);  // BYE (multicast + broadcast)
    }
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
    if (!uses_tracker()) return true;
    try {
        tracker_announce(*cfg_.tracker, peer_id_, port(), local_files());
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
    announce_now();  // multicast mode: nothing to do, others will ask us
    if (catalog_ready_) catalog_->refresh_local();  // gets a new version; spreads next round
    return info;
}

std::vector<NetworkFile> Peer::gather_network_files() {
    const std::vector<DiscoveredPeer> peers = discovery_ ? discovery_->peers() : std::vector<DiscoveredPeer>{};
    // [CN] Ask every discovered peer for its file list over TCP, all at the
    // same time (one short-lived thread each), with a 2 s connect timeout so
    // a peer that just vanished can't stall the command.
    std::vector<std::vector<FileInfo>> answers(peers.size());
    std::vector<std::string> errors(peers.size());
    std::vector<std::thread> threads;
    for (std::size_t i = 0; i < peers.size(); ++i) {
        threads.emplace_back([&, i] {
            try {
                Socket conn = tcp_connect(peers[i].ip, peers[i].tcp_port, 2000);
                set_timeouts(conn, 5);
                answers[i] = fetch_file_list(conn);
            } catch (const std::exception& e) {
                errors[i] = e.what();
            }
        });
    }
    for (auto& t : threads) t.join();

    // [DS] Merge the answers: hash map file_id -> (info, holders).
    std::unordered_map<std::string, NetworkFile> merged;
    std::vector<std::string> order;
    for (std::size_t i = 0; i < peers.size(); ++i) {
        if (!errors[i].empty()) {
            say("  peer " + peers[i].peer_id + " did not answer: " + errors[i]);
            continue;
        }
        for (const FileInfo& f : answers[i]) {
            const std::string key(reinterpret_cast<const char*>(f.file_id.data()), f.file_id.size());
            auto it = merged.find(key);
            if (it == merged.end()) {
                it = merged.emplace(key, NetworkFile{f, {}}).first;
                order.push_back(key);
            }
            it->second.holders.push_back({peers[i].peer_id, peers[i].ip, peers[i].tcp_port});
        }
    }
    std::vector<NetworkFile> out;
    for (const auto& k : order) out.push_back(std::move(merged[k]));
    std::sort(out.begin(), out.end(),
              [](const NetworkFile& a, const NetworkFile& b) { return a.info.name < b.info.name; });
    return out;
}

std::vector<FileListing> Peer::list() {
    if (uses_tracker()) return tracker_list(*cfg_.tracker);
    std::vector<FileListing> out;
    // Our own files are on the network too (others can download them).
    std::vector<NetworkFile> net = gather_network_files();
    for (const FileInfo& mine : local_files()) {
        const bool known = std::any_of(net.begin(), net.end(),
                                       [&](const NetworkFile& n) { return n.info.file_id == mine.file_id; });
        if (!known) net.push_back({mine, {}});
    }
    for (const NetworkFile& n : net) {
        const bool mine = files_.find(n.info.file_id) != nullptr;
        out.push_back({n.info, static_cast<std::uint32_t>(n.holders.size()) + (mine ? 1u : 0u)});
    }
    std::sort(out.begin(), out.end(),
              [](const FileListing& a, const FileListing& b) { return a.info.name < b.info.name; });
    return out;
}

std::vector<PeerListing> Peer::peers() const {
    if (uses_tracker()) return tracker_peers(*cfg_.tracker);
    std::vector<PeerListing> out;
    if (!discovery_) return out;
    const auto now = DiscoveryClock::now();
    for (const DiscoveredPeer& d : discovery_->peers()) {
        const auto age = std::chrono::duration_cast<std::chrono::seconds>(now - d.last_seen).count();
        out.push_back({{d.peer_id, d.ip, d.tcp_port}, 0, static_cast<std::uint32_t>(std::max<long long>(0, age)),
                       to_string(d.via)});
    }
    return out;
}

GetResult Peer::get(const std::string& query) {
    if (uses_tracker()) {
        const FileInfo wanted = resolve_query(tracker_list(*cfg_.tracker), query);
        if (files_.find(wanted.file_id) != nullptr) throw std::runtime_error("you already have " + wanted.name);
        return download_from(wanted, tracker_lookup(*cfg_.tracker, wanted.file_id));
    }
    // Multicast mode: no tracker. Ask the peers themselves who has what.
    const std::vector<NetworkFile> net = gather_network_files();
    std::vector<FileListing> listing;
    for (const auto& n : net) listing.push_back({n.info, static_cast<std::uint32_t>(n.holders.size())});
    const FileInfo wanted = resolve_query(listing, query);
    if (files_.find(wanted.file_id) != nullptr) throw std::runtime_error("you already have " + wanted.name);
    for (const auto& n : net)
        if (n.info.file_id == wanted.file_id) return download_from(wanted, n.holders);
    throw std::logic_error("resolved file vanished");
}

std::vector<CatalogFile> Peer::catalog() const {
    if (!catalog_ready_) throw std::runtime_error("the catalog works only without --tracker");
    return catalog_->files();
}

GetResult Peer::fetch(const std::string& query) {
    if (!catalog_ready_) throw std::runtime_error("fetch works only without --tracker");
    // Everything comes from our local copy of the catalog: no LIST_FILES
    // round, and holders may be peers we never talked to.
    const std::vector<CatalogFile> cat = catalog_->files();
    std::vector<FileListing> listing;
    for (const auto& f : cat) listing.push_back({f.info, static_cast<std::uint32_t>(f.holders.size())});
    const FileInfo wanted = resolve_query(listing, query);
    if (files_.find(wanted.file_id) != nullptr) throw std::runtime_error("you already have " + wanted.name);
    for (const auto& f : cat) {
        if (f.info.file_id != wanted.file_id) continue;
        std::vector<PeerAddress> holders;
        for (const CatalogHolder& h : f.holders)
            if (!h.self) holders.push_back(h.addr);
        // download_from() checks the .meta's file ID, every piece and the
        // whole file, so a wrong catalog entry can't corrupt the download.
        return download_from(wanted, holders);
    }
    throw std::logic_error("resolved file vanished");
}

GetResult Peer::download_from(const FileInfo& wanted, std::vector<PeerAddress> holders) {
    holders.erase(std::remove_if(holders.begin(), holders.end(),
                                 [this](const PeerAddress& p) { return p.peer_id == peer_id_; }),
                  holders.end());
    if (holders.empty()) throw std::runtime_error("no other peer is sharing " + wanted.name);

    // [DAA] Random order spreads load: different downloaders start with
    // different seeders instead of all hammering the first one listed.
    std::shuffle(holders.begin(), holders.end(), std::mt19937(std::random_device{}()));

    // 1) GET_META from the first holder that answers.
    Metainfo meta;
    bool have_meta = false;
    std::string last_error;
    for (const PeerAddress& h : holders) {
        try {
            Socket conn = tcp_connect(h.ip, h.port, 3000);
            set_timeouts(conn, 15);
            meta = fetch_metainfo(conn, wanted.file_id);
            have_meta = true;
            break;
        } catch (const std::exception& e) {
            last_error = h.ip + ":" + std::to_string(h.port) + ": " + e.what();
        }
    }
    if (!have_meta) throw std::runtime_error("no peer sent the .meta (last error: " + last_error + ")");
    if (fs::exists(cfg_.folder / meta.name))
        throw std::invalid_argument("a different file named \"" + meta.name + "\" already exists in " +
                                    cfg_.folder.string());

    // 2) Pieces from up to max_parallel_peers holders at the same time.
    std::vector<PeerEndpoint> sources;
    for (const PeerAddress& h : holders) sources.push_back({h.ip, h.port});
    say("Downloading " + meta.name + " (" + std::to_string(meta.size) + " bytes, " +
        std::to_string(meta.piece_count()) + " pieces) from " +
        std::to_string(std::min(sources.size(), cfg_.max_parallel_peers)) + " of " +
        std::to_string(sources.size()) + " peer(s)");
    ParallelOptions opt;
    opt.max_peers = cfg_.max_parallel_peers;
    opt.on_event = cfg_.on_progress;
    ParallelResult stats = download_parallel(meta, sources, cfg_.folder, opt);

    // 3) Done and verified: become a seeder for this file too.
    save_metainfo(meta, cfg_.folder / (meta.name + ".meta"));
    const FileInfo info = to_file_info(meta);
    const fs::path path = stats.saved_path;
    files_.add_file(path, std::move(meta));
    announce_now();
    if (catalog_ready_) catalog_->refresh_local();  // we are a holder now too
    return GetResult{info, path, std::move(stats)};
}

}  // namespace p2p
