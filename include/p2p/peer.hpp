#pragma once
// A peer is server and client at once:
//   - a TcpService thread serves pieces and .meta files to other peers,
//   - an announce thread tells the tracker what we share, every 30 s,
//   - the caller's thread runs commands (share / list / get / peers).

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "p2p/common.hpp"
#include "p2p/metainfo.hpp"
#include "p2p/parallel_download.hpp"
#include "p2p/piece_transfer.hpp"
#include "p2p/tcp_service.hpp"
#include "p2p/tracker.hpp"

namespace p2p {

struct PeerConfig {
    std::uint16_t port = kDefaultPort;  // 0 = any free port
    std::filesystem::path folder = "peer-data";  // shared files + downloads
    TrackerAddress tracker;
    std::chrono::milliseconds announce_interval = kAnnounceInterval;
    std::size_t max_parallel_peers = 4;  // peers downloaded from at the same time
    std::function<void(const std::string&)> log;  // status messages (may be called from any thread)
    std::function<void(const ParallelEvent&)> on_progress;  // per-piece download progress
};

struct GetResult {
    FileInfo info;
    std::filesystem::path path;
    ParallelResult stats;  // includes which peer sent how many pieces
};

// [OOP] Composition: a Peer *has* a PieceServer (what we share), a
// TcpService (who we serve) and an announce thread (how others find us),
// and exposes one simple interface for the command prompt.
class Peer {
public:
    explicit Peer(PeerConfig config);
    ~Peer();
    Peer(const Peer&) = delete;
    Peer& operator=(const Peer&) = delete;

    // Share everything already in the folder, start serving, announce, and
    // start re-announcing every announce_interval.
    void start();
    // Stop announcing, tell the tracker we're leaving (LEAVE) so others
    // stop seeing us at once, and stop serving. Called by the destructor.
    // send_leave = false simulates a crash (tests).
    void stop(bool send_leave = true);

    std::uint16_t port() const { return service_.port(); }
    const std::string& peer_id() const { return peer_id_; }
    std::vector<FileInfo> local_files() const;

    // Create <name>.meta in our folder and start seeding `file`.
    FileInfo share(const std::filesystem::path& file);
    std::vector<FileListing> list() const;   // every file the tracker knows
    std::vector<PeerListing> peers() const;  // every live peer
    // Find `query` (file ID, unique ID prefix of 6+ hex chars, or exact
    // name), fetch its .meta from one holder, download the pieces from up to
    // max_parallel_peers holders at once, then start seeding it.
    GetResult get(const std::string& query);

    // Tell the tracker what we share right now. Returns false if the
    // tracker is unreachable (logged once, until it is reachable again).
    bool announce_now();

private:
    void announce_loop();
    void say(const std::string& msg) const;

    PeerConfig cfg_;
    std::string peer_id_;
    PieceServer files_;
    TcpService service_;
    bool started_ = false;

    std::thread announcer_;
    std::mutex announce_mu_;
    std::condition_variable announce_cv_;
    bool stopping_ = false;                 // guarded by announce_mu_
    std::atomic<bool> tracker_ok_{true};    // for "unreachable" log messages
};

FileInfo to_file_info(const Metainfo& m);

// Pick the file a "get" query refers to. Throws std::runtime_error if
// nothing matches or the query is ambiguous.
FileInfo resolve_query(const std::vector<FileListing>& listing, const std::string& query);

// 16 random hex characters.
std::string make_peer_id();

}  // namespace p2p
