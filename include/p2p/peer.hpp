#pragma once
// A peer is server and client at once:
//   - a TcpService thread serves pieces, .meta files and file lists,
//   - peer discovery runs in the background, over TCP only: a sweep of the
//     local subnets by default, plus "connect ip:port" to a known peer (other
//     subnets, or the sweep switched off), or the optional tracker
//     (--tracker HOST:PORT),
//   - the file catalog is gossiped in the background (discovery mode only),
//     so every peer knows every file on the network (see catalog.hpp),
//   - the caller's thread runs commands (share / list / get / peers).

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "p2p/catalog.hpp"
#include "p2p/common.hpp"
#include "p2p/discovery.hpp"
#include "p2p/metainfo.hpp"
#include "p2p/parallel_download.hpp"
#include "p2p/piece_transfer.hpp"
#include "p2p/tcp_service.hpp"
#include "p2p/tracker.hpp"
#include "p2p/types.hpp"

namespace p2p {

struct PeerConfig {
    std::uint16_t port = kDefaultPort;           // TCP port; 0 = any free port
    std::filesystem::path folder = "peer-data";  // shared files + downloads
    // Set = legacy tracker mode. Empty (default) = TCP discovery.
    std::optional<TrackerAddress> tracker;
    DiscoveryConfig discovery;                    // used in discovery mode
    CatalogConfig catalog;                        // file catalog gossip (discovery mode)
    std::vector<std::string> connect;             // "ip:port" of peers to ask for their peer list at start
    std::chrono::milliseconds announce_interval = kAnnounceInterval;  // tracker mode
    std::size_t max_parallel_peers = 4;
    std::function<void(const std::string&)> log;  // status messages (may be called from any thread)
    std::function<void(const ParallelEvent&)> on_progress;  // per-piece download progress
};

struct GetResult {
    FileInfo info;
    std::filesystem::path path;
    ParallelResult stats;  // includes which peer sent how many pieces
};

// A file somewhere on the network, and the peers that have it.
struct NetworkFile {
    FileInfo info;
    std::vector<PeerAddress> holders;
};

// [OOP] Composition: a Peer *has* a PieceServer (what we share), a
// TcpService (who we serve), a discovery mechanism (how we find others) and
// a CatalogService (what the whole network shares),
// and exposes one simple interface for the command prompt. Which discovery
// mechanism is used is hidden from the commands.
class Peer {
public:
    explicit Peer(PeerConfig config);
    ~Peer();
    Peer(const Peer&) = delete;
    Peer& operator=(const Peer&) = delete;

    // Share everything already in the folder, start serving, start discovery.
    void start();
    // Say goodbye (BYE / LEAVE) so others drop us at once, and stop.
    // send_goodbye = false simulates a crash (tests).
    void stop(bool send_goodbye = true);

    bool uses_tracker() const { return cfg_.tracker.has_value(); }
    std::uint16_t port() const { return service_.port(); }
    const std::string& peer_id() const { return peer_id_; }
    std::vector<FileInfo> local_files() const;

    // Create <name>.meta in our folder and start seeding `file`.
    FileInfo share(const std::filesystem::path& file);
    // Every file on the network. Discovery mode: asks each discovered peer
    // with LIST_FILES and merges the answers. Tracker mode: asks the tracker.
    std::vector<FileListing> list();
    // Known peers. Discovery mode: the discovery table (file_count is 0).
    std::vector<PeerListing> peers() const;
    // Find `query` (file ID, unique ID prefix of 6+ hex chars, or exact
    // name), fetch its .meta from one holder, download the pieces from up to
    // max_parallel_peers holders at once, then start seeding it.
    GetResult get(const std::string& query);

    // Every file on the network according to the gossiped catalog: no
    // network round trip, includes files on peers we never talked to.
    // Throws in tracker mode.
    std::vector<CatalogFile> catalog() const;
    // Like get(), but finds the file and its holders in the catalog instead
    // of asking every peer, so it can download from peers we never talked to.
    GetResult fetch(const std::string& query);

    // Discovery mode: ask the peer at "ip:port" for its peer table and add
    // everyone (see Discovery::connect). Throws in tracker mode or on errors.
    ConnectResult connect(const std::string& address);
    // Hosts the TCP sweep probes (empty in tracker mode or with the sweep off).
    std::vector<std::string> sweep_targets() const;

    // Tracker mode: tell the tracker what we share now. Returns false if it
    // is unreachable. Discovery mode: nothing to do, returns true.
    bool announce_now();

private:
    std::vector<NetworkFile> gather_network_files();
    GetResult download_from(const FileInfo& wanted, std::vector<PeerAddress> holders);
    void announce_loop();
    void say(const std::string& msg) const;
    void serve(const Socket& conn);

    PeerConfig cfg_;
    std::string peer_id_;
    PieceServer files_;
    TcpService service_;
    std::unique_ptr<Discovery> discovery_;  // discovery mode only
    std::atomic<bool> discovery_ready_{false};  // server threads may use discovery_
    std::unique_ptr<CatalogService> catalog_;   // discovery mode only
    std::atomic<bool> catalog_ready_{false};    // server/discovery threads may use catalog_
    bool started_ = false;

    // tracker mode
    std::thread announcer_;
    std::mutex announce_mu_;
    std::condition_variable announce_cv_;
    bool stopping_ = false;               // guarded by announce_mu_
    std::atomic<bool> tracker_ok_{true};  // for "unreachable" log messages
};

FileInfo to_file_info(const Metainfo& m);

// Pick the file a "get" query refers to. Throws std::runtime_error if
// nothing matches or the query is ambiguous.
FileInfo resolve_query(const std::vector<FileListing>& listing, const std::string& query);

// Parse "host:port" (the port is required). Throws std::invalid_argument.
std::pair<std::string, std::uint16_t> parse_host_port(const std::string& text);

// 16 random hex characters.
std::string make_peer_id();

}  // namespace p2p
