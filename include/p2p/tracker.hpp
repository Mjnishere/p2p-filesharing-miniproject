#pragma once
// TEMPORARY: the tracker is a stop-gap for peer discovery. A later step
// replaces it with UDP multicast discovery, where peers find each other on
// the local network without any central server. See docs/PROTOCOL.md.
//
// A tracker is a central "phone book": peers tell it which files they have
// (announce), and other peers ask it who has a given file (lookup). The
// tracker never sees file contents, only file IDs and peer addresses.
//
// [CN] Tracker protocol: one request frame and one reply frame per message.
//   ANNOUNCE [10][peer_id:str][port:u16][count:u32] count x FileInfo
//            -> [0]
//   LIST     [11] -> [0][count:u32] count x (FileInfo, seeders:u32)
//   LOOKUP   [12][file_id:32] -> [0][count:u32] count x (peer_id:str, ip:str, port:u16)
//   PEERS    [13] -> [0][count:u32] count x (peer_id, ip, port, files:u32, seconds_since_seen:u32)
//   LEAVE    [14][peer_id:str] -> [0]      (peer is shutting down: forget it now)
//   FileInfo = [file_id:32][name:str][size:u64][piece_count:u32]
//   Errors: [status!=0][error text]
// The peer's IP is not sent by the peer: the tracker takes it from the TCP
// connection itself (a peer often can't know its own public address).

#include <chrono>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "p2p/sha256.hpp"
#include "p2p/socket.hpp"

namespace p2p {

constexpr std::uint16_t kDefaultTrackerPort = 6969;
constexpr std::chrono::seconds kAnnounceInterval{30};
constexpr std::chrono::seconds kPeerTimeout{90};

enum class TrackerMessage : std::uint8_t { Announce = 10, List = 11, Lookup = 12, Peers = 13, Leave = 14 };
enum class TrackerStatus : std::uint8_t { Ok = 0, BadRequest = 1 };

struct FileInfo {
    Sha256Digest file_id{};
    std::string name;
    std::uint64_t size = 0;
    std::uint32_t piece_count = 0;
};

struct PeerAddress {
    std::string peer_id;  // random ID the peer picks at startup
    std::string ip;
    std::uint16_t port = 0;
};

struct FileListing {
    FileInfo info;
    std::uint32_t seeders = 0;
};

struct PeerListing {
    PeerAddress addr;
    std::uint32_t file_count = 0;
    std::uint32_t seconds_since_seen = 0;
};

// The tracker's tables. Every method locks the mutex, so many connection
// threads can use one TrackerState at the same time. Times are passed in
// (default: now) so tests can simulate 90 seconds passing instantly.
class TrackerState {
public:
    using Clock = std::chrono::steady_clock;

    explicit TrackerState(std::chrono::seconds peer_timeout = kPeerTimeout);

    // Record that `peer` has exactly `files` (replacing what it said before).
    void announce(const PeerAddress& peer, const std::vector<FileInfo>& files,
                  Clock::time_point now = Clock::now());
    std::vector<FileListing> list_files(Clock::time_point now = Clock::now());
    std::vector<PeerAddress> lookup(const Sha256Digest& file_id, Clock::time_point now = Clock::now());
    std::vector<PeerListing> list_peers(Clock::time_point now = Clock::now());
    // Forget `peer_id` immediately. Only honoured when the request comes
    // from the IP the peer announced from, so nobody can remove other
    // people's peers. Returns true if the peer was removed.
    bool leave(const std::string& peer_id, const std::string& from_ip);

    // Decode one request frame, apply it, and encode the reply (no network).
    // `observed_ip` is the address the request came from.
    std::string handle_request(const std::string& request, const std::string& observed_ip);

private:
    struct PeerRecord {
        PeerAddress addr;
        Clock::time_point last_seen;
        std::vector<Sha256Digest> files;
    };
    struct FileRecord {
        FileInfo info;
        std::unordered_set<std::string> holders;  // peer_ids
    };

    void remove_peer_locked(const std::string& peer_id);
    void expire_locked(Clock::time_point now);

    const std::chrono::seconds timeout_;
    // [DS] Two hash maps give O(1) average lookups in both directions:
    //   peers_ : peer_id -> who/where it is, when last heard from, its files
    //   files_ : file_id -> file info + set of peer_ids that have it
    // [OS] One mutex guards both, so they can never disagree with each
    // other, even while many connection threads update them at once.
    std::mutex mu_;
    std::unordered_map<std::string, PeerRecord> peers_;
    std::unordered_map<std::string, FileRecord> files_;
};

// ---- client side: each call opens a connection, sends one request ----

struct TrackerAddress {
    std::string host = "127.0.0.1";
    std::uint16_t port = kDefaultTrackerPort;
};

// Parse "host:port" (or just "host", using the default port).
TrackerAddress parse_tracker_address(const std::string& text);

void tracker_announce(const TrackerAddress& tracker, const std::string& peer_id,
                      std::uint16_t port, const std::vector<FileInfo>& files);
std::vector<FileListing> tracker_list(const TrackerAddress& tracker);
std::vector<PeerAddress> tracker_lookup(const TrackerAddress& tracker, const Sha256Digest& file_id);
std::vector<PeerListing> tracker_peers(const TrackerAddress& tracker);
void tracker_leave(const TrackerAddress& tracker, const std::string& peer_id);

}  // namespace p2p
