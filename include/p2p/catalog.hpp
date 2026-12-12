#pragma once
// [E3] Shared file catalog, spread by gossip. No server, no database.
//
// Every peer keeps a catalog of "holder H has file F" facts for the WHOLE
// network, not only for the peers it talks to. One fact = one entry:
//   file:    file_id (SHA-256), name, size, piece count
//   holder:  peer_id, ip, tcp_port
//   version: set by the holder only (a counter that starts at the holder's
//            clock in ms, +1 per new file); a higher version always wins
//   age:     how long ago the holder itself last vouched for the entry
//
// Every `interval` (2 s), each peer picks `fanout` (3) random known peers
// and swaps catalog summaries with each of them (push-pull anti-entropy):
//
//   us -> them : CATALOG_DIGEST  "here is (file_id, holder, version, age) of all I know"
//   them -> us : reply           "here are full entries you lack or have older,
//                                 and here are the keys I want from you"
//   us -> them : CATALOG_UPDATE  "the full entries you asked for"
//   them -> us : reply [0]
//
// [DS] So a file on A reaches E even if E never talked to A: A tells B, B tells
// D, D tells E, each in a later round. With fanout 3, news reaches all N
// peers in about log(N) rounds.
//
// [DS] Ages, not "alive" flags (same idea as discovery's PEERS_REQ): only the
// holder can make its entries young again. If the holder dies, its entries'
// age grows on every peer and they expire (`timeout`, 30 s) everywhere.
// When discovery says a peer LEFT (BYE or timeout), its entries are dropped
// at once and a tombstone stops slightly older gossip from re-adding them.
//
// [CN] Wire format (one frame each, big-endian, strings = u16 length + bytes):
//   CATALOG_DIGEST [6][sender_id:str][sender_port:u16][count:u32] count x DigestItem
//     reply        [0][count:u32] count x Record  [wants:u32] wants x Key
//   CATALOG_UPDATE [7][sender_id:str][sender_port:u16][count:u32] count x Record
//     reply        [0]
//   DigestItem = [file_id:32][holder_id:str][version:u64][age_ms:u32]
//   Key        = [file_id:32][holder_id:str]
//   Record     = [file_id:32][name:str][size:u64][piece_count:u32]
//                [holder_id:str][ip:str][port:u16][version:u64][age_ms:u32]
//   Errors: [status!=0][text]. Anything malformed or too big is rejected whole.
//
// Subject tags in the Step 9 files: [CN] networks, [OS] operating systems,
// [DAA] algorithms, [DBMS] databases, [DS] distributed systems, [OOP] C++/OOP.

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "p2p/sha256.hpp"
#include "p2p/types.hpp"

namespace p2p {

using CatalogClock = std::chrono::steady_clock;

// [CN] Hard limits on what the network may send us. A full message of the
// maximum size is about 1.6 MB, far below the 16 MiB frame limit.
constexpr std::uint32_t kMaxCatalogEntries = 4096;          // per message AND per catalog
constexpr std::size_t kMaxCatalogMessage = 2 * 1024 * 1024; // bytes per catalog frame

struct CatalogConfig {
    std::chrono::milliseconds interval{2000};  // one gossip round every 2 s
    std::size_t fanout = 3;                    // peers contacted per round
    std::chrono::milliseconds timeout{30000};  // entry dies if its holder is silent this long
};

// One "holder has file" fact as it travels on the wire.
struct CatalogRecord {
    FileInfo info;
    std::string holder_id;
    std::string ip;
    std::uint16_t port = 0;
    std::uint64_t version = 0;
    std::uint32_t age_ms = 0;
};

struct CatalogKey {
    Sha256Digest file_id{};
    std::string holder_id;
};

// Summary of one entry: enough to compare, without the file details.
struct DigestItem {
    Sha256Digest file_id{};
    std::string holder_id;
    std::uint64_t version = 0;
    std::uint32_t age_ms = 0;
};

// A decoded CATALOG_DIGEST or CATALOG_UPDATE request.
struct CatalogRequest {
    std::uint8_t type = 0;  // MessageType::CatalogDigest or CatalogUpdate
    std::string sender_id;
    std::uint16_t sender_port = 0;
    std::vector<DigestItem> digest;      // CATALOG_DIGEST
    std::vector<CatalogRecord> records;  // CATALOG_UPDATE
};

std::string encode_catalog_digest(const std::string& sender_id, std::uint16_t sender_port,
                                  const std::vector<DigestItem>& items);
std::string encode_catalog_update(const std::string& sender_id, std::uint16_t sender_port,
                                  const std::vector<CatalogRecord>& records);
// Strict: throws std::runtime_error for anything malformed (bad id, IP,
// port 0, unsafe name, impossible size/piece count, version 0, too many
// entries, too big, truncated, extra bytes).
CatalogRequest decode_catalog_request(const std::string& frame);

std::string encode_digest_reply(const std::vector<CatalogRecord>& records, const std::vector<CatalogKey>& wants);
void decode_digest_reply(const std::string& reply, std::vector<CatalogRecord>& records,
                         std::vector<CatalogKey>& wants);

// Something that changed in the catalog (for the [E3] log lines).
struct CatalogEvent {
    enum class Kind {
        Learned,  // a new (file, holder) entry; `via` = whose message carried it
        Removed,  // dropped because discovery says the holder left
        Expired,  // the holder stopped vouching for it (no fresh news for `timeout`)
    };
    Kind kind;
    FileInfo info;
    PeerAddress holder;
    std::string via;
};

// A file and everyone who has it, as the catalog sees it.
struct CatalogHolder {
    PeerAddress addr;  // ip/port empty for ourselves
    std::uint64_t version = 0;
    std::uint32_t age_ms = 0;
    bool self = false;
};
struct CatalogFile {
    FileInfo info;
    std::vector<CatalogHolder> holders;  // ourselves first, if we have it
};

// The catalog data itself. Thread-safe; times are passed in so tests can
// fast-forward a fake clock.
//
// [DBMS] It works like a replicated table with "last writer wins": the row
// key is (file_id, holder), each row has a version, replicas exchange rows
// and keep the higher version. Tombstones are delete markers that stop an
// old copy of a deleted row from coming back during sync.
class Catalog {
public:
    Catalog(std::string self_id, std::chrono::milliseconds timeout);

    // Our own shared files. A file not seen before gets the next version.
    void set_local(const std::vector<FileInfo>& files);

    // Summary of everything we know, our own files included (age 0).
    std::vector<DigestItem> digest(CatalogClock::time_point now) const;

    // Compare a peer's digest with ours. Fills `send` with entries it lacks
    // or has older (never entries about itself: it knows best), and `want`
    // with keys it has newer or we lack. Entries both have at the SAME
    // version get their age refreshed if the peer heard from the holder
    // more recently.
    void compare(const std::vector<DigestItem>& theirs, const std::string& their_id,
                 CatalogClock::time_point now, std::vector<CatalogRecord>& send,
                 std::vector<CatalogKey>& want);

    // Full records for the requested keys (unknown keys are skipped).
    // Our own records have an empty ip and port 0: the sender fills them in.
    std::vector<CatalogRecord> records(const std::vector<CatalogKey>& keys, CatalogClock::time_point now) const;

    // Apply entries received from peer `via`. Newer version wins; equal
    // version only refreshes the age; too old or tombstoned is ignored.
    std::vector<CatalogEvent> merge(const std::vector<CatalogRecord>& records, const std::string& via,
                                    CatalogClock::time_point now);

    // Discovery says `holder` left: drop its entries and leave a tombstone.
    std::vector<CatalogEvent> remove_holder(const std::string& holder, CatalogClock::time_point now);

    // Drop entries whose holder has not vouched for them within the timeout.
    std::vector<CatalogEvent> expire(CatalogClock::time_point now);

    // Every file on the network, sorted by name.
    std::vector<CatalogFile> files(CatalogClock::time_point now) const;
    std::size_t size() const;  // remote entries + our own
    std::uint64_t rejected() const { return rejected_; }

private:
    struct Entry {
        FileInfo info;
        std::string holder_id;
        std::string ip;
        std::uint16_t port = 0;
        std::uint64_t version = 0;
        CatalogClock::time_point confirmed;  // when the holder last vouched for it (now - age)
    };
    struct Local {
        FileInfo info;
        std::uint64_t version = 0;
    };

    static std::string key(const Sha256Digest& file_id, const std::string& holder);
    static std::uint32_t age_ms(CatalogClock::time_point now, CatalogClock::time_point then);
    bool blocked(const std::string& holder, CatalogClock::time_point seen) const;  // caller holds mu_

    const std::string self_id_;
    const std::chrono::milliseconds timeout_;
    mutable std::mutex mu_;  // [OS] gossip thread, server threads and commands all use the catalog
    // [DAA] Hash map (file_id + holder) -> entry: O(1) average lookup when
    // comparing a digest of n entries, so one comparison is O(n), not O(n^2).
    std::unordered_map<std::string, Entry> entries_;
    std::unordered_map<std::string, Local> local_;  // raw file_id -> our own file
    // [DS] Tombstones: holder -> when it left. Entries for it that are not
    // newer than that are refused, so a stale copy can't bring it back.
    std::unordered_map<std::string, CatalogClock::time_point> removed_;
    std::uint64_t next_version_;
    std::atomic<std::uint64_t> rejected_{0};
};

// The running gossip service: a thread that syncs with `fanout` random
// known peers every `interval`, plus the server side (handle_tcp).
// [OOP] Dependency injection: it doesn't know about Discovery or
// PieceServer, only about the three functions it is given, so it can be
// tested on its own and reused with any peer-finding mechanism.
class CatalogService {
public:
    using PeersFn = std::function<std::vector<PeerAddress>()>;  // who we may gossip with
    using FilesFn = std::function<std::vector<FileInfo>()>;     // what we share ourselves
    using EventHandler = std::function<void(const CatalogEvent&)>;

    CatalogService(CatalogConfig cfg, std::string self_id, std::uint16_t tcp_port, PeersFn peers, FilesFn files,
                   EventHandler on_event);
    ~CatalogService();
    CatalogService(const CatalogService&) = delete;
    CatalogService& operator=(const CatalogService&) = delete;

    void start();
    void stop();  // waits for the gossip thread; safe to call twice

    // Answer a CATALOG_DIGEST or CATALOG_UPDATE that arrived on our TCP
    // server. Returns nothing if `request` is not a catalog message.
    std::optional<std::string> handle_tcp(const std::string& request, const std::string& from_ip,
                                          const std::string& local_ip);

    // One push-pull exchange with `peer`. Throws on network/protocol errors.
    void sync_with(const PeerAddress& peer);  // [CN] 3 frames on one TCP connection

    // Discovery says this peer left.
    void forget_holder(const std::string& peer_id);
    // Re-read our own shared files (after share / get).
    void refresh_local();

    std::vector<CatalogFile> files() const;
    std::size_t size() const { return catalog_.size(); }

private:
    void loop();
    void emit(const std::vector<CatalogEvent>& events);
    // Fill in addresses on records we send: our own get the address the
    // other side reached us at; a holder we know as 127.x is on our machine,
    // so a remote receiver gets our address instead.
    void fix_outgoing(std::vector<CatalogRecord>& recs, const std::string& local_ip, const std::string& peer_ip) const;
    // Entries about the sender itself: trust the connection's IP, not the message.
    static void fix_incoming(std::vector<CatalogRecord>& recs, const std::string& sender_id, const std::string& sender_ip,
                             std::uint16_t sender_port);

    CatalogConfig cfg_;
    std::string self_id_;
    std::uint16_t tcp_port_;
    PeersFn peers_;
    FilesFn files_;
    EventHandler on_event_;
    Catalog catalog_;

    std::thread thread_;
    std::mutex mu_;
    std::condition_variable cv_;  // wakes the gossip thread on stop()
    bool running_ = false;        // guarded by mu_
};

}  // namespace p2p
