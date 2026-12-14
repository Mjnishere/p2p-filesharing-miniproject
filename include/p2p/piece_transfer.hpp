#pragma once
// Piece-by-piece file transfer, like BitTorrent.
//
// [CN] Protocol (each line is one length-prefixed frame):
//   PIECE    client -> server : [type=1][file_id: 32 bytes][piece index: 4 bytes BE]  (37 bytes)
//            server -> client : [status=0][piece bytes]
//   GET_META client -> server : [type=2][file_id: 32 bytes]                           (33 bytes)
//            server -> client : [status=0][.meta file text]
//   LIST_FILES client -> server : [type=3]                                            (1 byte)
//            server -> client : [status=0][count:u32] count x FileInfo
//   PEERS_REQ / HELLO (types 4 and 5): peer discovery over TCP, handled by
//            Discovery (see discovery.hpp), not by PieceServer.
//   CATALOG_DIGEST / CATALOG_UPDATE (types 6 and 7): file catalog gossip,
//            handled by CatalogService (see catalog.hpp).
//   Any error: [status!=0][error text]
// The client names files by their SHA-256 file_id, never by path, so a
// request cannot point anywhere outside the server's shared folder.

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "p2p/metainfo.hpp"
#include "p2p/sha256.hpp"
#include "p2p/socket.hpp"
#include "p2p/types.hpp"

namespace p2p {

enum class MessageType : std::uint8_t {
    PieceRequest = 1,
    GetMeta = 2,
    ListFiles = 3,
    PeersRequest = 4,
    Hello = 5,
    CatalogDigest = 6,
    CatalogUpdate = 7,
    Bye = 8,  // discovery: "I am leaving" (replaces the old UDP BYE)
};

enum class PieceStatus : std::uint8_t {
    Ok = 0,
    UnknownFile = 1,  // no shared file has that file_id
    BadIndex = 2,     // piece index >= piece count
    BadRequest = 3,   // malformed request frame
    Error = 4,        // server-side I/O failure
};

constexpr std::size_t kPieceRequestSize = 1 + 32 + 4;
constexpr std::size_t kMetaRequestSize = 1 + 32;

struct PieceRequest {
    Sha256Digest file_id{};
    std::uint32_t index = 0;
};

std::string encode_piece_request(const PieceRequest& req);
// Returns false if `frame` is not a well-formed piece request.
bool decode_piece_request(const std::string& frame, PieceRequest& out);

std::string encode_meta_request(const Sha256Digest& file_id);

// Client side of GET_META: ask the peer on `conn` for the .meta of
// `file_id`. The reply is parsed and validated, and its file_id must equal
// the one we asked for. Throws std::runtime_error otherwise.
Metainfo fetch_metainfo(const Socket& conn, const Sha256Digest& file_id);

// Client side of LIST_FILES: every file the peer on `conn` is sharing.
std::vector<FileInfo> fetch_file_list(const Socket& conn);

// ---------------- server ----------------

struct SharedFile {
    std::filesystem::path path;
    Metainfo meta;
};

// [OOP] Owns the index of shared files; answers piece and meta requests.
// Thread-safe: files can be added while other threads are serving.
class PieceServer {
public:
    PieceServer() = default;
    // Same as add_folder(shared_dir). Throws if the folder is missing.
    explicit PieceServer(const std::filesystem::path& shared_dir);

    // Hash and add every regular file in `dir` (not subfolders) with a safe
    // name, skipping our own .meta/.part/.bitfield/.tmp files.
    // Returns how many files were added.
    std::size_t add_folder(const std::filesystem::path& dir);
    // Hash `path` and start sharing it. Returns the (new or existing) entry.
    const SharedFile& add_file(const std::filesystem::path& path);
    // Share `path` with an already-known metainfo (e.g. a file we just
    // downloaded and verified), without hashing it again.
    const SharedFile& add_file(const std::filesystem::path& path, Metainfo meta);

    // All shared files, sorted by name.
    std::vector<const SharedFile*> files() const;
    // Entries are never removed, so returned pointers stay valid.
    const SharedFile* find(const Sha256Digest& file_id) const;

    // Build the response frame for one request frame (pure: no network).
    std::string handle_request(const std::string& request) const;

    // Answer requests on `conn` until the client disconnects.
    // Returns how many requests were answered.
    std::size_t serve_connection(const Socket& conn) const;

private:
    // [DS] Hash map keyed by the 32-byte file_id: O(1) average lookup for
    // every incoming request, however many files are shared.
    // [OS] Guarded by mu_: connection threads read it while the user's
    // "share"/"get" commands add to it. (unordered_map never moves its
    // elements, so pointers handed out by find() stay valid.)
    mutable std::mutex mu_;
    std::unordered_map<std::string, SharedFile> by_id_;
};

// ---------------- client ----------------

struct PieceEvent {
    enum class Kind {
        ResumeVerified,  // piece found on disk from an earlier run, hash OK
        ResumeCorrupt,   // bitfield said we had it, but its hash is wrong
        Downloaded,      // piece received, verified, written
        HashMismatch,    // piece received but hash/length wrong; will retry
    };
    Kind kind;
    std::uint32_t index;
    int attempt;  // 1-based attempt number (Downloaded / HashMismatch)
};

struct DownloadOptions {
    int max_attempts = 3;  // tries per piece before giving up
    std::function<void(const PieceEvent&)> on_event;
};

struct PieceDownloadResult {
    std::filesystem::path saved_path;
    std::uint32_t pieces_total = 0;
    std::uint32_t pieces_resumed = 0;     // already on disk, not re-downloaded
    std::uint32_t pieces_downloaded = 0;  // fetched in this run
    std::uint32_t hash_failures = 0;      // bad pieces received (then retried)
};

// Files used while a download is in progress (inside downloads_dir):
//   <name>.part      the data, written piece by piece with pwrite()
//   <name>.bitfield  [file_id: 32 bytes][bitfield bytes]: pieces we have
std::filesystem::path part_path_for(const std::filesystem::path& dir, const Metainfo& m);
std::filesystem::path bitfield_path_for(const std::filesystem::path& dir, const Metainfo& m);

// Download every missing piece of `meta` over `conn` into downloads_dir.
// Resumes from an earlier .part/.bitfield if present. Each piece's hash is
// checked as it arrives; a bad piece is requested again, up to
// max_attempts times. When all pieces are present the whole-file hash is
// checked and <name>.part is renamed to <name>.
//
// On any error the .part and .bitfield are KEPT so the next run resumes.
// Throws std::invalid_argument for an unsafe name, std::runtime_error for
// server errors, lost connections or a piece that keeps failing.
PieceDownloadResult download_pieces(const Socket& conn, const Metainfo& meta,
                                    const std::filesystem::path& downloads_dir,
                                    const DownloadOptions& options = DownloadOptions{});

}  // namespace p2p
