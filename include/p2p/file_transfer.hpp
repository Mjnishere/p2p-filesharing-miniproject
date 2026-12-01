#pragma once
// Whole-file transfer between two peers, on top of length-prefixed framing.
//
// [CN] Application-layer protocol (every line below is one frame):
//   client -> server : <filename>
//   server -> client : [status:1 byte][file size: 8 bytes big-endian]   (status OK)
//                      [status:1 byte][error text]                       (any error)
//   server -> client : <data block> ... (each 1..64 KiB, total = file size)
//   server -> client : <32-byte SHA-256 of the file, computed by the server>

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <string>

#include "p2p/sha256.hpp"
#include "p2p/socket.hpp"

namespace p2p {

// Files are streamed in blocks of this size, so memory use stays constant
// no matter how large the file is.
constexpr std::size_t kTransferBlockSize = 64 * 1024;

enum class TransferStatus : std::uint8_t {
    Ok = 0,
    NotFound = 1,
    BadName = 2,
    Error = 3,
};

// True if `name` is a plain file name: not empty, not "." , and contains no
// "..", no '/', and no NUL byte. Used on both sides of the connection.
bool is_safe_filename(const std::string& name);

// What the server did for one request (for logging).
struct ServeResult {
    std::string filename;
    TransferStatus status = TransferStatus::Error;
    std::uint64_t size = 0;
    std::string sha256_hex;  // only set when status == Ok
};

// Server side: wait for one filename request on `conn` and answer it from
// `shared_dir`. Returns false if the client closed the connection instead of
// sending a request. Throws on network errors.
bool serve_one_request(const Socket& conn, const std::filesystem::path& shared_dir,
                       ServeResult& result);

// What the client got back.
struct DownloadResult {
    std::filesystem::path saved_path;
    std::uint64_t size = 0;
    std::string local_sha256_hex;   // computed by us while receiving
    std::string remote_sha256_hex;  // sent by the server
    bool hashes_match = false;
};

// Client side: request `filename` and save it as downloads_dir/filename.
// Data is written to "<name>.part" first and renamed only if the hashes
// match; on mismatch or any error the partial file is deleted.
// Throws std::invalid_argument for an unsafe name (nothing is sent), and
// std::runtime_error if the server reports an error or the protocol breaks.
DownloadResult download_file(const Socket& conn, const std::string& filename,
                             const std::filesystem::path& downloads_dir);

// Hash a file on disk by streaming it in 64 KiB blocks.
Sha256Digest sha256_file(const std::filesystem::path& path);

}  // namespace p2p
