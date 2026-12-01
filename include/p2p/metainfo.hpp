#pragma once
// Metainfo: the contents of a ".meta" file. Like a .torrent file, it tells
// a downloader everything it needs *before* contacting any peer: the file's
// name and size, how it is cut into pieces, and the hash of every piece so
// each one can be checked the moment it arrives.
//
// Text format (one field per line, fixed order):
//   p2p-meta 1
//   name hello.txt
//   size 19
//   piece_size 262144
//   piece_count 1
//   file_id <64 hex chars: SHA-256 of the whole file>
//   piece 0 <64 hex chars: SHA-256 of piece 0>
//   piece 1 ...

#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

#include "p2p/common.hpp"
#include "p2p/sha256.hpp"

namespace p2p {

// Upper limit for piece_size accepted from a .meta file. A piece travels
// as one frame, so it must stay well under kMaxFrameSize.
constexpr std::uint32_t kMaxPieceSize = 8 * 1024 * 1024;

// True if `name` is a plain file name: not empty, not ".", no "..", no '/',
// no control characters (NUL, newline, ...).
bool is_safe_filename(const std::string& name);

// Number of pieces needed for `size` bytes: ceil(size / piece_size).
// Throws std::invalid_argument if piece_size is 0.
std::uint64_t piece_count_for(std::uint64_t size, std::uint32_t piece_size);

// [DS] The metainfo record: fixed fields plus a vector of piece hashes
// indexed by piece number, so looking up piece i's hash is O(1).
struct Metainfo {
    std::string name;
    std::uint64_t size = 0;
    std::uint32_t piece_size = kPieceSize;
    std::vector<Sha256Digest> piece_hashes;  // one per piece, in order
    Sha256Digest file_id{};                  // SHA-256 of the whole file

    std::uint32_t piece_count() const { return static_cast<std::uint32_t>(piece_hashes.size()); }
    std::uint64_t piece_offset(std::uint32_t index) const {
        return static_cast<std::uint64_t>(index) * piece_size;
    }
    // Length of piece `index`: piece_size, except the last piece, which
    // holds whatever is left over. Throws std::out_of_range.
    std::uint32_t piece_length(std::uint32_t index) const;
};

// Read `file` once and build its metainfo. Throws on I/O errors or if the
// file's name is not a safe file name.
Metainfo create_metainfo(const std::filesystem::path& file,
                         std::uint32_t piece_size = kPieceSize);

std::string metainfo_to_text(const Metainfo& m);
// Parse and fully validate. Throws std::runtime_error("invalid .meta: ...").
Metainfo parse_metainfo(const std::string& text);

void save_metainfo(const Metainfo& m, const std::filesystem::path& path);
Metainfo load_metainfo(const std::filesystem::path& path);

}  // namespace p2p
