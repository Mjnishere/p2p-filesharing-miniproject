#pragma once
// Small value types shared by discovery, the tracker and the peer.

#include <cstdint>
#include <string>

#include "p2p/sha256.hpp"

namespace p2p {

class ByteWriter;
class ByteReader;

struct FileInfo {
    Sha256Digest file_id{};
    std::string name;
    std::uint64_t size = 0;
    std::uint32_t piece_count = 0;
};

struct PeerAddress {
    std::string peer_id;  // random ID the peer picks at startup
    std::string ip;
    std::uint16_t port = 0;  // the peer's TCP port (pieces, .meta, file list)
};

struct FileListing {
    FileInfo info;
    std::uint32_t seeders = 0;
};

struct PeerListing {
    PeerAddress addr;
    std::uint32_t file_count = 0;
    std::uint32_t seconds_since_seen = 0;
    std::string found_via;  // discovery mode: "multicast", "broadcast" or "connect" (not sent on the wire)
};

// FileInfo on the wire: [file_id:32][name:str][size:u64][piece_count:u32]
void write_file_info(ByteWriter& w, const FileInfo& f);
FileInfo read_file_info(ByteReader& r);

}  // namespace p2p
