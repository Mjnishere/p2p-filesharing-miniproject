#pragma once
// Download one file from several peers at the same time.
//
// One worker thread per peer (up to max_peers at once). All workers share
// one queue of missing pieces. Each worker repeatedly takes the next piece,
// asks its peer for it, checks its SHA-256 and pwrite()s it into place.
// If the peer fails or sends a bad piece, the piece goes back into the
// queue for another worker, the peer is marked bad, and that worker moves
// on to a spare peer (if any). The download finishes as long as at least
// one good peer remains.

#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <string>
#include <vector>

#include "p2p/metainfo.hpp"

namespace p2p {

struct PeerEndpoint {
    std::string ip;
    std::uint16_t port = 0;
    std::string label() const { return ip + ":" + std::to_string(port); }
};

struct ParallelEvent {
    enum class Kind {
        ResumeVerified,  // piece found on disk from an earlier run, hash OK
        ResumeCorrupt,   // on disk but damaged: will be downloaded again
        PeerStarted,     // a worker started using `peer`
        PieceDone,       // `peer` delivered piece `index`, verified and written
        BadPiece,        // `peer` sent piece `index` with the wrong hash/length
        PeerFailed,      // `peer` dropped out (`detail` says why)
    };
    Kind kind;
    std::uint32_t index = 0;
    std::string peer;
    std::string detail;
    std::uint32_t done = 0;   // pieces on disk now (including resumed ones)
    std::uint32_t total = 0;
    double bytes_per_second = 0;  // average download speed so far
};

struct ParallelOptions {
    std::size_t max_peers = 4;  // peers used at the same time
    int timeout_seconds = 15;   // per send/recv
    // Called from worker threads, one call at a time (never concurrently).
    std::function<void(const ParallelEvent&)> on_event;
};

struct ParallelResult {
    std::filesystem::path saved_path;
    std::uint32_t pieces_total = 0;
    std::uint32_t pieces_resumed = 0;
    std::uint32_t pieces_downloaded = 0;
    std::uint32_t bad_pieces = 0;
    std::uint64_t bytes_downloaded = 0;
    double seconds = 0;
    std::map<std::string, std::uint32_t> pieces_per_peer;  // label -> pieces delivered
    std::vector<std::string> failed_peers;                  // labels, in order of failure
};

// `sources` are tried in the given order: the first max_peers start right
// away, the rest are spares that replace peers which fail. Resumes from an
// earlier .part/.bitfield. On failure (every peer failed) throws
// std::runtime_error and keeps the progress on disk for the next attempt.
ParallelResult download_parallel(const Metainfo& meta, const std::vector<PeerEndpoint>& sources,
                                 const std::filesystem::path& downloads_dir,
                                 const ParallelOptions& options = ParallelOptions{});

}  // namespace p2p
