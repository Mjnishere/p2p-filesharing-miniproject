#pragma once
// The on-disk state of one download: <name>.part (the data, written piece
// by piece) and <name>.bitfield (which pieces are done). Shared by the
// sequential and the parallel downloader. Thread-safe: several worker
// threads may verify() and store() pieces at the same time.

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <mutex>
#include <vector>

#include "p2p/bitfield.hpp"
#include "p2p/file_io.hpp"
#include "p2p/metainfo.hpp"

namespace p2p {

// [OOP] One class owns everything about the on-disk download (the .part
// file, the bitfield, the commit rule), so both downloaders reuse it
// instead of each re-implementing resume.
class DownloadState {
public:
    // Called for each piece found on disk from an earlier run:
    // ok = true if its hash still matches, false if it must be re-fetched.
    using ResumeCallback = std::function<void(std::uint32_t index, bool ok)>;

    // Validates meta.name (must be a safe file name) BEFORE touching the
    // disk, then opens/creates the .part file and loads + re-verifies the
    // bitfield from an earlier run. Throws std::invalid_argument for a bad
    // .meta, std::runtime_error for I/O errors.
    DownloadState(const Metainfo& meta, const std::filesystem::path& dir,
                  const ResumeCallback& on_resume = {});

    const Metainfo& meta() const { return meta_; }
    std::uint32_t resumed() const { return resumed_; }  // pieces reused from disk
    bool has(std::uint32_t index) const;
    bool complete() const;
    std::vector<std::uint32_t> missing() const;  // in index order

    // True if `data` is exactly piece `index`: right length and SHA-256.
    bool verify(std::uint32_t index, const char* data, std::size_t len) const;
    // Write a verified piece at its offset, then record it in the bitfield.
    void store(std::uint32_t index, const char* data, std::size_t len);
    // All pieces present: check the whole-file hash, rename .part to the
    // final name, delete the bitfield. Returns the final path.
    std::filesystem::path finish();

private:
    void save_bitfield_locked();

    Metainfo meta_;
    std::filesystem::path final_path_, part_path_, state_path_;
    File part_;
    mutable std::mutex mu_;  // guards have_ and the bitfield file
    Bitfield have_;
    std::uint32_t resumed_ = 0;
};

}  // namespace p2p
