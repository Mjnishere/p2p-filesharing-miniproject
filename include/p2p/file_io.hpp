#pragma once
// Low-level file access with POSIX calls (works on Linux and macOS).

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <string>
#include <utility>

#include "p2p/sha256.hpp"

namespace p2p {

// [OOP] RAII wrapper for a regular file's descriptor, like Socket but for
// files. Move-only; the destructor closes the descriptor.
class File {
public:
    File() = default;
    ~File();
    File(const File&) = delete;
    File& operator=(const File&) = delete;
    File(File&& other) noexcept;
    File& operator=(File&& other) noexcept;

    static File open_read(const std::filesystem::path& path);
    // Open for reading and writing; create the file (mode 0644) if missing.
    static File open_read_write(const std::filesystem::path& path);

    bool valid() const { return fd_ >= 0; }
    std::uint64_t size() const;
    // Grow or shrink the file to exactly `new_size` bytes.
    void resize(std::uint64_t new_size) const;
    // Read/write exactly `len` bytes at `offset`. Throws on error or EOF.
    void read_at(void* buf, std::size_t len, std::uint64_t offset) const;
    void write_at(const void* buf, std::size_t len, std::uint64_t offset) const;
    void close();

private:
    File(int fd, std::string path) : fd_(fd), path_(std::move(path)) {}
    int fd_ = -1;
    std::string path_;  // remembered for error messages
};

// SHA-256 of a file, read in 64 KiB blocks (constant memory).
Sha256Digest sha256_file(const std::filesystem::path& path);

// Replace `path` with `data` so that readers see either the old or the new
// contents, never a mix: write "<path>.tmp", then rename() over `path`.
void write_file_atomic(const std::filesystem::path& path, const std::string& data);

// Read a whole (small) file into a string.
std::string read_whole_file(const std::filesystem::path& path);

}  // namespace p2p
