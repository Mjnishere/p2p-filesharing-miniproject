#include "p2p/file_io.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fstream>
#include <iterator>
#include <stdexcept>
#include <vector>

namespace fs = std::filesystem;

namespace p2p {

namespace {

[[noreturn]] void fail(const std::string& what, const std::string& path) {
    throw std::runtime_error(what + " " + path + ": " + std::strerror(errno));
}

int open_retry(const fs::path& path, int flags, mode_t mode = 0) {
    int fd;
    do {
        fd = ::open(path.c_str(), flags | O_CLOEXEC, mode);
    } while (fd < 0 && errno == EINTR);
    if (fd < 0) fail("open", path.string());
    return fd;
}

constexpr std::size_t kIoBlock = 64 * 1024;

}  // namespace

File::~File() { close(); }

File::File(File&& other) noexcept
    : fd_(std::exchange(other.fd_, -1)), path_(std::move(other.path_)) {}

File& File::operator=(File&& other) noexcept {
    if (this != &other) {
        close();
        fd_ = std::exchange(other.fd_, -1);
        path_ = std::move(other.path_);
    }
    return *this;
}

void File::close() {
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
}

File File::open_read(const fs::path& path) {
    return File(open_retry(path, O_RDONLY), path.string());
}

File File::open_read_write(const fs::path& path) {
    return File(open_retry(path, O_RDWR | O_CREAT, 0644), path.string());
}

std::uint64_t File::size() const {
    struct stat st {};
    if (::fstat(fd_, &st) < 0) fail("fstat", path_);
    return static_cast<std::uint64_t>(st.st_size);
}

void File::resize(std::uint64_t new_size) const {
    // [OS] ftruncate() sets the file length. Growing it creates a "sparse"
    // file: the new range reads as zeros but takes no disk blocks until
    // written, so reserving space for a 4 GB download is instant.
    if (::ftruncate(fd_, static_cast<off_t>(new_size)) < 0) fail("ftruncate", path_);
}

// [OS] pread()/pwrite() read/write at an explicit offset without moving the
// descriptor's shared file position. Pieces can therefore arrive in any
// order and be written straight into place, and later several threads can
// use one descriptor safely.
void File::read_at(void* buf, std::size_t len, std::uint64_t offset) const {
    auto* p = static_cast<char*>(buf);
    std::size_t done = 0;
    while (done < len) {
        ssize_t n = ::pread(fd_, p + done, len - done, static_cast<off_t>(offset + done));
        if (n < 0) {
            if (errno == EINTR) continue;
            fail("pread", path_);
        }
        if (n == 0) throw std::runtime_error("pread " + path_ + ": unexpected end of file");
        done += static_cast<std::size_t>(n);
    }
}

void File::write_at(const void* buf, std::size_t len, std::uint64_t offset) const {
    const auto* p = static_cast<const char*>(buf);
    std::size_t done = 0;
    while (done < len) {
        ssize_t n = ::pwrite(fd_, p + done, len - done, static_cast<off_t>(offset + done));
        if (n < 0) {
            if (errno == EINTR) continue;
            fail("pwrite", path_);
        }
        done += static_cast<std::size_t>(n);
    }
}

Sha256Digest sha256_file(const fs::path& path) {
    File f = File::open_read(path);
    const std::uint64_t size = f.size();
    std::vector<char> block(kIoBlock);
    Sha256 hasher;
    for (std::uint64_t off = 0; off < size;) {
        const auto n = static_cast<std::size_t>(std::min<std::uint64_t>(block.size(), size - off));
        f.read_at(block.data(), n, off);
        hasher.update(block.data(), n);
        off += n;
    }
    return hasher.finish();
}

void write_file_atomic(const fs::path& path, const std::string& data) {
    fs::path tmp = path;
    tmp += ".tmp";
    {
        File f = File::open_read_write(tmp);
        f.resize(0);
        f.write_at(data.data(), data.size(), 0);
    }
    // [OS] rename() replaces the target atomically within one filesystem.
    fs::rename(tmp, path);
}

std::string read_whole_file(const fs::path& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) throw std::runtime_error("cannot open " + path.string());
    return std::string(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
}

}  // namespace p2p
