#include "p2p/file_transfer.hpp"

#include <algorithm>
#include <array>
#include <fstream>
#include <stdexcept>
#include <system_error>
#include <vector>

#include "p2p/framing.hpp"

namespace fs = std::filesystem;

namespace p2p {

namespace {

void send_error(const Socket& conn, TransferStatus st, const std::string& text) {
    std::string frame(1, static_cast<char>(st));
    frame += text;
    send_message(conn, frame);
}

// [CN] Encode/decode a 64-bit size in big-endian (network) byte order by
// hand; there is no standard htonll().
void put_u64_be(std::uint8_t* out, std::uint64_t v) {
    for (int i = 0; i < 8; ++i) out[i] = static_cast<std::uint8_t>(v >> (56 - 8 * i));
}
std::uint64_t get_u64_be(const std::uint8_t* in) {
    std::uint64_t v = 0;
    for (int i = 0; i < 8; ++i) v = (v << 8) | in[i];
    return v;
}

}  // namespace

bool is_safe_filename(const std::string& name) {
    // [OS] Path-traversal defence: a request like "../../etc/passwd" must
    // never escape the shared/ folder. Allowing only bare file names (no
    // directory separators, no "..") makes escaping impossible.
    if (name.empty() || name == ".") return false;
    if (name.find("..") != std::string::npos) return false;
    if (name.find('/') != std::string::npos) return false;
    if (name.find('\0') != std::string::npos) return false;  // C APIs stop at NUL
    return true;
}

bool serve_one_request(const Socket& conn, const fs::path& shared_dir, ServeResult& result) {
    result = ServeResult{};
    std::string name;
    if (!recv_message(conn, name)) return false;  // client hung up
    result.filename = name;

    if (!is_safe_filename(name)) {
        result.status = TransferStatus::BadName;
        send_error(conn, result.status, "invalid filename");
        return true;
    }

    const fs::path path = shared_dir / name;
    std::error_code ec;
    if (!fs::is_regular_file(path, ec)) {  // also rejects directories
        result.status = TransferStatus::NotFound;
        send_error(conn, result.status, "file not found");
        return true;
    }
    const std::uint64_t size = fs::file_size(path, ec);
    std::ifstream in(path, std::ios::binary);
    if (ec || !in) {
        result.status = TransferStatus::Error;
        send_error(conn, result.status, "cannot open file");
        return true;
    }

    // Header: OK + 8-byte size.
    std::uint8_t header[9];
    header[0] = static_cast<std::uint8_t>(TransferStatus::Ok);
    put_u64_be(header + 1, size);
    send_message(conn, header, sizeof(header));

    // [OS] Streaming: one reusable 64 KiB buffer, refilled from disk and
    // sent, again and again. Memory use is O(block size), not O(file size),
    // so a 10 GB file needs the same RAM as a 10 KB one.
    std::vector<char> block(kTransferBlockSize);
    Sha256 hasher;
    std::uint64_t remaining = size;
    while (remaining > 0) {
        const std::size_t want =
            static_cast<std::size_t>(std::min<std::uint64_t>(remaining, block.size()));
        in.read(block.data(), static_cast<std::streamsize>(want));
        const auto got = static_cast<std::size_t>(in.gcount());
        if (got != want)  // file shrank after we announced its size
            throw std::runtime_error("file changed while sending: " + name);
        hasher.update(block.data(), got);
        send_message(conn, block.data(), got);
        remaining -= got;
    }

    // Trailer: the server's own SHA-256, so the client can verify.
    const Sha256Digest digest = hasher.finish();
    send_message(conn, digest.data(), digest.size());

    result.status = TransferStatus::Ok;
    result.size = size;
    result.sha256_hex = Sha256::to_hex(digest);
    return true;
}

DownloadResult download_file(const Socket& conn, const std::string& filename,
                             const fs::path& downloads_dir) {
    // Validate locally too: we are about to create downloads_dir/filename,
    // so a bad name could make *us* write outside downloads/.
    if (!is_safe_filename(filename))
        throw std::invalid_argument("invalid filename: \"" + filename + "\"");

    send_message(conn, filename);

    std::string frame;
    if (!recv_message(conn, frame) || frame.empty())
        throw std::runtime_error("server closed the connection without replying");
    const auto status = static_cast<TransferStatus>(static_cast<std::uint8_t>(frame[0]));
    if (status != TransferStatus::Ok)
        throw std::runtime_error("server refused \"" + filename + "\": " + frame.substr(1));
    if (frame.size() != 9) throw std::runtime_error("protocol error: bad header");
    const std::uint64_t size = get_u64_be(reinterpret_cast<const std::uint8_t*>(frame.data() + 1));

    fs::create_directories(downloads_dir);
    const fs::path final_path = downloads_dir / filename;
    const fs::path part_path = downloads_dir / (filename + ".part");

    try {
        std::ofstream out(part_path, std::ios::binary | std::ios::trunc);
        if (!out) throw std::runtime_error("cannot create " + part_path.string());

        Sha256 hasher;
        std::uint64_t remaining = size;
        while (remaining > 0) {
            // `frame` keeps its capacity between iterations, so after the
            // first block no new memory is allocated.
            if (!recv_message(conn, frame))
                throw std::runtime_error("connection closed during transfer");
            if (frame.empty() || frame.size() > kTransferBlockSize || frame.size() > remaining)
                throw std::runtime_error("protocol error: bad data block size");
            hasher.update(frame.data(), frame.size());
            out.write(frame.data(), static_cast<std::streamsize>(frame.size()));
            if (!out) throw std::runtime_error("write failed: " + part_path.string());
            remaining -= frame.size();
        }
        out.close();
        if (!out) throw std::runtime_error("write failed: " + part_path.string());

        if (!recv_message(conn, frame) || frame.size() != 32)
            throw std::runtime_error("protocol error: missing SHA-256 trailer");
        Sha256Digest remote{};
        std::copy(frame.begin(), frame.end(), remote.begin());
        const Sha256Digest local = hasher.finish();

        DownloadResult r;
        r.size = size;
        r.local_sha256_hex = Sha256::to_hex(local);
        r.remote_sha256_hex = Sha256::to_hex(remote);
        r.hashes_match = (local == remote);
        if (r.hashes_match) {
            // [OS] rename() is atomic within one filesystem: other programs
            // see either no file or the complete file, never half of it.
            fs::rename(part_path, final_path);
            r.saved_path = final_path;
        } else {
            fs::remove(part_path);
        }
        return r;
    } catch (...) {
        std::error_code ignore;
        fs::remove(part_path, ignore);  // never leave a half-written file behind
        throw;
    }
}

Sha256Digest sha256_file(const fs::path& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) throw std::runtime_error("cannot open " + path.string());
    std::vector<char> block(kTransferBlockSize);
    Sha256 hasher;
    while (in) {
        in.read(block.data(), static_cast<std::streamsize>(block.size()));
        hasher.update(block.data(), static_cast<std::size_t>(in.gcount()));
    }
    return hasher.finish();
}

}  // namespace p2p
