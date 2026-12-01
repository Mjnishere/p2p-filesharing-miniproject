#include "p2p/piece_transfer.hpp"

#include <algorithm>
#include <stdexcept>
#include <system_error>
#include <utility>

#include "p2p/bitfield.hpp"
#include "p2p/file_io.hpp"
#include "p2p/framing.hpp"

namespace fs = std::filesystem;

namespace p2p {

namespace {

std::string id_key(const Sha256Digest& id) {
    return std::string(reinterpret_cast<const char*>(id.data()), id.size());
}

Sha256Digest hash_bytes(const char* data, std::size_t len) {
    Sha256 h;
    h.update(data, len);
    return h.finish();
}

std::string error_response(PieceStatus status, const std::string& text) {
    return std::string(1, static_cast<char>(status)) + text;
}

}  // namespace

// ---------------- protocol encoding ----------------

std::string encode_piece_request(const PieceRequest& req) {
    std::string frame(kPieceRequestSize, '\0');
    frame[0] = static_cast<char>(MessageType::PieceRequest);
    std::copy(req.file_id.begin(), req.file_id.end(), frame.begin() + 1);
    // [CN] 32-bit piece index in big-endian (network) byte order.
    for (int i = 0; i < 4; ++i) frame[33 + i] = static_cast<char>(req.index >> (24 - 8 * i));
    return frame;
}

std::string encode_meta_request(const Sha256Digest& file_id) {
    std::string frame(1, static_cast<char>(MessageType::GetMeta));
    frame += id_key(file_id);
    return frame;
}

Metainfo fetch_metainfo(const Socket& conn, const Sha256Digest& file_id) {
    send_message(conn, encode_meta_request(file_id));
    std::string reply;
    if (!recv_message(conn, reply) || reply.empty())
        throw std::runtime_error("peer closed the connection without sending the .meta");
    if (static_cast<std::uint8_t>(reply[0]) != static_cast<std::uint8_t>(PieceStatus::Ok))
        throw std::runtime_error("peer has no .meta for this file: " + reply.substr(1));
    Metainfo meta = parse_metainfo(reply.substr(1));
    // The .meta comes from an untrusted peer. Its file_id must be the one we
    // asked for; the final whole-file hash check then guarantees the content.
    if (meta.file_id != file_id) throw std::runtime_error("peer sent the .meta of a different file");
    return meta;
}

bool decode_piece_request(const std::string& frame, PieceRequest& out) {
    if (frame.size() != kPieceRequestSize) return false;
    if (static_cast<std::uint8_t>(frame[0]) != static_cast<std::uint8_t>(MessageType::PieceRequest))
        return false;
    std::copy(frame.begin() + 1, frame.begin() + 33, out.file_id.begin());
    out.index = 0;
    for (int i = 0; i < 4; ++i) out.index = (out.index << 8) | static_cast<std::uint8_t>(frame[33 + i]);
    return true;
}

// ---------------- server ----------------

PieceServer::PieceServer(const fs::path& shared_dir) { add_folder(shared_dir); }

std::size_t PieceServer::add_folder(const fs::path& dir) {
    if (!fs::is_directory(dir)) throw std::runtime_error("shared folder does not exist: " + dir.string());
    std::size_t added = 0;
    for (const auto& entry : fs::directory_iterator(dir)) {
        if (!entry.is_regular_file()) continue;
        if (!is_safe_filename(entry.path().filename().string())) continue;
        const auto ext = entry.path().extension();
        if (ext == ".meta" || ext == ".part" || ext == ".bitfield" || ext == ".tmp") continue;
        add_file(entry.path());
        ++added;
    }
    return added;
}

const SharedFile& PieceServer::add_file(const fs::path& path) {
    return add_file(path, create_metainfo(path));  // hash outside the lock
}

const SharedFile& PieceServer::add_file(const fs::path& path, Metainfo meta) {
    std::string key = id_key(meta.file_id);
    std::lock_guard<std::mutex> lock(mu_);
    auto it = by_id_.emplace(std::move(key), SharedFile{path, std::move(meta)}).first;
    return it->second;  // if already shared, the existing entry is kept
}

std::vector<const SharedFile*> PieceServer::files() const {
    std::vector<const SharedFile*> out;
    {
        std::lock_guard<std::mutex> lock(mu_);
        for (const auto& kv : by_id_) out.push_back(&kv.second);
    }
    std::sort(out.begin(), out.end(),
              [](const SharedFile* a, const SharedFile* b) { return a->meta.name < b->meta.name; });
    return out;
}

const SharedFile* PieceServer::find(const Sha256Digest& file_id) const {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = by_id_.find(id_key(file_id));
    return it == by_id_.end() ? nullptr : &it->second;
}

std::string PieceServer::handle_request(const std::string& request) const {
    if (request.size() == kMetaRequestSize &&
        static_cast<std::uint8_t>(request[0]) == static_cast<std::uint8_t>(MessageType::GetMeta)) {
        Sha256Digest id{};
        std::copy(request.begin() + 1, request.end(), id.begin());
        const SharedFile* file = find(id);
        if (file == nullptr) return error_response(PieceStatus::UnknownFile, "unknown file id");
        return std::string(1, static_cast<char>(PieceStatus::Ok)) + metainfo_to_text(file->meta);
    }

    PieceRequest req;
    if (!decode_piece_request(request, req))
        return error_response(PieceStatus::BadRequest, "malformed request");
    const SharedFile* file = find(req.file_id);
    if (file == nullptr) return error_response(PieceStatus::UnknownFile, "unknown file id");
    const Metainfo& m = file->meta;
    if (req.index >= m.piece_count())
        return error_response(PieceStatus::BadIndex, "piece index out of range");

    const std::uint32_t len = m.piece_length(req.index);
    std::string response(1 + static_cast<std::size_t>(len), '\0');
    response[0] = static_cast<char>(PieceStatus::Ok);
    try {
        File f = File::open_read(file->path);
        f.read_at(&response[1], len, m.piece_offset(req.index));  // [OS] pread at offset
    } catch (const std::exception&) {
        return error_response(PieceStatus::Error, "cannot read piece");
    }
    return response;
}

std::size_t PieceServer::serve_connection(const Socket& conn) const {
    std::string request;
    std::size_t answered = 0;
    while (recv_message(conn, request)) {
        send_message(conn, handle_request(request));
        ++answered;
    }
    return answered;
}

// ---------------- client ----------------

fs::path part_path_for(const fs::path& dir, const Metainfo& m) { return dir / (m.name + ".part"); }
fs::path bitfield_path_for(const fs::path& dir, const Metainfo& m) { return dir / (m.name + ".bitfield"); }

namespace {

void save_bitfield(const fs::path& path, const Metainfo& meta, const Bitfield& have) {
    // [DBMS] This is our "commit record". The piece data is written FIRST,
    // and only then is the bitfield updated, atomically (temp file +
    // rename). If we are killed in between, the bitfield simply doesn't
    // list the piece yet and it is downloaded again: the same
    // write-data-then-commit ordering databases use to survive crashes.
    write_file_atomic(path, id_key(meta.file_id) + have.bytes());
}

// Work out which pieces we already have from an earlier run.
Bitfield load_resume_state(const Metainfo& meta, const File& part, const fs::path& state_path,
                           const std::function<void(PieceEvent::Kind, std::uint32_t, int)>& emit) {
    const std::uint32_t n = meta.piece_count();
    Bitfield have(n);
    bool resumed = false;
    std::error_code ec;
    if (fs::exists(state_path, ec)) {
        try {
            const std::string saved = read_whole_file(state_path);
            const std::string id = id_key(meta.file_id);
            // Only trust state that belongs to this exact file (same file_id).
            if (saved.size() == id.size() + (n + 7) / 8 && saved.compare(0, id.size(), id) == 0) {
                have = Bitfield::from_bytes(n, saved.substr(id.size()));
                resumed = true;
            }
        } catch (const std::exception&) {
            // Unreadable or corrupt state: start from scratch.
        }
    }
    if (!resumed) part.resize(0);  // discard data from some other download
    part.resize(meta.size);        // [OS] sparse file of the final size

    // [DBMS] Recovery: never trust the saved state blindly. Re-verify every
    // piece it claims (a power cut can lose data the bitfield says was
    // written); anything that fails is simply downloaded again.
    std::string buf;
    for (std::uint32_t i = 0; i < n; ++i) {
        if (!have.test(i)) continue;
        const std::uint32_t len = meta.piece_length(i);
        buf.resize(len);
        part.read_at(&buf[0], len, meta.piece_offset(i));
        if (hash_bytes(buf.data(), len) == meta.piece_hashes[i]) {
            emit(PieceEvent::Kind::ResumeVerified, i, 0);
        } else {
            have.reset(i);
            emit(PieceEvent::Kind::ResumeCorrupt, i, 0);
        }
    }
    return have;
}

}  // namespace

PieceDownloadResult download_pieces(const Socket& conn, const Metainfo& meta,
                                    const fs::path& downloads_dir, const DownloadOptions& options) {
    // meta.name decides where we write, so it must be a plain file name.
    if (!is_safe_filename(meta.name))
        throw std::invalid_argument("unsafe file name in .meta: \"" + meta.name + "\"");
    if (meta.piece_count() != piece_count_for(meta.size, meta.piece_size))
        throw std::invalid_argument("inconsistent .meta: piece count does not match size");
    if (options.max_attempts < 1) throw std::invalid_argument("max_attempts must be >= 1");

    auto emit = [&options](PieceEvent::Kind kind, std::uint32_t index, int attempt) {
        if (options.on_event) options.on_event(PieceEvent{kind, index, attempt});
    };

    fs::create_directories(downloads_dir);
    const fs::path final_path = downloads_dir / meta.name;
    const fs::path part_path = part_path_for(downloads_dir, meta);
    const fs::path state_path = bitfield_path_for(downloads_dir, meta);

    PieceDownloadResult result;
    result.pieces_total = meta.piece_count();

    File part = File::open_read_write(part_path);
    Bitfield have = load_resume_state(meta, part, state_path, emit);
    result.pieces_resumed = static_cast<std::uint32_t>(have.count());
    save_bitfield(state_path, meta, have);

    std::string frame;  // reused for every response: no per-piece allocation
    for (std::uint32_t i = 0; i < meta.piece_count(); ++i) {
        if (have.test(i)) continue;  // resume: skip pieces we already have
        const std::uint32_t len = meta.piece_length(i);

        bool stored = false;
        for (int attempt = 1; attempt <= options.max_attempts && !stored; ++attempt) {
            send_message(conn, encode_piece_request({meta.file_id, i}));
            if (!recv_message(conn, frame))
                throw std::runtime_error("server closed the connection at piece " + std::to_string(i));
            if (frame.empty()) throw std::runtime_error("protocol error: empty response");
            const auto status = static_cast<PieceStatus>(static_cast<std::uint8_t>(frame[0]));
            if (status != PieceStatus::Ok)
                throw std::runtime_error("server error for piece " + std::to_string(i) + ": " +
                                         frame.substr(1));

            // [DAA] Verify BEFORE writing: one hash per piece means a bad
            // piece costs one re-download of 256 KiB, not the whole file.
            if (frame.size() == 1 + static_cast<std::size_t>(len) &&
                hash_bytes(frame.data() + 1, len) == meta.piece_hashes[i]) {
                part.write_at(frame.data() + 1, len, meta.piece_offset(i));  // [OS] pwrite
                have.set(i);
                save_bitfield(state_path, meta, have);
                ++result.pieces_downloaded;
                emit(PieceEvent::Kind::Downloaded, i, attempt);
                stored = true;
            } else {
                ++result.hash_failures;
                emit(PieceEvent::Kind::HashMismatch, i, attempt);
            }
        }
        if (!stored)
            throw std::runtime_error("piece " + std::to_string(i) + " failed verification " +
                                     std::to_string(options.max_attempts) + " times");
    }
    part.close();

    // Every piece matched its hash; the whole-file hash is a final check
    // that the .meta itself is consistent.
    if (sha256_file(part_path) != meta.file_id)
        throw std::runtime_error("whole-file SHA-256 does not match file_id");

    fs::rename(part_path, final_path);  // [OS] atomic: file appears complete or not at all
    fs::remove(state_path);
    result.saved_path = final_path;
    return result;
}

}  // namespace p2p
