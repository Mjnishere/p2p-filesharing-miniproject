#include "p2p/piece_transfer.hpp"

#include <algorithm>
#include <stdexcept>
#include <system_error>
#include <utility>

#include "p2p/download_state.hpp"
#include "p2p/file_io.hpp"
#include "p2p/framing.hpp"
#include "p2p/wire.hpp"

namespace fs = std::filesystem;

namespace p2p {

namespace {

std::string id_key(const Sha256Digest& id) {
    return std::string(reinterpret_cast<const char*>(id.data()), id.size());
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

std::vector<FileInfo> fetch_file_list(const Socket& conn) {
    send_message(conn, std::string(1, static_cast<char>(MessageType::ListFiles)));
    std::string reply;
    if (!recv_message(conn, reply) || reply.empty())
        throw std::runtime_error("peer closed the connection without sending its file list");
    if (static_cast<std::uint8_t>(reply[0]) != static_cast<std::uint8_t>(PieceStatus::Ok))
        throw std::runtime_error("peer refused LIST_FILES: " + reply.substr(1));
    const std::string body = reply.substr(1);
    ByteReader r(body);
    std::vector<FileInfo> files;
    for (std::uint32_t n = r.u32(); n > 0; --n) {  // never pre-allocate from a sent count
        FileInfo f = read_file_info(r);
        if (!is_safe_filename(f.name)) throw std::runtime_error("peer sent an unsafe file name");
        files.push_back(std::move(f));
    }
    r.expect_end();
    return files;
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
    if (request.size() == 1 &&
        static_cast<std::uint8_t>(request[0]) == static_cast<std::uint8_t>(MessageType::ListFiles)) {
        ByteWriter w;
        const auto all = files();
        w.u32(static_cast<std::uint32_t>(all.size()));
        for (const SharedFile* f : all)
            write_file_info(w, FileInfo{f->meta.file_id, f->meta.name, f->meta.size, f->meta.piece_count()});
        return std::string(1, static_cast<char>(PieceStatus::Ok)) + w.data();
    }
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

PieceDownloadResult download_pieces(const Socket& conn, const Metainfo& meta,
                                    const fs::path& downloads_dir, const DownloadOptions& options) {
    if (options.max_attempts < 1) throw std::invalid_argument("max_attempts must be >= 1");
    auto emit = [&options](PieceEvent::Kind kind, std::uint32_t index, int attempt) {
        if (options.on_event) options.on_event(PieceEvent{kind, index, attempt});
    };

    // Validates the .meta, opens the .part, resumes from the bitfield.
    DownloadState state(meta, downloads_dir, [&](std::uint32_t i, bool ok) {
        emit(ok ? PieceEvent::Kind::ResumeVerified : PieceEvent::Kind::ResumeCorrupt, i, 0);
    });

    PieceDownloadResult result;
    result.pieces_total = meta.piece_count();
    result.pieces_resumed = state.resumed();

    std::string frame;  // reused for every response: no per-piece allocation
    for (std::uint32_t i = 0; i < meta.piece_count(); ++i) {
        if (state.has(i)) continue;  // resume: skip pieces we already have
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
            if (state.verify(i, frame.data() + 1, frame.size() - 1)) {
                state.store(i, frame.data() + 1, len);  // [OS] pwrite at its offset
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
    result.saved_path = state.finish();
    return result;
}

}  // namespace p2p
