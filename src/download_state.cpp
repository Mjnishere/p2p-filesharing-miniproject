#include "p2p/download_state.hpp"

#include <stdexcept>
#include <string>
#include <system_error>

namespace fs = std::filesystem;

namespace p2p {

namespace {

std::string id_key(const Sha256Digest& id) {
    return std::string(reinterpret_cast<const char*>(id.data()), id.size());
}

}  // namespace

DownloadState::DownloadState(const Metainfo& meta, const fs::path& dir, const ResumeCallback& on_resume)
    : meta_(meta) {
    // meta.name decides where we write, so it must be a plain file name.
    if (!is_safe_filename(meta_.name))
        throw std::invalid_argument("unsafe file name in .meta: \"" + meta_.name + "\"");
    if (meta_.piece_count() != piece_count_for(meta_.size, meta_.piece_size))
        throw std::invalid_argument("inconsistent .meta: piece count does not match size");

    fs::create_directories(dir);
    final_path_ = dir / meta_.name;
    part_path_ = dir / (meta_.name + ".part");
    state_path_ = dir / (meta_.name + ".bitfield");
    part_ = File::open_read_write(part_path_);

    const std::uint32_t n = meta_.piece_count();
    have_ = Bitfield(n);
    bool resumed = false;
    std::error_code ec;
    if (fs::exists(state_path_, ec)) {
        try {
            const std::string saved = read_whole_file(state_path_);
            const std::string id = id_key(meta_.file_id);
            // Only trust state that belongs to this exact file (same file_id).
            if (saved.size() == id.size() + (n + 7) / 8 && saved.compare(0, id.size(), id) == 0) {
                have_ = Bitfield::from_bytes(n, saved.substr(id.size()));
                resumed = true;
            }
        } catch (const std::exception&) {
            // Unreadable or corrupt state: start from scratch.
        }
    }
    if (!resumed) part_.resize(0);  // discard data from some other download
    part_.resize(meta_.size);       // [OS] sparse file of the final size

    // [DBMS] Recovery: never trust the saved state blindly. Re-verify every
    // piece it claims (a power cut can lose data the bitfield says was
    // written); anything that fails is simply downloaded again.
    std::string buf;
    for (std::uint32_t i = 0; i < n; ++i) {
        if (!have_.test(i)) continue;
        const std::uint32_t len = meta_.piece_length(i);
        buf.resize(len);
        part_.read_at(&buf[0], len, meta_.piece_offset(i));
        const bool ok = verify(i, buf.data(), len);
        if (!ok) have_.reset(i);
        if (on_resume) on_resume(i, ok);
    }
    resumed_ = static_cast<std::uint32_t>(have_.count());
    std::lock_guard<std::mutex> lock(mu_);
    save_bitfield_locked();
}

bool DownloadState::has(std::uint32_t index) const {
    std::lock_guard<std::mutex> lock(mu_);
    return have_.test(index);
}

bool DownloadState::complete() const {
    std::lock_guard<std::mutex> lock(mu_);
    return have_.all();
}

std::vector<std::uint32_t> DownloadState::missing() const {
    std::lock_guard<std::mutex> lock(mu_);
    std::vector<std::uint32_t> out;
    for (std::uint32_t i = 0; i < meta_.piece_count(); ++i)
        if (!have_.test(i)) out.push_back(i);
    return out;
}

bool DownloadState::verify(std::uint32_t index, const char* data, std::size_t len) const {
    if (index >= meta_.piece_count() || len != meta_.piece_length(index)) return false;
    Sha256 h;
    h.update(data, len);
    return h.finish() == meta_.piece_hashes[index];
}

void DownloadState::save_bitfield_locked() {
    // [DBMS] This is our "commit record". The piece data is written FIRST,
    // and only then is the bitfield updated, atomically (temp file +
    // rename). If we are killed in between, the bitfield simply doesn't
    // list the piece yet and it is downloaded again: the same
    // write-data-then-commit ordering databases use to survive crashes.
    write_file_atomic(state_path_, id_key(meta_.file_id) + have_.bytes());
}

void DownloadState::store(std::uint32_t index, const char* data, std::size_t len) {
    // [OS] pwrite() at the piece's own offset: workers write different
    // pieces through the same descriptor at the same time without locking,
    // because no shared file position is involved.
    part_.write_at(data, len, meta_.piece_offset(index));
    std::lock_guard<std::mutex> lock(mu_);
    have_.set(index);
    save_bitfield_locked();
}

fs::path DownloadState::finish() {
    std::lock_guard<std::mutex> lock(mu_);
    if (!have_.all()) throw std::logic_error("finish() called before all pieces were stored");
    part_.close();
    // Every piece matched its hash; the whole-file hash is a final check
    // that the .meta itself is consistent.
    if (sha256_file(part_path_) != meta_.file_id)
        throw std::runtime_error("whole-file SHA-256 does not match file_id");
    fs::rename(part_path_, final_path_);  // [OS] atomic: file appears complete or not at all
    fs::remove(state_path_);
    return final_path_;
}

}  // namespace p2p
