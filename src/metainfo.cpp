#include "p2p/metainfo.hpp"

#include <limits>
#include <sstream>
#include <stdexcept>
#include <vector>

#include "p2p/file_io.hpp"

namespace fs = std::filesystem;

namespace p2p {

namespace {

const std::string kHeader = "p2p-meta 1";
constexpr std::uintmax_t kMaxMetaFileSize = 64 * 1024 * 1024;

[[noreturn]] void bad(const std::string& why) {
    throw std::runtime_error("invalid .meta: " + why);
}

// Strict unsigned parser: digits only, no sign, no spaces, no overflow.
bool parse_u64(const std::string& s, std::uint64_t& out) {
    if (s.empty() || s.size() > 20) return false;
    std::uint64_t v = 0;
    for (char c : s) {
        if (c < '0' || c > '9') return false;
        const std::uint64_t digit = static_cast<std::uint64_t>(c - '0');
        if (v > (std::numeric_limits<std::uint64_t>::max() - digit) / 10) return false;
        v = v * 10 + digit;
    }
    out = v;
    return true;
}

// Reads "key value" lines in a fixed order.
class LineReader {
public:
    explicit LineReader(const std::string& text) : in_(text) {}

    bool next(std::string& line) {
        if (!std::getline(in_, line)) return false;
        if (!line.empty() && line.back() == '\r') line.pop_back();  // tolerate CRLF
        return true;
    }

    std::string field(const std::string& key) {
        std::string line;
        if (!next(line)) bad("missing '" + key + "' line");
        const std::string prefix = key + " ";
        if (line.compare(0, prefix.size(), prefix) != 0)
            bad("expected '" + key + "', got '" + line + "'");
        return line.substr(prefix.size());
    }

    std::uint64_t number(const std::string& key) {
        std::uint64_t v = 0;
        if (!parse_u64(field(key), v)) bad("'" + key + "' is not a valid number");
        return v;
    }

private:
    std::istringstream in_;
};

Sha256Digest parse_hash(const std::string& hex, const std::string& what) {
    Sha256Digest d{};
    if (!Sha256::from_hex(hex, d)) bad(what + " is not a 64-character hex SHA-256");
    return d;
}

}  // namespace

bool is_safe_filename(const std::string& name) {
    // [OS] Path-traversal defence: a name like "../../etc/passwd" must never
    // make us read or write outside our folder. Only bare file names pass.
    if (name.empty() || name == ".") return false;
    if (name.find("..") != std::string::npos) return false;
    if (name.find('/') != std::string::npos) return false;
    for (char c : name) {
        const auto u = static_cast<unsigned char>(c);
        if (u < 0x20 || u == 0x7F) return false;  // NUL, newline, other controls
    }
    return true;
}

std::uint64_t piece_count_for(std::uint64_t size, std::uint32_t piece_size) {
    if (piece_size == 0) throw std::invalid_argument("piece size must be > 0");
    // [DAA] Ceiling division written so it cannot overflow: the usual
    // (size + piece_size - 1) / piece_size wraps around for huge sizes.
    return size / piece_size + (size % piece_size != 0 ? 1 : 0);
}

std::uint32_t Metainfo::piece_length(std::uint32_t index) const {
    if (index >= piece_count()) throw std::out_of_range("piece index " + std::to_string(index));
    if (index + 1 < piece_count()) return piece_size;
    return static_cast<std::uint32_t>(size - piece_offset(index));  // last piece: the rest
}

Metainfo create_metainfo(const fs::path& file, std::uint32_t piece_size) {
    if (piece_size == 0 || piece_size > kMaxPieceSize)
        throw std::invalid_argument("piece size out of range");
    Metainfo m;
    m.name = file.filename().string();
    if (!is_safe_filename(m.name))
        throw std::invalid_argument("file name not allowed in a .meta: \"" + m.name + "\"");

    File f = File::open_read(file);
    m.size = f.size();
    m.piece_size = piece_size;
    const std::uint64_t count = piece_count_for(m.size, piece_size);
    if (count > std::numeric_limits<std::uint32_t>::max())
        throw std::invalid_argument("file has too many pieces");
    m.piece_hashes.resize(static_cast<std::size_t>(count));

    // [DAA] Single pass over the file: each piece is read once and fed to
    // two hashers, its own and the whole-file one. O(size) time and
    // O(piece_size) memory, whatever the file size.
    std::vector<char> buf(piece_size);
    Sha256 whole;
    for (std::uint32_t i = 0; i < m.piece_count(); ++i) {
        const std::uint32_t len = m.piece_length(i);
        f.read_at(buf.data(), len, m.piece_offset(i));
        Sha256 piece;
        piece.update(buf.data(), len);
        m.piece_hashes[i] = piece.finish();
        whole.update(buf.data(), len);
    }
    m.file_id = whole.finish();
    return m;
}

std::string metainfo_to_text(const Metainfo& m) {
    std::ostringstream out;
    out << kHeader << "\n"
        << "name " << m.name << "\n"
        << "size " << m.size << "\n"
        << "piece_size " << m.piece_size << "\n"
        << "piece_count " << m.piece_count() << "\n"
        << "file_id " << Sha256::to_hex(m.file_id) << "\n";
    for (std::uint32_t i = 0; i < m.piece_count(); ++i)
        out << "piece " << i << " " << Sha256::to_hex(m.piece_hashes[i]) << "\n";
    return out.str();
}

Metainfo parse_metainfo(const std::string& text) {
    // A .meta may come from anyone, so every field is checked before use.
    LineReader r(text);
    std::string line;
    if (!r.next(line) || line != kHeader) bad("first line must be '" + kHeader + "'");

    Metainfo m;
    m.name = r.field("name");
    if (!is_safe_filename(m.name)) bad("unsafe file name '" + m.name + "'");
    m.size = r.number("size");
    const std::uint64_t piece_size = r.number("piece_size");
    if (piece_size == 0 || piece_size > kMaxPieceSize) bad("piece_size out of range");
    m.piece_size = static_cast<std::uint32_t>(piece_size);
    const std::uint64_t count = r.number("piece_count");
    if (count != piece_count_for(m.size, m.piece_size))
        bad("piece_count does not match size and piece_size");
    if (count > std::numeric_limits<std::uint32_t>::max()) bad("too many pieces");
    m.file_id = parse_hash(r.field("file_id"), "file_id");

    for (std::uint64_t i = 0; i < count; ++i) {
        const std::string value = r.field("piece");  // "<index> <hex>"
        const auto space = value.find(' ');
        std::uint64_t index = 0;
        if (space == std::string::npos || !parse_u64(value.substr(0, space), index) || index != i)
            bad("expected 'piece " + std::to_string(i) + " <hash>'");
        m.piece_hashes.push_back(parse_hash(value.substr(space + 1), "piece " + std::to_string(i)));
    }
    while (r.next(line))
        if (!line.empty()) bad("unexpected extra line '" + line + "'");
    return m;
}

void save_metainfo(const Metainfo& m, const fs::path& path) {
    write_file_atomic(path, metainfo_to_text(m));
}

Metainfo load_metainfo(const fs::path& path) {
    if (fs::file_size(path) > kMaxMetaFileSize) bad(path.string() + " is too large");
    return parse_metainfo(read_whole_file(path));
}

}  // namespace p2p
