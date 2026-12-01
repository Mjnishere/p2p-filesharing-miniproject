#include "p2p/types.hpp"

#include "p2p/wire.hpp"

namespace p2p {

void write_file_info(ByteWriter& w, const FileInfo& f) {
    w.digest(f.file_id);
    w.str(f.name);
    w.u64(f.size);
    w.u32(f.piece_count);
}

FileInfo read_file_info(ByteReader& r) {
    FileInfo f;
    f.file_id = r.digest();
    f.name = r.str();
    f.size = r.u64();
    f.piece_count = r.u32();
    return f;
}

}  // namespace p2p
