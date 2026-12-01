#include "p2p/wire.hpp"

#include <stdexcept>

namespace p2p {

// [CN] Serialization: turn structured data into an exact byte layout that
// any machine (any CPU, any language) can decode the same way.
void ByteWriter::be(std::uint64_t v, int bytes) {
    for (int i = bytes - 1; i >= 0; --i) buf_.push_back(static_cast<char>(v >> (8 * i)));
}
void ByteWriter::u8(std::uint8_t v) { be(v, 1); }
void ByteWriter::u16(std::uint16_t v) { be(v, 2); }
void ByteWriter::u32(std::uint32_t v) { be(v, 4); }
void ByteWriter::u64(std::uint64_t v) { be(v, 8); }
void ByteWriter::digest(const Sha256Digest& d) { buf_.append(reinterpret_cast<const char*>(d.data()), d.size()); }
void ByteWriter::str(const std::string& s) {
    if (s.size() > 0xFFFF) throw std::length_error("string too long for message");
    u16(static_cast<std::uint16_t>(s.size()));
    buf_ += s;
}

void ByteReader::need(std::size_t n) const {
    if (data_.size() - pos_ < n) throw std::runtime_error("malformed message: truncated");
}
std::uint64_t ByteReader::be(int bytes) {
    need(static_cast<std::size_t>(bytes));
    std::uint64_t v = 0;
    for (int i = 0; i < bytes; ++i) v = (v << 8) | static_cast<std::uint8_t>(data_[pos_++]);
    return v;
}
std::uint8_t ByteReader::u8() { return static_cast<std::uint8_t>(be(1)); }
std::uint16_t ByteReader::u16() { return static_cast<std::uint16_t>(be(2)); }
std::uint32_t ByteReader::u32() { return static_cast<std::uint32_t>(be(4)); }
std::uint64_t ByteReader::u64() { return be(8); }
Sha256Digest ByteReader::digest() {
    need(32);
    Sha256Digest d{};
    for (auto& b : d) b = static_cast<std::uint8_t>(data_[pos_++]);
    return d;
}
std::string ByteReader::str() {
    const std::size_t len = u16();
    need(len);
    std::string s = data_.substr(pos_, len);
    pos_ += len;
    return s;
}
void ByteReader::expect_end() const {
    if (!at_end()) throw std::runtime_error("malformed message: unexpected extra bytes");
}

}  // namespace p2p
