#pragma once
// Binary encoding for structured messages (tracker and peer protocols).
// All integers are big-endian (network byte order); strings are a 2-byte
// length followed by the bytes. ByteReader checks every read against the
// end of the buffer, so a truncated or malicious message throws instead of
// reading past the end.

#include <cstddef>
#include <cstdint>
#include <string>

#include "p2p/sha256.hpp"

namespace p2p {

class ByteWriter {
public:
    void u8(std::uint8_t v);
    void u16(std::uint16_t v);
    void u32(std::uint32_t v);
    void u64(std::uint64_t v);
    void digest(const Sha256Digest& d);
    // Throws std::length_error for strings longer than 65535 bytes.
    void str(const std::string& s);
    const std::string& data() const { return buf_; }

private:
    void be(std::uint64_t v, int bytes);
    std::string buf_;
};

class ByteReader {
public:
    explicit ByteReader(const std::string& data) : data_(data) {}
    std::uint8_t u8();
    std::uint16_t u16();
    std::uint32_t u32();
    std::uint64_t u64();
    Sha256Digest digest();
    std::string str();
    bool at_end() const { return pos_ == data_.size(); }
    // Throws if any bytes are left over (message longer than expected).
    void expect_end() const;

private:
    std::uint64_t be(int bytes);
    void need(std::size_t n) const;
    const std::string& data_;
    std::size_t pos_ = 0;
};

}  // namespace p2p
