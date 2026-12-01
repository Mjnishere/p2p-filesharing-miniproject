#pragma once
// A bitfield records which pieces of a file we already have.

#include <cstddef>
#include <cstdint>
#include <string>

namespace p2p {

// [DS] Bit array: one bit per piece, packed 8 per byte, piece 0 in the
// most significant bit of byte 0 (the same layout BitTorrent uses on the
// wire). A 4 GB file of 256 KiB pieces needs only 16384 bits = 2 KiB.
// test/set/reset are O(1); count() is O(1) because it is kept up to date.
class Bitfield {
public:
    Bitfield() = default;
    explicit Bitfield(std::size_t bits);

    // Rebuild from the packed bytes saved earlier. Throws
    // std::invalid_argument if the length is wrong or unused bits are set.
    static Bitfield from_bytes(std::size_t bits, const std::string& bytes);

    std::size_t size() const { return bits_; }
    bool test(std::size_t i) const;
    void set(std::size_t i);
    void reset(std::size_t i);
    std::size_t count() const { return count_; }
    bool all() const { return count_ == bits_; }
    const std::string& bytes() const { return bytes_; }

private:
    static unsigned char mask(std::size_t i) { return static_cast<unsigned char>(0x80u >> (i % 8)); }
    void check(std::size_t i) const;

    std::size_t bits_ = 0;
    std::size_t count_ = 0;
    std::string bytes_;
};

}  // namespace p2p
