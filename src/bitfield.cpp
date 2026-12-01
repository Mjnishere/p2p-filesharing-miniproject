#include "p2p/bitfield.hpp"

#include <bitset>
#include <stdexcept>
#include <string>

namespace p2p {

Bitfield::Bitfield(std::size_t bits) : bits_(bits), bytes_((bits + 7) / 8, '\0') {}

Bitfield Bitfield::from_bytes(std::size_t bits, const std::string& bytes) {
    if (bytes.size() != (bits + 7) / 8)
        throw std::invalid_argument("bitfield: wrong number of bytes");
    Bitfield b(bits);
    b.bytes_ = bytes;
    // Bits past the last piece must be zero, otherwise the data is corrupt.
    if (bits % 8 != 0) {
        const auto last = static_cast<unsigned char>(bytes.back());
        const auto unused = static_cast<unsigned char>(0xFFu >> (bits % 8));
        if (last & unused) throw std::invalid_argument("bitfield: spare bits set");
    }
    for (char c : bytes) b.count_ += std::bitset<8>(static_cast<unsigned char>(c)).count();
    return b;
}

void Bitfield::check(std::size_t i) const {
    if (i >= bits_) throw std::out_of_range("bitfield index " + std::to_string(i));
}

bool Bitfield::test(std::size_t i) const {
    check(i);
    return (static_cast<unsigned char>(bytes_[i / 8]) & mask(i)) != 0;
}

void Bitfield::set(std::size_t i) {
    if (test(i)) return;
    bytes_[i / 8] = static_cast<char>(static_cast<unsigned char>(bytes_[i / 8]) | mask(i));
    ++count_;
}

void Bitfield::reset(std::size_t i) {
    if (!test(i)) return;
    bytes_[i / 8] = static_cast<char>(static_cast<unsigned char>(bytes_[i / 8]) & ~mask(i));
    --count_;
}

}  // namespace p2p
