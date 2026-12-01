#pragma once
// SHA-256 (FIPS 180-4), written from scratch. Streaming: call update() as
// many times as you like with consecutive pieces of data, then finish().

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>

namespace p2p {

using Sha256Digest = std::array<std::uint8_t, 32>;

// [OOP] Encapsulation: the internal state (h_, buf_) is private; users only
// see update()/finish(), so they can't put the hash into an invalid state.
class Sha256 {
public:
    Sha256();

    // Feed more bytes. Can be called any number of times.
    void update(const void* data, std::size_t len);

    // Apply padding and return the 32-byte digest. Call once; afterwards
    // the object is reset and can hash a new message.
    Sha256Digest finish();

    // Convenience: hash a whole string in one go.
    static Sha256Digest hash(const std::string& data);
    // 64-character lowercase hex form of a digest.
    static std::string to_hex(const Sha256Digest& d);
    // Parse 64 hex characters back into a digest. Returns false if invalid.
    static bool from_hex(const std::string& hex, Sha256Digest& out);

private:
    void reset();
    void compress(const std::uint8_t block[64]);

    // [DS] Fixed-size buffer holding a partial 64-byte block between
    // update() calls, so input can arrive in pieces of any size.
    std::array<std::uint32_t, 8> h_{};
    std::array<std::uint8_t, 64> buf_{};
    std::size_t buf_len_ = 0;
    std::uint64_t total_len_ = 0;  // total bytes hashed so far
};

}  // namespace p2p
