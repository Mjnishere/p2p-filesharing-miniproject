// SHA-256 against official test vectors (FIPS 180-4 / NIST examples).
#include <algorithm>
#include <string>

#include "check.hpp"
#include "p2p/sha256.hpp"

using p2p::Sha256;

static std::string hex(const std::string& s) { return Sha256::to_hex(Sha256::hash(s)); }

int main() {
    CHECK(hex("") == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    CHECK(hex("abc") == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    CHECK(hex("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq") ==
          "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1");
    // One million 'a' characters.
    CHECK(hex(std::string(1000000, 'a')) ==
          "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0");

    // Lengths around the padding edge (55, 56, 63, 64, 65 bytes) must agree
    // whether hashed in one call or byte by byte.
    for (std::size_t len : {55u, 56u, 63u, 64u, 65u, 119u, 120u, 1000u}) {
        std::string msg(len, '\0');
        for (std::size_t i = 0; i < len; ++i) msg[i] = static_cast<char>(i * 31 + 7);
        Sha256 bytewise;
        for (char c : msg) bytewise.update(&c, 1);
        CHECK(bytewise.finish() == Sha256::hash(msg));
    }

    // Streaming in uneven chunks gives the same result as one-shot.
    std::string data(300000, '\0');
    for (std::size_t i = 0; i < data.size(); ++i) data[i] = static_cast<char>(i % 251);
    Sha256 chunked;
    std::size_t pos = 0, step = 1;
    while (pos < data.size()) {
        std::size_t n = std::min(step, data.size() - pos);
        chunked.update(data.data() + pos, n);
        pos += n;
        step = step * 3 + 1;  // 1, 4, 13, 40, ... crosses block borders oddly
    }
    CHECK(chunked.finish() == Sha256::hash(data));

    // finish() resets the object so it can be reused.
    Sha256 reuse;
    reuse.update("abc", 3);
    reuse.finish();
    reuse.update("abc", 3);
    CHECK(Sha256::to_hex(reuse.finish()) ==
          "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");

    if (g_failures == 0) std::cout << "All SHA-256 tests passed\n";
    return g_failures == 0 ? 0 : 1;
}
