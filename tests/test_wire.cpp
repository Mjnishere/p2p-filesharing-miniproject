#include <stdexcept>
#include <string>

#include "check.hpp"
#include "p2p/wire.hpp"

using namespace p2p;

int main() {
    Sha256Digest d = Sha256::hash("abc");
    ByteWriter w;
    w.u8(0xAB);
    w.u16(0x1234);
    w.u32(0xDEADBEEF);
    w.u64(0x0102030405060708ull);
    w.digest(d);
    w.str("hello");
    w.str("");
    // Big-endian on the wire.
    CHECK(w.data().substr(0, 3) == std::string("\xAB\x12\x34", 3));
    CHECK(w.data().substr(3, 4) == std::string("\xDE\xAD\xBE\xEF", 4));

    ByteReader r(w.data());
    CHECK(r.u8() == 0xAB);
    CHECK(r.u16() == 0x1234);
    CHECK(r.u32() == 0xDEADBEEF);
    CHECK(r.u64() == 0x0102030405060708ull);
    CHECK(r.digest() == d);
    CHECK(r.str() == "hello");
    CHECK(r.str().empty());
    CHECK(r.at_end());
    r.expect_end();

    // Truncated input throws instead of reading past the end.
    const std::string data = w.data();
    for (std::size_t cut = 0; cut < data.size(); ++cut) {
        const std::string part = data.substr(0, cut);
        ByteReader t(part);
        bool threw = false;
        try {
            t.u8(); t.u16(); t.u32(); t.u64(); t.digest(); t.str(); t.str();
        } catch (const std::runtime_error&) {
            threw = true;
        }
        CHECK(threw);
    }
    // A string claiming 65535 bytes but holding 3.
    const std::string lying("\xFF\xFF" "abc", 5);
    ByteReader l(lying);
    CHECK_THROWS(std::runtime_error, l.str());

    ByteReader extra(std::string("\x01\x02", 2));
    extra.u8();
    CHECK_THROWS(std::runtime_error, extra.expect_end());

    ByteWriter big;
    CHECK_THROWS(std::length_error, big.str(std::string(70000, 'x')));

    if (g_failures == 0) std::cout << "All wire tests passed\n";
    return g_failures == 0 ? 0 : 1;
}
