#include <stdexcept>
#include <string>

#include "check.hpp"
#include "p2p/bitfield.hpp"

using p2p::Bitfield;

int main() {
    Bitfield b(10);  // 10 pieces -> 2 bytes, 6 spare bits
    CHECK(b.size() == 10);
    CHECK(b.bytes().size() == 2);
    CHECK(b.count() == 0 && !b.all());

    b.set(0);
    b.set(9);
    b.set(9);  // setting twice must not double-count
    CHECK(b.test(0) && b.test(9) && !b.test(1));
    CHECK(b.count() == 2);
    // Piece 0 is the top bit of byte 0; piece 9 is bit 6 of byte 1.
    CHECK(static_cast<unsigned char>(b.bytes()[0]) == 0x80);
    CHECK(static_cast<unsigned char>(b.bytes()[1]) == 0x40);

    b.reset(0);
    b.reset(0);
    CHECK(!b.test(0) && b.count() == 1);

    for (std::size_t i = 0; i < 10; ++i) b.set(i);
    CHECK(b.all() && b.count() == 10);
    CHECK(static_cast<unsigned char>(b.bytes()[1]) == 0xC0);  // spare bits stay 0

    CHECK_THROWS(std::out_of_range, b.test(10));
    CHECK_THROWS(std::out_of_range, b.set(10));

    // Round trip through bytes.
    Bitfield c = Bitfield::from_bytes(10, std::string("\x81\x40", 2));
    CHECK(c.count() == 3 && c.test(0) && c.test(7) && c.test(9));
    CHECK_THROWS(std::invalid_argument, Bitfield::from_bytes(10, std::string(3, '\0')));  // wrong length
    CHECK_THROWS(std::invalid_argument, Bitfield::from_bytes(10, std::string("\x00\x20", 2)));  // spare bit

    // Empty bitfield (empty file): zero bytes, and trivially complete.
    Bitfield e(0);
    CHECK(e.bytes().empty() && e.all());

    // Exact multiple of 8: no spare bits at all.
    Bitfield f = Bitfield::from_bytes(16, std::string("\xFF\xFF", 2));
    CHECK(f.all());

    if (g_failures == 0) std::cout << "All bitfield tests passed\n";
    return g_failures == 0 ? 0 : 1;
}
