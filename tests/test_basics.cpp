// Minimal test runner: no external libraries. Each CHECK that fails is counted;
// a non-zero exit code tells CTest the test failed.
#include <cstring>
#include <iostream>

#include "p2p/common.hpp"

static int g_failures = 0;

#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::cerr << __FILE__ << ":" << __LINE__ << " FAILED: " #cond "\n"; \
            ++g_failures;                                                        \
        }                                                                        \
    } while (0)

int main() {
    CHECK(std::strcmp(p2p::version(), "0.1.0") == 0);
    CHECK(p2p::kDefaultPort > 1024);           // unprivileged port
    CHECK(p2p::kPieceSize == 262144);          // 256 KiB
    CHECK((p2p::kPieceSize & (p2p::kPieceSize - 1)) == 0);  // power of two

    if (g_failures == 0) std::cout << "All basic tests passed\n";
    return g_failures == 0 ? 0 : 1;
}
