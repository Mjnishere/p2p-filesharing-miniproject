#pragma once
// Project-wide constants shared by every module.

#include <cstddef>
#include <cstdint>

namespace p2p {

// [CN] Default TCP port a peer listens on. Ports < 1024 need root, so we pick a high one.
constexpr std::uint16_t kDefaultPort = 6881;

// [OS] Files are split into fixed-size pieces (256 KiB) so they can be read,
// sent and verified independently, like BitTorrent.
constexpr std::uint32_t kPieceSize = 256 * 1024;

// Returns the program version string, e.g. "0.1.0".
const char* version();

}  // namespace p2p
