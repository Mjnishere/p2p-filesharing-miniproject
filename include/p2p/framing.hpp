#pragma once
// Message framing over a TCP byte stream.
//
// Wire format of one message:
//   +----------------------+---------------------+
//   | length (4 bytes, BE) | payload (length B)  |
//   +----------------------+---------------------+

#include <cstddef>
#include <cstdint>
#include <string>

#include "p2p/socket.hpp"

namespace p2p {

// Reject frames larger than this so a bad/malicious peer can't make us
// allocate gigabytes just by sending a huge length field.
constexpr std::uint32_t kMaxFrameSize = 16 * 1024 * 1024;  // 16 MiB

// Send exactly `len` bytes (loops over partial writes). Throws on error.
void send_all(const Socket& s, const void* data, std::size_t len);

// Receive exactly `len` bytes (loops over partial reads).
// Returns false if the peer closed the connection cleanly before any byte
// arrived; throws if it closed mid-way or on error.
bool recv_all(const Socket& s, void* data, std::size_t len);

// Send one length-prefixed message.
void send_message(const Socket& s, const std::string& payload);
// Same, from a raw buffer (avoids copying into a std::string).
void send_message(const Socket& s, const void* data, std::size_t len);

// Receive one length-prefixed message into `out`.
// Returns false if the peer closed the connection (no more messages).
bool recv_message(const Socket& s, std::string& out);

}  // namespace p2p
