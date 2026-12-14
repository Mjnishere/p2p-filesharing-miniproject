#pragma once
// Platform differences between Linux and macOS, kept in one place so the
// rest of the code never needs #ifdefs.
//
// Supported: Linux (g++) and macOS (clang). Anything else fails to compile
// with a clear message instead of misbehaving at runtime.

#include <sys/socket.h>

namespace p2p::platform {

// [OS] Writing to a socket whose peer has closed raises SIGPIPE, and the
// default action of SIGPIPE is to kill the process. We want an EPIPE error
// instead, so one bad peer can't crash us. The two OSes do this differently:
//   Linux: pass MSG_NOSIGNAL on every send() call.
//   macOS: no MSG_NOSIGNAL; set SO_NOSIGPIPE once on each socket instead.
#if defined(__linux__)
constexpr int kSendFlags = MSG_NOSIGNAL;
#elif defined(__APPLE__)
constexpr int kSendFlags = 0;  // handled per socket by disable_sigpipe()
#else
#error "Unsupported platform: this project builds on Linux and macOS only"
#endif

// macOS: sets SO_NOSIGPIPE on `fd`. Linux: does nothing.
// Returns false if the option could not be set.
bool disable_sigpipe(int fd);

}  // namespace p2p::platform
