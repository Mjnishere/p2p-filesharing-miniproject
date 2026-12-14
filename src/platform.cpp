#include "p2p/platform.hpp"

#include <sys/socket.h>


namespace p2p::platform {

bool disable_sigpipe(int fd) {
#if defined(__APPLE__)
    int yes = 1;
    return ::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &yes, sizeof(yes)) == 0;
#else
    (void)fd;  // Linux uses MSG_NOSIGNAL per send() instead
    return true;
#endif
}

}  // namespace p2p::platform
