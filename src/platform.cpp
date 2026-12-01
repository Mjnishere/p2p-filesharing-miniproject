#include "p2p/platform.hpp"

#include <netinet/in.h>
#include <sys/socket.h>

#include <cstring>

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

bool enable_destination_address(int fd) {
    int yes = 1;
#if defined(__APPLE__)
    return ::setsockopt(fd, IPPROTO_IP, IP_RECVDSTADDR, &yes, sizeof(yes)) == 0;
#else
    return ::setsockopt(fd, IPPROTO_IP, IP_PKTINFO, &yes, sizeof(yes)) == 0;
#endif
}

bool destination_address(const msghdr& msg, in_addr& out) {
    // [OS] Ancillary ("control") data: extra facts the kernel attaches to a
    // received datagram, walked with the CMSG_* macros.
    for (cmsghdr* c = CMSG_FIRSTHDR(&msg); c != nullptr; c = CMSG_NXTHDR(const_cast<msghdr*>(&msg), c)) {
        if (c->cmsg_level != IPPROTO_IP) continue;
#if defined(__APPLE__)
        if (c->cmsg_type == IP_RECVDSTADDR) {
            std::memcpy(&out, CMSG_DATA(c), sizeof(out));
            return true;
        }
#else
        if (c->cmsg_type == IP_PKTINFO) {
            in_pktinfo info{};
            std::memcpy(&info, CMSG_DATA(c), sizeof(info));
            out = info.ipi_addr;  // the address in the IP header's destination field
            return true;
        }
#endif
    }
    return false;
}

}  // namespace p2p::platform
