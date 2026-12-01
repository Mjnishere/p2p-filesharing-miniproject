# Core Subjects Map

Where each CS subject shows up in the code. Format: `file:line` — what it is.

## [CN] Computer Networks
- include/p2p/common.hpp:9 — default TCP listening port (unprivileged range)
- include/p2p/socket.hpp:33 — listening TCP socket on 0.0.0.0:port
- include/p2p/socket.hpp:37 — accept(): blocking wait for a client connection
- include/p2p/socket.hpp:40 — connect() to host:port
- src/socket.cpp:43 — AF_INET + SOCK_STREAM = IPv4 TCP
- src/socket.cpp:47 — SO_REUSEADDR and the TIME_WAIT state
- src/socket.cpp:55 — htons(): host to network byte order
- src/socket.cpp:59 — listen() backlog and the TCP 3-way handshake
- src/socket.cpp:75 — name resolution with getaddrinfo()
- src/framing.cpp:15 — TCP is a byte stream: handling partial send()
- src/framing.cpp:33 — partial recv(): one message split across segments
- src/framing.cpp:57 — 4-byte big-endian length prefix (message framing)
- src/framing.cpp:67 — ntohl(): network to host byte order
- include/p2p/file_transfer.hpp:4 — application-layer file transfer protocol (header, data blocks, hash trailer)
- src/file_transfer.cpp:23 — 64-bit big-endian size encoding (no standard htonll)

## [OS] Operating Systems
- include/p2p/common.hpp:12 — fixed-size file pieces (block-based file I/O)
- include/p2p/socket.hpp:11 — sockets are file descriptors in the kernel fd table
- src/socket.cpp:37 — close() system call releases the fd
- src/socket.cpp:69 — EINTR: system call interrupted by a signal, so retry
- src/framing.cpp:18 — MSG_NOSIGNAL: avoid being killed by SIGPIPE
- src/tcp_server.cpp:23 — iterative (single-threaded) server model
- src/file_transfer.cpp:37 — path-traversal defence: only bare file names allowed
- src/file_transfer.cpp:80 — streaming file I/O with one fixed 64 KiB buffer (O(1) memory)
- src/file_transfer.cpp:163 — atomic rename(): .part file becomes final only when complete

## [DAA] Design & Analysis of Algorithms
- src/sha256.cpp:36 — SHA-256 compression function: O(n) time, O(1) memory hashing

## [DS] Data Structures
- include/p2p/sha256.hpp:36 — fixed 64-byte block buffer for streaming input

## [DBMS] Database Management Systems
- (none yet)

## [OOP] Object-Oriented Programming
- include/p2p/socket.hpp:9 — RAII: destructor closes the socket automatically
- include/p2p/socket.hpp:19 — move-only type (deleted copy, defined move)
- include/p2p/sha256.hpp:14 — encapsulation: private hash state behind update()/finish()
