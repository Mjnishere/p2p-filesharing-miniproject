# Core Subjects Map

Where each CS subject shows up in the code. Format: `file:line` — what it is.

## [CN] Computer Networks
- include/p2p/common.hpp:9 — default TCP listening port (unprivileged range)
- include/p2p/socket.hpp:35 — listening TCP socket on 0.0.0.0:port
- include/p2p/socket.hpp:39 — accept(): blocking wait for a client connection
- include/p2p/socket.hpp:42 — connect() to host:port, optionally with a timeout
- include/p2p/socket.hpp:56 — send/recv timeouts (SO_RCVTIMEO/SO_SNDTIMEO) against silent peers
- src/socket.cpp:59 — AF_INET + SOCK_STREAM = IPv4 TCP
- src/socket.cpp:63 — SO_REUSEADDR and the TIME_WAIT state
- src/socket.cpp:71 — htons(): host to network byte order
- src/socket.cpp:75 — listen() backlog and the TCP 3-way handshake
- src/socket.cpp:92 — non-blocking connect() + poll(): connect with a deadline
- src/socket.cpp:130 — name resolution with getaddrinfo()
- src/framing.cpp:17 — TCP is a byte stream: handling partial send()
- src/framing.cpp:36 — partial recv(): one message split across segments
- src/framing.cpp:61 — 4-byte big-endian length prefix (message framing)
- src/framing.cpp:71 — ntohl(): network to host byte order
- src/wire.cpp:7 — binary serialization of structured messages (big-endian, length-prefixed strings)
- include/p2p/piece_transfer.hpp:4 — peer protocol: PIECE, GET_META, LIST_FILES, PEERS_REQ, HELLO
- src/piece_transfer.cpp:35 — 32-bit piece index encoded big-endian
- include/p2p/discovery.hpp:20 — discovery datagram format (HELLO / BYE)
- include/p2p/discovery.hpp:25 — TCP discovery messages: PEERS_REQ (peer table with ages) and HELLO
- include/p2p/discovery.hpp:165 — subnet broadcast addresses of every interface
- include/p2p/platform.hpp:32 — a datagram's destination address: IP_PKTINFO (Linux) vs IP_RECVDSTADDR (macOS)
- src/discovery.cpp:90 — UDP is unauthenticated: validate every field of every packet
- src/discovery.cpp:146 — PEERS reply: never trust a count sent by the network
- src/discovery.cpp:246 — gossip keeps the age of second-hand news, so dead peers can't be kept alive
- src/discovery.cpp:272 — soft state: a peer entry lives only while its HELLOs keep coming
- src/discovery.cpp:321 — getifaddrs(): choose the network interface (--iface)
- src/discovery.cpp:353 — broadcast address = address | ~netmask (no broadcast on /31, /32)
- src/discovery.cpp:388 — SOCK_DGRAM: UDP socket
- src/discovery.cpp:390 — SO_REUSEADDR + SO_REUSEPORT: several peers share UDP port 9099 on one machine
- src/discovery.cpp:410 — IGMP group join, IP_MULTICAST_IF/TTL 1/LOOP
- src/discovery.cpp:429 — SO_BROADCAST: permission to send to a broadcast address
- src/discovery.cpp:500 — multicast or broadcast? classify by the datagram's destination address
- src/peer.cpp:157 — one TCP port, two protocols: route each frame by its first byte
- src/peer.cpp:258 — LIST_FILES to every discovered peer in parallel, with a connect timeout
- include/p2p/tracker.hpp:11 — tracker protocol (optional, legacy): ANNOUNCE / LIST / LOOKUP / PEERS / LEAVE
- src/tracker.cpp:108 — LEAVE accepted only from the peer's own IP address
- include/p2p/catalog.hpp:31 — catalog gossip wire format: CATALOG_DIGEST / CATALOG_UPDATE (Step 9)
- include/p2p/catalog.hpp:65 — hard limits: 4096 entries, 2 MiB per catalog frame
- src/catalog.cpp:39 — validate every field of every received catalog entry
- src/catalog.cpp:83 — never pre-allocate from a count the network sent
- src/catalog.cpp:483 — a bad catalog message is rejected whole, with an error status
- src/catalog.cpp:462 — the sender's address comes from the TCP connection, not the message
- include/p2p/catalog.hpp:250 — push-pull exchange: 3 frames on one TCP connection

## [OS] Operating Systems
- include/p2p/common.hpp:12 — fixed-size file pieces (block-based file I/O)
- include/p2p/socket.hpp:11 — sockets are file descriptors in the kernel fd table
- include/p2p/platform.hpp:15 — SIGPIPE: MSG_NOSIGNAL (Linux) vs SO_NOSIGPIPE (macOS)
- src/socket.cpp:53 — close() system call releases the fd
- src/socket.cpp:85 — EINTR: system call interrupted by a signal, so retry
- src/framing.cpp:20 — send() returns EPIPE instead of the process being killed
- src/tcp_server.cpp:23 — iterative (single-threaded) server model
- src/metainfo.cpp:76 — path-traversal defence: only bare file names allowed
- src/file_io.cpp:74 — ftruncate() and sparse files (pre-sizing the download)
- src/file_io.cpp:80 — pread()/pwrite(): positional I/O without a shared file offset
- src/file_io.cpp:133 — atomic rename() for crash-safe file replacement
- src/piece_transfer.cpp:168 — server reads one piece with pread() at index × piece_size
- src/piece_transfer.cpp:225 — sequential client writes a verified piece with pwrite()
- src/download_state.cpp:51 — .part file sized to the final length up front
- src/download_state.cpp:106 — concurrent pwrite() from several worker threads, no lock needed for the data
- src/download_state.cpp:123 — .part renamed to the final name only when complete
- include/p2p/piece_transfer.hpp:115 — mutex protects the shared-file index from concurrent threads
- src/tcp_service.cpp:25 — poll() with a timeout (portable; no Linux-only epoll) so stop() never hangs
- src/tcp_service.cpp:45 — thread-per-connection server
- include/p2p/tcp_service.hpp:47 — mutex + condition variable: stop() waits for all connection threads
- src/peer.cpp:85 — server threads keep seeding while the main thread runs commands
- src/peer.cpp:213 — condition_variable::wait_for: periodic announce that wakes instantly on stop
- include/p2p/tracker.hpp:87 — one mutex guards both tracker tables (multi-threaded server)
- src/parallel_download.cpp:86 — idle workers sleep on a condition variable until work appears or the download ends
- src/parallel_download.cpp:152 — shared work queue protected by a mutex (producer/consumer)
- src/discovery.cpp:476 — one thread multiplexes sending, receiving and expiry with poll()
- src/discovery.cpp:625 — sync thread: condition_variable::wait_for, wakes at once on stop()
- src/platform.cpp:30 — ancillary (control) data from recvmsg(), walked with CMSG_* macros
- include/p2p/discovery.hpp:150 — peer table written by the discovery threads, read by command threads (mutex)
- include/p2p/catalog.hpp:212 — one mutex: gossip thread, server threads and commands share the catalog
- src/catalog.cpp:509 — RAII socket in every gossip round: no fd leak even when a reply is malformed
- src/catalog.cpp:541 — catalog gossip thread: condition_variable::wait_for, wakes at once on stop()
- src/catalog.cpp:553 — one short-lived thread per gossip target, all joined before the next round
- tests/test_catalog.cpp:305 — counting open file descriptors (/dev/fd) to prove there is no leak

## [DAA] Design & Analysis of Algorithms
- src/sha256.cpp:37 — SHA-256 compression function: O(n) time, O(1) memory hashing
- src/metainfo.cpp:90 — overflow-safe ceiling division for the piece count
- src/metainfo.cpp:117 — single pass computes every piece hash and the whole-file hash
- src/piece_transfer.cpp:222 — verify each piece before writing; a bad piece costs one re-download
- src/peer.cpp:383 — random shuffle of seeders spreads load across downloaders
- src/tracker.cpp:48 — lazy expiry: sweep stale peers at the start of each operation
- src/parallel_download.cpp:92 — scheduling: "free worker takes next piece" (self-balancing: fast peers do more)
- src/discovery.cpp:517 — greet newcomers immediately: discovery in one round trip instead of up to 3 s
- src/discovery.cpp:648 — gossip: re-ask one random peer per round; news spreads with no coordination
- include/p2p/catalog.hpp:213 — hash map keyed by (file_id + holder): O(1) lookup per entry
- src/catalog.cpp:237 — digest comparison in O(n + m) by indexing one side in a hash map
- src/catalog.cpp:365 — group (file, holder) rows by file with a hash map
- src/catalog.cpp:547 — randomised gossip with fanout 3: news reaches N peers in O(log N) rounds

## [DS] Data Structures
- include/p2p/sha256.hpp:38 — fixed 64-byte block buffer for streaming input
- include/p2p/bitfield.hpp:10 — bitfield: packed bit array, one bit per piece
- include/p2p/metainfo.hpp:39 — metainfo record with a vector of piece hashes (O(1) lookup by index)
- include/p2p/piece_transfer.hpp:113 — hash map from file ID to shared file (O(1) average lookup)
- include/p2p/tracker.hpp:84 — two hash maps (peer → files, file → set of peers) for O(1) lookups both ways
- src/parallel_download.cpp:152 — piece queue: std::deque of missing piece indices
- src/parallel_download.cpp:130 — failed piece pushed back to the FRONT of the deque (retried first)
- include/p2p/discovery.hpp:150 — discovery peer table: hash map peer_id → (ip, port, last seen, found via)
- src/discovery.cpp:187 — duplicate HELLOs (multicast + broadcast copies) merge by key: one peer
- include/p2p/discovery.hpp:154 — tombstones: hash map of recently removed peers, blocks stale gossip
- src/peer.cpp:277 — merge LIST_FILES answers: hash map file_id → (info, holders)

## [DBMS] Database Management Systems
- src/download_state.cpp:97 — write data first, then an atomic "commit record" (the bitfield)
- src/download_state.cpp:53 — crash recovery: re-verify every piece the saved state claims
- include/p2p/catalog.hpp:149 — the catalog as a replicated table: key (file_id, holder), versioned rows
- src/catalog.cpp:255 — same row, fresher news: update only the age column
- src/catalog.cpp:317 — last-writer-wins: a newer version replaces the row

## [OOP] Object-Oriented Programming
- include/p2p/socket.hpp:9 — RAII: destructor closes the socket automatically
- include/p2p/socket.hpp:21 — move-only type (deleted copy, defined move)
- include/p2p/sha256.hpp:14 — encapsulation: private hash state behind update()/finish()
- include/p2p/file_io.hpp:14 — RAII File class for regular files (move-only)
- include/p2p/piece_transfer.hpp:82 — PieceServer class owns the shared-file index
- include/p2p/peer.hpp:63 — composition: Peer has a server and a discovery mechanism; commands don't care which
- include/p2p/download_state.hpp:20 — DownloadState: one class reused by both downloaders
- include/p2p/catalog.hpp:226 — dependency injection: CatalogService gets three functions, not Discovery/PieceServer
- include/p2p/peer.hpp:63 — composition: Peer now also has a CatalogService

## [DS] Distributed Systems (Step 9 tags)

> Note: in the sections above (Steps 1–8), `[DS]` was used for **Data
> Structures**. From Step 9 on, `[DS]` means **Distributed Systems**, as
> asked; data-structure points in Step 9 are tagged `[DAA]`.

- include/p2p/catalog.hpp:21 — epidemic spread: a file on A reaches E through B and D
- include/p2p/catalog.hpp:25 — ages, not "alive" flags: only the holder can refresh its entries
- include/p2p/catalog.hpp:217 — tombstones: a peer that left can't be re-added by stale gossip
- src/catalog.cpp:196 — versions set only by the holder (single writer per entry), seeded from its clock
- src/catalog.cpp:305 — second-hand news keeps its age: dead holders can't be kept alive
- src/catalog.cpp:344 — soft state: entries expire unless the holder keeps vouching for them
- src/catalog.cpp:562 — failure tolerance: an unreachable gossip partner is just skipped
- src/peer.cpp:127 — discovery's "peer left" event removes its catalog entries at once
