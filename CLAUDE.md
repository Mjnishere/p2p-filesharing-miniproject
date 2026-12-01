# P2P File Sharing (C++, Linux/POSIX sockets)
- Goal: a BitTorrent-like P2P file sharer in C++17, built step by step. Explain every step simply.
- Never run any git command (not even read-only ones like git log/status). I commit myself.
- Layout: src/, include/, tests/, docs/, scripts/. Build with CMake.
- Tag core subjects in comments: // [CN], [OS], [DAA], [DS], [DBMS], [OOP]. Keep docs/SUBJECTS.md listing each tag with file:line.
- Only do the current step. At the end, tell me the exact commands to build and test it.

## Progress
- Step 1: project skeleton (CMake, dirs, constants header, `p2p` binary, CTest test runner). DONE
- Step 2: TCP server/client with 4-byte length-prefixed framing (Socket RAII, framing, tcp_server, tcp_client, test_framing). DONE
- Step 3: whole-file transfer (file_server serves shared/, file_client saves to downloads/), 64 KiB streaming, own SHA-256, path-traversal checks. DONE
