# Development Log — P2P File Sharing in C++

A record of how the project was built, step by step: what each step added,
why, how it was tested, and the exact commands used. Written as the project
was developed (December 2026).

- Language: C++17, POSIX sockets, CMake. Builds on Linux (g++) and macOS (clang).
- Layout: `src/`, `include/p2p/`, `tests/`, `docs/`, `scripts/`.
- Core subjects are tagged in comments: `[CN]` `[OS]` `[DAA]` `[DS]` `[DBMS]` `[OOP]`;
  `docs/SUBJECTS.md` lists every tag with `file:line`.
- Protocol details: `docs/PROTOCOL.md`.

## Build and test (any step)

```bash
cd "/mnt/d/mini project"
cmake -S . -B build
cmake --build build -j
ctest --test-dir build --output-on-failure
```

---

## Step 1 — Project skeleton

**Added:** `CMakeLists.txt`, `include/p2p/common.hpp` (default port 6881,
piece size 256 KiB), `src/version.cpp`, `src/main.cpp` (`p2p version|help`),
`tests/test_basics.cpp`, `scripts/build.sh`, `docs/SUBJECTS.md`.

**Ideas:**
- All reusable code lives in one library (`p2p_core`); programs and tests
  link it, so tests check exactly the code the programs run.
- Tests use a tiny `CHECK` macro (no external framework); a non-zero exit
  code tells CTest the test failed.
- **[CN]** port 6881: ports below 1024 need root.
- **[OS]** files are split into fixed 256 KiB pieces, like BitTorrent.

---

## Step 2 — TCP server/client with length-prefixed messages

**Added:** `socket.hpp/.cpp` (RAII `Socket`, `tcp_listen/accept/connect`),
`framing.hpp/.cpp` (`send_message/recv_message`), `tcp_server`, `tcp_client`,
`tests/test_framing.cpp`.

**Ideas:**
- **Why a length prefix?** TCP is a byte *stream*; it does not keep message
  boundaries. Each message is sent as `[4-byte big-endian length][payload]`.
- `send()`/`recv()` may move fewer bytes than asked → `send_all`/`recv_all` loop.
- Byte order: `htonl`/`ntohl` convert to/from network (big-endian) order.
- Safety: frames over 16 MiB are rejected; a clean close between messages
  returns `false`, a close mid-message throws.
- **[OOP]** `Socket` closes itself in its destructor (RAII) and is move-only.

**Try it:**
```bash
./build/tcp_server 6881
./build/tcp_client 127.0.0.1 6881 "hello peer"   # → Reply: ACK: hello peer
```

**Tests (9):** round trip, exact wire bytes, back-to-back messages stay
separate, 4 MiB message, peer closed, oversized length rejected, truncated
message, real TCP loopback, Socket move.

---

## Step 3 — Send a whole file (later replaced by Step 4)

**Added:** `file_server` (serves `shared/`), `file_client` (saves to
`downloads/`), a hand-written SHA-256 (`sha256.hpp/.cpp`), `tests/test_sha256.cpp`.

**Ideas:**
- Request = file name; reply = status + 8-byte size, then data in 64 KB
  blocks, then the server's SHA-256. Memory use stays constant (a 50 MB
  download used ≈4.5 MB of RAM).
- Both sides hash while streaming and compare.
- File written to `name.part`, renamed to `name` only if hashes match
  (**[OS]** `rename()` is atomic).
- **Path traversal:** names containing `..`, `/`, NUL, or empty/"." are
  rejected on both sides.
- **Bug found and fixed:** the first SHA-256 lost bytes when an update didn't
  fill a 64-byte block, causing an infinite loop in `finish()`. The
  byte-by-byte test caught it.

SHA-256 is checked against the official NIST vectors (including one million 'a's).

---

## Portability pass — Linux (g++) and macOS (clang)

**Added:** `include/p2p/platform.hpp`, `src/platform.cpp`.

- **[OS] SIGPIPE:** writing to a closed socket kills the process by default.
  Linux: `send(..., MSG_NOSIGNAL)`. macOS: `setsockopt(SO_NOSIGPIPE)` once per
  socket (done in the `Socket` constructor). Other OSes: `#error`.
- Added missing `#include <algorithm>`/`<iterator>` (libc++ on macOS is
  stricter than libstdc++).
- Rule: no Linux-only calls (epoll, sendfile) without a macOS fallback.
- New test: sending to a closed peer throws instead of killing the process.
  Without the fix the test process died with exit code 141 (SIGPIPE).

---

## Step 4 — 256 KB pieces, .meta files, verification, resume

**Added:** `file_io.hpp/.cpp` (RAII `File`, `pread/pwrite/ftruncate`),
`bitfield.hpp/.cpp`, `metainfo.hpp/.cpp`, `piece_transfer.hpp/.cpp`,
`p2p_meta` tool; tests `test_bitfield`, `test_metainfo`, `test_pieces`.
(The Step 3 whole-file protocol was replaced.)

**The .meta file** (like a .torrent):
```
p2p-meta 1
name big.bin
size 52428800
piece_size 262144
piece_count 200
file_id <SHA-256 of whole file>
piece 0 <SHA-256 of piece 0>
...
```

**Ideas:**
- Server serves one piece per request: `[type=1][file_id:32][index:4]`.
  Files are named by ID, so path traversal over the network is impossible.
- Client: request → verify the piece's SHA-256 → `pwrite()` at
  `index × 256 KB` into `name.part` → mark in the bitfield → save it.
- **[DBMS] Resume:** data is written first, then the bitfield is saved
  atomically (temp file + rename), like a database commit record. On
  restart every claimed piece is re-verified; damaged ones are re-downloaded.
  Leftovers from a different file (different file ID) are discarded.
- Bad piece → retried up to 3 times.
- **[DS]** bitfield: one bit per piece, piece 0 = top bit of byte 0.
- **[DAA]** one pass over the file computes every piece hash and the whole-file hash.

**Tests:** short last piece (3 × 256 KB + 1234 B), exact multiples, empty
file, 50 MB file, corrupted piece retried, always-corrupt gives up then
resumes, **resume after `kill -9`** (real child process), damaged `.part`
detected on resume, stale state from another file, malicious `.meta` names.

**Real-file test (convocation.mp4, 118,716,272 bytes, 453 pieces):**
```bash
mkdir -p ~/p2p-test/shared
ln -s /mnt/d/media/convocation.mp4 ~/p2p-test/shared/convocation.mp4
cd ~/p2p-test
"/mnt/d/mini project/build/p2p_meta" shared/convocation.mp4
"/mnt/d/mini project/build/file_server" 6881 shared                       # terminal 1
timeout -s KILL 1 "/mnt/d/mini project/build/file_client" 127.0.0.1 6881 convocation.mp4.meta downloads
"/mnt/d/mini project/build/file_client" 127.0.0.1 6881 convocation.mp4.meta downloads   # resumes
sha256sum shared/convocation.mp4 downloads/convocation.mp4
```
Result: killed after 21 pieces; resume reused those 21 and fetched 432;
both hashes `076736318da6e9fef984b77a6919005dff2c26ee67250925b1c456d097a3df90`;
`cmp` reported byte-for-byte identical. (A typo — `download` instead of
`downloads` — once sent a run to a different folder, which is why it first
looked like the file was missing.)

---

## Step 5 — One peer program + a tracker

**Added:** `wire.hpp/.cpp` (safe binary encoding), `tcp_service.hpp/.cpp`
(background TCP server, one thread per connection), `tracker.hpp/.cpp`,
`peer.hpp/.cpp`, programs `tracker` and `peer`, `GET_META` message,
`scripts/demo_local.sh`, `docs/PROTOCOL.md`; tests `test_wire`,
`test_tracker`, `test_network`.

**Ideas:**
- `peer` is server and client at once: a server thread seeds, an announce
  thread re-announces every 30 s, the main thread runs the prompt:
  `share <file> | list | get <id or name> | peers | quit`.
- Tracker: `unordered_map`s for peers and files under **one mutex**
  (**[DS]/[OS]**), peers forgotten after 90 s (lazy expiry, **[DAA]**). It
  takes each peer's IP from the connection itself.
- `get`: ask the tracker → fetch `.meta` with GET_META → download pieces →
  start seeding automatically. Falls back to another peer if one fails.
- **[OS]** `TcpService` uses `poll()` (portable; no epoll) so `stop()` never
  hangs.
- Checks: 10 stress runs, **ThreadSanitizer: 0 data races**.

---

## Step 6 — Parallel download from up to 4 peers

**Added:** `download_state.hpp/.cpp` (thread-safe resume state shared by both
downloaders), `parallel_download.hpp/.cpp`, LEAVE message, progress line;
test `test_parallel`.

**Ideas:**
- One worker thread per peer (up to 4), all sharing one piece queue.
- **[DS]/[OS]** the queue is a `std::deque` guarded by a mutex; idle workers
  sleep on a condition variable.
- **[DAA]** scheduling: whoever is free takes the next piece, so faster
  peers naturally do more.
- A failed or corrupted piece goes back to the **front** of the queue; that
  peer is marked bad and its worker switches to a spare peer.
- Progress: `[ 37/453]  8%  piece 36 from 127.0.0.1:7002  11.5 MiB/s`.
- `quit` sends **LEAVE** so others stop seeing the peer at once (accepted
  only from the peer's own IP).

**Tests:** seeder **killed halfway** (real process, SIGKILL), 3 seeders
sharing work, a **corrupted seeder**, at most 4 peers at once, spare replaces
bad peer, all-fail-then-resume, edge cases. Demo: C downloaded 15 pieces from
A and 16 from B. ThreadSanitizer: 0 races.

---

## Step 7 — Automatic discovery with UDP multicast (no tracker)

**Added:** `discovery.hpp/.cpp`, `types.hpp/.cpp`, `LIST_FILES` message,
`tcp_connect` with timeout, `--iface` / `--discovery-port`; test
`test_discovery`. The tracker became optional (`--tracker`).

**Ideas:**
- Every peer joins **239.255.42.99:9099** and sends `HELLO {peer_id, tcp_port}`
  every 3 s; the receiver takes the sender's IP from the packet.
- Peer table: hash map with last-seen time, mutex-protected. Dropped after
  **10 s** of silence (soft state); **BYE** on quit drops it at once.
- Socket options: `SO_REUSEADDR` + `SO_REUSEPORT` (several peers on one
  machine), `IP_MULTICAST_LOOP` (local testing), `IP_MULTICAST_TTL 1`
  (stays on the LAN), `IP_MULTICAST_IF` for `--iface`.
- Every packet is validated; malformed ones are counted and ignored.
- `list`/`get` send LIST_FILES to every discovered peer in parallel and merge
  the answers, then download in parallel as in Step 6.
- Logs: `[E2] discovered peer <id> at <ip>:<port>`,
  `[E2] peer <id> at <ip>:<port> left (BYE)` / `left (silent too long)`.

**Tests:** discovery between 3 real peers, timeout (fake clock and real),
BYE (and spoofed BYE ignored), 14 kinds of malformed packet, `get` with no
tracker running. 10 stress runs, ThreadSanitizer: 0 races.

**Demo:**
```bash
scripts/demo_local.sh             # AFTER: multicast, no tracker
scripts/demo_local.sh --tracker   # BEFORE: with tracker
scripts/demo_local.sh -i          # you drive peer C
```

---

## Step 10 — TCP only: the UDP discovery is replaced by a TCP sweep

All UDP code is gone (multicast group, subnet broadcast, the `P2PD`
datagram format, `IP_PKTINFO` / `IP_RECVDSTADDR` in `platform.*`). Every
discovery message now travels over TCP to the peer's own port.
- **Broadcast → TCP sweep.** TCP cannot broadcast, so a peer probes every host
  of its local subnet(s) (each narrowed to a /24) and 127.0.0.1 on the peer
  port range (`--scan-ports`, default 6881-6890): up to 256 non-blocking
  connects at once, one `poll()`, 300 ms per batch. Each hit gets a
  PEERS_REQ; the request also tells the swept peer about us (mutual
  discovery). At start, then every 30 s. Multicast is gone too: the sweep
  covers both.
- **Keep-alive:** TCP HELLO to every known peer every 3 s (was: UDP HELLO).
- **BYE:** new TCP message `[8][peer_id][tcp_port]`, sent once to every known
  peer on quit, accepted only from the peer's IP.
- CLI: `--discovery-port`, `--no-multicast`, `--no-broadcast` removed;
  `--scan-ports FIRST-LAST` and `--no-sweep` added. "found via" is now
  `sweep` or `connect`.
- Tests: `test_discovery` rewritten (table, BYE, probe, a real 3-peer sweep on
  127.0.0.1); `test_network` / `test_catalog` use the sweep / `--no-sweep`.
  Tests only sweep 127.0.0.1, never the real LAN.

## Git history (the user commits; commands given after each step)

Branch: `feat/cpp-raw-sockets` on `github.com/Mjnishere/p2p-filesharing-miniproject`.

Setup that was done once:
```bash
git config user.name "..." ; git config user.email "..."
git remote add origin https://github.com/Mjnishere/p2p-filesharing-miniproject.git
git fetch origin
git switch -c feat/cpp-raw-sockets
git rebase origin/feat/cpp-raw-sockets     # resolved a .gitignore conflict (kept both)
git push -u origin feat/cpp-raw-sockets    # needs a Personal Access Token with 'repo' scope
```

Notes from the way:
- `git commit` only saves locally; GitHub changes after `git push`.
- GitHub needs a **Personal Access Token**, not the account password; a 403
  means the token lacks write permission (classic token with `repo`, or a
  fine-grained token with Contents: Read and write on this repo).
- Old-project files (`core-cpp/`, `DESIGN.md`, `PRODUCT.md`) were removed from
  this branch only; they remain on `main`.
- To make the repo link open on this branch: Settings → General → Default
  branch → `feat/cpp-raw-sockets`.
- `git add` stages a file's *current* contents, so committing files from an
  older step picks up later edits too.

Commits, in order:
1. Step 1: CMake project skeleton, constants, test runner
2. Step 2: TCP server/client with 4-byte length-prefixed framing
3. Step 3: file_server/file_client, 64 KB streaming, SHA-256, path-traversal checks
4. Remove previous project files; keep only the C++ P2P code
5. Portability: build on Linux (g++) and macOS (clang), per-OS SIGPIPE handling
6. Step 4: 256 KB pieces, .meta files, per-piece verification, pwrite, bitfield resume
7. Step 5: peer (server thread + prompt), temporary tracker, GET_META, demo script
8. Step 6: parallel download from up to 4 peers, shared piece queue, LEAVE on quit
9. Step 7: UDP multicast peer discovery (default), LIST_FILES, tracker now optional
