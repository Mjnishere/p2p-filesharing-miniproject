# P2P File Sharing in C++

A BitTorrent-like peer-to-peer file sharer written from scratch in **C++17**
with plain **POSIX sockets**: no networking or crypto libraries. Peers find
each other on the local network automatically, split files into verified
256 KiB pieces, download from up to 4 peers at once, and resume after a
crash.

Builds and runs on **Linux (g++)** and **macOS (clang)**.

```
peer A ──┐                          ┌── piece 0,4,8… from A
peer B ──┼── TCP sweep + PEERS_REQ ─>│   piece 1,5,9… from B   ──> verified,
peer D ──┘    (no server needed)    └── piece 2,6,…  from D        written in place
```

---

## Contents

1. [Features](#features)
2. [Quick start](#quick-start)
3. [Using the peer](#using-the-peer)
4. [Architecture](#architecture)
5. [Protocols](#protocols)
6. [Concurrency model](#concurrency-model)
7. [Storage and crash safety](#storage-and-crash-safety)
8. [Security design](#security-design)
9. [Portability](#portability)
10. [Testing](#testing)
11. [Project layout](#project-layout)
12. [Core subjects map](#core-subjects-map)
13. [Further documentation](#further-documentation)

---

## Features

| Area | What it does |
|---|---|
| **Discovery** | TCP only, no UDP. By default a **TCP sweep**: every host of the local subnet(s) and 127.0.0.1 is probed on the peer ports (6881-6890) with non-blocking connects, and whatever answers is asked for its peer list. `connect ip:port` + gossip reaches peers on other subnets. An optional central tracker is kept for comparison. |
| **Pieces** | Files are cut into 256 KiB pieces. A `.meta` file (like a `.torrent`) lists the SHA-256 of every piece and of the whole file. |
| **Integrity** | Every piece is hashed when it arrives; the whole file is hashed again before it gets its final name. Our own SHA-256 implementation. |
| **Parallel download** | Up to 4 peers at once, one worker thread each, sharing one queue of missing pieces. Fast peers deliver more; a bad peer is swapped for a spare. |
| **Resume** | Pieces are written straight into place in `<name>.part`; a `<name>.bitfield` records which are done. Kill the program, start again, and only missing pieces are fetched. |
| **Seeding** | Once a download finishes, the peer serves it to others automatically. |
| **Hardening** | Size limits on every message, strict parsing, path-traversal checks, timeouts on every socket, no `SIGPIPE` crashes. See [Security design](#security-design). |

---

## Quick start

Requirements: CMake ≥ 3.16 and a C++17 compiler (g++ 8+ or Apple clang).

```bash
# Build
cmake -S . -B build
cmake --build build -j

# Run all tests
ctest --test-dir build --output-on-failure

# Automatic demo: 3 peers on this machine share and download a file
scripts/demo_local.sh            # TCP sweep discovery (default)
scripts/demo_local.sh -i         # same, but you type the commands for peer C
scripts/demo_local.sh --tracker  # the old way, with a central tracker
```

Run peers by hand (each in its own terminal, each with its own folder):

```bash
./build/peer --port 7001 --dir peerA
./build/peer --port 7002 --dir peerB
./build/peer --port 7003 --dir peerC
```

They find each other within milliseconds. In `peerA`, type
`share somefile.iso`; in `peerC`, type `list`, then `get somefile.iso`.

---

## Using the peer

### Command-line options

| Option | Meaning | Default |
|---|---|---|
| `--port N` | TCP port this peer serves on (`0` = any free port) | `6881` |
| `--dir FOLDER` | folder for shared files, `.meta` files and downloads | `peer-data` |
| `--iface NAME\|IP` | network interface for discovery on multi-homed machines | all |
| `--scan-ports FIRST-LAST` | peer ports the TCP sweep probes on every host (give each peer a port in this range) | `6881-6890` |
| `--no-sweep` | turn the TCP sweep off (only `--connect` / gossip) | on |
| `--connect ip:port` | ask that peer for its peer list at start (repeatable) | — |
| `--tracker host:port` | legacy mode: use a central tracker instead of discovery | off |

### Commands at the prompt

| Command | What happens |
|---|---|
| `share <file>` | hashes the file, writes `<name>.meta`, starts seeding it |
| `list` | asks every known peer for its files (in parallel) and merges the answers |
| `get <file_id \| id prefix \| name>` | downloads the file from up to 4 holders, then seeds it |
| `peers` | known peers, their age, and **how** each was found (sweep / connect) |
| `connect <ip:port>` | join through one known peer (other subnet, or not found by the sweep) |
| `help` / `quit` | help / say goodbye (TCP BYE to every known peer) and exit |

### Other programs

The earlier build steps left small standalone tools, useful for learning and
debugging:

| Program | Purpose |
|---|---|
| `p2p` | `p2p version` / `p2p help` |
| `tcp_server`, `tcp_client <host> <port> <msg>` | echo server/client over length-prefixed framing (step 2) |
| `p2p_meta <file> [out.meta]` | create a `.meta` file |
| `file_server [port] [dir]`, `file_client <host> <port> <file.meta> [dir]` | single-source piece transfer (step 4) |
| `tracker` | the optional central tracker (TCP 6969) |

### Which discovery mode will work on my network?

| Network | Use |
|---|---|
| Home / office LAN, peers on ports 6881-6890 | nothing to do: the TCP sweep finds them |
| Peers on other ports | `--scan-ports FIRST-LAST` covering them (more probes), or `--connect` |
| Client-isolated Wi-Fi, firewalls, different subnets | `--connect ip:port` to any one running peer |

---

## Architecture

### Big picture

Every peer is a **server and a client at the same time**. There is no
central server in the default mode.

```mermaid
flowchart LR
    subgraph PeerProcess["peer process"]
        CLI["Command prompt<br/>(main thread)"]
        P["Peer<br/>(facade)"]
        D["Discovery<br/>sweep thread + gossip"]
        S["TcpService<br/>accept thread +<br/>1 thread / connection"]
        PS["PieceServer<br/>file_id → shared file"]
        DL["download_parallel<br/>≤ 4 worker threads"]
        DS["DownloadState<br/>.part + .bitfield"]
        CLI --> P
        P --> D
        P --> S
        S -->|"type 1-3"| PS
        S -->|"type 4, 5, 8"| D
        P --> DL --> DS
    end
    Net(("LAN"))
    D <-->|"TCP sweep, PEERS_REQ,<br/>HELLO / BYE"| Net
    S <-->|"TCP frames"| Net
    DL -->|"PIECE requests"| Net
```

### Layers

The code is one static library, `p2p_core`, used by every program and every
test, so tests exercise exactly the code the programs run.

```
┌──────────────────────────────────────────────────────────────────┐
│ Programs      peer_main  tracker_main  p2p_meta  file_* tcp_*    │
├──────────────────────────────────────────────────────────────────┤
│ Application   Peer (share / list / get / peers / connect)        │
├──────────────────────────────────────────────────────────────────┤
│ Services      Discovery      TcpService     TrackerState         │
│               PieceServer    download_parallel                   │
├──────────────────────────────────────────────────────────────────┤
│ Data          Metainfo (.meta)  DownloadState  Bitfield  types   │
├──────────────────────────────────────────────────────────────────┤
│ Encoding      framing (4-byte length)   wire (ByteReader/Writer) │
├──────────────────────────────────────────────────────────────────┤
│ System        Socket (RAII)  File (RAII, pread/pwrite)  SHA-256  │
│               platform.hpp (Linux / macOS differences)           │
└──────────────────────────────────────────────────────────────────┘
```

### Module guide

| Module | Files | Responsibility |
|---|---|---|
| Socket | `socket.hpp/.cpp` | RAII, move-only file-descriptor wrapper; `tcp_listen`, `tcp_accept`, `tcp_connect` (with timeout via non-blocking connect + `poll`), send/recv timeouts |
| Framing | `framing.hpp/.cpp` | turns the TCP byte stream into messages: 4-byte big-endian length + body; loops over partial `send`/`recv`; 16 MiB cap |
| Wire | `wire.hpp/.cpp` | `ByteWriter`/`ByteReader`: big-endian integers, length-prefixed strings, bounds-checked reads |
| SHA-256 | `sha256.hpp/.cpp` | own streaming implementation (FIPS 180-4), tested against the standard vectors |
| File I/O | `file_io.hpp/.cpp` | RAII `File`, `pread`/`pwrite`, `ftruncate`, atomic write-then-rename |
| Metainfo | `metainfo.hpp/.cpp` | create, print, parse and **validate** `.meta` files |
| Bitfield | `bitfield.hpp/.cpp` | one bit per piece: which pieces we have |
| DownloadState | `download_state.hpp/.cpp` | owns `.part` + `.bitfield`: resume, verify, store, finish |
| Piece transfer | `piece_transfer.hpp/.cpp` | `PieceServer` (answers PIECE / GET_META / LIST_FILES) and the sequential client |
| Parallel download | `parallel_download.hpp/.cpp` | worker per peer, shared piece queue, bad-peer replacement, progress events |
| TcpService | `tcp_service.hpp/.cpp` | accept thread + one thread per connection, clean `stop()` |
| Discovery | `discovery.hpp/.cpp` | TCP subnet sweep, peer table, TCP PEERS_REQ/HELLO/BYE gossip and keep-alive, tombstones |
| Tracker | `tracker.hpp/.cpp` | optional central directory (ANNOUNCE / LIST / LOOKUP / PEERS / LEAVE) |
| Peer | `peer.hpp/.cpp` | glues everything into one object with simple commands |
| Platform | `platform.hpp/.cpp` | `SIGPIPE` handling and destination-address options per OS |

### Life of a download (`get movie.mkv`)

```mermaid
sequenceDiagram
    participant C as Downloader
    participant A as Peer A
    participant B as Peer B
    Note over C,B: Discovery already filled C's peer table
    par ask everyone
        C->>A: LIST_FILES
        A-->>C: [file_id, name, size, pieces]...
    and
        C->>B: LIST_FILES
        B-->>C: [file_id, name, size, pieces]...
    end
    Note over C: merge by file_id → holders {A, B}<br/>resolve name → file_id
    C->>A: GET_META(file_id)
    A-->>C: .meta text
    Note over C: parse + validate,<br/>check meta.file_id == requested
    par worker for A
        loop until queue empty
            C->>A: PIECE(file_id, i)
            A-->>C: bytes
            Note over C: SHA-256 check → pwrite at i×256 KiB → bitfield
        end
    and worker for B
        loop until queue empty
            C->>B: PIECE(file_id, j)
            B-->>C: bytes
        end
    end
    Note over C: whole-file SHA-256 == file_id?<br/>rename .part → movie.mkv, start seeding
```

### Key design decisions

| Decision | Why |
|---|---|
| **Files are addressed by content hash (`file_id` = SHA-256)**, never by path | two different files can share a name, but not a hash; a peer can't be tricked into serving an arbitrary path |
| **Fixed 256 KiB pieces** | each piece can be fetched, verified and retried independently, from any peer |
| **Length-prefixed framing** | TCP has no message boundaries; a length prefix is the simplest correct fix |
| **Text `.meta` format** | readable with `cat`, easy to debug, strictly validated on load |
| **TCP sweep instead of UDP broadcast/multicast** | one transport for everything; zero configuration on a LAN; `--connect` + gossip for the rest |
| **Soft state with ages** | peers are kept only while they keep saying HELLO; gossip carries *how old* news is, so dead peers can't be kept alive by rumor |
| **Thread per connection** | simple to reason about; connections are few on a LAN (see limitations) |
| **Tracker kept as `--tracker`** | shows the "before" (central) vs "after" (decentralized) design side by side |

---

## Protocols

Full byte-level specification: **[docs/PROTOCOL.md](docs/PROTOCOL.md)**.
Summary:

**TCP frame:** `[length:u32 big-endian][body]`, body ≤ 16 MiB. Inside a body,
integers are big-endian and strings are `[len:u16][bytes]`. Every reply
starts with a status byte (`0` = OK, otherwise an error code + text).

**Peer protocol** (each peer's TCP port, default 6881):

| Type | Message | Request | OK reply |
|---|---|---|---|
| 1 | PIECE | `file_id:32, index:u32` | piece bytes |
| 2 | GET_META | `file_id:32` | `.meta` text |
| 3 | LIST_FILES | — | list of `FileInfo` |
| 4 | PEERS_REQ | `peer_id, tcp_port` | responder + its peer table, each with age in ms |
| 5 | HELLO | `peer_id, tcp_port` | — |
| 8 | BYE | `peer_id, tcp_port` | — (sender dropped at once) |

`FileInfo = [file_id:32][name:str][size:u64][piece_count:u32]`

| Timer / limit | Value |
|---|---|
| TCP sweep | at start, then every 30 s; 127.0.0.1 + local subnets (≤ /24 each, ≤ 1024 hosts) × ports 6881-6890 |
| Sweep probe | ≤ 256 non-blocking connects at once, 300 ms each batch |
| Keep-alive HELLO | to every known peer every 3 s |
| Peer timeout | 10 s of silence |
| Gossip re-sync | one random peer every 10 s |

**`.meta` file:**

```
p2p-meta 1
name hello.txt
size 19
piece_size 262144
piece_count 1
file_id <64 hex: SHA-256 of whole file>
piece 0 <64 hex: SHA-256 of piece 0>
```

---

## Concurrency model

| Thread | Count | Does |
|---|---|---|
| main | 1 | reads commands, runs `share` / `list` / `get` |
| TcpService accept | 1 | `accept()`s connections |
| TcpService connection | 1 per open connection | serves requests on that connection, then exits |
| Discovery | 2 (+ short-lived probe / HELLO threads) | sweep thread: probes the subnets; sync thread: keep-alive HELLOs, expires peers, re-syncs |
| Download workers | ≤ 4 during a `get` | one per source peer |
| `list` helpers | 1 per known peer, short-lived | LIST_FILES with a 2 s connect timeout |
| Tracker announcer | 1, tracker mode only | announces every 30 s |

Shared state and how it is protected:

| State | Protection |
|---|---|
| Piece queue (`std::deque<uint32_t>`) | mutex; a failed piece goes back to the **front** so it is retried first |
| `DownloadState` bitfield + `.bitfield` file | mutex `mu_` |
| `.part` file data | **no lock needed**: each worker `pwrite()`s its own non-overlapping byte range |
| Discovery peer table + tombstones | mutex |
| Set of open connection fds | mutex + condition variable; `stop()` calls `shutdown()` on every fd to wake blocked `recv()`s, then waits until the last thread is gone |

Scheduling is **"free worker takes the next piece"**: no fixed split, so a
fast peer naturally serves more pieces and a slow one never holds up the
others. If a peer times out, disconnects or sends a bad piece, the worker
marks it bad and takes over a spare holder, if there is one.

---

## Storage and crash safety

Everything for one peer lives in its `--dir` folder:

| File | Meaning |
|---|---|
| `movie.mkv` | a complete, verified file (shared) |
| `movie.mkv.meta` | its metainfo |
| `movie.mkv.part` | download in progress, already sized to the full length (sparse) |
| `movie.mkv.bitfield` | which pieces of the `.part` are done, tagged with the `file_id` |

The commit protocol borrows from databases (write-ahead, then commit
record):

1. **Data first:** `pwrite()` the verified piece into `.part`.
2. **Then the commit record:** update the bitfield and save it with
   **write-to-temp + atomic `rename()`**, so the file on disk is always
   either the old or the new version, never half-written.
3. **On restart:** load the bitfield only if its `file_id` matches, and
   **re-hash every piece it claims** before trusting it; bad ones are
   downloaded again.
4. **Finish:** hash the whole `.part`; only if it equals `file_id` is it
   renamed to the final name. A half-finished file never appears under the
   real name.

---

## Security design

This is a LAN-oriented teaching project. The design assumes **every other
peer may be buggy or malicious**, and every byte from the network is
untrusted. The main goals are: *never corrupt or overwrite local files,
never crash, never accept wrong data, never get stuck*.

### Threat model

| In scope (defended) | Out of scope (see limitations) |
|---|---|
| a peer sending corrupted or fake pieces | eavesdropping on the LAN (no encryption) |
| a peer sending a malformed / oversized / truncated message | proving who a peer is (no authentication) |
| a `.meta` that tries to write outside the folder | an attacker who can open thousands of connections |
| a peer that goes silent mid-transfer | attackers on other networks (the sweep only covers local subnets) |
| spoofed or garbage discovery messages | a malicious peer advertising its own fake *file* under a popular name |
| a peer trying to remove another peer (fake BYE / LEAVE) | |
| a crash or power loss during a download | |

### Defenses

**1. Content integrity (the core guarantee)**
- Files are identified by `file_id` = SHA-256 of the whole content.
- The `.meta` is fetched from an untrusted peer, so the client checks that
  its `file_id` equals the one it asked for (`fetch_metainfo`).
- Every piece is checked against its hash in the `.meta` **before** it is
  written. A bad piece costs one re-download, from another peer if possible,
  and the peer that sent it is dropped.
- The whole file is hashed again before the final rename.
- Resume data is re-verified, so a tampered `.part`/`.bitfield` cannot
  smuggle bad data in.

**2. File-system safety**
- `is_safe_filename()`: names from the network must be plain file names: no
  `/`, no `..`, not `.`, not empty, no control characters (NUL, newline).
  Checked when a `.meta` is parsed **and** before `DownloadState` touches the
  disk.
- Peers request data by `(file_id, piece index)`, never by path, so a client
  cannot name an arbitrary file on the server.
- Piece index is range-checked (`BadIndex`), offsets are 64-bit
  (`_FILE_OFFSET_BITS=64`, overflow-safe piece-count math).
- `get` refuses to overwrite an existing different file with the same name.

**3. Parsing and resource limits**

| Limit | Value | Prevents |
|---|---|---|
| TCP frame size | 16 MiB | a fake length making us allocate gigabytes |
| Piece size in `.meta` | ≤ 8 MiB | a piece that cannot fit in a frame |
| Peer ID | 1–64 chars of `[A-Za-z0-9_-]` | log injection, odd characters |
| PEERS reply | ≤ 4096 entries, valid IPv4, port ≠ 0, no trailing bytes, else rejected whole | memory blow-up, poisoned tables |
| Tracker ANNOUNCE | ≤ 100 000 files | memory blow-up |
| Strings | ≤ 65 535 bytes | — |

- `ByteReader` checks every read against the end of the buffer and
  `expect_end()` rejects leftover bytes: truncated or padded messages throw
  instead of reading out of bounds.
- Counts sent by the network are never trusted for pre-allocation.

**4. Availability**
- Every server connection has a 60 s idle timeout, every download socket a
  15 s send/recv timeout, connects have a 2–3 s deadline: a silent peer can't
  hold a thread or freeze a download.
- `SIGPIPE` is disabled (`MSG_NOSIGNAL` on Linux, `SO_NOSIGPIPE` on macOS):
  a peer that hangs up mid-write gives an error, not a dead process.
- `EINTR` is retried.

**5. Discovery hardening**
- Every discovery message is validated (exact length, peer ID, port); bad
  ones get a `BadRequest` reply, are counted and change nothing.
- The sender's IP is taken from the **TCP connection**, never from the
  message body.
- A BYE or LEAVE (tracker) is accepted only from the IP the peer was seen
  at, so one peer cannot evict another.
- The sweep only probes local subnets (each narrowed to a /24, ≤ 1024 hosts)
  and a small port range; a port that answers but is not a peer is ignored
  after 1 s.
- Gossip carries **ages**, and only direct contact refreshes a peer;
  **tombstones** stop stale lists from resurrecting a peer that just left.
- A `127.x` address in a peer table is replaced by the responder's real
  address for remote requesters.

**6. Memory and resource safety (C++)**
- RAII everywhere: `Socket` and `File` close their descriptor in the
  destructor, are move-only, and can't leak or double-close.
- No raw `new`/`delete`; bounds-checked containers; compiled with
  `-Wall -Wextra -Wpedantic`.

### Known limitations

Honest list of what this design does **not** protect against:

| Limitation | Effect | Possible fix |
|---|---|---|
| **No encryption** | anyone on the LAN can see what is transferred | TLS (OpenSSL) or a Noise-style handshake |
| **No peer authentication** | a peer ID is just a random label; anyone can claim any ID | sign HELLOs with a per-peer key pair |
| **Name-based `get` trusts LIST_FILES** | a malicious peer can advertise its own file under a popular name; the download will verify, but against *that* file's hash | get by `file_id` obtained from a trusted source |
| **Thread per connection, no connection cap** | a flood of connections can exhaust threads (DoS) | max-connection limit or a thread pool / `poll`/`kqueue` event loop |
| **No rate limiting** | a peer can request pieces as fast as it likes | token bucket per peer |
| **IPv4 only** | — | add `AF_INET6` |
| **Tracker is unauthenticated** | anyone can announce anything | only meant as a demo |

---

## Portability

| Concern | Linux | macOS |
|---|---|---|
| `SIGPIPE` on a closed socket | `MSG_NOSIGNAL` flag on every send | `SO_NOSIGPIPE` socket option |
| 64-bit file offsets | `_FILE_OFFSET_BITS=64` | default |

All OS differences are isolated in `include/p2p/platform.hpp`. No
Linux-only calls (`epoll`, `sendfile`, …) are used. Every standard header is
included explicitly (libc++ is strict).

---

## Testing

```bash
ctest --test-dir build --output-on-failure
```

Plain C++ tests with a tiny `CHECK` macro (`tests/check.hpp`), no external
framework:

| Test | Covers |
|---|---|
| `basics` | version, constants |
| `framing` | partial sends/receives, size limit, SIGPIPE safety |
| `sha256` | standard test vectors, streaming |
| `bitfield` | set/get, serialization |
| `metainfo` | create/parse, malicious `.meta` (traversal, bad sizes) rejected |
| `pieces` | serve + download, corrupted pieces, resume |
| `wire` | encoding, truncated/padded messages |
| `tracker` | announce / lookup / expiry / LEAVE spoofing |
| `parallel` | multi-peer download, bad peers, spare replacement |
| `discovery` | packet validation, peer table, tombstones, gossip ages |
| `network` | end-to-end peers on localhost |

`scripts/demo_local.sh` is an end-to-end check too: it compares the SHA-256
of every downloaded copy with the original.

---

## Project layout

```
.
├── CMakeLists.txt          build: p2p_core library + programs + tests
├── include/p2p/            public headers (one per module)
├── src/                    implementation + program entry points (*_main.cpp)
├── tests/                  unit and integration tests (CTest)
├── scripts/
│   ├── build.sh            configure + build
│   └── demo_local.sh       3-peer demo, [--tracker] [-i]
└── docs/
    ├── PROTOCOL.md         byte-level protocol specification
    ├── SUBJECTS.md         where each CS subject appears (file:line)
    └── DEVLOG.md           how the project was built, step by step
```

---

## Core subjects map

The code is tagged with the computer-science subjects it demonstrates;
[docs/SUBJECTS.md](docs/SUBJECTS.md) lists every tag with `file:line`.

| Tag | Subject | Examples |
|---|---|---|
| `[CN]` | Computer Networks | TCP framing, byte order, non-blocking connect, parallel TCP subnet sweep, gossip, soft state |
| `[OS]` | Operating Systems | file descriptors, `pread`/`pwrite`, sparse files, atomic `rename`, signals, threads, mutex + condition variable |
| `[DAA]` | Algorithms | SHA-256, self-balancing piece scheduling, random load spreading, gossip |
| `[DS]` | Data Structures | bitfield, deque work queue, hash maps for peers/files, tombstones |
| `[DBMS]` | Databases | write-ahead + commit record, crash recovery by re-verification |
| `[OOP]` | Object-Oriented Programming | RAII, move-only types, encapsulation, composition |

---

## Further documentation

- **[docs/PROTOCOL.md](docs/PROTOCOL.md)**: every message, byte by byte, and all discovery rules
- **[docs/SUBJECTS.md](docs/SUBJECTS.md)**: subject tags → `file:line`
- **[docs/DEVLOG.md](docs/DEVLOG.md)**: the build history, step 1 to step 8
