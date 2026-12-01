# Protocols

Every TCP message travels as one **frame**: a 4-byte big-endian length, then
that many bytes (`src/framing.cpp`). Integers inside messages are
big-endian; strings are a 2-byte length followed by the bytes
(`include/p2p/wire.hpp`). Every reply starts with a status byte: `0` means
OK, anything else is an error followed by a text message.

There are three protocols:

| Protocol | Transport | Purpose | Default? |
|---|---|---|---|
| Discovery | UDP multicast 239.255.42.99:9099 | find peers on the LAN | **yes** |
| Peer | TCP, each peer's own port | file lists, .meta, pieces | yes |
| Tracker | TCP 6969 | central directory of peers and files | only with `--tracker` |

## Discovery protocol (UDP multicast)

Every peer joins the multicast group **239.255.42.99**, UDP port **9099**
(`src/discovery.cpp`). One datagram = one message:

```
[magic "P2PD":4][version=1:u8][type:u8][peer_id:str][tcp_port:u16]
type 1 = HELLO   "I am peer_id, my TCP server is on tcp_port"
type 2 = BYE     "peer_id is shutting down"
```

Rules:
- Each peer sends **HELLO every 3 s**, and immediately when it sees a new
  peer (so discovery takes milliseconds, not 3 s).
- The receiver takes the sender's **IP from the UDP packet** (the IP header),
  not from the message, and records `peer_id → (ip, tcp_port, last seen)`.
- A peer silent for **10 s** is dropped (it crashed or left the network).
- On `quit`, a peer sends **BYE** (twice, because UDP can lose packets); the
  others drop it at once. A BYE is only accepted from the IP the peer was
  seen at, so nobody can remove someone else.
- A peer ignores its own HELLOs (they come back because of `IP_MULTICAST_LOOP`).
- **Every packet is validated**: wrong magic, version or type, wrong length,
  extra bytes, empty or over-long peer_id, characters other than
  `[A-Za-z0-9_-]`, port 0 → ignored and counted as malformed.

Socket setup:

| Option | Why |
|---|---|
| `SO_REUSEADDR` + `SO_REUSEPORT` | several peers on one machine can all bind UDP port 9099; each gets every multicast datagram |
| `IP_ADD_MEMBERSHIP` | join the group (IGMP) on the chosen interface |
| `IP_MULTICAST_LOOP = 1` | our own machine receives what we send, so local test peers see each other |
| `IP_MULTICAST_TTL = 1` | packets never cross a router: discovery stays on the local network |
| `IP_MULTICAST_IF` | with `--iface eth0` (or an IP), send on that interface on multi-homed machines |

Log lines: `[E2] discovered peer <id> at <ip>:<port>`,
`[E2] peer <id> at <ip>:<port> left (BYE)` or `left (silent too long)`.

## Peer protocol (peer ↔ peer, TCP)

Served by every peer on its own port (`--port`, default 6881).

| Message    | Request                                   | OK reply                    |
|------------|-------------------------------------------|-----------------------------|
| PIECE      | `[1][file_id:32][piece_index:u32]`        | `[0][piece bytes]`          |
| GET_META   | `[2][file_id:32]`                         | `[0][.meta file text]`      |
| LIST_FILES | `[3]`                                     | `[0][count:u32]` + count × FileInfo |

`FileInfo = [file_id:32][name:str][size:u64][piece_count:u32]`

Files are named only by their **file ID** (SHA-256 of the whole file), never
by path. A downloader checks the `.meta`'s file ID, every piece's hash as it
arrives, and the whole-file hash at the end.

### list and get without a tracker

`list` sends **LIST_FILES** to every discovered peer at the same time (one
short thread each, 2 s connect timeout so a vanished peer can't stall it),
and merges the answers into `file_id → (info, holders)`. `get` does the same,
picks the file, then downloads exactly as below.

### Parallel download

`get` fetches the `.meta` from one holder, then downloads pieces from up to
**4 holders at once**, one worker thread per peer. The workers share one
queue of missing pieces (a mutex-protected `std::deque`):

1. a free worker takes the next piece from the front of the queue,
2. requests it from its peer, checks its SHA-256, and `pwrite()`s it at
   `index × piece_size`,
3. if the peer disconnects, times out, or sends a piece with the wrong hash,
   the piece goes back to the **front** of the queue, that peer is marked bad,
   and the worker switches to a spare holder (if any).

Faster peers return for more work sooner, so they naturally deliver more
pieces. The download completes as long as one good peer remains; otherwise
the progress is kept and the next `get` resumes.

## Tracker protocol (optional, legacy)

> **Optional.** This was how peers found each other before multicast
> discovery existed. It is kept as `peer --tracker HOST:PORT` to show the
> before/after, and for networks that block multicast. Without `--tracker`,
> no tracker is needed or contacted.

The tracker listens on port 6969 by default. One request and one reply per
connection.

| Message  | Request                                                    | OK reply |
|----------|------------------------------------------------------------|----------|
| ANNOUNCE | `[10][peer_id:str][port:u16][count:u32]` + count × FileInfo | `[0]` |
| LIST     | `[11]`                                                     | `[0][count:u32]` + count × (FileInfo, seeders:u32) |
| LOOKUP   | `[12][file_id:32]`                                         | `[0][count:u32]` + count × (peer_id:str, ip:str, port:u16) |
| PEERS    | `[13]`                                                     | `[0][count:u32]` + count × (peer_id, ip, port, files:u32, seconds_since_seen:u32) |
| LEAVE    | `[14][peer_id:str]`                                        | `[0]` |

Rules: a peer announces when it starts, shares or finishes a download, and
every 30 s; the tracker forgets it after 90 s of silence, or at once on
LEAVE (accepted only from the peer's own IP). The tracker records the IP the
connection came from.

## Running it

```bash
# AFTER (default): no tracker
./build/peer --port 7001 --dir peerA            # share <file> | list | get <id or name> | peers | quit
./build/peer --port 7002 --dir peerB --iface eth0
scripts/demo_local.sh                           # 3 peers, automatic
scripts/demo_local.sh -i                        # same, you drive peer C

# BEFORE: with a tracker
./build/tracker
./build/peer --port 7001 --dir peerA --tracker 127.0.0.1:6969
scripts/demo_local.sh --tracker
```

Multicast must be allowed on the network: most home/office LANs allow it;
some Wi-Fi networks with "client isolation" and most cloud VPCs do not. In
that case use `--tracker`.
