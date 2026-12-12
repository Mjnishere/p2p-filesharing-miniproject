# Protocols

Every TCP message travels as one **frame**: a 4-byte big-endian length, then
that many bytes (`src/framing.cpp`). Integers inside messages are
big-endian; strings are a 2-byte length followed by the bytes
(`include/p2p/wire.hpp`). Every reply starts with a status byte: `0` means
OK, anything else is an error followed by a text message.

There are three protocols:

| Protocol | Transport | Purpose | Default? |
|---|---|---|---|
| Discovery | UDP multicast 239.255.42.99:9099 **and** subnet broadcast (e.g. 192.168.1.255:9099) | find peers on the LAN | **yes** |
| Peer | TCP, each peer's own port | file lists, .meta, pieces, peer lists (PEERS_REQ, HELLO), catalog gossip (CATALOG_DIGEST, CATALOG_UPDATE) | yes |
| Tracker | TCP 6969 | central directory of peers and files | only with `--tracker` |

## Discovery protocol

A peer can be found in three ways. The first two run all the time; the third
is for networks where both are blocked:

| Found via | How | When it helps |
|---|---|---|
| `multicast` | UDP HELLO to group 239.255.42.99:9099 | default; most LANs |
| `broadcast` | the same UDP HELLO to each interface's subnet broadcast address | networks that drop multicast (some Wi-Fi access points, switches with IGMP snooping misconfigured) |
| `connect` | TCP: `--connect ip:port` or `connect ip:port` asks a known peer for its peer table | multicast **and** broadcast blocked, or peers on different subnets |

### UDP: multicast + broadcast

Every peer joins the multicast group **239.255.42.99**, UDP port **9099**
(`src/discovery.cpp`), and also listens for broadcasts on the same port. One
datagram = one message:

```
[magic "P2PD":4][version=1:u8][type:u8][peer_id:str][tcp_port:u16]
type 1 = HELLO   "I am peer_id, my TCP server is on tcp_port"
type 2 = BYE     "peer_id is shutting down"
```

Rules:
- Each peer sends **HELLO every 3 s**, and immediately when it sees a new
  peer (so discovery takes milliseconds, not 3 s).
- **Every HELLO and BYE is sent twice over**: once to the multicast group,
  and once to each subnet broadcast address (`address | ~netmask` of every
  interface that is up, supports broadcast and is not loopback, found with
  `getifaddrs()`; only the `--iface` one if given; /31 and /32 links have
  none).
- **Duplicates are one peer**: the table is keyed by `peer_id`, so the
  second copy only refreshes "last seen". The peer is logged once, with the
  channel whose copy arrived first. Its address is taken only from that
  channel, so copies sent from two local interfaces can't make it flip.
- Multicast or broadcast? The receiver asks the kernel for each datagram's
  **destination address** (`IP_PKTINFO` on Linux, `IP_RECVDSTADDR` on macOS,
  read with `recvmsg()`): 224.0.0.0/4 = multicast, otherwise broadcast.
  `--no-multicast` / `--no-broadcast` switch a channel off for sending and
  receiving.
- The receiver takes the sender's **IP from the UDP packet** (the IP header),
  not from the message, and records `peer_id → (ip, tcp_port, last seen)`.
- A peer silent for **10 s** is dropped (it crashed or left the network).
- On `quit`, a peer sends **BYE** (twice on every channel, because UDP can
  lose packets); the others drop it at once. A BYE is only accepted from the
  IP the peer was seen at, so nobody can remove someone else.
- A peer ignores its own HELLOs (they come back because of `IP_MULTICAST_LOOP`).
- **Every packet is validated**: wrong magic, version or type, wrong length,
  extra bytes, empty or over-long peer_id, characters other than
  `[A-Za-z0-9_-]`, port 0 → ignored and counted as malformed.

Socket setup:

| Option | Why |
|---|---|
| `SO_REUSEADDR` + `SO_REUSEPORT` | several peers on one machine can all bind UDP port 9099; each gets every multicast and broadcast datagram |
| `SO_BROADCAST` | without it the kernel refuses (`EACCES`) to send to a broadcast address |
| `IP_PKTINFO` (Linux) / `IP_RECVDSTADDR` (macOS) | report each datagram's destination address: multicast or broadcast? |
| `IP_ADD_MEMBERSHIP` | join the group (IGMP) on the chosen interface |
| `IP_MULTICAST_LOOP = 1` | our own machine receives what we send, so local test peers see each other |
| `IP_MULTICAST_TTL = 1` | packets never cross a router: discovery stays on the local network |
| `IP_MULTICAST_IF` | with `--iface eth0` (or an IP), send on that interface on multi-homed machines |

### TCP: connect and gossip

For when no UDP gets through. Both messages go to a peer's normal TCP port
(table below) and carry the sender's identity; the receiver takes the
sender's IP from the TCP connection.

1. `--connect ip:port` (at start, may be repeated) or the `connect ip:port`
   command sends **PEERS_REQ** to that peer.
2. It records us (direct contact) and replies with **itself first, then its
   whole peer table**, each entry with its **age** (ms since it last heard
   from that peer).
3. We add everyone, and send a **TCP HELLO** to each newcomer so they learn
   about us too. Result: C that connected only to B also knows A, and A
   knows C.
4. **Every 10 s** (`sync_interval`) we send PEERS_REQ to one **random** known
   peer, so news keeps spreading (gossip) even if a HELLO was lost.
5. **Keep-alive:** every 3 s, a peer we have not heard over UDP for 6 s gets
   a TCP HELLO from us (it probably can't hear our UDP either). On a network
   where multicast works, this sends nothing.
6. If we know nobody at all (e.g. the `--connect` peer was not up yet), the
   `--connect` addresses are retried every 10 s.

Why ages, not "alive" flags: if B said "A is alive" to C and C said it back
to B, a crashed A would never disappear. Instead `last_seen = now - age`, and
only **direct** contact makes an entry fresh, so a dead peer's age grows
everywhere and it times out (10 s) on every peer. A peer that was just
dropped (BYE or timeout) also leaves a **tombstone**: list entries older
than the drop are ignored, so a slightly stale list can't re-add it.

If an entry's IP is `127.x` (a peer on the responder's own machine) and the
requester is remote, the responder sends its own address instead.

Log lines say how each peer was found:
```
[E2] discovered peer <id> at <ip>:<port> via multicast
[E2] discovered peer <id> at <ip>:<port> via broadcast
[E2] discovered peer <id> at <ip>:<port> via connect                 (it contacted us / we contacted it)
[E2] discovered peer <id> at <ip>:<port> via connect (listed by <id>)  (learned from that peer's table)
[E2] connected to <ip>:<port> (peer <id>): learned N new peer(s)
[E2] could not connect to <ip>:<port>: <error> (will retry)
[E2] peer <id> at <ip>:<port> left (BYE)    /    left (silent too long)
```
The `peers` command shows a FOUND VIA column.

## Peer protocol (peer ↔ peer, TCP)

Served by every peer on its own port (`--port`, default 6881).

| Message    | Request                                   | OK reply                    |
|------------|-------------------------------------------|-----------------------------|
| PIECE      | `[1][file_id:32][piece_index:u32]`        | `[0][piece bytes]`          |
| GET_META   | `[2][file_id:32]`                         | `[0][.meta file text]`      |
| LIST_FILES | `[3]`                                     | `[0][count:u32]` + count × FileInfo |
| PEERS_REQ  | `[4][peer_id:str][tcp_port:u16]`          | `[0][count:u32]` + count × `[peer_id:str][ip:str][tcp_port:u16][age_ms:u32]`, first entry = the responder (age 0) |
| HELLO      | `[5][peer_id:str][tcp_port:u16]`          | `[0]` |
| CATALOG_DIGEST | `[6][peer_id:str][tcp_port:u16][count:u32]` + count × DigestItem | `[0][count:u32]` + count × Record + `[wants:u32]` + wants × Key |
| CATALOG_UPDATE | `[7][peer_id:str][tcp_port:u16][count:u32]` + count × Record | `[0]` |

PEERS_REQ and HELLO are answered by `Discovery::handle_tcp`, the catalog
messages by `CatalogService::handle_tcp` (see below), the rest by
`PieceServer`. A PEERS reply is checked strictly (valid ids and IPv4
addresses, port ≠ 0, at most 4096 entries, no extra bytes) or rejected whole.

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

## File catalog gossip (Step 9, engine E3)

`list` asks every peer it knows, every time. The **catalog** instead keeps,
on every peer, a copy of "who has which file" for the **whole network**,
kept up to date by gossip in the background (`src/catalog.cpp`). It also
holds files on peers this peer never talked to.

One catalog **entry** = one (file, holder) pair:

| Field | Meaning |
|---|---|
| file_id, name, size, piece_count | the file (same as FileInfo) |
| holder_id, ip, port | the peer that has it |
| version | set only by the holder: starts at its clock in ms, +1 per new file. **Higher version wins.** |
| age_ms | how long ago the holder itself last vouched for the entry |

Wire types (big-endian, `str` = u16 length + bytes):
```
DigestItem = [file_id:32][holder_id:str][version:u64][age_ms:u32]
Key        = [file_id:32][holder_id:str]
Record     = [file_id:32][name:str][size:u64][piece_count:u32]
             [holder_id:str][ip:str][port:u16][version:u64][age_ms:u32]
```

**Every 2 s** each peer picks **3 random** known peers and, with each, does
one push-pull exchange on one TCP connection:

1. us → them: **CATALOG_DIGEST**, a summary of every entry we have
   (our own files with age 0).
2. them → us: full **Records** we lack or have at an older version, and the
   **Keys** they want from us (they lack them, or ours are newer). Entries
   both have at the same version only get their age refreshed: no full
   record is sent.
3. us → them: **CATALOG_UPDATE** with the records they asked for; reply `[0]`.

Merge rules (`Catalog::merge`):
- higher version replaces; equal version keeps the fresher age; older is ignored;
- entries about ourselves are ignored (we know our own files);
- entries about the **sender itself** take their IP from the TCP connection,
  not from the message (same rule as discovery);
- an entry whose age is ≥ the timeout (**30 s**) is dead news and ignored;
- a holder the receiver knows as `127.x` is rewritten to the sender's own
  address when the receiver is remote (as in PEERS replies).

Removal, without any "delete" message:
- **Peer left** (discovery logs BYE or "silent too long"): all its entries are
  dropped at once and a **tombstone** `holder → time` is kept. Entries for it
  that are not newer than the tombstone are refused, so a slightly stale
  copy on another peer can't bring them back.
- **Holder crashed somewhere far away:** only the holder can make its entries
  young (age 0), so their age grows on every peer and they **expire** after
  30 s everywhere. Same "ages, not alive flags" idea as PEERS_REQ.

Limits, checked before anything is applied (a bad message is rejected
whole with an error status): at most **4096** entries per message and per
catalog, catalog frames at most **2 MiB**, valid peer ids, IPv4 addresses,
port ≠ 0, version ≠ 0, safe file names (≤ 255 bytes, no `/`, no `..`),
`piece_count ≤ size` and zero only for empty files, no truncation, no extra
bytes. A catalog entry is only a hint: `fetch` still checks the `.meta`'s
file ID, every piece hash and the whole-file hash.

Commands:
```
catalog              every file in the catalog, with its holders and their ages (no network round)
fetch <name or id>   download a file found in the catalog, from the holders it lists
```

Log lines:
```
[E3] catalog: learned <name> (<id>) on peer <holder> at <ip>:<port>, from peer <sender>
[E3] catalog: dropped <name> (<id>) on peer <holder> at <ip>:<port> (peer left)
[E3] catalog: dropped <name> (<id>) on peer <holder> at <ip>:<port> (no fresh news)
```

The catalog runs only without `--tracker`.

## Tracker protocol (optional, legacy)

> **Optional.** This was how peers found each other before multicast
> discovery existed. It is kept as `peer --tracker HOST:PORT` to show the
> before/after. (For networks that block multicast, broadcast and `--connect`
> now work without any server.) Without `--tracker`, no tracker is needed
> or contacted.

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
# AFTER (default): no tracker; multicast + broadcast
./build/peer --port 7001 --dir peerA            # share | list | get | peers | connect | quit
./build/peer --port 7002 --dir peerB --iface eth0
./build/peer --port 7003 --dir peerC --no-multicast            # found by broadcast only

# Multicast AND broadcast blocked: point each new peer at any one running peer
./build/peer --port 7001 --dir peerA --no-multicast --no-broadcast
./build/peer --port 7002 --dir peerB --no-multicast --no-broadcast --connect 127.0.0.1:7001
./build/peer --port 7003 --dir peerC --no-multicast --no-broadcast --connect 127.0.0.1:7002   # still finds A
scripts/demo_local.sh                           # 3 peers, automatic
scripts/demo_local.sh -i                        # same, you drive peer C
scripts/demo_catalog.sh                         # Step 9: 5 peers in a chain, catalog gossip, fetch

# BEFORE: with a tracker
./build/tracker
./build/peer --port 7001 --dir peerA --tracker 127.0.0.1:6969
scripts/demo_local.sh --tracker
```

Most home/office LANs allow multicast. Where they don't, broadcast often
still works (same subnet only). Wi-Fi with "client isolation" and most cloud
VPCs block both: then use `--connect ip:port` to any one running peer (or
`--tracker`).
