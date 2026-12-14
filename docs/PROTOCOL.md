# Protocols

Every TCP message travels as one **frame**: a 4-byte big-endian length, then
that many bytes (`src/framing.cpp`). Integers inside messages are
big-endian; strings are a 2-byte length followed by the bytes
(`include/p2p/wire.hpp`). Every reply starts with a status byte: `0` means
OK, anything else is an error followed by a text message.

There are three protocols:

| Protocol | Transport | Purpose | Default? |
|---|---|---|---|
| Discovery | TCP: a sweep of the local subnets on the peer ports (default 6881-6890), then PEERS_REQ / HELLO / BYE on each peer's own port | find peers on the LAN | **yes** |
| Peer | TCP, each peer's own port | file lists, .meta, pieces, peer lists (PEERS_REQ, HELLO, BYE), catalog gossip (CATALOG_DIGEST, CATALOG_UPDATE) | yes |
| Tracker | TCP 6969 | central directory of peers and files | only with `--tracker` |

## Discovery protocol

Everything is TCP: the project uses no UDP at all. A peer can be found in
two ways:

| Found via | How | When it helps |
|---|---|---|
| `sweep` | TCP connect to every host of the local subnet(s) and 127.0.0.1 on the peer port range, then PEERS_REQ to whatever answers | default; any LAN where peers can open TCP connections to each other |
| `connect` | `--connect ip:port` or `connect ip:port` asks a known peer for its peer table; also the label for a peer that contacted **us** | peers on different subnets, outside the scanned ports, or with `--no-sweep` |

### TCP sweep (replaces UDP multicast and broadcast)

TCP has no broadcast: a connection always has exactly one other end. So a
peer "broadcasts" by knocking on every door itself (`src/discovery.cpp`):

1. **Targets.** `127.0.0.1` first (peers on this machine), then every host
   address of each IPv4 interface that is up and not loopback, found with
   `getifaddrs()`: network+1 .. broadcast−1 (192.168.1.23/24 → 192.168.1.1 ..
   192.168.1.254, without .23 itself). Subnets bigger than /24 are narrowed
   to our own /24; /31 and /32 links are skipped; at most 1024 hosts. With
   `--iface` only that interface. Each host is probed on every port of the
   scan range (`--scan-ports`, default **6881-6890**), minus our own port and
   peers we already know.
2. **Probe.** Up to 256 **non-blocking `connect()`s** are started at once and
   one `poll()` waits for all of them, at most 300 ms. A finished handshake
   (`SO_ERROR == 0`) means something listens there; refused or still pending
   means nobody. A /24 × 10 ports ≈ 2,540 probes ≈ 10 batches ≈ 3 s; the hits
   of each batch are asked right away, so nearby peers appear in milliseconds.
3. **Ask.** Every address that accepted gets a **PEERS_REQ** (below). A real
   peer answers with itself and its table; anything else (another program
   on that port) gives no valid reply within 1 s and is ignored.
4. **Mutual.** The PEERS_REQ tells the swept peer about us, so a newcomer's
   single sweep connects it to everyone, and everyone to it.
5. The sweep runs at start and again every **30 s** (`sweep_interval`) to
   heal splits; known peers are kept alive by HELLOs, not by sweeping.

The address of a peer is the one we reached it at. A peer on our own machine
answers both on 127.0.0.1 and on our LAN address: still one peer (keyed by
`peer_id`), and a sweep hit never changes a known address, so it can't flip.

### TCP: connect, gossip, keep-alive, BYE

All three messages go to a peer's normal TCP port (table below) and carry
the sender's identity; the receiver takes the sender's IP from the TCP
connection, never from the message.

1. `--connect ip:port` (at start, may be repeated) or the `connect ip:port`
   command sends **PEERS_REQ** to that peer.
2. It records us (direct contact) and replies with **itself first, then its
   whole peer table**, each entry with its **age** (ms since it last heard
   from that peer).
3. We add everyone, and send a **TCP HELLO** to each newcomer so they learn
   about us too. Result: C that connected only to B also knows A, and A
   knows C.
4. **Every 10 s** (`sync_interval`) we send PEERS_REQ to one **random** known
   peer, so news keeps spreading (gossip) between sweeps.
5. **Keep-alive:** every 3 s (`hello_interval`) each peer sends a TCP HELLO
   to every peer it knows. A peer silent for **10 s** is dropped.
6. **BYE:** on `quit`, a peer sends a TCP **BYE** to every peer it knows; they
   drop it at once. A BYE is only accepted from the IP the peer is known at
   (or last contacted us from), so nobody can remove someone else. One copy
   is enough: TCP confirms delivery with the reply.
7. If we know nobody at all (e.g. the `--connect` peer was not up yet), the
   `--connect` addresses are retried every 10 s.
8. **Every message is validated**: truncated, extra bytes, empty or
   over-long peer_id, characters other than `[A-Za-z0-9_-]`, port 0 →
   `BadRequest` reply, counted as malformed, table unchanged.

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
[E2] discovered peer <id> at <ip>:<port> via sweep                   (our sweep reached it)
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
| BYE        | `[8][peer_id:str][tcp_port:u16]`          | `[0]` (the sender is dropped at once) |
| CATALOG_DIGEST | `[6][peer_id:str][tcp_port:u16][count:u32]` + count × DigestItem | `[0][count:u32]` + count × Record + `[wants:u32]` + wants × Key |
| CATALOG_UPDATE | `[7][peer_id:str][tcp_port:u16][count:u32]` + count × Record | `[0]` |

PEERS_REQ, HELLO and BYE are answered by `Discovery::handle_tcp`, the catalog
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

> **Optional.** This was how peers found each other before automatic
> discovery existed. It is kept as `peer --tracker HOST:PORT` to show the
> before/after. (The TCP sweep and `--connect` now work without any
> server.) Without `--tracker`, no tracker is needed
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
# AFTER (default): no tracker; TCP sweep on ports 6881-6890
./build/peer --port 6881 --dir peerA            # share | list | get | peers | connect | quit
./build/peer --port 6882 --dir peerB --iface eth0
./build/peer --port 7003 --dir peerC --scan-ports 6881-7003     # wider range (more probes)

# Sweep off: point each new peer at any one running peer
./build/peer --port 7001 --dir peerA --no-sweep
./build/peer --port 7002 --dir peerB --no-sweep --connect 127.0.0.1:7001
./build/peer --port 7003 --dir peerC --no-sweep --connect 127.0.0.1:7002   # still finds A
scripts/demo_local.sh                           # 3 peers, automatic
scripts/demo_local.sh -i                        # same, you drive peer C
scripts/demo_catalog.sh                         # Step 9: 5 peers in a chain, catalog gossip, fetch

# BEFORE: with a tracker
./build/tracker
./build/peer --port 7001 --dir peerA --tracker 127.0.0.1:6969
scripts/demo_local.sh --tracker
```

The sweep finds every peer on the same subnet(s) whose port is inside the
scanned range, as long as TCP connections between peers are allowed (Wi-Fi
"client isolation" and strict host firewalls block them). For peers on other
subnets, or outside the range, use `--connect ip:port` to any one running
peer (or `--tracker`).
