# Protocols

Every message travels as one **frame**: a 4-byte big-endian length, then
that many bytes (`src/framing.cpp`). Integers inside messages are
big-endian; strings are a 2-byte length followed by the bytes
(`include/p2p/wire.hpp`). Every reply starts with a status byte: `0` means
OK, anything else is an error followed by a text message.

## Peer protocol (peer ↔ peer)

Served by every peer on its own port (`--port`, default 6881).

| Message  | Request                                   | OK reply                    |
|----------|-------------------------------------------|-----------------------------|
| PIECE    | `[1][file_id:32][piece_index:u32]`        | `[0][piece bytes]`          |
| GET_META | `[2][file_id:32]`                         | `[0][.meta file text]`      |

Files are named only by their **file ID** (SHA-256 of the whole file), never
by path. A downloader checks the `.meta`'s file ID, every piece's hash as it
arrives, and the whole-file hash at the end.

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

## Tracker protocol (peer ↔ tracker)

> **⚠ TEMPORARY.** The tracker is a stop-gap so peers can find each other
> while the rest of the system is built. A later step **replaces it with
> UDP multicast discovery**, where peers on the local network announce
> themselves directly and no central server is needed. Code that talks to
> the tracker is kept in `tracker.hpp/.cpp` and `Peer::announce_now / list /
> peers / get`, so it can be swapped out in one place.

The tracker listens on port 6969 by default. One request and one reply per
connection.

| Message  | Request                                                    | OK reply |
|----------|------------------------------------------------------------|----------|
| ANNOUNCE | `[10][peer_id:str][port:u16][count:u32]` + count × FileInfo | `[0]` |
| LIST     | `[11]`                                                     | `[0][count:u32]` + count × (FileInfo, seeders:u32) |
| LOOKUP   | `[12][file_id:32]`                                         | `[0][count:u32]` + count × (peer_id:str, ip:str, port:u16) |
| PEERS    | `[13]`                                                     | `[0][count:u32]` + count × (peer_id, ip, port, files:u32, seconds_since_seen:u32) |
| LEAVE    | `[14][peer_id:str]`                                        | `[0]` |

`FileInfo = [file_id:32][name:str][size:u64][piece_count:u32]`

Rules:
- A peer announces **when it starts**, **when it shares or finishes
  downloading a file**, and **every 30 s**. Each announce carries the peer's
  complete file list and replaces the previous one.
- The tracker **forgets a peer after 90 s** without an announce, and forgets a
  file once no live peer has it.
- On a clean `quit` a peer sends **LEAVE**, and the tracker forgets it at
  once. LEAVE is only accepted from the IP the peer announced from, so nobody
  can remove someone else's peer. A crashed peer sends nothing and is dropped
  by the 90 s timeout; downloaders that try it in the meantime just move on
  to another peer.
- The peer's **IP** is not sent by the peer: the tracker records the address
  the connection came from (a peer often can't know its own public address).
- `peer_id` is 16 random hex characters chosen at startup, so a peer can
  recognise (and skip) itself in lookup results.

## Running it

```bash
./build/tracker                       # port 6969, 90 s timeout
./build/peer --port 7001 --dir peerA  # then: share <file> | list | get <id or name> | peers | quit
scripts/demo_local.sh                 # 1 tracker + 3 peers, automatic
scripts/demo_local.sh -i              # same, you drive peer C
```
