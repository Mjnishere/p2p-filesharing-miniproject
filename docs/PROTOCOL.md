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

`FileInfo = [file_id:32][name:str][size:u64][piece_count:u32]`

Rules:
- A peer announces **when it starts**, **when it shares or finishes
  downloading a file**, and **every 30 s**. Each announce carries the peer's
  complete file list and replaces the previous one.
- The tracker **forgets a peer after 90 s** without an announce, and forgets a
  file once no live peer has it.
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
