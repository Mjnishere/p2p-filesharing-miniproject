#!/usr/bin/env bash
# demo_catalog.sh: Step 9, the gossiped file catalog, with 5 peers on this
# machine.
#
# The peers are started in a CHAIN, with multicast and broadcast switched
# off, so each one is only told about the previous one:
#
#     A <- B <- C <- D <- E        (E is given only D's address)
#
# Scenario:
#   1. A shares sample.bin.
#   2. E's catalog lists it. It came by catalog gossip: E never sends
#      LIST_FILES to anyone. (Peer-list gossip from Step 8 also tells E
#      A's address soon, so the entry may arrive from A itself or from any
#      other peer; the log line says which. tests/test_catalog.cpp has a
#      strict 5-peer line where E never exchanges anything with A.)
#   3. C crashes (kill -9). E's catalog still lists the file on A.
#   4. E downloads it by name with "fetch", using only its catalog.
#   5. Every copy's SHA-256 is checked, then everything is stopped.
#
# Ports can be changed: BASE_PORT=8001 scripts/demo_catalog.sh
# Works with Linux bash and the bash 3.2 that ships with macOS.

set -euo pipefail
trap '' PIPE

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/build"
DEMO="${TMPDIR:-/tmp}/p2p-catalog-demo"
BASE_PORT="${BASE_PORT:-7101}"
NAMES="A B C D E"

step() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }

wait_for() {  # log pattern [count] [seconds]
    local i want="${3:-1}" secs="${4:-20}"
    for i in $(seq 1 $((secs * 10))); do
        [ "$(grep -c -- "$2" "$1" 2>/dev/null || true)" -ge "$want" ] && return 0
        sleep 0.1
    done
    echo "Timed out waiting for \"$2\" in $1. Last lines:"
    tail -20 "$1" || true
    exit 1
}

sha() {
    if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d' ' -f1
    else shasum -a 256 "$1" | cut -d' ' -f1; fi
}

port_of() {  # A -> BASE_PORT, B -> BASE_PORT+1, ...
    local i=0 n
    for n in $NAMES; do
        [ "$n" = "$1" ] && { echo $((BASE_PORT + i)); return; }
        i=$((i + 1))
    done
}

fd_of() {  # A -> 3, B -> 4, ... E -> 7
    local i=3 n
    for n in $NAMES; do
        [ "$n" = "$1" ] && { echo $i; return; }
        i=$((i + 1))
    done
}

cmd() {  # peer-name command...
    local fd
    fd="$(fd_of "$1")"
    shift
    printf '%s\n' "$*" >&"$fd"
}

PIDS=""
cleanup() {
    for n in $NAMES; do { cmd "$n" quit; } 2>/dev/null || true; done
    sleep 0.5
    for p in $PIDS; do kill "$p" 2>/dev/null || true; done
    wait 2>/dev/null || true
}
trap cleanup EXIT

step "Building"
cmake -S "$ROOT" -B "$BIN" >/dev/null
cmake --build "$BIN" --target peer -j >/dev/null

rm -rf "$DEMO"
mkdir -p "$DEMO"
head -c 3000000 /dev/urandom > "$DEMO/sample.bin"   # 3 MB = 12 pieces
echo "Created sample.bin (3 MB) in $DEMO"

PREV=""
for n in $NAMES; do
    mkdir -p "$DEMO/peer$n"
    mkfifo "$DEMO/peer$n.in"
    CONNECT=""
    [ -n "$PREV" ] && CONNECT="--connect 127.0.0.1:$(port_of "$PREV")"
    # shellcheck disable=SC2086
    "$BIN/peer" --port "$(port_of "$n")" --dir "$DEMO/peer$n" --no-multicast --no-broadcast $CONNECT \
        < "$DEMO/peer$n.in" > "$DEMO/peer$n.log" 2>&1 &
    eval "PID_$n=$!"
    PIDS="$PIDS $!"
    eval "exec $(fd_of "$n")> \"$DEMO/peer$n.in\""
    wait_for "$DEMO/peer$n.log" "Type 'help'"
    echo "peer $n on port $(port_of "$n")${PREV:+, told only about peer $PREV}"
    PREV="$n"
done

step "Peer A: share sample.bin"
cmd A "share $DEMO/sample.bin"
wait_for "$DEMO/peerA.log" "Sharing sample.bin"

step "Peer E: wait until the catalog gossip brings A's file"
wait_for "$DEMO/peerE.log" "\[E3\] catalog: learned sample.bin"
grep "\[E3\]" "$DEMO/peerE.log"
cmd E "catalog"
wait_for "$DEMO/peerE.log" "HOLDERS"
grep -A2 "^Catalog:" "$DEMO/peerE.log" | tail -3

step "Peer C crashes (kill -9: no goodbye at all)"
{ kill -9 "$PID_C"; wait "$PID_C"; } 2>/dev/null || true
echo "Waiting for the others to notice (10 s discovery timeout) ..."
wait_for "$DEMO/peerE.log" "left (silent too long)" 1 30
cmd E "catalog"
wait_for "$DEMO/peerE.log" "HOLDERS" 2
echo "E's catalog after C crashed:"
grep -A2 "^Catalog:" "$DEMO/peerE.log" | tail -3

step "Peer E: fetch sample.bin by name, using only its catalog"
cmd E "fetch sample.bin"
wait_for "$DEMO/peerE.log" "Saved to"
grep -A1 "Saved to" "$DEMO/peerE.log"

step "Peer B: catalog now lists two holders (A and E)"
sleep 5   # a couple of gossip rounds
cmd B "catalog"
wait_for "$DEMO/peerB.log" "HOLDERS"
grep -A2 "^Catalog:" "$DEMO/peerB.log" | tail -3

step "Checking SHA-256"
ORIG="$(sha "$DEMO/sample.bin")"
H="$(sha "$DEMO/peerE/sample.bin")"
if [ "$H" = "$ORIG" ]; then echo "MATCH     $DEMO/peerE/sample.bin"; else echo "MISMATCH"; exit 1; fi

echo
echo "Full logs: $DEMO/peer{A,B,C,D,E}.log"
step "Demo passed: E (given only D's address) found sample.bin in its catalog and downloaded it"
