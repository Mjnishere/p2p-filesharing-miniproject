#!/usr/bin/env bash
# demo_local.sh: 3 peers on this machine, each with its own port and folder.
#
#   scripts/demo_local.sh             AFTER: peers find each other by a TCP
#                                     sweep. No tracker process at all.
#   scripts/demo_local.sh --tracker   BEFORE: the old way, with a tracker.
#   add -i                            you drive peer C at a prompt.
#
# Scenario: A shares a file, B downloads it from A, C downloads it from A
# and B in parallel, A quits and the others drop it at once. Every copy's
# SHA-256 is checked, then everything is stopped.
#
# Ports can be changed: PORT_A=8001 PORT_B=8002 PORT_C=8003 scripts/demo_local.sh
# Works with Linux bash and the bash 3.2 that ships with macOS.

set -euo pipefail
trap '' PIPE  # writing to a peer that already quit must not kill this script

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/build"
DEMO="${TMPDIR:-/tmp}/p2p-demo"
TRACKER_PORT="${TRACKER_PORT:-6969}"
PORT_A="${PORT_A:-7001}"
PORT_B="${PORT_B:-7002}"
PORT_C="${PORT_C:-7003}"
INTERACTIVE=0
USE_TRACKER=0
for arg in "$@"; do
    case "$arg" in
        -i) INTERACTIVE=1 ;;
        --tracker) USE_TRACKER=1 ;;
        *) echo "Usage: $0 [--tracker] [-i]"; exit 1 ;;
    esac
done

step() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }

# Send a command line to a peer through its input pipe (fd 3, 4 or 5).
cmd() {
    local fd="$1"
    shift
    printf '%s\n' "$*" >&"$fd"
}

# Wait until pattern $2 appears at least $3 times (default 1) in log $1.
wait_for() {
    local i want="${3:-1}"
    for i in $(seq 1 150); do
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

PIDS=()
cleanup() {
    for fd in 3 4 5; do { printf 'quit\n' >&"$fd"; } 2>/dev/null || true; done
    sleep 0.5
    kill ${PIDS[@]+"${PIDS[@]}"} 2>/dev/null || true
    wait 2>/dev/null || true
}
trap cleanup EXIT

if [ "$USE_TRACKER" = 1 ]; then
    MODE_ARGS=(--tracker "127.0.0.1:$TRACKER_PORT")
    MODE_NAME="BEFORE: tracker on port $TRACKER_PORT"
else
    # The sweep probes every port from the lowest to the highest peer port.
    LO=$PORT_A; HI=$PORT_A
    for p in "$PORT_B" "$PORT_C"; do
        [ "$p" -lt "$LO" ] && LO=$p
        [ "$p" -gt "$HI" ] && HI=$p
    done
    MODE_ARGS=(--scan-ports "$LO-$HI")
    MODE_NAME="AFTER: TCP sweep discovery on ports $LO-$HI, no tracker"
fi

step "Building"
cmake -S "$ROOT" -B "$BIN" >/dev/null
cmake --build "$BIN" --target tracker peer -j >/dev/null

step "Mode: $MODE_NAME"
rm -rf "$DEMO"
mkdir -p "$DEMO/peerA" "$DEMO/peerB" "$DEMO/peerC"
head -c 8000000 /dev/urandom > "$DEMO/sample.bin"   # 8 MB = 31 pieces
echo "Created sample.bin (8 MB) outside every peer's folder, in $DEMO"

if [ "$USE_TRACKER" = 1 ]; then
    step "Starting tracker on port $TRACKER_PORT"
    "$BIN/tracker" "$TRACKER_PORT" > "$DEMO/tracker.log" 2>&1 &
    PIDS+=($!)
    wait_for "$DEMO/tracker.log" "Tracker listening"
fi

# A peer reads its commands from a named pipe (FIFO); we keep the pipe open
# on a file descriptor and write commands into it.
start_peer() {  # name port
    mkfifo "$DEMO/$1.in"
    "$BIN/peer" --port "$2" --dir "$DEMO/$1" "${MODE_ARGS[@]}" \
        < "$DEMO/$1.in" > "$DEMO/$1.log" 2>&1 &
    PIDS+=($!)
}

step "Starting peer A (port $PORT_A) and peer B (port $PORT_B)"
start_peer peerA "$PORT_A"
exec 3> "$DEMO/peerA.in"
start_peer peerB "$PORT_B"
exec 4> "$DEMO/peerB.in"
wait_for "$DEMO/peerA.log" "Type 'help'"
wait_for "$DEMO/peerB.log" "Type 'help'"
if [ "$USE_TRACKER" = 0 ]; then
    wait_for "$DEMO/peerB.log" "\[E2\] discovered peer"
    grep "\[E2\]" "$DEMO/peerB.log"
fi

step "Peer A: share sample.bin"
cmd 3 "share $DEMO/sample.bin"
wait_for "$DEMO/peerA.log" "Sharing sample.bin"

step "Peer B: list, then get sample.bin"
cmd 4 "list"
wait_for "$DEMO/peerB.log" "SEEDERS"
cmd 4 "get sample.bin"
wait_for "$DEMO/peerB.log" "Saved to"
echo "B downloaded it and is now seeding it too"

if [ "$INTERACTIVE" = 1 ]; then
    step "Your turn: you are peer C (port $PORT_C)"
    echo "A and B are running in the background. Try:"
    echo "  peers    list    get sample.bin    quit"
    echo "Logs: $DEMO/*.log"
    "$BIN/peer" --port "$PORT_C" --dir "$DEMO/peerC" "${MODE_ARGS[@]}"
    exit 0
fi

step "Starting peer C (port $PORT_C)"
start_peer peerC "$PORT_C"
exec 5> "$DEMO/peerC.in"
wait_for "$DEMO/peerC.log" "Type 'help'"
if [ "$USE_TRACKER" = 0 ]; then
    wait_for "$DEMO/peerC.log" "\[E2\] discovered peer" 2
    grep "\[E2\]" "$DEMO/peerC.log"
fi
cmd 5 "peers"
wait_for "$DEMO/peerC.log" "LAST SEEN"

step "Peer C: get sample.bin from A and B at the same time"
cmd 5 "get sample.bin"
wait_for "$DEMO/peerC.log" "Saved to"
grep -A1 "Saved to" "$DEMO/peerC.log"
cmd 5 "list"
wait_for "$DEMO/peerC.log" "you have it"

if [ "$USE_TRACKER" = 1 ]; then
    step "Peer A quits: it sends LEAVE, so the tracker forgets it immediately"
    cmd 3 "quit"
    wait_for "$DEMO/tracker.log" "LEAVE from"
else
    step "Peer A quits: it sends a TCP BYE to B and C, so they drop it immediately"
    cmd 3 "quit"
    wait_for "$DEMO/peerC.log" "left (BYE)"
    grep "left (BYE)" "$DEMO/peerB.log" "$DEMO/peerC.log" || true
fi
cmd 5 "peers"
wait_for "$DEMO/peerC.log" "LAST SEEN" 2
grep -A3 "LAST SEEN" "$DEMO/peerC.log" | tail -3

step "Checking SHA-256 of every copy"
ORIG="$(sha "$DEMO/sample.bin")"
OK=1
for f in "$DEMO/peerB/sample.bin" "$DEMO/peerC/sample.bin"; do
    H="$(sha "$f")"
    if [ "$H" = "$ORIG" ]; then echo "MATCH     $f"; else echo "MISMATCH  $f"; OK=0; fi
done

LOGS="peerA peerB peerC"
[ "$USE_TRACKER" = 1 ] && LOGS="tracker $LOGS"
for name in $LOGS; do
    step "$name log"
    cat "$DEMO/$name.log"
done

[ "$OK" = 1 ] && step "Demo passed ($MODE_NAME): all copies identical ($ORIG)" || { step "Demo FAILED"; exit 1; }
