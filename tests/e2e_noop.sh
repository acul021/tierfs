#!/usr/bin/env bash
# End-to-end test with a real FUSE mount: operations that change no file
# data cause no data work (no upload, no fetch, no dirty mark, no new
# write time). The syscalls and checks are in tests/e2e_noop.py.
#
# Needs /dev/fuse, fusermount3, curl, python3 and coreutils 9 or later.
# Runs as a normal user. L2 is a local directory with encrypt = true.
#
#   tests/e2e_noop.sh                      build the binary with cargo, test
#   TIERFS_BIN=/path/to/tierfs tests/e2e_noop.sh   use an existing binary
#   E2E_KEEP=1 tests/e2e_noop.sh           keep the work dir on success
#   E2E_KNOWN_BUGS=1 tests/e2e_noop.sh     also run operations marked as known bugs
#
# Files in five states, one file per state and operation:
#   ev  /a    tiered, clean, evicted (only in L2)
#   pu  /in   pinned with upload_early, uploaded, chunk 0 punched
#   cl  /a    tiered, clean, in L1 and L2
#   pd  /pin  pinned, dirty, never uploaded
#   fr  /a    tiered, dirty, inside upload_delay
#
# Mounts:
#   1. write the ev and pu files, wait until they are uploaded
#   2. min_free above the disk size: the ev files are evicted, chunk 0 of
#      the pu files punched
#   3. write the cl files (wait for the upload) and the pd files, run the
#      operations on ev, pu, cl, pd, wait for the workers, check
#   4. upload_delay = 1h: write the fr files, run the operations, check
#
# The mount is always unmounted on exit, also on failure.

set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=$(mktemp -d "${TMPDIR:-/tmp}/tierfs-e2e-noop.XXXXXX")
MNT="$WORK/mnt"
L1="$WORK/l1"
L2="$WORK/l2"
CFG="$WORK/config.toml"
LOG="$WORK/tierfs.log"
DB="$WORK/meta.sqlite"
PORT=$((20000 + RANDOM % 20000))
PID=""
PY=(python3 "$ROOT/tests/e2e_noop.py")

say() { printf '\n== %s\n' "$*"; }
fail() {
    printf 'FAIL: %s\n' "$*" >&2
    if [ -f "$LOG" ]; then
        printf -- '--- last lines of %s ---\n' "$LOG" >&2
        tail -n 40 "$LOG" >&2 || true
    fi
    exit 1
}

cleanup() {
    local rc=$?
    set +e
    if mountpoint -q "$MNT" 2>/dev/null; then
        if [ -n "$PID" ] && kill -0 "$PID" 2>/dev/null; then
            kill -TERM "$PID"
            for _ in $(seq 50); do
                mountpoint -q "$MNT" || break
                sleep 0.1
            done
        fi
        mountpoint -q "$MNT" && fusermount3 -u -z "$MNT"
    fi
    if [ -n "$PID" ] && kill -0 "$PID" 2>/dev/null; then
        kill -KILL "$PID"
    fi
    [ -n "$PID" ] && wait "$PID" 2>/dev/null
    if [ "$rc" -eq 0 ] && [ -z "${E2E_KEEP:-}" ]; then
        rm -rf "$WORK"
    else
        echo "work dir kept for inspection: $WORK" >&2
    fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if [ -z "${TIERFS_BIN:-}" ]; then
    say "building tierfs"
    (cd "$ROOT" && cargo build -q -p tierfs-bin)
    TIERFS_BIN="${CARGO_TARGET_DIR:-$ROOT/target}/debug/tierfs"
    case "$TIERFS_BIN" in /*) ;; *) TIERFS_BIN="$ROOT/$TIERFS_BIN" ;; esac
fi
[ -x "$TIERFS_BIN" ] || fail "no binary at $TIERFS_BIN"

mkdir -p "$MNT" "$L1" "$L2"
# Desktop file indexers skip directories with this file. Their reads of
# the test files would count as reads of the application.
touch "$WORK/.nomedia" "$WORK/.trackerignore"
head -c 32 /dev/urandom >"$WORK/l2.key"
chmod 600 "$WORK/l2.key"

# $1: min_free, $2: upload_delay
write_config() {
    MIN_FREE=$1
    UPLOAD_DELAY=$2
    cat >"$CFG" <<EOC
mountpoint = "$MNT"
db = "$DB"
default_policy = "tiered"
metrics_listen = "127.0.0.1:$PORT"

[l1]
path = "$L1"
min_free = "$1"
target_free = "$1"

[l2]
path = "$L2"
encrypt = true
key_file = "$WORK/l2.key"

[tiering]
upload_delay = "$2"
upload_workers = 1
fetch_workers = 1
evict_interval = "1s"
# Reads of evicted files are served from L2 and never admitted. No whole
# fetches on reads and the read cache on (the defaults): one read of a
# chunk keeps nothing in L1.
episode_gap = "1s"
admit_window = "1s"
admit_bytes = "1000T"
chunk_quiet = "1s"

[[rule]]
path = "/pin"
policy = "pinned"

[[rule]]
path = "/in"
policy = "pinned"
upload_early = true
EOC
}

start() {
    local attempt
    for attempt in 1 2 3 4 5; do
        local mark
        mark=$(wc -l 2>/dev/null <"$LOG" || echo 0)
        RUST_LOG=${RUST_LOG:-info} "$TIERFS_BIN" --config "$CFG" >>"$LOG" 2>&1 &
        PID=$!
        for _ in $(seq 100); do
            mountpoint -q "$MNT" && return 0
            kill -0 "$PID" 2>/dev/null || break
            sleep 0.1
        done
        if kill -0 "$PID" 2>/dev/null; then
            fail "mount did not appear"
        fi
        wait "$PID" 2>/dev/null || true
        PID=""
        if tail -n +"$((mark + 1))" "$LOG" | grep -q -i "address already in use"; then
            PORT=$((20000 + RANDOM % 20000))
            echo "metrics port taken, retrying with $PORT (attempt $attempt)"
            write_config "$MIN_FREE" "$UPLOAD_DELAY"
            continue
        fi
        fail "tierfs exited during mount"
    done
    fail "no free metrics port found"
}

stop() {
    kill -TERM "$PID"
    local rc=0
    wait "$PID" || rc=$?
    PID=""
    [ "$rc" -eq 0 ] || fail "tierfs exited with $rc"
    mountpoint -q "$MNT" && fail "still mounted after SIGTERM"
    return 0
}

URL() { echo "http://127.0.0.1:$PORT/metrics"; }

say "1. write the evicted and punched files, wait for the uploads"
write_config 0 1s
start
mkdir "$MNT/a" "$MNT/b" "$MNT/pin" "$MNT/in"
"${PY[@]}" prepare "$MNT" ev $((1 << 20))
"${PY[@]}" prepare "$MNT" pu $((5 << 20))
"${PY[@]}" wait-clean "$MNT" "$DB" ev || fail "ev files not uploaded"
"${PY[@]}" wait-clean "$MNT" "$DB" pu || fail "pu files not uploaded"
stop

say "2. evict and punch"
write_config 1000T 1s
start
"${PY[@]}" wait-evicted "$MNT" "$DB" ev || fail "ev files not evicted"
"${PY[@]}" wait-evicted "$MNT" "$DB" pu || fail "pu files not punched"
stop

say "3. operations on evicted, punched, clean and pinned dirty files"
write_config 0 1s
start
"${PY[@]}" prepare "$MNT" cl $((1 << 20))
"${PY[@]}" wait-clean "$MNT" "$DB" cl || fail "cl files not uploaded"
"${PY[@]}" prepare "$MNT" pd $((1 << 20))
"${PY[@]}" run "$MNT" "$DB" "$(URL)" "$L2" ev pu cl pd || fail "operations did data work"
"${PY[@]}" o-trunc-empty "$MNT" "$DB" || fail "open(O_TRUNC) of an empty file"
stop

say "4. operations on files inside upload_delay"
write_config 0 1h
start
"${PY[@]}" prepare "$MNT" fr $((1 << 20))
"${PY[@]}" run "$MNT" "$DB" "$(URL)" "$L2" fr || fail "operations did data work"
stop

say "fsck"
"$TIERFS_BIN" fsck --config "$CFG" || fail "fsck found problems"

say "all no-op steps passed"
