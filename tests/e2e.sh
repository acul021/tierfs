#!/usr/bin/env bash
# End-to-end test of tierfs with a real FUSE mount in a temporary directory.
#
# Needs /dev/fuse, fusermount3, curl and sha256sum. Runs as a normal user.
# L2 is a local directory with encrypt = true.
#
#   tests/e2e.sh                       build the binary with cargo, then test
#   TIERFS_BIN=/path/to/tierfs tests/e2e.sh   use an existing binary
#   E2E_KEEP=1 tests/e2e.sh            keep the work dir (and log) on success
#
# Steps:
#   1. write a file in a pinned dir, mv it to a tiered dir (metadata only),
#      wait for the upload
#   2. check that the L2 blob is encrypted
#   3. cp from pinned to tiered and check that no L1 bytes were written
#   4. random writes into a pinned file, compared with a reference copy,
#      and fallocate (mode 0 and keep-size) if fallocate(1) is installed
#   4b. a file in a pinned dir with upload_early is uploaded slot by slot
#      while it is still open for writing; its chunks become clean at a sync
#      point once it is closed. A file written out of order uploads each
#      piece once, and an fsync runs a sync point
#   4c. throughput: the rate of early uploads of a file being written,
#      against the rate of a whole-blob upload (reported, not checked)
#   5. remount with a min_free larger than the disk to force eviction, read
#      the tiered file back from L2 and compare checksums; the fetch is
#      denied for lack of space, so nothing lands in L1. The uploaded
#      chunks of the early file are punched out of L1, and it still reads
#      back intact. A truncate of the evicted file to its current size
#      fetches nothing. Remount with room and check that a long read
#      fetches the tiered file back (both with whole_fetch = true)
#   5c. read cache (whole_fetch off, the default): scattered reads of an
#      evicted file keep its chunks in L1 after the second access, so a
#      third pass reads nothing from L2; a sequential pass over a larger
#      file gets chunks read ahead and does not push them out
#   6. SIGTERM while a file is open: the mount is detached lazily and the
#      daemon exits once the file is closed
#   7. fsck after the final unmount
#
# The mount is always unmounted on exit, also on failure.

set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=$(mktemp -d "${TMPDIR:-/tmp}/tierfs-e2e.XXXXXX")
MNT="$WORK/mnt"
L1="$WORK/l1"
L2="$WORK/l2"
CFG="$WORK/config.toml"
LOG="$WORK/tierfs.log"
PORT=$((20000 + RANDOM % 20000))
PID=""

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
# cleanup runs once, from the EXIT trap. A signal only turns into an exit.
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
head -c 32 /dev/urandom >"$WORK/l2.key"
chmod 600 "$WORK/l2.key"

# $1: min_free, $2: target_free, $3: admit_bytes (default 64M). Lines in
# $TOP_EXTRA go to the top level, lines in $TIERING_EXTRA to [tiering].
TOP_EXTRA=""
TIERING_EXTRA=""
write_config() {
    MIN_FREE=$1
    TARGET_FREE=$2
    ADMIT_BYTES=${3:-64M}
    cat >"$CFG" <<EOF
mountpoint = "$MNT"
db = "$WORK/meta.sqlite"
default_policy = "tiered"
metrics_listen = "127.0.0.1:$PORT"
$TOP_EXTRA

[l1]
path = "$L1"
min_free = "$1"
target_free = "$2"

[l2]
path = "$L2"
encrypt = true
key_file = "$WORK/l2.key"

[tiering]
upload_delay = "1s"
upload_workers = 1
fetch_workers = 1
evict_interval = "1s"
admit_bytes = "$ADMIT_BYTES"
chunk_quiet = "1s"
$TIERING_EXTRA

[[rule]]
path = "/staging"
policy = "pinned"

[[rule]]
path = "/inbox"
policy = "pinned"
upload_early = true
name = "inbox"

[[rule]]
path = "/archive"
policy = "tiered"
name = "archive"
EOF
}

# Starts tierfs and waits for the mount. If the metrics port is taken,
# picks another one and tries again (up to 5 times).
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
            write_config "$MIN_FREE" "$TARGET_FREE" "$ADMIT_BYTES"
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

# Sum of tierfs_write_bytes_total over both policies.
write_bytes() {
    curl -fsS "http://127.0.0.1:$PORT/metrics" |
        awk '$1 ~ /^tierfs_write_bytes_total[{]/ { s += $2 } END { print s + 0 }'
}

# Sum of the series of metric $1 whose labels contain $2 (all series if $2
# is empty), e.g. metric tierfs_read_bytes_total 'source="l2"'.
metric() {
    curl -fsS "http://127.0.0.1:$PORT/metrics" | awk -v n="$1" -v f="${2:-}" '
        ($1 == n || index($1, n "{") == 1) && index($1, f) > 0 { s += $2; found = 1 }
        END { if (found) printf "%d\n", s }'
}

# Waits up to $2 seconds (default 30) until the command in $1 succeeds.
wait_for() {
    local what=$1 secs=${2:-30}
    for _ in $(seq $((secs * 10))); do
        eval "$what" && return 0
        sleep 0.1
    done
    fail "timed out waiting for: $what"
}

l1_blobs() { find "$L1/blobs" -type f 2>/dev/null | wc -l; }
l1_bytes() { find "$L1/blobs" -type f -printf '%s\n' 2>/dev/null | awk '{ s += $1 } END { print s + 0 }'; }
l2_blob_files() { find "$L2/blobs" -type f 2>/dev/null; }

write_config 0 0
start

say "1. write in a pinned dir, mv to a tiered dir, wait for the upload"
mkdir "$MNT/staging" "$MNT/archive"
# 8 MiB with a plaintext marker at the start, so we can grep L2 for it.
{
    printf 'TIERFS-E2E-PLAINTEXT-MARKER\n%.0s' $(seq 1000)
    head -c $((8 << 20)) /dev/urandom
} >"$WORK/a.ref"
cp "$WORK/a.ref" "$MNT/staging/a"
SUM=$(sha256sum <"$WORK/a.ref" | cut -d' ' -f1)
blobs_before=$(l1_blobs)
start_ns=$(date +%s%N)
mv "$MNT/staging/a" "$MNT/archive/a"
mv_ms=$(( ($(date +%s%N) - start_ns) / 1000000 ))
echo "mv took ${mv_ms} ms"
[ "$mv_ms" -lt 1000 ] || fail "mv took ${mv_ms} ms, expected a metadata-only rename"
[ "$(l1_blobs)" -eq "$blobs_before" ] || fail "mv changed the number of L1 blobs"
wait_for '[ "$(metric tierfs_upload_blobs_total)" -ge 1 ] 2>/dev/null'
[ "$(l2_blob_files | wc -l)" -eq 1 ] || fail "expected one blob in L2"
echo "uploaded: $(metric tierfs_upload_bytes_total) bytes"

say "2. the L2 blob is encrypted"
L2BLOB=$(l2_blob_files)
BLOBID=$(basename "$L2BLOB")
[ "$(head -c 7 "$L2BLOB")" = "TIERFSC" ] || fail "L2 blob lacks the encryption header"
if grep -q -F "TIERFS-E2E-PLAINTEXT-MARKER" "$L2BLOB"; then
    fail "plaintext found in the L2 blob"
fi
L1BLOB="$L1/blobs/${BLOBID:0:2}/$BLOBID"
[ -f "$L1BLOB" ] || fail "L1 copy of $BLOBID missing"
cmp -s "$L1BLOB" "$WORK/a.ref" || fail "L1 (encrypt = false) should hold the plaintext"
echo "L2 blob $BLOBID: header ok, no plaintext"

say "3. cp from pinned to tiered writes no L1 bytes"
head -c $((4 << 20)) /dev/urandom >"$WORK/c.ref"
cp "$WORK/c.ref" "$MNT/staging/c"
bytes_before=$(l1_bytes)
blobs_before=$(l1_blobs)
writes_before=$(write_bytes)
cp "$MNT/staging/c" "$MNT/archive/c"
sleep 0.5
bytes_after=$(l1_bytes)
echo "L1 bytes before $bytes_before, after $bytes_after"
# cp of coreutils 9 and later uses copy_file_range, which tierfs answers by
# sharing the blob. An older cp copies with read and write, so this fails.
[ "$(write_bytes)" -eq "$writes_before" ] || fail "cp wrote data through the mount (needs coreutils >= 9)"
[ "$bytes_after" -le "$bytes_before" ] || fail "cp wrote $((bytes_after - bytes_before)) bytes to L1"
[ "$(l1_blobs)" -le "$blobs_before" ] || fail "cp left a new L1 blob"
cmp -s "$MNT/archive/c" "$WORK/c.ref" || fail "copy differs"

say "4. random writes into a pinned file"
head -c $((2 << 20)) /dev/urandom >"$WORK/r.ref"
cp "$WORK/r.ref" "$MNT/staging/r"
for i in $(seq 200); do
    off=$((RANDOM % 600))   # in 4 KiB blocks, also past the end (2 MiB = 512 blocks)
    head -c 4096 /dev/urandom >"$WORK/blk"
    dd if="$WORK/blk" of="$MNT/staging/r" bs=4096 seek="$off" conv=notrunc status=none
    dd if="$WORK/blk" of="$WORK/r.ref" bs=4096 seek="$off" conv=notrunc status=none
done
[ "$(stat -c %s "$MNT/staging/r")" -eq "$(stat -c %s "$WORK/r.ref")" ] || fail "size differs after random writes"
cmp -s "$MNT/staging/r" "$WORK/r.ref" || fail "content differs after random writes"
echo "200 random 4 KiB writes ok, size $(stat -c %s "$WORK/r.ref")"

say "fallocate reserves without allocating"
if command -v fallocate >/dev/null; then
    fallocate -l 64M "$MNT/staging/prealloc"
    [ "$(stat -c %s "$MNT/staging/prealloc")" -eq $((64 << 20)) ] || fail "fallocate did not extend the file"
    fallocate -n -l 128M "$MNT/staging/prealloc"
    [ "$(stat -c %s "$MNT/staging/prealloc")" -eq $((64 << 20)) ] || fail "fallocate -n changed the size"
    # A reservation, not an allocation: the L1 blob stays sparse. (stat
    # through the mount reports blocks from the size, so look at L1.)
    pblob=$(find "$L1/blobs" -type f -size $((64 << 10))k | head -n 1)
    [ -n "$pblob" ] || fail "L1 blob of the preallocated file not found"
    alloc=$(( $(stat -c '%b * %B' "$pblob") ))
    [ "$alloc" -lt $((1 << 20)) ] || fail "fallocate allocated $alloc bytes in L1"
    echo "fallocate: 64 MiB file, $alloc bytes allocated in L1"
    echo "fallocate ok"
else
    echo "fallocate(1) not installed, skipped"
fi

say "4b. upload_early: slots go to L2 while the file is open"
mkdir "$MNT/inbox"
head -c $((9 << 20)) /dev/urandom >"$WORK/e.ref"
SUM_E=$(sha256sum <"$WORK/e.ref" | cut -d' ' -f1)
exec 5<>"$MNT/inbox/e"
dd if="$WORK/e.ref" bs=1M status=none >&5
slots_up() { metric tierfs_slots_uploaded_total 'rule="inbox"'; }
slots_again() { metric tierfs_slots_reuploaded_total 'rule="inbox"'; }
early_up() { metric tierfs_chunks_uploaded_early_total 'rule="inbox"'; }
syncs() { metric tierfs_sync_points_total "reason=\"$1\""; }
wait_for '[ "$(slots_up)" -ge 144 ] 2>/dev/null'
# Every slot is in L2, but a writer is open: no sync point yet.
[ "$(early_up)" -eq 0 ] || fail "chunks clean while the writer is open"
echo "144 slots uploaded while the file is open, none synced"
exec 5>&-
cmp -s "$MNT/inbox/e" "$WORK/e.ref" || fail "early file differs"
# Closed: a sync point makes the chunks clean.
wait_for '[ "$(early_up)" -ge 3 ] 2>/dev/null'
[ "$(syncs complete)" -ge 1 ] || fail "no sync point with reason complete"
echo "the chunks are clean after the sync point once the file is closed"
# Out of order: the second half of chunk 0 first. Its slots go up at once;
# the first half later uploads only its own slots.
head -c $((4 << 20)) /dev/urandom >"$WORK/h.ref"
up_before=$(slots_up)
again_before=$(slots_again)
exec 6<>"$MNT/inbox/h"
dd if="$WORK/h.ref" bs=1M skip=2 seek=2 status=none conv=notrunc >&6
wait_for '[ "$(slots_up)" -ge $((up_before + 32)) ] 2>/dev/null'
# A second writer, with an fsync at its end: a sync point.
fsyncs_before=$(syncs fsync)
dd if="$WORK/h.ref" of="$MNT/inbox/h" bs=1M count=2 status=none conv=notrunc,fsync
wait_for '[ "$(slots_up)" -ge $((up_before + 64)) ] 2>/dev/null'
exec 6>&-
cmp -s "$MNT/inbox/h" "$WORK/h.ref" || fail "out-of-order file differs"
[ "$(slots_up)" -eq $((up_before + 64)) ] || fail "a slot of the out-of-order file went up twice"
[ "$(slots_again)" -eq "$again_before" ] || fail "slots uploaded again"
[ "$(syncs fsync)" -gt "$fsyncs_before" ] || fail "the fsync ran no sync point"
echo "out of order: every slot uploaded once"

say "4c. throughput of early uploads against a whole-blob upload"
TP_MB=${E2E_THROUGHPUT_MB:-256}
head -c $((TP_MB << 20)) /dev/urandom >"$WORK/t.ref"
# Early: the upload runs while the file is written; the time ends when the
# file is clean in L2 after its close.
early_before=$(early_up)
t0=$(date +%s%N)
dd if="$WORK/t.ref" of="$MNT/inbox/t" bs=1M status=none
want=$((early_before + TP_MB / 4))
wait_for '[ "$(early_up)" -ge "$want" ] 2>/dev/null' 300
early_ms=$(( ($(date +%s%N) - t0) / 1000000 ))
# Whole blob: written in a pinned dir, moved to a tiered dir, uploaded once
# quiet for upload_delay.
cp "$WORK/t.ref" "$MNT/staging/t"
blobs_before=$(metric tierfs_upload_blobs_total 'rule="archive"')
t0=$(date +%s%N)
mv "$MNT/staging/t" "$MNT/archive/t"
wait_for '[ "$(metric tierfs_upload_blobs_total "rule=\"archive\"")" -gt "${blobs_before:-0}" ] 2>/dev/null' 300
whole_ms=$(( ($(date +%s%N) - t0) / 1000000 ))
rate() { awk -v mb="$1" -v ms="$2" 'BEGIN { printf "%.1f", mb * 1000 / (ms > 0 ? ms : 1) }'; }
echo "early upload: $TP_MB MiB written and clean in L2 after ${early_ms} ms ($(rate "$TP_MB" "$early_ms") MiB/s, includes the write and chunk_quiet)"
echo "whole upload: $TP_MB MiB clean in L2 ${whole_ms} ms after the mv ($(rate "$TP_MB" "$whole_ms") MiB/s, includes upload_delay)"
echo "sync points: complete $(syncs complete), fsync $(syncs fsync), bound $(syncs bound)"
cmp -s "$MNT/inbox/t" "$WORK/t.ref" || fail "early throughput file differs"
rm "$MNT/inbox/t" "$MNT/archive/t" "$WORK/t.ref"

stop

say "5. force eviction, read back from L2"
TIERING_EXTRA='whole_fetch = true'
write_config 1000T 1000T 1M
start
wait_for '[ ! -f "$L1BLOB" ]'
echo "L1 copy of $BLOBID evicted, evictions: $(metric tierfs_evict_blobs_total)"
# A second reader stays open across the read and keeps working.
exec 4<"$MNT/archive/a"
GOT=$(sha256sum <"$MNT/archive/a" | cut -d' ' -f1)
[ "$GOT" = "$SUM" ] || fail "checksum after eviction: got $GOT, want $SUM"
echo "checksum ok, L2 reads: $(metric tierfs_read_bytes_total 'source="l2"') bytes"
SIZE_A=$(stat -c %s "$WORK/a.ref")
fetched_archive() { metric tierfs_fetch_bytes_total 'rule="archive"'; }
# 8 MiB in one episode is more than admit_bytes, but L1 has no room.
denied=$(metric tierfs_fetch_admissions_total 'reason="denied_space",rule="archive"')
[ "${denied:-0}" -ge 1 ] || fail "expected a fetch denied for space, got ${denied:-none}"
[ "$(fetched_archive)" -eq 0 ] || fail "fetched although L1 has no room"
[ ! -f "$L1BLOB" ] || fail "L1 copy appeared although L1 has no room"
[ "$(find "$L1/tmp" -type f 2>/dev/null | wc -l)" -eq 0 ] || fail "temporary blob left in L1"
head -c 4096 <&4 | cmp -s - <(head -c 4096 "$WORK/a.ref") || fail "open reader broken"
exec 4<&-
echo "fetch denied for space, read through from L2"
# A truncation to the current size changes no data: no fetch (which would
# fail here for lack of room), no L1 copy.
if command -v python3 >/dev/null; then
    python3 -c 'import os, sys; os.truncate(sys.argv[1], int(sys.argv[2]))' \
        "$MNT/archive/a" "$SIZE_A" || fail "truncate to the current size failed"
    [ ! -f "$L1BLOB" ] || fail "truncate to the current size brought the file into L1"
    [ "$(fetched_archive)" -eq 0 ] || fail "truncate to the current size fetched the file"
    [ "$(stat -c %s "$MNT/archive/a")" -eq "$SIZE_A" ] || fail "truncate changed the size"
    echo "truncate to the current size: no fetch, no L1 copy"
else
    echo "python3 not installed, truncate check skipped"
fi
cmp -s "$MNT/staging/r" "$WORK/r.ref" || fail "pinned file changed after restart"
cmp -s "$MNT/staging/c" "$WORK/c.ref" || fail "pinned copy source changed after restart"
# The early file is pinned, but its uploaded chunks may leave L1.
punched() { metric tierfs_chunks_punched_total 'rule="inbox"'; }
wait_for '[ "$(punched)" -ge 2 ] 2>/dev/null'
eblob=$(find "$L1/blobs" -type f -size $((9 << 10))k | head -n 1)
[ -n "$eblob" ] || fail "L1 blob of the early file not found"
ealloc=$(( $(stat -c '%b * %B' "$eblob") ))
[ "$ealloc" -le $((5 << 20)) ] || fail "early file still has $ealloc bytes in L1"
GOT=$(sha256sum <"$MNT/inbox/e" | cut -d' ' -f1)
[ "$GOT" = "$SUM_E" ] || fail "early file after punching: got $GOT, want $SUM_E"
echo "early file: $ealloc bytes left in L1, reads back intact"
stop

say "5b. with room in L1, a long read fetches the file back"
write_config 0 0 1M
start
[ ! -f "$L1BLOB" ] || fail "L1 copy present before the read"
GOT=$(sha256sum <"$MNT/archive/a" | cut -d' ' -f1)
[ "$GOT" = "$SUM" ] || fail "checksum: got $GOT, want $SUM"
wait_for '[ "$(fetched_archive)" -ge "$SIZE_A" ] 2>/dev/null'
admitted=$(metric tierfs_fetch_admissions_total 'reason="bytes",rule="archive"')
[ "${admitted:-0}" -ge 1 ] || fail "expected a fetch admitted by bytes, got ${admitted:-none}"
cmp -s "$L1BLOB" "$WORK/a.ref" || fail "fetched L1 copy differs"
echo "fetched $SIZE_A bytes back into L1, labelled rule=\"archive\""
# A larger file for the sequential pass of 5c.
head -c $((48 << 20)) /dev/urandom >"$WORK/s.ref"
SUM_S=$(sha256sum <"$WORK/s.ref" | cut -d' ' -f1)
cp "$WORK/s.ref" "$MNT/staging/s"
blobs_before=$(metric tierfs_upload_blobs_total 'rule="archive"')
mv "$MNT/staging/s" "$MNT/archive/s"
wait_for '[ "$(metric tierfs_upload_blobs_total "rule=\"archive\"")" -gt "${blobs_before:-0}" ] 2>/dev/null' 120
stop

say "5c. read cache: scattered reads hit L1 after the second access"
TIERING_EXTRA=""
write_config 1000T 1000T
start
wait_for '[ ! -f "$L1BLOB" ]'
wait_for '[ "$(find "$L1/blobs" -type f -size $((48 << 10))k | wc -l)" -eq 0 ]'
stop
# The defaults (no whole fetches, read cache on), with a small budget: 56
# MiB for chunks read a second time, 8 MiB (one window of read-ahead) for
# chunks read ahead. Without
# keep_cache every open drops the kernel's page cache of the file, so each
# pass reaches tierfs.
TOP_EXTRA='keep_cache = false'
TIERING_EXTRA=$'read_cache_max = "64M"\nprefetch_chunks = 1'
write_config 0 0
start
hits() { metric tierfs_read_cache_hit_bytes_total 'rule="archive"'; }
misses() { metric tierfs_read_cache_miss_bytes_total 'rule="archive"'; }
admitted() { metric tierfs_read_cache_admitted_chunks_total 'rule="archive"'; }
# 64 KiB from the middle of each 4 MiB chunk of a, each read a new open.
scattered() {
    local blk
    for blk in 24 88; do
        dd if="$MNT/archive/a" bs=64K skip="$blk" count=1 status=none |
            cmp -s - <(dd if="$WORK/a.ref" bs=64K skip="$blk" count=1 status=none) ||
            fail "scattered read at block $blk differs"
    done
}
scattered
[ ! -f "$L1BLOB" ] || fail "a first read kept the file in L1"
[ "$(admitted)" -eq 0 ] || fail "a first read admitted chunks"
# Reads within a second of the first ones count as the same access.
sleep 1.5
scattered
wait_for '[ "$(admitted)" -ge 2 ] 2>/dev/null'
[ -f "$L1BLOB" ] || fail "no L1 file for the cached chunks"
alloc=$(( $(stat -c '%b * %B' "$L1BLOB") ))
[ "$alloc" -le $((9 << 20)) ] || fail "L1 file of a holds $alloc bytes"
echo "two chunks admitted after the second pass, L1 file holds $alloc bytes"
hits0=$(hits)
miss0=$(misses)
scattered
[ "$(hits)" -gt "$hits0" ] || fail "third pass: no read cache hits"
[ "$(misses)" -eq "$miss0" ] || fail "third pass read $(( $(misses) - miss0 )) bytes from L2"
echo "third pass: $(( $(hits) - hits0 )) bytes from the read cache, none from L2"
# One sequential pass over 48 MiB: it admits nothing and gets chunks read
# ahead, which stay in their own budget.
GOT=$(sha256sum <"$MNT/archive/s" | cut -d' ' -f1)
[ "$GOT" = "$SUM_S" ] || fail "sequential pass: got $GOT, want $SUM_S"
wait_for '[ "$(metric tierfs_prefetch_bytes_total "rule=\"archive\"")" -gt 0 ] 2>/dev/null'
[ "$(admitted)" -eq 2 ] || fail "the sequential pass admitted chunks: $(admitted)"
echo "sequential pass: $(metric tierfs_prefetch_bytes_total 'rule="archive"') bytes read ahead, $(metric tierfs_prefetch_hit_bytes_total 'rule="archive"') of them read"
hits0=$(hits)
miss0=$(misses)
scattered
[ "$(hits)" -gt "$hits0" ] || fail "after the sequential pass: no read cache hits"
[ "$(misses)" -eq "$miss0" ] || fail "the sequential pass pushed the hot chunks out of L1"
echo "the hot chunks are still in L1 after the sequential pass"
cmp -s "$MNT/archive/a" "$WORK/a.ref" || fail "a differs"

say "6. SIGTERM with a file still open detaches lazily"
exec 3<"$MNT/staging/r"
kill -TERM "$PID"
wait_for '! mountpoint -q "$MNT"' 10
kill -0 "$PID" 2>/dev/null || fail "tierfs exited while a file was still open"
head -c 4096 <&3 | cmp -s - <(head -c 4096 "$WORK/r.ref") || fail "open file unreadable after detach"
exec 3<&-
rc=0
wait "$PID" || rc=$?
PID=""
[ "$rc" -eq 0 ] || fail "tierfs exited with $rc after the lazy unmount"
echo "lazy unmount ok"

say "7. fsck"
"$TIERFS_BIN" fsck --config "$CFG" || fail "fsck found problems"

say "all e2e steps passed"
