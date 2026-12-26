# tierfs

tierfs is a FUSE filesystem for Linux with two storage layers:

- **L1** is a local directory, for fast random writes and as a cache.
- **L2** is any other directory, typically on a network filesystem mount
  such as CIFS/SMB or NFS. It can be encrypted.

It is built for applications that write files randomly and then read them
for a long time: write to fast local disk first, keep the long-lived copy on
cheap remote storage, and serve reads from a local cache where possible.

## How it works

Every path has a policy, set by prefix rules in the config:

- `pinned`: L1 is the storage. The file is never uploaded and never
  evicted, unless its rule sets `upload_early` (below). Use it for files
  that are still being written randomly.
- `tiered`: L2 is the storage and L1 is a cache. A file is uploaded once it
  has not been written for `upload_delay`, and its L1 copy is evicted (least
  recently used first) when L1 runs low on space.

A rule can add `upload_early = true`. Files under it are uploaded while
they are still being written, also under a pinned rule: each 64 KiB slot
once it was not written for `chunk_quiet`. A file written out of order (a
download that gets its pieces in random order) uploads every piece once
it is quiet; only a slot that a piece boundary splits goes up twice, with
its zeros first. Slots of zeros are holes in L2 and cost no upload. The
uploads write into L2 without a sync. A sync point then syncs L2 and the
L1 file and marks the uploaded 4 MiB chunks clean in one durable commit:
when every slot of the file is uploaded and no handle that wrote to it is
open, on `fsync`, before the evictor punches or evicts, on shutdown, and
at the latest after `sync_max_bytes` or `sync_max_age` of uploads. A
crash before a sync point only means that the slots go up again.
Uploaded chunks stay in L1 as cache and leave it only under space
pressure. A finished file whose chunks are all uploaded is clean at once
when it moves to a tiered path.

File contents live in blobs with random ids, names live in a SQLite
database. So:

- A rename or move is a metadata change, even from a pinned to a tiered
  directory. Moving a finished file into a tiered directory costs no copy;
  the upload happens in the background.
- `cp` of a whole file (via `copy_file_range`) shares the blob, so copying
  from a pinned to a tiered directory writes no data. A later write to
  either file copies the blob first (copy on write).
- A read of an evicted file is served from L2 by range right away. A 4
  MiB chunk that is read a second time stays in L1 (the read cache), and
  a reader that goes through a file from start to end gets the next
  chunks read ahead. Whole files come back into L1 for writes and pinned
  files, and on reads only with `whole_fetch = true` (see
  [Fetches and eviction](#fetches-and-eviction)).
- Files that stay open for reading do not pin their data in L1: a clean,
  uploaded file is evicted while it is open, and its handles go on reading
  from L2.
- With `encrypt = true`, a layer stores each blob in a chunked
  XChaCha20-Poly1305 format (64 KiB chunks, random access). L2 then only sees
  random blob names and ciphertext.
- A file that was uploaded once is uploaded again slot by slot: only the
  64 KiB slots written since go to L2, into the existing L2 blob.
- The metadata knows which slots of an uploaded chunk hold data. A read
  from L2 of such a slot that comes back as a hole fails with `EIO`
  (`tierfs_slot_hole_errors_total`): L2 lost data it had confirmed.

`statfs` (`df`) reports the size and free space of L2, so Used is what
tierfs stores. Avail is what a write can use now: the free space of L2
minus the bytes still waiting for upload, but at most what fits into L1
(free plus evictable space, minus `min_free`, `fallocate` reservations and
running fetches). So Size is not Used plus Avail, as with the reserved
blocks of ext4. Without L2, Size is the size of the L1 filesystem, Free its
free space minus the reservations, and Avail is Free minus `min_free`.
`statfs` never waits for L2: a background thread asks L2 for its space
every 2 seconds, and until L2 has answered once, `df` shows L1 alone.

## Building

```sh
cargo build --release -p tierfs-bin
```

The binary is `target/release/tierfs`. It needs no libfuse headers: it
mounts through the `fusermount3` binary (package `fuse3`) when it does not
run as root.

## Configuration

See [`examples/tierfs.toml`](examples/tierfs.toml) for a commented example.
The main keys:

| key | meaning |
| --- | --- |
| `mountpoint` | where the filesystem is mounted |
| `db` | SQLite metadata database |
| `default_policy` | policy of paths no rule matches |
| `allow_other` | let other users (and containers) use the mount |
| `keep_cache` | keep the kernel page cache of a file across opens (default `true`) |
| `metrics_listen` | address of the Prometheus endpoint, optional |
| `[l1] path`, `min_free`, `target_free` | local layer and eviction thresholds |
| `[l1] encrypt`, `key_file` | encrypt L1 too, optional (default `false`) |
| `[l2] path`, `encrypt`, `key_file` | remote layer, optional |
| `[tiering]` | `upload_delay`, `upload_workers`, `fetch_workers`, `evict_interval` |
| `[tiering]` | `whole_fetch`: reads may fetch whole blobs by the rules of the next line (default `false`) |
| `[tiering]` | `episode_gap`, `admit_window`, `admit_bytes`, `max_fetch_fraction`: when a read fetches a whole blob (defaults `60s`, `30m`, `64M`, `0.25`) |
| `[tiering]` | `read_cache_max`: L1 space for chunks that reads keep, as bytes (`0`, or at least `4M`) or a percentage of the L1 filesystem (default `"10%"`, `0` turns the read cache off) |
| `[tiering]` | `read_cache_window`: a second read of a chunk within this time keeps it in L1 (default `1h`, at least `1s`) |
| `[tiering]` | `prefetch_chunks`: 4 MiB chunks read ahead of a sequential reader (default `4`, at most `64`, `0` for none) |
| `[tiering]` | `chunk_quiet`: a 64 KiB slot of an `upload_early` file is uploaded once it was not written for this long (default `45s`, greater than 0) |
| `[tiering]` | `sync_max_bytes`, `sync_max_age`: a file whose uploads wait for a sync point gets one once they wrote this many bytes or the first of them is this old (defaults `1G`, `10m`, both greater than 0) |
| `[tiering]` | `chunk_hole_wait`: deprecated since 0.3.0 and ignored (any value is accepted with a warning, also by `tierfs fsck`); slots no longer wait for the holes of their chunk |
| `[tiering]` | `write_wait_timeout`: how long a write waits for L1 space before it fails (default `3m`, greater than 0, at most `15m`) |
| `[trace] path`, `max_size` | record the requests tierfs serves to `path` for an offline replay (see "Trace"), optional; `max_size` defaults to `"1G"`, at least `"1M"` |
| `[[rule]] path`, `policy` | prefix rules; the longest matching prefix wins |
| `[[rule]] name` | optional value of the `rule` metrics label (default: the path; `default`, `untracked` and `-` are reserved) |
| `[[rule]] upload_early` | upload the slots of files under the rule while they are written (default `false`, needs `[l2]`) |

`episode_gap` must be greater than 0, `admit_window` at least
`episode_gap`, and `max_fetch_fraction` greater than 0 and at most 1.
`admit_bytes = 0` fetches on the first read, as tierfs did before it had
an admission rule.

Without `[l2]` every path is pinned, and a `tiered` rule or default policy
is an error. With `[l2]`, `min_free` and `target_free` are required. Sizes
take K, M, G or T (powers of 1024) or plain bytes; durations take `ms`, `s`,
`m` or `h`. Unknown keys are an error. A key file holds 32 raw bytes or 64
hex characters and must not be readable by group or others.

## Fetches and eviction

A read of a file whose blob is not in L1 is served from L2 by range
(read-through). What stays in L1 afterwards is up to the read cache:

- A 4 MiB chunk whose bytes are read a second time, by another access at
  least a second after the first and within `read_cache_window`, is
  copied into the file's L1 copy in the background (a sparse file if there
  was none). Reads of the same region within a second, and the reads of
  one sequential pass, count as one access. Reads of other parts of the
  chunk do not count: tierfs notes which 16 KiB blocks of a chunk were
  read. If the copy cannot run at that moment (the file is busy, L1 has
  no room, or too many copies wait), the next read of the chunk starts
  it again.
- A run of reads that has read 16 MiB in a row is a sequential reader. A
  handle follows up to 32 runs at once, so up to 32 readers that share
  one open file each keep their own. A sequential reader keeps nothing in
  L1 by itself; instead `prefetch_chunks` chunks are read into L1 ahead
  of it, from the second chunk after its read on, into a budget of their
  own (a sixteenth of `read_cache_max`, at most 256 MiB). A chunk it has
  read is the first to leave L1 again. A chunk read ahead joins the
  chunks that are read again only when other readers read it twice. A
  reader that reads three chunks in a row from L2 before their copy into
  L1 is done is faster than the read-ahead, which would only read the
  chunks twice from L2: it gets none for 30 seconds. A sequential reader also leaves the LRU order of
  the chunks it passes alone. So a stream or a check of a whole file does
  not push the chunks other readers keep reading out of the cache.
- The cache holds at most `read_cache_max`. Over its budget, and when L1
  runs low on space, cached chunks are punched out of L1 again, least
  recently read first. They are clean copies of L2: nothing is uploaded,
  and a later read takes them from L2 again.

A cached chunk is a clean copy of L2, so a write into it makes it dirty
like any chunk in L1, and it is uploaded as usual. Without hole punching
on L1, the read cache turns itself off.

Whole files come back into L1 for writes, for pinned files and, with
`whole_fetch = true`, for reads. tierfs counts the reads per blob in
episodes: an episode is a run of reads with gaps shorter than
`episode_gap`. Opening and closing the file does not start a new one. The
whole blob is fetched into L1 in the background when

- with `whole_fetch`, a second episode starts within `admit_window` after
  the previous one ended, or one episode has read more than
  `admit_bytes`, or
- a pinned file uses the blob. A file that only `upload_early` rules pin
  does not count here: its punched chunks stay out of L1, and its reads
  follow the rules above.

A whole fetch of a file with chunks in L1 copies only the missing chunks.

Even then it stays on L2 if it is larger than `max_fetch_fraction` of the
L1 filesystem, or if it does not fit into the free L1 space minus
`min_free`, minus outstanding reservations, minus what running fetches
still copy, after an eviction pass. Such a decision is retried at most
once per `episode_gap`. tierfs keeps the episodes of up to 100,000 blobs in
memory and forgets the least recently read ones beyond that, and all of
them on restart.

Writes are different: the first write to an evicted file fetches the
whole blob first, without the episode rule. If it does not fit into L1, the
write fails with `ENOSPC` instead of filling the disk. The same holds for
the copy that the first write to a shared file makes (copy on write).
Opening a file for writing fetches nothing by itself: until the first
write, the open file reads like one opened for reading, and it keeps the
file neither in L1 nor from being uploaded. So `touch`, `fsync`,
`fallocate` inside the size and a truncation to the current size leave an
evicted file in L2, and a file that an application keeps open read-write
without writing is evicted and uploaded like any other. A truncation to
another size and `fallocate` past the end count as writes. A shared
writable `mmap` of an evicted file fetches it when the kernel writes the
first changed page back (at `msync`, `fsync` or later), not at the open,
so an `ENOSPC` shows up there, as an error of `msync` or `fsync` or of
the mapping.

The evictor evicts clean, uploaded, tiered files also while they are open
for reading. The handles of an evicted file notice it on their next read
and continue from L2. The L1 copy is deleted at once; its space comes
back when the last handle has let go of it, which idle handles do right
away. A file whose chunks in L1 are all in the read cache is left to the
cache, which punches its chunks one by one, least recently read first,
after the whole files and before the chunks of `upload_early` files.
Cached chunks that were not read since the last read of a whole file go
before that file. A file with
a writer, a dirty file and a pinned file are never evicted. A handle
opened for writing becomes a writer with its first write, truncation to
another size or `fallocate`, and stays one until it is closed.

Before it evicts anything, the evictor runs the sync points of the files
whose uploads wait for one, so their uploaded chunks count as clean.
If evicting whole files does not free enough, a second stage punches
uploaded, unchanged 4 MiB chunks out of the L1 copies of `upload_early`
files (with `fallocate` hole punching): files by their last access, oldest
first, and within a file the chunk uploaded first. Only files under a rule
with `upload_early` lose chunks this way, pinned or tiered. Other files
leave L1 only whole, in the first stage. A file that also has a hard link
under a pinned path without the option keeps all its chunks.
The last chunk of a file stays in L1. A read of such a file takes the
punched chunks it needs from L2; the read cache may keep them. Once the
reads of the file are admitted (by the same rules that make reads fetch a
whole file), a fetch worker copies all its punched chunks back into L1
(`tierfs_chunks_refilled_total{cause="fill"}`). A write into a punched
chunk first copies the chunk back from L2.

Writes need L1 space for the bytes they add; overwrites of bytes in L1 need
none. A write that brings the free space below `min_free` wakes the evictor
and the uploads at once, and below `min_free` uploads of `upload_early`
files skip `chunk_quiet`. A write that does not fit at all waits for the
evictor to punch the uploaded chunks. After `write_wait_timeout` the write
fails with `ENOSPC`, or with `EIO` if the uploads to L2 fail.

## Usage

```sh
tierfs --config /etc/tierfs/config.toml        # mount, serve until SIGINT/SIGTERM
tierfs fsck --config /etc/tierfs/config.toml   # compare stores and metadata
tierfs --version
```

`--config` (or `-c`, or `--config=PATH`) defaults to
`/etc/tierfs/config.toml`.

On SIGINT, SIGTERM or SIGHUP tierfs unmounts. If files are still open, it
detaches the mount lazily: the mountpoint disappears at once, open files keep
working, and tierfs exits when the last one is closed. Then it stops the
background workers (an upload or fetch in progress is aborted and retried at
the next start).

On a fresh filesystem the root directory belongs to the user that runs
tierfs.

`tierfs fsck` lists blobs present in a store but unknown to the metadata,
blobs the metadata places in a layer that does not have them (a blob counts
as in a layer if any of its chunks is), blobs with a chunk that is in
neither layer, and blobs with a dirty chunk (written and not uploaded since)
that is not in L1. It also lists blobs a store holds that the metadata
does not mark in that layer: wasted space if the other layer holds every
chunk of the blob, otherwise a copy that may be the only one of some chunk
and must be kept. For blobs in L2 it lists those whose L2 file has a hole
in a slot that the metadata says was uploaded with data (L2 lost data it
had confirmed); it asks the filesystem for holes and reads nothing. In the
plain layout only a slot that is a hole from end to end counts, since a
filesystem may store blocks of zeros inside a slot as holes (ZFS with
compression and a `recordsize` below 64 KiB does). A filesystem that
reports no holes shows none. It exits with 0
if everything matches, 1 if it found problems, and 2 on errors (for example
a missing database). It opens the database read-only and needs no key, so it
is safe to run while the filesystem is mounted, but only exact while it is
not: work in progress shows up as transient differences. It checks
`<db>.lock` before and after its scan; if a daemon held it at either check,
a daemon started in between, or a check failed, the report starts with a
warning, and the wasted-space
lists say not to delete anything; delete wasted copies only after a run on
the unmounted filesystem. Each listed blob comes with the paths of the
files that use it. A wasted copy is the store's blob file that its line
names (`<l1.path>/blobs/..` or `<l2.path>/blobs/..`), never the file of
the filesystem that uses the blob: that file is fine and must not be
deleted. Lines of blobs unknown to the metadata name their store file too.

Logs go to stderr. `RUST_LOG` sets the level (`info` by default).

## Metrics

With `metrics_listen` set, `GET /metrics` returns OpenMetrics text with the
prefix `tierfs_`: reads by layer (the L1 hit ratio), writes by policy,
fetches, uploads, evictions, refetches soon after an eviction, the read
coverage of evicted blobs, L1 and dirty-blob gauges, and FUSE operations and
errors. The coverage and refetch series show whether evicting whole blobs
wastes L1 space and L2 traffic.

The fetch admission has its own series:

- `tierfs_fetch_admissions_total{reason, rule}` counts the decisions on
  reads of blobs not in L1. `reason` is `episodes`, `bytes` or `pinned`
  when tierfs fetched the blob, and `denied_space` or `denied_size` when
  the reads stayed on L2.
- `tierfs_evict_open_blobs_total{rule}` counts evictions of files with open
  read handles (they are also in `tierfs_evict_blobs_total`).
- `tierfs_read_bytes_total{source="l2", rule}` is the read-through traffic.
- `tierfs_l1_available_bytes` is what a write can still put into L1 after
  evicting what is evictable, minus `min_free`, reservations and running
  copies. `statfs` reports at most this as available.

Chunks and write waits, all with a `rule` label:

- `tierfs_chunks_dirty`: chunks waiting for upload.
- `tierfs_slots_uploaded_total`: 64 KiB slots written to L2 by uploads in
  place (slots of zeros are holes and do not count), and
  `tierfs_slots_reuploaded_total` those of them that L2 had data for
  already: written again after their upload, or the second part of a slot
  that a write boundary split. Their ratio shows how much of the uploading
  is repeated.
- `tierfs_chunks_uploaded_early_total`: chunks of `upload_early` files
  that a sync point made clean with data uploaded while the file could
  still be written.
- `tierfs_chunks_punched_total`: uploaded chunks punched out of L1 since
  the start of the daemon.
- `tierfs_chunks_reuploaded_total`: chunks that a sync point made clean
  with new data and that were clean in L2 before. Compared with
  `tierfs_chunks_uploaded_early_total`, it shows how often writes come back
  to a chunk after `chunk_quiet`.
- `tierfs_chunks_refilled_total{cause}`: punched chunks brought back from
  L2, because a write touched them (`cause="write"`) or the whole file was
  brought back into L1 (`cause="fill"`, a fetch for a writer, the pin thread
  or an admitted read).
- `tierfs_slot_hole_errors_total`: reads from L2 of a slot uploaded with
  data that came back as a hole (the read failed with `EIO`). Anything
  above 0 means L2 lost data.
- `tierfs_write_wait_seconds`: how long writes waited for L1 space, and
  `tierfs_write_wait_timeouts_total` the writes that gave up.

The read cache, with a `rule` label:

- `tierfs_read_cache_hit_bytes_total`: bytes reads took from cached chunks
  in L1, and `tierfs_read_cache_miss_bytes_total` the bytes reads took
  from L2 (without a whole fetch). Their ratio is the hit rate of the
  cache. Reads of chunks that are in L1 but not in the cache's books count
  as neither: the chunks a restart left in L1 (the cache forgets its
  chunks then) and those that the second eviction stage left.
- `tierfs_read_cache_admitted_chunks_total`: chunks a second read brought
  into the cache; `tierfs_read_cache_evicted_chunks_total`: cached chunks
  that left L1 again (over the budget or for space).
- `tierfs_read_cache_skipped_fills_total{reason}`: copies into the cache
  that did not run: `busy` (another job held the file), `no_room` (L1
  would drop below `min_free`), `queue_full` (too many copies waited). A
  steady rise of `no_room` means the read cache competes with writes for
  L1.
- `tierfs_prefetch_bytes_total`: bytes read ahead of sequential readers,
  and `tierfs_prefetch_hit_bytes_total` the bytes reads then took from
  them.

The gauges `tierfs_read_cache_bytes` and `tierfs_read_cache_budget_bytes`
compare the cache with its budget.

Sync points have series without a `rule` label:
`tierfs_sync_points_total{reason}` and `tierfs_sync_point_seconds{reason}`
count them and their duration by reason (`complete`, `bound`, `fsync`,
`evict`, `shutdown`), and `tierfs_unsynced_bytes` is the bytes uploaded to
L2 that no sync point covers yet.

Every tiering series has a `rule` label: the `name` of the `[[rule]]` that
matches the file (its path if it has no name), `default` for paths no rule
matches, and `untracked` for events of blobs whose rule was never resolved.
A blob gets its label when it lands in L1 (creation, fetch, or startup), and
tierfs looks it up again when it uploads or evicts the blob. So a file
written under one rule and moved under another counts its upload, eviction
and coverage under its new location; reads in between keep the old label.
The number of series grows with the number of rules, never with the number
of files.

With `[l2]`, three series show whether L2 works:

- `tierfs_l2_errors_total{op, errno}` counts failed calls into L2. `op` is
  `open` (opens and lookups of blobs), `read`, `write` (also create,
  truncate, punch and the commit of an upload), `sync`, `delete` or
  `statfs`. `errno` is `EHOSTDOWN`, `EIO`, `EACCES`, `ENOENT`, `ENOSPC`,
  `ETIMEDOUT`, `ECONNRESET`, `ENOMEM`, `EAGAIN`, `ESTALE`, `EPERM`,
  `ENOTCONN`, or `other`. All 78 pairs exist from the start at 0. Answers
  that tierfs expects do not count: a missing blob on an open or a delete,
  and a filesystem that cannot punch holes. tierfs cannot tell a missing
  blob that should be in L2 from one that never was (an empty file has no
  blob in L2, and a delete can race an open), so a blob lost from L2 does
  not count when it is opened; opens or reads of it fail with `ENOENT`.
- `tierfs_l2_up` is 1 while the last statfs of L2 succeeded and 0 after it
  failed (and before the first answer). tierfs asks every 2 seconds. While
  a statfs hangs, the gauge keeps its last value.
- `tierfs_l2_last_ok_timestamp_seconds` is the Unix time of the last
  successful statfs of L2 (0 before the first). It also shows a statfs
  that hangs.

The journal shows which files failed: the first failure of each blob at
warn level (`tier: L2 read of blob <id> at offset <n> failed: ...`), then
at most one summary line a minute while failures go on, and `L2 errors
stopped after N failures` once L2 answered again and a minute passed
without a failure. Readers get the errno of L2 unchanged.

Alert rules:

```promql
# L2 does not answer statfs. Use it with `for: 5m`.
tierfs_l2_up == 0

# No successful statfs of L2 for 2 minutes, also when the statfs hangs.
# Use it with `for: 1m`. The gauge is 0 from the start of tierfs until
# the first answer, so the rule skips 0; an L2 that never answered since
# the start is the case of the rule above.
tierfs_l2_last_ok_timestamp_seconds > 0
  and time() - tierfs_l2_last_ok_timestamp_seconds > 120

# Paging: failed L2 operations. Writes need about 5 failures in 10
# minutes (increase() extrapolates), since a CIFS mount can fail single
# uploads with ENOMEM under heavy downloads; the engine retries them.
sum by (instance, op, errno) (increase(tierfs_l2_errors_total{op!="write"}[10m])) > 0
  or sum by (instance, op, errno) (increase(tierfs_l2_errors_total{op="write"}[10m])) > 5

# Not paging (a ticket or a dashboard): any failed L2 operation.
sum by (instance, op, errno) (increase(tierfs_l2_errors_total[10m])) > 0
```

These series come from tierfs itself, so none of the rules fire while
tierfs is down or its metrics cannot be scraped. Pair them with
`up{job="tierfs"} == 0` or `absent(tierfs_l2_up)`.

Example queries (the crate docs of `tierfs-metrics` have more):

```promql
# Thrash rate per rule: refetches soon after an eviction, per eviction.
sum by (rule) (rate(tierfs_refetch_blobs_total[1d]))
  / sum by (rule) (rate(tierfs_evict_blobs_total[1d]))

# Wasted fetch bytes per rule: unread bytes of fetched blobs per fetched byte.
sum by (rule) (rate(tierfs_evict_coverage_bytes_total{kind="unread",origin="fetched"}[1d]))
  / sum by (rule) (rate(tierfs_fetch_bytes_total[1d]))

# Read coverage of fetched blobs over 1 GiB, per rule.
sum by (rule) (rate(tierfs_evict_coverage_bytes_total{kind="read",origin="fetched",size="gt1g"}[1d]))
  / sum by (rule) (rate(tierfs_evict_coverage_bytes_total{origin="fetched",size="gt1g"}[1d]))

# The same over all rules. Both sides of a ratio need the same labels, so
# sum away every label that differs (here rule and kind), or use plain sum.
sum(rate(tierfs_evict_coverage_bytes_total{kind="read",origin="fetched",size="gt1g"}[1d]))
  / sum(rate(tierfs_evict_coverage_bytes_total{origin="fetched",size="gt1g"}[1d]))
```

`tierfs_evict_idle_seconds` is the time since the last access when a blob was
evicted (an access is an open or a read, not a write or a close): many short
times mean space pressure evicts blobs that are still in use.
`tierfs_evict_residency_seconds` is the time a blob spent in L1, and
`tierfs_refetch_interval_seconds` the time from an eviction to the refetch.

While a fetch runs, reading the file copies each 64 KiB chunk it touches
from L2 into the temporary L1 copy that the fetch fills, so a later read of
the same chunk comes from L1 and the fetch skips it. Within a fetch every
byte crosses L2 once.

## Trace

With a `[trace]` table, tierfs records every open, read, write,
truncation to another length, close and delete it serves in a text file,
and every change of a file's policy by a rename, link or unlink, so cache
policies can be compared offline on real traffic:

```toml
[trace]
path = "/var/lib/tierfs/trace.tsv"   # absolute, not inside the mountpoint or a layer
max_size = "2G"                      # default "1G", at least "1M"
```

Once the file holds `max_size` bytes, tierfs renames it to `<path>.1`
(replacing an older one) and starts a new file, so at most twice
`max_size` is on disk. A restart appends to the file. Put it on the root
disk, not on L1: in L1 it would take the space the evictor manages. If
tierfs cannot open or write the file at its start, it exits before it
mounts.

The file has a header of lines that start with `#`:

| header line | meaning |
| --- | --- |
| `# tierfs-trace 1` | the format version |
| `# start ms` | when this file started |
| `# run ms` | when this run of tierfs started its trace (the same in a rotated file) |
| `# chunk 4194304`, `# slot 65536` | chunk and slot size |
| `# l1 total min_free target_free` | the size of the L1 filesystem and the eviction thresholds, in bytes |
| `# upload_delay ms`, `# chunk_quiet ms` | the upload delays |
| `# read_cache bytes ms chunks` | `read_cache_max` (in bytes), `read_cache_window` and `prefetch_chunks` |
| `# whole_fetch 0\|1` | whether reads may fetch whole files |
| `# default pinned\|tiered` | the default policy |
| `# rule name pinned\|tiered early` | one per `[[rule]]`, `early` is `0` or `1` |

Then one tab-separated record per line, times in milliseconds since the
epoch:

| record | meaning |
| --- | --- |
| `O t handle blob ino write` | a handle was opened (`ino` is `-` for a handle opened by blob id) |
| `R t handle blob off len layer rule` | bytes read, `layer` is `1` or `2` |
| `W t handle blob off len rule` | bytes written |
| `T t handle blob len` | the length a truncation set |
| `C t handle` | the handle was closed |
| `D t blob` | the blob was deleted |
| `P t blob pinned\|tiered early rule` | a rename, link or unlink, or the retag at the start of tierfs (after a change of the rules), changed the state of the blob: `pinned` if a pinned file uses it, `early` (`0` or `1`) if the evictor may punch its chunks, and the rule of its first path. A rename between two rules of the same policy and early flag writes no `P` record, so the blob's later records keep the rule name of the old path |
| `X t count` | events dropped since the last `X` record |

Contiguous reads or writes of a handle within a second are merged into one
record, so records can be up to about a second out of time order. The
rule names of `R`, `W` and `P` records come from the metrics and need
`metrics_listen`; without it they are `-` (a reserved rule name). A blob
the metrics do not track gets `untracked`. The trace costs the
filesystem one non-blocking send of a 64-byte event per operation into a
queue of 65,536 events; a writer thread formats and writes them. When
the queue is full, events are dropped and counted (`X`), and requests
never wait for the trace. A write error ends the trace with a warning in
the log; the filesystem goes on.

`tools/trace_replay.py` (Python 3, standard library only) replays a trace
against several cache policies at given L1 sizes and prints hits, misses,
fills, evictions and L2 traffic per policy. Lists of values take commas:

```sh
python3 -I tools/trace_replay.py --capacity 40G,90G trace.tsv.1 trace.tsv
python3 -I tools/trace_replay.py --policy lru2,wtinylfu --by-rule --json out.json trace.tsv
python3 -I tools/trace_replay.py --selftest
```

Pass `<path>.1` and `<path>`; the script replays files in the order of
their first records. `--warmup` (default `6h`) leaves the start of the
trace out of the results. The read cache window, its budget and the
read-ahead default to the values in the header. The replay counts
accesses as tierfs does (another run, a second later, and bytes read
before, in 16 KiB blocks; `--no-block-check` drops the last condition),
takes `--fill-delay` (default: the chunk size at `--l2-bandwidth`,
20 MiB/s) for every copy into L1, and evicts down to `target_free` when
writes fill L1, under every policy. Compare policies by `L2 total` and
hit rate together: a policy that copies more into L1 can buy hits with
L2 reads. The default capacity, L1 minus `min_free`, includes the pinned
files that sat in L1 before the trace started, which the replay does not
see until they are read or written; pass a smaller `--capacity` to leave
room for them. The docs at the top of the script describe the model,
what it leaves out, and the policies (`current`, an approximation of
0.4.0, `lru2`, `lru1` and `wtinylfu`).

## Assumptions

**One tierfs instance per database, L1 and L2, and no outside changes to
the blobs.** With `keep_cache`, a second instance or an outside edit of a
blob gives stale reads, even after a reopen. The daemon takes an exclusive
lock on `<db>.lock` (next to the database file, with symlinks in its path
resolved) and refuses to start if another process holds it for more than
2 seconds. `tierfs fsck` holds the lock shared for a moment, before and
after its scan, to tell whether the filesystem is mounted; a daemon that
starts then waits for it. The daemon counts its starts in the lock file,
so fsck also notices a daemon that started and ended during its scan. Bind
mounts of the database's directory share the lock file. Do not hard-link
the database file into another directory or bind-mount the file alone:
the copy gets a lock file of its own, and SQLite does not support it.

**tierfs is the only allocator on each layer's filesystem.** The L1 and L2
directories should each sit on a filesystem (partition, volume or share)
that nothing else writes to. tierfs relies on this in these places:

- `fallocate` only records a reservation in the metadata and allocates
  nothing on disk. Mode 0 also extends the file (the new range reads as
  zeros), `FALLOC_FL_KEEP_SIZE` only reserves, other modes return
  `EOPNOTSUPP`. A file that shares its blob with a copy is made private
  first. A truncation cuts the reservation down, and it is dropped when the
  blob is evicted from L1 or deleted. A file that is not in L1 at all needs
  no reservation inside its size, which is in L2: `fallocate` there
  records nothing and fetches nothing. Past the end of such a file it
  fetches the file first.
- `fallocate` checks against the effective free space: it returns `ENOSPC`
  when `free - outstanding - request` would drop below `min_free` after
  evicting everything evictable, even if the disk physically has room. This
  also applies without L2, where nothing can be evicted.
- `statfs` subtracts the outstanding reservations (reserved bytes the file
  has not allocated yet) from Avail, and without L2 also from Free.
- The evictor counts outstanding reservations as used space.
- `statfs` takes the size and free space of the filesystem as tierfs's
  own: with L2, `df` shows the size of the L2 filesystem and as Used
  everything on it. Another user of that filesystem shows up as tierfs data
  and lowers Avail.

**What breaks if the assumption doesn't hold.** If other processes share the
L1 filesystem (the OS, containers, logs, other caches), they can take space
that tierfs has promised to a reservation. A write into a reserved range can
then fail with `ENOSPC`, although `fallocate` succeeded. Eviction also
reacts late, because space taken by others only shows up in the next check
of the free space.

**L1 punches holes.** The second eviction stage frees uploaded chunks with
`fallocate(FALLOC_FL_PUNCH_HOLE)`. ext4, XFS and Btrfs support it. On an L1
filesystem without it, tierfs logs a warning and evicts whole files only.

**Mitigations when a dedicated filesystem isn't possible.** Set `min_free`
large enough to absorb the other users' growth, and monitor
`tierfs_l1_free_bytes` and `tierfs_l1_available_bytes`.

## Setting up a host

A systemd unit is in [`deploy/tierfs.service`](deploy/tierfs.service).

1. **L1.** Give L1 a dedicated filesystem or volume (see
   [Assumptions](#assumptions)). Plan its size for all pinned data plus a
   cache for tiered data, and set `min_free` and `target_free` so that
   eviction starts well before the disk is full.
2. **L2.** Mount the remote storage (for example a kernel CIFS or NFS
   mount) and create a directory for tierfs on it. tierfs refuses to start
   if the directory is missing, so an unmounted share cannot fill the local
   disk. Use a kernel mount, not another FUSE layer with its own cache: tierfs
   already caches in L1.
   A kernel CIFS mount needs `keyutils` (`apt install keyutils`): the CIFS
   client resolves the server name again on reconnect only through its
   `/sbin/key.dns_resolver`, and without it stays on the old address when
   the server moves. tierfs warns at startup if the helper is missing.
3. **Key.** With `encrypt = true`, create the key file
   (`head -c 32 /dev/urandom > /etc/tierfs/l2.key; chmod 600 /etc/tierfs/l2.key`)
   and keep a copy outside the host. Without it the L2 data cannot be read.
4. **Config.** Copy `examples/tierfs.toml` to `/etc/tierfs/config.toml` and
   adjust the paths and rules. Create the directories it names.
5. **Unit.** Install the unit and adjust the mountpoint in it. Add the L1,
   L2 and database paths with `RequiresMountsFor=` in a drop-in
   (`systemctl edit tierfs`). Then
   `systemctl daemon-reload && systemctl enable --now tierfs.service`.
   Check with `findmnt --source tierfs`.
6. **Backups.** Back up the metadata database regularly (for example with
   `sqlite3 meta.sqlite ".backup ..."`). The blobs alone carry no names.

**Containers.** For containers to see the mount, start them after
`tierfs.service`, run tierfs in the host mount namespace (the unit sets no
`PrivateMounts` or similar), and bind a parent directory of the mountpoint
into the container with `rslave` (or `rshared`) propagation, for example
`-v /mnt:/mnt:rslave`. A plain bind of the mountpoint itself keeps showing
the old, dead mount after tierfs restarts.

**Restarts.** Stop the applications that use the mount before stopping
tierfs. Otherwise the unmount is lazy and tierfs keeps running until they
close their files (systemd kills it after `TimeoutStopSec`).

**Moving data in.** Copy existing data in through the mount (into a pinned
path to keep it local, or a tiered path to upload it). Writing into the
store directories directly bypasses the metadata.

## Releases and deployment

### CI

`.github/workflows/ci.yml` runs on pushes to `main`, on tags, and on pull
requests. A branch push without a pull request runs no CI, so each change
runs once. Pull requests from forks use the `pull_request` trigger, so they
get a read-only token and no secrets. A new push to a pull request cancels
the run still going for it. Runs on `main` and on tags are never cancelled.

All workflows default to `contents: read`. Only the `publish` job of the
release workflow has write access.

The CI workflow has three jobs:

- `lint` runs `cargo fmt --all --check` and
  `cargo clippy --workspace --all-targets --all-features -- -D warnings`.
- `test` runs `cargo test --workspace --all-features`.
- `mount` installs `fuse3`, checks that `/dev/fuse` exists, runs the ignored
  mount tests (`cargo test --workspace --all-features -- --ignored`),
  builds the `tierfs` binary and runs `tests/e2e.sh` and
  `tests/e2e_noop.sh` with `TIERFS_BIN` set to the debug binary.

The `mount` job is required. GitHub-hosted Ubuntu runners are virtual
machines with `/dev/fuse` and passwordless sudo, so a real FUSE mount is
expected to work there. This is not confirmed until the first green run. If a
runner can't mount, the job fails with an error that names the cause. The job
is never skipped. If mounting on the runners turns out not to work, set
`continue-on-error: true` on the job and note that in this section.

All jobs use the Rust toolchain pinned in the `toolchain:` input of
`dtolnay/rust-toolchain` (1.99.1 when this was written). Raise it by hand.
Dependabot does not update it.

Every action is pinned to a full commit SHA, with the tag as a trailing
comment. Dependabot checks cargo dependencies and the pinned actions weekly
and opens pull requests that update both the SHA and the comment.

### What the release depends on

The release workflow assumes:

- the binary crate is `tierfs-bin` with `version.workspace = true`, and its
  binary `tierfs` supports `--version`;
- `examples/tierfs.toml`, `deploy/tierfs.service` and `README.md` exist at
  these paths in the repository;
- `tests/e2e.sh` reads the path of the binary from `TIERFS_BIN`.

### Releasing

1. Set `version` in `[workspace.package]` of `Cargo.toml` to the new version
   and run `cargo build` so `Cargo.lock` picks it up. Commit both.
2. Tag the commit and push the tag:

   ```sh
   git tag -a v0.2.0 -m "tierfs 0.2.0"
   git push origin v0.2.0
   ```

3. The `build` job of `.github/workflows/release.yml` runs with read-only
   permissions. It fails if the tag doesn't match the version of the
   `tierfs-bin` crate. It builds a static `x86_64-unknown-linux-musl` binary
   with `musl-tools`, checks with `file` and `ldd` that the binary has no
   dynamic dependencies, and runs `tierfs --version`. It packages
   `tierfs-<version>-x86_64-linux-musl.tar.gz`, a directory with:
   - the `tierfs` binary,
   - the example config `tierfs.toml`,
   - the systemd unit `tierfs.service`,
   - `install.sh`,
   - `README.md`.

   The tarball is reproducible: entries are sorted by name, owned by uid and
   gid 0, and carry the commit time as mtime. `SHA256SUMS` holds its
   checksum.
4. The `publish` job creates a build provenance attestation for the tarball
   and the GitHub release with the tarball and `SHA256SUMS`. A tag with a
   hyphen, such as `v0.2.0-rc1`, becomes a pre-release. Re-running the job
   for an existing release replaces its assets.

To check where a tarball came from:

```sh
gh attestation verify tierfs-0.2.0-x86_64-linux-musl.tar.gz --repo acul021/tierfs
```

### Installing a release

Run `install.sh` by hand as root on the target host. Take it from the same
release tag you install, not from `main`:

```sh
v=0.2.0
curl -fsSLO "https://raw.githubusercontent.com/acul021/tierfs/v$v/deploy/install.sh"
sudo bash install.sh "$v"
```

After the first install, the script of the installed release is also at
`/usr/local/share/tierfs/install.sh`.

The script:

1. Downloads the tarball and `SHA256SUMS` from the public release with curl,
   over HTTPS only, redirects included. With `TIERFS_USE_GH=1` it uses
   `gh release download` instead.
2. Verifies the tarball against `SHA256SUMS` and stops on a mismatch, before
   it extracts or installs anything. With `TIERFS_VERIFY_ATTESTATION=1` it
   also runs `gh attestation verify` on the tarball.
3. Refuses a tarball with entries outside its top directory, or with
   anything other than regular files and directories, such as symlinks.
   It extracts without keeping the owners from the tarball.
4. Saves the current binary as `/usr/local/bin/tierfs.prev` and the current
   unit as `/usr/local/share/tierfs/tierfs.service.prev`, then installs the
   new binary. Every file is written to a temp file and renamed into place,
   so a running tierfs keeps its old binary. If the installed binary is
   already the same version, the script leaves the binary and the saved
   pair alone. Temp files are removed if the script fails.
5. Installs `/etc/systemd/system/tierfs.service` only if it differs from the
   installed unit, and then runs `systemctl daemon-reload`.
6. Installs the example config as `/usr/local/share/tierfs/tierfs.toml.example`.
   It never touches the live config.
7. Prints the next steps. It never starts or restarts the service.

#### First install

On the first install the script prints these steps:

1. Create the config at the path the unit passes to `--config`, starting
   from `/usr/local/share/tierfs/tierfs.toml.example`.
2. Create the directories and the key file the config refers to.
3. `systemctl enable --now tierfs.service`, then check
   `systemctl status tierfs.service` and `findmnt --source tierfs`.

#### Upgrades

The new binary takes effect when the service next starts. Restarting a FUSE
mount while applications have files open in it breaks those applications, so
do it in a maintenance window:

1. Stop the applications that use the mount.
2. `systemctl stop tierfs.service`. This unmounts and waits for the tier
   engine to shut down.
3. Check with `findmnt --source tierfs` that the mount is gone.
4. `systemctl start tierfs.service`, then check `systemctl status
   tierfs.service` and `findmnt --source tierfs`.
5. Start the applications again.

**0.4.1 adds the trace** (see "Trace"): a new optional table `[trace]`
with `path` and `max_size`, and the replay script
`tools/trace_replay.py`. Without the table nothing changes, with one
exception: a `[[rule]]` named `-` is now an error, since the trace uses
`-` for records without a rule name.

0.4.1 also counts failed L2 operations in `tierfs_l2_errors_total` and
adds the gauges `tierfs_l2_up` and `tierfs_l2_last_ok_timestamp_seconds`
(see "Metrics"), logs the first L2 failure of each file, and warns at
startup if L2 is a kernel CIFS mount without `keyutils`.

**Upgrading to 0.4.0 changes how reads use L1.** 0.4.0 adds the read
cache (see "Fetches and eviction") and changes a default:

- `whole_fetch` now defaults to `false`. Reads of evicted files no longer
  bring whole files back into L1 by the episode rules (`episode_gap`,
  `admit_window`, `admit_bytes`). Set `whole_fetch = true` in `[tiering]`
  for the behaviour of 0.3.x.
- Chunks that are read again stay in L1 instead, in a read cache of up to
  10 % of the L1 filesystem. New keys in `[tiering]`: `read_cache_max`
  (default `"10%"`, `0` turns the cache off), `read_cache_window`
  (default `1h`) and `prefetch_chunks` (default `4`). The cache needs an
  L1 filesystem that can punch holes; without it the cache turns itself
  off.
- New metrics: `tierfs_read_cache_*` and `tierfs_prefetch_*` (see
  "Metrics").

A version that changes the schema of the metadata database migrates it on
its first start, and the previous binary refuses the migrated database.
Before a migration the database is copied to `<db>.v<version>.bak` next to
it (`<db>` is the `db` path of the config, after symbolic links): the
migration from schema version 1 (releases before chunk tracking) writes
`<db>.v1.bak`, the one from version 2 (0.2.x) to version 3 (0.3.0, slot
bits instead of chunk digests) writes `<db>.v2.bak`. A version 1 database
migrates to version 3 in one step and leaves `<db>.v1.bak`. The service
does not start if the copy fails. The copy is consistent and includes what
the WAL file held. It gets the file mode of the database. The copy and the
migration each need free space of about the size of the database in its
directory; if either fails, the error says which step failed and how many
bytes it needs, and the database stays at its old version. Free space and
start the service again. The copy is only useful for a rollback (below).
Delete it once the upgrade works: after the first upload, punched chunk,
write or change of a name, a rollback to it is no longer safe anyway.

The migration to version 3 drops the chunk digests of 0.2.x. Chunks that
were in L2 before it have no slot bits: they are read as they are, without
the check for holes, until their next upload.

#### Rollback

```sh
sudo bash /usr/local/share/tierfs/install.sh --rollback
```

This swaps `/usr/local/bin/tierfs.prev` with `/usr/local/bin/tierfs`, and
the saved unit with the installed unit if they differ (followed by
`systemctl daemon-reload`). It swaps with `mv --exchange` where the system
supports it. Elsewhere it uses a hard link and a rename, so the binary path
always exists. A second `--rollback` restores the newer version. Like an
install, it does not restart the mount. Restart it with the upgrade steps
above.

A rollback across a schema migration also needs the old database, since
the previous binary does not start with the migrated one. The migration is
one-way, and a rollback to the copy (`<db>.v2.bak` from 0.2.x,
`<db>.v1.bak` from older releases) is only safe if nothing changed
since the upgrade: no chunk was punched, no file, directory or link was
created, written, renamed, linked or deleted, no mode, owner or mtime
changed, and nothing was uploaded or evicted. The counter
`tierfs_chunks_punched_total` starts at 0 at each start of the daemon, so a
0 there does not show that no chunk was punched since the upgrade; the
fsck line below is the check. Names created since the upgrade would be
gone after a rollback, and their store files would hold the only copy of
their data. A binary before 0.2.0 knows only whole-file flags. It would
take a file with punched chunks for wholly in L1, read the punched ranges
as zeros and may upload those zeros over the good copy in L2. A 0.2.x
binary would not know the slot bits of uploads since the upgrade, and a
chunk uploaded slot by slot after the upgrade has no digest it could
check. Its fsck would call the L2 copy that holds the only copy
of those chunks wasted space. It would take a file written since the
upgrade but not yet uploaded for clean, and may evict it before it is
uploaded. If any of this may have happened, do not roll back the database.
Keep the migrated database and the newer binary, or fix the problem forward.

To check, run `tierfs fsck` with the newer binary while the service is
stopped (after `install.sh --rollback` that binary is
`/usr/local/bin/tierfs.prev`). It ends with a line on the rollback of the
database to the newest copy by modification time (`<db>.v2.bak` or
`<db>.v1.bak`; if both have the same time, the one of the higher version,
`<db>.v2.bak`): "safe now"
if every blob still has the size and
chunk state of the copy and every file, directory and link reachable from
the root its entries, kind, size, mode, owner, mtime and link target,
otherwise "NOT safe" with the number of blobs that changed, are new or are
gone and the number of inodes that differ. Roll back the database only
after "safe now": with the service stopped, move the migrated database
aside (`<db>`, and `<db>-wal` and `<db>-shm` if they exist), copy the
backup that fsck named (`<db>.v2.bak` or `<db>.v1.bak`) to `<db>`, then
start the service.

The metadata then goes back to its state at the upgrade; after "safe now"
that is the state the migrated database had. Run `tierfs fsck` (the
previous binary now) afterwards, and delete nothing that it lists as unknown or as wasted
space: a store file that it calls unknown belongs to a file created since
the upgrade and is the only copy of that file's data. Keep the migrated
database you moved aside until you are sure nothing is missing.

## Known limitations

This is a draft. Among others:

- Truncating an evicted or shared file to another size fetches or copies
  it first. If an evicted file does not fit into L1, the truncation fails
  with `ENOSPC`. A truncation to the size the file has changes nothing
  and fetches nothing.
- `fallocate` inside the size of an evicted file promises no L1 space: the
  first write after it fetches the file and can fail with `ENOSPC`.
- `readdir` offsets are positions, so entries added or removed between two
  calls on one open directory can be skipped or repeated.
- A fetch brings a whole file back into L1. Eviction punches chunks only
  out of `upload_early` files; the last chunk of such a file stays.
- Write metrics use the policy a file had when it was opened.
- A crash between an upload and its sync point makes the next run upload
  every slot with data of the affected chunks again, not only the slots
  that the crash lost.
- After a crash between a shrink of a file and its next upload, L2 may
  keep old bytes in slots that are zeros now, until they are written
  again; reads return zeros there (the slot bits say so), only the space
  stays used.
- Since 0.3.0 the metadata keeps no digest of the chunks in L2, only which
  slots hold data. Reads and `tierfs fsck` detect slots of L2 that lost
  their data (holes), not stale or foreign bytes in L2: tierfs assumes it
  is the only writer of L2 (see [Assumptions](#assumptions)). With
  `encrypt = true` the authentication of each slot still rejects corrupted
  slots and slots moved from elsewhere, but not an older copy of the same
  slot.
- The crate docs (`cargo doc --open`) list the known gaps of each layer.
  [DESIGN.md](DESIGN.md) summarizes them.

## Tests

```sh
cargo test --workspace --all-features
cargo test --workspace --all-features -- --ignored   # mount tests
tests/e2e.sh                                         # real mount in a temp dir
tests/e2e_noop.sh                                    # operations that change no data
python3 -I tools/trace_replay.py --selftest          # the trace replay
```

`tests/e2e.sh` needs `/dev/fuse`, `fusermount3`, `curl` and `sha256sum`. It
mounts in a temporary directory with a local directory as an encrypted L2,
and always unmounts, also on failure. Set `TIERFS_BIN` to test an existing
binary and `E2E_KEEP=1` to keep the work directory. Step 4c reports the
rate of early uploads of a file being written against the rate of a
whole-file upload on the local machine (`E2E_THROUGHPUT_MB`, default 256);
it checks nothing about speed. Run it with a release binary
(`TIERFS_BIN=target/release/tierfs`) for numbers that mean something.

The no-op suites check that operations which leave a file's bytes as they
are (open and close, `fsync`, attribute changes, renames, links, reads,
whole-file copies, `fallocate` inside the size, truncation to the current
size) cause no upload, no fetch beyond the bytes read, no dirty chunk and
no new write time. They run for five states of a file: evicted, clean in
both layers, partly punched (`upload_early`), pinned and never uploaded,
and written within `upload_delay`. The engine suite is in
`crates/tier/src/tests/noop.rs`, the FUSE suite in
`crates/fuse/src/noop_tests.rs` (feature `real-tier`), and
`tests/e2e_noop.sh` makes the same syscalls on a real mount (it also needs
`python3`). `ftruncate` and `open(O_TRUNC)` may move the mtime and ctime
(Linux sends a new mtime with both). `truncate(2)` on a path to the
current size moves neither in tierfs, which POSIX allows; ext4 and tmpfs
move both. A
known bug can be marked in the suites as an ignored test whose reason
starts with `bug:`, and in `tests/e2e_noop.py` with a reason that
`E2E_KNOWN_BUGS=1 tests/e2e_noop.sh` runs. None is marked now.

## License

MIT, see [LICENSE](LICENSE).
