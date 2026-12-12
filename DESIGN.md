# tierfs design

This document describes how tierfs works and which assumptions it makes. The
crate docs (`cargo doc --open`) have the details of each layer.

## Goal

tierfs is a FUSE filesystem for applications that write files randomly and
then read them for a long time. New data lands on fast local disk. Finished
data moves to cheaper remote storage, and the local disk keeps a cache of it.
The application sees one directory tree and does not know where a file's
bytes are.

## Layers

tierfs has two storage layers:

- L1 is a local directory. Random writes go here, and it caches data whose
  long-term home is L2.
- L2 is any other directory, typically on a network filesystem mount such as
  CIFS/SMB or NFS. It is optional.

Both layers are blob stores of the same kind (`LocalDirStore`): a flat
directory of blobs under `blobs/<first two hex chars>/<id>`, with uncommitted
blobs in `tmp/`. A new blob is written to `tmp/`, synced, and renamed into
place, so a reader never sees a half-written blob. tierfs never creates the
root of a store. If L2 points at a mountpoint that is not mounted, startup
fails instead of filling the local disk. While running, the store checks the
device id of its root before it creates or commits a blob, so an unmount
during operation gives I/O errors instead of local writes.

## Policies and prefix rules

Every path has one of two policies:

- `pinned`: L1 is the storage. The file is never uploaded and never evicted.
  This suits files that are still being written.
- `tiered`: L2 is the storage and L1 is a cache. A file is uploaded once it
  has not been written for `upload_delay`. Its L1 copy may be evicted after
  that.

The config lists `[[rule]]` entries, each with a path prefix and a policy.
Rules match whole path components (`/a` matches `/a/b`, not `/ab`), and the
longest matching prefix wins. `default_policy` covers paths no rule matches.
Without L2 every path is pinned.

The metadata stores the effective policy on each inode. A rename, a link or
a change of the rules retags the affected subtree. At startup tierfs retags
the whole tree, so a changed config takes effect on the next start. A file
with several hard links is pinned if any of its paths is pinned.

## Blobs and names

File contents live in blobs addressed by a random 128-bit id. Names,
directories, attributes and the location of each blob live only in a SQLite
database (`db` in the config). A blob store never sees a file name.

This has three consequences:

- A rename or move is a metadata change, even between a pinned and a tiered
  directory. Moving a finished file into a tiered directory copies nothing.
  The upload happens later in the background.
- L2 learns nothing about the directory tree, only blob ids and sizes.
- The blobs alone cannot be turned back into files. The database needs its
  own backups.

The database holds three tables: `inodes`, `dentries` (one row per name) and
`blobs` (size, layer flags, timestamps, reservation). The reference counts of
a blob are computed from `inodes` with an index, so no counter can drift.
Deleting the last reference deletes the blob row in the same transaction.

## Whole-file copies and copy on write

`copy_file_range` of a whole file into an empty file (what `cp` does with
GNU coreutils 9 and later) does not copy data. The destination inode points
at the source's blob, so both files share it.

A shared blob is uploaded if at least one of the inodes that use it is
tiered. It may be evicted only if none of them is pinned. So copying a pinned
file into a tiered directory costs no data copy: the shared blob gets
uploaded and stays in L1 until the pinned original is gone.

The first write to a file whose blob is shared copies the blob first (copy
on write). The write fails with `ENOSPC` if the copy does not fit into L1. The engine checks the reference count on every write, not only on
the first, because it is not told about every new sharer.

After a shared copy the kernel's page cache of the destination is stale, so
tierfs invalidates it. This is the only change of file content that bypasses
the kernel's write path, which is why `keep_cache` (keep the page cache across
opens) is safe.

## Reads, uploads and fetches

Writes always go to L1. A tiered file that was written becomes dirty. An
upload worker streams it to L2 once it has been quiet for `upload_delay`,
then marks it clean. If a write happens during the upload, the blob stays
dirty and is uploaded again later.

A read of a file whose blob is in L1 is served from L1. A read of an evicted
file is served at once, by range. Whether it also brings the whole blob back
into L1 is the admission rule:

- Reads of one blob with gaps shorter than `episode_gap` form an episode.
  Opens and closes do not split an episode.
- A second episode within `admit_window` after the end of the previous
  one, or an episode that read more than `admit_bytes`, admits the blob.
  So does a pinned inode that uses it.
- An admitted blob is still not fetched if it is larger than
  `max_fetch_fraction` of the L1 filesystem, or if it does not fit into the
  effective free space above `min_free` (free space minus outstanding
  reservations minus the bytes running fetches still copy) even after an
  eviction pass.
- Until then, and for blobs that are denied, reads go to L2 directly and
  write nothing to L1. A denied blob is asked about again after at most
  `episode_gap`.

The episodes live in a bounded in-memory map (100,000 blobs, least recently
read dropped first) that only reads from L2 update. The motivation is an
application that keeps many files open for a long time and reads each of
them now and then: fetching every touched blob filled L1 to 100% while
the evictor skipped the open files.

An admitted read fetches through a shared fetch:

- The admitting read starts a fetch of the whole blob into a temporary blob
  in L1. The fetch tracks which 64 KiB chunks it already holds.
- Each read copies the chunks of its range that are missing from L2 into the
  temporary blob and serves the range from there. A chunk that another
  thread is copying is waited for, not copied twice.
- A fetch worker copies the remaining chunks in order and skips the ones the
  reads filled. When every chunk is present, the temporary blob is committed
  and the file is served from L1.

Within a fetch every byte crosses L2 once, and concurrent readers share one
fetch. A write to an evicted file waits until the whole blob is in L1. It
skips the episode rule, but if the blob does not fit into L1 even after an
eviction pass, the write fails with `ENOSPC`.

A fetch, an upload, an eviction and a delete of the same blob never run at
the same time. A delete cancels an upload or fetch in progress, which then
stops at its next 1 MiB chunk.

## Eviction

An eviction thread checks the free space of the L1 filesystem every
`evict_interval`. When free space drops below `min_free`, it evicts the L1
copies of clean tiered blobs, least recently used first, until `target_free`
is free again. "Used" means opened or read. Writes and closes do not count.
A blob is never evicted while it has an open writer, while it is dirty, or
while any inode that uses it is pinned.

Open read handles do not keep a blob in L1. The evictor marks the blob as
not in L1, bumps an eviction counter of the blob, checks once more that no
writer appeared and nothing was written (and undoes the eviction if one
did), and deletes the L1 copy. A handle that reads from L1 compares that
counter with the value it saw when it opened the L1 file, one atomic load
per read. When the value changed, it drops the L1 file and reads from L2,
or from a new L1 copy if the blob was fetched back meanwhile. Idle handles
drop the file at once, so the space comes back without waiting for them.
A clean blob without a writer has the same bytes in both layers, and a read
still in flight on the deleted file reads the old file, which stays intact
until it is closed. The exception is a writer that opens the file inside the
eviction window and writes to the L1 copy before the evictor marks it out of
L1: the evictor then undoes the eviction, but until it does, L2 holds older
bytes. So while the evictor holds the blob, a reader that finds it out of L1
waits for the evictor to finish instead of reading L2, and then reads from
whichever layer has the blob. A handle that stays on L2 while the file is
fetched back, rewritten and uploaded again opens the new L2 copy on its next
read.

Eviction works on whole blobs. A large file is evicted or fetched as a
whole.

`fallocate` does not allocate on L1. It records a reservation in the
metadata. The evictor counts the part of a reservation that the file has not
written yet as used space, and `statfs` subtracts it from the available
space.
`fallocate` fails with `ENOSPC` if the reservation would push the effective
free space below `min_free` even after evicting everything evictable.

## Space reported by statfs

`statfs` treats the layers as an ordered list, hottest first, where each
layer is a cache or a storage layer. With L2, L1 is a cache and L2 the
storage. Without L2, L1 is the storage. A pure function
(`tierfs_core::fs_space`) combines one entry per layer, so a further layer
only adds an entry:

- `f_blocks` and `f_bfree` are the size and free space of the storage
  layers, summed if there are several, minus their pending bytes. Every
  layer is dedicated to tierfs, so Used in `df` (`f_blocks - f_bfree`) is
  what tierfs stores, plus the dirty data that still waits for upload.
  Summing assumes that the storage layers hold disjoint data. A layer that
  holds copies of colder data (an L2 in front of an L3, say) is a cache
  layer in this model.
- `f_bavail` is the minimum over the layers a write passes: the headroom of
  every cache layer, and the summed headroom of the storage layers. The
  headroom is `free + evictable - pending - min_free`, never below 0.
  Evictable bytes count only for cache layers.

For L1, evictable bytes are the clean blobs in L2 that are not pinned and
have no writer (readers do not block eviction). Pending bytes are the
outstanding reservations plus what fetches and copies on write still bring
into L1, the same numbers `reserve` and `make_room` check. For L2, pending
bytes are the dirty blobs that wait for upload, so Avail does not promise
L2 space that uploads still need. A dirty blob that replaces an older L2
copy counts in full, and the overhead of encryption is ignored. So
`f_bavail` is what a write can use now, and an application that checks
free space before it writes gets a number bound by L1.

`f_bavail` can be below `f_bfree`, so Size in `df` is not Used plus Avail,
as with the reserved blocks of ext4. Without L2, `f_bfree` is the L1 free
space minus the pending bytes, and `f_bavail` also subtracts `min_free`.

`statfs` runs on the FUSE threads and never waits for L2 or runs a
metadata query over all blobs. A background thread recounts the evictable
and dirty bytes every 2 seconds, but only if `statfs` or the gauges read
them since its last pass, so an idle mount runs no queries. The counts can
be two intervals old and look at 100,000 blobs at most. `reserve` and
`make_room` do not use them; they count for themselves. A second thread
asks L2 for its space at the same interval. `shutdown` does not join it, so a hanging network mount
blocks only that thread. `statfs` uses the last known L2 space; until L2
has answered once, it reports L1 alone as the storage. `start` waits up to
1 second for that first answer. A failing L2 is logged when it starts and
stops failing.

## Encryption

Each layer can be encrypted (`encrypt = true`, with a 32-byte `key_file`).
The encrypted store wraps the plain one and stores every blob in a chunked
format that supports random reads and writes:

- A 144-byte header with a magic value, a format version, a random 16-byte
  salt per file, and two header slots that hold the plaintext length. An
  update writes the older slot, so a torn header write leaves the previous
  length readable.
- 64 KiB plaintext chunks, each stored at a fixed offset as
  `nonce || ciphertext || tag` with XChaCha20-Poly1305 and a fresh random
  nonce on every write.
- The associated data of each chunk binds the format version, the salt, the
  blob id and the chunk index. A chunk moved within a blob, copied from
  another blob, or taken from another upload of the same blob fails
  authentication.
- A chunk area that is all zeros on disk is a hole and reads as zeros.

With L2 encrypted, the remote side sees random blob names and ciphertext,
and the sizes of the blobs. The format does not detect the rollback of a
chunk or of a whole file to an older valid version, or a chunk zeroed into a
hole.

## Metrics

With `metrics_listen` set, tierfs serves Prometheus metrics in the
OpenMetrics text format at `/metrics`. Besides the usual counters (reads by
layer, writes, uploads, fetches, evictions, FUSE operations and errors), the
metrics answer one design question: is whole-blob eviction good enough, or
does tierfs need to evict parts of a blob?

The signals for that are the read coverage of a blob at eviction (how much
of it was read while it was in L1, at 4 MiB granularity), refetches (blobs
fetched back soon after they were evicted), and the idle time at eviction.
The fetch admission reports its decisions by reason
(`tierfs_fetch_admissions_total`), and evictions of open files have their
own counter (`tierfs_evict_open_blobs_total`).
Every tiering series has a `rule` label taken from the matching
`[[rule]]`, so the answer can differ per directory. The number of series
grows with the number of rules, not the number of files.

## Assumptions

tierfs is correct only under these assumptions:

- tierfs is the only allocator on the filesystem of each layer, L1 and L2.
  Reservations, `statfs` and the evictor all assume that free space changes
  only through tierfs. If other processes write to the L1 filesystem, a
  write into a reserved range can fail with `ENOSPC` although `fallocate`
  succeeded, and eviction reacts late. Put L1 on a dedicated filesystem, or
  set `min_free` large enough for the other writers. `statfs` reports the
  size and free space of the storage layer (L2, or L1 without L2) as
  tierfs's own, so other data on that filesystem shows up as Used.
- One tierfs instance serves one database, one L1 and one L2. The daemon
  takes an exclusive lock on `<db>.lock` and refuses to start if another
  process holds it. `tierfs fsck` only reads and does not take the lock.
- Nothing outside tierfs changes the blobs. The encrypted store caches
  headers per open file, and `keep_cache` lets the kernel keep file pages
  across opens. An outside edit of a blob gives stale reads, even after a
  reopen. Data must enter through the mount, not by writing into the store
  directories.

## Known gaps

The draft has these known gaps, collected from the crate docs:

- Truncating a file (`O_TRUNC` or `truncate`) opens it for writing. If it
  was evicted, the whole blob is fetched first, and the truncation fails
  with `ENOSPC` if the blob does not fit into L1. If it is shared, it is
  copied first, even to truncate to 0.
- An unlink that the kernel sends after the path lookup of an open, but
  before the open request arrives, still deletes the file. The open then
  fails with `ENOENT`.
- A rename over an open target moves the target to a hidden directory first
  and then renames. Between the two steps the target name does not exist,
  although POSIX wants rename to be atomic.
- `create` makes the metadata entry and then opens it. If the open fails,
  the entry is removed again, but another process can see it for that short
  time.
- A write to a `copy_file_range` destination by another process while the
  share runs can be lost.
- `readdir` offsets are positions, not cookies. Entries added or removed
  between two calls on one open directory can be skipped or repeated.
- `copy_file_range` treats a length of 4 GiB minus 4 KiB or more as "the
  whole file", because the kernel clamps the length of a whole-file copy to
  that value. A tool that copies such a long prefix of a larger file into an
  empty destination gets the whole file.
- Write metrics use the policy a file had when it was opened. A rename while
  the file is open does not change the label of later writes.
- The metadata deletes an inode when its last name is unlinked. The FUSE
  layer keeps open files alive by moving them to a hidden directory
  (`/.tierfs-unlinked`) until the last handle is closed.
- SMB servers may refuse to replace or delete a file that is still open
  somewhere. tierfs closes its L2 handles on a blob before it re-uploads or
  deletes it, but other clients of the same share can still cause errors.
- Eviction works on whole blobs.
