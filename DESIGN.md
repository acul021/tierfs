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

- `pinned`: L1 is the storage. The file is never uploaded and never
  evicted, unless its rule sets `upload_early` (below). This suits files
  that are still being written.
- `tiered`: L2 is the storage and L1 is a cache. A file is uploaded once it
  has not been written for `upload_delay`. Its L1 copy may be evicted after
  that.

The config lists `[[rule]]` entries, each with a path prefix and a policy.
Rules match whole path components (`/a` matches `/a/b`, not `/ab`), and the
longest matching prefix wins. `default_policy` covers paths no rule matches.
Without L2 every path is pinned.

A rule may set `upload_early = true`. Files under it are uploaded chunk by
chunk while they are still written (see [Chunks](#chunks)), also under a
pinned rule. Pinning then protects only the chunks that are dirty or not
uploaded yet: uploaded chunks are cache and may leave L1 under space
pressure.

The metadata stores the effective policy on each inode, and whether the
inode uploads early: some path under an `upload_early` rule, and no path
pinned without the option. A file with a hard link under each kind of
path is pinned without early uploads, so its chunks are neither uploaded
early nor punched. A rename, a link or a change of the rules retags the affected
subtree. At startup tierfs retags the whole tree, so a changed config
takes effect on the next start. A file with several hard links is pinned
if any of its paths is pinned. After a retag, a background thread brings
the files that are pinned now and not in L1 back into L1: after a rename
or link the moved subtree, at startup the whole tree. Files that only
`upload_early` paths pin are left out, since their uploaded chunks may
stay punched out of L1.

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
`blobs` (size, chunk state, layer flags, timestamps, reservation). The
reference counts of a blob are computed from `inodes` with an index, so no
counter can drift. Deleting the last reference deletes the blob row in the
same transaction.

The schema has a version (`PRAGMA user_version`). Version 2 added the chunk
state and the early flag of inodes. Opening a version 1 database migrates
it in one transaction: each blob gets chunk bits that repeat its old layer
flags. A blob larger than the largest file size (16 TiB) stops the
migration with an error that names it, and the database stays at version
1; `tierfs fsck` reports such blobs as having a corrupt chunk state and
goes on with the others. Before the migration the database is copied to
`<db>.v1.bak` with `VACUUM INTO` (into an empty file created with the
database's mode, synced, then renamed into place), for a rollback to the
previous binary, which refuses version 2. If the copy fails, the open
fails and the database stays at version 1; the error of the copy or the
migration names the step and the free space it needs. The rollback is safe
only while every blob has the size and chunk state of the copy (the
previous binary reads a punched chunk as data in L1) and every inode
reachable from the root has the directory entries, kind, size, mode,
owner, mtime, link target and blob of the copy (the copy lacks names
created since). `tierfs fsck` compares the two and says whether it is.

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
  So does a pinned inode that uses it, unless only inodes with
  `upload_early` pin it (`punch_allowed`): the pin thread leaves the
  punched chunks of such a blob out of L1, and so does a read, which
  follows the episode rule like a read of a tiered blob.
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

## Opening a file for writing

An open for writing is lazy. It opens the blob like a read would: the L1
file if L1 has the blob (or some of its chunks), else the L2 copy. Until
its first operation that needs write access, the handle is not a writer
either: it counts as an open handle like a reader's, so it keeps neither
a blob in L1 from eviction nor a dirty blob from upload, and its state
follows an eviction like a reader's (see "Eviction"). Some applications
keep their files open read-write for a long time without writing; such a
handle used to keep its blob in L1, and a fetch that its reads started,
until the close.

The handle registers as a writer (`Handle::register_writer`) at its
first write of at least one byte, truncation to another size, or
`make_private` (which `fallocate` calls before it reserves, so a
reservation of a blob in L1 keeps the blob there while the handle is
open), and stays a writer until it is closed. The release undoes only a
registration that happened. The blob comes into L1 on the first
operation that changes data or needs the L1 file:

- a write of at least one byte, and a truncation to another size (both
  through `Handle::modify`);
- `make_private` of a blob that another inode shares (copy on write), and
  the first write to such a blob;
- `fallocate` past the end of a blob that has no L1 file (the reservation
  must have an L1 file to promise space to).

Opens and closes, `fsync`, a write of 0 bytes, attribute changes (`touch`
opens the file for writing), a truncation to the current size,
`make_private` of a blob no other inode uses, and `fallocate` inside the
size of a blob without an L1 file bring nothing into L1. A blob without
an L1 file has no L1 space to promise inside its size: its bytes are in L2,
and a reservation of a blob that left L1 is dropped anyway. So a
`fallocate` there records nothing, and the first write after it can still
fail with `ENOSPC` if the fetch does not fit. Reads through a handle opened
for writing follow the admission rule like any read until the handle
writes.

The state transition of the handle is the one a reader's state already
had when a writer of the same inode came along: `Handle::ready_to_write`
registers the writer and then runs `ready(true)` before the write path
starts (before the space wait, and again before each attempt of
`modify`, before the resize hold). The registration comes before the
layer check of `ready`, in the order the open of a writer had: an
eviction whose re-check for writers comes after the registration undoes
itself, and one whose re-check came before it has already bumped the
eviction counter or cleared `in_l1`, which `ready` sees. It
brings an evicted blob into L1 with `ensure_l1` without the state lock,
or opens the L1 file of a blob with punched chunks for writing (the write
brings back the chunks it touches), and gives the state a writable L1
file. Until then the state is a reader's: it follows the blob when
something else fetches it (`maybe_switch_to_l1`, also to a partial L1
file), drops an evicted L1 file at its next access, and starts over from
metadata when `share` or `refresh_ino` repoints it. The old open did the
same registration and `ready(true)` in `attach`, so a write starts from
the same state as before; only the point in time moved. An open for
writing of an evicted file therefore no longer fails with `ENOSPC`; the
first write does. For a shared writable `mmap` that is the writeback of
the first changed page: the kernel sends the write at `msync`, `fsync`
or on its own later, and an `ENOSPC` of the fetch shows up as an error
of `msync` or `fsync` or of the mapping, not of the open.

A fetch, an upload, an eviction and a delete of the same blob never run at
the same time. A delete cancels an upload or fetch in progress, which then
stops at its next 1 MiB chunk.

## Chunks

Every blob is split into chunks of 4 MiB, a multiple of the 64 KiB chunks
of the encrypted format. The metadata stores per blob the chunk geometry
(`chunk_size` and `chunk_offset`, so a later version can give a blob other
chunks without a schema change) and three bitmaps:

- `l1`: L1 holds the chunk's current bytes.
- `l2`: L2 holds a synced copy of the chunk, current unless `dirty`.
- `dirty`: L1 is newer than L2, or L2 has no copy yet.

A blob of length 0 has one empty chunk. The bitmaps grow with the file,
so a file may be at most 16 TiB (`MAX_FILE_SIZE`, 4 Mi chunks); a write or
truncation beyond that fails with `EFBIG`. The blob-level flags follow from
the bits: `in_l1` means every chunk is in L1, `in_l2` every chunk has a
copy in L2, and `dirty` some chunk is dirty. Whole-blob operations (a
fetch, an eviction, the upload of a blob that has no chunk in L2 yet) set
the bit of every chunk, so the whole-blob behaviour of the earlier sections
is the special case where all chunks have the same bits.

The engine keeps the invariants: a dirty chunk is in L1, a chunk that is
not dirty is in L2, and a chunk is read from L2 only if its `l2` bit is
set. In memory, each chunk also has a write generation, a count of writes
in progress, and its last write and upload time. The engine changes the
bits under a lock per blob and persists the whole bitmap before it
releases the lock. Whole-blob changes (a fetch, an eviction and its undo, a
whole upload, a repair) take the same lock and change the bits in memory
first, so memory is the only writer of a blob's bits and no persist
overwrites a change that another one made meanwhile. A whole-blob change
keeps the chunks of writes in progress dirty, and every write marks its
chunks dirty again when it ends, so such a change cannot leave a written
chunk clean.

Writes. A write first brings the chunks it touches back from L2 if they
are not in L1. Then it marks them dirty. If that changed a bit, the bits
are persisted before the data reaches L1, so a crash cannot leave a clean
chunk whose L1 copy differs from L2. The metadata database commits with
`synchronous = NORMAL`, which survives a crash of the process but may lose
the last commits on a power failure. So the commits that the stores act
on right after them are made durable (`synchronous = FULL`): a chunk that
becomes dirty (before its data write; a growth marks the chunk at the old
end dirty, so it is durable if that chunk was clean), a chunk that becomes
clean with its new digest (it may be punched next, and its digest must
describe the L2 bytes), a chunk or blob that leaves L1 (before the hole
punch or the delete), a dirty chunk that comes back into L1 (the undo of
an eviction that a write overlapped), and a shrink (a chunk upload may cut
the L2 blob to the new length next). Without that, a lost dirty mark could
leave a chunk clean with its old digest while L2 already holds newer bytes
from an in-place upload, and every later read of it from L2 would fail the
digest check; a lost undo would leave the only current copy of a chunk
unmarked in L1. Each such commit syncs the WAL file once: about 1 ms
against 0.1 ms on an NVMe SSD, at most three times per chunk and upload
cycle. Growing a file inside dirty chunks, write times and clean chunks
coming back into L1 keep the cheap commit. `fsync` and `fdatasync` of a
file sync its L1 data and then the WAL file of the database, if anything
was committed with `NORMAL` since the last durable commit (about 0.5 ms;
nothing otherwise), so the size and the chunk bits of the writes before
it survive a power failure. Namespace changes (create, rename, unlink,
whole-file copies) keep the cheap commit too; `fsync` of a directory syncs
the WAL file the same way. Before the files of a blob that such a change
orphaned are deleted from L1 and L2, the WAL file is synced (once for a
batch of deletes), so a power failure cannot bring back a name whose blob
is gone. If the sync fails, the blob stays in both layers and the next
eviction pass deletes it (after a sync); a shutdown before that leaves it
to `tierfs fsck`, which reports it as unknown to the metadata. A chunk upload works only
while the bits in memory are all in the metadata, so it never cuts the L2
blob to a length the metadata does not have.

After the data write the write bumps
the generation of each chunk it touched and persists the new length. A
length change also marks the chunk that holds the end of the shorter
length, and new chunks are dirty holes in L1. If persisting the bits
fails, memory never stays more dirty than the metadata unnoticed: a write
that could not mark its chunks restores the bits and fails; otherwise the
blob is flagged, and its bits are written again with the next change or
the next upload pass, and eviction and chunk uploads skip the blob until
then.

A fetch of a whole blob never replaces an L1 file while the blob has a
dirty chunk: the start and the commit of a fetch check that. At its start
the engine marks dirty chunks without their `l1` bit in L1 again if the
blob's L1 file exists (a crash lost the undo of an eviction), and logs
those without an L1 file as lost; `tierfs fsck` reports both, the first
kind as data to keep, not as wasted space.

Early uploads. An upload worker uploads the dirty chunks of `upload_early`
files that were not written for `chunk_quiet`, while writers are still at
work. It writes each chunk directly into the final L2 blob: the first chunk
of a blob creates and commits an empty L2 blob (once: the engine remembers
it, also when no chunk could be marked uploaded yet), and every chunk upload
opens the current L2 blob, sets its length to the blob's length, writes the
chunk in place and syncs. It also syncs the L1 file it read the chunk from,
since the chunk may be punched or evicted once it is clean: after a power
failure, L1 must not have lost bytes that the metadata calls current.
A whole-blob upload syncs its L1 file before the flip to clean as well. One worker at a time uploads the chunks of a
blob. Only then does it mark the chunk clean and in L2, and only if
the chunk's generation did not change and no write is in progress, so a
write during or after the upload leaves the chunk dirty. Generations come
from one counter per blob and never repeat, so a chunk that a truncation
removed and a growth created again during the upload does not match. A delete cancels
the upload at its next 1 MiB piece. A tiered blob that has chunks in L2
already uploads only its dirty chunks the same way (after `upload_delay`,
without writers). A blob with no chunk in L2 and no `upload_early`
inode is uploaded whole, as before. It is marked clean only if the
blob's generation counter did not move since the copy started, no write is
in progress and no change of the bits is unsaved: a write whose record
failed does not change `last_write`. A blob whose chunks are all uploaded is
clean, so moving a finished early file to a tiered path uploads nothing.

A chunk that is a hole in the L1 file (`SEEK_DATA` finds no data in it:
the file grew over it with `truncate` or after a `fallocate` reservation,
and nothing was written there) is uploaded without data. If it lies past
the old length of the L2 blob, growing the L2 blob made it a hole there
too, which reads as zeros in both stores; inside the old length the upload
punches the range in L2 (or writes zeros where L2 cannot punch). The chunk
is then clean with the digest of its zeros. On stores that cannot tell
holes (the default of `BlobFile::has_data`), every chunk counts as data.
`SEEK_DATA` is only a hint: some filesystems had bugs that reported fresh
data as a hole. The upload reads such a chunk anyway (a hole costs no
device I/O) and treats it as a hole only if it holds nothing but zeros.

Chunks with holes. A writer that fills a file out of order (pieces in
random order, without preallocation) leaves chunks that hold one piece and
wait for the next. Pieces need not line up with the 4 MiB chunks, so a
chunk often holds the end of one piece and the start of another that
arrives minutes later. Uploaded once quiet, such a chunk would be dirty
again when the second piece arrives, and uploaded twice. An early upload
therefore skips a quiet chunk that still has a hole in L1: some range of
the chunk inside the file that `BlobFile::has_hole` reports as a hole
(`SEEK_HOLE` on a plain L1 file; on an encrypted one, a 64 KiB slot whose
inside has no data), or a chunk that holds the end of the file before the
end of the chunk while the blob has a registered writer (a handle that
wrote to it, registered on its first write), since a writer that grows the
file fills the rest. Without a registered writer the file counts as
finished, and its last chunk goes up once quiet, so a small finished file
does not stay dirty in L1 for `chunk_hole_wait`. A
chunk that is a hole as a whole (no data at all, see above) is not
skipped; it is uploaded without data. A skipped chunk is uploaded once it
has no hole, while a write waits for space or L1 is below `min_free`, once
it was not written for `chunk_hole_wait` (default 30 minutes, so a stalled
writer does not keep the data in L1 only), or by the usual path once the
file left its `upload_early` rule (moved away, then after `upload_delay`).
`chunk_hole_wait = 0` turns the check off. The check is a hint for skipping,
never for correctness: a hole it misses uploads the chunk early as before,
a hole it reports wrongly delays the upload, and skipping an upload is
always safe. Stores that cannot tell holes (the default of
`BlobFile::has_hole`) report none, so every quiet chunk goes up as before.
If the L1 file cannot be opened for the check, every quiet chunk goes up.
Under pressure the upload does not look for holes at all: it takes every
quiet chunk.
`tierfs_chunks_deferred_holes_total` counts the skipped chunks, each once
per deferral episode: a flag in memory, set on the first skip and cleared
whenever the chunk becomes clean, by its own upload or a whole-blob one. A
restart or a reload of the cell starts without the flags and may count a
chunk again. `tierfs_chunks_holes_forced_total{reason}` counts the chunks
uploaded with holes after `chunk_hole_wait`, and, as `pressure`, the
chunks with the flag set that an upload under pressure took.

The check has a cost per pass: each pass visits each blob that was a
dirty early blob when the pass started, once, and, for each quiet dirty chunk, asks L1 for its data and holes
(`SEEK_DATA` and `SEEK_HOLE` on a plain L1 file). On some filesystems
these calls flush the file's dirty pages first, so a pass over many large
files being written can cause writeback that the writers would otherwise
have batched. This is a known cost, not a correctness issue.

Upload passes. Each upload worker runs passes: first the early blobs, then
the others. At its start a pass reads the ids of all dirty early blobs in
one query, oldest write first, and then visits each of them once, so blobs
with no chunk to upload yet (being written, or with holes) cannot hide the
blobs behind them. Writes during the pass do not change that list: a blob
written all the time is visited like the others, and the walk ends after
as many visits as the list has ids, so the rest of the pass runs. A blob
that becomes a dirty early blob during the pass waits for the next
pass. The other blobs are those quiet for `upload_delay` before the pass
started. A blob whose chunks another worker is uploading is skipped. A
whole-blob upload of the second part can take minutes; while early blobs are dirty, at most
`upload_workers - 1` workers are in the second part at a time, and a worker
there goes back to the early blobs after `chunk_quiet`, so the early
uploads do not stall behind them. With one upload worker only the second
rule applies.

Writing an encrypted L2 blob chunk by chunk needs no format change. The
blob keeps its salt from its creation on, and the associated data of every
64 KiB chunk binds the chunk index, so chunks can be written in any order
and at any time. Chunks never written are holes and read as zeros, which
the engine never reads because their `l2` bit is not set. Every encrypted
chunk except the physically last one is stored full. Growing the L2 blob
re-encrypts only the partial chunk at its old length. That chunk lies in
the 4 MiB chunk that held the old end, which every growth of the file marks
dirty, so the rewrite never touches a chunk that is read from L2, and a
crash in the middle of it leaves a chunk that is uploaded again. A chunk is
marked uploaded only after `sync`, so a marked chunk is complete on disk and
the header covers it.

Reads. A read of a file whose chunks are all in L1 reads the L1 file. If
some chunks were punched out of L1, the read is split by chunk: chunks in
L1 come from the L1 file, the others from L2. While a read takes chunks
from L2, no chunk upload of the same blob rewrites a chunk that L2 already
holds, in place or through the encrypted tail that a length change
rewrites (the upload waits for the read, and gives up the wait if the file
is deleted meanwhile; reads that start while it waits wait for it, so a
stream of reads cannot starve it), so the read
sees either the old or the new bytes of a chunk that a writer brought back
and changed meanwhile, never a mix. A handle that reads the file from L2
(it was not in L1 when the handle opened it) holds the same lock for each
read, and moves to the L1 file once the file is back in L1, also when the
second eviction stage has punched some of its chunks again by then. Data read from L2 this way
does not land in L1, but the reads count toward the admission of the file
like reads of a file that is not in L1 at all (see "Reads, uploads and
fetches"). An admitted file is not fetched whole: a fetch worker copies
only its missing chunks back into the L1 file, since the chunks in L1 may
be newer than L2. Writes into a punched chunk copy it back from L2 first.
A truncation waits until no chunk is being copied back into the file, and
new copies wait until the truncation is recorded. A copy that ran across
a shrink would write the old bytes past the new end, and one that ran
across a shrink and a regrow would overwrite a write into the regrown
range. Copies go one chunk at a time, and a waiting truncation goes before
the next chunk, so it waits for one chunk copy at most. It waits before it
locks the file's state, so other reads and writes of the file go on
meanwhile; a write that would itself copy a chunk back lets go of the
state and waits for the truncation first.

## Eviction

An eviction thread checks the free space of the L1 filesystem every
`evict_interval`. When free space drops below `min_free`, it evicts the L1
copies of clean tiered blobs, least recently used first, until `target_free`
is free again. "Used" means opened or read. Writes and closes do not count.
A blob is never evicted while it has a writer (a handle opened for
writing counts from its first operation that needs write access, see
"Opening a file for writing"), while it is dirty, or while any inode
that uses it is pinned.

Open read handles, and handles opened for writing that are no writer
yet, do not keep a blob in L1. The evictor marks the blob as
not in L1, bumps an eviction counter of the blob, checks once more that no
writer appeared and nothing was written (and undoes the eviction if one
did), and deletes the L1 copy. The undo marks in L1 the chunks that were
in L1 before and every chunk that is dirty at the time of the undo. A write
in the window may bring a punched chunk back and dirty it, and its bytes
are then only in the L1 file. Other chunks punched out earlier stay out. A handle that reads from L1 compares that
counter with the value it saw when it opened the L1 file, one atomic load
per read. When the value changed, it drops the L1 file and reads from L2,
or from a new L1 copy if the blob was fetched back meanwhile. Idle handles
drop the file at once, so the space comes back without waiting for them.
A clean blob without a writer has the same bytes in both layers, and a read
still in flight on the deleted file reads the old file, which stays intact
until it is closed. The exception is a writer that registers inside the
eviction window (with its first write) and writes to the L1 copy before the
evictor marks it out of L1: the evictor then undoes the eviction, but until it does, L2 holds older
bytes. So while the evictor holds the blob, a reader that finds it out of L1
waits for the evictor to finish instead of reading L2, and then reads from
whichever layer has the blob. A handle that stays on L2 while the file is
fetched back, rewritten and uploaded again opens the new L2 copy on its next
read.

If evicting whole blobs does not reach `target_free`, a second stage
punches uploaded chunks out of the L1 files that stay: chunks that are in
L1 and L2, not dirty, with no write in progress, and not the last chunk of
the blob. It takes blobs by their last access, oldest first, and within a
blob the chunk uploaded first. It only punches blobs that a file with
`upload_early` uses, and skips those that a pinned file without the option
uses. For each chunk it clears the `l1` bit in the metadata first,
durably, then checks this again, and only then punches the range (`fallocate` with
`FALLOC_FL_PUNCH_HOLE`), so after a crash or power failure in between the
chunk is read from L2, which has it. The check reads the policy and the
`upload_early` flag, which a rename or link does not change itself: the
retag after it writes them. A retag for a pinned path without the option
that commits before the check stops the stage, and the chunk goes back
into L1 in the metadata, unpunched. One that commits after the check
finds the blob no longer wholly in L1, so the pin thread, queued after the
retag, brings the chunk back (it waits for the evictor's claim). The
evictor holds the blob's claim and an exclusive lock that every read of the
blob's L1 file holds shared, so no read sees a chunk vanish between its
choice of L1 and its read. A blob that is being read is skipped for that
pass. It skips chunks that are holes in the L1 file: punching them would
free nothing. The punched bytes do not count as outstanding in the blob's
`fallocate` reservation, which keeps its length; since only chunks with
data are punched, a reserved range that was never written stays promised. A fetch for a write or for a pinned
inode (`ensure_l1`) of a blob with punched chunks copies those chunks back
into the L1 file in place; a whole fetch would replace the dirty chunks.
It holds the blob's claim while it copies. Once a punched blob is clean,
it is a candidate of the first stage again, which evicts the rest of its
L1 copy whole.

## Write backpressure

A write needs the L1 space it newly allocates: its bytes past the end of
the file, the punched chunks it touches (they are copied back first), and,
if the L1 file has holes from a truncation that grew it, up to that many
bytes inside the file. An overwrite of bytes L1 has needs nothing, and
neither does growth inside the file's `fallocate` reservation (punched
chunks still count). Before it takes any lock, a write compares its need
with the effective free space (free space minus outstanding reservations)
minus the space that other writes took and have not written yet, and takes
its need in the same step, so concurrent writes cannot all count on the
same free bytes. If the space left is below `min_free`, it wakes the
evictor and the upload workers at once instead of leaving them to their
next pass, so `min_free` can be small. While the free space is below
`min_free`, the upload workers upload the dirty chunks of `upload_early`
files without waiting for `chunk_quiet`, oldest write first. A write that
does not fit waits: the upload workers skip `chunk_quiet` then too, and the
evictor counts the bytes the waiting writes need as used, so it punches the
newly uploaded chunks. After `write_wait_timeout` the write fails with
`ENOSPC`, or with `EIO` if the last upload (of a chunk or a whole file)
failed, which means L2 is erroring rather than slow.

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
hole. A blob uploaded or re-uploaded chunk by chunk keeps its salt, so an
older ciphertext of one of its chunks from the same L2 blob is accepted
too.

The metadata closes most of that gap for data that comes back into L1.
Every upload stores the digest of each 4 MiB chunk it wrote (the first 16
bytes of the SHA-256 of the plaintext; a chunk upload stores it together
with the chunk's bits, a whole-blob upload before it marks the blob clean).
Whenever a whole chunk is read from L2 to land in L1 (a write or `ensure_l1`
that brings punched chunks back, a fill after a read admission, and a
whole-blob fetch before it commits), the engine compares the digest. On a
mismatch the operation fails with `EIO`, logs an error and counts
`tierfs_chunk_hash_mismatches_total`, and nothing of the chunk reaches L1.
This holds for an unencrypted L2 as well. What it does not cover:

- Reads served from L2 without landing in L1 (read-through without a fetch,
  reads of punched chunks, and reads through a running fetch before it
  commits) return what L2 returns, unchecked: checking them would need the
  whole 4 MiB chunk for every small read.
- Blobs uploaded before the digests existed (migrated from schema version
  1) have none, and their chunks are not checked. A later upload stores
  digests only for what it writes: a whole-blob upload for every chunk, a
  chunk upload only for the chunks it uploads. The chunks of a migrated
  blob that are never written again stay unchecked for good.
- The digests live in the metadata on L1. They guard against L2 returning
  old or foreign data, not against changes of the metadata.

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
own counter (`tierfs_evict_open_blobs_total`). The chunk series count dirty
chunks (`tierfs_chunks_dirty`), early chunk uploads
(`tierfs_chunks_uploaded_early_total`), uploads of chunks that were
written again after their upload (`tierfs_chunks_reuploaded_total`), punched
chunks (`tierfs_chunks_punched_total`), punched chunks brought back from L2
by a write or a fill of the whole file (`tierfs_chunks_refilled_total`,
label `cause`), and how long writes waited for space
(`tierfs_write_wait_seconds`, `tierfs_write_wait_timeouts_total`).
Every tiering series has a `rule` label taken from the matching
`[[rule]]`, so the answer can differ per directory. The number of series
grows with the number of rules, not the number of files.

## Truncation to the current size

Some programs call `ftruncate` or `truncate` with the size the file
already has. That changes no data, so tierfs does nothing with the data:
it does not open the file for writing, fetch it, bring punched chunks
back, take the resize hold, mark a chunk dirty or record a write, and
nothing is uploaded again. A reservation beyond the size is cut down like
with any truncation, unless another inode shares the blob: then the
blob keeps its reservation, as with copy on write.

The inode times change as the request says. `ftruncate` and
`open(O_TRUNC)` arrive with the mtime set to now (the kernel passes
`ATTR_MTIME | ATTR_CTIME`), so the mtime and ctime move, as POSIX asks
for `O_TRUNC`; for `ftruncate` POSIX asks for it only when the size
changes. `truncate(2)` on a path arrives with the size alone, and tierfs
keeps both times: the truncation to the current size skips the metadata
call when nothing else is set. POSIX allows that; ext4 and tmpfs move
the mtime and ctime here. Only this path skips the call: a setattr that
sets nothing at all (`chown(f, -1, -1)`) moves the ctime, as on Linux.
The other attributes of the request apply as usual. If the check fails
(the blob row may be gone after a concurrent `share`), the truncation
takes the full path.

`open(O_TRUNC)` needs no `FUSE_ATOMIC_O_TRUNC`. Without it the kernel
opens the file without `O_TRUNC` and then sends the truncation to 0 as a
setattr without a file handle (it passes no file for `ATTR_OPEN`), which
is the path above: the data of an empty file stays as it is, and a
non-empty file is truncated through a temporary handle. With the flag,
`op_open` would truncate itself (and give an empty file new times),
which saves one request but adds a second truncation path; tierfs does
not ask for it.

The engine checks the size under the lock of the blob's chunk cell
(`Tier::keep_len`, and `Handle::set_len` for a truncation through a
handle). The cell holds the true size, and every size change goes
through it. The check gives up, and the truncation takes the full path,
while another truncation holds the cell or waits for it, and while the
cell has unsaved bits. A write that still runs counts with the size
before it: the truncation comes first, and the result is the same. The
check skips only a truncation that leaves the size as it is, never a
concurrent size change.

## Locks and waits

The engine takes its locks in this order, outermost first. A thread that
holds one of them takes only locks further down the list, except where
the list says it only tries one, and it waits only for the things listed
with the locks it holds.

1. The space of a write (`wait_for_write_space`). Not a lock, but taken
   first: a write waits for its L1 space before it takes anything else.
2. The resize hold of a blob (`ChunkCell::hold_resize`), taken by a
   truncation before the state lock and held until the new length is
   recorded.
3. `reserving`, held across the space check of a fetch, a fill, a copy on
   write or a reservation, including the eviction pass that check may run.
4. The engine's table of open inodes (`files`). Only `share` holds it
   while it takes state locks. The evictor only tries it, under a claim
   (`drop_l1_files`), and skips its cleanup if `share` holds it.
5. The state lock of an inode. Two only in `share`, in inode order. Never
   held together with `reserving`: the evictor, which runs under
   `reserving`, only tries state locks (also under a claim, in
   `drop_l1_files`).
6. The claim of a blob (the `busy` map). A fetch, an upload of a chunk or
   a whole blob, an eviction, a punch, a fill (`fill_l1`) and a delete
   each hold one.
7. The `punch` lock of a blob: shared by reads of its L1 file, exclusive
   by the second eviction stage, which only tries it and skips a blob that
   is being read.
8. The `rewrite` lock of a blob: shared by reads from L2, exclusive by a
   chunk upload under its claim.
9. The cell lock of a blob (one at a time; the table of cells is never
   held with it), or the state of a fetch. Every change of the blob's
   chunk bits, the whole-blob ones included, holds it.
10. The connection lock of the metadata, a leaf. A cell lock is held
    across a metadata call, never across L1 or L2 I/O except the
    `fallocate` of a punch.

The FUSE layer's namespace lock is outside this list: it is held only
across metadata calls, and the deletes of orphaned blobs go to the reaper
thread. Small tables (`counts`, the retry lists, the queues, the episode
map) are leaves.

The waits, with what the waiting thread holds:

- A write waits for space (up to `write_wait_timeout`) holding nothing.
- `hold_resize` waits for the running fills and for another truncation's
  hold, holding only the write's space. A fill copies one chunk between
  two checks and waits for nothing while it copies.
- A write under its state lock waits for a fill to end its copy of a chunk
  the write touches (`filling`), and a truncation under the state lock
  that has no hold yet waits for the running fills
  (`hold_resize_locked`). It does not wait for another truncation: it
  returns `Begin::Retry`, and `modify` waits (`wait_resizes`, or
  `hold_resize` for a truncation) after it dropped the state lock.
- `prefill` waits for a truncation of the blob before each chunk, holding
  nothing. `fill_l1` waits for the claim holding nothing, but not for the
  claim of a fetch (it returns, and the caller joins the fetch): a fetch
  that no thread runs yet may need the fetch worker that runs the fill.
  The wait gives up on shutdown. Under the claim the fill never waits for
  a truncation (the truncating thread may need the claim to bring the blob
  into L1). It lets go of the claim, waits for the truncation, and starts
  over. It checks the claim's cancel flag and shutdown before each chunk,
  at every 1 MiB piece of a chunk, and every 100 ms of its wait for
  another thread's copy of a chunk.
- A writer of an inode waits on the state's condition variable while
  another writer of the same inode copies the blob on write; the copier
  takes `reserving` without the state lock.
- `open_l1` waits for the claim under the state lock when it creates the
  L1 file of an empty blob. That follows the order (5 before 6).
- `ready` drops the state lock before it brings a blob into L1
  (`ensure_l1`) and before it waits for a claim to change (a reader that
  meets an eviction in its window; a blob with chunks in L1 is not in such
  a window, and a reader moves to it without the wait). The open of a
  writer waits like a reader's open, since it opens the blob the same way.
  A write runs `ready(true)` (`ready_to_write`) before its space wait and
  again at the start of each attempt, before the resize hold, so a
  truncation brings its blob into L1 without holding its hold. The first
  run holds nothing. The run at the start of each attempt holds the
  write's space grant (1), which is not a lock: a fetch there (the
  state was repointed since the first run) waits for the claim and for
  the space check of `ensure_l1` while other writes count that grant as
  taken. The registration as a writer before the first run takes the
  state lock and then `counts`, both for a moment. Only if
  `share` or `refresh_ino` repoints the state between that and the state
  lock does the truncating thread do it while it holds its resize hold;
  it then waits for the claim (`fill_l1`, or `start_for_write` for a
  whole fetch), and no claim holder waits for a resize hold.
- A delete waits for the claim and cancels the holder. An upload, a
  fetch and a fill check the cancel flag at every 1 MiB piece and in their
  waits; an eviction ends after its metadata calls (an undo that keeps
  failing keeps the claim until it succeeds or the engine stops). The
  delete's sync of the metadata runs under the claim, without other
  locks.
- A chunk upload waits for the reads from L2 in progress in steps of
  100 ms under its claim, checking the cancel flag. Reads that start while
  it waits wait for it. Those reads hold at most the `punch` lock, which
  the upload does not take.
- A fetch's runner and its readers wait for chunks that another of them
  copies, and the end of a fetch waits for the readers inside it; they
  hold no lock while they copy. `ensure_l1` waits for a fetch it joined.

So no cycle forms: the resize hold, `reserving`, `files`, state locks and
claims are each awaited only by threads that hold locks above them in the
list, and the holders of a lock never wait for a lock above it. The two
places that take a lock above one they hold, `files` and state locks
under a claim in `drop_l1_files`, only try them and wait for nothing.
Without that, an eviction under the claim of a blob could wait for
`files`, held by a `share` that waits for a state lock whose holder waits
in `open_l1` for that claim.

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
  process holds it for more than 2 seconds. The lock file sits next to the
  database file with every symlink of the configured path resolved, so two
  paths of one database share it, and so do bind mounts of its directory
  (the same lock file). A hard link of the database file in another
  directory, or a bind mount of the file alone, has a lock file of its own
  and is not supported (SQLite does not support it either: the WAL file
  goes by the path). The daemon counts its start in the lock file. `tierfs
  fsck` only reads the database; it takes the lock shared for a moment
  before and after its scan, to tell whether the filesystem is mounted (a
  daemon that starts meanwhile waits for it), and treats the filesystem as
  mounted also if the count of starts changed between the two probes: a
  daemon that started and ended during the scan.
- Nothing outside tierfs changes the blobs. The encrypted store caches
  headers per open file, and `keep_cache` lets the kernel keep file pages
  across opens. An outside edit of a blob gives stale reads, even after a
  reopen. Data must enter through the mount, not by writing into the store
  directories.

## Known gaps

The draft has these known gaps, collected from the crate docs:

- Truncating a file (`O_TRUNC` or `truncate`) to another size counts as
  a write. If it was evicted, the whole blob is fetched first, and the
  truncation fails with `ENOSPC` if the blob does not fit into L1. If it
  is shared, it is copied first, even to truncate to 0. A truncation to
  the size the file has changes nothing (see "Truncation to the current
  size").
- `fallocate` inside the size of a file without an L1 copy promises no L1
  space: the first write after it fetches the file and can fail with
  `ENOSPC` (see "Opening a file for writing").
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
- The second eviction stage keeps the last chunk of a blob in L1. Once the
  blob is clean and has no writer, the first stage evicts what is left of
  it whole; until then up to 4 MiB of it, and chunks whose punch failed,
  stay in L1.
- Reads served partly from L2 by a blob with punched chunks count as L1
  reads in the metrics.
- A write copies the punched chunks it touches back from L2 before it
  locks the file's state, so other handles do not wait for L2. If the
  evictor punches such a chunk again before the write locks the state, the
  write copies it under the lock, and the other handles wait for that copy.
- The second eviction stage needs an L1 filesystem that can punch holes.
  Without it, the stage turns itself off after the first attempt.
