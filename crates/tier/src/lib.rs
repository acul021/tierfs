//! The tier engine between the FUSE layer and the blob stores.
//!
//! [`Tier`] decides which layer serves a read, keeps writes in L1, uploads
//! quiet dirty blobs from L1 to L2, fetches evicted blobs back into L1 when
//! they are written or read often enough, and evicts clean L1 copies when
//! the L1 filesystem runs low on space. It only talks to the traits of
//! `tierfs-core`.
//!
//! Threads: `start` spawns `upload_workers` upload threads, `fetch_workers`
//! fetch threads and one eviction thread (none of them without L2). The
//! worker threads hold an `Arc<Tier>`, so call `shutdown` before dropping the
//! engine. After `shutdown`, fetches (also foreground ones) fail, so unmount
//! first.
//!
//! Claims: a fetch, an upload, an eviction, the creation of an empty L1 blob
//! and a delete of the same blob never run at the same time (the `busy` map).
//! A delete cancels the claim holder first: a copy checks its cancel flag
//! (and the shutdown flag) before every 1 MiB chunk and then gives up with
//! `NotFound` and aborts its temporary blob.
//!
//! # Admission of fetches on reads
//!
//! A read of a handle whose blob is not in L1 does not fetch the blob by
//! itself. Without a fetch in progress, the read is served from L2 by range
//! (read-through; the read cache below may keep the chunks it read) and
//! recorded in an in-memory map of read episodes per blob (module
//! `admission`). An episode is a run of reads with gaps shorter than
//! `episode_gap`; opens and closes are no boundary. The read admits the
//! blob, and starts the fetch described below before it is served, when:
//!
//! - it starts a second episode within `admit_window` after the end of the
//!   previous one (`Admission::Episodes`, only with `whole_fetch`),
//! - its episode has read more than `admit_bytes`, this read included
//!   (`Admission::Bytes`, only with `whole_fetch`), or
//! - a pinned inode uses the blob (`Admission::Pinned`, checked once per
//!   episode; the FUSE layer's pin thread fetches such blobs anyway). A
//!   blob that only `upload_early` inodes pin (`punch_allowed`) does not
//!   count: the pin thread leaves its punched chunks out of L1 too.
//!
//! An admitted blob is still denied if it is larger than
//! `max_fetch_fraction` of the L1 filesystem (`DeniedSize`, not for pinned
//! blobs), or if it does not fit into the effective free space (free minus
//! outstanding reservations minus the bytes running fetches still copy)
//! without dropping below `min_free`, even after an eviction pass
//! (`DeniedSpace`, see `make_room`). A denied blob is not checked again for
//! `episode_gap`. The space check and the start of the fetch run under
//! `reserving`, so two admissions (or an admission and a reservation)
//! cannot count on the same free bytes. An admitted blob leaves the map.
//!
//! The map holds at most `EPISODE_CAPACITY` blobs and drops the least
//! recently read one when it is full. Only the L2 read path touches it:
//! reads from L1 and reads through a fetch do not. The engine looks up the
//! blob (size, pinning, rule label) once per episode, not per read.
//!
//! Writes (`ensure_l1`) skip the admission rule but not the space check: a
//! blob that does not fit fails with `Error::NoSpace` instead of filling
//! L1. An open for writing is lazy: it opens the blob like a reader and
//! does not count as a writer, and the first write (or truncation to
//! another length, or copy on write) registers it as a writer and brings
//! the blob into L1 (`Handle::ready_to_write`, see DESIGN.md, "Opening a
//! file for writing"). Copy on write checks the space of its copy the same
//! way. An admission whose fetch cannot start (the claim is busy, or the
//! check failed) holds the blob back for `episode_gap` like a denial. Only an
//! admitted read and `ensure_l1` start a fetch; the fetch workers only run
//! fetches that exist.
//!
//! # Read cache
//!
//! Module `readcache`. With `read_cache.max` above 0, the chunks that
//! reads take from L2 may stay in L1 (`TierConfig::read_cache`). Every read
//! of a handle notes the chunks it touched (`Tier::cache_note`, after the
//! read, holding no lock): a chunk that is in L1 and cached is a hit and
//! moves to the end of its LRU order; a chunk that is not in L1 is a miss
//! and goes into a bounded probation map. Its second read admits it, if
//! that read is another access (another run of reads of a handle, at
//! least `readcache::CORRELATED` after the first read, within
//! `read_cache.window`, and a read of bytes read before, as the 16 KiB
//! blocks of the probation entry tell). A fill that did not run (a busy
//! claim, no room, a full queue) marks the chunk in the probation map, so
//! its next read admits it again (`ReadCache::readmit`). Reads of a sequential run (16 MiB
//! of contiguous reads of a handle; a handle follows several runs at
//! once) never admit a chunk: they get `read_cache.prefetch_chunks`
//! chunks read ahead instead, from the second chunk after the read on.
//! A run that reads `readcache::OUTRUNS` chunks in a row from L2 while
//! their fill is still pending gets no read-ahead for
//! `readcache::AHEAD_PAUSE` (`SeqTrack::feedback`): for such a fast reader
//! the read-ahead only doubles the reads from L2. A blob whole in L1
//! without cached chunks costs one atomic load per read here.
//!
//! The admitted and read-ahead chunks go to a fetch worker as a job
//! (`FetchQueue::cache`, after the fetches). The fill (`cache_fill`)
//! never evicts and never waits: it skips the chunks if L1 would drop
//! below `min_free` (with `space_needed` counted as used), the blob's
//! claim is busy, a writer is registered, or a pinned inode uses the
//! blob (`upload_early` or not). Under the blob's claim, which readers
//! need not wait for once the checks passed (`BusyEntry::reads_ok`), it
//! creates a sparse L1 file if the blob has none, or reuses an L1 file
//! without any chunk in place (handles may have it open), copies the chunks
//! with `fill_chunks` (slot by slot as the bits say, so a slot with data
//! that reads as a hole fails as everywhere), and sets their `l1` bits
//! with the cheap commit, after the data is synced. The chunks stay
//! clean; nothing is uploaded. The first chunk marked in an L1 file
//! without chunks bumps `fetch_gen` at once, so handles that read the blob
//! from L2 move to the file before the fill ends.
//!
//! Cached chunks are punched out of L1 again (`punch_cached`, like the
//! second eviction stage: under the claim and the cell's `punch` lock, the
//! `l1` bit durably out first, then the check that no pinned inode uses
//! the blob, then the hole): when a class goes over its budget (a
//! sixteenth of `read_cache.max` for chunks read ahead, see
//! `cache_budgets`, the rest for admitted ones), least recently used
//! first, after every fill and every eviction pass; and under space
//! pressure, between the two eviction stages, those read ahead first. The
//! first stage skips a blob whose chunks in L1 are all cached
//! (`cache_only`) and pages past it (each batch of candidates after the
//! last one of the batch before); before it evicts a blob, the cached
//! chunks that no read hit since the blob's last access go
//! (`punch_cache_before`). The last chunk of a blob in L1 takes the blob out
//! whole (`evict_one`), so no L1 file without a chunk stays behind. A
//! chunk that was written since is no cached chunk any more: it leaves the
//! cache's books and goes with its blob. The LRU order lives in memory: a
//! restart forgets it, and the first stage evicts the blobs with cached
//! chunks whole.
//!
//! # Fetches and the shared temporary blob
//!
//! A fetch of a blob from L2 into L1 is an object of its own (`Fetch`) that
//! owns the blob's claim from its start to its end, not a thread. It holds
//! the L1 temporary blob and a fetched-ranges record with one bit per 64 KiB
//! chunk (`FETCH_CHUNK`, the chunk size of the encrypted store). A read of a
//! handle whose blob is not in L1 reads through the fetch if there is one
//! (or if the read just admitted the blob and started it): it
//! copies the chunks of its range that are missing from L2 into the
//! temporary blob, waits for chunks another thread is copying, and serves
//! the range from the temporary blob. A fetch worker (or `ensure_l1`, which
//! joins a fetch in progress) runs the sequential pass, which skips present
//! chunks and waits for in-flight ones at the end. A chunk is copied by one
//! thread only, so within a fetch every byte crosses L2 once (read-through
//! reads before the admission come on top), and concurrent readers share
//! one temporary blob and one fetch.
//!
//! - Commit: only when every chunk is present and no reader is inside the
//!   fetch. Then `in_l1 = true`, `fetch_gen` is bumped, and L2 handles
//!   switch to L1. A reader that meets a fetch in its commit waits for it.
//! - Cancel and failure: a delete cancels the claim like any other; a fetch
//!   that no thread runs yet is discarded by the deleting thread itself,
//!   and one that a thread runs stops at its next window. Shutdown discards
//!   the idle fetches after joining the workers. A failing copy (L2 read or
//!   L1 write) ends the fetch, also when a reader's L1 write fails: then
//!   every later read would pay L2 twice (once for the chunk, once for the
//!   direct read). In every case the temporary blob is aborted together
//!   with its range record, once no reader is inside. A reader whose own
//!   copy fails reads L2 directly instead. A reader's failed L2 read (or a
//!   panic during its copy) only releases its chunks, and the sequential
//!   pass copies them again. The
//!   commit refuses a fetch with a missing chunk. `ensure_l1` that joined a
//!   fetch which failed for another reason than a delete tries once more
//!   with a fetch of its own.
//! - Eviction never meets a fetch: the blob is not in L1 and the fetch holds
//!   the claim. A fetch of a blob that was evicted under open handles makes
//!   those handles switch back to L1 like any other L2 handle.
//! - Repair: a fetch does not start while a repair of the blob is pending.
//! - Writes still call `ensure_l1` first, which waits for (or runs) the
//!   fetch, so nothing writes into a temporary blob.
//! - Space: the bytes a fetch still has to copy (its missing chunks) and the
//!   size of every copy on write in progress count as used in the space
//!   check of every new fetch, of `reserve` and of copy on write
//!   (`fetch_outstanding`).
//! - A committed fetch clears the blob's episodes, whoever started it.
//!
//! Lock order for fetches: `busy` may be followed only by a fetch's `st`
//! (`take_run` in `claim_cancel`); it is dropped before a fetch is
//! discarded. A fetch's own `st` and `temp` mutexes are leaves. No state
//! lock is held while reading through a fetch.
//!
//! Open handles are counted per blob id. Eviction and upload skip blobs with
//! a writer: a handle opened for writing that started its first operation
//! needing write access (`Handle::register_writer`). Read handles, and
//! handles opened for writing that have not, stop neither (see "Eviction
//! of open blobs" below). Both work optimistically: they change the layer flags,
//! then check the counts again and undo the change if a writer registered
//! in between (both also undo on any doubt, such as a failing check, and
//! eviction also when the blob was written meanwhile). An undo is retried
//! with backoff
//! until it succeeds; if shutdown comes first, it goes to the in-memory
//! `repair` map, which fetch, open, upload and eviction apply first (and
//! eviction skips a blob whose repair still fails). The counts lock is never
//! held across a metadata call.
//!
//! Per-inode state lock: held while a handle checks `refs` and writes (so
//! `share` cannot slip between the check and the write), while it opens its
//! blob file (an L1 open, an L2 open, or creating an empty L1 blob), and
//! while copy on write swaps the blob in metadata. It is not held during a
//! fetch into L1, during the copy-on-write data copy, during reads, or
//! during store deletes. While one writer of a state runs copy on write,
//! other writers of that state wait on its condvar and then check again, so
//! the blob is copied once.
//!
//! Lock order (the whole list, with every wait, is in DESIGN.md, "Locks
//! and waits"): a truncation's resize hold first, then `reserving` (held
//! by `reserve`, by the admission of a fetch and by `ensure_l1` across the
//! space check, the eviction pass and the start of the fetch, so it comes
//! before everything those take); then
//! `files` before state locks; two state locks only in `share`, in inode
//! order; a state lock may be followed by `counts` or `busy`.
//! `outstanding`, `episodes`, `read_cache` and a handle's `seq` are
//! leaves: nothing else is locked while they are held. `write_granted` comes before `outstanding` and the
//! wake-up locks (`last_kick`, `sleep`), and before nothing else. Nobody holds a state lock while taking `reserving`: reads
//! and `ensure_l1` run the admission and the space check after dropping it.
//! The evictor holds a claim and only tries state locks (`drop_l1_files`),
//! since a state lock holder may wait for that claim.
//!
//! # Eviction of open blobs
//!
//! A clean, uploaded, unpinned blob is evicted even while read handles are
//! open; a writer keeps it in L1. The steps of `evict_one`:
//!
//! 1. Flip `in_l1` to false in the metadata.
//! 2. Bump the blob's eviction counter (`OpenCount::evicted`, shared with
//!    the states that read the blob from L1).
//! 3. Check for writers again, and re-read the blob: if a writer registered,
//!    or the blob became dirty, changed `last_write` or got pinned, undo the
//!    flip (and bump `fetch_gen`, so readers that moved to L2 in the window
//!    come back). Any doubt counts as a change.
//! 4. Drop the reservation, report the eviction, drop the L1 file of every
//!    idle inode state of the blob (`drop_l1_files`), and delete the L1
//!    blob at once.
//!
//! A state that opens an L1 file first takes its eviction watch (the
//! counter and its value), then reads `in_l1`, then opens the file. Before
//! every use of the file (`Handle::ready`, so every read and write) it
//! compares the counter with the value it saw: one atomic load. On a
//! change it drops the file and opens the blob again from its current
//! layer: L2, or the new L1 file if the blob was fetched back meanwhile. So
//! no handle reads a deleted L1 file after its next access, and none keeps
//! an old L1 file after a refetch whose new file a writer then changes.
//! An eviction before the watch was taken shows in `in_l1`; one after it
//! bumps the counter. A file deleted between the check and the open makes
//! the open fail with `NotFound`, and the state checks again.
//!
//! Readers never see wrong data across the switch: the blob is clean and
//! has no writer, so L1 and L2 hold the same bytes, and a read already in
//! flight on the deleted file still reads them (the file stays readable
//! until its last descriptor is closed). The one exception is a writer that
//! opens inside the window (between the evictor's first check and its
//! re-check) and writes to the L1 copy before the flip, whether it is still
//! open at the re-check or not: the eviction will be undone, but until then
//! L2 holds older bytes. So no reader goes to L2 while `in_l1` is false and
//! a job other than a fetch holds the blob's claim (`non_fetch_claim_held`):
//! `ready` (for a state that opens the blob) and `maybe_switch_to_l1` (for
//! a state already on L2 whose blob was fetched back since it last looked)
//! make the reader drop its state lock, wait for the claim to end, and check
//! again. If the claim ends between the layer check and the claim check,
//! either the eviction completed (then no write slipped in) or its undo
//! bumped `fetch_gen`, so the reader moves to L1. The wait has no time
//! limit while `undo_layers` retries a failing metadata store. When that
//! eviction runs inside `make_room` (for an admission, `ensure_l1`, copy on
//! write) or `reserve`, `reserving` stays held as well, so every other
//! admission, reservation and write-side fetch waits too, not only the
//! readers of that blob.
//!
//! A state that stays on L2 keeps the `last_write` its L2 file was opened
//! at. If the blob is fetched back (which bumps `fetch_gen`), written,
//! uploaded as a new L2 object and evicted again, `maybe_switch_to_l1`
//! sees a different `last_write` and opens the current L2 object.
//!
//! A writer that registers after step 3 sees the bump or `in_l1 = false`
//! and its first write fetches the blob into a new L1 file; the readers of
//! its inode share its state and follow it. Until that write, the
//! writer's state reads like a reader's.
//!
//! Space: on Linux filesystems the space of the deleted file comes back
//! when its last descriptor is closed. Idle inode states lose their file in
//! step 4; a state that was locked then (it is in use, so it reads again)
//! and a handle opened by blob id (in no map) drop it at their next access
//! or on release. `tierfs_evict_open_blobs_total` counts these evictions.
//!
//! # Reservations and the evictor
//!
//! `fallocate` does not allocate on L1. It records a reservation per blob in
//! the metadata ([`Tier::reserve`]). The outstanding part of a reservation is
//! the reserved byte count minus what the L1 file has physically allocated
//! (`BlobStore::allocated`), never below 0. A reservation that is fully
//! allocated is dropped, and so is the reservation of a blob that leaves L1
//! (eviction). A truncation cuts the reservation down to the new length.
//! A blob without an L1 file needs no reservation inside its size (its
//! bytes are in L2): `reserve` records nothing there, and fetches the blob
//! first for a reservation past its end.
//! Copy on write copies the reservation to the private copy; the old blob
//! keeps it until it is fully allocated or deleted. Every change
//! other than a new reservation is a compare and set
//! (`MetaStore::set_reservation_if`), so it never undoes a concurrent
//! enlargement. The total is recomputed lazily: at most every
//! `RESERVATION_TTL`, and after a reserve or the release of a writer.
//!
//! `reserve` checks the effective free space: it fails with ENOSPC when
//! `free - outstanding - request` would drop below `min_free`, even if the
//! disk physically has room (also without L2). The bytes running fetches
//! still copy count as used too.
//!
//! The evictor counts outstanding reservations as used space: it evicts
//! while `free - outstanding < min_free`, until `free - outstanding >=
//! target_free`. `statfs` in the FUSE layer counts them as used too: the
//! L1 entry of [`Tier::layer_spaces`] has them as pending bytes.
//!
//! This assumes that tierfs is the only allocator on the L1 filesystem. If
//! other processes (the OS, containers, logs) write to it, they can take space
//! that a reservation promised. A write into a reserved range can then fail
//! with ENOSPC although `fallocate` succeeded, and eviction reacts late,
//! because space taken by others only shows up in the next `space()` check.
//! Put L1 on a dedicated filesystem; if that is not possible, set a large
//! `min_free` and monitor `tierfs_l1_free_bytes`.
//!
//! # Chunks
//!
//! Every blob has chunk bits in the metadata (`tierfs_core::ChunkMap`, 4 MiB
//! chunks): `l1`, `l2` and `dirty` per chunk. The engine keeps them in a
//! `ChunkCell` per blob while someone works on it (module `chunked`), with
//! what only memory knows: per chunk a write generation, the writes in
//! progress, a "being brought back" flag, the last write time and the
//! upload order. The cell is the only writer of the blob's bits: every
//! change, of single chunks and of the whole blob (`change_cell`, used by
//! `apply_layers` for fetches, evictions, whole uploads and repairs, and by
//! `restore_l1` for the undo of an eviction), is made in memory and
//! persisted as the whole map under the cell lock, so no persist overwrites
//! a change that another one made meanwhile, and memory is never reloaded
//! from the metadata. A whole-blob change keeps every chunk with a write in
//! progress dirty, and the end of a write marks its chunks dirty again, so
//! a whole-blob flip to clean that overlaps a write cannot leave a written
//! chunk clean. A whole-blob upload also flips only if, under the cell
//! lock, the cell has no write in progress, nothing unsaved, and the same
//! generation counter as before its copy (`ChunkState::next_gen`, which
//! every write that ends or fails moves on): a write after the copy whose
//! record failed leaves `last_write` alone, so the check of `last_write`
//! alone would miss it.
//!
//! A failed persist never leaves memory more dirty than the metadata
//! unnoticed: a write that fails to mark its chunks restores the bits it
//! had; when memory has the truth (the end of a write, whose data may be in
//! L1, or a chunk upload whose record may or may not have been written), the
//! cell is flagged `unsaved`. Then the next persist writes the whole map,
//! every upload pass retries, no chunk of the blob is uploaded, and
//! eviction skips the blob until it worked.
//!
//! Invariants: a dirty chunk is in L1, a chunk that is not dirty is in L2,
//! and L2 is only read where `l2` is set.
//!
//! Writes (`prefill`, `begin_write`, `WriteMark::finish`). Before it takes
//! the inode's state lock, a write brings the chunks it touches that were
//! punched out of L1 back from L2 (into the L1 file in place, `prefill`), so
//! a slow L2 does not block the other handles of the file. Under the state
//! lock it brings back what was punched again in between (rare), then marks
//! the touched chunks dirty and in L1
//! and counts itself in their `writing`, persisting the bits before the
//! data reaches L1 if that changed anything. After the data write it
//! resizes the bits (new chunks are dirty holes; the chunk that holds the
//! end of the shorter length becomes dirty), bumps the generations of
//! every chunk it touched and persists the bits with the write time. A
//! truncation touches the chunk at its new end the same way. A truncation
//! to the current length touches nothing (`Tier::keep_len`).
//!
//! Fills and length changes exclude each other. A fill (the copy of chunks
//! from L2 into L1 by `prefill`, `fill_l1`, or a `begin_write` that changes
//! no length) runs without the cell lock, and the first two without the
//! state lock. A truncation holds its cell (`ChunkCell::hold_resize`) from
//! before it locks the state until it is recorded: it waits for the running
//! fills, and new fills wait for it. Fills copy one chunk at a time and
//! check for a waiting truncation before each, so the wait is one chunk
//! copy at most. Nothing waits for a truncation under the state lock or
//! under the blob's claim (its holder may wait for either): `fill_l1`,
//! which copies under the claim, lets go of the claim before it waits for
//! the truncation and then starts over. A write that needs a fill while
//! one holds or waits, or a truncation that could not take its hold before
//! the lock (its blob changed by a copy on write), drops the state lock,
//! waits, and starts over (`Begin::Retry`). Otherwise a shrink under a
//! fill would get stale bytes written past its new end, and a shrink and regrow would drop the
//! fill's marks, so a write into the regrown chunk would be overwritten by
//! the fill. Growth by a write needs no hold: it touches the chunk at the
//! old end, so it waits for a fill of that chunk like any write.
//!
//! Reads. An L1 file of a state is a `MixedFile`: while no chunk of the
//! blob is out of L1 (`ChunkCell::holes` is 0) it reads the L1 file
//! directly; otherwise it splits the read by chunk and takes the chunks
//! without `l1` from L2. A read holds the cell's `punch` lock shared, so a
//! chunk cannot be punched between its choice and its read. Read-through
//! data lands in L1 only through the read cache. Reads from L2 of such a
//! blob go through the episode map like reads of a blob not in L1
//! (`admit_partial`), with the
//! same size and space checks (the space of the missing chunks); an
//! admission queues a fill of the missing chunks (`fill_l1`) for a fetch
//! worker instead of a whole fetch, which would replace dirty chunks.
//! The L2 file of a state that reads the blob from L2 is an `L2File`: each
//! read holds the cell's `rewrite` lock shared, as a `MixedFile` does for
//! its reads from L2. When `fetch_gen` moves, such a state moves to the L1
//! file, through a `MixedFile` also if the blob is only partly in L1
//! (`switch_to_partial_l1`): its dirty chunks are newer than L2.
//!
//! Uploads of slots (`upload_chunks`). The unit of an upload is the 64 KiB
//! slot (`tierfs_core::SLOT_SIZE`, the plaintext chunk of the encrypted
//! store); the 4 MiB chunk stays the unit of the bits, of loading and of
//! punching. The cell keeps per slot what only memory knows: whether it
//! was written since its upload (`dirty_slots`), its last write, and
//! whether it was uploaded since the last sync point and with which
//! `data` bit (`touched`, `pend`). Files under an `upload_early` rule
//! upload each dirty slot once it was not written for `chunk_quiet` (at
//! once while a write waits for space), also while writers are open and
//! also for pinned files. A slot that a write boundary splits goes up with
//! its zeros, and once more when the rest is written. An upload pass walks
//! through all dirty early blobs, each once; while there are any, the
//! other blobs leave one upload worker to them (`NormalSlot`). A tiered
//! blob that has chunks in L2 already, or an L2 blob that slot uploads
//! write into, uploads only its dirty slots, in place (after
//! `upload_delay`, without writers); a blob without either and without the
//! option is uploaded whole into a temporary L2 blob as before; the
//! upload checks that again under the blob's claim (`upload_one` returns
//! `Whole::InPlace` if slot uploads created an L2 blob since). A chunk
//! upload holds the blob's claim for that chunk only: it takes the chunk's
//! dirty slots (clears their bits), reads them from L1, sets the length of
//! the L2 blob to the blob's length, and writes the slots with data in
//! place; a slot of zeros is not written (and punched in L2 if L2 may have
//! data there). Nothing is synced: the slots wait for a sync point. A
//! write that lands in a taken slot marks it dirty again when it ends, so
//! it goes up again. The first upload of a blob without L2 copy creates
//! and commits an empty L2 blob first; the cell remembers that
//! (`l2_blob`). One worker at a time uploads the chunks of a blob. Growing
//! an encrypted L2 blob rewrites the encrypted tail at its old length;
//! that tail lies in the chunk that held the old end, which every growth
//! marks dirty (and brings into L1), so the rewrite never touches a chunk
//! that is read from L2.
//!
//! Sync points (`sync_blob`). A chunk becomes clean only at a sync point
//! of its blob, under the blob's claim: the L2 blob gets the blob's length
//! if it lacks it, then the L2 blob that the uploads since the last sync
//! point wrote into is synced, then the L1 file they read from, then one
//! durable commit marks every chunk clean whose slots are all uploaded and
//! that no write is in (`ChunkState::cleanable`), with the `data` bits of
//! its slots (`MetaStore::write_chunks_slots`). A failed sync of L2 or L1
//! sends the slots back to their upload; a failed commit leaves the chunks
//! dirty. Sync points run on demand: when every dirty chunk of a blob
//! waits only for one and no writer is registered (`Complete`), when the
//! uploads since the last one reach `sync_max_bytes` or `sync_max_age`
//! (`Bound`), on an `fsync` of the file (`Fsync`), when the evictor's own
//! pass evicts or punches (`Evict`, for every blob with uploads that wait,
//! never inside `make_room` or `reserve` under `reserving`), and on
//! shutdown. `Fsync`, `Evict` and shutdown also clean a dirty chunk that
//! has no slot to upload (`ChunkState::cleanable_unsynced`, a chunk that a
//! shrink to a slot boundary made dirty, say). A crash before a sync point loses only the knowledge of
//! the uploads: the chunks are dirty in the metadata, and the next run
//! uploads all their slots with data again. Nothing that relies on L2
//! being the only copy (a punch, an eviction) happens before the sync
//! point: it needs clean chunks.
//!
//! Slots and their `data` bits. A clean chunk has one `data` bit per slot:
//! the slot was uploaded with data. A read from L2 of a clean chunk
//! (`chunked::SlotPlan`) returns zeros for a slot without the bit, without
//! a read of L2 (L2 may hold old bytes there, from an upload before a
//! crash), and fails with `Error::Corrupt` (`EIO`), logged and counted in
//! `slot_hole_errors_total`, for a slot with the bit that reads as a hole
//! (all zeros, or past the end of the L2 blob): L2 lost data it had
//! confirmed with a sync. This holds for every read from L2: reads of
//! punched chunks, of handles that read L2 directly, partial ones, the
//! fills that bring chunks back into L1, and whole-blob fetches. Chunks
//! uploaded before the bits existed (migrated from schema version 2) are
//! `unchecked`: read as they are until their next upload, which takes all
//! their slots.
//!
//! Second eviction stage (`punch_pass`). The evictor first runs the sync
//! points of the blobs whose uploads wait for one, so their chunks are
//! clean and candidates of both stages. When evicting whole clean blobs
//! (least recently used first) does not reach `target_free`, the evictor
//! punches uploaded clean chunks out of L1 files (`BlobFile::punch_hole`):
//! blobs by their last access, and within a blob the oldest upload first.
//! A chunk is punched only if it is in L1 and L2, not dirty, has no write
//! in progress, is not being brought back, and is neither the last chunk
//! of the blob nor its only chunk in L1. The evictor holds the blob's claim and the cell's `punch` lock
//! exclusively (it skips a blob that is being read), clears the `l1` bit in
//! the metadata, checks `MetaStore::punch_allowed` again (sets the bit back
//! and stops if it fails), and then punches. The punched bytes below the blob's
//! reservation do not count as outstanding (`outstanding_reservations`
//! subtracts them, the reservation keeps its length). Only blobs that
//! an inode with the `upload_early` option uses are punched, and none that a
//! pinned inode without the option uses (`MetaStore::punch_allowed`, checked
//! again under the claim for every chunk, after its bit is cleared, so a
//! pin that commits later finds the blob not wholly in L1 and fetches it).
//! `ensure_l1` of a blob with punched chunks brings them back in place
//! instead of fetching the whole blob (`fill_l1`, under the blob's claim, so
//! no eviction deletes the L1 file meanwhile; if the blob left L1 whole by
//! then, it is fetched). The first stage takes blobs with punched chunks as
//! well once they are clean (`in_l1 = 1 OR l1_part = 1` in the candidate
//! query) and evicts them whole.
//!
//! Backpressure (`wait_for_write_space`). Before it locks anything, a write
//! computes the L1 bytes it newly allocates (`write_need`): its bytes past
//! the end of the blob, the punched chunks it touches, and inside the blob
//! at most as many bytes as the L1 file has unallocated (holes of a
//! truncation that grew it). An overwrite of allocated bytes needs nothing,
//! and neither does growth inside the blob's reservation (the punched
//! chunks still count). Then it compares the need with the effective free
//! space (free minus outstanding reservations) minus the space other writes
//! took and have not written yet (`write_granted`), and takes its need from
//! it under one lock, so concurrent writes cannot all pass with the same
//! free bytes; the grant is given back when the write is done. If the space
//! left is below `min_free`, the write wakes the evictor and the upload
//! workers at once; an upload pass that finds L1 below `min_free` uploads
//! dirty chunks without waiting for `chunk_quiet`. If the write does not
//! fit, it waits: the upload workers then skip `chunk_quiet` as well, and
//! the evictor frees the bytes of the waiting writes on top of its target.
//! After `write_wait_timeout` the write fails with `ENOSPC`, or with `EIO`
//! if the last upload (of a chunk or a whole blob) failed (L2 is erroring
//! rather than slow).
//!
//! Lock order with chunks (the full order is in DESIGN.md, "Locks and
//! waits"): a state lock, then the cell table (`chunks`),
//! then a cell's `st`; the cell table is never held while a cell is locked.
//! A cell lock may be held across a metadata call, never across L1 or L2
//! I/O (the punch itself is the exception: one `fallocate`). The `punch`
//! lock comes before the cell lock; readers take it without a state lock,
//! and the evictor only tries it. A claim (the `busy` map) comes before
//! the cell lock. A sync point holds the blob's claim across its syncs and
//! takes the `rewrite` lock (for a length change) and the cell lock under
//! it, like a chunk upload; an `fsync` waits for the claim holding nothing,
//! the evictor and the upload workers only try it. No sync point runs
//! under `reserving`: the eviction of `make_room` and `reserve` takes only
//! what is clean and wakes the evictor, and a write-side caller that
//! fails for space runs the sync points holding nothing (at most a
//! truncation's hold) and tries again (`with_synced_room`): first those
//! of the blobs whose claim is free, then, if that freed nothing, it waits
//! for a busy claim in steps of 100 ms and tries again, for up to
//! `write_wait_timeout` in all (a shutdown ends the wait). A
//! truncation's hold comes before the state lock (or is taken under it
//! without waiting for another hold); a fill holds no
//! state lock and waits for no claim while it runs, and a fill under a
//! claim waits for no hold. A fill of the read cache only tries the
//! blob's claim (`try_claim`) and drops its job if the claim is busy; its
//! punches take the claim and the `punch` lock like the second stage, and
//! only try them.
//!
//! # Metrics
//!
//! With [`Tier::with_metrics`], the engine reports reads (by layer, with
//! coverage), fetches, fetch admissions (by reason), uploads, evictions
//! (with the idle time from the blob's `last_access`, and separately those
//! with open handles), L1 residency and deletions to a
//! `tierfs_metrics::Metrics`. A read served from the temporary blob of a
//! fetch counts as an L1 read. A read-through from L2 without a fetch has no
//! coverage entry; it is counted with the rule label the episode map looked
//! up at the start of the episode. The `rule` label of a blob is resolved from
//! `MetaStore::blob_paths` when its tracking entry starts (creation, fetch),
//! once per read episode of a blob read from L2, and again before an upload
//! or eviction is reported, so those count under the file's current
//! location. It is never resolved per read. An eviction is reported once
//! `in_l1 = false` sticks, even if the L1 delete fails and is retried
//! later: from then on reads go to L2 and the coverage of the L1 copy is
//! final. Only the space comes back late.
//!
//! Failures of L2: module `l2watch`. The engine wraps the L2 store it is
//! given, so every failed call into L2 counts once in
//! `tierfs_l2_errors_total`. The wrapper also logs the failures, with or
//! without metrics: the first one per blob, then rate-limited.
//! `refresh_l2_space` sets `tierfs_l2_up` and, after a successful statfs,
//! `tierfs_l2_last_ok_timestamp_seconds`, and writes the due summary and
//! recovery lines.
//!
//! # Trace
//!
//! Module `trace`. With a [`Trace`] set ([`Tier::set_trace`], once,
//! before the mount), every open, read, write, truncation to another
//! length, close and delete sends one fixed-size event to the trace's
//! writer thread with `try_send`, for an offline replay of cache
//! policies, and `policy_changed` records the new state of blobs whose
//! files a retag changed. A handle gets its trace number at the open
//! (`Handle::trace_id`, 0 when nothing traces it). Without a trace the
//! cost is one `OnceLock` load per operation. `shutdown` closes the trace
//! last, after the workers and the sync points.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use log::{debug, error, info, warn};
use tierfs_core::{
    Bits, BlobFile, BlobId, BlobState, BlobStore, Error, Ino, Layer, LayerRole, LayerSpace,
    LayerUpdate, MetaStore, Released, Result, Space, MAX_FILE_SIZE,
};
use tierfs_metrics::{Admission, Metrics, RuleLabel};

mod admission;
mod chunked;
#[cfg(any(test, feature = "test-hooks"))]
mod hooks;
mod l2watch;
mod readcache;
mod trace;

pub use trace::{Trace, TraceConfig, TraceHeader, TraceRule};

use admission::{AdmitRule, BlobInfo, Episodes, Note, Reason};
use chunked::ChunkCell;
use l2watch::L2Health;
use readcache::{CacheJob, ReadCache, SeqTrack};

/// Buffer size for whole-blob copies (upload, fetch, copy on write).
const COPY_BUF: usize = 1 << 20;
/// How many upload candidates one upload pass asks for.
const UPLOAD_BATCH: usize = 64;
/// How many eviction candidates one eviction round asks for.
const EVICT_BATCH: usize = 1024;
/// A handle reports reads to `record_access` at most this often.
const ACCESS_INTERVAL: Duration = Duration::from_secs(1);
/// When a test hook of a whole-blob change runs (`Tier::layers_hook`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    /// Before the change. An error fails it like a failed persist.
    Before,
    /// After the change, outside every lock.
    After,
}

/// The test hook of whole-blob changes.
#[cfg(test)]
type LayersHook = Arc<dyn Fn(BlobId, LayerUpdate, Phase) -> Result<()> + Send + Sync>;

/// The test hook of the steps of a sync point.
#[cfg(test)]
type SyncHook = Arc<dyn Fn(BlobId, chunked::SyncStep) -> Result<()> + Send + Sync>;

/// How the test hook sees the undo of an eviction (`Tier::restore_l1`).
pub(crate) const L1_BACK: LayerUpdate = LayerUpdate {
    in_l1: Some(true),
    in_l2: None,
    dirty: None,
};

/// A layer change that undoes an optimistic flip (`undo_layers`), or a
/// pending one in `Tier::repair`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Repair {
    /// Chunks whose `l1` bit is set again, applied first: the chunks that
    /// were in L1 before an eviction (dirty chunks get theirs as well, see
    /// `ChunkMap::restore_l1`). Never a whole-blob `in_l1 = true`,
    /// which would also mark chunks in L1 that were punched before.
    l1: Option<Bits>,
    /// Whole-blob flags, applied after `l1`.
    update: LayerUpdate,
}

impl From<LayerUpdate> for Repair {
    fn from(update: LayerUpdate) -> Self {
        Repair { l1: None, update }
    }
}

impl Repair {
    /// The undo of an eviction that found the chunks `l1` in L1.
    fn l1_back(l1: Bits) -> Self {
        Repair {
            l1: Some(l1),
            update: LayerUpdate::default(),
        }
    }

    /// Adds a later fix on top of this one: its values win.
    fn merge(&mut self, later: &Repair) {
        if let Some(b) = &later.l1 {
            self.update.in_l1 = None;
            self.l1 = Some(match self.l1.take() {
                Some(mut old) if old.len() == b.len() => {
                    for i in 0..b.len() {
                        if b.get(i) {
                            old.set(i, true);
                        }
                    }
                    old
                }
                _ => b.clone(),
            });
        }
        if later.update.in_l1.is_some() {
            self.l1 = None;
        }
        let u = later.update;
        self.update.in_l1 = u.in_l1.or(self.update.in_l1);
        self.update.in_l2 = u.in_l2.or(self.update.in_l2);
        self.update.dirty = u.dirty.or(self.update.dirty);
    }
}

/// How long `shutdown` keeps retrying pending layer-flag repairs.
const REPAIR_GRACE: Duration = Duration::from_secs(10);
/// How often a write retries copy on write when the blob keeps changing.
const COW_ATTEMPTS: usize = 8;
/// How long a computed total of outstanding reservations is reused.
const RESERVATION_TTL: Duration = Duration::from_secs(2);
/// How many blobs `update_gauges`, the evictable-bytes check of `reserve`
/// and `make_room`, and `refresh_spaces` (the evictable and dirty bytes
/// that `statfs` reports) look at most. Beyond it the counts are too low:
/// fewer evictable bytes make `statfs` and the reserve check more cautious,
/// fewer dirty bytes make `statfs` report a little more L2 space.
const GAUGE_DIRTY_LIMIT: usize = 100_000;
/// How often the background threads refresh what `layer_spaces` reads from
/// the cache: the evictable and dirty bytes, and the space of L2.
const SPACE_REFRESH: Duration = Duration::from_secs(2);
/// How long `start` waits for the first answer of L2 to its space.
const SPACE_SEED_WAIT: Duration = Duration::from_secs(1);
/// Most blobs whose read episodes the engine remembers (see `admission`).
/// An entry costs about 100 bytes.
const EPISODE_CAPACITY: usize = 100_000;

/// Tuning of the tier engine. Sizes in bytes.
#[derive(Clone, Debug)]
pub struct TierConfig {
    /// Evict when free space on the L1 filesystem drops below this.
    pub min_free: u64,
    /// Evict until this much is free.
    pub target_free: u64,
    /// A blob is uploaded once it was not written for this long.
    pub upload_delay: Duration,
    pub upload_workers: usize,
    pub fetch_workers: usize,
    pub evict_interval: Duration,
    /// Reads of one blob with gaps shorter than this form one episode.
    pub episode_gap: Duration,
    /// A read of a blob not in L1 starts a whole-blob fetch when a second
    /// episode starts within this time after the end of the previous one.
    pub admit_window: Duration,
    /// ... or when one episode has read more than this many bytes.
    pub admit_bytes: u64,
    /// A read never starts a fetch of a blob larger than this fraction of
    /// the L1 filesystem's total size (0 < fraction <= 1).
    pub max_fetch_fraction: f64,
    /// A slot of a blob under an `upload_early` rule is uploaded once it
    /// was not written for this long.
    pub chunk_quiet: Duration,
    /// A blob gets a sync point once the uploads since its last one wrote
    /// this many bytes to L2 ...
    pub sync_max_bytes: u64,
    /// ... or once the first of them is this old.
    pub sync_max_age: Duration,
    /// How long a write waits for L1 space before it fails.
    pub write_wait_timeout: Duration,
    /// Reads fetch whole blobs by the episode and byte rules
    /// (`episode_gap`, `admit_window`, `admit_bytes`). Off: only blobs that
    /// a pinned inode uses are fetched whole on reads.
    pub whole_fetch: bool,
    /// The read cache: chunks that reads keep in L1 (see "Read cache" in
    /// the crate docs).
    pub read_cache: ReadCacheConfig,
}

/// How much L1 the read cache may take.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum CacheMax {
    Bytes(u64),
    /// A fraction of the total size of the L1 filesystem, in [0, 1].
    Fraction(f64),
}

/// Tuning of the read cache (see "Read cache" in the crate docs).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ReadCacheConfig {
    /// L1 space for the cached chunks: a sixteenth for chunks read ahead
    /// (at most 256 MiB, see `Tier::cache_budgets`), the rest for chunks a
    /// second read admitted. 0 turns the cache and the read-ahead off.
    pub max: CacheMax,
    /// A second read of a chunk admits it only within this time after the
    /// first one.
    pub window: Duration,
    /// Chunks read ahead of a sequential reader. 0: none.
    pub prefetch_chunks: u32,
}

impl ReadCacheConfig {
    /// No read cache and no read-ahead: reads from L2 leave nothing in L1.
    pub const OFF: ReadCacheConfig = ReadCacheConfig {
        max: CacheMax::Bytes(0),
        window: Duration::from_secs(3600),
        prefetch_chunks: 0,
    };
}

impl Default for ReadCacheConfig {
    /// A tenth of the L1 filesystem, a window of one hour, four chunks of
    /// read-ahead.
    fn default() -> Self {
        ReadCacheConfig {
            max: CacheMax::Fraction(0.1),
            window: Duration::from_secs(3600),
            prefetch_chunks: 4,
        }
    }
}

/// What a whole-blob upload (`Tier::upload_one`) did.
#[derive(Debug, PartialEq, Eq)]
enum Whole {
    /// The blob is clean.
    Clean,
    /// The blob stays dirty (it changed, or there was nothing to do).
    Dirty,
    /// Chunk uploads write into the blob's L2 blob: nothing was uploaded,
    /// the blob goes up slot by slot in place.
    InPlace,
}

/// An upload worker in the part of an upload pass for the blobs that are
/// not under an `upload_early` rule. While early blobs are dirty, at most
/// `upload_workers - 1` workers are there at a time, so one worker always
/// comes back to the early blobs soon. Dropped after each blob.
struct NormalSlot<'a>(&'a AtomicUsize);

impl<'a> NormalSlot<'a> {
    fn try_new(tier: &'a Tier, early_waiting: bool) -> Option<Self> {
        let max = match tier.cfg.upload_workers {
            n if early_waiting && n > 1 => n - 1,
            _ => usize::MAX,
        };
        let n = &tier.normal_uploads;
        if n.fetch_add(1, Ordering::SeqCst) >= max {
            n.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        Some(NormalSlot(n))
    }
}

impl Drop for NormalSlot<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Number of open handles of one blob.
#[derive(Default, Debug)]
struct OpenCount {
    handles: u32,
    writers: u32,
    /// Bumped by every eviction of the blob while handles are open. A state
    /// that reads an L1 file of the blob compares it with the value it saw
    /// before it opened the file (`FileState::evict_watch`).
    evicted: Arc<AtomicU64>,
}

/// What a state that reads an L1 file watches: the eviction counter of its
/// blob and the value it had before the file was opened.
type EvictWatch = (Arc<AtomicU64>, u64);

#[derive(Default)]
struct Counts {
    open: HashMap<BlobId, OpenCount>,
    /// Orphaned blobs that still had open handles when `delete_blobs` was
    /// called. They are deleted when their last handle goes away.
    pending_delete: HashSet<BlobId>,
}

/// Cached total of outstanding reservations.
#[derive(Default)]
struct Outstanding {
    total: u64,
    /// When `total` was computed. `None` forces a recompute.
    at: Option<Instant>,
    /// Bumped by every invalidation, so a recompute that overlapped one does
    /// not store its stale result as fresh.
    gen: u64,
}

/// What `layer_spaces` reads. Background threads refresh it.
#[derive(Default)]
struct SpaceCache {
    /// Evictable bytes of L1.
    evictable: u64,
    /// Bytes of dirty blobs that wait for upload.
    dirty: u64,
    /// Last known space of L2. `None` until L2 has answered once.
    l2: Option<Space>,
    /// The last attempt to get the space of L2 failed.
    l2_failing: bool,
}

/// A job of the fetch workers.
enum FetchWork {
    /// A fetch or a fill of a whole blob (`background_fetch`).
    Fetch(BlobId),
    /// A fill of the read cache.
    Cache(CacheJob),
}

impl FetchQueue {
    /// The next job: fetches first.
    fn next_work(&mut self) -> Option<FetchWork> {
        if let Some(id) = self.queue.pop_front() {
            self.queued.remove(&id);
            return Some(FetchWork::Fetch(id));
        }
        self.cache.pop_front().map(FetchWork::Cache)
    }
}

#[derive(Default)]
struct FetchQueue {
    queue: VecDeque<BlobId>,
    queued: HashSet<BlobId>,
    /// Fills of the read cache. The fetch workers take them when no fetch
    /// waits.
    cache: VecDeque<CacheJob>,
}

/// State shared by all handles of one inode (or owned by a single handle
/// opened by blob id). Guarded by its own mutex.
struct FileState {
    /// The blob currently backing the file. Changes on copy on write, on
    /// `share` and on `refresh_ino`.
    id: BlobId,
    /// The open blob file. `None` until a handle needs it, and again after
    /// the state was repointed to another blob.
    file: Option<Arc<dyn BlobFile>>,
    layer: Layer,
    /// `file` is an L1 file opened for writing.
    writable: bool,
    /// Set together with an L1 `file` (which is a `MixedFile` around it):
    /// the chunk state of the blob.
    chunks: Option<Arc<ChunkCell>>,
    /// Bumped on every modification and blob change. Copy on write compares
    /// it to detect writes that happened during its unlocked copy.
    gen: u64,
    /// A writer of this state runs copy on write; other writers wait on
    /// `StateCell::cow_done` and then check again.
    cow_running: bool,
    /// `Tier::fetch_gen` when this state last checked whether its L2 blob
    /// arrived in L1.
    l2_seen_gen: u64,
    /// Set together with an L1 `file`: the eviction counter of the blob and
    /// its value before the file was opened. A changed value means the
    /// blob was evicted, and the state drops the file before its next use.
    evict_watch: Option<EvictWatch>,
    /// Set together with an L2 `file`: the blob's `last_write` when the
    /// file was opened. A different value later means the blob was written
    /// (in L1) and uploaded again since, as a new L2 object: the open file
    /// may still be the old one.
    l2_last_write: Option<SystemTime>,
    /// Handles attached to this state, and how many of them write.
    handles: u32,
    writers: u32,
}

impl FileState {
    fn new(id: BlobId) -> Self {
        FileState {
            id,
            file: None,
            layer: Layer::L1,
            writable: false,
            chunks: None,
            gen: 0,
            cow_running: false,
            l2_seen_gen: 0,
            evict_watch: None,
            l2_last_write: None,
            handles: 0,
            writers: 0,
        }
    }

    /// Forgets the open file, so the next handle access reopens it.
    fn reset_file(&mut self) {
        self.file = None;
        self.layer = Layer::L1;
        self.writable = false;
        self.chunks = None;
        self.evict_watch = None;
        self.gen += 1;
    }

    /// True if `file` is an L1 file of a blob that was evicted since it was
    /// opened. One atomic load: this runs on every read.
    fn l1_evicted(&self) -> bool {
        self.layer == Layer::L1
            && self
                .evict_watch
                .as_ref()
                .is_some_and(|(c, seen)| c.load(Ordering::SeqCst) != *seen)
    }

    /// Drops an L1 file without touching the rest of the state, so the
    /// next access opens the blob again from its current layer.
    fn drop_l1_file(&mut self) {
        self.file = None;
        self.writable = false;
        self.chunks = None;
        self.evict_watch = None;
    }

    /// Uses `file`, an L1 file of the state's blob wrapped with the blob's
    /// chunk state (`Tier::wrap_l1`), with the eviction watch taken before
    /// the layer check that chose L1.
    fn set_l1_file(
        &mut self,
        (file, cell): (Arc<dyn BlobFile>, Arc<ChunkCell>),
        writable: bool,
        watch: EvictWatch,
    ) {
        self.file = Some(file);
        self.layer = Layer::L1;
        self.writable = writable;
        self.chunks = Some(cell);
        self.evict_watch = Some(watch);
        self.l2_last_write = None;
    }
}

/// A per-inode state with the condvar that writers wait on while another
/// writer of the same state runs copy on write.
struct StateCell {
    st: Mutex<FileState>,
    cow_done: Condvar,
}

impl StateCell {
    fn new(id: BlobId) -> Arc<Self> {
        Arc::new(StateCell {
            st: Mutex::new(FileState::new(id)),
            cow_done: Condvar::new(),
        })
    }
}

type SharedState = Arc<StateCell>;

/// The tier engine. Create it with [`Tier::new`].
pub struct Tier {
    this: Weak<Tier>,
    meta: Arc<dyn MetaStore>,
    l1: Arc<dyn BlobStore>,
    /// The L2 store, wrapped so that its failures count and get logged
    /// (`l2watch`).
    l2: Option<Arc<dyn BlobStore>>,
    /// Where the wrapped L2 store reports to; set with `l2`.
    l2_health: Option<Arc<L2Health>>,
    cfg: TierConfig,
    counts: Mutex<Counts>,
    /// Claimed blobs, each with a cancel flag for a delete to set, and the
    /// fetch that owns the claim, if it is a fetch.
    busy: Mutex<HashMap<BlobId, BusyEntry>>,
    busy_cv: Condvar,
    fetch: Mutex<FetchQueue>,
    fetch_cv: Condvar,
    /// Shared file states of inodes with open handles, with the number of
    /// handles using each.
    files: Mutex<HashMap<Ino, (SharedState, usize)>>,
    /// Blobs whose L1 delete failed after eviction cleared `in_l1`. The next
    /// eviction pass retries them.
    evict_retry: Mutex<HashSet<BlobId>>,
    /// Orphaned blobs not deleted because the metadata could not be made
    /// durable first (`delete_now`). The next eviction pass retries them.
    delete_retry: Mutex<HashSet<BlobId>>,
    /// Blobs with punched chunks whose fill an admitted read queued (see
    /// `admit_partial`). A fetch worker runs it.
    fills: Mutex<HashSet<BlobId>>,
    /// Layer flag fixes that could not be written before shutdown (the undo
    /// of an optimistic flip). Applied before the blob is used again.
    repair: Mutex<HashMap<BlobId, Repair>>,
    /// Bumped after every completed fetch into L1. Lets handles reading
    /// from L2 skip the metadata check until something was fetched.
    fetch_gen: AtomicU64,
    /// Read episodes of blobs read from L2, for the admission of
    /// whole-blob fetches. A leaf lock, only taken on the L2 read path.
    episodes: Mutex<Episodes>,
    /// The read cache (module `readcache`). A leaf lock.
    read_cache: Mutex<ReadCache>,
    /// The last id given to a run of reads (`SeqTrack`).
    runs: AtomicU64,
    /// Added to the clock of the episode map (tests only).
    #[cfg(test)]
    clock_skew: AtomicU64,
    /// `EVICT_BATCH` for the first eviction stage if above 0 (tests only).
    #[cfg(test)]
    evict_batch: AtomicUsize,
    metrics: Option<Arc<Metrics>>,
    outstanding: Mutex<Outstanding>,
    space_cache: Mutex<SpaceCache>,
    /// Bumped by every `start`, so the L2 space thread of an earlier start
    /// ends after a restart.
    space_gen: AtomicU64,
    /// `layer_spaces` read the cache since the last pass of `space_loop`.
    space_wanted: AtomicBool,
    /// Threads waiting for `reserving` (tests only).
    #[cfg(test)]
    reserving_waiters: AtomicUsize,
    /// Waits of `with_synced_room` for a claim held by another job (tests
    /// only).
    #[cfg(test)]
    room_waits: AtomicUsize,
    /// Eviction passes of the eviction thread (tests only).
    #[cfg(test)]
    evict_passes: AtomicUsize,
    /// Bytes of copies on write that passed the space check and are not
    /// committed or discarded yet (see `CowInflight`).
    cow_inflight: AtomicU64,
    /// Serializes `reserve`, so two reservations cannot both pass the space
    /// check with the same free bytes.
    reserving: Mutex<()>,
    /// Chunk state of the blobs someone works on (see `chunked`). Cells
    /// without a user are pruned when the table grows.
    chunks: Mutex<HashMap<BlobId, Arc<ChunkCell>>>,
    /// Bumped whenever a cell leaves `chunks`, so a cell load that overlaps
    /// that loads again (`chunk_cell`).
    cells_gen: AtomicU64,
    /// Test hook around the whole-blob changes of the bits
    /// (`apply_layers`, `restore_l1`), called outside every lock.
    #[cfg(test)]
    layers_hook: Mutex<Option<LayersHook>>,
    /// Test hook before each step of a sync point, called outside every
    /// lock. An error fails the sync point at that step.
    #[cfg(test)]
    sync_hook: Mutex<Option<SyncHook>>,
    /// Bumped whenever a claim is released under which a sync point
    /// reached its commit (`release_claim`): chunks it made clean may be
    /// free for a punch or an eviction since (`with_synced_room`).
    sync_gen: AtomicU64,
    /// Bytes uploaded to L2 that no sync point covers yet, over all cells.
    unsynced_total: AtomicU64,
    /// Numbers the chunk uploads, for the order of the second eviction
    /// stage.
    upload_seq: AtomicU64,
    /// Writes waiting for L1 space. While there are any, early uploads
    /// ignore `chunk_quiet`.
    space_waiters: AtomicUsize,
    /// Bytes the waiting writes need. The evictor frees them on top of
    /// `target_free`.
    space_needed: AtomicU64,
    /// L1 bytes taken by writes in progress (`WriteGrant`): they passed
    /// the space check and their data may not have reached L1 yet.
    write_granted: Mutex<u64>,
    /// L1 cannot punch holes: the second eviction stage is off.
    punch_unsupported: AtomicBool,
    /// Waiting writes sleep on `space_cv` (with `space_mx`).
    space_mx: Mutex<()>,
    space_cv: Condvar,
    /// Last time a write woke the background workers.
    last_kick: Mutex<Option<Instant>>,
    /// The last upload (of a chunk or of a whole blob) failed (not
    /// cancelled). A write that times out waiting for space then fails with
    /// EIO instead of ENOSPC.
    upload_failing: AtomicBool,
    /// The effective free space of L1 was below `min_free` at the start of
    /// the last upload pass: early uploads ignore `chunk_quiet` then.
    low_space: AtomicBool,
    /// Upload workers in the second part of an upload pass, the blobs
    /// that are not under an `upload_early` rule (`NormalSlot`).
    normal_uploads: AtomicUsize,
    stop: AtomicBool,
    sleep: Mutex<()>,
    sleep_cv: Condvar,
    workers: Mutex<Vec<JoinHandle<()>>>,
    /// The trace of the requests, if the binary set one (`set_trace`).
    trace: std::sync::OnceLock<Trace>,
}

/// Locks a mutex and ignores poisoning: a panic in another thread does not
/// make the protected data unusable for this engine.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Called before every chunk of a copy. An error stops the copy.
type Check<'a> = &'a dyn Fn() -> Result<()>;

fn no_check() -> Result<()> {
    Ok(())
}

/// Copies the first `len` bytes of `src` to `dst`, showing them to
/// `seen` in order.
fn copy_blob(
    src: &dyn BlobFile,
    dst: &dyn BlobFile,
    len: u64,
    check: Check,
    seen: &mut dyn FnMut(&[u8]),
) -> Result<()> {
    let mut buf = vec![0u8; COPY_BUF];
    let mut off = 0u64;
    while off < len {
        check()?;
        let want = usize::try_from((len - off).min(COPY_BUF as u64)).unwrap_or(COPY_BUF);
        let n = src.read_at(&mut buf[..want], off)?;
        if n == 0 {
            return Err(Error::Corrupt(format!(
                "blob ended at {off}, expected {len} bytes"
            )));
        }
        dst.write_at(&buf[..n], off)?;
        seen(&buf[..n]);
        off += n as u64;
    }
    Ok(())
}

/// Copies a whole blob into a new temporary blob of `store` and commits it.
/// Aborts the temporary blob on any failure. Returns the length.
fn copy_into(src: &dyn BlobFile, store: &dyn BlobStore, id: BlobId, check: Check) -> Result<u64> {
    copy_into_seen(src, store, id, check, &mut |_| {})
}

/// `copy_into` that shows the copied bytes to `seen` in order.
fn copy_into_seen(
    src: &dyn BlobFile,
    store: &dyn BlobStore,
    id: BlobId,
    check: Check,
    seen: &mut dyn FnMut(&[u8]),
) -> Result<u64> {
    let r = (|| {
        let len = src.len()?;
        let dst = store.create(id)?;
        copy_blob(src, &*dst, len, check, seen)?;
        check()?;
        dst.set_len(len)?;
        dst.sync()?;
        drop(dst);
        store.commit(id)?;
        Ok(len)
    })();
    if r.is_err() {
        if let Err(e) = store.abort(id) {
            warn!("tier: abort of temp blob {id} failed: {e}");
        }
    }
    r
}

/// A fresh random blob id from the kernel's random source.
fn random_blob_id() -> Result<BlobId> {
    let mut buf = [0u8; 16];
    let mut filled = 0usize;
    while filled < buf.len() {
        // SAFETY: the pointer and length describe the unfilled tail of `buf`.
        let r = unsafe {
            libc::getrandom(
                buf[filled..].as_mut_ptr().cast::<libc::c_void>(),
                buf.len() - filled,
                0,
            )
        };
        if r < 0 {
            let e = std::io::Error::last_os_error();
            if e.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(Error::Io(e));
        }
        filled += r as usize;
    }
    Ok(BlobId(u128::from_le_bytes(buf)))
}

/// Granularity of the fetched-ranges record of a fetch: 64 KiB, the chunk
/// size of the encrypted store (`tierfs_crypt::CHUNK_SIZE`). A read through
/// an encrypting L2 store decrypts whole chunks anyway, so the whole chunk
/// lands in the temporary blob and the next read in it is served from L1.
const FETCH_CHUNK: u64 = 64 << 10;
/// Chunks the sequential pass of a fetch claims and copies at a time
/// (`COPY_BUF` bytes).
const FETCH_WINDOW: u64 = COPY_BUF as u64 / FETCH_CHUNK;
/// How long the end of a fetch waits for readers' chunks before it checks
/// for cancellation again.
const FETCH_WAIT: Duration = Duration::from_millis(100);

/// A bit per chunk.
struct ChunkBits(Vec<u64>);

impl ChunkBits {
    fn new(chunks: u64) -> Self {
        ChunkBits(vec![0; chunks.div_ceil(64) as usize])
    }
    fn get(&self, c: u64) -> bool {
        self.0[(c / 64) as usize] & (1 << (c % 64)) != 0
    }
    fn set(&mut self, c: u64, v: bool) {
        let w = &mut self.0[(c / 64) as usize];
        if v {
            *w |= 1 << (c % 64);
        } else {
            *w &= !(1 << (c % 64));
        }
    }
}

/// Why a fetch ended without a committed copy. Kept on the fetch so every
/// waiter gets the same answer.
#[derive(Clone, Debug)]
enum FetchErr {
    /// Cancelled by a delete, or the blob disappeared.
    NotFound,
    Other(String),
}

impl FetchErr {
    fn from_error(e: &Error) -> Self {
        match e {
            Error::NotFound => FetchErr::NotFound,
            e => FetchErr::Other(e.to_string()),
        }
    }
    fn to_error(&self) -> Error {
        match self {
            FetchErr::NotFound => Error::NotFound,
            FetchErr::Other(m) => Error::Other(m.clone()),
        }
    }
}

enum FetchPhase {
    /// Created (temporary blob exists), no thread runs the sequential pass
    /// yet. Readers fill chunks.
    Idle,
    /// A thread runs the sequential pass. Readers fill chunks.
    Running,
    /// Ending: no reader starts new work. The runner waits for the readers
    /// to leave, then commits or discards the temporary blob.
    Ending,
    Done(std::result::Result<(), FetchErr>),
}

/// The fetched-ranges record of a fetch and its bookkeeping.
struct FetchState {
    /// Chunks whose bytes are in the temporary blob.
    present: ChunkBits,
    /// Chunks some thread is copying from L2 right now.
    inflight: ChunkBits,
    /// Chunks not present yet.
    missing: u64,
    /// Readers inside `Fetch::read`. The temporary blob is committed or
    /// discarded only when there is none.
    readers: u32,
    phase: FetchPhase,
    /// Set when a reader could not write to the temporary blob: the fetch
    /// must end with this error.
    failed: Option<FetchErr>,
}

impl FetchState {
    /// Marks the chunks in `first..=last` that are neither present nor in
    /// flight as in flight and returns them as runs `start..end`.
    fn claim_missing(&mut self, first: u64, last: u64) -> Vec<(u64, u64)> {
        let mut runs: Vec<(u64, u64)> = Vec::new();
        for c in first..=last {
            if self.present.get(c) || self.inflight.get(c) {
                continue;
            }
            self.inflight.set(c, true);
            match runs.last_mut() {
                Some((_, end)) if *end == c => *end = c + 1,
                _ => runs.push((c, c + 1)),
            }
        }
        runs
    }

    fn land(&mut self, runs: &[(u64, u64)], ok: bool) {
        for &(a, b) in runs {
            for c in a..b {
                self.inflight.set(c, false);
                if ok && !self.present.get(c) {
                    self.present.set(c, true);
                    self.missing -= 1;
                }
            }
        }
    }

    fn all_present(&self, first: u64, last: u64) -> bool {
        (first..=last).all(|c| self.present.get(c))
    }

    fn open(&self) -> bool {
        self.failed.is_none() && matches!(self.phase, FetchPhase::Idle | FetchPhase::Running)
    }
}

/// A fetch of one blob from L2 into an L1 temporary blob. It owns the blob's
/// claim from its creation until it is committed or discarded.
///
/// Readers of the blob share it: a read copies the chunks it needs from L2
/// into the temporary blob (unless they are present) and serves the range
/// from there. The sequential pass skips present chunks, and nobody copies a
/// chunk another thread is copying, so every byte crosses L2 once.
struct Fetch {
    id: BlobId,
    size: u64,
    chunks: u64,
    src: Box<dyn BlobFile>,
    /// The chunk bits of the blob when the fetch started, for the reads
    /// from L2 (`chunked::SlotPlan`): the blob is clean and stays so while
    /// the fetch holds its claim.
    map: tierfs_core::ChunkMap,
    /// For the count of slots that read as holes.
    metrics: Option<Arc<Metrics>>,
    /// The L1 temporary blob. Taken out to commit or discard it, once no
    /// reader is left.
    temp: Mutex<Option<Arc<dyn BlobFile>>>,
    /// The cancel flag of the claim this fetch owns.
    cancel: Arc<AtomicBool>,
    st: Mutex<FetchState>,
    cv: Condvar,
}

/// Counts a reader in `FetchState::readers` until dropped.
struct FetchReader<'a>(&'a Fetch);

impl Drop for FetchReader<'_> {
    fn drop(&mut self) {
        lock(&self.0.st).readers -= 1;
        self.0.cv.notify_all();
    }
}

impl Fetch {
    fn new(
        id: BlobId,
        src: Box<dyn BlobFile>,
        size: u64,
        temp: Box<dyn BlobFile>,
        cancel: Arc<AtomicBool>,
        map: tierfs_core::ChunkMap,
        metrics: Option<Arc<Metrics>>,
    ) -> Self {
        let chunks = size.div_ceil(FETCH_CHUNK);
        Fetch {
            id,
            size,
            chunks,
            src,
            map,
            metrics,
            temp: Mutex::new(Some(Arc::from(temp))),
            cancel,
            st: Mutex::new(FetchState {
                present: ChunkBits::new(chunks),
                inflight: ChunkBits::new(chunks),
                missing: chunks,
                readers: 0,
                phase: FetchPhase::Idle,
                failed: None,
            }),
            cv: Condvar::new(),
        }
    }

    /// Fails with `NotFound` once a delete cancelled the claim, with
    /// `Other` on shutdown (like `Claim::check`), and with the reader's
    /// error once a reader failed to write to the temporary blob.
    fn check(&self, tier: &Tier) -> Result<()> {
        if self.cancel.load(Ordering::SeqCst) {
            return Err(Error::NotFound);
        }
        if tier.stopping() {
            return Err(Error::Other("interrupted by shutdown".into()));
        }
        if let Some(e) = &lock(&self.st).failed {
            return Err(e.to_error());
        }
        Ok(())
    }

    /// The error a reader recorded, if any.
    fn failed(&self) -> Option<FetchErr> {
        lock(&self.st).failed.clone()
    }

    /// Takes the job of running this fetch (Idle to Running). False if
    /// another thread has it or the fetch ended.
    fn take_run(&self) -> bool {
        let mut st = lock(&self.st);
        if matches!(st.phase, FetchPhase::Idle) {
            st.phase = FetchPhase::Running;
            true
        } else {
            false
        }
    }

    /// Waits until the fetch is done and returns its result.
    fn wait_done(&self) -> Result<()> {
        let mut st = lock(&self.st);
        loop {
            if let FetchPhase::Done(r) = &st.phase {
                return r.clone().map_err(|e| e.to_error());
            }
            st = self.cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
    }

    fn temp(&self) -> Option<Arc<dyn BlobFile>> {
        lock(&self.temp).clone()
    }

    /// Byte range of the chunks `a..b`.
    fn byte_range(&self, a: u64, b: u64) -> (u64, u64) {
        (a * FETCH_CHUNK, (b * FETCH_CHUNK).min(self.size))
    }

    /// Copies the chunk runs (claimed in flight by the caller) from L2 into
    /// the temporary blob, at most `COPY_BUF` bytes per read. Returns the
    /// bytes copied. An error says whether the L1 side failed.
    fn fill(&self, runs: &[(u64, u64)]) -> std::result::Result<u64, (Error, bool)> {
        let temp = self
            .temp()
            .ok_or_else(|| (Error::Other("fetch already ended".into()), false))?;
        let mut buf = Vec::new();
        let mut copied = 0;
        for &(a, b) in runs {
            let (mut off, end) = self.byte_range(a, b);
            while off < end {
                let n = (end - off).min(COPY_BUF as u64) as usize;
                buf.resize(n, 0);
                // Slot by slot as the bits say: a slot with data must not
                // read as a hole.
                let plan = chunked::SlotPlan::new(&self.map, off, n as u64);
                let got = chunked::read_planned(&*self.src, &plan, &mut buf, off).map_err(|e| {
                    let e = match e {
                        chunked::PlanErr::Io(e) => e,
                        chunked::PlanErr::Hole(s) => {
                            chunked::hole_error(self.metrics.as_deref(), self.id, s)
                        }
                    };
                    (e, false)
                })?;
                if got < n {
                    return Err((
                        Error::Corrupt(format!(
                            "blob ended at {}, expected {} more bytes",
                            off + got as u64,
                            n - got
                        )),
                        false,
                    ));
                }
                temp.write_at(&buf, off).map_err(|e| (e, true))?;
                off += n as u64;
                copied += n as u64;
            }
        }
        Ok(copied)
    }

    /// Copies the claimed runs and records the outcome. The runs leave the
    /// in-flight set in every case, also when the copy panics. A reader
    /// (`reader = true`) whose L1 write fails marks the whole fetch failed.
    fn fill_and_land(&self, runs: &[(u64, u64)], reader: bool) -> Result<u64> {
        let mut landing = Landing {
            fetch: self,
            runs,
            ok: false,
        };
        match self.fill(runs) {
            Ok(n) => {
                landing.ok = true;
                drop(landing);
                Ok(n)
            }
            Err((e, l1)) => {
                drop(landing);
                if reader && l1 {
                    let mut st = lock(&self.st);
                    if st.failed.is_none() {
                        st.failed = Some(FetchErr::Other(format!(
                            "write to the temporary blob failed: {e}"
                        )));
                    }
                    drop(st);
                    self.cv.notify_all();
                }
                Err(e)
            }
        }
    }

    /// Reads up to `buf.len()` bytes at `off` through the fetch: copies the
    /// missing chunks of the range from L2 into the temporary blob (waiting
    /// for chunks another thread is copying), then reads the range from the
    /// temporary blob. Returns the byte count and whether this call read
    /// from L2, or `None` if the fetch is ending or ended (the caller then
    /// checks L1 again or reads L2 directly).
    fn read(&self, buf: &mut [u8], off: u64) -> Result<Option<(usize, bool)>> {
        if off >= self.size || buf.is_empty() {
            return Ok(Some((0, false)));
        }
        let end = off.saturating_add(buf.len() as u64).min(self.size);
        let (first, last) = (off / FETCH_CHUNK, (end - 1) / FETCH_CHUNK);
        let mut st = lock(&self.st);
        if !st.open() {
            return Ok(None);
        }
        st.readers += 1;
        drop(st);
        let _reader = FetchReader(self);
        let mut from_l2 = false;
        loop {
            let mut st = lock(&self.st);
            if !st.open() {
                return Ok(None);
            }
            let runs = st.claim_missing(first, last);
            if runs.is_empty() {
                if st.all_present(first, last) {
                    break;
                }
                // Another thread copies the rest right now.
                drop(self.cv.wait(st).unwrap_or_else(|e| e.into_inner()));
                continue;
            }
            drop(st);
            self.fill_and_land(&runs, true)?;
            from_l2 = true;
        }
        let temp = self
            .temp()
            .ok_or_else(|| Error::Other("fetch already ended".into()))?;
        let want = (end - off) as usize;
        read_full(&*temp, &mut buf[..want], off)?;
        Ok(Some((want, from_l2)))
    }
}

/// Takes chunk runs out of the in-flight set when dropped, as present if
/// `ok`, and wakes the waiters.
struct Landing<'a> {
    fetch: &'a Fetch,
    runs: &'a [(u64, u64)],
    ok: bool,
}

impl Drop for Landing<'_> {
    fn drop(&mut self) {
        lock(&self.fetch.st).land(self.runs, self.ok);
        self.fetch.cv.notify_all();
    }
}

/// Reads exactly `buf.len()` bytes at `off`.
fn read_full(f: &dyn BlobFile, buf: &mut [u8], off: u64) -> Result<()> {
    let mut done = 0;
    while done < buf.len() {
        let n = f.read_at(&mut buf[done..], off + done as u64)?;
        if n == 0 {
            return Err(Error::Corrupt(format!(
                "blob ended at {}, expected {} more bytes",
                off + done as u64,
                buf.len() - done
            )));
        }
        done += n;
    }
    Ok(())
}

/// An entry of the `busy` map.
struct BusyEntry {
    cancel: Arc<AtomicBool>,
    /// Set while a fetch owns the claim (after its temporary blob exists).
    fetch: Option<Arc<Fetch>>,
    /// The claim holder is setting up a fetch: readers wait for it instead
    /// of reading L2 directly.
    starting: bool,
    /// A sync point under this claim reached its commit (`mark_synced`):
    /// it may have made chunks clean that only become free for a punch or
    /// an eviction once the claim is released. Its release bumps
    /// `sync_gen`.
    synced: bool,
    /// The holder leaves L2 current (a fill of the read cache): readers
    /// that find the blob out of L1 read L2 at once instead of waiting
    /// for the claim (`non_fetch_claim_held`).
    reads_ok: bool,
}

/// Why a read admits its blob, from `Tier::note_read`.
struct Admitted {
    reason: Reason,
    /// Size of the blob.
    size: u64,
    rule: RuleLabel,
    /// The time of the read in the episode map.
    now: Instant,
}

/// What `Tier::admit_read` decided.
enum Admit {
    /// The fetch to read through: admitted now, or started by another
    /// thread meanwhile.
    Fetch(Arc<Fetch>),
    /// L1 has the blob now.
    InL1,
    /// No fetch: read L2 directly. Carries the rule label of the blob for
    /// the read metrics (`None` without metrics).
    No(Option<RuleLabel>),
}

/// A read served on the L2 path of a handle.
struct L2Read {
    n: usize,
    /// The layer that served it (L1 for a read from a fetch's temporary
    /// blob).
    layer: Layer,
    /// The rule label for the read metrics of a read the coverage tracker
    /// does not cover (a direct L2 read without a fetch).
    rule: Option<RuleLabel>,
    /// Served through a whole-blob fetch: the read cache leaves it alone.
    fetched: bool,
}

/// What `Tier::fetch_or_start` found.
enum Started {
    Fetch(Arc<Fetch>),
    /// L1 has the blob.
    InL1,
    /// Another job (not a fetch) holds the claim.
    Busy,
    /// Some chunks of the blob are in L1: it is not fetched whole, which
    /// would replace its L1 file (and dirty chunks) under open handles, but
    /// filled (`fill_l1`). The claim is released.
    Partial,
}

/// A claim on one blob in the `busy` map. Released when dropped.
struct Claim<'a> {
    tier: &'a Tier,
    id: BlobId,
    cancel: Arc<AtomicBool>,
}

impl Claim<'_> {
    /// Fails with `NotFound` once a delete cancelled this claim, and with
    /// `Other` on shutdown.
    fn check(&self) -> Result<()> {
        self.check_cancel()?;
        if self.tier.stopping() {
            return Err(Error::Other("interrupted by shutdown".into()));
        }
        Ok(())
    }

    /// Fails with `NotFound` once a delete cancelled this claim. For the
    /// sync points of a shutdown, which run after the stop.
    fn check_cancel(&self) -> Result<()> {
        if self.cancel.load(Ordering::SeqCst) {
            return Err(Error::NotFound);
        }
        Ok(())
    }
}

impl Claim<'_> {
    /// Gives up ownership without releasing the claim: a fetch takes it
    /// over and releases it in `Tier::end_fetch`.
    fn detach(self) {
        std::mem::forget(self);
    }
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        self.tier.release_claim(self.id, &self.cancel);
    }
}

impl Tier {
    pub fn new(
        meta: Arc<dyn MetaStore>,
        l1: Arc<dyn BlobStore>,
        l2: Option<Arc<dyn BlobStore>>,
        cfg: TierConfig,
    ) -> Arc<Self> {
        Self::with_metrics(meta, l1, l2, cfg, None)
    }

    /// Like [`Tier::new`], reporting to `metrics` if given.
    pub fn with_metrics(
        meta: Arc<dyn MetaStore>,
        l1: Arc<dyn BlobStore>,
        l2: Option<Arc<dyn BlobStore>>,
        cfg: TierConfig,
        metrics: Option<Arc<Metrics>>,
    ) -> Arc<Self> {
        let episodes = Mutex::new(Episodes::new(
            AdmitRule {
                episode_gap: cfg.episode_gap,
                admit_window: cfg.admit_window,
                admit_bytes: cfg.admit_bytes,
                whole: cfg.whole_fetch,
            },
            EPISODE_CAPACITY,
        ));
        let window = cfg.read_cache.window;
        let l2_health = l2
            .as_ref()
            .map(|_| Arc::new(L2Health::new(metrics.clone())));
        let l2 = l2
            .zip(l2_health.clone())
            .map(|(s, h)| Arc::new(l2watch::Watched::new(s, h)) as Arc<dyn BlobStore>);
        Arc::new_cyclic(|this| Tier {
            this: this.clone(),
            meta,
            l1,
            l2,
            l2_health,
            cfg,
            counts: Mutex::new(Counts::default()),
            busy: Mutex::new(HashMap::new()),
            busy_cv: Condvar::new(),
            fetch: Mutex::new(FetchQueue::default()),
            fetch_cv: Condvar::new(),
            files: Mutex::new(HashMap::new()),
            evict_retry: Mutex::new(HashSet::new()),
            delete_retry: Mutex::new(HashSet::new()),
            fills: Mutex::new(HashSet::new()),
            repair: Mutex::new(HashMap::new()),
            fetch_gen: AtomicU64::new(0),
            episodes,
            read_cache: Mutex::new(ReadCache::new(window)),
            runs: AtomicU64::new(0),
            #[cfg(test)]
            clock_skew: AtomicU64::new(0),
            #[cfg(test)]
            evict_batch: AtomicUsize::new(0),
            metrics,
            outstanding: Mutex::new(Outstanding::default()),
            space_cache: Mutex::new(SpaceCache::default()),
            space_gen: AtomicU64::new(0),
            space_wanted: AtomicBool::new(false),
            cow_inflight: AtomicU64::new(0),
            #[cfg(test)]
            reserving_waiters: AtomicUsize::new(0),
            #[cfg(test)]
            room_waits: AtomicUsize::new(0),
            #[cfg(test)]
            evict_passes: AtomicUsize::new(0),
            reserving: Mutex::new(()),
            chunks: Mutex::new(HashMap::new()),
            cells_gen: AtomicU64::new(0),
            #[cfg(test)]
            layers_hook: Mutex::new(None),
            #[cfg(test)]
            sync_hook: Mutex::new(None),
            sync_gen: AtomicU64::new(0),
            unsynced_total: AtomicU64::new(0),
            upload_seq: AtomicU64::new(0),
            space_waiters: AtomicUsize::new(0),
            space_needed: AtomicU64::new(0),
            write_granted: Mutex::new(0),
            punch_unsupported: AtomicBool::new(false),
            space_mx: Mutex::new(()),
            space_cv: Condvar::new(),
            last_kick: Mutex::new(None),
            upload_failing: AtomicBool::new(false),
            low_space: AtomicBool::new(false),
            normal_uploads: AtomicUsize::new(0),
            stop: AtomicBool::new(false),
            sleep: Mutex::new(()),
            sleep_cv: Condvar::new(),
            workers: Mutex::new(Vec::new()),
            trace: std::sync::OnceLock::new(),
        })
    }

    /// Records the requests the engine serves to `trace` from now on (see
    /// the module `trace`). Set it before the first handle is opened:
    /// handles opened before stay out of the trace. Only one trace per
    /// engine; a second one is returned as the error.
    pub fn set_trace(&self, trace: Trace) -> std::result::Result<(), Trace> {
        self.trace.set(trace)
    }

    /// A retag changed the policy or the early flag of files that use the
    /// blobs `ids` (`MetaStore::retag_changed`): records their new state in
    /// the trace, as the evictor sees it (pinned if a pinned inode uses the
    /// blob, early if `punch_allowed`), with the rule of the blob's first
    /// path. Costs nothing without a trace; a blob gone meanwhile is
    /// skipped.
    pub fn policy_changed(&self, ids: &[BlobId]) {
        let Some(t) = self.trace.get() else {
            return;
        };
        for &id in ids {
            let r = self
                .meta
                .blob(id)
                .and_then(|b| Ok((b.pinned_refs > 0, self.meta.punch_allowed(id)?)));
            match r {
                Ok((pinned, early)) => {
                    let rule = self.metrics.as_ref().map(|m| self.rule_of(m, id));
                    t.policy(id, pinned, early, rule);
                }
                Err(Error::NotFound) => {}
                Err(e) => warn!("tier: state of blob {id} for the trace: {e}"),
            }
        }
    }

    /// Spawns the worker threads. Without L2 there is nothing to upload,
    /// fetch or evict, so no thread is started.
    pub fn start(self: &Arc<Self>) -> Result<()> {
        let mut workers = lock(&self.workers);
        if !workers.is_empty() {
            return Err(Error::Invalid("tier engine already started".into()));
        }
        self.stop.store(false, Ordering::SeqCst);
        self.mark_dirty_chunks_in_l1();
        if self.l2.is_none() {
            info!("tier: no L2 configured, no worker threads");
            return Ok(());
        }
        let mut spawn = |name: String, f: fn(&Tier)| -> Result<()> {
            let tier = Arc::clone(self);
            let h = std::thread::Builder::new()
                .name(name)
                .spawn(move || f(&tier))?;
            workers.push(h);
            Ok(())
        };
        for i in 0..self.cfg.upload_workers {
            spawn(format!("tier-upload-{i}"), Tier::upload_loop)?;
        }
        for i in 0..self.cfg.fetch_workers {
            spawn(format!("tier-fetch-{i}"), Tier::fetch_loop)?;
        }
        spawn("tier-evict".into(), Tier::evict_loop)?;
        self.refresh_spaces();
        spawn("tier-space".into(), Tier::space_loop)?;
        drop(workers);
        self.start_l2_space_thread()?;
        info!(
            "tier: started {} upload, {} fetch, 1 eviction and 2 space threads",
            self.cfg.upload_workers, self.cfg.fetch_workers
        );
        Ok(())
    }

    /// Sets the `l1` bit of dirty chunks that lack it while the blob's L1
    /// file exists. Only a lost commit leaves that state: the undo of an
    /// eviction that a write overlapped (`restore_l1`), cut short by a
    /// crash or a power failure. The dirty chunk's newest bytes are in the
    /// L1 file, and without the bit the blob would never be uploaded or
    /// evicted, and a fetch would put the older L2 copy over them. A dirty
    /// chunk without an L1 file is lost; it is logged, and fsck reports it.
    fn mark_dirty_chunks_in_l1(&self) {
        let ids = match self.meta.dirty_not_in_l1() {
            Ok(ids) => ids,
            Err(e) => {
                warn!("tier: looking for dirty chunks out of L1 failed: {e}");
                return;
            }
        };
        for id in ids {
            let r = (|| {
                let map = self.meta.chunks(id)?;
                let out: Vec<u64> = (0..map.count())
                    .filter(|&i| map.dirty.get(i) && !map.l1.get(i))
                    .collect();
                if out.is_empty() {
                    return Ok(());
                }
                match self.l1.open(id, false) {
                    Ok(_) => {}
                    Err(Error::NotFound) => {
                        error!(
                            "tier: blob {id} has {} dirty chunks and no L1 file: \
                             their data is lost, run tierfs fsck",
                            out.len()
                        );
                        return Ok(());
                    }
                    Err(e) => return Err(e),
                }
                self.change_cell(id, |m| {
                    for &i in &out {
                        if i < m.count() && m.dirty.get(i) {
                            m.l1.set(i, true);
                        }
                    }
                })?;
                warn!(
                    "tier: marked {} dirty chunks of blob {id} in L1 again, \
                     whose mark a crash lost",
                    out.len()
                );
                Ok(())
            })();
            if let Err(e) = r {
                error!("tier: repairing the dirty chunks of blob {id} failed: {e}");
            }
        }
    }

    /// Stops the worker threads and waits for them. A copy in progress gives
    /// up at its next 1 MiB chunk and its temporary blob is aborted.
    ///
    /// Then it keeps retrying pending layer-flag repairs (see `repair`) for
    /// up to 10 s. A repair still pending after that is lost with the
    /// process: each one is logged at error level with a hint to run
    /// `tierfs fsck`, which compares the stores with the metadata.
    pub fn shutdown(&self) {
        self.stop.store(true, Ordering::SeqCst);
        {
            let _g = lock(&self.sleep);
            self.sleep_cv.notify_all();
        }
        {
            let _g = lock(&self.fetch);
            self.fetch_cv.notify_all();
        }
        {
            // A write-side caller that waits for a claim (`with_synced_room`)
            // gives up now.
            let _g = lock(&self.busy);
            self.busy_cv.notify_all();
        }
        self.space_freed();
        let handles: Vec<_> = lock(&self.workers).drain(..).collect();
        for h in handles {
            let name = h.thread().name().unwrap_or("?").to_string();
            if h.join().is_err() {
                error!("tier: worker {name} panicked");
            }
        }
        info!("tier: workers stopped");
        self.abandon_idle_fetches();
        // Uploads that wait for a sync point: synced now, they need not
        // be uploaded again after the restart.
        let _ = self.sync_pending(tierfs_metrics::SyncReason::Shutdown, true);
        self.finish_repairs(REPAIR_GRACE);
        // Last: the writer writes what is pending, flushes and ends.
        if let Some(t) = self.trace.get() {
            t.close();
        }
    }

    /// Retries pending repairs until none is left or `grace` has passed, then
    /// logs the abandoned ones.
    fn finish_repairs(&self, grace: Duration) {
        let deadline = Instant::now() + grace;
        let mut delay = Duration::from_millis(10);
        loop {
            self.repair_all();
            if lock(&self.repair).is_empty() {
                return;
            }
            if Instant::now() + delay > deadline {
                break;
            }
            std::thread::sleep(delay);
            delay = (delay * 2).min(Duration::from_secs(1));
        }
        for (id, repair) in lock(&self.repair).iter() {
            error!(
                "tier: abandoned layer flag repair of blob {id} ({repair:?}): \
                 metadata may be wrong, run tierfs fsck"
            );
        }
    }

    /// Opens a blob by id. Prefer [`Tier::open_ino`]: a handle opened by blob
    /// id cannot do copy on write, so its write to a shared blob (refs > 1)
    /// fails with `Error::Unsupported`.
    pub fn open(&self, id: BlobId, write: bool) -> Result<Handle> {
        let state = StateCell::new(id);
        self.attach(state, None, write)
    }

    /// Opens the blob of inode `ino`. Handles of the same inode share one
    /// state, so after a copy on write, `share` or `refresh_ino` all of them
    /// follow the new blob.
    pub fn open_ino(&self, ino: Ino, write: bool) -> Result<Handle> {
        let state = {
            let mut files = lock(&self.files);
            match files.get_mut(&ino) {
                Some((state, users)) => {
                    *users += 1;
                    Arc::clone(state)
                }
                None => {
                    let id = self.meta.blob_of(ino)?;
                    let state = StateCell::new(id);
                    files.insert(ino, (Arc::clone(&state), 1));
                    state
                }
            }
        };
        self.attach(state, Some(ino), write)
    }

    /// Whole-file copy: points `dst` at the blob of `src` with
    /// `MetaStore::share_blob` and repoints the open handles of `dst`.
    ///
    /// Holds the per-inode state locks of `src` and `dst` (in inode order)
    /// around the metadata change, so a write through `src` either completes
    /// before the share or does its `refs` check after it and copies on
    /// write. Open handles of `dst` move to the shared blob like in
    /// `refresh_ino`. Returns the `Released` of `share_blob`: the caller
    /// passes `orphaned` to `delete_blobs` (this method deletes nothing).
    pub fn share(&self, src: Ino, dst: Ino) -> Result<Released> {
        let delete = {
            // Holding `files` keeps a concurrent `open_ino` from attaching
            // with a blob id read before the change.
            let files = lock(&self.files);
            let mut inos = vec![src, dst];
            inos.sort_unstable();
            inos.dedup();
            let states: Vec<(Ino, SharedState)> = inos
                .iter()
                .filter_map(|ino| files.get(ino).map(|(s, _)| (*ino, Arc::clone(s))))
                .collect();
            let mut guards: Vec<(Ino, MutexGuard<'_, FileState>)> =
                states.iter().map(|(ino, s)| (*ino, lock(&s.st))).collect();
            let dst_state = guards.iter_mut().find(|(ino, _)| *ino == dst);
            // Read the shared blob first: once share_blob succeeded, nothing
            // may fail, or the caller would never see `released` and the old
            // blob of dst would leak. Under the src lock, src keeps its blob.
            let new = match dst_state {
                Some(_) => Some(self.meta.blob_of(src)?),
                None => None,
            };
            let released = self.meta.share_blob(src, dst)?;
            let mut delete = None;
            if let (Some((_, st)), Some(new)) = (dst_state, new) {
                delete = self.repoint(st, dst, new);
            }
            drop(guards);
            drop(files);
            (released, delete)
        };
        let (released, delete) = delete;
        if let Some(old) = delete {
            self.delete_now(old);
        }
        Ok(released)
    }

    /// Re-reads `blob_of(ino)` and repoints the open handles of `ino` to it.
    /// For namespace changes that bypass [`Tier::share`]. No-op if `ino` has
    /// no open handle or still has the same blob.
    ///
    /// The open-handle counts move from the old blob to the new one. If the
    /// old blob was orphaned and handed to `delete_blobs` already, it is
    /// deleted now that no handle uses it. The handles reopen the new blob on
    /// their next access (a writer fetches it into L1 first). A write to the
    /// new blob, if it is shared, does copy on write.
    pub fn refresh_ino(&self, ino: Ino) -> Result<()> {
        let state = match lock(&self.files).get(&ino) {
            Some((s, _)) => Arc::clone(s),
            None => return Ok(()),
        };
        let delete = {
            let mut st = lock(&state.st);
            // Read under the state lock, so a concurrent copy on write of
            // this inode cannot be undone by a stale value.
            let new = self.meta.blob_of(ino)?;
            self.repoint(&mut st, ino, new)
        };
        if let Some(old) = delete {
            self.delete_now(old);
        }
        Ok(())
    }

    /// Deletes orphaned blobs from L1 and L2. Best effort: errors are logged.
    /// A blob with open handles is deleted when its last handle is dropped.
    /// An upload or fetch of the blob in progress is cancelled first.
    pub fn delete_blobs(&self, ids: &[BlobId]) {
        for &id in ids {
            {
                let mut c = lock(&self.counts);
                if c.open.contains_key(&id) {
                    debug!("tier: blob {id} still open, deleting it on release");
                    c.pending_delete.insert(id);
                    continue;
                }
            }
            self.delete_now(id);
        }
    }

    /// Fetches the whole blob into L1 and blocks until it is there. Returns
    /// at once if L1 has it. `Error::NotFound` without L2, or if the blob is
    /// deleted meanwhile. Fails after `shutdown`.
    ///
    /// If readers started a fetch of the blob already, this joins it: it
    /// runs the fetch's sequential pass if no thread does yet (skipping the
    /// chunks the readers copied), or waits for it to end.
    ///
    /// A new fetch skips the admission rule of reads, but not the space
    /// check: if the blob does not fit into the effective free space (free
    /// minus outstanding reservations minus what running fetches still
    /// copy) without dropping below `min_free`, it runs an eviction pass,
    /// and fails with `Error::NoSpace` if the blob still does not fit.
    ///
    /// If L1 lacks the room because uploaded chunks wait for a sync point,
    /// it runs those sync points (holding nothing), waiting for a blob's
    /// claim if another thread holds it, and tries again
    /// (`with_synced_room`).
    pub fn ensure_l1(&self, id: BlobId) -> Result<()> {
        self.with_synced_room(|| self.ensure_l1_once(id))
    }

    fn ensure_l1_once(&self, id: BlobId) -> Result<()> {
        if !self.repair_one(id) {
            // A pending undo of an eviction means L1 may hold newer data than
            // L2: a fetch would overwrite it.
            return Err(Error::Other(format!(
                "layer flags of blob {id} need repair"
            )));
        }
        if self.meta.blob(id)?.in_l1 {
            return Ok(());
        }
        if self.l2.is_none() {
            return Err(Error::NotFound);
        }
        let mut retried = false;
        loop {
            // Some chunks punched out of L1: bring those back in place. A
            // whole fetch would replace the L1 file and its dirty chunks. If
            // the blob left L1 whole meanwhile, or a fetch holds it, fetch
            // it or join the fetch.
            if let Some(cell) = self.partial_cell(id)? {
                if self.fill_l1(&cell)? {
                    return Ok(());
                }
            }
            let (r, joined) = match self.start_for_write(id)? {
                // Ours, but a reader's failure counts as someone else's.
                Started::Fetch(f) if f.take_run() => {
                    let r = self.run_fetch(&f);
                    (r, f.failed().is_some())
                }
                Started::Fetch(f) => (f.wait_done(), true),
                Started::InL1 => (Ok(()), false),
                // Chunks came back into L1 since the check above: fill.
                Started::Partial => continue,
                Started::Busy => (Err(Error::Other(format!("blob {id} stayed busy"))), false),
            };
            match r {
                // A fetch another thread ran, or one a reader failed (an L1
                // write error), failed for reasons not our own: try once
                // more with a fresh fetch. A delete (NotFound) is final.
                Err(e)
                    if joined && !retried && !matches!(e, Error::NotFound) && !self.stopping() =>
                {
                    debug!("tier: fetch of {id} failed ({e}), trying once more");
                    retried = true;
                }
                r => return r,
            }
        }
    }

    /// The metrics this engine reports to, if any.
    pub fn metrics(&self) -> Option<&Arc<Metrics>> {
        self.metrics.as_ref()
    }

    /// Reserves `bytes` bytes of L1 space for blob `id` (a `fallocate` of
    /// its first `bytes` bytes). Nothing is allocated on disk; see the crate
    /// docs on reservations. A smaller reservation than the blob already has
    /// is a no-op. Returns the reservation the blob had before, for
    /// [`Tier::restore_reservation`].
    ///
    /// The check is against the effective free space, so this fails with
    /// `Error::NoSpace` when `free - outstanding - request` would drop below
    /// `min_free`, even if the disk physically has room (also without L2).
    ///
    /// If the effective free space after the reservation would drop below
    /// `min_free`, it fails with `Error::NoSpace` at once when even evicting
    /// every eviction candidate would not help. Otherwise it runs an
    /// eviction pass (to `target_free`) and checks again, failing with
    /// `Error::NoSpace` if it still does not fit (a candidate can turn
    /// unevictable meanwhile, e.g. by being opened).
    ///
    /// A blob without an L1 file (evicted whole) has no L1 space to
    /// promise: its reservations are dropped (`outstanding_reservations`).
    /// Its bytes are in L2, and a write fetches the blob with the space
    /// check of a fetch. So a reservation within its size changes nothing
    /// and fetches nothing; one beyond its size fetches the blob first
    /// (`ensure_l1`), so the reservation holds for the bytes past the end.
    ///
    /// `Error::FileTooBig` if `bytes` exceeds `MAX_FILE_SIZE`.
    pub fn reserve(&self, id: BlobId, bytes: u64) -> Result<u64> {
        if bytes > MAX_FILE_SIZE {
            return Err(Error::FileTooBig);
        }
        let bs = self.meta.blob(id)?;
        // The chunk bits tell whether L1 has a file of the blob, not the
        // L1 store: an L1 delete that failed after an eviction leaves a
        // stale file that `retry_evict_deletes` removes later.
        if !bs.in_l1 && self.partial_cell(id)?.is_none() {
            if bytes <= bs.size {
                debug!("tier: reservation of {bytes} bytes for evicted blob {id} needs no space");
                return self.reservation_of(id);
            }
            self.ensure_l1(id)?;
        }
        self.with_synced_room(|| self.reserve_in_l1(id, bytes))
    }

    /// The part of `reserve` under `reserving`, for a blob with an L1 file.
    fn reserve_in_l1(&self, id: BlobId, bytes: u64) -> Result<u64> {
        let _serial = self.lock_reserving();
        let old = self.reservation_of(id)?;
        if bytes <= old {
            return Ok(old);
        }
        let alloc = self.allocated_l1(id);
        let new_out = bytes.saturating_sub(alloc);
        if new_out == 0 {
            // Already allocated: nothing to promise.
            return Ok(old);
        }
        let extra = new_out - old.saturating_sub(alloc);
        self.invalidate_outstanding();
        // Running fetches still copy their missing chunks into L1.
        let inflight = self.fetch_outstanding();
        if !self.fits(extra.saturating_add(inflight))? {
            // Do not evict for a reservation that cannot fit anyway.
            let best = self
                .effective_free(inflight)?
                .saturating_add(self.evictable_bytes()?);
            if !best
                .checked_sub(extra)
                .is_some_and(|f| f >= self.cfg.min_free)
            {
                info!("tier: reservation of {bytes} bytes for blob {id} exceeds L1");
                return Err(Error::NoSpace);
            }
            let need = extra.saturating_add(inflight);
            self.evict_clean(need)?;
            if !self.fits(need)? {
                info!("tier: reservation of {bytes} bytes for blob {id} does not fit in L1");
                return Err(Error::NoSpace);
            }
        }
        self.meta.set_reservation(id, bytes)?;
        self.invalidate_outstanding();
        debug!("tier: reserved {bytes} bytes for blob {id}");
        Ok(old)
    }

    /// Undoes a `reserve(id, reserved)` that returned `previous`, unless the
    /// reservation changed since. Best effort: errors are logged.
    pub fn restore_reservation(&self, id: BlobId, reserved: u64, previous: u64) {
        match self.meta.set_reservation_if(id, reserved, previous) {
            Ok(_) => self.invalidate_outstanding(),
            Err(e) => warn!("tier: rolling back the reservation of blob {id} failed: {e}"),
        }
    }

    /// The reservation of blob `id` (0 if none).
    fn reservation_of(&self, id: BlobId) -> Result<u64> {
        match self.meta.reservation(id) {
            Err(Error::NotFound) => Ok(0),
            r => r,
        }
    }

    /// Copies the reservation of `old` to `new` after copy on write. The
    /// old blob keeps it too (another inode may still use it); that
    /// overcount goes away once the old blob is fully allocated, when the
    /// lazy recompute drops its reservation. Best effort: errors are logged.
    fn copy_reservation(&self, old: BlobId, new: BlobId) {
        let r = match self.reservation_of(old) {
            Ok(r) => r,
            Err(e) => {
                warn!("tier: reading the reservation of blob {old} failed: {e}");
                return;
            }
        };
        if r == 0 {
            return;
        }
        match self.meta.set_reservation(new, r) {
            Ok(()) => self.invalidate_outstanding(),
            Err(e) => warn!("tier: copying the reservation to blob {new} failed: {e}"),
        }
    }

    /// A truncation of file `ino` to `len` that changes nothing: if its
    /// blob has that length already, cuts the blob's reservation down to
    /// `len` like a truncation and returns true, without opening the file,
    /// bringing it into L1 or recording a write. False if the length
    /// differs, or if another length change of the blob runs or waits: the
    /// caller then truncates through a writable handle.
    pub fn keep_len(&self, ino: Ino, len: u64) -> Result<bool> {
        let id = self.meta.blob_of(ino)?;
        self.keep_blob_len(id, len)
    }

    /// `keep_len` for blob `id` (see `has_len`).
    ///
    /// The reservation of a blob that another inode shares stays as it
    /// is, like with copy on write: a real truncation would copy the blob
    /// first and cut the reservation of the copy, and the shared blob
    /// keeps its own for the other inodes.
    fn keep_blob_len(&self, id: BlobId, len: u64) -> Result<bool> {
        if !self.has_len(id, len)? {
            return Ok(false);
        }
        if self.meta.blob(id)?.refs <= 1 {
            self.clamp_reservation(id, len);
        }
        Ok(true)
    }

    /// Cuts the reservation of `id` down to `max` bytes (0 drops it), with
    /// compare and set so a concurrent `reserve` is never undone. Best
    /// effort: errors are logged.
    fn clamp_reservation(&self, id: BlobId, max: u64) {
        for _ in 0..4 {
            let cur = match self.reservation_of(id) {
                Ok(n) => n,
                Err(e) => {
                    warn!("tier: reading the reservation of blob {id} failed: {e}");
                    return;
                }
            };
            if cur <= max {
                return;
            }
            match self.meta.set_reservation_if(id, cur, max) {
                Ok(true) => {
                    self.invalidate_outstanding();
                    debug!("tier: reservation of blob {id} cut from {cur} to {max} bytes");
                    return;
                }
                Ok(false) => continue,
                Err(e) => {
                    warn!("tier: cutting the reservation of blob {id} failed: {e}");
                    return;
                }
            }
        }
    }

    /// Sum over all reservations of the bytes not yet allocated in L1.
    /// Cached for up to `RESERVATION_TTL`. Reservations that are fully
    /// allocated, or whose blob is not in L1, are dropped from the metadata
    /// on the way (compare and set, so a reservation enlarged meanwhile
    /// stays). On a metadata error the last known total is returned.
    pub fn outstanding_reservations(&self) -> u64 {
        let gen = {
            let o = lock(&self.outstanding);
            if o.at.is_some_and(|t| t.elapsed() < RESERVATION_TTL) {
                return o.total;
            }
            o.gen
        };
        let list = match self.meta.reservations() {
            Ok(l) => l,
            Err(e) => {
                warn!("tier: reading reservations failed: {e}");
                return lock(&self.outstanding).total;
            }
        };
        let mut total = 0u64;
        for (id, reserved) in list {
            let out = match self.l1.allocated(id) {
                Ok(alloc) => reserved
                    .saturating_sub(alloc)
                    .saturating_sub(self.punched_below(id, reserved)),
                // Not in L1 (evicted): nothing there to promise space to.
                Err(Error::NotFound) => 0,
                Err(e) => {
                    warn!("tier: allocation of L1 blob {id} unknown: {e}");
                    reserved
                }
            };
            if out == 0 {
                match self.meta.set_reservation_if(id, reserved, 0) {
                    Ok(true) => debug!("tier: reservation of blob {id} dropped"),
                    Ok(false) => {}
                    Err(e) => warn!("tier: dropping reservation of blob {id} failed: {e}"),
                }
                continue;
            }
            total = total.saturating_add(out);
        }
        let mut o = lock(&self.outstanding);
        if o.gen == gen {
            o.total = total;
            o.at = Some(Instant::now());
        }
        total
    }

    /// Bytes of the chunks of `id` below `end` that the second eviction
    /// stage punched out of L1. They were allocated once, so a reservation
    /// does not promise them again: a write into them brings them back and
    /// waits for that space like any other write. 0 if unknown.
    fn punched_below(&self, id: BlobId, end: u64) -> u64 {
        let Ok(map) = self.meta.chunks(id) else {
            return 0;
        };
        (0..map.count())
            .filter(|&i| !map.l1.get(i) && !map.dirty.get(i))
            .map(|i| {
                let (a, b) = map.chunk_range(i);
                b.min(end).saturating_sub(a)
            })
            .sum()
    }

    /// Bytes eviction could free now: eviction candidates without an open
    /// writer, plus the chunks the second stage may punch out of other
    /// blobs (at most `GAUGE_DIRTY_LIMIT` candidates of each are looked
    /// at). Read handles do not keep a blob in L1.
    fn evictable_bytes(&self) -> Result<u64> {
        if self.l2.is_none() {
            return Ok(0);
        }
        let whole: Vec<BlobState> = self
            .meta
            .eviction_candidates(None, GAUGE_DIRTY_LIMIT)?
            .into_iter()
            .filter(|c| self.open_count(c.id).writers == 0)
            .collect();
        let ids: HashSet<BlobId> = whole.iter().map(|c| c.id).collect();
        let chunks: u64 = self
            .meta
            .punch_candidates(GAUGE_DIRTY_LIMIT)?
            .iter()
            .filter(|(c, _)| !ids.contains(&c.id))
            .map(|(_, n)| *n)
            .sum();
        Ok(whole.iter().map(|c| c.size).sum::<u64>() + chunks)
    }

    /// The space of each layer, hottest first, for `statfs`
    /// (`tierfs_core::fs_space`). With L2, L1 is a cache and L2 the storage;
    /// without, L1 is the storage. L1 counts as pending the outstanding
    /// reservations and the bytes that fetches and copies on write still
    /// bring in, as `reserve` and `make_room` do. L2 counts as pending the
    /// dirty bytes that still wait for upload.
    ///
    /// Never touches L2 and runs no eviction-candidate query: the evictable
    /// bytes, the dirty bytes and the space of L2 come from the cache that
    /// the background threads refresh every `SPACE_REFRESH`
    /// ([`Tier::refresh_spaces`], [`Tier::refresh_l2_space`]). So a hanging
    /// L2 cannot block `statfs`. The evictable and dirty bytes are only
    /// recounted after a call of this function, so they can be up to two
    /// refresh intervals old; `statfs` is advisory, and `reserve` and
    /// `make_room` count for themselves. Until L2 has answered once, L1 is reported
    /// alone, as storage.
    pub fn layer_spaces(&self) -> Result<Vec<LayerSpace>> {
        let s1 = self.l1.space()?;
        let pending = self
            .outstanding_reservations()
            .saturating_add(self.fetch_outstanding());
        let mut l1 = LayerSpace {
            role: LayerRole::Storage,
            total: s1.total,
            free: s1.free,
            evictable: 0,
            min_free: self.cfg.min_free,
            pending,
        };
        if self.l2.is_none() {
            return Ok(vec![l1]);
        }
        self.space_wanted.store(true, Ordering::Relaxed);
        let c = lock(&self.space_cache);
        let Some(s2) = c.l2 else {
            return Ok(vec![l1]);
        };
        l1.role = LayerRole::Cache;
        l1.evictable = c.evictable;
        Ok(vec![
            l1,
            LayerSpace {
                role: LayerRole::Storage,
                total: s2.total,
                free: s2.free,
                evictable: 0,
                min_free: 0,
                pending: c.dirty,
            },
        ])
    }

    /// Recounts the evictable L1 bytes and the dirty bytes for
    /// `layer_spaces`. Local only (metadata queries), never touches L2.
    pub fn refresh_spaces(&self) {
        if self.l2.is_none() {
            return;
        }
        match self.evictable_bytes() {
            Ok(v) => lock(&self.space_cache).evictable = v,
            Err(e) => warn!("tier: counting evictable bytes failed: {e}"),
        }
        // Every dirty blob that waits for upload, however recent.
        let all = SystemTime::now() + Duration::from_secs(100 * 365 * 24 * 3600);
        match self.meta.upload_candidates(all, GAUGE_DIRTY_LIMIT) {
            Ok(v) => lock(&self.space_cache).dirty = v.iter().map(|b| b.size).sum(),
            Err(e) => warn!("tier: counting dirty bytes failed: {e}"),
        }
    }

    /// Asks L2 for its space and stores it for `layer_spaces`. On an error
    /// the last known space stays. Logs only when L2 starts or stops
    /// failing. Sets `tierfs_l2_up`, then writes the due lines of the log
    /// of L2 failures (`l2watch`). Can block as long as L2 does, so only
    /// the thread `tier-l2-space` and `start` call it.
    pub fn refresh_l2_space(&self) {
        let Some(l2) = &self.l2 else {
            return;
        };
        let r = l2.space();
        if let Some(h) = &self.l2_health {
            h.statfs(&r);
            h.tick();
        }
        let mut c = lock(&self.space_cache);
        match r {
            Ok(s) => {
                c.l2 = Some(s);
                if c.l2_failing {
                    c.l2_failing = false;
                    info!("tier: space of L2 known again");
                }
            }
            Err(e) => {
                if !c.l2_failing {
                    c.l2_failing = true;
                    warn!("tier: space of L2 unknown, statfs uses the last known: {e}");
                }
            }
        }
    }

    /// Makes the next `outstanding_reservations` recompute.
    fn invalidate_outstanding(&self) {
        let mut o = lock(&self.outstanding);
        o.at = None;
        o.gen += 1;
    }

    /// Bytes of blob `id` allocated in L1; 0 if L1 does not have it.
    fn allocated_l1(&self, id: BlobId) -> u64 {
        match self.l1.allocated(id) {
            Ok(n) => n,
            Err(Error::NotFound) => 0,
            Err(e) => {
                warn!("tier: allocation of L1 blob {id} unknown: {e}");
                0
            }
        }
    }

    /// Number of open handles over all blobs.
    pub fn open_handles(&self) -> u64 {
        lock(&self.counts)
            .open
            .values()
            .map(|c| u64::from(c.handles))
            .sum()
    }

    /// Sets the gauges of the metrics (if any): L1 used bytes (by
    /// metadata), L1 free bytes (raw, without subtracting reservations), L1
    /// available bytes (what `statfs` bounds `f_bavail` with), the
    /// number of L1 blobs (lists the L1 store), dirty blobs and bytes waiting
    /// for upload (at most `GAUGE_DIRTY_LIMIT` blobs counted), and open
    /// handles. Call it periodically; it costs a directory walk of L1.
    pub fn update_gauges(&self) {
        let Some(m) = &self.metrics else {
            return;
        };
        match self.meta.l1_bytes() {
            Ok(v) => m.set_l1_used_bytes(v),
            Err(e) => warn!("tier: gauge l1_used_bytes: {e}"),
        }
        match self.l1.space() {
            Ok(s) => m.set_l1_free_bytes(s.free),
            Err(e) => warn!("tier: gauge l1_free_bytes: {e}"),
        }
        match self.layer_spaces() {
            Ok(v) => m.set_l1_available_bytes(v[0].headroom()),
            Err(e) => warn!("tier: gauge l1_available_bytes: {e}"),
        }
        match self.l1.list() {
            Ok(v) => m.set_l1_blobs(v.len() as u64),
            Err(e) => warn!("tier: gauge l1_blobs: {e}"),
        }
        // Every dirty blob that waits for upload, however recent.
        let all = SystemTime::now() + Duration::from_secs(100 * 365 * 24 * 3600);
        match self.meta.upload_candidates(all, GAUGE_DIRTY_LIMIT) {
            Ok(v) => {
                m.set_dirty_blobs(v.len() as u64);
                m.set_dirty_bytes(v.iter().map(|b| b.size).sum());
            }
            Err(e) => warn!("tier: gauges dirty_*: {e}"),
        }
        match self.dirty_chunks_by_rule(m) {
            Ok(v) => m.set_chunks_dirty(&v),
            Err(e) => warn!("tier: gauge chunks_dirty: {e}"),
        }
        m.set_open_handles(self.open_handles());
        m.set_unsynced_bytes(self.unsynced_total.load(Ordering::SeqCst));
        let (reused, ahead) = if self.cache_on() {
            self.cache_budgets().unwrap_or_default()
        } else {
            (0, 0)
        };
        m.set_read_cache(self.cache_bytes(), reused + ahead);
        m.update_resident_gauges();
    }

    // -- internals: handles ------------------------------------------------

    fn attach(&self, state: SharedState, ino: Option<Ino>, write: bool) -> Result<Handle> {
        let Some(tier) = self.this.upgrade() else {
            if let Some(ino) = ino {
                self.release_file(ino);
            }
            return Err(Error::Other("tier engine dropped".into()));
        };
        let id = {
            let mut st = lock(&state.st);
            if st.handles == 0 {
                // A fresh state, or one whose last handle is being dropped
                // right now: its file may be stale (evicted, or the inode
                // was repointed), so start over from metadata.
                st.reset_file();
                if let Some(ino) = ino {
                    match self.meta.blob_of(ino) {
                        Ok(id) => st.id = id,
                        Err(e) => {
                            drop(st);
                            self.release_file(ino);
                            return Err(e);
                        }
                    }
                }
            }
            st.handles += 1;
            self.register(st.id, 1, 0);
            st.id
        };
        // From here on, dropping the handle undoes the registration. The
        // registration comes before any layer check: a reader takes its
        // eviction watch after registering, so it notices an eviction of
        // its L1 copy.
        //
        // A writer attaches like a reader (lazy open): it counts as a
        // handle, not yet as a writer, and the state gets the file a read
        // would use, L1 if it has the blob, else L2. It registers as a
        // writer, and the blob comes into L1, only on the first operation
        // that needs write access (`Handle::ready_to_write`). So an open
        // for writing that writes nothing (touch, fsync, a truncation to
        // the current size) fetches nothing, and keeps the blob from
        // neither eviction nor upload.
        let mut handle = Handle {
            tier,
            state,
            ino,
            write,
            writer: AtomicBool::new(false),
            last_access: Mutex::new(Instant::now()),
            seq: Mutex::new(SeqTrack::default()),
            trace_id: 0,
        };
        drop(handle.ready(false)?);
        // After `ready`: a failed open records neither an open nor a close.
        if let Some(t) = self.trace.get() {
            handle.trace_id = t.open(id, ino, write);
        }
        if let Err(e) = self.meta.record_access(id, SystemTime::now()) {
            warn!("tier: record_access of {id} failed: {e}");
        }
        Ok(handle)
    }

    /// Points a state at blob `new`. Moves the open counts and returns the
    /// old blob if it is waiting for deletion and has no handle left.
    fn repoint(&self, st: &mut FileState, ino: Ino, new: BlobId) -> Option<BlobId> {
        if st.id == new {
            return None;
        }
        let old = st.id;
        st.id = new;
        st.reset_file();
        if st.handles == 0 {
            return None;
        }
        info!("tier: inode {ino} repointed from blob {old} to {new}");
        self.register(new, st.handles, st.writers);
        self.unregister(old, st.handles, st.writers).then_some(old)
    }

    /// Opens a blob in L1. A blob of size 0 that metadata places in L1 but L1
    /// does not have yet (a file just made by `MetaStore::create`) is created
    /// empty on the fly, under the blob's claim. `NotFound` if the blob left
    /// L1 meanwhile (an eviction).
    fn open_l1(&self, id: BlobId, writable: bool, meta_size: u64) -> Result<Arc<dyn BlobFile>> {
        match self.l1.open(id, writable) {
            Err(Error::NotFound) if meta_size == 0 => {
                let _claim = self.claim_wait(id);
                // An eviction may have deleted the empty blob after the
                // caller's layer check: do not create it again then.
                if !self.meta.blob(id)?.in_l1 {
                    return Err(Error::NotFound);
                }
                self.create_empty_l1(id)?;
                Ok(Arc::from(self.l1.open(id, writable)?))
            }
            r => r.map(Arc::from),
        }
    }

    /// Creates an empty committed L1 blob unless L1 has one. The caller holds
    /// the blob's claim.
    fn create_empty_l1(&self, id: BlobId) -> Result<()> {
        if self.l1.exists(id)? {
            return Ok(());
        }
        debug!("tier: creating empty L1 blob {id}");
        let r = self.l1.create(id).and_then(|f| {
            f.sync()?;
            drop(f);
            self.l1.commit(id)
        });
        if let Err(e) = r {
            if let Err(e2) = self.l1.abort(id) {
                warn!("tier: abort of L1 temp blob {id} failed: {e2}");
            }
            return Err(e);
        }
        if let Some(m) = &self.metrics {
            m.l1_resident(id, 0, || self.rule_of(m, id));
        }
        Ok(())
    }

    /// If a state reading from L2 can now read from L1, switches it. Reads
    /// metadata only after some fetch completed since the last check.
    ///
    /// Returns false if the caller must wait for the blob's claim
    /// (`wait_claim_change`, without the state lock) and try again: the blob
    /// was fetched back since the state last looked, and now no chunk is in
    /// L1 under a claim that is not a fetch, so an eviction may be in its
    /// window and undo the flip for a write to the L1 copy. A blob that has
    /// some chunks in L1 is switched to without that wait. If the
    /// claim ends between the layer check and the claim check, either the
    /// eviction completed (then no write slipped in and L2 is current) or
    /// its undo bumped `fetch_gen`, which the next call sees.
    ///
    /// The generation counts as seen only once the state is settled: on L1,
    /// or on L2 with the current L2 object. A failed L1 open leaves it
    /// stale, so the next read checks again. A failed reopen of the L2
    /// object drops the state's file and returns the error: the read fails
    /// instead of serving the old object, and the next access reopens the
    /// blob from its current layer.
    fn maybe_switch_to_l1(&self, st: &mut FileState) -> Result<bool> {
        let gen = self.fetch_gen.load(Ordering::SeqCst);
        if st.l2_seen_gen == gen {
            return Ok(true);
        }
        let watch = self.evict_watch(st.id);
        let bs = match self.meta.blob(st.id) {
            Ok(bs) => bs,
            Err(e) => {
                warn!("tier: blob state of {}: {e}", st.id);
                return Ok(true);
            }
        };
        // A blob with chunks in L1 is not in an eviction's window (the flip
        // takes every chunk out of L1 in its cell), so the state may move to
        // it without waiting for the claim, which a chunk upload, a fill or
        // a punch of the blob often holds for long.
        if !bs.in_l1 && self.switch_to_partial_l1(st, watch.clone())? {
            st.l2_seen_gen = gen;
            return Ok(true);
        }
        if !bs.in_l1 && self.non_fetch_claim_held(st.id) {
            return Ok(false);
        }
        if !bs.in_l1 && st.l2_last_write != Some(bs.last_write) {
            // Written in L1 since this state opened its L2 file (the blob
            // was fetched back, which bumped `fetch_gen`), uploaded and
            // evicted again: the upload replaced the L2 object, and the
            // open file may still be the old one. Open the current one.
            match self.open_l2_for_handle(st.id) {
                Ok(f) => {
                    debug!("tier: handle of {} reopened its L2 copy", st.id);
                    st.file = Some(f);
                    st.l2_last_write = Some(bs.last_write);
                }
                Err(e) => {
                    warn!("tier: cannot reopen L2 copy of {}: {e}", st.id);
                    st.file = None;
                    st.l2_last_write = None;
                    return Err(e);
                }
            }
        }
        if !bs.in_l1 {
            st.l2_seen_gen = gen;
            return Ok(true);
        }
        match self
            .open_l1(st.id, false, bs.size)
            .and_then(|f| self.wrap_l1(st.id, f))
        {
            Ok(f) => {
                debug!("tier: handle of {} switched to L1", st.id);
                st.set_l1_file(f, false, watch);
                st.l2_seen_gen = gen;
            }
            // Evicted again since the layer check: the next read checks
            // again (the generation stays stale).
            Err(Error::NotFound) => debug!("tier: L1 copy of {} gone again", st.id),
            Err(e) => warn!("tier: cannot open L1 copy of {}: {e}", st.id),
        }
        Ok(true)
    }

    /// Moves a state that reads L2 to the blob's L1 file if the blob came
    /// back into L1 and then lost some chunks to the second eviction stage
    /// (`in_l1` is false again): the L1 file may have dirty chunks that L2
    /// lacks, so the state reads through a `MixedFile` like a fresh open
    /// does. True if it switched.
    fn switch_to_partial_l1(&self, st: &mut FileState, watch: EvictWatch) -> Result<bool> {
        let cell = match self.partial_cell(st.id) {
            Ok(Some(c)) => c,
            Ok(None) => return Ok(false),
            Err(e) => {
                warn!("tier: chunk state of {}: {e}", st.id);
                return Ok(false);
            }
        };
        match self.l1.open(st.id, false) {
            Ok(f) => {
                let wrapped = self.wrap_l1(st.id, Arc::from(f))?;
                debug_assert!(Arc::ptr_eq(&wrapped.1, &cell));
                debug!("tier: handle of {} switched to its partial L1 copy", st.id);
                st.set_l1_file(wrapped, false, watch);
                Ok(true)
            }
            // Evicted whole meanwhile: stay on L2.
            Err(Error::NotFound) => Ok(false),
            Err(e) => {
                warn!("tier: cannot open L1 copy of {}: {e}", st.id);
                Ok(false)
            }
        }
    }

    /// Copy on write of the blob `old` of `ino`, seen by `handle` at
    /// generation `gen` with metadata `last_write`. Copies without the state
    /// lock, then relocks and swaps only if nothing changed meanwhile;
    /// otherwise it discards the copy and the caller retries. Orphans are
    /// added to `orphaned`.
    #[allow(clippy::too_many_arguments)]
    fn copy_on_write(
        &self,
        handle: &Handle,
        ino: Ino,
        old: BlobId,
        gen: u64,
        last_write: SystemTime,
        src: Arc<dyn BlobFile>,
        orphaned: &mut Vec<BlobId>,
    ) -> Result<()> {
        // The copy lands in L1: it must fit like a fetch. Checked under
        // `reserving`; the copy itself runs without it, so its size counts
        // as in flight (`cow_inflight`) until it is committed or discarded.
        let inflight = self.with_synced_room(|| {
            let _serial = self.lock_reserving();
            let size = src.len()?;
            self.make_room(size).inspect_err(|e| {
                if matches!(e, Error::NoSpace) {
                    info!("tier: copy on write of blob {old} ({size} bytes) does not fit into L1");
                }
            })?;
            Ok(CowInflight::new(self, size))
        })?;
        let new = loop {
            let id = random_blob_id()?;
            if !self.l1.exists(id)? {
                break id;
            }
        };
        let len = copy_into(&*src, &*self.l1, new, &no_check);
        // Committed (the free space shows it now) or aborted.
        drop(inflight);
        let len = len?;
        let discard = |e: Option<Error>| {
            if let Err(e2) = self.l1.delete(new) {
                warn!("tier: cleanup of L1 blob {new} failed: {e2}");
            }
            e.map_or(Ok(()), Err)
        };
        let mut st = lock(&handle.state.st);
        let unchanged = st.id == old
            && st.gen == gen
            && self
                .meta
                .blob(old)
                .is_ok_and(|b| b.last_write == last_write);
        if !unchanged {
            drop(st);
            debug!("tier: blob {old} changed during copy on write, retrying");
            return discard(None);
        }
        let file: Arc<dyn BlobFile> = match self.l1.open(new, true) {
            Ok(f) => Arc::from(f),
            Err(e) => {
                drop(st);
                return discard(Some(e));
            }
        };
        // Register `new` before metadata knows it, so an upload or eviction
        // that sees it after `replace_blob` finds it open.
        let (h, w) = (st.handles, st.writers);
        self.register(new, h, w);
        let watch = self.evict_watch(new);
        let released = match self.meta.replace_blob(ino, new, len) {
            Ok(r) => r,
            Err(e) => {
                let _ = self.unregister(new, h, w);
                drop(st);
                drop(file);
                return discard(Some(e));
            }
        };
        if self.unregister(old, h, w) {
            orphaned.push(old);
        }
        orphaned.extend(released.orphaned);
        orphaned.sort_unstable();
        orphaned.dedup();
        st.id = new;
        match self.wrap_l1(new, file) {
            Ok(f) => st.set_l1_file(f, true, watch),
            Err(e) => {
                // The next access opens the new blob again.
                warn!("tier: chunk state of new blob {new} unknown: {e}");
                st.drop_l1_file();
            }
        }
        st.gen += 1;
        if let Some(m) = &self.metrics {
            m.l1_resident(new, len, || self.rule_of(m, new));
        }
        self.copy_reservation(old, new);
        info!("tier: copy on write of inode {ino}: blob {old} -> {new}");
        Ok(())
    }

    fn register(&self, id: BlobId, handles: u32, writers: u32) {
        let mut c = lock(&self.counts);
        let e = c.open.entry(id).or_default();
        e.handles += handles;
        e.writers += writers;
    }

    /// Drops open-handle counts of `id`. Returns true if the blob has no
    /// handle left and is waiting for deletion: the caller then calls
    /// `delete_now` without holding a state lock.
    #[must_use]
    fn unregister(&self, id: BlobId, handles: u32, writers: u32) -> bool {
        let (delete, last_writer) = {
            let mut c = lock(&self.counts);
            let (gone, last_writer) = match c.open.get_mut(&id) {
                Some(e) => {
                    let had = e.writers;
                    e.handles = e.handles.saturating_sub(handles);
                    e.writers = e.writers.saturating_sub(writers);
                    (e.handles == 0, had > 0 && e.writers == 0)
                }
                None => (false, false),
            };
            if gone {
                c.open.remove(&id);
            }
            (gone && c.pending_delete.remove(&id), last_writer)
        };
        if last_writer {
            self.count_synced_on_close(id);
        }
        delete
    }

    /// The last writer of `id` went. If a sync point made the blob clean
    /// while a writer was registered and it is still clean, it counts as
    /// uploaded now (see `ChunkCell::uncounted`).
    fn count_synced_on_close(&self, id: BlobId) {
        let Some(m) = &self.metrics else {
            return;
        };
        let Some(cell) = lock(&self.chunks).get(&id).cloned() else {
            return;
        };
        if cell.uncounted.swap(false, Ordering::SeqCst) && !cell.lock().map.is_dirty() {
            m.blob_synced(id);
        }
    }

    fn release_file(&self, ino: Ino) {
        let mut files = lock(&self.files);
        if let Some((_, users)) = files.get_mut(&ino) {
            *users -= 1;
            if *users == 0 {
                files.remove(&ino);
            }
        }
    }

    fn open_count(&self, id: BlobId) -> OpenCount {
        let c = lock(&self.counts);
        c.open
            .get(&id)
            .map(|e| OpenCount {
                handles: e.handles,
                writers: e.writers,
                evicted: Arc::clone(&e.evicted),
            })
            .unwrap_or_default()
    }

    /// Deletes a blob from both layers. Cancels the claim holder (an upload
    /// or fetch gives up at its next chunk) and takes the claim itself.
    ///
    /// The metadata change that orphaned the blob (an unlink, a rename over
    /// a file, a whole-file copy over it) may still be in a commit that a
    /// power failure loses, and then a name would point at the deleted
    /// blob: the metadata is made durable first (`make_durable`, which
    /// costs nothing when no commit came since the last time, so a batch
    /// of deletes syncs once). If that fails, the blob stays in both
    /// layers, and the next eviction pass tries again (`retry_deletes`);
    /// after a shutdown before that, `tierfs fsck` reports it as unknown
    /// to the metadata.
    fn delete_now(&self, id: BlobId) {
        let _claim = self.claim_cancel(id);
        if let Err(e) = self.meta.make_durable() {
            error!("tier: blob {id} not deleted yet, making the metadata durable failed: {e}");
            lock(&self.delete_retry).insert(id);
            return;
        }
        lock(&self.delete_retry).remove(&id);
        if let Some(t) = self.trace.get() {
            t.delete(id);
        }
        // First: the cell may keep the L2 blob open for a sync point, and
        // some servers refuse to delete an open file.
        self.drop_cell(id);
        if let Err(e) = self.l1.delete(id) {
            warn!("tier: delete of blob {id} from L1 failed: {e}");
        }
        if let Some(l2) = &self.l2 {
            if let Err(e) = l2.delete(id) {
                warn!("tier: delete of blob {id} from L2 failed: {e}");
            }
        }
        lock(&self.evict_retry).remove(&id);
        self.cache_forget_blob(id);
        if let Some(m) = &self.metrics {
            m.forget(id);
        }
        debug!("tier: deleted blob {id}");
    }

    // -- internals: claims ---------------------------------------------------

    fn new_claim(&self, busy: &mut HashMap<BlobId, BusyEntry>, id: BlobId) -> Claim<'_> {
        let cancel = Arc::new(AtomicBool::new(false));
        busy.insert(
            id,
            BusyEntry {
                cancel: Arc::clone(&cancel),
                fetch: None,
                starting: false,
                synced: false,
                reads_ok: false,
            },
        );
        Claim {
            tier: self,
            id,
            cancel,
        }
    }

    /// Removes the claim of `id` if it is still the one with `cancel`.
    /// Bumps `sync_gen`, under the `busy` lock, if a sync point committed
    /// under it.
    fn release_claim(&self, id: BlobId, cancel: &Arc<AtomicBool>) {
        let mut busy = lock(&self.busy);
        let ours = busy
            .get(&id)
            .is_some_and(|e| Arc::ptr_eq(&e.cancel, cancel));
        if ours && busy.remove(&id).is_some_and(|e| e.synced) {
            self.sync_gen.fetch_add(1, Ordering::SeqCst);
        }
        drop(busy);
        self.busy_cv.notify_all();
    }

    /// Marks `claim` as one under which a sync point reached its commit
    /// (`BusyEntry::synced`). The sync point calls it before it takes the
    /// cell lock for the commit, so before it clears `pending`.
    fn mark_synced(&self, claim: &Claim<'_>) {
        if let Some(e) = lock(&self.busy).get_mut(&claim.id) {
            if Arc::ptr_eq(&e.cancel, &claim.cancel) {
                e.synced = true;
            }
        }
    }

    /// The blobs whose claim is held by a sync point that reached its
    /// commit (`BusyEntry::synced`).
    fn synced_claims(&self) -> Vec<BlobId> {
        lock(&self.busy)
            .iter()
            .filter(|(_, e)| e.synced)
            .map(|(&id, _)| id)
            .collect()
    }

    fn try_claim(&self, id: BlobId) -> Option<Claim<'_>> {
        let mut busy = lock(&self.busy);
        if busy.contains_key(&id) {
            return None;
        }
        Some(self.new_claim(&mut busy, id))
    }

    /// Readers need not wait for `claim` (see `BusyEntry::reads_ok`).
    fn allow_reads(&self, claim: &Claim<'_>) {
        let mut busy = lock(&self.busy);
        if let Some(e) = busy.get_mut(&claim.id) {
            if Arc::ptr_eq(&e.cancel, &claim.cancel) {
                e.reads_ok = true;
            }
        }
        drop(busy);
        self.busy_cv.notify_all();
    }

    /// The claim of `id` for a fill (`fill_l1`): waits for the holder
    /// unless it is a fetch, which brings the blob into L1 whole (`None`).
    /// A fetch that no thread runs yet may need the fetch worker that
    /// waits here, so a fill never waits for one. Gives up on shutdown.
    fn claim_for_fill(&self, id: BlobId) -> Result<Option<Claim<'_>>> {
        let mut busy = lock(&self.busy);
        loop {
            if self.stopping() {
                return Err(Error::Other("interrupted by shutdown".into()));
            }
            match busy.get(&id) {
                None => return Ok(Some(self.new_claim(&mut busy, id))),
                Some(e) if e.fetch.is_some() => return Ok(None),
                Some(_) => {
                    busy = self
                        .busy_cv
                        .wait_timeout(busy, FETCH_WAIT)
                        .unwrap_or_else(|e| e.into_inner())
                        .0;
                }
            }
        }
    }

    fn claim_wait(&self, id: BlobId) -> Claim<'_> {
        let mut busy = lock(&self.busy);
        while busy.contains_key(&id) {
            busy = self.busy_cv.wait(busy).unwrap_or_else(|e| e.into_inner());
        }
        self.new_claim(&mut busy, id)
    }

    /// Waits until the claim of one of `ids` is released or turns into a
    /// fetch, until `until`, or until shutdown (`with_synced_room`).
    fn wait_claims_change(&self, ids: &[BlobId], until: Instant) {
        #[cfg(test)]
        self.room_waits.fetch_add(1, Ordering::SeqCst);
        let mut busy = lock(&self.busy);
        loop {
            let held = ids.iter().all(|id| {
                busy.get(id)
                    .is_some_and(|e| e.fetch.is_none() && !e.starting)
            });
            let now = Instant::now();
            if !held || self.stopping() || now >= until {
                return;
            }
            busy = self
                .busy_cv
                .wait_timeout(busy, until - now)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    /// Like `claim_wait`, but asks every holder met on the way to give up.
    /// A fetch that no thread runs is discarded right here, since nobody
    /// else would notice the cancel flag.
    fn claim_cancel(&self, id: BlobId) -> Claim<'_> {
        let mut busy = lock(&self.busy);
        while let Some(holder) = busy.get(&id) {
            holder.cancel.store(true, Ordering::SeqCst);
            if let Some(f) = holder.fetch.clone() {
                if f.take_run() {
                    drop(busy);
                    let _ = self.end_fetch(&f, Err(Error::NotFound), None);
                    busy = lock(&self.busy);
                    continue;
                }
            }
            busy = self.busy_cv.wait(busy).unwrap_or_else(|e| e.into_inner());
        }
        self.new_claim(&mut busy, id)
    }

    // -- internals: fetches ----------------------------------------------------

    /// The fetch of `id` in progress, or a new one (with the blob's claim
    /// and its temporary blob in L1). Without `wait`, returns `Busy` if
    /// another job holds the claim; with `wait`, waits for such a job to end
    /// (or to turn out to be a fetch). Both wait for a fetch being set up.
    fn fetch_or_start(&self, id: BlobId, wait: bool) -> Result<Started> {
        let claim = {
            let mut busy = lock(&self.busy);
            loop {
                match busy.get(&id) {
                    Some(e) => match &e.fetch {
                        Some(f) => return Ok(Started::Fetch(Arc::clone(f))),
                        None if wait || e.starting => {
                            busy = self.busy_cv.wait(busy).unwrap_or_else(|e| e.into_inner());
                        }
                        None => return Ok(Started::Busy),
                    },
                    None => {
                        let claim = self.new_claim(&mut busy, id);
                        if let Some(e) = busy.get_mut(&id) {
                            e.starting = true;
                        }
                        break claim;
                    }
                }
            }
        };
        self.start_fetch(claim)
    }

    /// The fetch of `id` in progress, if any.
    fn current_fetch(&self, id: BlobId) -> Option<Arc<Fetch>> {
        lock(&self.busy).get(&id).and_then(|e| e.fetch.clone())
    }

    /// Locks `reserving`. Tests can see who waits for it.
    fn lock_reserving(&self) -> MutexGuard<'_, ()> {
        #[cfg(test)]
        self.reserving_waiters.fetch_add(1, Ordering::SeqCst);
        let g = lock(&self.reserving);
        #[cfg(test)]
        self.reserving_waiters.fetch_sub(1, Ordering::SeqCst);
        g
    }

    /// The time the episode map works with. Tests move it forward with
    /// `clock_skew` instead of sleeping.
    fn episode_now(&self) -> Instant {
        #[cfg(test)]
        {
            Instant::now() + Duration::from_nanos(self.clock_skew.load(Ordering::SeqCst))
        }
        #[cfg(not(test))]
        {
            Instant::now()
        }
    }

    /// True if a job other than a fetch holds the claim of `id`. Readers
    /// that find the blob out of L1 wait while this holds, since the job
    /// may be an eviction that is about to undo its flip. The other jobs
    /// that claim a blob out of L1 (a delete, the retry of a failed L1
    /// delete) end quickly, so waiting for them costs little.
    ///
    /// The wait has no time limit: while `undo_layers` retries a failing
    /// metadata store, the eviction keeps its claim and these readers wait
    /// with it (until the undo succeeds, or shutdown hands it to `repair`).
    /// If that eviction runs inside `make_room` or `reserve`, `reserving`
    /// is held too, so all admissions, reservations and write-side fetches
    /// wait as well.
    fn non_fetch_claim_held(&self, id: BlobId) -> bool {
        lock(&self.busy)
            .get(&id)
            .is_some_and(|e| e.fetch.is_none() && !e.starting && !e.reads_ok)
    }

    /// Waits until the claim of `id` is released or turns into a fetch.
    fn wait_claim_change(&self, id: BlobId) {
        self.wait_claim(id, false)
    }

    /// A reader's `wait_claim_change`: it also ends when the claim lets
    /// readers through (`BusyEntry::reads_ok`).
    fn wait_claim_for_read(&self, id: BlobId) {
        self.wait_claim(id, true)
    }

    fn wait_claim(&self, id: BlobId, read: bool) {
        let mut busy = lock(&self.busy);
        while busy
            .get(&id)
            .is_some_and(|e| e.fetch.is_none() && !(read && e.reads_ok))
            && !self.stopping()
        {
            busy = self
                .busy_cv
                .wait_timeout(busy, FETCH_WAIT)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    /// The fetch for a writer (`ensure_l1`): joins the fetch in progress,
    /// or starts one after `make_room`. The space check and the start run
    /// under `reserving`, so two fetches (or a fetch and a reservation)
    /// cannot both count on the same free bytes. While another job holds
    /// the blob's claim (an eviction may still undo its flip), it waits
    /// outside `reserving` and checks again.
    fn start_for_write(&self, id: BlobId) -> Result<Started> {
        loop {
            'held: {
                let _serial = self.lock_reserving();
                let held = lock(&self.busy).get(&id).map(|e| e.fetch.clone());
                match held {
                    Some(Some(f)) => return Ok(Started::Fetch(f)),
                    Some(None) => break 'held,
                    None => {}
                }
                let bs = self.meta.blob(id)?;
                if bs.in_l1 {
                    return Ok(Started::InL1);
                }
                self.make_room(bs.size).inspect_err(|e| {
                    if matches!(e, Error::NoSpace) {
                        info!("tier: blob {id} ({} bytes) does not fit into L1", bs.size);
                    }
                })?;
                match self.fetch_or_start(id, false)? {
                    Started::Busy => {}
                    s => return Ok(s),
                }
            }
            self.wait_claim_change(id);
            if self.stopping() {
                return Err(Error::Other("interrupted by shutdown".into()));
            }
        }
    }

    /// Bytes that copies in progress still bring into L1, which the free
    /// space does not show yet: the missing chunks of every fetch, and the
    /// whole size of every copy on write (`cow_inflight`; this counts the
    /// part a copy has written twice, which errs on the safe side).
    fn fetch_outstanding(&self) -> u64 {
        self.fetch_missing()
            .saturating_add(self.cow_inflight.load(Ordering::SeqCst))
    }

    /// The missing chunks of the fetches in progress, in bytes.
    fn fetch_missing(&self) -> u64 {
        let fetches: Vec<Arc<Fetch>> = lock(&self.busy)
            .values()
            .filter_map(|e| e.fetch.clone())
            .collect();
        fetches
            .iter()
            .map(|f| {
                let st = lock(&f.st);
                if matches!(st.phase, FetchPhase::Done(_)) {
                    0
                } else {
                    st.missing.saturating_mul(FETCH_CHUNK).min(f.size)
                }
            })
            .sum()
    }

    /// Makes sure a new fetch of `size` bytes fits: the effective free
    /// space minus what running fetches still copy minus `size` must stay
    /// at or above `min_free`. Runs an eviction pass if that helps.
    /// `Error::NoSpace` if the blob does not fit even then. The caller
    /// holds `reserving`.
    fn make_room(&self, size: u64) -> Result<()> {
        let inflight = self.fetch_outstanding();
        let extra = size.saturating_add(inflight);
        if self.fits(extra)? {
            return Ok(());
        }
        let best = self
            .effective_free(inflight)?
            .saturating_add(self.evictable_bytes()?);
        if !best
            .checked_sub(size)
            .is_some_and(|f| f >= self.cfg.min_free)
        {
            return Err(Error::NoSpace);
        }
        self.evict_clean(extra)?;
        if self.fits(extra)? {
            Ok(())
        } else {
            Err(Error::NoSpace)
        }
    }

    /// The eviction pass of `make_room` and `reserve`, under `reserving`:
    /// evicts and punches only what is clean already, and runs no sync
    /// point (a sync of L2 under `reserving` would hold up every
    /// admission, reservation and write-side fetch). If uploaded chunks
    /// wait for a sync point, it wakes the evictor, which runs them in its
    /// own pass.
    fn evict_clean(&self, extra: u64) -> Result<usize> {
        let r = self.evict_inner(self.cfg.min_free, self.cfg.target_free, extra, false);
        if self.has_sync_work() {
            self.kick();
        }
        r
    }

    /// Runs `f`, a space check under `reserving` and what it guards. If it
    /// fails with `Error::NoSpace` while uploaded chunks wait for a sync
    /// point, runs those sync points here and runs `f` once more: its
    /// eviction pass can then evict and punch the chunks that became
    /// clean. So a write that needs a fetch, a fill or a copy on write does
    /// not fail for space that only a sync point frees.
    ///
    /// The caller holds no state lock and no claim, at most a truncation's
    /// resize hold, and no claim holder waits for a resize hold (DESIGN.md,
    /// "Locks and waits"). Each round first runs the sync point of every
    /// blob whose claim is free now (`sync_for_room`), so a busy blob does
    /// not hold up one that frees room at once. If that made a chunk clean,
    /// it runs `f` again. If not, it waits for the claim of a blob that
    /// another job holds (its upload or sync point may make chunks clean a
    /// moment later), for at most `FETCH_WAIT` per wait, then runs `f` and
    /// a new round. A blob whose sync point made nothing clean is not
    /// synced again in the same call until a write or an upload changes
    /// it. It fails with `NoSpace` after a round that made nothing clean
    /// with no claim to wait for, or at `write_wait_timeout`: a busy claim
    /// can stall the caller for that long, in steps of `FETCH_WAIT`, but
    /// it never syncs in a loop without waiting. A shutdown ends the wait
    /// at once with an "interrupted by shutdown" error.
    ///
    /// Another job's sync point clears the blob's sync work at its commit
    /// but releases its claim later, and `f` cannot punch or evict the
    /// chunks it made clean until then. So a claim under which a sync
    /// point committed (`BusyEntry::synced`) counts as sync work to wait
    /// for, and a sync point that committed and released its claim while
    /// `f` or the round ran (`sync_gen` moved) runs `f` again at once.
    fn with_synced_room<T>(&self, f: impl Fn() -> Result<T>) -> Result<T> {
        let mut deadline = None;
        let mut tried = HashMap::new();
        loop {
            let seen = self.sync_gen.load(Ordering::SeqCst);
            match f() {
                Err(Error::NoSpace) => {
                    // In this order: a sync point marks its claim before
                    // it clears its sync work, and bumps `sync_gen` when
                    // it releases the claim.
                    let work = self.has_sync_work() || !self.synced_claims().is_empty();
                    let released = self.sync_gen.load(Ordering::SeqCst) != seen;
                    if !work && !released {
                        return Err(Error::NoSpace);
                    }
                    let deadline = *deadline
                        .get_or_insert_with(|| Instant::now() + self.cfg.write_wait_timeout);
                    if self.stopping() {
                        return Err(Error::Other("interrupted by shutdown".into()));
                    }
                    let now = Instant::now();
                    if now >= deadline {
                        return Err(Error::NoSpace);
                    }
                    if released {
                        debug!("tier: L1 lacks room, a sync point ended meanwhile, trying again");
                        continue;
                    }
                    debug!("tier: L1 lacks room, running the pending sync points first");
                    let (chunks, busy) = self.sync_for_room(&mut tried);
                    if chunks > 0 {
                        continue;
                    }
                    if busy.is_empty() {
                        // A sync point may have committed and released its
                        // claim since the check of `sync_gen` above, so
                        // `sync_for_room` found nothing of it. The sync
                        // points of `sync_for_room` itself also count;
                        // `tried` keeps them from running again.
                        if self.sync_gen.load(Ordering::SeqCst) != seen {
                            continue;
                        }
                        return Err(Error::NoSpace);
                    }
                    self.wait_claims_change(&busy, deadline.min(Instant::now() + FETCH_WAIT));
                }
                r => return r,
            }
        }
    }

    /// True if a blob of `size` bytes is larger than `max_fetch_fraction`
    /// of the L1 filesystem.
    fn too_large_to_fetch(&self, size: u64) -> Result<bool> {
        let total = self.l1.space()?.total;
        Ok(size as f64 > self.cfg.max_fetch_fraction * total as f64)
    }

    /// Size, pinning and rule label of `id`, for the episode map.
    ///
    /// A blob that only `upload_early` inodes pin (`punch_allowed`) counts
    /// as not pinned: the pin thread leaves its punched chunks out of L1,
    /// so a read of one of them follows the episode rule like a read of a
    /// tiered blob, instead of bringing back every punched chunk.
    fn blob_info(&self, id: BlobId) -> Result<BlobInfo> {
        let bs = self.meta.blob(id)?;
        let rule = match &self.metrics {
            Some(m) => self.rule_of(m, id),
            None => RuleLabel::DEFAULT,
        };
        let pinned = bs.is_pinned() && !self.meta.punch_allowed(id).unwrap_or(false);
        Ok(BlobInfo {
            size: bs.size,
            pinned,
            rule,
        })
    }

    /// Records a read of `len` bytes at `off` of blob `id`, which is not in
    /// L1 and has no fetch in progress, in the episode map, and starts the
    /// fetch of the whole blob if the read admits it and the space checks
    /// pass. See the crate docs on admission.
    fn admit_read(&self, id: BlobId, off: u64, len: u64) -> Admit {
        let (rule_out, admitted) = self.note_read(id, off, len);
        let Some(Admitted {
            reason,
            size,
            rule,
            now,
        }) = admitted
        else {
            return Admit::No(rule_out);
        };
        let _serial = self.lock_reserving();
        if let Some(f) = self.current_fetch(id) {
            return Admit::Fetch(f);
        }
        let check = (|| {
            if reason != Reason::Pinned && self.too_large_to_fetch(size)? {
                return Ok(Some(Admission::DeniedSize));
            }
            match self.make_room(size) {
                Ok(()) => Ok(None),
                Err(Error::NoSpace) => Ok(Some(Admission::DeniedSpace)),
                Err(e) => Err(e),
            }
        })();
        let denied = match check {
            Ok(d) => d,
            Err(e) => {
                warn!("tier: space check for a fetch of {id} failed: {e}");
                lock(&self.episodes).denied(id, now);
                return Admit::No(rule_out);
            }
        };
        if let Some(d) = denied {
            debug!(
                "tier: fetch of blob {id} ({size} bytes) denied: {}",
                d.as_str()
            );
            lock(&self.episodes).denied(id, now);
            if let Some(m) = &self.metrics {
                m.fetch_admission(d, rule);
            }
            return Admit::No(rule_out);
        }
        match self.fetch_or_start(id, false) {
            Ok(Started::Fetch(f)) => {
                let decision = match reason {
                    Reason::Episodes => Admission::Episodes,
                    Reason::Bytes => Admission::Bytes,
                    Reason::Pinned => Admission::Pinned,
                };
                debug!("tier: fetch of blob {id} admitted: {}", decision.as_str());
                lock(&self.episodes).admitted(id);
                if let Some(m) = &self.metrics {
                    m.fetch_admission(decision, rule);
                }
                Admit::Fetch(f)
            }
            Ok(Started::InL1) => Admit::InL1,
            Ok(Started::Partial) => {
                // A blob with chunks in L1 (punched since this handle saw
                // it): fill the others instead, like `admit_partial`.
                debug!("tier: fill of blob {id} admitted instead of a fetch");
                lock(&self.episodes).admitted(id);
                lock(&self.fills).insert(id);
                self.queue_fetch(id);
                Admit::No(rule_out)
            }
            // Not started: hold back like a denial, so the next reads do
            // not try again at once.
            Ok(Started::Busy) => {
                lock(&self.episodes).denied(id, now);
                Admit::No(rule_out)
            }
            Err(e) => {
                debug!("tier: fetch of {id} not started: {e}");
                lock(&self.episodes).denied(id, now);
                Admit::No(rule_out)
            }
        }
    }

    /// Records a read of `len` bytes at `off` of blob `id` from L2 in the
    /// episode map. Returns the rule label for the read metrics (`None`
    /// without metrics) and, if the read admits the blob, why.
    fn note_read(&self, id: BlobId, off: u64, len: u64) -> (Option<RuleLabel>, Option<Admitted>) {
        let now = self.episode_now();
        let first = lock(&self.episodes).note(id, now, off, len, None);
        let note = match first {
            Note::NeedInfo => match self.blob_info(id) {
                Ok(info) => lock(&self.episodes).note(id, now, off, len, Some(info)),
                Err(e) => {
                    debug!("tier: blob state of {id} for admission: {e}");
                    return (None, None);
                }
            },
            n => n,
        };
        let Note::Done { rule, size, admit } = note else {
            return (None, None);
        };
        let rule_out = self.metrics.as_ref().map(|_| rule);
        let admitted = admit.map(|reason| Admitted {
            reason,
            size,
            rule,
            now,
        });
        (rule_out, admitted)
    }

    /// A read of a blob with chunks punched out of L1 took `len` bytes at
    /// `off` from L2. It counts in the episode map like a read of a blob
    /// that is not in L1 at all, and an admission queues a fill of the
    /// missing chunks for a fetch worker (`fill_l1`), not a whole fetch:
    /// the chunks in L1 may be dirty. The size check uses the blob's size,
    /// the space check the bytes of the missing chunks.
    pub(crate) fn admit_partial(&self, cell: &ChunkCell, off: u64, len: u64) {
        let id = cell.id;
        let (_, admitted) = self.note_read(id, off, len);
        let Some(Admitted {
            reason,
            size,
            rule,
            now,
        }) = admitted
        else {
            return;
        };
        let missing = cell.missing_bytes();
        let _serial = self.lock_reserving();
        let check = (|| {
            if reason != Reason::Pinned && self.too_large_to_fetch(size)? {
                return Ok(Some(Admission::DeniedSize));
            }
            match self.make_room(missing) {
                Ok(()) => Ok(None),
                Err(Error::NoSpace) => Ok(Some(Admission::DeniedSpace)),
                Err(e) => Err(e),
            }
        })();
        let denied = match check {
            Ok(d) => d,
            Err(e) => {
                warn!("tier: space check for a fill of {id} failed: {e}");
                lock(&self.episodes).denied(id, now);
                return;
            }
        };
        let decision = match (denied, reason) {
            (Some(d), _) => d,
            (None, Reason::Episodes) => Admission::Episodes,
            (None, Reason::Bytes) => Admission::Bytes,
            (None, Reason::Pinned) => Admission::Pinned,
        };
        if let Some(m) = &self.metrics {
            m.fetch_admission(decision, rule);
        }
        if denied.is_some() {
            debug!(
                "tier: fill of blob {id} ({missing} bytes) denied: {}",
                decision.as_str()
            );
            lock(&self.episodes).denied(id, now);
            return;
        }
        debug!("tier: fill of blob {id} admitted: {}", decision.as_str());
        lock(&self.episodes).admitted(id);
        lock(&self.fills).insert(id);
        self.queue_fetch(id);
    }

    /// Creates the fetch of the claimed blob: opens it in L2 and creates
    /// the temporary blob in L1. The fetch takes over the claim. `InL1` if
    /// L1 has the blob (the claim is released).
    fn start_fetch(&self, claim: Claim<'_>) -> Result<Started> {
        let id = claim.id;
        let l2 = self.l2.as_ref().ok_or(Error::NotFound)?;
        if !self.repair_one(id) {
            // A pending undo of an eviction means L1 may hold newer data
            // than L2: a fetch would overwrite it.
            return Err(Error::Other(format!(
                "layer flags of blob {id} need repair"
            )));
        }
        let bs = self.meta.blob(id)?;
        if bs.in_l1 {
            return Ok(Started::InL1);
        }
        // The cell has the bits (it is their only writer). A chunk in L1
        // (the others were punched) may be dirty, and the L1 file may be
        // open: the blob is filled, never fetched whole.
        let map = self.chunk_cell(id)?.lock().map.clone();
        if map.l1.any() {
            debug!("tier: blob {id} is partly in L1, filling instead of fetching");
            return Ok(Started::Partial);
        }
        if bs.dirty {
            // A dirty chunk is in L1 (see `end_fetch`): never copy L2 over
            // it. Only a lost commit leaves its `l1` bit clear, which the
            // engine's start repairs.
            error!("tier: fetch of {id} refused, the blob has dirty chunks");
            return Err(Error::Corrupt(format!(
                "blob {id} has dirty chunks and is not in L1"
            )));
        }
        claim.check()?;
        let src = l2.open(id, false)?;
        let size = src.len()?;
        let temp = match self.l1.create(id) {
            Ok(t) => t,
            Err(e) => {
                if let Err(e2) = self.l1.abort(id) {
                    warn!("tier: abort of L1 temp blob {id} failed: {e2}");
                }
                return Err(e);
            }
        };
        let fetch = Arc::new(Fetch::new(
            id,
            src,
            size,
            temp,
            Arc::clone(&claim.cancel),
            map,
            self.metrics.clone(),
        ));
        {
            let mut busy = lock(&self.busy);
            if let Some(e) = busy.get_mut(&id) {
                if Arc::ptr_eq(&e.cancel, &claim.cancel) {
                    e.fetch = Some(Arc::clone(&fetch));
                    e.starting = false;
                }
            }
        }
        self.busy_cv.notify_all();
        // From here on the fetch owns the claim: `end_fetch` releases it.
        claim.detach();
        debug!("tier: fetch of blob {id} ({size} bytes) started");
        // A delete or shutdown that came before the fetch was visible in
        // the busy map cannot have discarded it: do it here.
        if let Err(e) = fetch.check(self) {
            if fetch.take_run() {
                let _ = self.end_fetch(&fetch, Err(e), None);
            }
        }
        Ok(Started::Fetch(fetch))
    }

    /// The sequential pass of a fetch the caller took with `take_run`,
    /// then the commit. Skips the chunks readers filled, waits for chunks
    /// they are copying, and copies again what a failed reader left.
    fn run_fetch(&self, f: &Fetch) -> Result<()> {
        let started = Instant::now();
        let r = (|| {
            let mut w = 0;
            while w < f.chunks {
                f.check(self)?;
                let last = (w + FETCH_WINDOW).min(f.chunks) - 1;
                let runs = lock(&f.st).claim_missing(w, last);
                if !runs.is_empty() {
                    f.fill_and_land(&runs, false)?;
                }
                w = last + 1;
            }
            loop {
                f.check(self)?;
                let mut st = lock(&f.st);
                if st.missing == 0 {
                    return Ok(());
                }
                let runs = st.claim_missing(0, f.chunks - 1);
                if runs.is_empty() {
                    // Readers copy the rest.
                    drop(
                        f.cv.wait_timeout(st, FETCH_WAIT)
                            .unwrap_or_else(|e| e.into_inner()),
                    );
                    continue;
                }
                drop(st);
                f.fill_and_land(&runs, false)?;
            }
        })();
        self.end_fetch(f, r, Some(started))
    }

    /// Ends a fetch run by the caller: waits until no reader is inside,
    /// commits the temporary blob if `r` is Ok (and marks the blob in L1),
    /// discards it otherwise, records the result, and releases the claim.
    fn end_fetch(&self, f: &Fetch, r: Result<()>, started: Option<Instant>) -> Result<()> {
        let id = f.id;
        let missing = {
            let mut st = lock(&f.st);
            st.phase = FetchPhase::Ending;
            f.cv.notify_all();
            while st.readers > 0 {
                st = f.cv.wait(st).unwrap_or_else(|e| e.into_inner());
            }
            st.missing
        };
        let temp = lock(&f.temp).take();
        let r = r.and_then(|()| {
            if missing > 0 {
                // Never commit an incomplete copy, whatever the caller saw.
                error!("tier: fetch of {id} ended with {missing} chunks missing, discarding it");
                return Err(Error::Other(format!("fetch of {id} incomplete")));
            }
            // L1 has newer bytes of a dirty chunk than L2, whatever its
            // `l1` bit says: the copy must not replace them.
            if self.meta.blob(id)?.dirty {
                error!("tier: fetch of {id} refused, the blob has dirty chunks");
                return Err(Error::Corrupt(format!(
                    "blob {id} has dirty chunks and is not in L1"
                )));
            }
            let temp = temp.ok_or_else(|| Error::Other("temp blob gone".into()))?;
            temp.set_len(f.size)?;
            temp.sync()?;
            drop(temp);
            self.l1.commit(id)
        });
        let r = match r {
            Ok(()) => {
                // The blob may have been deleted after the last check. Then
                // drop the L1 copy so it never outlives the blob.
                let marked = f
                    .check(self)
                    .and_then(|_| self.meta.blob(id))
                    .and_then(|_| {
                        self.apply_layers(
                            id,
                            LayerUpdate {
                                in_l1: Some(true),
                                ..Default::default()
                            },
                        )
                    });
                if let Err(e) = &marked {
                    warn!("tier: fetch of {id} ended without a blob, dropping the L1 copy: {e}");
                    if let Err(e2) = self.l1.delete(id) {
                        warn!("tier: delete of L1 blob {id} failed: {e2}");
                    }
                }
                marked
            }
            Err(e) => {
                if let Err(e2) = self.l1.abort(id) {
                    warn!("tier: abort of temp blob {id} failed: {e2}");
                }
                Err(e)
            }
        };
        match &r {
            Ok(()) => {
                if let Some(m) = &self.metrics {
                    let elapsed = started.map(|s| s.elapsed()).unwrap_or_default();
                    m.fetch(id, f.size, elapsed, || self.rule_of(m, id));
                }
                self.fetch_gen.fetch_add(1, Ordering::SeqCst);
                // In L1 now, whoever started the fetch: forget its episodes.
                // Its chunks are whole-blob data, none of them cached.
                lock(&self.episodes).admitted(id);
                self.cache_forget_blob(id);
                // The commit replaced an L1 file whose delete failed after
                // an earlier eviction: nothing is left to delete.
                lock(&self.evict_retry).remove(&id);
                info!("tier: fetched blob {id} into L1 ({} bytes)", f.size);
            }
            Err(e) => {
                debug!("tier: fetch of blob {id} ended without a copy: {e}");
                if let Some(m) = &self.metrics {
                    m.fetch_failed(id);
                }
            }
        }
        {
            let mut st = lock(&f.st);
            st.phase = FetchPhase::Done(r.as_ref().map(|_| ()).map_err(FetchErr::from_error));
        }
        f.cv.notify_all();
        self.release_claim(id, &f.cancel);
        r
    }

    /// Discards every fetch that no thread runs (shutdown).
    fn abandon_idle_fetches(&self) {
        let fetches: Vec<Arc<Fetch>> = lock(&self.busy)
            .values()
            .filter_map(|e| e.fetch.clone())
            .collect();
        for f in fetches {
            if f.take_run() {
                let stop = Error::Other("interrupted by shutdown".into());
                let _ = self.end_fetch(&f, Err(stop), None);
            }
        }
    }

    /// A read of a handle on L2. With a fetch of the blob in progress, the
    /// read goes through it (the bytes land in L1 once). Otherwise the read
    /// is recorded in the episode map, which may admit the blob and start
    /// the fetch first (`admit_read`); without one, the read is served from
    /// `l2_file` directly. `direct` skips both (the fetch just ended).
    ///
    /// Returns `None` if the caller should check L1 again: the fetch ended
    /// meanwhile, or the blob turned out to be in L1.
    fn read_through(
        &self,
        id: BlobId,
        l2_file: &dyn BlobFile,
        buf: &mut [u8],
        off: u64,
        direct: bool,
    ) -> Result<Option<L2Read>> {
        let mut rule = None;
        if !direct {
            let fetch = match self.current_fetch(id) {
                Some(f) => Some(f),
                None => match self.admit_read(id, off, buf.len() as u64) {
                    Admit::Fetch(f) => Some(f),
                    Admit::InL1 => return Ok(None),
                    Admit::No(r) => {
                        rule = r;
                        None
                    }
                },
            };
            if let Some(f) = fetch {
                return self.read_via_fetch(id, &f, l2_file, buf, off);
            }
        }
        let n = l2_file.read_at(buf, off)?;
        Ok(Some(L2Read {
            n,
            layer: Layer::L2,
            rule,
            fetched: false,
        }))
    }

    /// A read through the fetch `f` of blob `id`. Falls back to `l2_file`
    /// when the reader's own copy fails.
    fn read_via_fetch(
        &self,
        id: BlobId,
        f: &Arc<Fetch>,
        l2_file: &dyn BlobFile,
        buf: &mut [u8],
        off: u64,
    ) -> Result<Option<L2Read>> {
        if let Some(m) = &self.metrics {
            // Count this read toward the coverage of the copy the fetch
            // makes.
            m.fetch_started(id, f.size, || self.rule_of(m, id));
        }
        // Let a worker run the sequential pass.
        self.queue_fetch(id);
        match f.read(buf, off) {
            Ok(Some((n, from_l2))) => {
                let layer = if from_l2 { Layer::L2 } else { Layer::L1 };
                return Ok(Some(L2Read {
                    n,
                    layer,
                    rule: None,
                    fetched: true,
                }));
            }
            Ok(None) => {
                // Ending: wait for the commit, so the caller finds the blob
                // in L1 instead of reading L2.
                let _ = f.wait_done();
                return Ok(None);
            }
            Err(e) => {
                debug!("tier: read of {id} through its fetch failed: {e}");
                if let Some(failed) = f.failed() {
                    // L1 does not take the chunks: end the fetch so later
                    // reads go to L2 once, not twice.
                    if f.take_run() {
                        let _ = self.end_fetch(f, Err(failed.to_error()), None);
                    } else {
                        let _ = f.wait_done();
                    }
                }
            }
        }
        let n = l2_file.read_at(buf, off)?;
        Ok(Some(L2Read {
            n,
            layer: Layer::L2,
            rule: None,
            fetched: true,
        }))
    }

    /// The rule label of blob `id`, from the paths that reference it.
    fn rule_of(&self, m: &Metrics, id: BlobId) -> RuleLabel {
        match self.meta.blob_paths(id) {
            Ok(paths) => m.rule_for_paths(&paths),
            Err(Error::Unsupported) => RuleLabel::DEFAULT,
            Err(e) => {
                debug!("tier: paths of blob {id} for the metrics: {e}");
                RuleLabel::DEFAULT
            }
        }
    }

    // -- internals: background jobs ------------------------------------------

    fn stopping(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }

    /// Sleeps for `d` or until `shutdown`.
    fn sleep_for(&self, d: Duration) {
        let g = lock(&self.sleep);
        if self.stopping() {
            return;
        }
        let _ = self.sleep_cv.wait_timeout(g, d);
    }

    fn queue_fetch(&self, id: BlobId) {
        if self.l2.is_none() {
            return;
        }
        let mut q = lock(&self.fetch);
        if q.queued.insert(id) {
            q.queue.push_back(id);
            self.fetch_cv.notify_one();
        }
    }

    fn fetch_loop(&self) {
        loop {
            let work = {
                let mut q = lock(&self.fetch);
                loop {
                    if self.stopping() {
                        return;
                    }
                    if let Some(w) = q.next_work() {
                        break w;
                    }
                    q = self.fetch_cv.wait(q).unwrap_or_else(|e| e.into_inner());
                }
            };
            self.run_work(work);
        }
    }

    /// Runs a job of the fetch workers.
    fn run_work(&self, work: FetchWork) {
        match work {
            FetchWork::Fetch(id) => {
                if let Err(e) = self.background_fetch(id) {
                    warn!("tier: background fetch of {id} failed: {e}");
                }
            }
            FetchWork::Cache(job) => self.run_cache_job(job),
        }
    }

    /// A queued fetch: runs the fetch of `id` unless another thread runs
    /// it already. Never starts a fetch (only an admitted read or
    /// `ensure_l1` does, after the space check), and never waits for
    /// another thread's fetch, so a worker is not tied up by a blob that is
    /// being fetched anyway (readers queue it on every read).
    fn background_fetch(&self, id: BlobId) -> Result<()> {
        let Some(f) = self.current_fetch(id) else {
            if lock(&self.fills).remove(&id) {
                // An admitted read of a blob with punched chunks.
                return match self.partial_cell(id)? {
                    Some(cell) => self.fill_l1(&cell).map(|_| ()),
                    None => Ok(()),
                };
            }
            debug!("tier: queued fetch of {id} has ended or never started");
            return Ok(());
        };
        if !f.take_run() {
            return Ok(());
        }
        // A fetch a reader started passed these checks then; check again,
        // and discard the fetch (claim and temp blob) if they fail now
        // instead of leaving it without a runner.
        let pre = if self.repair_one(id) {
            self.meta.blob(id).map(|_| ())
        } else {
            Err(Error::Other(format!(
                "layer flags of blob {id} need repair"
            )))
        };
        match pre {
            Ok(()) => self.run_fetch(&f),
            Err(e) => self.end_fetch(&f, Err(e), None),
        }
    }

    fn upload_loop(&self) {
        let poll =
            (self.cfg.upload_delay / 4).clamp(Duration::from_millis(10), Duration::from_secs(5));
        while !self.stopping() {
            if let Err(e) = self.upload_pass() {
                warn!("tier: upload pass failed: {e}");
            }
            self.sleep_for(poll);
        }
    }

    /// Refreshes the evictable and dirty bytes for `layer_spaces`, but only
    /// if `layer_spaces` was called since the last pass. An idle mount
    /// (no `statfs`, no gauges) runs no candidate queries.
    fn space_loop(&self) {
        while !self.stopping() {
            self.sleep_for(SPACE_REFRESH);
            if self.space_wanted.swap(false, Ordering::Relaxed) {
                self.refresh_spaces();
            }
        }
    }

    /// Starts the thread that asks L2 for its space every `SPACE_REFRESH`
    /// and waits up to `SPACE_SEED_WAIT` for its first answer. The thread is
    /// not joined by `shutdown`: a call into a hanging L2 must not block
    /// anything else. It holds only a weak reference while it sleeps and
    /// ends within `SPACE_REFRESH` once the engine stops, restarts or is
    /// dropped.
    fn start_l2_space_thread(self: &Arc<Self>) -> Result<()> {
        let weak = Arc::downgrade(self);
        let gen = self.space_gen.fetch_add(1, Ordering::SeqCst) + 1;
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        std::thread::Builder::new()
            .name("tier-l2-space".into())
            .spawn(move || {
                let mut first = Some(tx);
                loop {
                    let Some(tier) = weak.upgrade() else {
                        return;
                    };
                    if tier.stopping() || tier.space_gen.load(Ordering::SeqCst) != gen {
                        return;
                    }
                    tier.refresh_l2_space();
                    drop(tier);
                    if let Some(tx) = first.take() {
                        let _ = tx.send(());
                    }
                    std::thread::sleep(SPACE_REFRESH);
                }
            })?;
        if rx.recv_timeout(SPACE_SEED_WAIT).is_err() {
            warn!("tier: L2 did not report its space within {SPACE_SEED_WAIT:?}, statfs shows L1 alone until it does");
        }
        Ok(())
    }

    fn evict_loop(&self) {
        let mut swept = false;
        while !self.stopping() {
            if let Err(e) = self.evict_pass() {
                warn!("tier: eviction pass failed: {e}");
            }
            // After the first pass: the sweep reads the metadata of every
            // L1 file, which must not hold up an eviction at start. The
            // next pass deletes what it found.
            if !swept {
                swept = true;
                self.sweep_empty_l1();
            }
            #[cfg(test)]
            self.evict_passes.fetch_add(1, Ordering::SeqCst);
            self.sleep_for(self.cfg.evict_interval);
        }
    }

    /// Uploads the current upload candidates. Returns how many blobs became
    /// clean.
    fn upload_pass(&self) -> Result<usize> {
        let Some(l2) = &self.l2 else {
            return Ok(0);
        };
        self.repair_all();
        self.save_unsaved();
        // Blobs whose uploads wait for a sync point that is due now, also
        // those no part of this pass visits.
        self.sync_due();
        // Below `min_free`, early uploads do not wait for `chunk_quiet`
        // either: uploaded chunks can be punched.
        let low = match self.effective_free(0) {
            Ok(free) => free < self.cfg.min_free,
            Err(e) => {
                debug!("tier: free space of L1 unknown: {e}");
                false
            }
        };
        self.low_space.store(low, Ordering::SeqCst);
        let mut done = 0;
        // Blobs under an `upload_early` rule: their quiet slots, while
        // writers may still be at work. All of them: a blob without a
        // slot to upload now (written right now) must not keep the ones
        // behind it from their turn.
        // A blob that another worker uploads is skipped (`Uploading`), so
        // the workers spread over the blobs.
        //
        // The pass takes the ids of all dirty early blobs once, at its
        // start, and visits each of them once. A write during the pass
        // changes the order of the blobs in the metadata, but not this
        // list: a blob written all the time is still visited, and the walk
        // ends after as many visits as there were blobs. Blobs that become
        // dirty during the pass wait for the next one.
        let pass_start = SystemTime::now();
        let early: Vec<BlobId> = self
            .meta
            .early_upload_candidates(None, usize::MAX)?
            .into_iter()
            .map(|c| c.id)
            .collect();
        // Dirty early blobs exist, also if the walk took none of them.
        let early_waiting = !early.is_empty();
        let early_ids: HashSet<BlobId> = early.iter().copied().collect();
        for &id in &early {
            if self.stopping() {
                break;
            }
            match self.upload_chunks(&**l2, id, true) {
                Ok(n) => done += usize::from(n > 0),
                Err(Error::NotFound) => {}
                Err(e) => self.upload_failed(id, &e),
            }
        }
        // The other blobs. A whole-blob upload can take minutes; while
        // early blobs wait, it must not keep every worker away from them:
        // the early blobs keep one worker of their own (`NormalSlot`), and
        // a worker goes back to them after `chunk_quiet` here.
        let normal_start = Instant::now();
        let mut handled = false;
        // From the start of the pass: a blob of the early rule that is not
        // in the list above was written after the pass started, and is no
        // candidate.
        let quiet = pass_start
            .checked_sub(self.cfg.upload_delay)
            .unwrap_or(UNIX_EPOCH);
        for c in self.meta.upload_candidates(quiet, UPLOAD_BATCH)? {
            if self.stopping() {
                break;
            }
            if early_ids.contains(&c.id) {
                continue;
            }
            if self.open_count(c.id).writers > 0 {
                debug!("tier: upload of {} skipped, open for writing", c.id);
                continue;
            }
            if early_waiting && handled && normal_start.elapsed() >= self.cfg.chunk_quiet {
                debug!("tier: upload pass ends early, early uploads wait");
                break;
            }
            let Some(_slot) = NormalSlot::try_new(self, early_waiting) else {
                debug!("tier: upload pass ends early, the other workers upload whole blobs");
                break;
            };
            handled = true;
            // A blob with chunks in L2 already uploads only its dirty
            // slots, in place, and so does one that chunk uploads write
            // into: a whole upload would replace that L2 blob under them.
            let in_place = match self.chunk_cell(c.id) {
                Ok(cell) => {
                    let st = cell.lock();
                    st.map.l2.any() || st.l2_blob
                }
                Err(Error::NotFound) => continue,
                Err(e) => {
                    self.upload_failed(c.id, &e);
                    continue;
                }
            };
            if in_place {
                match self.upload_chunks(&**l2, c.id, false) {
                    Ok(n) => done += usize::from(n > 0),
                    Err(Error::NotFound) => {}
                    Err(e) => self.upload_failed(c.id, &e),
                }
                continue;
            }
            let Some(claim) = self.try_claim(c.id) else {
                continue;
            };
            let r = self.upload_one(&**l2, &claim);
            drop(claim);
            // Like the chunk uploads: a waiting write that times out fails
            // with EIO while uploads fail.
            match &r {
                Ok(_) => self.upload_failing.store(false, Ordering::SeqCst),
                Err(Error::NotFound) => {}
                Err(_) if self.stopping() => {}
                Err(_) => self.upload_failing.store(true, Ordering::SeqCst),
            }
            match r {
                Ok(Whole::Clean) => done += 1,
                Ok(Whole::Dirty) => {}
                // Chunk uploads wrote into an L2 blob since the check above
                // (another worker, after a move under an `upload_early`
                // rule): in place after all.
                Ok(Whole::InPlace) => match self.upload_chunks(&**l2, c.id, false) {
                    Ok(n) => done += usize::from(n > 0),
                    Err(Error::NotFound) => {}
                    Err(e) => self.upload_failed(c.id, &e),
                },
                Err(e) => self.upload_failed(c.id, &e),
            }
        }
        Ok(done)
    }

    fn upload_failed(&self, id: BlobId, e: &Error) {
        warn!("tier: upload of {id} failed: {e}");
        if let Some(m) = &self.metrics {
            m.relabel(id, || self.rule_of(m, id));
            m.upload_failed(id);
        }
    }

    /// Streams one blob from L1 to L2 under its claim. Returns
    /// `Whole::Clean` if the blob was marked clean, `Whole::Dirty` if it
    /// changed during the upload and stays dirty, and `Whole::InPlace`,
    /// without touching L2, if chunk uploads write into its L2 blob: a
    /// whole upload would replace that blob under them (the caller decided
    /// before it had the claim, and another worker may have uploaded slots
    /// since).
    fn upload_one(&self, l2: &dyn BlobStore, claim: &Claim<'_>) -> Result<Whole> {
        let id = claim.id;
        let cell = self.chunk_cell(id)?;
        {
            // Chunk uploads and sync points hold the claim while they
            // create or use the L2 blob, so this holds until the claim
            // goes.
            let st = cell.lock();
            if st.l2_blob || st.map.l2.any() || st.unsynced.l2.is_some() {
                return Ok(Whole::InPlace);
            }
        }
        let before = self.meta.blob(id)?;
        if !before.in_l1 || !before.dirty {
            return Ok(Whole::Dirty);
        }
        let src = match self.l1.open(id, false) {
            // A new empty file that nobody opened yet: L1 has no blob.
            Err(Error::NotFound) if before.size == 0 => {
                self.create_empty_l1(id)?;
                self.l1.open(id, false)?
            }
            r => r?,
        };
        let started = Instant::now();
        // Every write that ends (or fails) after this point, and every
        // length change, moves the cell's generation counter on.
        let gen = cell.lock().next_gen;
        // The `data` bits of what L2 gets: a slot with a byte that is not
        // zero.
        let mut scan = chunked::SlotScanner::new(before.size);
        let len = copy_into_seen(&*src, l2, id, &|| claim.check(), &mut |d| scan.update(d))?;
        let data = scan.finish(len);
        // The blob becomes clean below, and may be evicted or punched then:
        // the bytes copied must be on the L1 disk, not only in the page
        // cache (see `upload_chunk`).
        src.sync()?;
        if let Some(m) = &self.metrics {
            // The file may have moved under another rule since it was
            // written: report the upload under its current location.
            m.relabel(id, || self.rule_of(m, id));
        }
        let raced = |len: u64| {
            if let Some(m) = &self.metrics {
                m.upload(id, len, started.elapsed(), true);
            }
        };
        let changed = || -> Result<bool> {
            if self.open_count(id).writers > 0 {
                return Ok(true);
            }
            Ok(self.meta.blob(id)?.last_write != before.last_write)
        };
        let drop_copy = || {
            warn!("tier: blob {id} vanished during upload, dropping the L2 copy");
            if let Err(e) = l2.delete(id) {
                warn!("tier: delete of L2 blob {id} failed: {e}");
            }
        };
        let dirty_again = LayerUpdate {
            dirty: Some(true),
            ..Default::default()
        };
        // Before the flip an error is harmless: the blob stays dirty.
        match changed() {
            Ok(false) => {}
            Ok(true) => {
                info!("tier: blob {id} written or opened for writing during upload, stays dirty");
                raced(len);
                return Ok(Whole::Dirty);
            }
            Err(Error::NotFound) => {
                drop_copy();
                return Ok(Whole::Dirty);
            }
            Err(e) => return Err(e),
        }
        let clean = LayerUpdate {
            in_l1: None,
            in_l2: Some(true),
            dirty: Some(false),
        };
        // Under the cell lock: no write may have ended, failed or begun
        // since the copy started, and the metadata must have every write
        // that memory knows of. A write whose record failed may have
        // changed L1 after the copy without changing `last_write`.
        let unchanged = |c: &chunked::ChunkCell, st: &chunked::ChunkState| {
            std::ptr::eq(c, &*cell)
                && !st.l2_blob
                && !c.unsaved.load(Ordering::SeqCst)
                && st.next_gen == gen
                && st.map.size == len
                && st.mem.iter().all(|m| m.writing == 0)
        };
        // Clean with the `data` bits of the copy, which describe the new
        // L2 blob, in one durable commit.
        match self.apply_clean_if(id, clean, &data, unchanged) {
            Ok(true) => {}
            Ok(false) => {
                info!("tier: blob {id} written during upload, stays dirty");
                raced(len);
                return Ok(Whole::Dirty);
            }
            Err(e) => {
                // We cannot tell whether the update was applied.
                self.undo_layers(claim, dirty_again.into());
                return Err(e);
            }
        }
        // A writer may have registered or written between the check and the
        // flip. A write only comes from a registered writer, and a writer
        // that already closed has changed last_write. Any doubt (also a
        // failing check) counts as a change: a spurious dirty costs one more
        // upload, a wrong clean loses data.
        match changed() {
            Ok(false) => {
                info!("tier: uploaded blob {id} ({len} bytes)");
                if let Some(m) = &self.metrics {
                    m.upload(id, len, started.elapsed(), false);
                }
                Ok(Whole::Clean)
            }
            Err(Error::NotFound) => {
                drop_copy();
                Ok(Whole::Dirty)
            }
            Ok(true) | Err(_) => {
                info!("tier: blob {id} may have changed during upload, marking dirty again");
                self.undo_layers(claim, dirty_again.into());
                raced(len);
                Ok(Whole::Dirty)
            }
        }
    }

    /// Writes a layer update that undoes an optimistic flip. Retries with
    /// backoff while holding the caller's claim until it succeeds. On
    /// shutdown it records the update in `repair`, which is applied before
    /// the blob is fetched, opened, uploaded or evicted again. Returns true
    /// if the update was written (or the blob is gone).
    ///
    /// Gives up without a repair entry once a delete cancelled the claim:
    /// the blob is going away.
    fn undo_layers(&self, claim: &Claim<'_>, fix: Repair) -> bool {
        let id = claim.id;
        let mut delay = Duration::from_millis(10);
        loop {
            if claim.cancel.load(Ordering::SeqCst) {
                debug!("tier: undo of layer flags of {id} dropped, blob is being deleted");
                return false;
            }
            match self.apply_repair(id, &fix) {
                Ok(()) | Err(Error::NotFound) => return true,
                Err(e) => {
                    warn!("tier: undo of layer flags of {id} failed: {e}");
                    if self.stopping() {
                        lock(&self.repair).entry(id).or_default().merge(&fix);
                        error!("tier: layer flags of {id} left for repair");
                        return false;
                    }
                    self.sleep_for(delay);
                    delay = (delay * 2).min(Duration::from_secs(1));
                }
            }
        }
    }

    /// Applies a pending repair of `id`. Returns false if one is still
    /// pending afterwards.
    fn repair_one(&self, id: BlobId) -> bool {
        let Some(fix) = lock(&self.repair).get(&id).cloned() else {
            return true;
        };
        match self.apply_repair(id, &fix) {
            Ok(()) | Err(Error::NotFound) => {
                {
                    // A newer entry (merged in meanwhile) stays.
                    let mut repair = lock(&self.repair);
                    if repair.get(&id) == Some(&fix) {
                        repair.remove(&id);
                    }
                }
                if fix.l1.is_some() || fix.update.in_l1 == Some(true) {
                    // Handles reading from L2 may switch to L1 now.
                    self.fetch_gen.fetch_add(1, Ordering::SeqCst);
                }
                info!("tier: repaired layer flags of {id}");
                true
            }
            Err(e) => {
                warn!("tier: repair of layer flags of {id} failed: {e}");
                false
            }
        }
    }

    /// Writes a fix through the blob's cell: first the saved `l1` bits,
    /// then the whole-blob flags.
    fn apply_repair(&self, id: BlobId, fix: &Repair) -> Result<()> {
        if let Some(l1) = &fix.l1 {
            self.restore_l1(id, l1)?;
        }
        if fix.update != LayerUpdate::default() {
            self.apply_layers(id, fix.update)?;
        }
        Ok(())
    }

    fn repair_all(&self) {
        let ids: Vec<BlobId> = lock(&self.repair).keys().copied().collect();
        for id in ids {
            self.repair_one(id);
        }
    }

    /// Evicts L1 copies, least recently accessed first, if the effective L1
    /// free space (free minus outstanding reservations) is below `min_free`,
    /// until it reaches `target_free`. Returns how many blobs were evicted.
    /// Retries failed L1 deletes of earlier passes first.
    fn evict_pass(&self) -> Result<usize> {
        // Not in `evict_to`: `make_room` runs that under `reserving`, and a
        // delete waits for the blob's claim.
        self.retry_deletes();
        // The read cache keeps to its budget also when nothing fills it.
        self.trim_read_cache();
        // Writes that wait for space count as used space.
        let waiting = self.space_needed.load(Ordering::SeqCst);
        self.evict_to(self.cfg.min_free, self.cfg.target_free, waiting)
    }

    /// Effective L1 free space minus `extra`: what is left after the
    /// outstanding reservations and `extra` more bytes.
    fn effective_free(&self, extra: u64) -> Result<u64> {
        let free = self.l1.space()?.free;
        Ok(free
            .saturating_sub(self.outstanding_reservations())
            .saturating_sub(extra))
    }

    /// Effective L1 free space (free minus outstanding reservations, never
    /// below 0) minus `extra`, which may make it negative.
    fn free_after(&self, extra: u64) -> Result<i128> {
        let free = self
            .l1
            .space()?
            .free
            .saturating_sub(self.outstanding_reservations());
        Ok(i128::from(free) - i128::from(extra))
    }

    /// True if `extra` more reserved bytes leave at least `min_free` of
    /// effective free space. Checked arithmetic: a request larger than the
    /// free space never fits, also with `min_free = 0`.
    fn fits(&self, extra: u64) -> Result<bool> {
        let free = self.l1.space()?.free;
        Ok(free
            .checked_sub(self.outstanding_reservations())
            .and_then(|f| f.checked_sub(extra))
            .is_some_and(|f| f >= self.cfg.min_free))
    }

    /// The evictor's eviction loop: if `effective_free(extra) < trigger`,
    /// runs the sync points that wait, then evicts until it reaches
    /// `target`.
    fn evict_to(&self, trigger: u64, target: u64, extra: u64) -> Result<usize> {
        self.evict_inner(trigger, target, extra, true)
    }

    /// `evict_to`, with the sync points first only with `sync`. Without,
    /// it evicts and punches only what is clean already (`evict_clean`).
    fn evict_inner(&self, trigger: u64, target: u64, extra: u64, sync: bool) -> Result<usize> {
        if self.l2.is_none() {
            return Ok(0);
        }
        self.repair_all();
        self.retry_evict_deletes();
        // Signed: `extra` (writes waiting for space) may exceed the free
        // space, and that deficit must still count as below the trigger.
        let mut free = self.free_after(extra)?;
        if free >= i128::from(trigger) {
            return Ok(0);
        }
        let target_i = i128::from(target);
        info!("tier: effective L1 free {free} below {trigger}, evicting to {target}");
        // Uploaded chunks that wait for a sync point: clean after it, they
        // are candidates of both stages. Nothing is evicted or punched
        // before L2 has it on disk and the bits are durable.
        if sync {
            let _ = self.sync_pending(tierfs_metrics::SyncReason::Evict, false);
        }
        let mut evicted = 0;
        // Batches of candidates, each after the last one of the batch
        // before: the blobs that stay (skipped or failed) are not asked
        // for again, and the pass goes on to the end of the list if it
        // must.
        let batch = self.evict_batch();
        let mut after = None;
        'rounds: loop {
            let cands = self.meta.eviction_candidates(after, batch)?;
            for c in &cands {
                if free >= target_i || self.stopping() {
                    break 'rounds;
                }
                if self.open_count(c.id).writers > 0 {
                    debug!("tier: eviction of {} skipped, open for writing", c.id);
                    continue;
                }
                // Its chunks in L1 are all cached: they leave chunk by
                // chunk, least recently read first, in the next stage.
                if self.cache_only(c.id) {
                    continue;
                }
                // Cached chunks that no read hit since this blob's last
                // access go first.
                if self.punch_cache_before(c.last_access, target_i, extra) > 0 {
                    free = self.free_after(extra)?;
                    if free >= target_i {
                        break 'rounds;
                    }
                }
                let Some(claim) = self.try_claim(c.id) else {
                    continue;
                };
                match self.evict_one(&claim) {
                    Ok(true) => {
                        evicted += 1;
                        free = self.free_after(extra)?;
                    }
                    Ok(false) => {}
                    Err(e) => warn!("tier: eviction of {} failed: {e}", c.id),
                }
            }
            match cands.last() {
                Some(c) if cands.len() >= batch => after = Some((c.last_access, c.id)),
                _ => break,
            }
        }
        if evicted > 0 {
            self.space_freed();
        }
        // Then the chunks of the read cache, least recently read first.
        if free < target_i && !self.stopping() {
            self.punch_cache_for_space(target_i, extra);
            free = self.free_after(extra)?;
        }
        // Second stage: uploaded chunks of blobs that stay in L1.
        if free < target_i && !self.stopping() {
            if let Err(e) = self.punch_clean(target, extra) {
                warn!("tier: punching uploaded chunks failed: {e}");
            }
            free = self.free_after(extra)?;
        }
        if free < target_i {
            warn!(
                "tier: effective L1 free {free} still below target after evicting {evicted} blobs"
            );
        }
        Ok(evicted)
    }

    /// The candidates the first eviction stage asks for at a time. It pages
    /// past the blobs it skips (busy, open for writing, or whose chunks in
    /// L1 are all cached) in steps of this, to the end of the list if it
    /// must.
    fn evict_batch(&self) -> usize {
        #[cfg(test)]
        {
            let n = self.evict_batch.load(Ordering::SeqCst);
            if n > 0 {
                return n;
            }
        }
        EVICT_BATCH
    }

    /// Drops the L1 copy of one blob. The caller holds its claim.
    ///
    /// Read handles do not stop it, a writer does. Order: flip
    /// `in_l1` to false, bump the blob's eviction counter (handles that
    /// read its L1 file drop that file before their next read), check
    /// again for writers and writes, and undo the flip if there was one.
    /// Only then the L1 file is deleted. See the crate docs on eviction of
    /// open blobs.
    fn evict_one(&self, claim: &Claim<'_>) -> Result<bool> {
        let id = claim.id;
        // Chunk bits that memory owes the metadata may make the blob dirty.
        if self.open_count(id).writers > 0 || !self.repair_one(id) || !self.save_cell(id) {
            return Ok(false);
        }
        let st = self.meta.blob(id)?;
        // A blob with punched chunks (`in_l1` false, the rest in L1) goes
        // whole as well.
        let map = self.meta.chunks(id)?;
        if !map.l1.any() || !st.in_l2 || st.dirty || st.is_pinned() {
            return Ok(false);
        }
        // The undo brings back the chunks that are in L1 now, and those
        // dirty at the time of the undo (a write may bring a punched chunk
        // back in the window): the other punched ones stay out (their L1
        // file has a hole there).
        let back = Repair::l1_back(map.l1.clone());
        if let Err(e) = self.apply_layers(
            id,
            LayerUpdate {
                in_l1: Some(false),
                ..Default::default()
            },
        ) {
            // We cannot tell whether the update was applied.
            self.undo_layers(claim, back.clone());
            return Err(e);
        }
        // From here on, a state that opens the blob sees in_l1 = false (it
        // takes its eviction watch before the layer check), and a state
        // that has the L1 file open sees the bump before its next use.
        let readers = self.bump_evicted(id);
        // A writer registers before it reads in_l1 or uses a file. One that
        // registered before this check may use the L1 copy: undo. One that
        // registers after it sees the bump or in_l1 = false and fetches the
        // blob again. A writer that wrote and closed in between left the
        // blob dirty (or changed last_write): undo too. Any doubt counts
        // as a change.
        let changed = self.open_count(id).writers > 0
            || match self.meta.blob(id) {
                Ok(now) => now.dirty || now.last_write != st.last_write || now.is_pinned(),
                // Deleted meanwhile: the copy goes away anyway.
                Err(Error::NotFound) => false,
                Err(_) => true,
            };
        if changed {
            debug!("tier: blob {id} opened for writing or written during eviction, kept");
            self.undo_layers(claim, back);
            // Readers that switched to L2 in the window may come back.
            self.fetch_gen.fetch_add(1, Ordering::SeqCst);
            return Ok(false);
        }
        // Without an L1 copy there is nothing to keep space for, and no
        // chunk of it is cached.
        self.clamp_reservation(id, 0);
        self.cache_forget_blob(id);
        // From here on reads go to L2: the blob counts as evicted for the
        // metrics even if the delete below fails (see the crate docs).
        if let Some(m) = &self.metrics {
            let idle = SystemTime::now().duration_since(st.last_access).ok();
            m.relabel(id, || self.rule_of(m, id));
            if readers > 0 {
                m.evict_open(id);
            }
            // A partly punched blob frees only its chunks in L1.
            m.evict(id, map.l1_bytes(), idle);
        }
        if readers > 0 {
            self.drop_l1_files(id);
        }
        if let Err(e) = self.l1.delete(id) {
            warn!("tier: L1 delete of evicted blob {id} failed, retrying later: {e}");
            lock(&self.evict_retry).insert(id);
            return Ok(false);
        }
        if readers > 0 {
            info!("tier: evicted blob {id} from L1 with {readers} open handles");
        } else {
            debug!("tier: evicted blob {id} from L1");
        }
        Ok(true)
    }

    /// Bumps the eviction counter of `id` if it has open handles. Returns
    /// the number of open handles.
    fn bump_evicted(&self, id: BlobId) -> u32 {
        let c = lock(&self.counts);
        match c.open.get(&id) {
            Some(e) => {
                e.evicted.fetch_add(1, Ordering::SeqCst);
                e.handles
            }
            None => 0,
        }
    }

    /// The eviction watch of `id` for a state about to open its L1 file:
    /// the blob's eviction counter and its current value. Take it before
    /// the layer check. The caller's handles are registered, so the counts
    /// entry exists.
    fn evict_watch(&self, id: BlobId) -> EvictWatch {
        let c = lock(&self.counts);
        let counter = match c.open.get(&id) {
            Some(e) => Arc::clone(&e.evicted),
            None => {
                debug!("tier: eviction watch of blob {id} without open handles");
                Arc::new(AtomicU64::new(0))
            }
        };
        let seen = counter.load(Ordering::SeqCst);
        (counter, seen)
    }

    /// After an eviction of `id`: drops the L1 file of every inode state of
    /// the blob that is not locked right now, so idle handles release the
    /// deleted file and its space. A locked state (and a handle opened by
    /// blob id, which is in no map) notices the eviction counter at its
    /// next access instead. Waits for no lock: the caller holds the blob's
    /// claim, a state lock holder may wait for that claim (`open_l1`), and
    /// `share` holds `files` while it waits for state locks. So it only
    /// tries `files` (and does nothing if `share` holds it) and the state
    /// locks.
    fn drop_l1_files(&self, id: BlobId) {
        let states: Vec<SharedState> = match self.files.try_lock() {
            Ok(files) => files.values().map(|(s, _)| Arc::clone(s)).collect(),
            Err(std::sync::TryLockError::Poisoned(e)) => e
                .into_inner()
                .values()
                .map(|(s, _)| Arc::clone(s))
                .collect(),
            Err(std::sync::TryLockError::WouldBlock) => {
                debug!("tier: open states of {id} keep their L1 file until their next access");
                return;
            }
        };
        for s in states {
            let Ok(mut st) = s.st.try_lock() else {
                continue;
            };
            if st.id == id && st.layer == Layer::L1 && st.file.is_some() && st.writers == 0 {
                st.drop_l1_file();
            }
        }
    }

    /// Retries the deletes of orphaned blobs that `delete_now` left because
    /// the metadata could not be made durable.
    fn retry_deletes(&self) {
        let ids: Vec<BlobId> = lock(&self.delete_retry).iter().copied().collect();
        for id in ids {
            self.delete_now(id);
        }
    }

    /// Queues the L1 files that hold no chunk for deletion
    /// (`retry_evict_deletes`): blobs that are not in L1 and have neither an
    /// `l1` nor a dirty bit, but an L1 file. A crash leaves such files: a
    /// failed delete after an eviction (the retry list lives in memory), or
    /// a sparse file of the read cache whose chunk bits were not committed
    /// yet. While the engine runs, every such file goes into the list when
    /// it comes about. Runs once, after the evictor's first pass: it lists
    /// L1 and reads the state of each blob there.
    fn sweep_empty_l1(&self) {
        let ids = match self.l1.list() {
            Ok(ids) => ids,
            Err(e) => {
                warn!("tier: listing L1 for files without chunks failed: {e}");
                return;
            }
        };
        let mut found = Vec::new();
        for id in ids {
            if self.stopping() {
                return;
            }
            let empty = match (self.meta.blob(id), self.meta.chunks(id)) {
                (Ok(st), Ok(map)) => !st.in_l1 && !map.l1.any() && !map.dirty.any(),
                // Orphans are fsck's.
                _ => false,
            };
            if empty {
                found.push(id);
            }
        }
        if !found.is_empty() {
            info!(
                "tier: {} L1 files without any chunk in L1, deleting them",
                found.len()
            );
            lock(&self.evict_retry).extend(found);
        }
    }

    /// Retries L1 deletes that failed after eviction. Skips a blob that has
    /// any chunk in L1 again (fetched back, or brought back chunk by chunk
    /// and then partly punched): its L1 file is in use then. A committed
    /// fetch also drops the blob from the list, since it replaced the file.
    fn retry_evict_deletes(&self) {
        let ids: Vec<BlobId> = lock(&self.evict_retry).iter().copied().collect();
        for id in ids {
            let Some(_claim) = self.try_claim(id) else {
                continue;
            };
            if !self.repair_one(id) {
                // The flags are unknown: keep the L1 file.
                continue;
            }
            // `in_l1` alone is not enough: a partly punched blob has it
            // false too, and its L1 file may hold dirty chunks.
            let stale = match self.meta.chunks(id) {
                Ok(map) => !map.l1.any() && !map.dirty.any(),
                Err(Error::NotFound) => true,
                Err(e) => {
                    warn!("tier: blob state of {id}: {e}");
                    continue;
                }
            };
            if stale {
                // A writer may write into the file (it marks a chunk dirty
                // first): keep it for a later pass.
                if self.open_count(id).writers > 0 {
                    continue;
                }
                // Open states drop the file before their next use, so no
                // writable state hands the deleted file to a writer.
                self.bump_evicted(id);
                if let Err(e) = self.l1.delete(id) {
                    warn!("tier: retry of L1 delete of {id} failed: {e}");
                    continue;
                }
                debug!("tier: retried L1 delete of {id}");
            }
            lock(&self.evict_retry).remove(&id);
        }
    }
}

/// The size of a copy on write in `Tier::cow_inflight`, taken back when
/// dropped (after the copy is committed or discarded, or on an early error).
struct CowInflight<'a> {
    tier: &'a Tier,
    bytes: u64,
}

impl<'a> CowInflight<'a> {
    /// Adds `bytes`. The caller holds `reserving` and its check passed.
    fn new(tier: &'a Tier, bytes: u64) -> Self {
        tier.cow_inflight.fetch_add(bytes, Ordering::SeqCst);
        CowInflight { tier, bytes }
    }
}

impl Drop for CowInflight<'_> {
    fn drop(&mut self) {
        self.tier
            .cow_inflight
            .fetch_sub(self.bytes, Ordering::SeqCst);
    }
}

/// Clears `cow_running` and wakes waiting writers when dropped, also when
/// copy on write panics.
struct CowRunning<'a>(&'a StateCell);

impl Drop for CowRunning<'_> {
    fn drop(&mut self) {
        lock(&self.0.st).cow_running = false;
        self.0.cow_done.notify_all();
    }
}

/// An open file. Dropping it is the release.
pub struct Handle {
    tier: Arc<Tier>,
    state: SharedState,
    ino: Option<Ino>,
    write: bool,
    /// The handle counts as a writer of its blob (`FileState::writers`
    /// and the open counts). Set once, under the state lock, by the first
    /// operation that needs write access (`Handle::register_writer`), and
    /// never cleared: the release reads it to undo the registration.
    writer: AtomicBool,
    /// Last `record_access` by this handle.
    last_access: Mutex<Instant>,
    /// The runs of this handle's reads, for the read cache.
    seq: Mutex<SeqTrack>,
    /// The handle's number in the trace; 0 if it is not traced.
    trace_id: u64,
}

impl Handle {
    /// Locks the state and makes sure it has a file that serves this kind
    /// of access: a writable L1 file for writes, else L1 if it has the blob,
    /// else L2. A writer's fetch into L1 runs without the state lock.
    fn ready(&self, write: bool) -> Result<MutexGuard<'_, FileState>> {
        let tier = &*self.tier;
        // Waits for an eviction window do not count as attempts.
        let mut attempts = 0;
        while attempts < 4 {
            attempts += 1;
            let mut st = lock(&self.state.st);
            if st.file.is_some() && (st.writable || !write) {
                if !st.l1_evicted() {
                    return Ok(st);
                }
                // The blob was evicted since this state opened its L1 file.
                // The file may be deleted already: open the blob again from
                // its current layer.
                debug!("tier: handle of {} leaves its evicted L1 copy", st.id);
                st.drop_l1_file();
            }
            let id = st.id;
            tier.repair_one(id);
            let gen = tier.fetch_gen.load(Ordering::SeqCst);
            // Before the layer check: an eviction after it bumps the
            // counter, one before it shows in in_l1.
            let watch = tier.evict_watch(id);
            let bs = tier.meta.blob(id)?;
            if !bs.in_l1 {
                // Some chunks were punched out of L1 (second eviction
                // stage): the L1 file serves the others, L2 the rest, and a
                // write brings back the chunks it touches.
                if let Some(cell) = tier.partial_cell(id)? {
                    match tier.l1.open(id, write) {
                        Ok(f) => {
                            let wrapped = tier.wrap_l1(id, Arc::from(f))?;
                            debug_assert!(Arc::ptr_eq(&wrapped.1, &cell));
                            st.set_l1_file(wrapped, write, watch);
                            return Ok(st);
                        }
                        // Evicted meanwhile: check again.
                        Err(Error::NotFound) => continue,
                        Err(e) => return Err(e),
                    }
                }
            }
            if !write && !bs.in_l1 && tier.non_fetch_claim_held(id) {
                // Maybe an eviction in its window: it may still undo the
                // flip because a writer wrote to the L1 copy, and then L2
                // holds older bytes. Wait for the claim to end and check
                // again (see the crate docs on eviction of open blobs).
                drop(st);
                tier.wait_claim_for_read(id);
                attempts -= 1;
                continue;
            }
            if write && !bs.in_l1 {
                drop(st);
                if let Err(e) = tier.ensure_l1(id) {
                    // `share` or `refresh_ino` may have repointed the state
                    // meanwhile (and the old blob is gone): try the new one.
                    if lock(&self.state.st).id == id {
                        return Err(e);
                    }
                }
                // Relock and check again: the state may have moved on.
                continue;
            }
            if bs.in_l1 {
                match tier.open_l1(id, write, bs.size) {
                    Ok(f) => st.set_l1_file(tier.wrap_l1(id, f)?, write, watch),
                    // Evicted between the layer check and the open: check
                    // again.
                    Err(Error::NotFound) => continue,
                    Err(e) => return Err(e),
                }
            } else {
                st.file = Some(tier.open_l2_for_handle(id)?);
                st.layer = Layer::L2;
                st.writable = false;
                st.evict_watch = None;
                st.l2_last_write = Some(bs.last_write);
                st.l2_seen_gen = gen;
            }
            return Ok(st);
        }
        Err(Error::Other("blob kept changing while opening".into()))
    }

    /// Reads up to `buf.len()` bytes at `off`. Returns fewer only at the end
    /// of the file. The state lock is not held during the read itself, so
    /// handles of one inode read in parallel.
    ///
    /// A read from L1 costs one atomic load on top of the read: the check
    /// of the blob's eviction counter. After an eviction the handle drops
    /// its L1 file and goes on from L2.
    ///
    /// A handle whose blob is not in L1 reads through the shared fetch of
    /// the blob if there is one (see `Tier::read_through`): the chunks it
    /// needs are copied from L2 into the fetch's temporary blob in L1 and
    /// served from there. Without a fetch, the read counts toward the
    /// blob's read episodes, which may admit the blob and start a fetch;
    /// otherwise it is served from L2 directly.
    pub fn read_at(&self, buf: &mut [u8], off: u64) -> Result<usize> {
        let mut direct = false;
        loop {
            let (file, id, on_l2, cell) = {
                let mut st = self.ready(false)?;
                if st.layer == Layer::L2 && !self.tier.maybe_switch_to_l1(&mut st)? {
                    let id = st.id;
                    drop(st);
                    self.tier.wait_claim_for_read(id);
                    continue;
                }
                let file = st.file.clone().ok_or(Error::NotFound)?;
                (file, st.id, st.layer == Layer::L2, st.chunks.clone())
            };
            if !on_l2 {
                let n = file.read_at(buf, off)?;
                self.trace_read(id, off, n, false, None);
                self.after_read(id, Layer::L1, off, n, None);
                if let Some(cell) = &cell {
                    self.cache_after_read(id, cell, off, n, None);
                }
                return Ok(n);
            }
            match self.tier.read_through(id, &*file, buf, off, direct)? {
                Some(r) => {
                    self.trace_read(id, off, r.n, r.layer == Layer::L2, r.rule);
                    self.after_read(id, r.layer, off, r.n, r.rule);
                    if !r.fetched && r.n > 0 && self.tier.cache_on() {
                        if let Ok(cell) = self.tier.chunk_cell(id) {
                            self.cache_after_read(id, &cell, off, r.n, r.rule);
                        }
                    }
                    return Ok(r.n);
                }
                // The fetch ended: look for the L1 copy once, then read L2
                // directly.
                None => direct = true,
            }
        }
    }

    /// Sends a read of `n` bytes to the trace, if there is one.
    fn trace_read(&self, id: BlobId, off: u64, n: usize, l2: bool, rule: Option<RuleLabel>) {
        if n == 0 || self.trace_id == 0 {
            return;
        }
        if let Some(t) = self.tier.trace.get() {
            t.read(self.trace_id, id, off, n as u64, l2, rule);
        }
    }

    /// The read cache's part of a read of `n` bytes at `off` of blob `id`
    /// (`Tier::cache_note`): the handle's run of reads, then hits, misses
    /// and the fills they earn. One atomic check for a blob whole in L1
    /// without cached chunks.
    fn cache_after_read(
        &self,
        id: BlobId,
        cell: &ChunkCell,
        off: u64,
        n: usize,
        rule: Option<RuleLabel>,
    ) {
        if n == 0
            || !self.tier.cache_on()
            || (cell.holes.load(Ordering::SeqCst) == 0 && !cell.cached.load(Ordering::SeqCst))
        {
            return;
        }
        let now = self.tier.episode_now();
        let access = lock(&self.seq).note(off, n as u64, now, || self.tier.next_run());
        let (outran, hit) = self.tier.cache_note(id, cell, off, n as u64, access, rule);
        if outran.is_some() || hit {
            lock(&self.seq).feedback(access.run, outran, hit, now);
        }
    }

    /// Metrics and the throttled `record_access` of a read. `rule` is set
    /// for reads the coverage tracker does not cover.
    fn after_read(&self, id: BlobId, layer: Layer, off: u64, n: usize, rule: Option<RuleLabel>) {
        if let Some(m) = self.tier.metrics.as_deref() {
            match rule {
                Some(r) => m.read_with_rule(r, layer, n as u64),
                None => m.read_at(id, layer, off, n as u64),
            }
        }
        let due = {
            let mut last = lock(&self.last_access);
            let due = last.elapsed() >= ACCESS_INTERVAL;
            if due {
                *last = Instant::now();
            }
            due
        };
        if due {
            if let Err(e) = self.tier.meta.record_access(id, SystemTime::now()) {
                warn!("tier: record_access of {id} failed: {e}");
            }
        }
    }

    /// Shared part of `write_at` and `set_len`: copy on write if needed,
    /// mark dirty before the data reaches L1, run `op`, record the write
    /// with the size `op` returns. The `refs` check and `op` run under one
    /// state lock. Orphans are deleted after the state lock is released.
    ///
    /// The `refs` check runs on every write, not only the first. The engine
    /// is not told about every new sharer (only through `share`), so a cached
    /// "not shared" flag could let a writer modify a copy in place. One
    /// indexed metadata read per write is the price of staying correct.
    ///
    /// The write touches the bytes `start..end` and, for a truncation, sets
    /// the length to `new_len`. Before anything is locked, a write that
    /// needs L1 space waits for it (`Tier::wait_for_write_space`), punched
    /// chunks it touches come back (`Tier::prefill`), and a truncation
    /// takes the hold of the blob's cell against fills
    /// (`ChunkCell::hold_resize`): waits for fills or for another length
    /// change happen without the state lock, so they hold up this write
    /// only, not the other handles of the file.
    fn modify(
        &self,
        start: u64,
        end: u64,
        new_len: Option<u64>,
        op: impl FnOnce(&dyn BlobFile) -> Result<u64>,
    ) -> Result<BlobId> {
        if !self.write {
            return Err(Error::Invalid("handle not opened for writing".into()));
        }
        self.ready_to_write()?;
        let id = self.blob_id();
        // Held until the data is in L1.
        let _space = self.tier.wait_for_write_space(id, start, end)?;
        let mut op = Some(op);
        let mut orphaned = Vec::new();
        let mut written = id;
        let r = loop {
            // Again for a blob that `share` or `refresh_ino` put in place
            // meanwhile: brought into L1 before the resize hold is taken.
            if let Err(e) = self.ready_to_write() {
                break Err(e);
            }
            let id = self.blob_id();
            // Punched chunks come back from L2 without the state lock.
            if let Err(e) = self.tier.prefill(id, start, end, new_len) {
                break Err(e);
            }
            let hold = match new_len {
                Some(_) => {
                    let cell = lock(&self.tier.chunks).get(&id).cloned();
                    cell.map(|c| c.hold_resize())
                }
                None => None,
            };
            match self.modify_inner(
                start,
                end,
                new_len,
                &mut op,
                hold,
                &mut orphaned,
                &mut written,
            ) {
                Ok(None) => break Ok(written),
                Ok(Some(cell)) => {
                    // A length change holds the cell or waits for it.
                    if new_len.is_none() {
                        cell.wait_resizes();
                    }
                }
                Err(e) => break Err(e),
            }
        };
        self.tier.delete_blobs(&orphaned);
        r
    }

    /// Brings the blob of a handle opened for writing into L1 and gives its
    /// state a writable L1 file: what the open of a writer did before the
    /// open became lazy (see `Tier::attach`). The first operation that
    /// changes data runs it before anything else (`modify`, before its
    /// space wait and again at the start of every attempt, and
    /// `make_private` of a shared blob), so the rest of the write path
    /// starts from the state it always had. A whole fetch (`ensure_l1`)
    /// runs without the state lock and before a truncation takes its
    /// resize hold, which `fill_l1` under the blob's claim would wait for.
    /// A blob with punched chunks needs no fetch here: the state opens its
    /// L1 file, and the write brings back the chunks it touches. Once the
    /// state has a writable L1 file, this is one lock and two checks.
    ///
    /// It registers the handle as a writer first (`register_writer`),
    /// before the layer check, as the open of a writer did. From then on
    /// the blob stays in L1 until the handle is closed. `share` and
    /// `refresh_ino` may repoint the state afterwards; the next attempt of
    /// `modify` brings the new blob in.
    fn ready_to_write(&self) -> Result<()> {
        self.register_writer();
        drop(self.ready(true)?);
        Ok(())
    }

    /// Counts the handle as a writer of its blob, once. Until then a
    /// handle opened for writing is a reader for the evictor and the
    /// uploads. Runs before every layer check of the write path, in the
    /// order the open of a writer had: registered first, then `ready`
    /// compares the eviction watch and reads `in_l1`. An eviction whose
    /// re-check comes after the registration undoes itself; one whose
    /// re-check came before it bumped the counter or cleared `in_l1`
    /// already, and `ready` sees that (see the crate docs on eviction of
    /// open blobs). The registration moves with the state's blob
    /// (`repoint`, copy on write), like the open counts.
    fn register_writer(&self) {
        if self.writer.load(Ordering::SeqCst) {
            return;
        }
        let mut st = lock(&self.state.st);
        if !self.writer.swap(true, Ordering::SeqCst) {
            st.writers += 1;
            self.tier.register(st.id, 0, 1);
        }
    }

    /// Locks the state with a writable L1 file whose blob no other inode
    /// shares, copying on write first if needed.
    fn private_state(
        &self,
        orphaned: &mut Vec<BlobId>,
    ) -> Result<(MutexGuard<'_, FileState>, Arc<dyn BlobFile>)> {
        let tier = &*self.tier;
        let meta = &tier.meta;
        let mut attempts = 0;
        loop {
            let mut st = self.ready(true)?;
            if st.cow_running {
                // Another writer of this inode copies right now. Wait for it
                // and check again instead of copying the blob a second time.
                while st.cow_running {
                    st = self
                        .state
                        .cow_done
                        .wait(st)
                        .unwrap_or_else(|e| e.into_inner());
                }
                continue;
            }
            let bs = meta.blob(st.id)?;
            let file = st.file.clone().ok_or(Error::NotFound)?;
            if bs.refs > 1 {
                let Some(ino) = self.ino else {
                    warn!(
                        "tier: write to shared blob {} through a handle without inode",
                        st.id
                    );
                    return Err(Error::Unsupported);
                };
                attempts += 1;
                if attempts > COW_ATTEMPTS {
                    return Err(Error::Other(
                        "blob kept changing during copy on write".into(),
                    ));
                }
                let (old, gen) = (st.id, st.gen);
                st.cow_running = true;
                drop(st);
                let running = CowRunning(&self.state);
                let r = tier.copy_on_write(self, ino, old, gen, bs.last_write, file, orphaned);
                drop(running);
                r?;
                continue;
            }
            return Ok((st, file));
        }
    }

    /// Makes the file private (copy on write if its blob is shared) without
    /// writing anything. Returns the blob that backs the file afterwards.
    /// Another inode may share the blob again later (a whole-file copy).
    ///
    /// A blob that no other inode uses is already private: then this reads
    /// the metadata only and leaves the blob where it is, also in L2. Only
    /// a copy on write brings the blob into L1 first.
    ///
    /// The handle counts as a writer from here on (`register_writer`):
    /// `fallocate` calls this before it reserves, and a blob in L1 with a
    /// reservation stays there while the handle is open, as it did when
    /// every handle opened for writing registered at its open.
    pub fn make_private(&self) -> Result<BlobId> {
        if !self.write {
            return Err(Error::Invalid("handle not opened for writing".into()));
        }
        self.register_writer();
        {
            let st = lock(&self.state.st);
            if !st.cow_running && self.tier.meta.blob(st.id)?.refs <= 1 {
                return Ok(st.id);
            }
        }
        self.ready_to_write()?;
        let mut orphaned = Vec::new();
        let r = self.private_state(&mut orphaned).map(|(st, _)| st.id);
        self.tier.delete_blobs(&orphaned);
        r
    }

    /// The part of `modify` under the state lock. Runs `op` (taken out of
    /// its option), sets `written` to the blob it ran on and returns
    /// `None`, or returns the cell of the blob without running it if
    /// `begin_write` asks to start over (`Begin::Retry`).
    #[allow(clippy::too_many_arguments)]
    fn modify_inner<F: FnOnce(&dyn BlobFile) -> Result<u64>>(
        &self,
        start: u64,
        end: u64,
        new_len: Option<u64>,
        op: &mut Option<F>,
        hold: Option<chunked::ResizeHold>,
        orphaned: &mut Vec<BlobId>,
        written: &mut BlobId,
    ) -> Result<Option<Arc<ChunkCell>>> {
        let tier = &*self.tier;
        let (mut st, file) = self.private_state(orphaned)?;
        let cell = match st.chunks.clone() {
            Some(c) => c,
            None => tier.chunk_cell(st.id)?,
        };
        // Brings the touched chunks into L1 and marks them dirty (persisted
        // first if that changed anything), see the crate docs on chunks.
        let mark = match tier.begin_write(&cell, &*file, start, end, new_len, hold)? {
            chunked::Begin::Ready(m) => m,
            chunked::Begin::Retry => return Ok(Some(cell)),
        };
        let op = op
            .take()
            .ok_or_else(|| Error::Other("write ran twice".into()))?;
        st.gen += 1;
        match op(&*file) {
            Ok(size) => {
                mark.finish(size)?;
                *written = st.id;
                if let Some(m) = &tier.metrics {
                    let id = st.id;
                    m.l1_resident(id, size, || tier.rule_of(m, id));
                }
                Ok(None)
            }
            Err(e) => {
                // The op may have changed the length partway.
                match file.len() {
                    Ok(len) => {
                        if let Err(e2) = mark.fix_up(len) {
                            warn!("tier: size fix-up of {} failed: {e2}", st.id);
                        }
                    }
                    Err(e2) => warn!("tier: length of {} unknown: {e2}", st.id),
                }
                Err(e)
            }
        }
    }

    /// Writes all of `buf` at `off` into L1.
    pub fn write_at(&self, buf: &[u8], off: u64) -> Result<()> {
        if buf.is_empty() {
            return if self.write {
                Ok(())
            } else {
                Err(Error::Invalid("handle not opened for writing".into()))
            };
        }
        let end = off.checked_add(buf.len() as u64).ok_or(Error::FileTooBig)?;
        if end > MAX_FILE_SIZE {
            return Err(Error::FileTooBig);
        }
        let id = self.modify(off, end, None, |f| {
            f.write_at(buf, off)?;
            // The file length, not a cached size: other states (a handle
            // opened by blob id) may have grown the blob too.
            Ok(f.len()?.max(end))
        })?;
        if self.trace_id != 0 {
            if let Some(t) = self.tier.trace.get() {
                t.write(self.trace_id, id, off, buf.len() as u64);
            }
        }
        Ok(())
    }

    /// Truncates or extends the file to `len`. A reservation of the blob
    /// beyond `len` is cut down to `len`. `Error::FileTooBig` beyond
    /// `MAX_FILE_SIZE`.
    ///
    /// A truncation to the current length changes nothing
    /// (`Tier::keep_blob_len`): it does not bring the blob into L1, marks
    /// no chunk dirty and records no write, so nothing is uploaded again.
    pub fn set_len(&self, len: u64) -> Result<()> {
        if len > MAX_FILE_SIZE {
            return Err(Error::FileTooBig);
        }
        if !self.write {
            return Err(Error::Invalid("handle not opened for writing".into()));
        }
        // An error of the check (the blob row may be gone after a
        // concurrent share or copy on write) takes the full path.
        let id = self.blob_id();
        match self.tier.keep_blob_len(id, len) {
            Ok(true) => return Ok(()),
            Ok(false) => {}
            Err(e) => debug!("tier: length check of blob {id}: {e}, taking the full path"),
        }
        let id = self.modify(len, len, Some(len), |f| {
            f.set_len(len)?;
            Ok(len)
        })?;
        if self.trace_id != 0 {
            if let Some(t) = self.tier.trace.get() {
                t.truncate(self.trace_id, id, len);
            }
        }
        self.tier.clamp_reservation(self.blob_id(), len);
        Ok(())
    }

    /// Flushes the file to stable storage: its L1 data, then the metadata
    /// of its writes (size and chunk bits), which most commits leave to a
    /// later sync of the database (see the metadata docs on durability).
    /// Bits that a failed commit left unsaved are written first; if that
    /// fails again, so does the sync (`EIO`). Without a change since the
    /// last durable commit the metadata step costs nothing.
    pub fn sync(&self) -> Result<()> {
        let (file, id) = {
            let st = lock(&self.state.st);
            (st.file.clone(), st.id)
        };
        if let Some(f) = file {
            f.sync()?;
        }
        if !self.tier.save_cell(id) {
            warn!("tier: sync of blob {id} failed, its chunk state is unsaved");
            return Err(Error::Io(std::io::Error::from_raw_os_error(libc::EIO)));
        }
        // Uploads of the file that wait for a sync point get it now. Its
        // failure does not fail the `fsync`: L1 has the data on disk, and
        // the slots are uploaded again.
        if let Err(e) = self.tier.sync_point(id, tierfs_metrics::SyncReason::Fsync) {
            warn!("tier: sync point of blob {id} failed: {e}");
        }
        self.tier.meta.make_durable()
    }

    /// The blob currently backing this handle (changes on copy on write,
    /// `share` and `refresh_ino`).
    pub fn blob_id(&self) -> BlobId {
        lock(&self.state.st).id
    }

    /// First half of the release: detaches from the state and the open
    /// counts. Returns a blob to delete now.
    fn release_state(&self) -> Option<BlobId> {
        let mut st = lock(&self.state.st);
        st.handles = st.handles.saturating_sub(1);
        // A handle that never needed write access never counted as a
        // writer.
        let writer = self.writer.load(Ordering::SeqCst);
        if writer {
            st.writers = st.writers.saturating_sub(1);
        }
        let id = st.id;
        self.tier.unregister(id, 1, u32::from(writer)).then_some(id)
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        if self.trace_id != 0 {
            if let Some(t) = self.tier.trace.get() {
                t.close_handle(self.trace_id);
            }
        }
        let delete = self.release_state();
        if let Some(ino) = self.ino {
            self.tier.release_file(ino);
        }
        if self.write {
            // Its writes may have allocated reserved space.
            self.tier.invalidate_outstanding();
        }
        if let Some(id) = delete {
            self.tier.delete_now(id);
        }
    }
}

#[cfg(test)]
mod tests;
