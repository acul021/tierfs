//! The chunk state of blobs in memory, and the parts of the engine that
//! work on single chunks: the write path's marking and refilling, reads
//! that span L1 and L2, the uploads of the slots of single chunks, the
//! sync points, and the second eviction stage that punches uploaded chunks
//! out of L1. See the crate docs ("Chunks") for the model and the lock
//! order.

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};
use std::thread::ThreadId;
use std::time::{Duration, Instant, SystemTime};

use log::{debug, error, info, warn};
use tierfs_core::{
    slot_count, Bits, BlobFile, BlobId, BlobStore, ChunkMap, Error, LayerUpdate, Result,
    CHUNK_ALIGN, SLOT_SIZE,
};

use crate::{lock, Claim, Tier, COPY_BUF};
use tierfs_metrics::{Metrics, Refill, SyncReason};

/// Most chunk cells kept without a user before the table is pruned.
const CELL_PRUNE_AT: usize = 1024;

/// What only memory knows about a chunk.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ChunkMem {
    /// Set to a new value of the cell's counter (`ChunkState::next_gen`)
    /// after every write that touched the chunk, on a resize that touched
    /// it, and when the chunk is created. An upload marks the chunk clean
    /// only if the value is the one it saw before it read the chunk. The
    /// values never repeat within a cell, also not for a chunk that a
    /// shrink removed and a growth created again.
    pub(crate) gen: u64,
    /// Writes between their marking and their end (`WriteMark`).
    pub(crate) writing: u32,
    /// A thread copies the chunk from L2 into L1 right now.
    pub(crate) filling: bool,
    /// Last write of the chunk. `None`: not written since the cell was
    /// loaded; the blob's `last_write` stands in.
    pub(crate) last_write: Option<Instant>,
    /// Upload sequence number, for the order of the second eviction stage
    /// (oldest upload first). 0: uploaded before the cell was loaded.
    pub(crate) uploaded: u64,
}

/// What a cell knows about the uploads since its last sync point.
pub(crate) struct Unsynced {
    /// The L2 file the uploads wrote into. The sync point syncs it. Kept
    /// while slots wait for a sync: no whole-blob upload replaces an L2
    /// blob that chunk uploads write into (`ChunkState::l2_blob`), and a
    /// delete drops the cell.
    pub(crate) l2: Option<Arc<dyn BlobFile>>,
    /// Bytes written since the last sync point.
    pub(crate) bytes: u64,
    /// The first upload since the last sync point.
    pub(crate) since: Option<Instant>,
}

/// The state of a cell that a sync point for room (`sync_for_room`) left
/// behind without making a chunk clean: the generation counter (a write
/// moves it), the bytes uploaded since the last sync of L2 and the number
/// of uploaded slots that wait for a sync point (an upload changes them).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct RoomMark(u64, u64, u64);

impl RoomMark {
    fn of(st: &ChunkState) -> Self {
        RoomMark(st.next_gen, st.unsynced.bytes, st.touched.count_ones())
    }
}

pub(crate) struct ChunkState {
    pub(crate) map: ChunkMap,
    pub(crate) mem: Vec<ChunkMem>,
    /// The last generation handed out to a chunk of this cell.
    pub(crate) next_gen: u64,
    /// L2 has a committed blob of this id that chunk uploads write into in
    /// place. Set when a chunk upload created one, and whenever a chunk has
    /// its `l2` bit. It does not follow the `l2` bits alone: a chunk upload
    /// that raced a write creates the L2 blob and leaves every bit clear,
    /// and the next chunk upload must not create (and replace) it again.
    pub(crate) l2_blob: bool,
    /// Fills in progress: copies of chunks from L2 into L1 (`fill_chunks`,
    /// and the refills of `begin_write` that change no length). They run
    /// without the cell lock, and the fills of `prefill` and `fill_l1`
    /// without the inode's state lock as well.
    pub(crate) fills: u32,
    /// A length change (a truncation) holds the cell (`ResizeHold`): no
    /// fill runs meanwhile. A shrink under a running fill would have the
    /// fill write stale bytes past the new end, and a shrink and regrow
    /// would drop the fill's `filling` marks, so a write into the regrown
    /// chunk would not wait for it and the fill would then overwrite it.
    pub(crate) resizing: bool,
    /// Length changes that wait for the fills to end. New fills wait for
    /// them, so a stream of fills cannot starve a truncation.
    pub(crate) resize_waiting: u32,
    /// The thread that holds the cell for a length change. Its own fills
    /// (a truncation that brings the blob into L1 before it locks the
    /// inode state) do not wait for its hold: they run before its length
    /// change, never under it.
    pub(crate) resize_owner: Option<ThreadId>,
    /// One bit per slot: the slots of dirty chunks that an upload still
    /// has to take (written since their last upload). Every slot of a
    /// chunk that was dirty or unchecked when the cell was loaded, or that
    /// a whole-blob change made dirty: nothing says which of its slots
    /// differ from L2. A write marks the slots it touched when it ends;
    /// an upload clears them when it takes them, before it reads L1. The
    /// bits of clean chunks are clear, except for unchecked chunks.
    pub(crate) dirty_slots: Bits,
    /// One bit per slot: uploaded since the last sync point that made its
    /// chunk clean (written to L2, or found to be zeros), with the `data`
    /// bit it gets then in `pend`.
    pub(crate) touched: Bits,
    pub(crate) pend: Bits,
    /// The last write of each slot of a chunk written since the cell was
    /// loaded, in milliseconds since `ChunkCell::epoch` (`ChunkCell::ms`;
    /// 0: not written since the load). Only for chunks that are dirty.
    pub(crate) slot_ms: HashMap<u64, Box<[u32]>>,
    /// Uploads since the last sync point.
    pub(crate) unsynced: Unsynced,
    /// The length the engine last gave the L2 blob (`None`: unknown). A
    /// sync point sets it to the blob's length first if it differs.
    pub(crate) l2_len: Option<u64>,
    /// Bytes `start..end` that a shrink took off the blob while L2 may
    /// still hold data there (the L2 blob was not cut to the shorter length
    /// yet). Slots of zeros there after a regrowth are punched in L2 when
    /// they are uploaded, so L2 does not keep the old bytes. Cut down when
    /// the L2 blob gets a shorter length.
    pub(crate) stale: Option<(u64, u64)>,
}

impl ChunkState {
    /// Fits `mem` and the slot bits to the chunks of `map`. New chunks get
    /// a fresh generation, new slots are dirty (an upload takes them,
    /// which for holes writes nothing), and the times of chunks that are
    /// gone go.
    fn fit_mem(&mut self) {
        let n = self.map.count() as usize;
        let old = self.mem.len();
        self.mem.resize(n, ChunkMem::default());
        for i in old..n {
            self.bump_gen(i as u64);
        }
        let slots = slot_count(self.map.size);
        self.dirty_slots.resize(slots, true);
        self.touched.resize(slots, false);
        self.pend.resize(slots, false);
        self.slot_ms.retain(|&k, _| k < n as u64);
    }

    /// Chunk `k` may become clean at a sync point: it is dirty and in L1,
    /// no write is in progress, no slot of it waits for an upload, and an
    /// unchecked chunk had every slot uploaded.
    pub(crate) fn cleanable(&self, k: u64) -> bool {
        let (a, b) = self.map.chunk_slots(k);
        k < self.map.count()
            && self.map.dirty.get(k)
            && self.map.l1.get(k)
            && self.mem[k as usize].writing == 0
            && !self.dirty_slots.any_in(a, b)
            && (!self.map.unchecked.get(k) || self.touched.all_in(a, b))
    }

    /// A sync point would make a chunk clean that no upload since the last
    /// one touched: a dirty chunk of a blob that chunk uploads write into,
    /// with no slot to upload (the chunk that held the old end of a
    /// growth, say). It needs the L2 blob's length, no data.
    pub(crate) fn cleanable_unsynced(&self) -> bool {
        self.l2_blob && self.map.is_dirty() && (0..self.map.count()).any(|k| self.cleanable(k))
    }

    /// Every dirty chunk may become clean: nothing waits for an upload.
    fn complete(&self) -> bool {
        (0..self.map.count()).all(|k| !self.map.dirty.get(k) || self.cleanable(k))
    }

    /// Marks every slot of chunk `k` dirty (nothing says which of them
    /// differ from L2).
    fn dirty_all_slots(&mut self, k: u64) {
        let (a, b) = self.map.chunk_slots(k);
        self.dirty_slots.set_range(a, b, true);
    }

    /// Marks the slots of the bytes `start..end` dirty, written at `ms`.
    fn mark_written(&mut self, start: u64, end: u64, ms: u32) {
        let slots = slot_count(self.map.size);
        let end_slot = end.div_ceil(SLOT_SIZE).min(slots);
        let g = self.map.geometry;
        for s in start / SLOT_SIZE..end_slot {
            self.dirty_slots.set(s, true);
            let k = g.index(s * SLOT_SIZE);
            let (a, b) = g.slots(k);
            let t = self
                .slot_ms
                .entry(k)
                .or_insert_with(|| vec![0; (b - a) as usize].into_boxed_slice());
            if let Some(x) = t.get_mut((s - a) as usize) {
                *x = ms;
            }
        }
    }

    /// Gives chunk `i` a generation that no chunk of the cell had before.
    fn bump_gen(&mut self, i: u64) {
        self.next_gen += 1;
        let g = self.next_gen;
        if let Some(m) = self.mem.get_mut(i as usize) {
            m.gen = g;
        }
    }
}

/// The chunk state of one blob, shared by everyone who works on it.
///
/// The cell is the only writer of the blob's chunk bits while the engine
/// runs. `st` is held across the metadata call that persists a change, so
/// memory and metadata change together, and every change goes through it:
/// those of single chunks and the whole-blob ones (`Tier::change_cell`).
/// Memory therefore has the truth, and the metadata has the same bits
/// unless the cell is `unsaved`.
pub(crate) struct ChunkCell {
    pub(crate) id: BlobId,
    pub(crate) st: Mutex<ChunkState>,
    /// Signalled when a chunk's `filling` ends, and when a length change
    /// lets go of the cell.
    pub(crate) cv: Condvar,
    /// Chunks not in L1. Reads take the plain L1 path while it is 0.
    pub(crate) holes: AtomicU64,
    /// Reads of the blob's L1 file hold it shared; punching holds it
    /// exclusively, so a punch never lands between a read's choice of L1
    /// and its read.
    pub(crate) punch: RwLock<()>,
    /// Reads that take chunks from L2 (a `MixedFile`, or the `L2File` of a
    /// handle that reads the blob from L2) hold it shared; a chunk upload
    /// that changes L2 bytes a read may take holds it exclusively while it
    /// changes them (not while it syncs), so no read sees a mix of the old
    /// and the new bytes: when it rewrites a chunk with the `l2` bit in
    /// place, or changes the length of the L2 blob and that rewrites the
    /// encrypted tail inside such a chunk. Reads of L1 alone and other
    /// uploads do not take it. New reads wait while an upload waits for
    /// it, so a stream of reads cannot starve the upload.
    pub(crate) rewrite: parking_lot::RwLock<()>,
    /// The blob's `last_write` when the cell was loaded, for chunks without
    /// a write since.
    pub(crate) loaded_last_write: SystemTime,
    /// An upload worker runs `upload_chunks` for this blob. Others skip it,
    /// so the chunks of one blob are uploaded by one worker at a time.
    uploading: AtomicBool,
    /// A persist of the bits failed while memory had the truth (the end of
    /// a write, a failed upload, a failed whole-blob change): the metadata
    /// may differ from memory, for example lack dirty bits or the size that
    /// memory has. Changed under `st`. While set, the next persist writes
    /// the whole map (`persist_unsaved`, every upload pass), no chunk is
    /// uploaded, eviction skips the blob, and the cell is not pruned.
    /// Memory is never more dirty than the metadata without this flag.
    pub(crate) unsaved: AtomicBool,
    /// Slots were uploaded and wait for a sync point (`ChunkState::touched`
    /// has bits). Changed under `st`; read without it by the pruning of
    /// the cell table, which keeps such a cell, and by the passes that
    /// look for cells to sync.
    pub(crate) pending: AtomicBool,
    /// The last chunk upload pass of the blob (`upload_chunks`) was one of
    /// an `upload_early` rule: its chunks count in
    /// `chunks_uploaded_early_total` when they become clean. Set on every
    /// pass, so a blob that moved out of the rule stops counting.
    pub(crate) early: AtomicBool,
    /// A sync point made the blob clean while a writer was registered,
    /// and the blob was not counted in `upload_blobs_total` since: the
    /// close of the last writer counts it if it is still clean, else the
    /// next sync point without a writer does. One count per blob that
    /// writers left clean. A change that makes a chunk dirty again clears
    /// it: the blob then counts only after it becomes clean again (a sync
    /// point sets the flag anew, a whole-blob upload counts the blob
    /// itself), and a stale flag cannot count it a second time.
    pub(crate) uncounted: AtomicBool,
    /// The time the per-slot write times count from (`ChunkCell::ms`).
    pub(crate) epoch: Instant,
    /// The read cache may have chunks of the blob (set when a fill took
    /// some, or when the cell was loaded while it had some; cleared when
    /// the blob left L1). While it is clear and every chunk is in L1, a
    /// read skips the read cache.
    pub(crate) cached: AtomicBool,
}

impl ChunkCell {
    pub(crate) fn lock(&self) -> MutexGuard<'_, ChunkState> {
        lock(&self.st)
    }

    /// `t` in milliseconds since `epoch`, wrapping after about 49 days,
    /// never 0 (which means "not written since the load"). A wrapped time
    /// makes an old write look new: its slot waits for `chunk_quiet` once
    /// more, which is harmless.
    pub(crate) fn ms(&self, t: Instant) -> u32 {
        let ms = t.saturating_duration_since(self.epoch).as_millis() as u32;
        ms.max(1)
    }

    pub(crate) fn set_holes(&self, st: &ChunkState) {
        self.holes.store(st.map.holes(), Ordering::SeqCst);
    }

    /// Waits until no fill and no other length change runs, then holds the
    /// cell for a length change until the returned value is dropped (see
    /// `ChunkState::resizing`). The caller must not hold the inode's state
    /// lock: the holder of a running length change may wait for it.
    pub(crate) fn hold_resize(self: &Arc<Self>) -> ResizeHold {
        let mut st = self.lock();
        st.resize_waiting += 1;
        while st.resizing || st.fills > 0 {
            st = self.cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
        st.resize_waiting -= 1;
        st.resizing = true;
        st.resize_owner = Some(std::thread::current().id());
        ResizeHold(Arc::clone(self))
    }

    /// `hold_resize` for a caller that holds the inode's state lock: waits
    /// for the running fills (they never take that lock), but not for
    /// another length change, whose holder may wait for the state lock.
    /// `None` if another length change holds the cell or waits for it.
    fn hold_resize_locked(self: &Arc<Self>) -> Option<ResizeHold> {
        let mut st = self.lock();
        if st.resizing || st.resize_waiting > 0 {
            return None;
        }
        st.resize_waiting += 1;
        while st.fills > 0 && !st.resizing {
            st = self.cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
        st.resize_waiting -= 1;
        if st.resizing {
            // Another length change got the cell first.
            drop(st);
            self.cv.notify_all();
            return None;
        }
        st.resizing = true;
        st.resize_owner = Some(std::thread::current().id());
        Some(ResizeHold(Arc::clone(self)))
    }

    /// Waits until no length change holds the cell or waits for it.
    pub(crate) fn wait_resizes(&self) {
        let mut st = self.lock();
        while st.resizing || st.resize_waiting > 0 {
            st = self.cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Bytes of the chunks that are neither in L1 nor dirty: what bringing
    /// the blob back into L1 copies.
    pub(crate) fn missing_bytes(&self) -> u64 {
        let st = self.lock();
        (0..st.map.count())
            .filter(|&i| !st.map.l1.get(i) && !st.map.dirty.get(i))
            .map(|i| {
                let (a, b) = st.map.chunk_range(i);
                b - a
            })
            .sum()
    }
}

/// A length change's hold of a cell (`ChunkCell::hold_resize`).
pub(crate) struct ResizeHold(Arc<ChunkCell>);

impl ResizeHold {
    pub(crate) fn cell(&self) -> &Arc<ChunkCell> {
        &self.0
    }
}

impl Drop for ResizeHold {
    fn drop(&mut self) {
        {
            let mut st = self.0.lock();
            st.resizing = false;
            st.resize_owner = None;
        }
        self.0.cv.notify_all();
    }
}

/// What `begin_write` did.
pub(crate) enum Begin<'a> {
    /// The touched chunks are in L1 and marked: write, then finish.
    Ready(WriteMark<'a>),
    /// A length change holds the cell (or waits for it) while this write
    /// needs a fill or a hold of its own. The caller drops the inode's
    /// state lock, waits (`ChunkCell::wait_resizes` or `hold_resize`) and
    /// starts over: the holder may wait for that state lock.
    Retry,
}

/// An L1 file of a blob seen through its chunk state: reads take chunks
/// that are not in L1 from L2. Everything else goes to the L1 file.
pub(crate) struct MixedFile {
    tier: std::sync::Weak<Tier>,
    pub(crate) cell: Arc<ChunkCell>,
    pub(crate) l1: Arc<dyn BlobFile>,
    l2: Mutex<Option<Arc<dyn BlobFile>>>,
}

impl MixedFile {
    fn l2_file(&self) -> Result<Arc<dyn BlobFile>> {
        let mut g = lock(&self.l2);
        if let Some(f) = g.as_ref() {
            return Ok(Arc::clone(f));
        }
        let tier = self
            .tier
            .upgrade()
            .ok_or_else(|| Error::Other("tier engine dropped".into()))?;
        let l2 = tier.l2.as_ref().ok_or(Error::NotFound)?;
        let f: Arc<dyn BlobFile> = Arc::from(l2.open_random(self.cell.id)?);
        *g = Some(Arc::clone(&f));
        Ok(f)
    }

    /// The read with chunks from both layers. The caller holds `punch`.
    /// Returns the bytes read and how many of them came from L2.
    fn read_mixed(&self, buf: &mut [u8], off: u64) -> Result<(usize, u64)> {
        // Runs of (start, end, from L1), chosen under the chunk lock.
        let runs: Vec<(u64, u64, bool)> = {
            let st = self.cell.lock();
            let size = st.map.size;
            if off >= size || buf.is_empty() {
                return Ok((0, 0));
            }
            let end = off.saturating_add(buf.len() as u64).min(size);
            let mut runs: Vec<(u64, u64, bool)> = Vec::new();
            let g = st.map.geometry;
            let mut pos = off;
            while pos < end {
                let i = g.index(pos);
                let (_, ce) = g.range(i);
                let stop = ce.min(end);
                // A dirty chunk is in L1. It shows without its `l1` bit
                // only inside the window of a whole-blob eviction that a
                // write will make undo; the L1 file still has it then, and
                // L2 has older bytes.
                let in_l1 = st.map.l1.get(i) || st.map.dirty.get(i);
                if !in_l1 && !st.map.l2.get(i) {
                    return Err(Error::Corrupt(format!(
                        "blob {}: chunk {i} is in neither layer",
                        self.cell.id
                    )));
                }
                match runs.last_mut() {
                    Some(r) if r.2 == in_l1 && r.1 == pos => r.1 = stop,
                    _ => runs.push((pos, stop, in_l1)),
                }
                pos = stop;
            }
            runs
        };
        // A chunk read from L2 must not be rewritten in place meanwhile.
        let _rewrite = runs.iter().any(|r| !r.2).then(|| self.cell.rewrite.read());
        let mut done = 0usize;
        let mut from_l2 = 0u64;
        for (s, e, from_l1) in runs {
            let a = (s - off) as usize;
            let b = (e - off) as usize;
            let n = if from_l1 {
                self.l1.read_at(&mut buf[a..b], s)?
            } else {
                // Planned under the `rewrite` lock: no upload changes the
                // slots of a chunk read from L2 (or their bits) meanwhile.
                let plan = SlotPlan::new(&self.cell.lock().map, s, e - s);
                let f = self.l2_file()?;
                read_planned(&*f, &plan, &mut buf[a..b], s)
                    .map_err(|e| e.into_error(self.tier.upgrade().as_deref(), self.cell.id))?
            };
            done = a + n;
            if !from_l1 {
                from_l2 += n as u64;
            }
            if n < b - a {
                break;
            }
        }
        Ok((done, from_l2))
    }
}

impl BlobFile for MixedFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        let (n, from_l2) = {
            let _g = self.cell.punch.read().unwrap_or_else(|e| e.into_inner());
            if self.cell.holes.load(Ordering::SeqCst) == 0 {
                return self.l1.read_at(buf, offset);
            }
            self.read_mixed(buf, offset)?
        };
        // Reads from L2 count toward the admission of the blob, like reads
        // of a blob that is not in L1 at all. Without the `punch` lock: the
        // admission may run an eviction pass.
        if from_l2 > 0 {
            if let Some(tier) = self.tier.upgrade() {
                tier.admit_partial(&self.cell, offset, from_l2);
            }
        }
        Ok(n)
    }
    fn write_at(&self, buf: &[u8], offset: u64) -> Result<()> {
        self.l1.write_at(buf, offset)
    }
    fn set_len(&self, len: u64) -> Result<()> {
        self.l1.set_len(len)
    }
    fn len(&self) -> Result<u64> {
        self.l1.len()
    }
    fn sync(&self) -> Result<()> {
        self.l1.sync()
    }
    fn punch_hole(&self, offset: u64, len: u64) -> Result<()> {
        self.l1.punch_hole(offset, len)
    }
    fn has_data(&self, offset: u64, len: u64) -> Result<bool> {
        self.l1.has_data(offset, len)
    }
    fn has_hole(&self, offset: u64, len: u64) -> Result<bool> {
        self.l1.has_hole(offset, len)
    }
}

/// The L2 file of a blob that a handle reads directly (the blob was not in
/// L1 when the handle opened it). Each read holds the cell's `rewrite` lock
/// shared, like the reads of a `MixedFile` from L2: a chunk upload that
/// rewrites a chunk of this L2 blob in place (after the blob came back into
/// L1 and was written) then waits for the read, which sees the old bytes
/// or the new ones, never a mix.
pub(crate) struct L2File {
    pub(crate) tier: std::sync::Weak<Tier>,
    pub(crate) cell: Arc<ChunkCell>,
    pub(crate) file: Arc<dyn BlobFile>,
}

impl BlobFile for L2File {
    /// Reads slot by slot as the chunk bits say (`SlotPlan`): zeros for a
    /// slot without data, and an error for a slot with data that reads as
    /// a hole.
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        let _rewrite = self.cell.rewrite.read();
        let plan = SlotPlan::new(&self.cell.lock().map, offset, buf.len() as u64);
        read_planned(&*self.file, &plan, buf, offset)
            .map_err(|e| e.into_error(self.tier.upgrade().as_deref(), self.cell.id))
    }
    fn write_at(&self, buf: &[u8], offset: u64) -> Result<()> {
        self.file.write_at(buf, offset)
    }
    fn set_len(&self, len: u64) -> Result<()> {
        self.file.set_len(len)
    }
    fn len(&self) -> Result<u64> {
        self.file.len()
    }
    fn sync(&self) -> Result<()> {
        self.file.sync()
    }
    fn punch_hole(&self, offset: u64, len: u64) -> Result<()> {
        self.file.punch_hole(offset, len)
    }
    fn has_data(&self, offset: u64, len: u64) -> Result<bool> {
        self.file.has_data(offset, len)
    }
    fn has_hole(&self, offset: u64, len: u64) -> Result<bool> {
        self.file.has_hole(offset, len)
    }
}

/// The chunks a write marked dirty before its data reached L1. Ends the
/// write when dropped: bumps the generations (a write may have reached
/// L1 even if the caller failed) and drops the write counts.
pub(crate) struct WriteMark<'a> {
    tier: &'a Tier,
    cell: Arc<ChunkCell>,
    touched: Vec<u64>,
    /// The bytes the write touches: their slots wait for an upload once
    /// the data is in L1.
    start: u64,
    end: u64,
    done: bool,
    /// A length change keeps fills away until it is recorded. Declared
    /// last: dropped after everything else, never under the cell lock.
    _resize: Option<ResizeHold>,
}

impl WriteMark<'_> {
    /// Records the write with the blob's length after it: resizes the
    /// bits, marks the touched and new chunks, and persists them with the
    /// write time.
    pub(crate) fn finish(self, size: u64) -> Result<()> {
        self.end(size, false)
    }

    /// Like `finish` after a failed write: always writes the bits and the
    /// size, since the write may have changed the length partway.
    pub(crate) fn fix_up(self, size: u64) -> Result<()> {
        self.end(size, true)
    }

    fn end(mut self, size: u64, force: bool) -> Result<()> {
        self.done = true;
        let now = Instant::now();
        let mut st = self.cell.lock();
        let before = st.map.clone();
        let old_count = st.map.count();
        let old_size = st.map.size;
        st.map.resize(size);
        st.fit_mem();
        let mut bump: BTreeSet<u64> = self.touched.iter().copied().collect();
        if size != old_size {
            bump.insert(ChunkMap::boundary(st.map.geometry, old_size, size));
            bump.extend(old_count..st.map.count());
        }
        let count = st.map.count();
        for &i in &self.touched {
            if let Some(m) = st.mem.get_mut(i as usize) {
                m.writing = m.writing.saturating_sub(1);
            }
            // The data may be in L1 now: the chunk is dirty, whatever a
            // whole-blob change (an upload's flip to clean, say) did to the
            // bits since `begin_write`.
            if i < count {
                st.map.dirty.set(i, true);
                self.cell.uncounted.store(false, Ordering::SeqCst);
            }
        }
        for i in bump {
            st.bump_gen(i);
            if let Some(m) = st.mem.get_mut(i as usize) {
                m.last_write = Some(now);
            }
        }
        // The slots it wrote wait for an upload, and so does the slot that
        // holds the new end of a shrink inside a slot: its `data` bit
        // describes bytes that are gone now.
        let ms = self.cell.ms(now);
        st.mark_written(self.start, self.end, ms);
        if size < old_size {
            if !size.is_multiple_of(SLOT_SIZE) {
                st.mark_written(size - 1, size, ms);
            }
            st.stale = Some(match st.stale {
                Some((a, b)) => (a.min(size), b.max(old_size)),
                None => (size, old_size),
            });
        }
        self.cell.set_holes(&st);
        // Most writes land in chunks that are dirty already: then only the
        // times change, which is a much smaller update than the bitmaps.
        let wall = SystemTime::now();
        let unsaved = self.cell.unsaved.load(Ordering::SeqCst);
        let r = if st.map == before && !force && !unsaved {
            let r = self.tier.meta.touch_write(self.cell.id, wall);
            // The metadata may lack the write time: a whole-blob upload
            // must not take the write for one it copied (see `upload_one`).
            if r.is_err() {
                self.cell.unsaved.store(true, Ordering::SeqCst);
            }
            r
        } else {
            let r = self
                .tier
                .meta
                .write_chunks(self.cell.id, &st.map, Some(wall));
            // The data may be in L1: memory keeps the bits, and the
            // metadata gets them with the next persist.
            self.cell.unsaved.store(r.is_err(), Ordering::SeqCst);
            r
        };
        drop(st);
        if r.is_ok() {
            self.tier.chunk_written();
        }
        r
    }
}

impl Drop for WriteMark<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let mut st = self.cell.lock();
        for &i in &self.touched {
            st.bump_gen(i);
            if let Some(m) = st.mem.get_mut(i as usize) {
                m.writing = m.writing.saturating_sub(1);
            }
        }
        // The write may have reached L1 partly.
        let ms = self.cell.ms(Instant::now());
        st.mark_written(self.start, self.end, ms);
    }
}

/// The chunks that a write of `start..end` touches, with the length
/// `new_size` after it (`None`: the length grows to `end` if needed): the
/// chunks of the range, and the chunk at the end of the shorter length if
/// the length changes. Only chunks that exist now.
fn touched_chunks(map: &ChunkMap, start: u64, end: u64, new_size: Option<u64>) -> BTreeSet<u64> {
    let g = map.geometry;
    let old = map.size;
    let count = map.count();
    let mut touched: BTreeSet<u64> = BTreeSet::new();
    if let Some((a, b)) = g.span(start, end) {
        touched.extend((a..=b).filter(|&i| i < count));
    }
    let target = new_size.unwrap_or(old.max(end));
    if target != old {
        let b = ChunkMap::boundary(g, old, target);
        if b < count {
            touched.insert(b);
        }
    }
    touched
}

/// What `fill_chunks` did, with the number of chunks it copied.
pub(crate) enum Filled {
    /// Every chunk the pick chose is in L1.
    Done(usize),
    /// Stopped for a length change of another thread (only with a claim).
    Yielded(usize),
}

/// A step of a sync point, for the test hook (`Tier::sync_hook`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SyncStep {
    /// Before the sync of the L2 blob.
    L2,
    /// Before the sync of the L1 file.
    L1,
    /// Before the durable commit.
    Commit,
    /// After the sync point, before the claim is released. Only
    /// `sync_point` runs it; an error is ignored.
    Release,
}

/// What the upload of the slots of one chunk wrote.
#[derive(Default)]
struct Written {
    /// Per slot taken: it has data (else it is zeros).
    data: Vec<bool>,
    /// Bytes written to L2.
    bytes: u64,
    /// Slots written that L2 had data for already.
    again: u64,
}

impl Tier {
    // -- cells ---------------------------------------------------------------

    /// The chunk cell of `id`, loaded from the metadata if no one has it.
    /// The load runs without the table lock. It cannot miss a change: only
    /// a cell in the table changes the bits of a blob (`change_cell`); a
    /// load that finds a cell in the table when it is done takes that one,
    /// and one that overlapped the removal of a cell from the table
    /// (`cells_gen` moved) loads again.
    pub(crate) fn chunk_cell(&self, id: BlobId) -> Result<Arc<ChunkCell>> {
        loop {
            let gen = {
                let table = lock(&self.chunks);
                if let Some(c) = table.get(&id) {
                    return Ok(Arc::clone(c));
                }
                self.cells_gen.load(Ordering::SeqCst)
            };
            let map = self.meta.chunks(id)?;
            let cached = lock(&self.read_cache).chunks_of(id) > 0;
            let loaded_last_write = self
                .meta
                .blob(id)
                .map(|b| b.last_write)
                .unwrap_or_else(|_| SystemTime::now());
            let mut table = lock(&self.chunks);
            if let Some(c) = table.get(&id) {
                return Ok(Arc::clone(c));
            }
            if self.cells_gen.load(Ordering::SeqCst) != gen {
                continue;
            }
            // The slots of dirty and unchecked chunks all wait for an
            // upload: nothing says which of them L2 lacks (a crash may have
            // ended the process between their upload and a sync point).
            let slots = slot_count(map.size);
            let mut dirty_slots = Bits::new(slots, false);
            for k in 0..map.count() {
                if map.dirty.get(k) || map.unchecked.get(k) {
                    let (a, b) = map.chunk_slots(k);
                    dirty_slots.set_range(a, b, true);
                }
            }
            let st = ChunkState {
                mem: vec![ChunkMem::default(); map.count() as usize],
                next_gen: 0,
                l2_blob: map.l2.any(),
                map,
                fills: 0,
                resizing: false,
                resize_waiting: 0,
                resize_owner: None,
                dirty_slots,
                touched: Bits::new(slots, false),
                pend: Bits::new(slots, false),
                slot_ms: HashMap::new(),
                unsynced: Unsynced {
                    l2: None,
                    bytes: 0,
                    since: None,
                },
                l2_len: None,
                stale: None,
            };
            let cell = Arc::new(ChunkCell {
                id,
                holes: AtomicU64::new(st.map.holes()),
                st: Mutex::new(st),
                cv: Condvar::new(),
                punch: RwLock::new(()),
                rewrite: parking_lot::RwLock::new(()),
                loaded_last_write,
                uploading: AtomicBool::new(false),
                unsaved: AtomicBool::new(false),
                pending: AtomicBool::new(false),
                early: AtomicBool::new(false),
                uncounted: AtomicBool::new(false),
                epoch: Instant::now(),
                cached: AtomicBool::new(cached),
            });
            if table.len() >= CELL_PRUNE_AT {
                // A cell with unsaved bits stays until they are written,
                // and one with uploads that wait for a sync point until
                // that ran.
                let before = table.len();
                table.retain(|_, c| {
                    Arc::strong_count(c) > 1
                        || c.unsaved.load(Ordering::SeqCst)
                        || c.pending.load(Ordering::SeqCst)
                });
                if table.len() != before {
                    self.cells_gen.fetch_add(1, Ordering::SeqCst);
                }
            }
            table.insert(id, Arc::clone(&cell));
            return Ok(cell);
        }
    }

    /// Whether blob `id` has the length `len`, so that a truncation to
    /// `len` changes nothing. Reads the length of the cell (loaded if no
    /// one has it), which has the truth (see `ChunkCell`), under its lock.
    /// Touches neither L1 nor L2. False while a length change holds the
    /// cell or waits for it, and while the cell has unsaved bits: the
    /// caller then takes the full path of a truncation, which waits for
    /// the other length change and persists the bits.
    ///
    /// A write that is still running counts with the length before it:
    /// the truncation to that length then comes first, and the write
    /// after it leaves the same result.
    pub(crate) fn has_len(&self, id: BlobId, len: u64) -> Result<bool> {
        let cell = self.chunk_cell(id)?;
        let st = cell.lock();
        Ok(!st.resizing
            && st.resize_waiting == 0
            && !cell.unsaved.load(Ordering::SeqCst)
            && st.map.size == len)
    }

    /// Writes the bits of a cell with unsaved bits (`ChunkCell::unsaved`)
    /// to the metadata: the whole map, with the size of memory. Does
    /// nothing for a cell without unsaved bits, whose map is the one the
    /// metadata has.
    pub(crate) fn persist_unsaved(&self, cell: &ChunkCell) -> Result<()> {
        let st = cell.lock();
        if !cell.unsaved.load(Ordering::SeqCst) {
            return Ok(());
        }
        // A size change comes from a write whose record failed: it gets a
        // write time now. The metadata gives the inodes the new size with
        // the bits either way.
        let when = (self.meta.blob(cell.id)?.size != st.map.size).then(SystemTime::now);
        self.meta.write_chunks(cell.id, &st.map, when)?;
        cell.unsaved.store(false, Ordering::SeqCst);
        Ok(())
    }

    /// Writes the unsaved bits of every cell that has some (see
    /// `ChunkCell::unsaved`). Runs with every upload pass.
    pub(crate) fn save_unsaved(&self) {
        let cells: Vec<Arc<ChunkCell>> = lock(&self.chunks)
            .values()
            .filter(|c| c.unsaved.load(Ordering::SeqCst))
            .cloned()
            .collect();
        for cell in cells {
            match self.persist_unsaved(&cell) {
                Ok(()) => {}
                Err(Error::NotFound) => self.drop_cell(cell.id),
                Err(e) => warn!("tier: writing the chunk state of {} failed: {e}", cell.id),
            }
        }
    }

    /// Writes the unsaved bits of `id`'s cell, if it has any. False if they
    /// are still unsaved.
    pub(crate) fn save_cell(&self, id: BlobId) -> bool {
        let Some(cell) = lock(&self.chunks).get(&id).cloned() else {
            return true;
        };
        self.persist_unsaved(&cell).is_ok()
    }

    /// Forgets the cell of a deleted blob.
    pub(crate) fn drop_cell(&self, id: BlobId) {
        let cell = lock(&self.chunks).remove(&id);
        if let Some(c) = cell {
            self.cells_gen.fetch_add(1, Ordering::SeqCst);
            // Closes the L2 blob that uploads wrote into (the caller
            // deletes it next, and some servers refuse to delete an open
            // file) and forgets the slots that wait for a sync point.
            // `delete_now` holds the claim, so no upload or sync point uses
            // the file then; one that holds the cell and claims the blob
            // later finds it gone in the metadata before it opens L2 again.
            let mut st = c.lock();
            st.touched.fill(false);
            self.forget_unsynced(&c, &mut st);
        }
    }

    /// Changes the bits of blob `id` with `change` and persists the whole
    /// map, under the cell lock (the cell is loaded if no one has it). The
    /// cell is the only writer of the blob's bits: every change, the
    /// engine's per-chunk ones and the whole-blob ones, goes to memory and
    /// to the metadata under its lock, so no persist can overwrite a change
    /// that another one made meanwhile.
    ///
    /// Chunks with a write in progress stay dirty, so a flip to clean
    /// between a write's marking and its end cannot lose the write
    /// (`WriteMark::end` marks its chunks dirty again as well). If the
    /// persist fails, memory keeps its bits and the cell is flagged
    /// `unsaved`: the metadata may or may not have the change, and the next
    /// persist writes the bits of memory.
    pub(crate) fn change_cell(&self, id: BlobId, change: impl FnOnce(&mut ChunkMap)) -> Result<()> {
        self.change_cell_if(id, |_, _| true, change).map(|_| ())
    }

    /// Like `change_cell`, but only if `check` accepts the cell and its
    /// state, under the cell lock. Returns false, and changes nothing, if
    /// it does not.
    pub(crate) fn change_cell_if(
        &self,
        id: BlobId,
        check: impl FnOnce(&ChunkCell, &ChunkState) -> bool,
        change: impl FnOnce(&mut ChunkMap),
    ) -> Result<bool> {
        self.change_cell_slots(id, check, change, false)
    }

    /// `change_cell_if`, and with `slots` the `data` bits of every chunk
    /// are stored too, durably (`MetaStore::write_chunks_slots`): the flip
    /// of a whole-blob upload to clean.
    ///
    /// A chunk that becomes dirty gets all its slots marked for upload
    /// (nothing says which of them differ from L2); one that becomes clean
    /// (a whole-blob upload) has none, and nothing that waits for a sync
    /// point.
    pub(crate) fn change_cell_slots(
        &self,
        id: BlobId,
        check: impl FnOnce(&ChunkCell, &ChunkState) -> bool,
        change: impl FnOnce(&mut ChunkMap),
        slots: bool,
    ) -> Result<bool> {
        let cell = self.chunk_cell(id)?;
        let mut st = cell.lock();
        if !check(&cell, &st) {
            return Ok(false);
        }
        let mut map = st.map.clone();
        change(&mut map);
        for (i, m) in st.mem.iter().enumerate() {
            let i = i as u64;
            if m.writing > 0 && i < map.count() {
                map.dirty.set(i, true);
            }
        }
        let r = if slots {
            let all: Vec<u64> = (0..map.count()).collect();
            self.meta.write_chunks_slots(id, &map, &all)
        } else {
            self.meta.write_chunks(id, &map, None)
        };
        if let Err(e) = r {
            cell.unsaved.store(true, Ordering::SeqCst);
            return Err(e);
        }
        cell.unsaved.store(false, Ordering::SeqCst);
        if map.is_dirty() {
            cell.uncounted.store(false, Ordering::SeqCst);
        }
        st.l2_blob |= map.l2.any();
        let old = std::mem::replace(&mut st.map, map);
        st.fit_mem();
        let n = st.map.count().min(old.count());
        for k in 0..n {
            match (old.dirty.get(k), st.map.dirty.get(k)) {
                (false, true) => st.dirty_all_slots(k),
                (true, false) => {
                    let (a, b) = st.map.chunk_slots(k);
                    st.dirty_slots.set_range(a, b, false);
                    st.touched.set_range(a, b, false);
                    st.slot_ms.remove(&k);
                }
                _ => {}
            }
        }
        if !st.touched.any() {
            self.forget_unsynced(&cell, &mut st);
        }
        cell.set_holes(&st);
        Ok(true)
    }

    /// Applies a whole-blob layer change (`ChunkMap::apply`) through the
    /// blob's cell (`change_cell`).
    pub(crate) fn apply_layers(&self, id: BlobId, update: LayerUpdate) -> Result<()> {
        self.apply_layers_if(id, update, |_, _| true).map(|_| ())
    }

    /// Like `apply_layers`, but only if `check` accepts the cell and its
    /// state (`change_cell_if`). Returns false if it does not.
    pub(crate) fn apply_layers_if(
        &self,
        id: BlobId,
        update: LayerUpdate,
        check: impl FnOnce(&ChunkCell, &ChunkState) -> bool,
    ) -> Result<bool> {
        self.layers_hook(id, update, crate::Phase::Before)?;
        let r = self.change_cell_if(id, check, |m| m.apply(update));
        self.layers_hook(id, update, crate::Phase::After).ok();
        r
    }

    /// `apply_layers_if` for the flip of a whole-blob upload to clean
    /// (`update`): every chunk gets its `data` bits from `data` (one per
    /// slot of the uploaded copy) and is checked, stored durably with the
    /// bits (`change_cell_slots`).
    pub(crate) fn apply_clean_if(
        &self,
        id: BlobId,
        update: LayerUpdate,
        data: &Bits,
        check: impl FnOnce(&ChunkCell, &ChunkState) -> bool,
    ) -> Result<bool> {
        self.layers_hook(id, update, crate::Phase::Before)?;
        let r = self.change_cell_slots(
            id,
            check,
            |m| {
                m.apply(update);
                m.data = data.clone();
                m.data.resize(slot_count(m.size), false);
                m.unchecked.fill(false);
            },
            true,
        );
        self.layers_hook(id, update, crate::Phase::After).ok();
        r
    }

    /// Sets the `l1` bits of `l1` and of the dirty chunks
    /// (`ChunkMap::restore_l1`) through the blob's cell (`change_cell`):
    /// the undo of a whole-blob eviction.
    pub(crate) fn restore_l1(&self, id: BlobId, l1: &tierfs_core::Bits) -> Result<()> {
        let u = crate::L1_BACK;
        self.layers_hook(id, u, crate::Phase::Before)?;
        let r = self.change_cell(id, |m| m.restore_l1(l1));
        self.layers_hook(id, u, crate::Phase::After).ok();
        r
    }

    /// Runs the test hook of whole-blob changes, outside every lock. An
    /// error before the change fails it like a failed persist.
    #[cfg(test)]
    fn layers_hook(&self, id: BlobId, u: LayerUpdate, phase: crate::Phase) -> Result<()> {
        let hook = lock(&self.layers_hook).clone();
        match hook {
            Some(h) => {
                let r = h(id, u, phase);
                if r.is_err() && phase == crate::Phase::Before {
                    if let Some(c) = lock(&self.chunks).get(&id) {
                        c.unsaved.store(true, Ordering::SeqCst);
                    }
                }
                r
            }
            None => Ok(()),
        }
    }

    #[cfg(not(test))]
    fn layers_hook(&self, _: BlobId, _: LayerUpdate, _: crate::Phase) -> Result<()> {
        Ok(())
    }

    /// The L1 file `file` of blob `id` wrapped with the blob's chunk state.
    pub(crate) fn wrap_l1(
        &self,
        id: BlobId,
        file: Arc<dyn BlobFile>,
    ) -> Result<(Arc<dyn BlobFile>, Arc<ChunkCell>)> {
        let cell = self.chunk_cell(id)?;
        let mixed = MixedFile {
            tier: self.this.clone(),
            cell: Arc::clone(&cell),
            l1: file,
            l2: Mutex::new(None),
        };
        Ok((Arc::new(mixed), cell))
    }

    /// The L2 file of blob `id` for a handle that reads it directly
    /// (`L2File`), opened for scattered reads (`BlobStore::open_random`):
    /// the handle's reads are what L2 sees.
    pub(crate) fn open_l2_for_handle(&self, id: BlobId) -> Result<Arc<dyn BlobFile>> {
        let l2 = self.l2.as_ref().ok_or(Error::NotFound)?;
        let cell = self.chunk_cell(id)?;
        let file: Arc<dyn BlobFile> = Arc::from(l2.open_random(id)?);
        Ok(Arc::new(L2File {
            tier: self.this.clone(),
            cell,
            file,
        }))
    }

    /// The cell of `id` if some of its chunks are in L1. The caller saw the
    /// blob out of L1 (`in_l1` false), so not all of them are.
    pub(crate) fn partial_cell(&self, id: BlobId) -> Result<Option<Arc<ChunkCell>>> {
        let cell = self.chunk_cell(id)?;
        let partial = cell.lock().map.l1.any();
        Ok(partial.then_some(cell))
    }

    // -- writes --------------------------------------------------------------

    /// Prepares a write of the bytes `start..end` (empty for a pure length
    /// change) that changes the length to `new_size` (or leaves it, for
    /// `None`): brings the touched chunks that are not in L1 back from L2
    /// into `l1`, then marks every touched chunk dirty and in L1, persisted
    /// before the data reaches L1 if anything changed. The caller holds the
    /// inode's state lock.
    ///
    /// A truncation holds the cell against fills until it is recorded:
    /// `hold`, taken before the state lock (`ChunkCell::hold_resize`), if
    /// it is a hold of `cell`, otherwise one taken here. A write never
    /// waits for another length change under the state lock: it returns
    /// `Begin::Retry` if it needs a fill or a hold while one runs or waits.
    pub(crate) fn begin_write(
        &self,
        cell: &Arc<ChunkCell>,
        l1: &dyn BlobFile,
        start: u64,
        end: u64,
        new_size: Option<u64>,
        hold: Option<ResizeHold>,
    ) -> Result<Begin<'_>> {
        let hold = hold.filter(|h| Arc::ptr_eq(h.cell(), cell));
        let mut resize = match (new_size, hold) {
            (None, _) => None,
            (Some(_), Some(h)) => Some(h),
            (Some(_), None) => match cell.hold_resize_locked() {
                Some(h) => Some(h),
                None => return Ok(Begin::Retry),
            },
        };
        loop {
            let mut st = cell.lock();
            let touched = touched_chunks(&st.map, start, end, new_size);
            if touched
                .iter()
                .any(|&i| st.mem.get(i as usize).is_some_and(|m| m.filling))
            {
                // Another thread brings a chunk back right now.
                drop(cell.cv.wait(st).unwrap_or_else(|e| e.into_inner()));
                continue;
            }
            // A dirty chunk is in the L1 file even where its bit is clear
            // (inside an eviction window, see `read_mixed`): copying L2
            // over it would lose a write.
            let missing: Vec<u64> = touched
                .iter()
                .copied()
                .filter(|&i| !st.map.l1.get(i) && !st.map.dirty.get(i))
                .collect();
            if !missing.is_empty() && resize.is_none() && (st.resizing || st.resize_waiting > 0) {
                // No fill under a length change, and no wait for it here.
                return Ok(Begin::Retry);
            }
            if !missing.is_empty() {
                for &i in &missing {
                    st.mem[i as usize].filling = true;
                }
                let counted = resize.is_none();
                if counted {
                    st.fills += 1;
                }
                drop(st);
                let r = self.refill(cell, l1, &missing, &|| Ok(()));
                st = cell.lock();
                for &i in &missing {
                    if let Some(m) = st.mem.get_mut(i as usize) {
                        m.filling = false;
                    }
                }
                if counted {
                    st.fills -= 1;
                }
                cell.cv.notify_all();
                r?;
                self.count_refills(cell.id, Refill::Write, missing.len());
                // The chunks are marked below in the same critical
                // section, so nothing can punch them again in between.
                for &i in &missing {
                    st.map.l1.set(i, true);
                }
                cell.set_holes(&st);
                // Without the lock, the evictor may have punched another
                // touched chunk: bring that one back too before marking.
                let count = st.map.count();
                if touched
                    .iter()
                    .any(|&i| i < count && !st.map.l1.get(i) && !st.map.dirty.get(i))
                {
                    drop(st);
                    continue;
                }
            }
            let count = st.map.count();
            let changed = !missing.is_empty()
                || cell.unsaved.load(Ordering::SeqCst)
                || touched.iter().any(|&i| i < count && !st.map.dirty.get(i));
            // What the metadata has (or less dirty than that), for a
            // failed persist below.
            let prev = st.map.clone();
            for &i in &touched {
                if i < count {
                    st.map.dirty.set(i, true);
                    st.mem[i as usize].writing += 1;
                    cell.uncounted.store(false, Ordering::SeqCst);
                }
            }
            let mark = WriteMark {
                tier: self,
                cell: Arc::clone(cell),
                touched: touched.into_iter().filter(|&i| i < count).collect(),
                start,
                end,
                done: false,
                _resize: resize.take(),
            };
            if changed {
                // A crash after the data write must not leave a clean chunk
                // whose L1 copy differs from L2.
                if let Err(e) = self.meta.write_chunks(cell.id, &st.map, None) {
                    // The write does not happen: memory must not stay more
                    // dirty than the metadata, or a later write into these
                    // chunks would persist nothing. The chunks it brought
                    // back count as out of L1 again, as the metadata has
                    // them.
                    st.map = prev;
                    for &i in &missing {
                        st.map.l1.set(i, false);
                    }
                    cell.set_holes(&st);
                    drop(st);
                    drop(mark);
                    return Err(e);
                }
                cell.unsaved.store(false, Ordering::SeqCst);
            }
            return Ok(Begin::Ready(mark));
        }
    }

    /// Copies chunks that are not in L1 from L2 into the L1 file and syncs
    /// it. The caller marked them `filling`, and persists their `l1` bits
    /// only after this returns: a crash must not leave a chunk marked in L1
    /// whose bytes never reached the disk (it would read as zeros, and an
    /// upload would copy the zeros over the good L2 copy). Takes the space
    /// check of a write into account: the caller waited for the space
    /// before. Reads each chunk in pieces of `COPY_BUF` and calls `check`
    /// before each piece: a fill under a claim gives up there when the
    /// claim is cancelled or the engine stops.
    fn refill(
        &self,
        cell: &ChunkCell,
        l1: &dyn BlobFile,
        chunks: &[u64],
        check: &dyn Fn() -> Result<()>,
    ) -> Result<()> {
        let l2 = self.l2.as_ref().ok_or(Error::NotFound)?;
        let src = l2.open(cell.id, false)?;
        // The chunks are clean and being brought back (`filling`): their
        // bits do not change meanwhile.
        let (ranges, map): (Vec<(u64, u64)>, ChunkMap) = {
            let st = cell.lock();
            let r = chunks.iter().map(|&i| st.map.chunk_range(i)).collect();
            (r, st.map.clone())
        };
        let mut buf = Vec::new();
        for (a, b) in ranges {
            // The whole chunk first: it reaches L1 only if no slot of it
            // with data reads as a hole.
            buf.resize((b - a) as usize, 0);
            let mut off = 0usize;
            while off < buf.len() {
                check()?;
                let n = (buf.len() - off).min(COPY_BUF);
                let at = a + off as u64;
                let plan = SlotPlan::new(&map, at, n as u64);
                let got = read_planned(&*src, &plan, &mut buf[off..off + n], at)
                    .map_err(|e| e.into_error(Some(self), cell.id))?;
                if got < n {
                    return Err(Error::Corrupt(format!(
                        "blob {} in L2 ended at {}, expected {} more bytes",
                        cell.id,
                        at + got as u64,
                        n - got
                    )));
                }
                off += n;
            }
            l1.write_at(&buf, a)?;
        }
        l1.sync()?;
        debug!(
            "tier: brought {} chunks of blob {} back into L1",
            chunks.len(),
            cell.id
        );
        Ok(())
    }

    fn count_refills(&self, id: BlobId, cause: Refill, n: usize) {
        if let (Some(m), true) = (&self.metrics, n > 0) {
            m.chunks_refilled(id, cause, n as u64);
        }
    }

    /// Brings the chunks that a write of `start..end` (with the length
    /// `new_size` after it, see `begin_write`) touches and that were punched
    /// out of L1 back from L2, before the write takes the inode's state
    /// lock: a slow or hung L2 then holds up this write only, not the other
    /// handles of the file. The write's handle is registered as a writer,
    /// so no eviction takes the L1 file meanwhile. Does nothing if the blob
    /// has no cell (it was not opened) or no punched chunk, or no chunk in
    /// L1 at all (the write fetches it whole). If the evictor punches a
    /// chunk again before the write locks the state, `begin_write` brings it
    /// back once more, then under the lock.
    ///
    /// Holds no claim and no state lock, so it waits for a length change
    /// of the blob before each chunk.
    pub(crate) fn prefill(
        &self,
        id: BlobId,
        start: u64,
        end: u64,
        new_size: Option<u64>,
    ) -> Result<()> {
        let Some(cell) = lock(&self.chunks).get(&id).cloned() else {
            return Ok(());
        };
        if cell.holes.load(Ordering::SeqCst) == 0 {
            return Ok(());
        }
        let pick = |st: &ChunkState| -> Vec<u64> {
            if !st.map.l1.any() {
                return Vec::new();
            }
            touched_chunks(&st.map, start, end, new_size)
                .into_iter()
                .filter(|&i| !st.map.l1.get(i) && !st.map.dirty.get(i))
                .collect()
        };
        if pick(&cell.lock()).is_empty() {
            return Ok(());
        }
        let l1 = self.l1.open(id, true)?;
        let n = match self.fill_chunks(&cell, &*l1, None, pick)? {
            Filled::Done(n) | Filled::Yielded(n) => n,
        };
        self.count_refills(id, Refill::Write, n);
        Ok(())
    }

    /// Copies the chunks that `pick` chooses (under the cell lock) from L2
    /// into `l1`, one at a time, and marks each in L1 and persists that
    /// before the next. Between two chunks it lets go of the cell, so a
    /// length change waits for one chunk copy at most, and goes first.
    /// Waits while a chosen chunk is being brought back by another thread.
    /// Copies each chunk at most once.
    ///
    /// With `claim` (the caller holds the blob's claim), it never waits for
    /// a length change: the thread that holds one may wait for the claim
    /// (its write brings the blob into L1 first, `ensure_l1`). It returns
    /// `Filled::Yielded` instead, and the caller lets go of the claim and
    /// waits. It gives up when the claim is cancelled or the engine stops:
    /// checked before every chunk, at every 1 MiB piece of a chunk copy, and
    /// in its wait for another thread's chunk copy.
    pub(crate) fn fill_chunks(
        &self,
        cell: &ChunkCell,
        l1: &dyn BlobFile,
        claim: Option<&Claim<'_>>,
        pick: impl Fn(&ChunkState) -> Vec<u64>,
    ) -> Result<Filled> {
        self.fill_chunks_into(cell, l1, claim, pick, &mut BTreeSet::new(), &mut |_| {})
    }

    /// `fill_chunks` that adds each chunk it copied (and marked in L1) to
    /// `done`, also when it fails after some of them, and calls `marked`
    /// with each such chunk once its bit is set (holding the cell lock).
    pub(crate) fn fill_chunks_into(
        &self,
        cell: &ChunkCell,
        l1: &dyn BlobFile,
        claim: Option<&Claim<'_>>,
        pick: impl Fn(&ChunkState) -> Vec<u64>,
        done: &mut BTreeSet<u64>,
        marked: &mut dyn FnMut(u64),
    ) -> Result<Filled> {
        let me = std::thread::current().id();
        done.clear();
        let check = || claim.map_or(Ok(()), |c| c.check());
        loop {
            // A delete or a shutdown ends a fill under a claim before the
            // next chunk (and inside a chunk, at every piece).
            check()?;
            let mut st = cell.lock();
            // No length change while a chunk is copied, see
            // `ChunkState::resizing`. A thread's own hold does not count:
            // its length change comes after this fill.
            if st.resize_owner != Some(me) && (st.resizing || st.resize_waiting > 0) {
                if claim.is_some() {
                    return Ok(Filled::Yielded(done.len()));
                }
                drop(cell.cv.wait(st).unwrap_or_else(|e| e.into_inner()));
                continue;
            }
            let missing: Vec<u64> = pick(&st)
                .into_iter()
                .filter(|i| !done.contains(i))
                .collect();
            if missing.is_empty() {
                return Ok(Filled::Done(done.len()));
            }
            let free = missing
                .iter()
                .copied()
                .find(|&i| !st.mem.get(i as usize).is_some_and(|m| m.filling));
            let Some(i) = free else {
                // Another thread copies the chunk; it holds no claim and
                // waits for nothing this thread holds.
                drop(
                    cell.cv
                        .wait_timeout(st, crate::FETCH_WAIT)
                        .unwrap_or_else(|e| e.into_inner()),
                );
                continue;
            };
            st.mem[i as usize].filling = true;
            st.fills += 1;
            drop(st);
            let r = self.refill(cell, l1, &[i], &check);
            let mut st = cell.lock();
            if let Some(m) = st.mem.get_mut(i as usize) {
                m.filling = false;
            }
            st.fills -= 1;
            cell.cv.notify_all();
            r?;
            st.map.l1.set(i, true);
            if let Err(e) = self.meta.write_chunks(cell.id, &st.map, None) {
                // Memory never has more than the metadata: the chunk counts
                // as out of L1 and is copied again by the next fill.
                st.map.l1.set(i, false);
                return Err(e);
            }
            cell.set_holes(&st);
            done.insert(i);
            marked(i);
        }
    }

    /// Brings every chunk of a partly evicted blob back into L1 (for
    /// `ensure_l1`, and for an admitted read of the blob). The chunks stay
    /// clean. `Error::NoSpace` if they do not fit.
    ///
    /// Holds the blob's claim while it copies, so no eviction deletes the
    /// L1 file under it (a reader that started the fill keeps no writer
    /// registered). Returns false, doing nothing, if no chunk of the blob
    /// is in L1 any more once it has the claim (it was evicted whole), or
    /// if a fetch holds the claim: the caller fetches the whole blob then,
    /// or joins the fetch. It never waits for a fetch's claim
    /// (`claim_for_fill`), and gives up on shutdown. If a length change of another
    /// thread holds the cell or waits for it, it lets go of the claim,
    /// waits for the length change without it, and starts over.
    pub(crate) fn fill_l1(&self, cell: &Arc<ChunkCell>) -> Result<bool> {
        let id = cell.id;
        let pick = |st: &ChunkState| -> Vec<u64> {
            (0..st.map.count())
                .filter(|&i| !st.map.l1.get(i) && !st.map.dirty.get(i))
                .collect()
        };
        let mut n = 0;
        loop {
            let filled = {
                let _inflight = {
                    let _serial = self.lock_reserving();
                    let missing = cell.missing_bytes();
                    self.make_room(missing)?;
                    // Counted as in flight until the chunks are in L1, like
                    // the missing chunks of a fetch.
                    crate::CowInflight::new(self, missing)
                };
                let Some(claim) = self.claim_for_fill(id)? else {
                    // A fetch brings the blob into L1 whole.
                    return Ok(false);
                };
                if !cell.lock().map.l1.any() {
                    return Ok(false);
                }
                let l1 = self.l1.open(id, true)?;
                self.fill_chunks(cell, &*l1, Some(&claim), pick)?
            };
            match filled {
                Filled::Done(k) => {
                    n += k;
                    break;
                }
                Filled::Yielded(k) => {
                    n += k;
                    // Without the claim: the length change may need it.
                    cell.wait_resizes();
                }
            }
        }
        self.count_refills(id, Refill::Fill, n);
        if n > 0 {
            self.fetch_gen.fetch_add(1, Ordering::SeqCst);
            info!("tier: brought {n} chunks of blob {id} back into L1");
        }
        // The blob is whole in L1 now: whole-blob data, which the first
        // eviction stage evicts, not chunks of the read cache.
        self.cache_forget_blob(id);
        Ok(true)
    }

    // -- chunk uploads -------------------------------------------------------

    /// Uploads the dirty slots of blob `id` into its L2 blob in place, one
    /// claim per chunk, then runs a sync point if one is due (`maybe_sync`).
    /// With `early`, only slots not written for `chunk_quiet` (all of them
    /// while a write waits for space, or while L1 is below `min_free`).
    /// Returns the number of chunks the sync point made clean.
    pub(crate) fn upload_chunks(&self, l2: &dyn BlobStore, id: BlobId, early: bool) -> Result<u64> {
        let cell = self.chunk_cell(id)?;
        let Some(_uploading) = Uploading::try_new(&cell) else {
            debug!("tier: chunks of {id} are uploaded by another worker");
            return Ok(0);
        };
        self.persist_unsaved(&cell)?;
        // The rule of this pass: a blob that moved out of its early rule
        // no longer counts its chunks as uploaded early.
        cell.early.store(early, Ordering::SeqCst);
        let pressed =
            self.space_waiters.load(Ordering::SeqCst) > 0 || self.low_space.load(Ordering::SeqCst);
        let quiet = if early && !pressed {
            self.cfg.chunk_quiet
        } else {
            Duration::ZERO
        };
        let since_load = SystemTime::now()
            .duration_since(cell.loaded_last_write)
            .unwrap_or_default();
        let now_ms = cell.ms(Instant::now());
        let todo: Vec<(u64, Vec<u64>)> = {
            let st = cell.lock();
            let g = st.map.geometry;
            let mut v: Vec<(Duration, u64, Vec<u64>)> = Vec::new();
            for k in 0..st.map.count() {
                if !st.map.dirty.get(k) || !st.map.l1.get(k) || st.mem[k as usize].writing > 0 {
                    continue;
                }
                let (a, b) = st.map.chunk_slots(k);
                let first = g.slots(k).0;
                let times = st.slot_ms.get(&k);
                let mut oldest = Duration::ZERO;
                let mut slots = Vec::new();
                for s in a..b {
                    if !st.dirty_slots.get(s) {
                        continue;
                    }
                    let t = times
                        .and_then(|t| t.get((s - first) as usize).copied())
                        .filter(|&t| t != 0);
                    let age = match t {
                        Some(t) => Duration::from_millis(u64::from(now_ms.wrapping_sub(t))),
                        None => since_load,
                    };
                    if age >= quiet {
                        oldest = oldest.max(age);
                        slots.push(s);
                    }
                }
                if !slots.is_empty() {
                    v.push((oldest, k, slots));
                }
            }
            // Oldest write first, so a waiting writer gets space soonest.
            v.sort_by(|x, y| y.0.cmp(&x.0).then(x.1.cmp(&y.1)));
            v.into_iter().map(|(_, k, s)| (k, s)).collect()
        };
        if !todo.is_empty() {
            if let Some(m) = &self.metrics {
                m.relabel(id, || self.rule_of(m, id));
            }
        }
        let mut uploaded = 0u64;
        for (k, slots) in todo {
            if self.stopping() {
                break;
            }
            let Some(claim) = self.try_claim(id) else {
                debug!("tier: chunk upload of {id} stopped, the blob is busy");
                break;
            };
            // Deleted between two chunks: nothing to upload any more.
            self.meta.blob(id)?;
            let r = self.upload_slots(&claim, &cell, l2, k, &slots);
            drop(claim);
            match r {
                Ok(n) => {
                    uploaded += n;
                    self.upload_failing.store(false, Ordering::SeqCst);
                }
                Err(e) => {
                    if !matches!(e, Error::NotFound) && !self.stopping() {
                        self.upload_failing.store(true, Ordering::SeqCst);
                    }
                    return Err(e);
                }
            }
        }
        if uploaded > 0 {
            debug!("tier: uploaded {uploaded} slots of blob {id}");
        }
        let cleaned = self.maybe_sync(&cell)?;
        // Uploaded chunks may be punched once a sync point made them
        // clean: the evictor runs one.
        if uploaded > 0 && self.space_waiters.load(Ordering::SeqCst) > 0 {
            self.kick();
        }
        Ok(cleaned)
    }

    /// Runs a sync point of `cell`'s blob if one is due: every dirty
    /// chunk waits only for it and no writer is registered (`Complete`),
    /// or the uploads since the last one reached `sync_max_bytes` or
    /// `sync_max_age` (`Bound`). Skips a blob whose claim is held. Returns
    /// the number of chunks it made clean.
    pub(crate) fn maybe_sync(&self, cell: &ChunkCell) -> Result<u64> {
        let id = cell.id;
        let writers = self.open_count(id).writers;
        let reason = {
            let st = cell.lock();
            let dirty = st.map.is_dirty();
            if cell.unsaved.load(Ordering::SeqCst) {
                None
            } else if dirty && writers == 0 && st.complete() {
                Some(SyncReason::Complete)
            } else if st.unsynced.bytes > 0
                && (st.unsynced.bytes >= self.cfg.sync_max_bytes
                    || st
                        .unsynced
                        .since
                        .is_some_and(|t| t.elapsed() >= self.cfg.sync_max_age))
            {
                Some(SyncReason::Bound)
            } else {
                None
            }
        };
        let Some(reason) = reason else {
            return Ok(0);
        };
        let Some(claim) = self.try_claim(id) else {
            return Ok(0);
        };
        self.sync_blob(&claim, cell, reason)
    }

    /// Runs `maybe_sync` for every cell with uploads that wait for a sync
    /// point: also blobs that no upload pass visits now (a tiered blob
    /// with a writer, say). Runs with every upload pass.
    pub(crate) fn sync_due(&self) {
        for cell in self.pending_cells() {
            match self.maybe_sync(&cell) {
                Ok(_) | Err(Error::NotFound) => {}
                Err(e) => warn!("tier: sync point of {} failed: {e}", cell.id),
            }
        }
    }

    /// Runs a sync point for every cell with uploads that wait for one.
    /// With `wait`, waits for each blob's claim (shutdown); without, skips
    /// a blob whose claim is held (the evictor). Returns the number of
    /// blobs that are clean after it.
    pub(crate) fn sync_pending(&self, reason: SyncReason, wait: bool) -> usize {
        self.sync_pending_with(reason, |id| {
            if wait {
                Some(self.claim_wait(id))
            } else {
                self.try_claim(id)
            }
        })
        .0
    }

    /// `sync_pending` with the claim of each blob from `claim`, which
    /// skips the blob with `None`. Returns the number of blobs that are
    /// clean after it and the number of chunks it made clean.
    pub(crate) fn sync_pending_with<'a>(
        &'a self,
        reason: SyncReason,
        mut claim: impl FnMut(BlobId) -> Option<Claim<'a>>,
    ) -> (usize, u64) {
        let (mut clean, mut chunks) = (0, 0);
        for cell in self.sync_cells() {
            let Some(claim) = claim(cell.id) else {
                continue;
            };
            match self.sync_blob(&claim, &cell, reason) {
                Ok(n) => {
                    chunks += n;
                    clean += usize::from(n > 0 && !cell.lock().map.is_dirty());
                }
                Err(Error::NotFound) => {}
                Err(e) => warn!("tier: sync point of {} failed: {e}", cell.id),
            }
        }
        (clean, chunks)
    }

    /// One round of the sync points of `with_synced_room`. Runs the sync
    /// point of every blob with sync work whose claim is free now and that
    /// has a chunk the sync point would make clean (`ChunkState::cleanable`;
    /// without one it would sync L2 and commit nothing). It skips a blob
    /// whose sync point in an earlier round of the same call made nothing
    /// clean while its state is the same as after that sync point (`tried`):
    /// no write and no upload of it came since. Waits for no claim.
    /// Returns the number of chunks it made clean, and the blobs whose
    /// claim another job (not a fetch) holds: their upload or sync point
    /// may make chunks clean a moment later. Those include the blobs whose
    /// sync point committed and has not released its claim yet
    /// (`Tier::synced_claims`), though they have no sync work left.
    pub(crate) fn sync_for_room(
        &self,
        tried: &mut HashMap<BlobId, RoomMark>,
    ) -> (u64, Vec<BlobId>) {
        let (mut chunks, mut busy) = (0, Vec::new());
        for cell in self.sync_cells() {
            let id = cell.id;
            let Some(claim) = self.try_claim(id) else {
                if self.non_fetch_claim_held(id) {
                    busy.push(id);
                }
                continue;
            };
            let mark = {
                let st = cell.lock();
                if !(0..st.map.count()).any(|k| st.cleanable(k)) {
                    continue;
                }
                RoomMark::of(&st)
            };
            if tried.get(&id) == Some(&mark) {
                continue;
            }
            match self.sync_blob(&claim, &cell, SyncReason::Evict) {
                Ok(n) if n > 0 => {
                    chunks += n;
                    tried.remove(&id);
                }
                Ok(_) | Err(Error::NotFound) => {
                    tried.insert(id, RoomMark::of(&cell.lock()));
                }
                Err(e) => {
                    warn!("tier: sync point of {id} failed: {e}");
                    tried.insert(id, RoomMark::of(&cell.lock()));
                }
            }
        }
        for id in self.synced_claims() {
            if !busy.contains(&id) {
                busy.push(id);
            }
        }
        (chunks, busy)
    }

    /// A sync point of blob `id` for an application's `fsync`, if uploads
    /// of it wait for one. Waits for the blob's claim.
    pub(crate) fn sync_point(&self, id: BlobId, reason: SyncReason) -> Result<u64> {
        let Some(cell) = lock(&self.chunks).get(&id).cloned() else {
            return Ok(0);
        };
        if !cell.pending.load(Ordering::SeqCst) && !cell.lock().cleanable_unsynced() {
            return Ok(0);
        }
        let claim = self.claim_wait(id);
        let r = self.sync_blob(&claim, &cell, reason);
        let _ = self.sync_hook(id, SyncStep::Release);
        r
    }

    /// The cells with uploads that wait for a sync point.
    fn pending_cells(&self) -> Vec<Arc<ChunkCell>> {
        lock(&self.chunks)
            .values()
            .filter(|c| c.pending.load(Ordering::SeqCst))
            .cloned()
            .collect()
    }

    /// The cells whose sync point would make a chunk clean: those with
    /// uploads that wait for one, and those with a chunk that needs no
    /// upload (`ChunkState::cleanable_unsynced`). Each cell is locked
    /// after the table lock is gone.
    fn sync_cells(&self) -> Vec<Arc<ChunkCell>> {
        let cells: Vec<Arc<ChunkCell>> = lock(&self.chunks).values().cloned().collect();
        cells
            .into_iter()
            .filter(|c| c.pending.load(Ordering::SeqCst) || c.lock().cleanable_unsynced())
            .collect()
    }

    /// Some sync point would make a chunk clean (`sync_cells`).
    pub(crate) fn has_sync_work(&self) -> bool {
        let cells: Vec<Arc<ChunkCell>> = lock(&self.chunks).values().cloned().collect();
        cells
            .iter()
            .any(|c| c.pending.load(Ordering::SeqCst) || c.lock().cleanable_unsynced())
    }

    /// The sync point of the claimed blob of `cell` (see the crate docs,
    /// "Sync points"): sets the L2 blob to the blob's length if needed,
    /// syncs the L2 blob that the uploads since the last sync point wrote
    /// into, then the L1 file they read from, then marks every chunk
    /// whose slots are all uploaded clean, with its `data` bits, in one
    /// durable commit. Nothing relies on L2 alone before that commit. A
    /// failed sync of L2 or L1 sends the uploaded slots back to their
    /// upload. Returns the number of chunks made clean.
    pub(crate) fn sync_blob(
        &self,
        claim: &Claim<'_>,
        cell: &ChunkCell,
        reason: SyncReason,
    ) -> Result<u64> {
        let id = cell.id;
        let started = Instant::now();
        // A blob deleted since the caller found its cell: its L2 blob must
        // not be opened or created again (see `drop_cell`). Its uploads
        // wait for no sync point any more: an unlinked file that is still
        // open would otherwise keep `has_sync_work` true until its close.
        if let Err(e) = self.meta.blob(id) {
            if matches!(e, Error::NotFound) {
                self.requeue(cell);
            }
            return Err(e);
        }
        // The L2 length below is the one of memory: it must be in the
        // metadata first (see `upload_slots`).
        self.persist_unsaved(cell)?;
        {
            let st = cell.lock();
            if !st.touched.any() && !(0..st.map.count()).any(|k| st.cleanable(k)) {
                return Ok(0);
            }
        }
        let l2 = self.l2.as_ref().ok_or(Error::NotFound)?;
        let dst = self.l2_target(claim, cell, &**l2)?;
        self.set_l2_len(claim, cell, &*dst)?;
        if let Err(e) = self.sync_hook(id, SyncStep::L2).and_then(|()| dst.sync()) {
            self.requeue(cell);
            return Err(e);
        }
        let l1 = self
            .sync_hook(id, SyncStep::L1)
            .and_then(|()| match self.l1.open(id, false) {
                Ok(f) => f.sync(),
                // An empty blob that nobody opened has no L1 file.
                Err(Error::NotFound) if cell.lock().map.size == 0 => Ok(()),
                Err(e) => Err(e),
            });
        if let Err(e) = l1 {
            self.requeue(cell);
            return Err(e);
        }
        self.sync_hook(id, SyncStep::Commit)?;
        if claim.cancel.load(Ordering::SeqCst) {
            return Err(Error::NotFound);
        }
        // Before the commit clears `pending`: a write-side caller then sees
        // sync work until the claim is released (`with_synced_room`).
        self.mark_synced(claim);
        let mut st = cell.lock();
        // Everything uploaded so far is on disk in L2 now.
        let synced = std::mem::take(&mut st.unsynced.bytes);
        st.unsynced.since = None;
        self.unsynced_sub(synced);
        let chunks: Vec<u64> = if cell.unsaved.load(Ordering::SeqCst) {
            Vec::new()
        } else {
            (0..st.map.count()).filter(|&k| st.cleanable(k)).collect()
        };
        if chunks.is_empty() {
            // Synced, but every chunk still waits for an upload.
            drop(st);
            if let Some(m) = &self.metrics {
                m.sync_point(reason, started.elapsed());
            }
            return Ok(0);
        }
        let mut map = st.map.clone();
        let early = cell.early.load(Ordering::SeqCst);
        let (mut early_n, mut again_n) = (0u64, 0u64);
        for &k in &chunks {
            let (a, b) = map.chunk_slots(k);
            let mut wrote = false;
            for s in a..b {
                if st.touched.get(s) {
                    map.data.set(s, st.pend.get(s));
                    wrote |= st.pend.get(s);
                }
            }
            if wrote {
                early_n += u64::from(early);
                again_n += u64::from(map.l2.get(k));
            }
            map.dirty.set(k, false);
            map.l2.set(k, true);
            map.unchecked.set(k, false);
        }
        if let Err(e) = self.meta.write_chunks_slots(id, &map, &chunks) {
            // Unknown whether it was written: memory keeps the chunks
            // dirty, and the next persist writes them dirty again.
            cell.unsaved.store(true, Ordering::SeqCst);
            return Err(e);
        }
        st.map = map;
        st.l2_blob = true;
        for &k in &chunks {
            let (a, b) = st.map.chunk_slots(k);
            st.touched.set_range(a, b, false);
            st.slot_ms.remove(&k);
            st.mem[k as usize].uploaded = self.upload_seq.fetch_add(1, Ordering::SeqCst) + 1;
        }
        if !st.touched.any() {
            self.forget_unsynced(cell, &mut st);
        }
        cell.set_holes(&st);
        let clean = !st.map.is_dirty();
        drop(st);
        if let Some(m) = &self.metrics {
            m.sync_point(reason, started.elapsed());
            m.chunks_synced(id, early_n, again_n);
            // The blob is uploaded once its writers are gone; a sync point
            // with a writer open (`Bound`, `Fsync`) leaves the count to the
            // close of the last writer, or to the next sync point. The flag
            // is set before the writers are read: a last writer that
            // closes in between finds it set and counts the blob, and the
            // swap here then finds it taken.
            if clean {
                cell.uncounted.store(true, Ordering::SeqCst);
                if self.open_count(id).writers == 0 && cell.uncounted.swap(false, Ordering::SeqCst)
                {
                    m.blob_synced(id);
                }
            }
        }
        debug!(
            "tier: sync point of blob {id} ({}) made {} chunks clean",
            reason.as_str(),
            chunks.len()
        );
        Ok(chunks.len() as u64)
    }

    /// Sends the slots uploaded since the last sync point back to their
    /// upload after a failed sync: L2 or L1 may not have them on disk.
    /// Also for a blob found deleted, whose cell then waits for no sync
    /// point (its slots are never uploaded again). The length of the L2
    /// blob counts as unknown again (`l2_len`): the length change of the
    /// failed round (with its rewrite of the encrypted tail) may not be on
    /// disk either, and the next round sets it once more.
    fn requeue(&self, cell: &ChunkCell) {
        let mut st = cell.lock();
        let st = &mut *st;
        st.l2_len = None;
        for s in 0..st.touched.len() {
            if st.touched.get(s) {
                st.dirty_slots.set(s, true);
            }
        }
        st.touched.fill(false);
        self.forget_unsynced(cell, st);
    }

    /// Drops what a cell knows about uploads since its last sync point.
    /// The caller holds the cell lock; `touched` is empty.
    pub(crate) fn forget_unsynced(&self, cell: &ChunkCell, st: &mut ChunkState) {
        let bytes = std::mem::take(&mut st.unsynced.bytes);
        self.unsynced_sub(bytes);
        st.unsynced.since = None;
        st.unsynced.l2 = None;
        cell.pending.store(false, Ordering::SeqCst);
    }

    pub(crate) fn unsynced_sub(&self, n: u64) {
        if n == 0 {
            return;
        }
        let mut v = self.unsynced_total.load(Ordering::SeqCst);
        loop {
            match self.unsynced_total.compare_exchange_weak(
                v,
                v.saturating_sub(n),
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return,
                Err(now) => v = now,
            }
        }
    }

    /// Runs the test hook of a sync point step, outside every lock. An
    /// error stands for a failure of the step.
    #[cfg(test)]
    fn sync_hook(&self, id: BlobId, step: SyncStep) -> Result<()> {
        let hook = lock(&self.sync_hook).clone();
        match hook {
            Some(h) => h(id, step),
            None => Ok(()),
        }
    }

    #[cfg(not(test))]
    fn sync_hook(&self, _: BlobId, _: SyncStep) -> Result<()> {
        Ok(())
    }

    /// The L2 blob that the uploads of `cell`'s blob write into, under its
    /// claim: the one the uploads since the last sync point used, or the
    /// committed one. The first upload of a blob without one creates and
    /// commits an empty L2 blob (`ChunkState::l2_blob`); an old one, if
    /// any, holds nothing the metadata refers to. The file is kept in the
    /// cell for the sync point.
    fn l2_target(
        &self,
        claim: &Claim<'_>,
        cell: &ChunkCell,
        l2: &dyn BlobStore,
    ) -> Result<Arc<dyn BlobFile>> {
        let id = cell.id;
        let (have, fresh) = {
            let st = cell.lock();
            (st.unsynced.l2.clone(), !st.l2_blob)
        };
        if let Some(f) = have {
            return Ok(f);
        }
        claim.check_cancel()?;
        if fresh {
            let f = l2.create(id)?;
            let r = f.sync();
            drop(f);
            if let Err(e) = r.and_then(|()| l2.commit(id)) {
                if let Err(e2) = l2.abort(id) {
                    warn!("tier: abort of L2 temp blob {id} failed: {e2}");
                }
                return Err(e);
            }
            cell.lock().l2_blob = true;
        }
        let f: Arc<dyn BlobFile> = Arc::from(l2.open(id, true)?);
        cell.lock().unsynced.l2 = Some(Arc::clone(&f));
        Ok(f)
    }

    /// Gives the L2 blob `dst` the blob's length in memory, if the engine
    /// did not give it that one last (`ChunkState::l2_len`). Readers take
    /// from L2 only chunks with the `l2` bit, and must see the old bytes
    /// or the new ones of such a chunk, not a mix: a length change
    /// rewrites the encrypted tail (the 64 KiB slot that holds the shorter
    /// of the two lengths, unless it ends on a slot boundary), so it holds
    /// the `rewrite` lock if that chunk has the bit. Only the claim holder
    /// changes the length or the bits that this looks at.
    fn set_l2_len(&self, claim: &Claim<'_>, cell: &ChunkCell, dst: &dyn BlobFile) -> Result<()> {
        let size = {
            let st = cell.lock();
            if st.l2_len == Some(st.map.size) {
                return Ok(());
            }
            st.map.size
        };
        let old = dst.len()?;
        if old != size {
            let tail_read = {
                let short = old.min(size);
                short % CHUNK_ALIGN != 0 && {
                    let st = cell.lock();
                    let t = st.map.geometry.index(short - 1);
                    t < st.map.count() && st.map.l2.get(t)
                }
            };
            let _rewrite = if tail_read {
                Some(self.lock_rewrite(claim, cell)?)
            } else {
                None
            };
            dst.set_len(size)?;
        }
        let mut st = cell.lock();
        st.l2_len = Some(size);
        // L2 holds nothing past `size` now.
        st.stale = st
            .stale
            .map(|(a, b)| (a, b.min(size)))
            .filter(|(a, b)| a < b);
        Ok(())
    }

    /// The `rewrite` lock of `cell`, exclusively. Waits for the reads from
    /// L2 in progress in steps of `FETCH_WAIT`, and gives up when the claim
    /// is cancelled, so a slow read does not keep the claim from a delete.
    /// While it waits, new reads wait behind it (the lock prefers a
    /// waiting writer), so a stream of reads cannot starve the upload.
    fn lock_rewrite<'c>(
        &self,
        claim: &Claim<'_>,
        cell: &'c ChunkCell,
    ) -> Result<parking_lot::RwLockWriteGuard<'c, ()>> {
        loop {
            if let Some(g) = cell.rewrite.try_write_for(crate::FETCH_WAIT) {
                return Ok(g);
            }
            claim.check_cancel()?;
        }
    }

    /// Uploads the slots `want` of chunk `k` under the blob's claim, those
    /// of them that are still dirty: takes them (clears their dirty bits),
    /// reads them from L1, and writes those with data into the L2 blob in
    /// place; a slot of zeros is not written, and punched in L2 if L2 may
    /// have data there. Nothing is synced: the slots wait for a sync point
    /// (`ChunkState::touched`). A write that lands in a slot after it was
    /// taken marks it dirty again when it ends, so it is uploaded again. On
    /// an error the slots are dirty again. Returns the number of slots
    /// written.
    ///
    /// The L2 length is set to the length in memory, which is in the
    /// metadata (the upload skips a cell with unsaved bits), durably if it
    /// was a shrink (see `durable_change` in the metadata): a crash after a
    /// cut of the L2 blob then leaves no clean chunk past its end.
    fn upload_slots(
        &self,
        claim: &Claim<'_>,
        cell: &ChunkCell,
        l2: &dyn BlobStore,
        k: u64,
        want: &[u64],
    ) -> Result<u64> {
        let id = cell.id;
        let (size, in_l2, slots, maybe) = {
            let mut st = cell.lock();
            if k >= st.map.count()
                || !st.map.dirty.get(k)
                || !st.map.l1.get(k)
                || st.mem[k as usize].writing > 0
            {
                return Ok(0);
            }
            if cell.unsaved.load(Ordering::SeqCst) {
                debug!("tier: chunk {k} of blob {id} not uploaded, its chunk state is unsaved");
                return Ok(0);
            }
            let (a, b) = st.map.chunk_slots(k);
            let slots: Vec<u64> = want
                .iter()
                .copied()
                .filter(|&s| s >= a && s < b && st.dirty_slots.get(s))
                .collect();
            if slots.is_empty() {
                return Ok(0);
            }
            // L2 may have data in these slots: what an earlier upload put
            // there, or anything if the chunk's bits are unknown.
            let unknown = st.map.unchecked.get(k) && st.map.l2.get(k);
            let stale = |s: u64| {
                st.stale
                    .is_some_and(|(a, b)| s * SLOT_SIZE < b && (s + 1) * SLOT_SIZE > a)
            };
            let maybe: Vec<bool> = slots
                .iter()
                .map(|&s| {
                    unknown
                        || st.map.data.get(s)
                        || (st.touched.get(s) && st.pend.get(s))
                        || stale(s)
                })
                .collect();
            for &s in &slots {
                st.dirty_slots.set(s, false);
            }
            (st.map.size, st.map.l2.get(k), slots, maybe)
        };
        let r = self.write_slots(claim, cell, l2, size, in_l2, &slots, &maybe);
        let mut st = cell.lock();
        let w = match r {
            Ok(w) => w,
            Err(e) => {
                for &s in &slots {
                    st.dirty_slots.set(s, true);
                }
                return Err(e);
            }
        };
        for (i, &s) in slots.iter().enumerate() {
            st.touched.set(s, true);
            st.pend.set(s, w.data[i]);
        }
        st.unsynced.bytes += w.bytes;
        st.unsynced.since.get_or_insert_with(Instant::now);
        cell.pending.store(true, Ordering::SeqCst);
        drop(st);
        self.unsynced_total.fetch_add(w.bytes, Ordering::SeqCst);
        let n = w.data.iter().filter(|d| **d).count() as u64;
        if let Some(m) = &self.metrics {
            m.slots_uploaded(id, n, w.bytes, w.again);
        }
        Ok(n)
    }

    /// The I/O of `upload_slots`: reads `slots` from L1 and writes them into
    /// the L2 blob (`maybe`: L2 may have data in the slot).
    #[allow(clippy::too_many_arguments)]
    fn write_slots(
        &self,
        claim: &Claim<'_>,
        cell: &ChunkCell,
        l2: &dyn BlobStore,
        size: u64,
        in_l2: bool,
        slots: &[u64],
        maybe: &[bool],
    ) -> Result<Written> {
        let id = cell.id;
        claim.check()?;
        let src: Box<dyn BlobFile> = match self.l1.open(id, false) {
            Err(Error::NotFound) if size == 0 => {
                self.create_empty_l1(id)?;
                self.l1.open(id, false)?
            }
            r => r?,
        };
        // The slots are read whole, also where L1 reports a hole: a hole
        // costs no device I/O, and some filesystems had bugs that reported
        // fresh data as a hole. A slot holds data if a byte is not zero.
        let range = |s: u64| (s * SLOT_SIZE, ((s + 1) * SLOT_SIZE).min(size));
        let mut bufs: Vec<Vec<u8>> = Vec::with_capacity(slots.len());
        let mut w = Written::default();
        for &s in slots {
            let (a, b) = range(s);
            let mut buf = vec![0u8; b.saturating_sub(a) as usize];
            let mut got = 0;
            while got < buf.len() {
                let n = src.read_at(&mut buf[got..], a + got as u64)?;
                if n == 0 {
                    // L1 is shorter than the metadata says (a write in
                    // progress): the rest reads as zeros, and the write
                    // marks the slot dirty again.
                    break;
                }
                got += n;
            }
            w.data.push(buf.iter().any(|&x| x != 0));
            bufs.push(buf);
        }
        drop(src);
        let io = w.data.iter().zip(maybe).any(|(d, m)| *d || *m);
        if !io && cell.lock().l2_len == Some(size) {
            // Zeros where L2 has none: nothing to write.
            return Ok(w);
        }
        claim.check()?;
        let dst = self.l2_target(claim, cell, l2)?;
        // The length first: growing the L2 blob rewrites the encrypted
        // tail at its old length, which lies in a chunk that is dirty (see
        // the crate docs). The slot writes then never grow it.
        self.set_l2_len(claim, cell, &*dst)?;
        // Readers take from L2 only chunks with the `l2` bit: they must see
        // the old bytes or the new ones of a slot, not a mix.
        let _rewrite = if in_l2 && io {
            Some(self.lock_rewrite(claim, cell)?)
        } else {
            None
        };
        for (i, &s) in slots.iter().enumerate() {
            claim.check()?;
            let (a, b) = range(s);
            if w.data[i] {
                dst.write_at(&bufs[i], a)?;
                w.bytes += b - a;
                w.again += u64::from(maybe[i]);
            } else if maybe[i] && b > a {
                // Zeros now where L2 had data: a hole there too. Where L2
                // cannot punch, the old bytes stay; the `data` bit, clear
                // once the chunk is clean, makes reads return zeros.
                match dst.punch_hole(a, b - a) {
                    Ok(()) | Err(Error::Unsupported) => {}
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(w)
    }

    // -- second eviction stage -------------------------------------------------

    /// Punches uploaded clean chunks out of L1 until the effective free
    /// space (minus `extra`) reaches `target`: blobs by their last access,
    /// oldest first, and within a blob the oldest upload first. Returns the
    /// number of chunks punched.
    ///
    /// Runs the sync points that wait first, like the evictor
    /// (`evict_to`): their chunks are punchable after them.
    #[cfg(test)]
    pub(crate) fn punch_pass(&self, target: u64, extra: u64) -> Result<u64> {
        if self.free_after(extra)? < i128::from(target) {
            let _ = self.sync_pending(SyncReason::Evict, false);
        }
        self.punch_clean(target, extra)
    }

    /// `punch_pass` without the sync points: punches only chunks that are
    /// clean already.
    pub(crate) fn punch_clean(&self, target: u64, extra: u64) -> Result<u64> {
        if self.punch_unsupported.load(Ordering::SeqCst) {
            return Ok(0);
        }
        let target = i128::from(target);
        let mut free = self.free_after(extra)?;
        if free >= target {
            return Ok(0);
        }
        let mut punched = 0u64;
        for (c, _) in self.meta.punch_candidates(crate::EVICT_BATCH)? {
            if free >= target || self.stopping() {
                break;
            }
            let Some(claim) = self.try_claim(c.id) else {
                continue;
            };
            // An error ends the blob, not the pass; the chunks punched
            // before it are counted.
            if let Err(e) = self.punch_blob(&claim, target, extra, &mut free, &mut punched) {
                warn!("tier: punching chunks of {} failed: {e}", c.id);
            }
        }
        if punched > 0 {
            info!("tier: punched {punched} uploaded chunks out of L1");
            self.space_freed();
        }
        Ok(punched)
    }

    /// Punches chunks of the claimed blob until `free` reaches `target`,
    /// adding each punched chunk to `punched`, also when an error ends it
    /// early.
    fn punch_blob(
        &self,
        claim: &Claim<'_>,
        target: i128,
        extra: u64,
        free: &mut i128,
        punched: &mut u64,
    ) -> Result<()> {
        let id = claim.id;
        // A pending undo of an eviction or an upload may still change the
        // bits: the metadata says nothing reliable until it is written.
        if !self.repair_one(id) {
            return Ok(());
        }
        let cell = self.chunk_cell(id)?;
        self.persist_unsaved(&cell)?;
        // Readers in the middle of a read keep the blob for this pass.
        let Ok(_excl) = cell.punch.try_write() else {
            debug!("tier: chunks of {id} not punched, reads in progress");
            return Ok(());
        };
        let order: Vec<u64> = {
            let st = cell.lock();
            let mut v: Vec<(u64, u64)> = (0..st.map.count())
                .filter(|&i| st.map.punchable(i))
                .map(|i| (st.mem[i as usize].uploaded, i))
                .collect();
            v.sort();
            v.into_iter().map(|(_, i)| i).collect()
        };
        if order.is_empty() || !self.meta.punch_allowed(id)? {
            return Ok(());
        }
        let file = self.l1.open(id, true)?;
        if let Some(m) = &self.metrics {
            m.relabel(id, || self.rule_of(m, id));
        }
        let mut freed = false;
        let run = || -> Result<()> {
            for k in order {
                if *free >= target || self.stopping() {
                    break;
                }
                claim.check()?;
                let mut st = cell.lock();
                let m = st.mem[k as usize];
                if !st.map.punchable(k) || m.writing > 0 || m.filling {
                    continue;
                }
                // The last chunk in L1 stays: a committed L1 file without
                // any chunk would still be open in handles, and a cache
                // fill must never put a new file in its place. A blob
                // whose last chunk is not in L1 (a sparse file of the read
                // cache) leaves L1 whole, through the first stage or the
                // read cache.
                if st.map.l1.count_ones() <= 1 {
                    break;
                }
                let (a, b) = st.map.chunk_range(k);
                // A hole in L1 (never written) frees nothing; punched, it would
                // only cost a copy of zeros from L2 at its next write, and the
                // space it never took would come off the blob's reservation.
                if !file.has_data(a, b - a)? {
                    continue;
                }
                // Out of L1 in the metadata first: after a crash between the
                // two steps the chunk is read from L2, which has it.
                st.map.l1.set(k, false);
                if let Err(e) = self.meta.write_chunks(id, &st.map, None) {
                    st.map.l1.set(k, true);
                    return Err(e);
                }
                // Checked again for every chunk, after the chunk left L1 in
                // the metadata: a rename or link since the candidate query
                // may have put the blob under a pinned path without
                // `upload_early`. The check reads the policy and the early
                // flag, which the retag after the rename or link writes, not
                // the rename itself. A retag that commits before this check
                // keeps the chunk in L1 (it is not punched yet). One that
                // commits after it is followed by the pin thread, queued
                // after the retag, which then sees the blob not wholly in L1
                // and runs `ensure_l1`; that waits for this claim and brings
                // the punched chunks back. Checked before the write, a retag
                // committing in between would leave the pin thread looking
                // at `in_l1` still set. A failed check counts as a refusal.
                let allowed = self.meta.punch_allowed(id);
                if !matches!(allowed, Ok(true)) {
                    // An error is logged by the caller.
                    if allowed.is_ok() {
                        debug!("tier: chunks of {id} may not be punched any more");
                    }
                    st.map.l1.set(k, true);
                    if let Err(e) = self.meta.write_chunks(id, &st.map, None) {
                        // Memory never has more than the metadata: the chunk
                        // counts as out of L1 (L2 has it) until a fill.
                        st.map.l1.set(k, false);
                        cell.set_holes(&st);
                        return Err(e);
                    }
                    allowed?;
                    break;
                }
                cell.set_holes(&st);
                if let Err(e) = file.punch_hole(a, b - a) {
                    if matches!(e, Error::Unsupported) {
                        // Nothing was punched: the chunk is still in L1, and
                        // no other chunk of this L1 can be punched either.
                        st.map.l1.set(k, true);
                        if self.meta.write_chunks(id, &st.map, None).is_err() {
                            st.map.l1.set(k, false);
                        }
                        cell.set_holes(&st);
                        warn!("tier: L1 cannot punch holes, the second eviction stage is off");
                        self.punch_unsupported.store(true, Ordering::SeqCst);
                        break;
                    }
                    // The chunk stays out of L1 (L2 has it); its space is lost
                    // until the blob leaves L1.
                    warn!("tier: punching chunk {k} of {id} failed: {e}");
                    continue;
                }
                drop(st);
                freed = true;
                *punched += 1;
                self.cache_forget(id, k);
                if let Some(m) = &self.metrics {
                    m.chunk_punched(id);
                }
                *free = self.free_after(extra)?;
            }
            Ok(())
        };
        // Also after an error: the chunks punched before it are gone.
        let r = run();
        if freed {
            // The punched bytes come off what the blob's reservation counts
            // as outstanding (see `outstanding_reservations`).
            self.invalidate_outstanding();
        }
        r
    }

    // -- backpressure ----------------------------------------------------------

    /// The L1 bytes a write of `start..end` to blob `id` newly allocates:
    /// the bytes past the end of the blob, the whole chunks it touches that
    /// were punched (they are copied back first), and, if the L1 file is
    /// sparse, up to that many of its bytes inside the blob. An overwrite of
    /// allocated bytes needs nothing. A blob that is not in L1 at all is
    /// fetched first, with its own space check, so only its growth counts.
    /// The bytes inside the blob's reservation (`end` at most the reserved
    /// length) need nothing either, except the punched chunks: the space
    /// they had came off the reservation when they were punched.
    pub(crate) fn write_need(&self, id: BlobId, start: u64, end: u64) -> u64 {
        let cell = match self.chunk_cell(id) {
            Ok(c) => c,
            Err(_) => return end - start,
        };
        let (beyond, refill, inside, l1_bytes) = {
            let st = cell.lock();
            let map = &st.map;
            let size = map.size;
            let beyond = end.saturating_sub(start.max(size));
            if !map.l1.any() && !map.dirty.any() {
                return beyond;
            }
            let count = map.count();
            let mut touched: BTreeSet<u64> = BTreeSet::new();
            if let Some((a, b)) = map.geometry.span(start, end) {
                touched.extend((a..=b).filter(|&i| i < count));
            }
            if end > size {
                touched.insert(ChunkMap::boundary(map.geometry, size, end));
            }
            let (mut refill, mut inside) = (0u64, 0u64);
            for &i in &touched {
                let (a, b) = map.chunk_range(i);
                if !map.l1.get(i) && !map.dirty.get(i) {
                    refill += b - a;
                } else {
                    inside += b.min(end).min(size).saturating_sub(a.max(start));
                }
            }
            let holes = map.holes().saturating_mul(map.geometry.size);
            (beyond, refill, inside, size.saturating_sub(holes))
        };
        if inside == 0 && beyond == 0 {
            return refill;
        }
        let reserved = self.reservation_of(id).unwrap_or(0);
        if end <= reserved {
            return refill;
        }
        let sparse = if inside > 0 {
            l1_bytes.saturating_sub(self.allocated_l1(id))
        } else {
            0
        };
        beyond + refill + inside.min(sparse)
    }

    /// Waits until L1 has room for a write of `start..end` to blob `id`
    /// (`write_need`) and takes that room: the returned grant counts the
    /// bytes as used for every other write until it is dropped, so two
    /// writes cannot both pass the check with the same free bytes. A write
    /// that allocates nothing passes at once. The room is the effective
    /// free space (free minus outstanding reservations) minus the grants
    /// of writes in progress. Wakes the evictor and the uploader when the
    /// free space after the write is below `min_free`. Fails after
    /// `write_wait_timeout` with `Error::NoSpace`, or with an I/O error if
    /// uploads to L2 are failing.
    pub(crate) fn wait_for_write_space(
        &self,
        id: BlobId,
        start: u64,
        end: u64,
    ) -> Result<Option<WriteGrant<'_>>> {
        if self.l2.is_none() || end <= start {
            return Ok(None);
        }
        let need = self.write_need(id, start, end);
        if need == 0 {
            // Nothing to wait for, but below `min_free` the workers should
            // not sleep until their next pass.
            if self.effective_free(0)? < self.cfg.min_free {
                self.kick();
            }
            return Ok(None);
        }
        if let Some(g) = self.take_write_space(need)? {
            return Ok(Some(g));
        }
        let started = Instant::now();
        let deadline = started + self.cfg.write_wait_timeout;
        self.space_waiters.fetch_add(1, Ordering::SeqCst);
        self.space_needed.fetch_add(need, Ordering::SeqCst);
        let _waiting = Waiting(self, need);
        info!("tier: write of {need} bytes to blob {id} waits for L1 space");
        loop {
            self.kick();
            if let Some(g) = self.take_write_space(need)? {
                self.report_wait(id, started.elapsed(), false);
                return Ok(Some(g));
            }
            let now = Instant::now();
            if now >= deadline || self.stopping() {
                self.report_wait(id, started.elapsed(), true);
                warn!(
                    "tier: write of {need} bytes to blob {id} gave up after waiting {:?} for L1 space",
                    started.elapsed()
                );
                if self.upload_failing.load(Ordering::SeqCst) {
                    return Err(Error::Io(std::io::Error::from_raw_os_error(libc::EIO)));
                }
                return Err(Error::NoSpace);
            }
            let g = lock(&self.space_mx);
            let wait = (deadline - now).min(SPACE_POLL);
            drop(
                self.space_cv
                    .wait_timeout(g, wait)
                    .unwrap_or_else(|e| e.into_inner()),
            );
        }
    }

    /// Takes `need` bytes for a write if the effective free space minus the
    /// grants of other writes holds them. Wakes the workers if the space
    /// left is below `min_free`.
    pub(crate) fn take_write_space(&self, need: u64) -> Result<Option<WriteGrant<'_>>> {
        let mut granted = lock(&self.write_granted);
        let free = self.effective_free(*granted)?;
        if free < self.cfg.min_free.saturating_add(need) {
            self.kick();
        }
        if free < need {
            return Ok(None);
        }
        *granted += need;
        Ok(Some(WriteGrant(self, need)))
    }

    fn report_wait(&self, id: BlobId, waited: Duration, timed_out: bool) {
        if let Some(m) = &self.metrics {
            m.write_waited(self.rule_of(m, id), waited, timed_out);
        }
    }

    /// Wakes the writers that wait for space.
    pub(crate) fn space_freed(&self) {
        let _g = lock(&self.space_mx);
        self.space_cv.notify_all();
    }

    /// Wakes the evictor and the upload workers now, at most every
    /// `KICK_INTERVAL`.
    pub(crate) fn kick(&self) {
        {
            let mut last = lock(&self.last_kick);
            if last.is_some_and(|t| t.elapsed() < KICK_INTERVAL) {
                return;
            }
            *last = Some(Instant::now());
        }
        let _g = lock(&self.sleep);
        self.sleep_cv.notify_all();
    }

    /// A write recorded new dirty chunks: nothing to do unless writers
    /// wait, which the upload workers then serve first.
    pub(crate) fn chunk_written(&self) {
        if self.space_waiters.load(Ordering::SeqCst) > 0 {
            self.kick();
        }
    }

    /// Dirty chunks per rule over the blobs that are uploaded, for the
    /// `chunks_dirty` gauge: one metadata query. The rule of a blob is the
    /// one its metrics entry has (set when it was written, fetched,
    /// uploaded or evicted), so a move since then shows at its next
    /// upload; only blobs without an entry cost a path lookup.
    pub(crate) fn dirty_chunks_by_rule(
        &self,
        m: &tierfs_metrics::Metrics,
    ) -> Result<HashMap<tierfs_metrics::RuleLabel, u64>> {
        let mut out: HashMap<tierfs_metrics::RuleLabel, u64> = HashMap::new();
        for (id, n) in self.meta.dirty_chunk_counts(crate::GAUGE_DIRTY_LIMIT)? {
            let rule = m.tracked_rule(id).unwrap_or_else(|| self.rule_of(m, id));
            *out.entry(rule).or_default() += n;
        }
        Ok(out)
    }
}

/// How a read from L2 treats one slot (see the crate docs, "Slots").
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SlotRead {
    /// Read L2 as it is: the chunk is dirty or unchecked, so its bits say
    /// nothing.
    AsIs,
    /// Zeros, without a read of L2 (`ChunkMap::known_zero`).
    Zero,
    /// Read L2; the slot must not read as a hole
    /// (`ChunkMap::expects_data`).
    Data,
}

/// The reads from L2 of a byte range, slot by slot, up to the length of
/// the blob. Made from the chunk bits under the cell lock, used after.
pub(crate) struct SlotPlan {
    first: u64,
    kinds: Vec<SlotRead>,
    size: u64,
}

impl SlotPlan {
    pub(crate) fn new(map: &ChunkMap, off: u64, len: u64) -> Self {
        let end = off.saturating_add(len).min(map.size);
        let first = off / SLOT_SIZE;
        let mut kinds = Vec::new();
        if off < end {
            for s in first..=(end - 1) / SLOT_SIZE {
                kinds.push(if map.expects_data(s) {
                    SlotRead::Data
                } else if map.known_zero(s) {
                    SlotRead::Zero
                } else {
                    SlotRead::AsIs
                });
            }
        }
        SlotPlan {
            first,
            kinds,
            size: map.size,
        }
    }

    fn kind(&self, s: u64) -> SlotRead {
        s.checked_sub(self.first)
            .and_then(|i| self.kinds.get(i as usize).copied())
            .unwrap_or(SlotRead::AsIs)
    }
}

/// Why `read_planned` failed.
pub(crate) enum PlanErr {
    Io(Error),
    /// The slot has data, and L2 returned a hole for it.
    Hole(u64),
}

impl PlanErr {
    /// The error for the caller. A hole is logged and counted
    /// (`slot_hole_errors_total`) and fails as `Error::Corrupt` (`EIO`).
    pub(crate) fn into_error(self, tier: Option<&Tier>, id: BlobId) -> Error {
        match self {
            PlanErr::Io(e) => e,
            PlanErr::Hole(s) => hole_error(tier.and_then(|t| t.metrics.as_deref()), id, s),
        }
    }
}

impl From<Error> for PlanErr {
    fn from(e: Error) -> Self {
        PlanErr::Io(e)
    }
}

/// The error of a slot `s` of blob `id` that has data and reads as a hole
/// from L2: logged and counted.
pub(crate) fn hole_error(m: Option<&Metrics>, id: BlobId, s: u64) -> Error {
    error!("tier: slot {s} of blob {id} reads as a hole from L2, but it was uploaded with data");
    if let Some(m) = m {
        m.slot_hole_error(id);
    }
    Error::Corrupt(format!(
        "slot {s} of blob {id} in L2 is a hole, but it was uploaded with data"
    ))
}

/// Reads `buf` at `off` from the L2 file `f` as `plan` says: zeros for
/// `Zero` slots without a read, the bytes of L2 for the others. A `Data`
/// slot whose bytes read as zeros, or that the file ends in, is read again
/// whole: if all of it is zeros, or the file ends in it, it is a hole and
/// the read fails with `PlanErr::Hole`. Returns the bytes read, fewer only
/// at the end of the blob or of `f`.
pub(crate) fn read_planned(
    f: &dyn BlobFile,
    plan: &SlotPlan,
    buf: &mut [u8],
    off: u64,
) -> std::result::Result<usize, PlanErr> {
    if plan.kinds.iter().all(|k| *k == SlotRead::AsIs) {
        return Ok(f.read_at(buf, off)?);
    }
    let end = off.saturating_add(buf.len() as u64).min(plan.size);
    let mut pos = off;
    while pos < end {
        let reads = plan.kind(pos / SLOT_SIZE) != SlotRead::Zero;
        let mut stop = (pos / SLOT_SIZE + 1).saturating_mul(SLOT_SIZE).min(end);
        while stop < end && (plan.kind(stop / SLOT_SIZE) != SlotRead::Zero) == reads {
            stop = (stop / SLOT_SIZE + 1).saturating_mul(SLOT_SIZE).min(end);
        }
        let (a, b) = ((pos - off) as usize, (stop - off) as usize);
        if !reads {
            buf[a..b].fill(0);
            pos = stop;
            continue;
        }
        let mut got = 0usize;
        while a + got < b {
            let n = f.read_at(&mut buf[a + got..b], pos + got as u64)?;
            if n == 0 {
                break;
            }
            got += n;
        }
        let have = pos + got as u64;
        for s in pos / SLOT_SIZE..=(stop - 1) / SLOT_SIZE {
            if plan.kind(s) != SlotRead::Data {
                continue;
            }
            let sa = (s * SLOT_SIZE).max(pos);
            let sb = ((s + 1) * SLOT_SIZE).min(stop);
            let short = have < sb;
            let zeros = buf[(sa - off) as usize..(have.clamp(sa, sb) - off) as usize]
                .iter()
                .all(|&x| x == 0);
            if (short || zeros) && slot_is_hole(f, s, plan.size)? {
                return Err(PlanErr::Hole(s));
            }
        }
        if have < stop {
            return Ok((have - off) as usize);
        }
        pos = stop;
    }
    Ok((end.max(off) - off) as usize)
}

/// Slot `s` of `f` (a blob of `size` bytes) reads as zeros as a whole, or
/// `f` ends before the end of the slot.
fn slot_is_hole(f: &dyn BlobFile, s: u64, size: u64) -> Result<bool> {
    let a = s * SLOT_SIZE;
    let b = ((s + 1) * SLOT_SIZE).min(size);
    let mut buf = vec![0u8; b.saturating_sub(a) as usize];
    let mut got = 0;
    while got < buf.len() {
        let n = f.read_at(&mut buf[got..], a + got as u64)?;
        if n == 0 {
            return Ok(true);
        }
        got += n;
    }
    Ok(buf.iter().all(|&x| x == 0))
}

/// The `data` bits of a blob from its bytes in order, for a whole-blob
/// upload: a slot has data if some byte of it is not zero.
pub(crate) struct SlotScanner {
    pos: u64,
    bits: Bits,
}

impl SlotScanner {
    pub(crate) fn new(size: u64) -> Self {
        SlotScanner {
            pos: 0,
            bits: Bits::new(slot_count(size), false),
        }
    }

    /// The next bytes of the blob.
    pub(crate) fn update(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            let s = self.pos / SLOT_SIZE;
            if s >= self.bits.len() {
                self.bits.resize(s + 1, false);
            }
            let room = ((s + 1) * SLOT_SIZE - self.pos) as usize;
            let n = room.min(data.len());
            if !self.bits.get(s) && data[..n].iter().any(|&x| x != 0) {
                self.bits.set(s, true);
            }
            self.pos += n as u64;
            data = &data[n..];
        }
    }

    /// The bits of a blob of `len` bytes (the bytes seen so far).
    pub(crate) fn finish(mut self, len: u64) -> Bits {
        self.bits.resize(slot_count(len), false);
        self.bits
    }
}

/// Marks a cell as uploaded by one worker (`ChunkCell::uploading`) until
/// dropped.
pub(crate) struct Uploading<'a>(&'a ChunkCell);

impl<'a> Uploading<'a> {
    pub(crate) fn try_new(cell: &'a ChunkCell) -> Option<Self> {
        cell.uploading
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
            .then_some(Uploading(cell))
    }
}

impl Drop for Uploading<'_> {
    fn drop(&mut self) {
        self.0.uploading.store(false, Ordering::SeqCst);
    }
}

/// How often a waiting write checks the free space again.
const SPACE_POLL: Duration = Duration::from_millis(50);
/// Least time between two wake-ups of the background workers by writes.
const KICK_INTERVAL: Duration = Duration::from_millis(20);

/// L1 space taken by a write in progress (`Tier::write_granted`), given
/// back when dropped.
pub(crate) struct WriteGrant<'a>(&'a Tier, u64);

impl Drop for WriteGrant<'_> {
    fn drop(&mut self) {
        let mut g = lock(&self.0.write_granted);
        *g = g.saturating_sub(self.1);
    }
}

/// Counts a waiting writer in `space_waiters`, and its bytes in
/// `space_needed`, until dropped.
struct Waiting<'a>(&'a Tier, u64);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.space_waiters.fetch_sub(1, Ordering::SeqCst);
        self.0.space_needed.fetch_sub(self.1, Ordering::SeqCst);
    }
}
