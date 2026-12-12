//! The chunk state of blobs in memory, and the parts of the engine that
//! work on single chunks: the write path's marking and refilling, reads
//! that span L1 and L2, the uploads of single chunks, and the second
//! eviction stage that punches uploaded chunks out of L1. See the crate
//! docs ("Chunks") for the model and the lock order.

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};
use std::thread::ThreadId;
use std::time::{Duration, Instant, SystemTime};

use log::{debug, error, info, warn};
use sha2::{Digest, Sha256};
use tierfs_core::{
    BlobFile, BlobId, BlobStore, ChunkHash, ChunkMap, Error, Geometry, LayerUpdate, Result,
    CHUNK_ALIGN,
};

use crate::{lock, read_full, Claim, Tier, COPY_BUF};
use tierfs_metrics::HoleForce;
use tierfs_metrics::Refill;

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
    /// An early upload skipped the chunk because it had holes in L1, and
    /// the chunk was dirty ever since. Counts the chunk in
    /// `chunks_deferred_holes_total` once per such episode. Cleared on
    /// every change to clean (`upload_chunk`, `Tier::change_cell_if`);
    /// a new cell starts without it.
    pub(crate) hole_deferred: bool,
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
}

impl ChunkState {
    /// Fits `mem` to the chunks of `map`. New chunks get a fresh
    /// generation.
    fn fit_mem(&mut self) {
        let n = self.map.count() as usize;
        let old = self.mem.len();
        self.mem.resize(n, ChunkMem::default());
        for i in old..n {
            self.bump_gen(i as u64);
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
}

impl ChunkCell {
    pub(crate) fn lock(&self) -> MutexGuard<'_, ChunkState> {
        lock(&self.st)
    }

    fn set_holes(&self, st: &ChunkState) {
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
        let f: Arc<dyn BlobFile> = Arc::from(l2.open(self.cell.id, false)?);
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
            let f = if from_l1 {
                Arc::clone(&self.l1)
            } else {
                self.l2_file()?
            };
            let n = f.read_at(&mut buf[a..b], s)?;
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
    pub(crate) cell: Arc<ChunkCell>,
    pub(crate) file: Arc<dyn BlobFile>,
}

impl BlobFile for L2File {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        let _rewrite = self.cell.rewrite.read();
        self.file.read_at(buf, offset)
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
            }
        }
        for i in bump {
            st.bump_gen(i);
            if let Some(m) = st.mem.get_mut(i as usize) {
                m.last_write = Some(now);
            }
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
enum Filled {
    /// Every chunk the pick chose is in L1.
    Done(usize),
    /// Stopped for a length change of another thread (only with a claim).
    Yielded(usize),
}

/// What one chunk upload did.
enum ChunkUpload {
    /// The chunk is clean now.
    Clean(u64),
    /// Written during the upload, or not dirty any more: stays as it is.
    Skipped,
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
            let st = ChunkState {
                mem: vec![ChunkMem::default(); map.count() as usize],
                next_gen: 0,
                l2_blob: map.l2.any(),
                map,
                fills: 0,
                resizing: false,
                resize_waiting: 0,
                resize_owner: None,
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
            });
            if table.len() >= CELL_PRUNE_AT {
                // A cell with unsaved bits stays until they are written.
                let before = table.len();
                table.retain(|_, c| Arc::strong_count(c) > 1 || c.unsaved.load(Ordering::SeqCst));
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
        if lock(&self.chunks).remove(&id).is_some() {
            self.cells_gen.fetch_add(1, Ordering::SeqCst);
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
        if let Err(e) = self.meta.write_chunks(id, &map, None) {
            cell.unsaved.store(true, Ordering::SeqCst);
            return Err(e);
        }
        cell.unsaved.store(false, Ordering::SeqCst);
        st.l2_blob |= map.l2.any();
        st.map = map;
        st.fit_mem();
        // A chunk that is not dirty any more (a whole-blob upload made it
        // clean, say) is no longer held back for its holes.
        let ChunkState { map, mem, .. } = &mut *st;
        for (i, m) in mem.iter_mut().enumerate() {
            if m.hole_deferred && !map.dirty.get(i as u64) {
                m.hole_deferred = false;
            }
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
    /// (`L2File`).
    pub(crate) fn open_l2_for_handle(&self, id: BlobId) -> Result<Arc<dyn BlobFile>> {
        let l2 = self.l2.as_ref().ok_or(Error::NotFound)?;
        let cell = self.chunk_cell(id)?;
        let file: Arc<dyn BlobFile> = Arc::from(l2.open(id, false)?);
        Ok(Arc::new(L2File { cell, file }))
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
                }
            }
            let mark = WriteMark {
                tier: self,
                cell: Arc::clone(cell),
                touched: touched.into_iter().filter(|&i| i < count).collect(),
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
        let ranges: Vec<(u64, u64, u64)> = {
            let st = cell.lock();
            chunks
                .iter()
                .map(|&i| {
                    let (a, b) = st.map.chunk_range(i);
                    (i, a, b)
                })
                .collect()
        };
        let hashes = self.meta.chunk_hashes(cell.id)?;
        let mut buf = Vec::new();
        for (i, a, b) in ranges {
            // The whole chunk first: it reaches L1 only if it matches the
            // digest of its upload.
            buf.resize((b - a) as usize, 0);
            let mut off = 0usize;
            while off < buf.len() {
                check()?;
                let n = (buf.len() - off).min(COPY_BUF);
                read_full(&*src, &mut buf[off..off + n], a + off as u64)?;
                off += n;
            }
            self.check_chunk(cell.id, i, &buf, hashes.get(&i))?;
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

    /// Checks the bytes of chunk `i` of blob `id`, read from L2, against
    /// the digest stored at its upload (if there is one). A mismatch means
    /// L2 returned an older or foreign copy of the chunk (for example an
    /// encrypted chunk of an earlier upload, which still decrypts): an
    /// error, logged and counted, and the caller must not use the bytes.
    pub(crate) fn check_chunk(
        &self,
        id: BlobId,
        i: u64,
        data: &[u8],
        want: Option<&ChunkHash>,
    ) -> Result<()> {
        let Some(want) = want else {
            return Ok(());
        };
        if chunk_digest(data) == *want {
            return Ok(());
        }
        error!("tier: chunk {i} of blob {id} read from L2 does not match the digest of its upload");
        if let Some(m) = &self.metrics {
            m.chunk_hash_mismatch(id);
        }
        Err(Error::Corrupt(format!(
            "chunk {i} of blob {id} in L2 does not match its digest"
        )))
    }

    /// Checks a whole copy of blob `id` of `size` bytes (a fetch's
    /// temporary blob) against the digests of its chunks.
    pub(crate) fn check_copy(&self, id: BlobId, copy: &dyn BlobFile, size: u64) -> Result<()> {
        let hashes = self.meta.chunk_hashes(id)?;
        if hashes.is_empty() {
            return Ok(());
        }
        let map = self.meta.chunks(id)?;
        let mut buf = Vec::new();
        let mut idx: Vec<u64> = hashes.keys().copied().collect();
        idx.sort_unstable();
        for i in idx {
            if i >= map.count() || map.dirty.get(i) {
                continue;
            }
            let (a, b) = map.geometry.range(i);
            let (a, b) = (a.min(size), b.min(size));
            buf.resize((b - a) as usize, 0);
            read_full(copy, &mut buf, a)?;
            self.check_chunk(id, i, &buf, hashes.get(&i))?;
        }
        Ok(())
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
    fn fill_chunks(
        &self,
        cell: &ChunkCell,
        l1: &dyn BlobFile,
        claim: Option<&Claim<'_>>,
        pick: impl Fn(&ChunkState) -> Vec<u64>,
    ) -> Result<Filled> {
        let me = std::thread::current().id();
        let mut done: BTreeSet<u64> = BTreeSet::new();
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
        Ok(true)
    }

    // -- chunk uploads -------------------------------------------------------

    /// Uploads the dirty chunks of blob `id` into its L2 blob in place, one
    /// claim per chunk. With `early`, only chunks not written for
    /// `chunk_quiet` (all of them while a write waits for space, or while
    /// L1 is below `min_free`), and of those only the ones without holes
    /// in L1 until they were not written for `chunk_hole_wait` (see
    /// `skip_holes`). Returns the number of chunks it made clean.
    pub(crate) fn upload_chunks(&self, l2: &dyn BlobStore, id: BlobId, early: bool) -> Result<u64> {
        let started = Instant::now();
        let cell = self.chunk_cell(id)?;
        let Some(_uploading) = Uploading::try_new(&cell) else {
            debug!("tier: chunks of {id} are uploaded by another worker");
            return Ok(0);
        };
        self.persist_unsaved(&cell)?;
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
        let now = Instant::now();
        let todo: Vec<(u64, Duration)> = {
            let st = cell.lock();
            let mut v: Vec<(Instant, u64, Duration)> = (0..st.map.count())
                .filter(|&i| st.map.dirty.get(i) && st.map.l1.get(i))
                .filter_map(|i| {
                    let m = st.mem[i as usize];
                    let age = match m.last_write {
                        Some(t) => now.duration_since(t),
                        None => since_load,
                    };
                    (age >= quiet && m.writing == 0).then(|| (m.last_write.unwrap_or(now), i, age))
                })
                .collect();
            // Oldest write first, so a waiting writer gets space soonest.
            v.sort();
            v.into_iter().map(|(_, i, age)| (i, age)).collect()
        };
        let todo: Vec<(u64, Option<HoleForce>)> =
            if early && !todo.is_empty() && !self.cfg.chunk_hole_wait.is_zero() {
                self.skip_holes(&cell, todo, pressed)
            } else {
                todo.into_iter().map(|(i, _)| (i, None)).collect()
            };
        if todo.is_empty() {
            return Ok(0);
        }
        if let Some(m) = &self.metrics {
            m.relabel(id, || self.rule_of(m, id));
        }
        let mut cleaned = 0u64;
        for (k, forced) in todo {
            if self.stopping() {
                break;
            }
            let Some(claim) = self.try_claim(id) else {
                debug!("tier: chunk upload of {id} stopped, the blob is busy");
                break;
            };
            // Deleted between two chunks: nothing to upload any more.
            self.meta.blob(id)?;
            let r = self.upload_chunk(&claim, &cell, l2, k);
            drop(claim);
            match r {
                Ok(ChunkUpload::Clean(bytes)) => {
                    cleaned += 1;
                    self.upload_failing
                        .store(false, std::sync::atomic::Ordering::SeqCst);
                    if let Some(m) = &self.metrics {
                        m.chunk_uploaded(id, bytes, early);
                        if let Some(why) = forced {
                            m.chunk_holes_forced(id, why);
                        }
                    }
                    // Uploaded chunks may be punched now.
                    if self.space_waiters.load(Ordering::SeqCst) > 0 {
                        self.kick();
                    }
                }
                Ok(ChunkUpload::Skipped) => {}
                Err(e) => {
                    if !matches!(e, Error::NotFound) && !self.stopping() {
                        self.upload_failing
                            .store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                    return Err(e);
                }
            }
        }
        if cleaned > 0 {
            let dirty = cell.lock().map.is_dirty();
            if !dirty && !early {
                if let Some(m) = &self.metrics {
                    // The blob is uploaded. Its bytes counted with each
                    // chunk (`chunk_uploaded`), so none here.
                    m.upload(id, 0, started.elapsed(), false);
                }
            }
            debug!("tier: uploaded {cleaned} chunks of blob {id}");
        }
        Ok(cleaned)
    }

    /// The chunks of `todo` (index, time since its last write) that an
    /// early upload takes now. A chunk that still has holes in L1 (a
    /// writer fills the file out of order, and one piece of the chunk has
    /// not arrived yet) is skipped: uploaded now, it would be dirty again
    /// when the rest arrives, and uploaded twice. So is a chunk that holds
    /// the end of the blob before the end of the chunk while the blob has
    /// a registered writer (one that wrote through its handle, see
    /// `FileState::writers`), since a writer that grows the file fills the
    /// rest; without a writer the file is taken as finished, and its last
    /// chunk goes up once quiet. A skipped chunk is taken once it was not
    /// written for `chunk_hole_wait`, marked with the reason for the
    /// metrics. A chunk that is a hole as a whole is taken as before
    /// (`upload_chunk` uploads it as a hole).
    ///
    /// Under pressure (`pressed`: a write waits for space, or L1 is below
    /// `min_free`) every chunk is taken without a look at its holes: the
    /// look costs a `SEEK_HOLE` per chunk, and the answer would change
    /// nothing. Only the chunks that an earlier pass skipped for their
    /// holes (`ChunkMem::hole_deferred`) count as forced by the pressure
    /// then.
    ///
    /// `BlobFile::has_hole` is only a hint: a hole it misses uploads the
    /// chunk early as before, a hole it reports wrongly delays the upload
    /// until `chunk_hole_wait`, the pressure or the end of the early rule.
    /// Skipping an upload is always safe, and so is taking every chunk:
    /// without the claim, or if the L1 file cannot be opened, every chunk
    /// is taken. The L1 file is opened under the blob's claim, which is
    /// given back before the uploads.
    fn skip_holes(
        &self,
        cell: &ChunkCell,
        todo: Vec<(u64, Duration)>,
        pressed: bool,
    ) -> Vec<(u64, Option<HoleForce>)> {
        let id = cell.id;
        let take_all =
            |todo: Vec<(u64, Duration)>| todo.into_iter().map(|(i, _)| (i, None)).collect();
        if pressed {
            let st = cell.lock();
            return todo
                .into_iter()
                .map(|(i, _)| {
                    let deferred = st.mem.get(i as usize).is_some_and(|m| m.hole_deferred);
                    (i, deferred.then_some(HoleForce::Pressure))
                })
                .collect();
        }
        let Some(claim) = self.try_claim(id) else {
            return take_all(todo);
        };
        let l1 = match self.l1.open(id, false) {
            Ok(f) => f,
            Err(e) => {
                debug!("tier: holes of blob {id} unknown, L1 file not opened: {e}");
                return take_all(todo);
            }
        };
        // While a writer is registered, the part of a chunk past the end
        // of the blob counts as a hole: the writer may grow the file.
        let writer = self.open_count(id).writers > 0;
        let ranges: Vec<(u64, u64, bool)> = {
            let st = cell.lock();
            todo.iter()
                .map(|&(i, _)| {
                    let (a, b) = st.map.chunk_range(i);
                    (a, b, writer && b < st.map.geometry.range(i).1)
                })
                .collect()
        };
        let mut take = Vec::with_capacity(todo.len());
        let mut deferred = Vec::new();
        for (&(i, age), &(a, b, short)) in todo.iter().zip(&ranges) {
            let holey = b > a
                && l1.has_data(a, b - a).unwrap_or(true)
                && (short
                    || l1.has_hole(a, b - a).unwrap_or_else(|e| {
                        debug!("tier: holes of chunk {i} of blob {id} unknown: {e}");
                        false
                    }));
            if !holey {
                take.push((i, None));
            } else if age >= self.cfg.chunk_hole_wait {
                take.push((i, Some(HoleForce::HoleWait)));
            } else {
                deferred.push(i);
            }
        }
        drop(l1);
        drop(claim);
        if !deferred.is_empty() {
            debug!(
                "tier: {} chunks of blob {id} wait for their holes to be filled",
                deferred.len()
            );
            let mut st = cell.lock();
            let mut new = 0;
            for i in deferred {
                // A chunk made clean meanwhile is no deferral.
                if !st.map.dirty.get(i) {
                    continue;
                }
                if let Some(m) = st.mem.get_mut(i as usize) {
                    if !m.hole_deferred {
                        m.hole_deferred = true;
                        new += 1;
                    }
                }
            }
            drop(st);
            if new > 0 {
                if let Some(m) = &self.metrics {
                    m.relabel(id, || self.rule_of(m, id));
                    m.chunks_deferred_holes(id, new);
                }
            }
        }
        take
    }

    /// The `rewrite` lock of `cell`, exclusively. Waits for the reads from
    /// L2 in progress in steps of `FETCH_WAIT`, and gives up when the claim
    /// is cancelled or the engine stops, so a slow read does not keep the
    /// claim from a delete. While it waits, new reads wait behind it (the
    /// lock prefers a waiting writer), so a stream of reads cannot starve
    /// the upload.
    fn lock_rewrite<'c>(
        &self,
        claim: &Claim<'_>,
        cell: &'c ChunkCell,
    ) -> Result<parking_lot::RwLockWriteGuard<'c, ()>> {
        loop {
            if let Some(g) = cell.rewrite.try_write_for(crate::FETCH_WAIT) {
                return Ok(g);
            }
            claim.check()?;
        }
    }

    /// Uploads chunk `k` under the blob's claim. See the crate docs
    /// ("Uploads of single chunks").
    ///
    /// Both files are opened here, under the claim, and not kept for the
    /// next chunk: between two chunks the claim is free, and a whole-blob
    /// upload (or a fetch) may replace the blob in a layer. A kept L2 handle
    /// would then write into the replaced blob, and the chunk would be
    /// marked uploaded while the current L2 blob has a hole there.
    fn upload_chunk(
        &self,
        claim: &Claim<'_>,
        cell: &ChunkCell,
        l2: &dyn BlobStore,
        k: u64,
    ) -> Result<ChunkUpload> {
        let id = cell.id;
        let started = Instant::now();
        let (gen, size, fresh, in_l2, (a, b)) = {
            let st = cell.lock();
            if k >= st.map.count() || !st.map.dirty.get(k) || !st.map.l1.get(k) {
                return Ok(ChunkUpload::Skipped);
            }
            // The upload sets the L2 length to the size in memory. Only
            // while memory has nothing unsaved is that size in the
            // metadata, durably if it was a shrink (see `durable_change`
            // in the metadata): a crash after a cut of the L2 blob then
            // leaves no clean chunk past its end.
            if cell.unsaved.load(Ordering::SeqCst) {
                debug!("tier: chunk {k} of blob {id} not uploaded, its chunk state is unsaved");
                return Ok(ChunkUpload::Skipped);
            }
            (
                st.mem[k as usize].gen,
                st.map.size,
                !st.l2_blob,
                st.map.l2.get(k),
                st.map.chunk_range(k),
            )
        };
        claim.check()?;
        let src: Box<dyn BlobFile> = match self.l1.open(id, false) {
            Err(Error::NotFound) if size == 0 => {
                self.create_empty_l1(id)?;
                self.l1.open(id, false)?
            }
            r => r?,
        };
        let mut buf = vec![0u8; (b - a) as usize];
        // A chunk that is a hole in L1 (never written since the file grew
        // over it, or a reservation) holds only zeros: it needs no data in
        // L2, only a hole there too. `SEEK_DATA` is only a hint: some
        // filesystems had bugs that reported fresh data as a hole. The
        // chunk is read anyway (a hole costs no device I/O) and counts as a
        // hole only if it is all zeros.
        let hole_hint = !src.has_data(a, b - a)?;
        let mut got = 0;
        while got < buf.len() {
            let n = src.read_at(&mut buf[got..], a + got as u64)?;
            if n == 0 {
                // L1 is shorter than the metadata says (a write in
                // progress): the rest reads as zeros, and the write keeps
                // the chunk dirty.
                break;
            }
            got += n;
        }
        // The chunk becomes clean below, and may be punched or evicted
        // then: the bytes read here must be on the L1 disk, not only in the
        // page cache, or a power failure could leave a clean chunk whose
        // L1 copy differs from L2.
        src.sync()?;
        drop(src);
        let hole = hole_hint && buf.iter().all(|&x| x == 0);
        if hole_hint && !hole {
            warn!("tier: L1 reports chunk {k} of blob {id} as a hole, but it has data");
        }
        claim.check()?;
        let digest = chunk_digest(&buf);
        if fresh {
            // No L2 blob for chunk uploads yet: start a new one. An old
            // one, if any, holds nothing the metadata refers to.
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
        let dst = l2.open(id, true)?;
        let old_len = dst.len()?;
        // Readers take from L2 only chunks with the `l2` bit. They must see
        // the old bytes or the new ones of such a chunk, not a mix: this
        // chunk if it has the bit, and the chunk that holds the shorter of
        // the two lengths if it has the bit and a length change rewrites
        // its encrypted tail (the 64 KiB piece that holds that end, unless
        // the end is on a piece boundary). Only one worker uploads the
        // chunks of a blob, and whole-blob jobs need the claim, so neither
        // the bits nor the length change after the check.
        let tail_read = {
            let short = old_len.min(size);
            old_len != size && short % CHUNK_ALIGN != 0 && {
                let st = cell.lock();
                let t = st.map.geometry.index(short - 1);
                t < st.map.count() && st.map.l2.get(t)
            }
        };
        let mut rewrite = if !fresh && (in_l2 || tail_read) {
            Some(self.lock_rewrite(claim, cell)?)
        } else {
            None
        };
        // The length first: growing the L2 blob rewrites the encrypted
        // tail at its old length, which lies in a chunk that is dirty (see
        // the crate docs). The chunk write then never grows it.
        if old_len != size {
            dst.set_len(size)?;
        }
        // A hole chunk past the old L2 length is a hole of the L2 blob now
        // (both stores leave growth sparse). Inside it, L2 may hold bytes
        // of an earlier upload: punch them, or write the zeros where L2
        // cannot punch.
        let mut write = !hole;
        if hole && a < old_len {
            match dst.punch_hole(a, b - a) {
                Ok(()) => {}
                Err(Error::Unsupported) => write = true,
                Err(e) => return Err(e),
            }
        }
        let mut off = 0usize;
        while write && off < buf.len() {
            claim.check()?;
            let n = (buf.len() - off).min(COPY_BUF);
            dst.write_at(&buf[off..off + n], a + off as u64)?;
            off += n;
        }
        // The bytes are in place: readers may go on while they are synced.
        drop(rewrite.take());
        dst.sync()?;
        let mut st = cell.lock();
        let unchanged = k < st.map.count()
            && st.mem[k as usize].gen == gen
            && st.mem[k as usize].writing == 0
            && st.map.dirty.get(k);
        if !unchanged {
            debug!("tier: chunk {k} of blob {id} was written during its upload, stays dirty");
            if let Some(m) = &self.metrics {
                // Like a whole-blob upload that raced a write: the bytes
                // reached L2 and count, and the chunk stays dirty.
                m.upload(id, if write { b - a } else { 0 }, started.elapsed(), true);
            }
            return Ok(ChunkUpload::Skipped);
        }
        // The chunk was in this L2 blob already: written again after its
        // upload. A fresh L2 blob has no chunk yet.
        let again = !fresh && st.map.l2.get(k);
        st.map.l2.set(k, true);
        st.map.dirty.set(k, false);
        let seq = self.upload_seq.fetch_add(1, Ordering::SeqCst) + 1;
        st.mem[k as usize].uploaded = seq;
        st.mem[k as usize].hole_deferred = false;
        if let Err(e) = self.meta.write_chunks_hashed(id, &st.map, &[(k, digest)]) {
            // Unknown whether it was written. L2 has the data, so a clean
            // chunk in the metadata is right for now; but a later write
            // must mark it dirty there again, which it only does for a
            // chunk that is clean in memory, or for a cell with unsaved
            // bits. Dirty again in memory, so nothing punches it on this
            // run, and unsaved, so the metadata gets the dirty bit back.
            st.map.dirty.set(k, true);
            cell.unsaved.store(true, Ordering::SeqCst);
            return Err(e);
        }
        drop(st);
        if again {
            if let Some(m) = &self.metrics {
                m.chunk_reuploaded(id);
            }
        }
        Ok(ChunkUpload::Clean(if write { b - a } else { 0 }))
    }

    // -- second eviction stage -------------------------------------------------

    /// Punches uploaded clean chunks out of L1 until the effective free
    /// space (minus `extra`) reaches `target`: blobs by their last access,
    /// oldest first, and within a blob the oldest upload first. Returns the
    /// number of chunks punched.
    pub(crate) fn punch_pass(&self, target: u64, extra: u64) -> Result<u64> {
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

/// The digest of the plaintext of a chunk ([`ChunkHash`]): the first 16
/// bytes of its SHA-256.
pub(crate) fn chunk_digest(data: &[u8]) -> ChunkHash {
    let full = Sha256::digest(data);
    let mut out = [0u8; 16];
    out.copy_from_slice(&full[..16]);
    out
}

/// Computes the digests of the chunks of a blob from its bytes in order,
/// for a whole-blob upload.
pub(crate) struct ChunkHasher {
    geometry: Geometry,
    /// Chunk being hashed, and where it ends.
    idx: u64,
    end: u64,
    pos: u64,
    h: Sha256,
    out: Vec<(u64, ChunkHash)>,
}

impl ChunkHasher {
    pub(crate) fn new(geometry: Geometry) -> Self {
        ChunkHasher {
            geometry,
            idx: 0,
            end: geometry.range(0).1,
            pos: 0,
            h: Sha256::new(),
            out: Vec::new(),
        }
    }

    /// The next bytes of the blob.
    pub(crate) fn update(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            let room = (self.end - self.pos) as usize;
            let n = room.min(data.len());
            self.h.update(&data[..n]);
            self.pos += n as u64;
            data = &data[n..];
            if self.pos == self.end {
                self.next_chunk();
            }
        }
    }

    fn next_chunk(&mut self) {
        let h = std::mem::replace(&mut self.h, Sha256::new());
        let mut out = [0u8; 16];
        out.copy_from_slice(&h.finalize()[..16]);
        self.out.push((self.idx, out));
        self.idx += 1;
        self.end = self.geometry.range(self.idx).1;
    }

    /// The digests of every chunk of the bytes seen so far (the last chunk
    /// may be short; an empty blob has one empty chunk).
    pub(crate) fn finish(mut self) -> Vec<(u64, ChunkHash)> {
        if self.pos > self.geometry.range(self.idx).0 || self.out.is_empty() {
            self.next_chunk();
        }
        self.out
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
