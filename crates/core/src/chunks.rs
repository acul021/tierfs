//! The chunk state of a blob.
//!
//! A blob is split into chunks ([`Geometry`], 4 MiB by default). Each chunk
//! has three bits:
//!
//! - `l1`: L1 holds the chunk's current bytes. A chunk punched out of a
//!   sparse L1 file has `l1 = false`.
//! - `l2`: L2 holds a copy of the chunk that was synced. It is current
//!   unless `dirty` is set.
//! - `dirty`: L1 is newer than L2, or L2 has no copy yet.
//!
//! The tier engine keeps these invariants: a dirty chunk is in L1, and a
//! chunk that is not dirty is in L2. So a chunk is read from L1 if its `l1`
//! bit is set and from L2 otherwise, and L2 is only read where `l2` is set.
//!
//! The blob-level flags of [`crate::BlobState`] follow from the bits
//! ([`ChunkMap::layers`]): `in_l1` means every chunk is in L1, `in_l2`
//! every chunk has a copy in L2 (current unless `dirty`), and `dirty` means
//! some chunk is dirty. A blob of length 0 has one empty chunk, so it has
//! bits like any other blob (a new empty file is dirty until it is
//! uploaded).
//!
//! Whole-blob operations (fetch, eviction, whole uploads) change all bits at
//! once with [`ChunkMap::apply`]. A size change follows
//! [`ChunkMap::resize`].

use crate::LayerUpdate;

/// Chunk size of new blobs: 4 MiB, a multiple of the 64 KiB chunks of the
/// encrypted store, so a chunk never splits an encrypted chunk.
pub const CHUNK_SIZE: u64 = 4 << 20;

/// Every chunk boundary is a multiple of this: the 64 KiB plaintext chunks
/// of the encrypted store. A store may free only whole such chunks when it
/// punches a hole (`BlobFile::punch_hole`), so a chunk of a blob must never
/// split one.
pub const CHUNK_ALIGN: u64 = 64 << 10;

/// Largest file size tierfs accepts: 16 TiB. A write or truncation beyond
/// it fails with `EFBIG` ([`crate::Error::FileTooBig`]). The chunk bits
/// grow with the size (3 bits per chunk in the metadata, and about 50 bytes
/// per chunk in the memory of the tier engine while the file is in use), so
/// without a limit a `truncate` to an exabyte would exhaust the memory.
/// At this limit a blob has 4 Mi chunks.
pub const MAX_FILE_SIZE: u64 = 1 << 44;

/// Digest of the plaintext of one chunk as it was uploaded to L2: the
/// first 16 bytes of its SHA-256. The tier engine stores it with the upload
/// and checks it when it reads the whole chunk back from L2.
pub type ChunkHash = [u8; 16];

/// How a blob is split into chunks. Stored per blob, so that a later
/// version can give blobs different geometries without a schema change.
///
/// Chunk boundaries lie at `offset + k * size` for `k >= 0`. With an offset
/// above 0, chunk 0 is the short head `0..offset` and chunk `i >= 1` covers
/// `offset + (i - 1) * size .. offset + i * size`. Both values must be
/// multiples of [`CHUNK_ALIGN`], and `offset < size` ([`Geometry::is_valid`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Geometry {
    pub size: u64,
    pub offset: u64,
}

impl Default for Geometry {
    fn default() -> Self {
        Geometry::DEFAULT
    }
}

impl Geometry {
    /// 4 MiB chunks from offset 0.
    pub const DEFAULT: Geometry = Geometry {
        size: CHUNK_SIZE,
        offset: 0,
    };

    /// True if the values describe a usable geometry: a size above 0, both
    /// values multiples of [`CHUNK_ALIGN`], and the offset below the size.
    pub fn is_valid(&self) -> bool {
        self.size > 0
            && self.size.is_multiple_of(CHUNK_ALIGN)
            && self.offset.is_multiple_of(CHUNK_ALIGN)
            && self.offset < self.size
    }

    /// Index of the chunk that holds byte `pos`.
    pub fn index(&self, pos: u64) -> u64 {
        if self.offset == 0 {
            pos / self.size
        } else if pos < self.offset {
            0
        } else {
            1 + (pos - self.offset) / self.size
        }
    }

    /// Byte range `start..end` of chunk `i`, not limited by any length.
    pub fn range(&self, i: u64) -> (u64, u64) {
        if self.offset == 0 {
            let start = i.saturating_mul(self.size);
            (start, start.saturating_add(self.size))
        } else if i == 0 {
            (0, self.offset)
        } else {
            let start = self
                .offset
                .saturating_add((i - 1).saturating_mul(self.size));
            (start, start.saturating_add(self.size))
        }
    }

    /// Number of chunks of a blob of `len` bytes. At least 1: an empty blob
    /// has one empty chunk.
    pub fn count(&self, len: u64) -> u64 {
        if len == 0 {
            1
        } else {
            self.index(len - 1) + 1
        }
    }

    /// Chunks `first..=last` that the bytes `start..end` touch. `None` for
    /// an empty range.
    pub fn span(&self, start: u64, end: u64) -> Option<(u64, u64)> {
        (end > start).then(|| (self.index(start), self.index(end - 1)))
    }
}

/// A fixed-length bitmap.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Bits {
    words: Vec<u64>,
    len: u64,
}

impl Bits {
    /// `len` bits, all set to `value`.
    pub fn new(len: u64, value: bool) -> Self {
        let mut b = Bits {
            words: vec![0; len.div_ceil(64) as usize],
            len,
        };
        b.fill(value);
        b
    }

    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Bit `i`; false past the end.
    pub fn get(&self, i: u64) -> bool {
        i < self.len && self.words[(i / 64) as usize] & (1 << (i % 64)) != 0
    }

    /// Sets bit `i`. Ignored past the end.
    pub fn set(&mut self, i: u64, v: bool) {
        if i >= self.len {
            return;
        }
        let w = &mut self.words[(i / 64) as usize];
        if v {
            *w |= 1 << (i % 64);
        } else {
            *w &= !(1 << (i % 64));
        }
    }

    pub fn fill(&mut self, v: bool) {
        self.words.fill(if v { u64::MAX } else { 0 });
        self.clear_tail();
    }

    /// Changes the length. New bits get `value`.
    pub fn resize(&mut self, len: u64, value: bool) {
        let old = self.len;
        self.words.resize(len.div_ceil(64) as usize, 0);
        self.len = len;
        self.clear_tail();
        for i in old..len {
            self.set(i, value);
        }
    }

    /// Number of set bits.
    pub fn count_ones(&self) -> u64 {
        self.words.iter().map(|w| u64::from(w.count_ones())).sum()
    }

    pub fn any(&self) -> bool {
        self.words.iter().any(|w| *w != 0)
    }

    pub fn all(&self) -> bool {
        self.count_ones() == self.len
    }

    /// Little-endian bytes, `len.div_ceil(8)` of them.
    pub fn to_bytes(&self) -> Vec<u8> {
        let n = self.len.div_ceil(8) as usize;
        let mut out: Vec<u8> = self.words.iter().flat_map(|w| w.to_le_bytes()).collect();
        out.truncate(n);
        out
    }

    /// The inverse of [`Bits::to_bytes`]. Missing bytes read as 0, extra
    /// bytes and bits past `len` are ignored.
    pub fn from_bytes(bytes: &[u8], len: u64) -> Self {
        let mut b = Bits::new(len, false);
        for (wi, w) in b.words.iter_mut().enumerate() {
            let mut buf = [0u8; 8];
            let start = wi * 8;
            if start < bytes.len() {
                let end = (start + 8).min(bytes.len());
                buf[..end - start].copy_from_slice(&bytes[start..end]);
            }
            *w = u64::from_le_bytes(buf);
        }
        b.clear_tail();
        b
    }

    fn clear_tail(&mut self) {
        let rem = self.len % 64;
        if rem != 0 {
            if let Some(w) = self.words.last_mut() {
                *w &= (1u64 << rem) - 1;
            }
        }
    }
}

/// The chunk bits of one blob, with its length and geometry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkMap {
    pub geometry: Geometry,
    /// Plaintext length of the blob. The bitmaps have
    /// `geometry.count(size)` bits.
    pub size: u64,
    pub l1: Bits,
    pub l2: Bits,
    pub dirty: Bits,
}

impl ChunkMap {
    /// A map whose chunks all have the same bits, as a blob had before the
    /// chunk model (or as a whole-blob operation leaves it).
    pub fn uniform(size: u64, geometry: Geometry, in_l1: bool, in_l2: bool, dirty: bool) -> Self {
        let n = geometry.count(size);
        ChunkMap {
            geometry,
            size,
            l1: Bits::new(n, in_l1),
            l2: Bits::new(n, in_l2),
            dirty: Bits::new(n, dirty),
        }
    }

    /// Number of chunks.
    pub fn count(&self) -> u64 {
        self.geometry.count(self.size)
    }

    /// Byte range of chunk `i` within the blob (empty for the empty chunk
    /// of an empty blob).
    pub fn chunk_range(&self, i: u64) -> (u64, u64) {
        let (s, e) = self.geometry.range(i);
        (s.min(self.size), e.min(self.size))
    }

    /// Every chunk is in L1.
    pub fn in_l1(&self) -> bool {
        self.l1.all()
    }

    /// Every chunk has a copy in L2.
    pub fn in_l2(&self) -> bool {
        self.l2.all()
    }

    /// Some chunk is dirty.
    pub fn is_dirty(&self) -> bool {
        self.dirty.any()
    }

    /// Some chunk is in L1, but not all of them.
    pub fn l1_partial(&self) -> bool {
        self.l1.any() && !self.l1.all()
    }

    /// Chunks not in L1.
    pub fn holes(&self) -> u64 {
        self.count() - self.l1.count_ones()
    }

    /// The blob-level flags that follow from the bits.
    pub fn layers(&self) -> LayerUpdate {
        LayerUpdate {
            in_l1: Some(self.in_l1()),
            in_l2: Some(self.in_l2()),
            dirty: Some(self.is_dirty()),
        }
    }

    /// Applies a whole-blob change: each given flag sets the bit of every
    /// chunk, except that `dirty = true` marks only the chunks in L1 (after
    /// `in_l1` is applied): a dirty chunk is in L1, and a chunk punched out
    /// of L1 has no newer bytes there.
    pub fn apply(&mut self, u: LayerUpdate) {
        if let Some(v) = u.in_l1 {
            self.l1.fill(v);
        }
        if let Some(v) = u.in_l2 {
            self.l2.fill(v);
        }
        match u.dirty {
            Some(true) => {
                for i in 0..self.count() {
                    if self.l1.get(i) {
                        self.dirty.set(i, true);
                    }
                }
            }
            Some(false) => self.dirty.fill(false),
            None => {}
        }
    }

    /// Sets the `l1` bit of every chunk whose bit is set in `l1` (the bits
    /// of an earlier state; bits past the current chunks are ignored), and
    /// of every dirty chunk. Undoes a whole-blob eviction without marking
    /// chunks in L1 that were punched before it. A dirty chunk is in L1
    /// even if `l1` lacks it: a write may have brought a punched chunk back
    /// and written it between the snapshot of `l1` and the eviction's flip.
    pub fn restore_l1(&mut self, l1: &Bits) {
        for i in 0..self.count() {
            if (i < l1.len() && l1.get(i)) || self.dirty.get(i) {
                self.l1.set(i, true);
            }
        }
    }

    /// The chunk whose bytes a change of the length from `old` to `new`
    /// touches: the chunk that holds the end of the shorter length (on a
    /// shrink to a chunk boundary, the last chunk that remains, so that its
    /// upload brings the L2 copy to the new length).
    pub fn boundary(geometry: Geometry, old: u64, new: u64) -> u64 {
        let short = old.min(new);
        geometry.index(short).min(geometry.count(new) - 1)
    }

    /// Changes the length to `new`. On growth the new chunks are in L1
    /// (as holes) and dirty. On a shrink the chunks past the end go away.
    /// If the length changes, the boundary chunk ([`ChunkMap::boundary`])
    /// becomes dirty if it is in L1; the engine brings it into L1 first.
    pub fn resize(&mut self, new: u64) {
        let old = self.size;
        if new == old {
            return;
        }
        let n = self.geometry.count(new);
        self.l1.resize(n, true);
        self.l2.resize(n, false);
        self.dirty.resize(n, true);
        self.size = new;
        let b = Self::boundary(self.geometry, old, new);
        if self.l1.get(b) {
            self.dirty.set(b, true);
        }
    }

    /// Chunk `i` may be punched out of L1: it is in L1 and L2, not dirty,
    /// and not the last chunk. The last chunk stays, because growing the
    /// blob rewrites the encrypted tail of its L2 copy (see the docs of the
    /// tier engine).
    pub fn punchable(&self, i: u64) -> bool {
        i + 1 < self.count() && self.l1.get(i) && self.l2.get(i) && !self.dirty.get(i)
    }

    /// Bytes of the chunks that [`ChunkMap::punchable`] allows.
    pub fn punchable_bytes(&self) -> u64 {
        (0..self.count())
            .filter(|&i| self.punchable(i))
            .map(|i| {
                let (s, e) = self.chunk_range(i);
                e - s
            })
            .sum()
    }

    /// Number of dirty chunks.
    pub fn dirty_chunks(&self) -> u64 {
        self.dirty.count_ones()
    }

    /// Bytes of the chunks the L1 file holds: those with the `l1` bit, and
    /// dirty ones (see the docs of the tier engine on the eviction window).
    pub fn l1_bytes(&self) -> u64 {
        (0..self.count())
            .filter(|&i| self.l1.get(i) || self.dirty.get(i))
            .map(|i| {
                let (s, e) = self.chunk_range(i);
                e - s
            })
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const M: u64 = CHUNK_SIZE;

    #[test]
    fn geometry_without_offset() {
        let g = Geometry::DEFAULT;
        assert_eq!(g.count(0), 1);
        assert_eq!(g.count(1), 1);
        assert_eq!(g.count(M), 1);
        assert_eq!(g.count(M + 1), 2);
        assert_eq!(g.index(M - 1), 0);
        assert_eq!(g.index(M), 1);
        assert_eq!(g.range(2), (2 * M, 3 * M));
        assert_eq!(g.span(0, 0), None);
        assert_eq!(g.span(M - 1, M + 1), Some((0, 1)));
    }

    #[test]
    fn geometry_with_offset() {
        let g = Geometry {
            size: M,
            offset: 64 << 10,
        };
        assert!(g.is_valid());
        assert_eq!(g.range(0), (0, 64 << 10));
        assert_eq!(g.range(1), (64 << 10, M + (64 << 10)));
        assert_eq!(g.index(0), 0);
        assert_eq!(g.index(64 << 10), 1);
        assert_eq!(g.index(M + (64 << 10)), 2);
        assert_eq!(g.count(64 << 10), 1);
        assert_eq!(g.count((64 << 10) + 1), 2);
        assert!(!Geometry { size: M, offset: M }.is_valid());
        // Chunk boundaries never split a 64 KiB chunk of the encrypted
        // store.
        assert!(!Geometry {
            size: M + 4096,
            offset: 0
        }
        .is_valid());
        assert!(!Geometry {
            size: M,
            offset: 4096
        }
        .is_valid());
        assert!(!Geometry { size: 0, offset: 0 }.is_valid());
    }

    #[test]
    fn bits_roundtrip_and_resize() {
        let mut b = Bits::new(70, false);
        b.set(0, true);
        b.set(69, true);
        b.set(70, true); // ignored
        assert_eq!(b.count_ones(), 2);
        let bytes = b.to_bytes();
        assert_eq!(bytes.len(), 9);
        assert_eq!(Bits::from_bytes(&bytes, 70), b);
        b.resize(3, true);
        assert_eq!(b.count_ones(), 1);
        b.resize(130, true);
        assert_eq!(b.count_ones(), 128);
        assert!(!b.get(1) && b.get(3) && b.get(129) && !b.get(130));
        assert!(Bits::new(5, true).all());
        assert!(!Bits::new(5, false).any());
        assert_eq!(Bits::from_bytes(&[], 5), Bits::new(5, false));
    }

    #[test]
    fn uniform_and_layers() {
        let m = ChunkMap::uniform(3 * M, Geometry::DEFAULT, true, false, true);
        assert_eq!(m.count(), 3);
        assert_eq!(
            m.layers(),
            LayerUpdate {
                in_l1: Some(true),
                in_l2: Some(false),
                dirty: Some(true)
            }
        );
        let e = ChunkMap::uniform(0, Geometry::DEFAULT, true, false, true);
        assert_eq!(e.count(), 1);
        assert!(e.is_dirty());
    }

    #[test]
    fn resize_marks_new_and_boundary_chunks() {
        let mut m = ChunkMap::uniform(M + 10, Geometry::DEFAULT, true, true, false);
        m.resize(3 * M + 5);
        assert_eq!(m.count(), 4);
        // Chunk 1 held the old end, chunks 2 and 3 are new.
        assert!(!m.dirty.get(0));
        assert!(m.dirty.get(1) && m.dirty.get(2) && m.dirty.get(3));
        assert!(m.l2.get(1) && !m.l2.get(2));
        assert!(m.l1.all());

        // Shrink to a chunk boundary: the last remaining chunk is dirty.
        let mut m = ChunkMap::uniform(3 * M, Geometry::DEFAULT, true, true, false);
        m.resize(2 * M);
        assert_eq!(m.count(), 2);
        assert!(!m.dirty.get(0) && m.dirty.get(1));

        // Shrink into a chunk whose L1 copy was punched: not marked.
        let mut m = ChunkMap::uniform(3 * M, Geometry::DEFAULT, true, true, false);
        m.l1.set(1, false);
        m.resize(M + 7);
        assert!(!m.dirty.get(1));

        // Growth of an empty blob.
        let mut m = ChunkMap::uniform(0, Geometry::DEFAULT, true, true, false);
        m.resize(5);
        assert!(m.dirty.get(0));
    }

    #[test]
    fn apply_marks_only_chunks_in_l1_dirty_and_restore_l1_sets_saved_bits() {
        let mut m = ChunkMap::uniform(3 * M, Geometry::DEFAULT, true, true, false);
        m.l1.set(1, false);
        let saved = m.l1.clone();
        m.apply(LayerUpdate {
            dirty: Some(true),
            ..Default::default()
        });
        assert!(m.dirty.get(0) && !m.dirty.get(1) && m.dirty.get(2));
        m.apply(LayerUpdate {
            in_l1: Some(false),
            dirty: Some(false),
            ..Default::default()
        });
        m.restore_l1(&saved);
        assert_eq!(m.l1, saved);
        // Saved bits of chunks that no longer exist are ignored.
        let mut short = ChunkMap::uniform(M, Geometry::DEFAULT, false, true, false);
        short.restore_l1(&Bits::new(3, true));
        assert!(short.l1.all() && short.l1.len() == 1);
    }

    #[test]
    fn restore_l1_also_marks_dirty_chunks_in_l1() {
        let mut m = ChunkMap::uniform(3 * M, Geometry::DEFAULT, true, true, false);
        m.l1.set(0, false);
        let saved = m.l1.clone();
        // A write brought chunk 0 back and dirtied it, then the flip.
        m.l1.set(0, true);
        m.dirty.set(0, true);
        m.l1.fill(false);
        m.restore_l1(&saved);
        assert!(m.l1.get(0) && m.l1.get(1) && m.l1.get(2));
    }

    #[test]
    fn punchable_skips_last_dirty_and_missing() {
        let mut m = ChunkMap::uniform(3 * M + 1, Geometry::DEFAULT, true, true, false);
        assert!(m.punchable(0) && m.punchable(2));
        assert!(!m.punchable(3), "last chunk");
        m.dirty.set(1, true);
        assert!(!m.punchable(1));
        m.l1.set(2, false);
        assert!(!m.punchable(2));
        assert_eq!(m.punchable_bytes(), M);
        assert_eq!(m.holes(), 1);
        assert_eq!(m.l1_bytes(), 2 * M + 1);
        assert!(m.l1_partial());
    }
}
