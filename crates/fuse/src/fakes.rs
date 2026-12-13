//! In-memory fakes for the unit tests: a `BlobStore`, a `MetaStore`, a
//! `PolicyResolver` and a tier engine. They implement only what the FUSE
//! layer needs, with the semantics the core contract documents.

use std::collections::{BTreeMap, HashMap};
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::SystemTime;

use tierfs_core::*;

use crate::{Engine, EngineHandle};

// ---------------------------------------------------------------------------
// Blob store
// ---------------------------------------------------------------------------

type Bytes = Arc<Mutex<Vec<u8>>>;

#[derive(Default)]
pub struct MemStore {
    committed: Mutex<HashMap<BlobId, Bytes>>,
    tmp: Mutex<HashMap<BlobId, Bytes>>,
    pub space: Mutex<Option<Space>>,
}

impl MemStore {
    pub fn ids(&self) -> Vec<BlobId> {
        let mut v: Vec<_> = self.committed.lock().unwrap().keys().copied().collect();
        v.sort();
        v
    }
    pub fn contents(&self, id: BlobId) -> Option<Vec<u8>> {
        self.committed
            .lock()
            .unwrap()
            .get(&id)
            .map(|b| b.lock().unwrap().clone())
    }
    pub fn put(&self, id: BlobId, data: &[u8]) {
        self.committed
            .lock()
            .unwrap()
            .insert(id, Arc::new(Mutex::new(data.to_vec())));
    }
}

struct MemFile(Bytes);

impl BlobFile for MemFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        let v = self.0.lock().unwrap();
        let off = offset as usize;
        if off >= v.len() {
            return Ok(0);
        }
        let n = buf.len().min(v.len() - off);
        buf[..n].copy_from_slice(&v[off..off + n]);
        Ok(n)
    }
    fn write_at(&self, buf: &[u8], offset: u64) -> Result<()> {
        let mut v = self.0.lock().unwrap();
        let end = offset as usize + buf.len();
        if v.len() < end {
            v.resize(end, 0);
        }
        v[offset as usize..end].copy_from_slice(buf);
        Ok(())
    }
    fn set_len(&self, len: u64) -> Result<()> {
        self.0.lock().unwrap().resize(len as usize, 0);
        Ok(())
    }
    fn len(&self) -> Result<u64> {
        Ok(self.0.lock().unwrap().len() as u64)
    }
    fn sync(&self) -> Result<()> {
        Ok(())
    }
}

impl BlobStore for MemStore {
    fn open(&self, id: BlobId, _writable: bool) -> Result<Box<dyn BlobFile>> {
        let c = self.committed.lock().unwrap();
        let b = c.get(&id).ok_or(Error::NotFound)?;
        Ok(Box::new(MemFile(b.clone())))
    }
    fn create(&self, id: BlobId) -> Result<Box<dyn BlobFile>> {
        let b: Bytes = Arc::default();
        self.tmp.lock().unwrap().insert(id, b.clone());
        Ok(Box::new(MemFile(b)))
    }
    fn commit(&self, id: BlobId) -> Result<()> {
        let b = self
            .tmp
            .lock()
            .unwrap()
            .remove(&id)
            .ok_or(Error::NotFound)?;
        self.committed.lock().unwrap().insert(id, b);
        Ok(())
    }
    fn abort(&self, id: BlobId) -> Result<()> {
        self.tmp.lock().unwrap().remove(&id);
        Ok(())
    }
    fn delete(&self, id: BlobId) -> Result<()> {
        self.committed.lock().unwrap().remove(&id);
        Ok(())
    }
    fn exists(&self, id: BlobId) -> Result<bool> {
        Ok(self.committed.lock().unwrap().contains_key(&id))
    }
    fn space(&self) -> Result<Space> {
        Ok(self.space.lock().unwrap().unwrap_or(Space {
            total: 1 << 40,
            free: 1 << 39,
        }))
    }
    fn list(&self) -> Result<Vec<BlobId>> {
        Ok(self.ids())
    }
}

// ---------------------------------------------------------------------------
// Policy resolver
// ---------------------------------------------------------------------------

/// Paths under one of the prefixes are Pinned, everything else is Tiered.
pub struct Prefixes(pub Vec<&'static str>);

impl PolicyResolver for Prefixes {
    fn policy_for(&self, path: &Path) -> Policy {
        if self.0.iter().any(|p| path.starts_with(p)) {
            Policy::Pinned
        } else {
            Policy::Tiered
        }
    }
}

// ---------------------------------------------------------------------------
// Metadata
// ---------------------------------------------------------------------------

struct Node {
    kind: FileKind,
    perm: u16,
    uid: u32,
    gid: u32,
    size: u64,
    policy: Policy,
    blob: Option<BlobId>,
    target: Option<PathBuf>,
    atime: SystemTime,
    mtime: SystemTime,
    ctime: SystemTime,
}

struct BlobRow {
    size: u64,
    in_l1: bool,
    in_l2: bool,
    dirty: bool,
    last_access: SystemTime,
    last_write: SystemTime,
}

struct State {
    nodes: HashMap<Ino, Node>,
    dentries: BTreeMap<(Ino, OsString), Ino>,
    blobs: HashMap<BlobId, BlobRow>,
    next_ino: Ino,
    next_blob: u128,
    /// Reservations; entries of deleted blobs are ignored.
    reserved: HashMap<BlobId, u64>,
}

pub struct MemMeta {
    s: Mutex<State>,
    /// Test hook: the next `.1` renames to name `.0` sleep for `.2`, then
    /// fail with `Error::Other`.
    pub fail_rename_to: Mutex<Option<(OsString, u32, std::time::Duration)>>,
    /// Test hook: the next this many `retag` calls fail with `Error::Other`.
    pub fail_retags: std::sync::atomic::AtomicU32,
    /// Inodes that `retag` marked for early upload.
    pub early: Mutex<std::collections::HashSet<Ino>>,
    /// Test hook: the next this many `unlink` calls fail with `Error::Other`.
    pub fail_unlinks: std::sync::atomic::AtomicU32,
    /// Calls of `make_durable`.
    pub durable: std::sync::atomic::AtomicU32,
    /// Test hook: runs at the start of every `setattr`.
    pub on_setattr: Mutex<Option<SetattrHook>>,
    /// Test hook: runs at the start of every `retag`.
    pub on_retag: Mutex<Option<SetattrHook>>,
    /// Test hook: `blob_of` fails with `Error::Other` for these inodes.
    pub fail_blob_of: Mutex<std::collections::HashSet<Ino>>,
}

pub type SetattrHook = Box<dyn Fn(&MemMeta) + Send + Sync>;

impl MemMeta {
    pub fn new(root_policy: Policy) -> Self {
        let now = SystemTime::now();
        let mut nodes = HashMap::new();
        nodes.insert(
            ROOT_INO,
            Node {
                kind: FileKind::Dir,
                perm: 0o755,
                uid: 0,
                gid: 0,
                size: 0,
                policy: root_policy,
                blob: None,
                target: None,
                atime: now,
                mtime: now,
                ctime: now,
            },
        );
        MemMeta {
            fail_rename_to: Mutex::new(None),
            fail_retags: std::sync::atomic::AtomicU32::new(0),
            early: Mutex::new(std::collections::HashSet::new()),
            fail_unlinks: std::sync::atomic::AtomicU32::new(0),
            durable: std::sync::atomic::AtomicU32::new(0),
            on_setattr: Mutex::new(None),
            on_retag: Mutex::new(None),
            fail_blob_of: Mutex::new(std::collections::HashSet::new()),
            s: Mutex::new(State {
                nodes,
                dentries: BTreeMap::new(),
                blobs: HashMap::new(),
                next_ino: 2,
                next_blob: 1,
                reserved: HashMap::new(),
            }),
        }
    }

    /// Test helper: marks a blob evicted from L1 (and present in L2).
    pub fn set_layers(&self, id: BlobId, in_l1: bool, in_l2: bool) {
        let mut s = self.s.lock().unwrap();
        let b = s.blobs.get_mut(&id).unwrap();
        b.in_l1 = in_l1;
        b.in_l2 = in_l2;
    }
}

impl State {
    fn node(&self, ino: Ino) -> Result<&Node> {
        self.nodes.get(&ino).ok_or(Error::NotFound)
    }

    fn attr(&self, ino: Ino) -> Result<Attr> {
        let n = self.node(ino)?;
        let nlink = match n.kind {
            FileKind::Dir => {
                2 + self
                    .dentries
                    .iter()
                    .filter(|((p, _), c)| *p == ino && self.nodes[*c].kind == FileKind::Dir)
                    .count() as u32
            }
            _ => self.dentries.values().filter(|c| **c == ino).count() as u32,
        };
        Ok(Attr {
            ino,
            kind: n.kind,
            size: n.size,
            perm: n.perm,
            uid: n.uid,
            gid: n.gid,
            nlink,
            atime: n.atime,
            mtime: n.mtime,
            ctime: n.ctime,
            policy: n.policy,
        })
    }

    fn dir(&self, ino: Ino) -> Result<()> {
        match self.node(ino)?.kind {
            FileKind::Dir => Ok(()),
            _ => Err(Error::NotDir),
        }
    }

    fn get(&self, parent: Ino, name: &OsStr) -> Result<Ino> {
        self.dir(parent)?;
        self.dentries
            .get(&(parent, name.to_os_string()))
            .copied()
            .ok_or(Error::NotFound)
    }

    fn parent_of(&self, ino: Ino) -> Option<Ino> {
        self.dentries
            .iter()
            .find(|(_, c)| **c == ino)
            .map(|((p, _), _)| *p)
    }

    fn paths(&self, ino: Ino) -> Vec<PathBuf> {
        if ino == ROOT_INO {
            return vec![PathBuf::from("/")];
        }
        let mut out = Vec::new();
        for ((p, name), c) in &self.dentries {
            if *c == ino {
                for base in self.paths(*p) {
                    out.push(base.join(name));
                }
            }
        }
        out
    }

    fn refs(&self, id: BlobId) -> usize {
        self.nodes.values().filter(|n| n.blob == Some(id)).count()
    }

    /// Removes the dentry and, if it was the last name of the inode, the
    /// inode. Returns the blob orphaned by that.
    fn drop_name(&mut self, parent: Ino, name: &OsStr) -> Option<BlobId> {
        let ino = self.dentries.remove(&(parent, name.to_os_string()))?;
        if self.dentries.values().any(|c| *c == ino) {
            return None;
        }
        let node = self.nodes.remove(&ino)?;
        let id = node.blob?;
        if self.refs(id) == 0 {
            self.blobs.remove(&id);
            Some(id)
        } else {
            None
        }
    }

    fn orphan_if_unused(&mut self, id: BlobId) -> Vec<BlobId> {
        if self.refs(id) == 0 {
            self.blobs.remove(&id);
            vec![id]
        } else {
            vec![]
        }
    }
}

impl MetaStore for MemMeta {
    fn make_durable(&self) -> Result<()> {
        self.durable
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    fn lookup(&self, parent: Ino, name: &OsStr) -> Result<Attr> {
        let s = self.s.lock().unwrap();
        let ino = s.get(parent, name)?;
        s.attr(ino)
    }

    fn getattr(&self, ino: Ino) -> Result<Attr> {
        self.s.lock().unwrap().attr(ino)
    }

    fn setattr(&self, ino: Ino, set: &SetAttr) -> Result<Attr> {
        if let Some(hook) = self.on_setattr.lock().unwrap().as_ref() {
            hook(self);
        }
        let mut s = self.s.lock().unwrap();
        let n = s.nodes.get_mut(&ino).ok_or(Error::NotFound)?;
        if let Some(v) = set.size {
            n.size = v;
        }
        if let Some(v) = set.perm {
            n.perm = v;
        }
        if let Some(v) = set.uid {
            n.uid = v;
        }
        if let Some(v) = set.gid {
            n.gid = v;
        }
        if let Some(v) = set.atime {
            n.atime = v;
        }
        if let Some(v) = set.mtime {
            n.mtime = v;
        }
        let blob = n.blob;
        if let (Some(id), Some(size)) = (blob, set.size) {
            if let Some(b) = s.blobs.get_mut(&id) {
                b.size = size;
            }
        }
        s.attr(ino)
    }

    fn readdir(&self, dir: Ino, offset: u64) -> Result<Vec<DirEntry>> {
        let s = self.s.lock().unwrap();
        s.dir(dir)?;
        Ok(s.dentries
            .iter()
            .filter(|((p, _), _)| *p == dir)
            .skip(offset as usize)
            .map(|((_, name), c)| DirEntry {
                ino: *c,
                name: name.clone(),
                kind: s.nodes[c].kind,
            })
            .collect())
    }

    fn create(&self, parent: Ino, name: &OsStr, node: &NewNode, policy: Policy) -> Result<Attr> {
        let mut s = self.s.lock().unwrap();
        s.dir(parent)?;
        if s.dentries.contains_key(&(parent, name.to_os_string())) {
            return Err(Error::Exists);
        }
        let now = SystemTime::now();
        let ino = s.next_ino;
        s.next_ino += 1;
        let blob = if node.kind == FileKind::File {
            let id = BlobId(s.next_blob);
            s.next_blob += 1;
            s.blobs.insert(
                id,
                BlobRow {
                    size: 0,
                    in_l1: true,
                    in_l2: false,
                    dirty: true,
                    last_access: now,
                    last_write: now,
                },
            );
            Some(id)
        } else {
            None
        };
        let size = match &node.symlink_target {
            Some(t) if node.kind == FileKind::Symlink => t.as_os_str().len() as u64,
            _ => 0,
        };
        s.nodes.insert(
            ino,
            Node {
                kind: node.kind,
                perm: node.perm,
                uid: node.uid,
                gid: node.gid,
                size,
                policy,
                blob,
                target: node.symlink_target.clone(),
                atime: now,
                mtime: now,
                ctime: now,
            },
        );
        s.dentries.insert((parent, name.to_os_string()), ino);
        s.attr(ino)
    }

    fn unlink(&self, parent: Ino, name: &OsStr) -> Result<Released> {
        if self
            .fail_unlinks
            .try_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |n| n.checked_sub(1),
            )
            .is_ok()
        {
            return Err(Error::Other("injected unlink failure".into()));
        }
        let mut s = self.s.lock().unwrap();
        let ino = s.get(parent, name)?;
        if s.node(ino)?.kind == FileKind::Dir {
            return Err(Error::IsDir);
        }
        Ok(Released {
            orphaned: s.drop_name(parent, name).into_iter().collect(),
        })
    }

    fn rmdir(&self, parent: Ino, name: &OsStr) -> Result<()> {
        let mut s = self.s.lock().unwrap();
        let ino = s.get(parent, name)?;
        if s.node(ino)?.kind != FileKind::Dir {
            return Err(Error::NotDir);
        }
        if s.dentries.keys().any(|(p, _)| *p == ino) {
            return Err(Error::NotEmpty);
        }
        s.drop_name(parent, name);
        Ok(())
    }

    fn rename(
        &self,
        parent: Ino,
        name: &OsStr,
        new_parent: Ino,
        new_name: &OsStr,
    ) -> Result<Released> {
        let delay = {
            let mut fail = self.fail_rename_to.lock().unwrap();
            match fail.as_mut() {
                Some((n, count, delay)) if n.as_os_str() == new_name => {
                    *count -= 1;
                    let d = *delay;
                    if *count == 0 {
                        *fail = None;
                    }
                    Some(d)
                }
                _ => None,
            }
        };
        if let Some(d) = delay {
            std::thread::sleep(d);
            return Err(Error::Other("injected rename failure".into()));
        }
        let mut s = self.s.lock().unwrap();
        let ino = s.get(parent, name)?;
        s.dir(new_parent)?;
        let is_dir = s.node(ino)?.kind == FileKind::Dir;
        if is_dir {
            let mut cur = Some(new_parent);
            while let Some(c) = cur {
                if c == ino {
                    return Err(Error::Invalid("dir into its own subtree".into()));
                }
                cur = s.parent_of(c);
            }
        }
        let mut released = Released::default();
        if let Ok(target) = s.get(new_parent, new_name) {
            if target == ino {
                return Ok(released);
            }
            let t_dir = s.node(target)?.kind == FileKind::Dir;
            match (is_dir, t_dir) {
                (true, false) => return Err(Error::NotDir),
                (false, true) => return Err(Error::IsDir),
                (true, true) if s.dentries.keys().any(|(p, _)| *p == target) => {
                    return Err(Error::NotEmpty)
                }
                _ => {}
            }
            released.orphaned.extend(s.drop_name(new_parent, new_name));
        }
        s.dentries.remove(&(parent, name.to_os_string()));
        s.dentries
            .insert((new_parent, new_name.to_os_string()), ino);
        Ok(released)
    }

    fn link(&self, ino: Ino, new_parent: Ino, new_name: &OsStr) -> Result<Attr> {
        let mut s = self.s.lock().unwrap();
        if s.node(ino)?.kind == FileKind::Dir {
            return Err(Error::IsDir);
        }
        s.dir(new_parent)?;
        if s.dentries
            .contains_key(&(new_parent, new_name.to_os_string()))
        {
            return Err(Error::Exists);
        }
        s.dentries
            .insert((new_parent, new_name.to_os_string()), ino);
        s.attr(ino)
    }

    fn readlink(&self, ino: Ino) -> Result<PathBuf> {
        let s = self.s.lock().unwrap();
        s.node(ino)?
            .target
            .clone()
            .ok_or(Error::Invalid("not a symlink".into()))
    }

    fn paths(&self, ino: Ino) -> Result<Vec<PathBuf>> {
        let s = self.s.lock().unwrap();
        s.node(ino)?;
        Ok(s.paths(ino))
    }

    fn retag(&self, ino: Ino, resolver: &dyn PolicyResolver) -> Result<()> {
        use std::sync::atomic::Ordering;
        if let Some(hook) = self.on_retag.lock().unwrap().as_ref() {
            hook(self);
        }
        if self
            .fail_retags
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(Error::Other("injected retag failure".into()));
        }
        let mut s = self.s.lock().unwrap();
        let mut stack = vec![ino];
        while let Some(i) = stack.pop() {
            let early = s.paths(i).iter().any(|p| resolver.upload_early_for(p));
            if early {
                self.early.lock().unwrap().insert(i);
            } else {
                self.early.lock().unwrap().remove(&i);
            }
            let pinned = s
                .paths(i)
                .iter()
                .any(|p| resolver.policy_for(p) == Policy::Pinned);
            let policy = if pinned {
                Policy::Pinned
            } else {
                Policy::Tiered
            };
            s.nodes.get_mut(&i).ok_or(Error::NotFound)?.policy = policy;
            stack.extend(
                s.dentries
                    .iter()
                    .filter(|((p, _), _)| *p == i)
                    .map(|(_, c)| *c),
            );
        }
        Ok(())
    }

    fn blob_of(&self, ino: Ino) -> Result<BlobId> {
        if self.fail_blob_of.lock().unwrap().contains(&ino) {
            return Err(Error::Other("injected blob_of failure".into()));
        }
        let s = self.s.lock().unwrap();
        s.node(ino)?
            .blob
            .ok_or(Error::Invalid("inode has no blob".into()))
    }

    fn punch_allowed(&self, id: BlobId) -> Result<bool> {
        let s = self.s.lock().unwrap();
        s.blobs.get(&id).ok_or(Error::NotFound)?;
        let early = self.early.lock().unwrap();
        let users: Vec<(Ino, Policy)> = s
            .nodes
            .iter()
            .filter(|(_, n)| n.blob == Some(id))
            .map(|(i, n)| (*i, n.policy))
            .collect();
        Ok(users.iter().any(|(i, _)| early.contains(i))
            && !users
                .iter()
                .any(|(i, p)| *p == Policy::Pinned && !early.contains(i)))
    }

    fn blob(&self, id: BlobId) -> Result<BlobState> {
        let s = self.s.lock().unwrap();
        let b = s.blobs.get(&id).ok_or(Error::NotFound)?;
        let refs: Vec<&Node> = s.nodes.values().filter(|n| n.blob == Some(id)).collect();
        Ok(BlobState {
            id,
            size: b.size,
            in_l1: b.in_l1,
            in_l2: b.in_l2,
            dirty: b.dirty,
            refs: refs.len() as u32,
            pinned_refs: refs.iter().filter(|n| n.policy == Policy::Pinned).count() as u32,
            last_access: b.last_access,
            last_write: b.last_write,
        })
    }

    fn share_blob(&self, src: Ino, dst: Ino) -> Result<Released> {
        let mut s = self.s.lock().unwrap();
        let src_node = s.node(src)?;
        let (id, size) = (src_node.blob.ok_or(Error::IsDir)?, src_node.size);
        let d = s.nodes.get_mut(&dst).ok_or(Error::NotFound)?;
        let old = d.blob.ok_or(Error::IsDir)?;
        d.blob = Some(id);
        d.size = size;
        if old == id {
            return Ok(Released::default());
        }
        Ok(Released {
            orphaned: s.orphan_if_unused(old),
        })
    }

    fn replace_blob(&self, ino: Ino, new: BlobId, size: u64) -> Result<Released> {
        let mut s = self.s.lock().unwrap();
        let now = SystemTime::now();
        s.blobs.insert(
            new,
            BlobRow {
                size,
                in_l1: true,
                in_l2: false,
                dirty: true,
                last_access: now,
                last_write: now,
            },
        );
        let n = s.nodes.get_mut(&ino).ok_or(Error::NotFound)?;
        let old = n.blob.replace(new).ok_or(Error::IsDir)?;
        n.size = size;
        Ok(Released {
            orphaned: s.orphan_if_unused(old),
        })
    }

    fn update_layers(&self, id: BlobId, update: LayerUpdate) -> Result<()> {
        let mut s = self.s.lock().unwrap();
        let b = s.blobs.get_mut(&id).ok_or(Error::NotFound)?;
        if let Some(v) = update.in_l1 {
            b.in_l1 = v;
        }
        if let Some(v) = update.in_l2 {
            b.in_l2 = v;
        }
        if let Some(v) = update.dirty {
            b.dirty = v;
        }
        Ok(())
    }

    fn record_write(&self, id: BlobId, size: u64, now: SystemTime) -> Result<()> {
        let mut s = self.s.lock().unwrap();
        let b = s.blobs.get_mut(&id).ok_or(Error::NotFound)?;
        b.size = size;
        b.dirty = true;
        b.last_write = now;
        for n in s.nodes.values_mut() {
            if n.blob == Some(id) {
                n.size = size;
            }
        }
        Ok(())
    }

    fn record_access(&self, id: BlobId, now: SystemTime) -> Result<()> {
        let mut s = self.s.lock().unwrap();
        if let Some(b) = s.blobs.get_mut(&id) {
            b.last_access = now;
        }
        Ok(())
    }

    fn upload_candidates(&self, _quiet_since: SystemTime, _limit: usize) -> Result<Vec<BlobState>> {
        Ok(vec![])
    }

    fn eviction_candidates(
        &self,
        _after: Option<(SystemTime, BlobId)>,
        _limit: usize,
    ) -> Result<Vec<BlobState>> {
        Ok(vec![])
    }

    fn l1_bytes(&self) -> Result<u64> {
        let s = self.s.lock().unwrap();
        Ok(s.blobs.values().filter(|b| b.in_l1).map(|b| b.size).sum())
    }
    fn set_reservation(&self, id: BlobId, bytes: u64) -> Result<()> {
        let mut s = self.s.lock().unwrap();
        if !s.blobs.contains_key(&id) {
            return Err(Error::NotFound);
        }
        s.reserved.insert(id, bytes);
        Ok(())
    }
    fn set_reservation_if(&self, id: BlobId, expected: u64, new: u64) -> Result<bool> {
        let mut s = self.s.lock().unwrap();
        if !s.blobs.contains_key(&id) {
            return Ok(false);
        }
        let cur = s.reserved.get(&id).copied().unwrap_or(0);
        if cur != expected {
            return Ok(false);
        }
        s.reserved.insert(id, new);
        Ok(true)
    }
    fn reservation(&self, id: BlobId) -> Result<u64> {
        let s = self.s.lock().unwrap();
        if !s.blobs.contains_key(&id) {
            return Err(Error::NotFound);
        }
        Ok(s.reserved.get(&id).copied().unwrap_or(0))
    }
    fn reservations(&self) -> Result<Vec<(BlobId, u64)>> {
        let s = self.s.lock().unwrap();
        let mut v: Vec<_> = s
            .reserved
            .iter()
            .filter(|(id, n)| **n > 0 && s.blobs.contains_key(id))
            .map(|(id, n)| (*id, *n))
            .collect();
        v.sort();
        Ok(v)
    }
}

// ---------------------------------------------------------------------------
// Tier engine
// ---------------------------------------------------------------------------

/// A minimal engine: L1 and L2 are `MemStore`s. Like the real `Tier`, it
/// keeps one open state per inode, shared by all handles of that inode,
/// with the blob id cached until `share` repoints it. Reads of a blob not in L1
/// come from L2, write opens fetch first, and the first write to a shared
/// blob copies it (copy on write). Deletion of a blob with open handles
/// waits for the release. No workers.
pub struct FakeTier {
    pub meta: Arc<MemMeta>,
    pub l1: Arc<MemStore>,
    pub l2: Arc<MemStore>,
    pub ensured: Mutex<Vec<BlobId>>,
    pub deleted: Arc<Mutex<Vec<BlobId>>>,
    pub opened: Mutex<Vec<(Ino, bool)>>,
    /// Number of `read_at` calls on all handles.
    pub reads: Arc<AtomicU64>,
    inos: Mutex<HashMap<Ino, Weak<InoState>>>,
    /// Open handle count per blob, and blobs to delete at their release.
    open: Arc<Mutex<OpenCounts>>,
    next_cow: Arc<AtomicU64>,
    /// `reserve` fails with `NoSpace` when the total of all reservations
    /// would exceed this.
    pub reserve_limit: Mutex<u64>,
    /// `layer_spaces` reports L2 as the storage behind L1. Off by default:
    /// L1 alone.
    pub with_l2: AtomicBool,
    /// Evictable L1 bytes and `min_free` that `layer_spaces` reports.
    pub evictable: AtomicU64,
    pub min_free: AtomicU64,
    /// `keep_len` fails (as when the blob row went away in a race).
    pub keep_len_fails: AtomicBool,
}

/// Open handle count per blob, and blobs to delete at their release.
type OpenCounts = (HashMap<BlobId, usize>, Vec<BlobId>);
/// Blob id, file, and whether the file is the writable L1 copy.
type Cur = (BlobId, Box<dyn BlobFile>, bool);

pub struct InoState {
    ino: Ino,
    /// Blob id, file, and whether the file is the writable L1 copy.
    cur: Mutex<Cur>,
}

impl FakeTier {
    pub fn new(meta: Arc<MemMeta>, l1: Arc<MemStore>) -> Self {
        FakeTier {
            meta,
            l1,
            l2: Arc::default(),
            ensured: Mutex::default(),
            deleted: Arc::default(),
            opened: Mutex::default(),
            reads: Arc::default(),
            inos: Mutex::default(),
            open: Arc::default(),
            next_cow: Arc::new(AtomicU64::new(1)),
            reserve_limit: Mutex::new(u64::MAX),
            with_l2: AtomicBool::new(false),
            evictable: AtomicU64::new(0),
            min_free: AtomicU64::new(0),
            keep_len_fails: AtomicBool::new(false),
        }
    }

    fn open_file(&self, id: BlobId, write: bool) -> Result<(Box<dyn BlobFile>, bool)> {
        let state = self.meta.blob(id)?;
        if state.in_l1 && state.size == 0 && !self.l1.exists(id)? {
            // A file fresh from MetaStore::create.
            self.l1.put(id, b"");
        }
        if write && !state.in_l1 {
            self.ensure_l1(id)?;
        }
        if write || state.in_l1 {
            Ok((self.l1.open(id, true)?, true))
        } else {
            Ok((self.l2.open(id, false)?, false))
        }
    }

    fn delete_now(&self, id: BlobId) {
        self.deleted.lock().unwrap().push(id);
        let _ = self.l1.delete(id);
        let _ = self.l2.delete(id);
    }
}

pub struct FakeHandle {
    st: Arc<InoState>,
    next_cow: Arc<AtomicU64>,
    meta: Arc<MemMeta>,
    l1: Arc<MemStore>,
    open: Arc<Mutex<OpenCounts>>,
    deleted: Arc<Mutex<Vec<BlobId>>>,
    reads: Arc<AtomicU64>,
    /// Blob this handle counts as open (moves on copy on write and refresh).
    counted: Mutex<BlobId>,
}

fn count(open: &Mutex<OpenCounts>, id: BlobId, delta: isize) -> bool {
    let mut o = open.lock().unwrap_or_else(|p| p.into_inner());
    let c = o.0.entry(id).or_insert(0);
    *c = (*c as isize + delta) as usize;
    if *c == 0 {
        o.0.remove(&id);
        if let Some(pos) = o.1.iter().position(|x| *x == id) {
            o.1.remove(pos);
            return true;
        }
    }
    false
}

impl FakeHandle {
    /// Moves this handle's open count to the blob the inode state uses now.
    fn sync_count(&self, now: BlobId) {
        let mut counted = self.counted.lock().unwrap();
        if *counted != now {
            count(&self.open, now, 1);
            let old = std::mem::replace(&mut *counted, now);
            if count(&self.open, old, -1) {
                self.deleted.lock().unwrap().push(old);
                let _ = self.l1.delete(old);
            }
        }
    }

    /// Copy on write: moves the inode to a private copy of a shared blob.
    fn before_write(&self) -> Result<std::sync::MutexGuard<'_, Cur>> {
        let mut cur = self.st.cur.lock().unwrap();
        if !cur.2 {
            return Err(Error::Invalid("write on an L2 file".into()));
        }
        if self.meta.blob(cur.0)?.refs > 1 {
            let n = self.next_cow.fetch_add(1, Ordering::Relaxed);
            let new = BlobId((1u128 << 100) + n as u128);
            let len = cur.1.len()?;
            let mut data = vec![0u8; len as usize];
            cur.1.read_at(&mut data, 0)?;
            self.l1.put(new, &data);
            self.meta.replace_blob(self.st.ino, new, len)?;
            // Like the real engine, the copy gets the reservation too.
            let r = reservation(&self.meta, cur.0);
            if r > 0 {
                self.meta.set_reservation(new, r)?;
            }
            *cur = (new, self.l1.open(new, true)?, true);
        }
        Ok(cur)
    }
}

impl Drop for FakeHandle {
    fn drop(&mut self) {
        let id = *self.counted.lock().unwrap_or_else(|p| p.into_inner());
        if count(&self.open, id, -1) {
            self.deleted.lock().unwrap().push(id);
            let _ = self.l1.delete(id);
        }
    }
}

impl Engine for FakeTier {
    type Handle = FakeHandle;

    fn keep_len(&self, ino: Ino, len: u64) -> Result<bool> {
        if self.keep_len_fails.load(Ordering::SeqCst) {
            return Err(Error::NotFound);
        }
        let id = self.meta.blob_of(ino)?;
        if self.meta.blob(id)?.size != len {
            return Ok(false);
        }
        let r = reservation(&self.meta, id);
        if r > len {
            self.meta.set_reservation_if(id, r, len)?;
        }
        Ok(true)
    }

    fn open_ino(&self, ino: Ino, write: bool) -> Result<FakeHandle> {
        self.opened.lock().unwrap().push((ino, write));
        let existing = self.inos.lock().unwrap().get(&ino).and_then(Weak::upgrade);
        let st = match existing {
            Some(st) => {
                let mut cur = st.cur.lock().unwrap();
                if write && !cur.2 {
                    let (file, l1) = self.open_file(cur.0, true)?;
                    cur.1 = file;
                    cur.2 = l1;
                }
                drop(cur);
                st
            }
            None => {
                let id = self.meta.blob_of(ino)?;
                let (file, l1) = self.open_file(id, write)?;
                let st = Arc::new(InoState {
                    ino,
                    cur: Mutex::new((id, file, l1)),
                });
                self.inos.lock().unwrap().insert(ino, Arc::downgrade(&st));
                st
            }
        };
        let id = st.cur.lock().unwrap().0;
        count(&self.open, id, 1);
        Ok(FakeHandle {
            st,
            next_cow: self.next_cow.clone(),
            meta: self.meta.clone(),
            l1: self.l1.clone(),
            open: self.open.clone(),
            deleted: self.deleted.clone(),
            reads: self.reads.clone(),
            counted: Mutex::new(id),
        })
    }

    fn share(&self, src: Ino, dst: Ino) -> Result<Released> {
        let st = self.inos.lock().unwrap().get(&dst).and_then(Weak::upgrade);
        // Hold the dst state lock across share_blob, like the real engine.
        let mut guard = st.as_ref().map(|s| s.cur.lock().unwrap());
        let released = self.meta.share_blob(src, dst)?;
        if let Some(cur) = guard.as_mut() {
            let id = self.meta.blob_of(dst)?;
            let (file, l1) = self.open_file(id, cur.2)?;
            **cur = (id, file, l1);
        }
        Ok(released)
    }

    fn delete_blobs(&self, ids: &[BlobId]) {
        for &id in ids {
            {
                let mut o = self.open.lock().unwrap();
                if o.0.contains_key(&id) {
                    o.1.push(id);
                    continue;
                }
            }
            self.delete_now(id);
        }
    }

    fn reserve(&self, id: BlobId, bytes: u64) -> Result<u64> {
        let list = self.meta.reservations()?;
        let old = list.iter().find(|(b, _)| *b == id).map_or(0, |(_, n)| *n);
        if bytes <= old {
            return Ok(old);
        }
        let others: u64 = list.iter().filter(|(b, _)| *b != id).map(|(_, n)| n).sum();
        if others + bytes > *self.reserve_limit.lock().unwrap() {
            return Err(Error::NoSpace);
        }
        self.meta.set_reservation(id, bytes)?;
        Ok(old)
    }

    fn restore_reservation(&self, id: BlobId, reserved: u64, previous: u64) {
        let _ = self.meta.set_reservation_if(id, reserved, previous);
    }

    /// Unlike the real engine, the whole reservation counts as pending.
    fn layer_spaces(&self) -> Result<Vec<LayerSpace>> {
        let pending = self.meta.reservations()?.iter().map(|(_, n)| n).sum();
        let s1 = self.l1.space()?;
        let mut l1 = LayerSpace {
            role: LayerRole::Storage,
            total: s1.total,
            free: s1.free,
            evictable: 0,
            min_free: self.min_free.load(Ordering::SeqCst),
            pending,
        };
        if !self.with_l2.load(Ordering::SeqCst) {
            return Ok(vec![l1]);
        }
        l1.role = LayerRole::Cache;
        l1.evictable = self.evictable.load(Ordering::SeqCst);
        let s2 = self.l2.space()?;
        let l2 = LayerSpace {
            role: LayerRole::Storage,
            total: s2.total,
            free: s2.free,
            evictable: 0,
            min_free: 0,
            pending: 0,
        };
        Ok(vec![l1, l2])
    }

    fn ensure_l1(&self, id: BlobId) -> Result<()> {
        self.ensured.lock().unwrap().push(id);
        if !self.l1.exists(id)? {
            let data = self.l2.contents(id).ok_or(Error::NotFound)?;
            self.l1.put(id, &data);
        }
        self.meta.update_layers(
            id,
            LayerUpdate {
                in_l1: Some(true),
                ..LayerUpdate::default()
            },
        )
    }
}

fn reservation(meta: &MemMeta, id: BlobId) -> u64 {
    meta.reservation(id).unwrap_or(0)
}

impl EngineHandle for FakeHandle {
    fn blob_id(&self) -> BlobId {
        self.st.cur.lock().unwrap().0
    }
    fn make_private(&self) -> Result<BlobId> {
        let cur = self.before_write()?;
        self.sync_count(cur.0);
        Ok(cur.0)
    }
    fn read_at(&self, buf: &mut [u8], off: u64) -> Result<usize> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let cur = self.st.cur.lock().unwrap();
        self.sync_count(cur.0);
        cur.1.read_at(buf, off)
    }
    fn write_at(&self, buf: &[u8], off: u64) -> Result<()> {
        let cur = self.before_write()?;
        self.sync_count(cur.0);
        cur.1.write_at(buf, off)?;
        self.meta
            .record_write(cur.0, cur.1.len()?, SystemTime::now())
    }
    fn set_len(&self, len: u64) -> Result<()> {
        let cur = self.before_write()?;
        self.sync_count(cur.0);
        cur.1.set_len(len)?;
        self.meta.record_write(cur.0, len, SystemTime::now())?;
        let r = reservation(&self.meta, cur.0);
        if r > len {
            self.meta.set_reservation_if(cur.0, r, len)?;
        }
        Ok(())
    }
    fn sync(&self) -> Result<()> {
        self.st.cur.lock().unwrap().1.sync()
    }
}
