#!/usr/bin/env python3
"""Syscalls and checks of tests/e2e_noop.sh: operations that change no file
data must cause no data work on a real tierfs mount.

    e2e_noop.py prepare MNT STATE SIZE    create one file per operation
    e2e_noop.py wait-clean MNT DB STATE    wait until the files are clean
    e2e_noop.py wait-evicted MNT DB STATE  wait until the files left L1
                                           (whole, or chunk 0 for 'pu')
    e2e_noop.py run MNT DB METRICS_URL L2_DIR STATE...
                                           apply the operations, check
    e2e_noop.py o-trunc-empty MNT DB       open(O_TRUNC) of an empty file

States and their directories:
    ev  /a    tiered, clean, evicted (only in L2)
    pu  /in   pinned with upload_early, uploaded, chunk 0 punched
    cl  /a    tiered, clean, in L1 and L2
    pd  /pin  pinned, dirty, never uploaded
    fr  /a    tiered, dirty, inside upload_delay

`run` applies every operation to its own file of each state, records the
fetch and refill counters around each operation, then waits for a few
passes of the workers and compares each file's metadata (chunk bits,
write time, mtime, ctime) and its L2 blob (size, mtime, sha256) with the
state before. Known bugs are skipped unless E2E_KNOWN_BUGS=1.
"""

import ctypes
import errno
import hashlib
import mmap
import os
import sqlite3
import sys
import time
import urllib.request

CHUNK = 4 << 20
STATE_DIR = {"ev": "a", "pu": "in", "cl": "a", "pd": "pin", "fr": "a"}
KNOWN_BUGS = os.environ.get("E2E_KNOWN_BUGS") == "1"

libc = ctypes.CDLL(None, use_errno=True)
libc.fallocate.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_long, ctypes.c_long]


class Timespec(ctypes.Structure):
    _fields_ = [("tv_sec", ctypes.c_long), ("tv_nsec", ctypes.c_long)]


UTIME_OMIT = (1 << 30) - 2
AT_FDCWD = -100
FALLOC_FL_KEEP_SIZE = 1
FALLOC_FL_PUNCH_HOLE = 2


def fallocate(fd, mode, off, length):
    if libc.fallocate(fd, mode, off, length) != 0:
        e = ctypes.get_errno()
        raise OSError(e, os.strerror(e))


def utimensat_omit(path):
    ts = (Timespec * 2)(Timespec(0, UTIME_OMIT), Timespec(0, UTIME_OMIT))
    if libc.utimensat(AT_FDCWD, path.encode(), ts, 0) != 0:
        e = ctypes.get_errno()
        raise OSError(e, os.strerror(e))


# ---------------------------------------------------------------------------
# Operations. Each takes the path and returns (final path, bytes read).
# ---------------------------------------------------------------------------


def op_open_ro(p):
    os.close(os.open(p, os.O_RDONLY))
    return p, 0


def op_open_rw(p):
    os.close(os.open(p, os.O_RDWR))
    return p, 0


def op_open_wo(p):
    os.close(os.open(p, os.O_WRONLY))
    return p, 0


def op_fsync_rw(p):
    fd = os.open(p, os.O_RDWR)
    os.fsync(fd)
    os.fdatasync(fd)
    os.close(fd)
    return p, 0


def op_fsync_ro(p):
    fd = os.open(p, os.O_RDONLY)
    os.fsync(fd)
    os.fdatasync(fd)
    os.close(fd)
    return p, 0


def op_ftruncate_same(p):
    fd = os.open(p, os.O_RDWR)
    os.ftruncate(fd, os.fstat(fd).st_size)
    os.close(fd)
    return p, 0


def op_truncate_same(p):
    # coreutils: open(O_WRONLY|O_CREAT) and ftruncate
    run(["truncate", "-s", str(os.stat(p).st_size), p])
    return p, 0


def op_truncate_path_same(p):
    # truncate(2) on the path: the kernel sends the size alone
    os.truncate(p, os.stat(p).st_size)
    return p, 0


def op_chmod(p):
    run(["chmod", "600", p])
    return p, 0


def op_chown(p):
    run(["chown", f"{os.getuid()}:{os.getgid()}", p])
    return p, 0


def op_touch_atime(p):
    run(["touch", "-a", p])
    return p, 0


def op_touch_mtime(p):
    run(["touch", "-m", "-d", "@1000000000", p])
    return p, 0


def op_touch_now(p):
    run(["touch", p])
    return p, 0


def op_utime_omit(p):
    utimensat_omit(p)
    return p, 0


def op_mv_same_dir(p):
    q = p + ".mv"
    run(["mv", p, q])
    return q, 0


def op_mv_to_b(p):
    q = os.path.join(MNT, "b", os.path.basename(p))
    run(["mv", p, q])
    return q, 0


def op_mv_to_pin(p):
    q = os.path.join(MNT, "pin", os.path.basename(p) + ".moved")
    run(["mv", p, q])
    return q, 0


def op_ln_rm(p):
    q = p + ".ln"
    run(["ln", p, q])
    run(["rm", q])
    return p, 0


def op_cp_reflink(p):
    run(["cp", "--reflink=auto", p, p + ".cp"])
    return p, 0


def op_copy_zero(p):
    q = p + ".cp0"
    fi = os.open(p, os.O_RDONLY)
    fo = os.open(q, os.O_WRONLY | os.O_CREAT, 0o644)
    n = os.copy_file_range(fi, fo, 0)
    os.close(fi)
    os.close(fo)
    os.unlink(q)
    assert n == 0, n
    return p, 0


def op_read_4k(p):
    fd = os.open(p, os.O_RDONLY)
    b = os.pread(fd, 4096, 100_000)
    os.close(fd)
    return p, len(b)


def op_mmap_read(p):
    fd = os.open(p, os.O_RDONLY)
    m = mmap.mmap(fd, 0, prot=mmap.PROT_READ)
    _ = m[200_000:204_096]
    m.close()
    os.close(fd)
    return p, 4096


def op_lseek_data_hole(p):
    fd = os.open(p, os.O_RDONLY)
    for whence in (os.SEEK_DATA, os.SEEK_HOLE, os.SEEK_END):
        try:
            os.lseek(fd, 0, whence)
        except OSError as e:
            if e.errno not in (errno.ENXIO, errno.EINVAL):
                raise
    os.close(fd)
    return p, 0


def op_xattr(p):
    for f in (lambda: os.listxattr(p), lambda: os.getxattr(p, "user.x")):
        try:
            f()
        except OSError as e:
            if e.errno not in (errno.ENOTSUP, errno.ENODATA, errno.ENOSYS):
                raise
    return p, 0


def op_stat_readdir(p):
    os.stat(p)
    os.lstat(p)
    os.access(p, os.R_OK | os.W_OK)
    os.listdir(os.path.dirname(p))
    os.statvfs(p)
    run(["ls", "-la", os.path.dirname(p)], quiet=True)
    return p, 0


def op_fallocate_mode0(p):
    fd = os.open(p, os.O_RDWR)
    fallocate(fd, 0, 0, os.fstat(fd).st_size)
    os.close(fd)
    return p, 0


def op_fallocate_keep_size(p):
    fd = os.open(p, os.O_RDWR)
    fallocate(fd, FALLOC_FL_KEEP_SIZE, 0, os.fstat(fd).st_size)
    os.close(fd)
    return p, 0


def op_fallocate_punch(p):
    fd = os.open(p, os.O_RDWR)
    try:
        fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, 0, 4096)
        raise AssertionError("punch hole succeeded")
    except OSError as e:
        if e.errno != errno.EOPNOTSUPP:
            raise
    os.close(fd)
    return p, 0


# Descriptors that operations keep open until `run` has checked the files.
HELD = []


def op_rw_held(p):
    # Some applications keep their files open read-write without writing.
    # The descriptor stays open through the worker passes.
    fd = os.open(p, os.O_RDWR)
    b = os.pread(fd, 4096, 100_000)
    HELD.append(fd)
    return p, len(b)


def op_many_open_close(p):
    for i in range(100):
        os.close(os.open(p, (os.O_RDONLY, os.O_RDWR, os.O_WRONLY)[i % 3]))
    return p, 0


def op_write_same(p):
    fd = os.open(p, os.O_RDWR)
    b = os.pread(fd, 4096, 0)
    os.pwrite(fd, b, 0)
    os.close(fd)
    return p, 4096


def op_append_truncate_back(p):
    fd = os.open(p, os.O_RDWR)
    size = os.fstat(fd).st_size
    os.pwrite(fd, b"tail", size)
    os.ftruncate(fd, size)
    os.close(fd)
    return p, 0


# Expectations, by state: what an operation may do besides the bytes it
# reads. "fetch" = bring chunks from L2 into L1; "upload" = write L2;
# "dirty" = mark chunks dirty; "wtime" = new write time of the blob;
# "mtime", "ctime" = inode times.
ATTR = {"ctime"}
REAL = {"fetch", "upload", "dirty", "wtime", "mtime", "ctime"}

# (name, function, allowed for all states, extra allowed per state, known bug)
OPS = [
    ("open_ro", op_open_ro, set(), {}, None),
    # An open for writing is lazy: the file comes into L1 on the first
    # write, not at the open.
    ("open_rw", op_open_rw, set(), {}, None),
    ("open_wo", op_open_wo, set(), {}, None),
    ("fsync_ro", op_fsync_ro, set(), {}, None),
    ("fsync_rw", op_fsync_rw, set(), {}, None),
    # ftruncate on Linux sets mtime and ctime even if the size stays (the
    # kernel sends the mtime); the blob must not change. truncate(2) on the
    # path sends the size alone, and tierfs keeps both times (POSIX allows
    # it; ext4 and tmpfs move them).
    ("ftruncate_same", op_ftruncate_same, {"mtime", "ctime"}, {}, None),
    ("truncate_same", op_truncate_same, {"mtime", "ctime"}, {}, None),
    ("truncate_path_same", op_truncate_path_same, set(), {}, None),
    ("chmod", op_chmod, ATTR, {}, None),
    ("chown", op_chown, ATTR, {}, None),
    ("touch_atime", op_touch_atime, ATTR, {}, None),
    ("touch_mtime", op_touch_mtime, {"mtime", "ctime"}, {}, None),
    ("touch_now", op_touch_now, {"mtime", "ctime"}, {}, None),
    ("utime_omit", op_utime_omit, ATTR, {}, None),
    ("mv_same_dir", op_mv_same_dir, ATTR, {}, None),
    # pd: a pinned file that was never uploaded is uploaded once tiered.
    ("mv_to_b", op_mv_to_b, ATTR, {"pd": {"upload", "dirty"}}, None),
    # The pin thread brings the file into L1 (whole, or the punched
    # chunks).
    ("mv_to_pin", op_mv_to_pin, ATTR, {"ev": {"fetch"}, "pu": {"fetch"}}, None),
    ("ln_rm", op_ln_rm, ATTR, {}, None),
    ("cp_reflink", op_cp_reflink, set(), {}, None),
    ("copy_zero", op_copy_zero, set(), {}, None),
    # A file that only upload_early paths pin counts as not pinned for the
    # admission of reads: a read of a punched chunk refills nothing here.
    ("read_4k", op_read_4k, set(), {}, None),
    ("mmap_read", op_mmap_read, set(), {}, None),
    ("lseek_data_hole", op_lseek_data_hole, set(), {}, None),
    ("xattr", op_xattr, set(), {}, None),
    ("stat_readdir", op_stat_readdir, set(), {}, None),
    # A reservation within the size of an evicted file needs no space.
    ("fallocate_mode0", op_fallocate_mode0, set(), {}, None),
    ("fallocate_keep_size", op_fallocate_keep_size, set(), {}, None),
    ("fallocate_punch", op_fallocate_punch, set(), {}, None),
    ("many_open_close", op_many_open_close, set(), {}, None),
    # A descriptor opened read-write is no writer until it writes: it holds
    # nothing back while it stays open.
    ("rw_held", op_rw_held, set(), {}, None),
    # Real writes, for the record.
    ("write_same", op_write_same, REAL, {}, None),
    ("append_truncate_back", op_append_truncate_back, REAL, {}, None),
]

MNT = ""


def run(cmd, quiet=False):
    import subprocess

    out = subprocess.DEVNULL if quiet else None
    subprocess.run(cmd, check=True, stdout=out)


def path_of(state, name):
    return os.path.join(MNT, STATE_DIR[state], f"{state}_{name}")


# ---------------------------------------------------------------------------
# Metadata and stores
# ---------------------------------------------------------------------------


def db_conn(db):
    return sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=10)


def lookup(c, path):
    ino = 1
    for part in path.strip("/").split("/"):
        row = c.execute(
            "SELECT ino FROM dentries WHERE parent = ? AND name = ?",
            (ino, part.encode()),
        ).fetchone()
        if row is None:
            return None
        ino = row[0]
    return ino


def bits(raw, n):
    return "".join(
        "1" if i // 8 < len(raw) and raw[i // 8] >> (i % 8) & 1 else "0" for i in range(n)
    )


def blob_state(c, rel):
    """Metadata of the file at `rel` (relative to the mount)."""
    ino = lookup(c, rel)
    if ino is None:
        return None
    row = c.execute(
        "SELECT i.mtime, i.ctime, i.size, b.id, b.last_write, b.chunk_l1, b.chunk_l2,"
        " b.chunk_dirty, b.in_l1 FROM inodes i JOIN blobs b ON b.id = i.blob WHERE i.ino = ?",
        (ino,),
    ).fetchone()
    mtime, ctime, size, bid, last_write, l1, l2, dirty, in_l1 = row
    n = max(1, -(-size // CHUNK))
    return {
        "mtime": mtime,
        "ctime": ctime,
        "size": size,
        "id": bid.hex(),
        "wtime": last_write,
        "l1": bits(l1, n),
        "l2": bits(l2, n),
        "dirty": bits(dirty, n),
        "in_l1": in_l1,
    }


def store_file(root, hexid, digest):
    p = os.path.join(root, "blobs", hexid[:2], hexid)
    try:
        st = os.stat(p)
    except FileNotFoundError:
        return None
    h = ""
    if digest:
        with open(p, "rb") as f:
            h = hashlib.sha256(f.read()).hexdigest()
    return (st.st_size, st.st_mtime_ns, st.st_blocks * 512, h)


def metrics(url):
    text = urllib.request.urlopen(url, timeout=10).read().decode()
    out = {}
    for line in text.splitlines():
        if line.startswith("#") or " " not in line:
            continue
        name, value = line.rsplit(" ", 1)
        base = name.split("{", 1)[0]
        if "source=\"l2\"" in name:
            base += "{l2}"
        out[base] = out.get(base, 0) + float(value)
    return out


def counter(m, name):
    return int(m.get(name, 0))


FETCH_COUNTERS = ["tierfs_fetch_bytes_total", "tierfs_chunks_refilled_total"]
UPLOAD_COUNTERS = [
    "tierfs_upload_bytes_total",
    "tierfs_chunks_uploaded_early_total",
    "tierfs_chunks_reuploaded_total",
]


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------


def cmd_prepare(state, size):
    data = os.urandom(size)
    for name, *_ in OPS:
        with open(path_of(state, name), "wb") as f:
            f.write(data)


def wait_until(what, f, secs=60):
    end = time.time() + secs
    while not f():
        if time.time() > end:
            sys.exit(f"timed out waiting for {what}")
        time.sleep(0.2)


def cmd_wait_clean(db, state):
    def ok():
        with db_conn(db) as c:
            return all(
                "1" not in blob_state(c, path_of(state, n)[len(MNT):])["dirty"] for n, *_ in OPS
            )

    wait_until(f"the {state} files to be uploaded", ok)


def cmd_wait_evicted(db, state):
    def ok():
        with db_conn(db) as c:
            for n, *_ in OPS:
                s = blob_state(c, path_of(state, n)[len(MNT):])
                if state == "pu" and s["l1"][0] != "0":
                    return False
                if state != "pu" and s["l1"] != "0" * len(s["l1"]):
                    return False
            return True

    wait_until(f"the {state} files to leave L1", ok, 120)


def cmd_run(db, url, states, l2_root):
    rows = []
    failures = []
    pending = []
    for state in states:
        for name, fn, allow, extra, bug in OPS:
            p = path_of(state, name)
            if bug and not KNOWN_BUGS:
                rows.append((state, name, f"SKIP (known bug: {bug}; E2E_KNOWN_BUGS=1 runs it)"))
                continue
            allowed = set(allow) | set(extra.get(state, set()))
            with db_conn(db) as c:
                before = blob_state(c, p[len(MNT):])
            l2_before = store_file(l2_root, before["id"], True)
            m0 = metrics(url)
            if os.environ.get("E2E_TRACE"):
                print(f"{time.strftime('%H:%M:%S')} {state} {name} {before['id']}", file=sys.stderr)
            q, read = fn(p)
            if name == "mv_to_pin" and "fetch" in allowed:
                # The pin thread brings the blob into L1 in the background.
                def in_l1():
                    with db_conn(db) as c:
                        return "0" not in blob_state(c, q[len(MNT):])["l1"]

                wait_until(f"{q} in L1", in_l1, 30)
            m1 = metrics(url)
            problems = []
            if "fetch" not in allowed:
                for k in FETCH_COUNTERS:
                    if counter(m1, k) != counter(m0, k):
                        problems.append(f"{k} +{counter(m1, k) - counter(m0, k)}")
                l2_read = counter(m1, "tierfs_read_bytes_total{l2}") - counter(
                    m0, "tierfs_read_bytes_total{l2}"
                )
                # The kernel reads ahead: allow 1 MiB beyond the bytes read.
                if l2_read > read + (1 << 20):
                    problems.append(f"read {l2_read} bytes from L2 for {read}")
            pending.append((state, name, q, allowed, before, l2_before, problems))
    # Let the upload workers run a few passes (upload_delay is 1s).
    time.sleep(4)
    with db_conn(db) as c:
        for state, name, q, allowed, before, l2_before, problems in pending:
            after = blob_state(c, q[len(MNT):])
            if after is None:
                problems.append("file gone")
                rows.append((state, name, "FAIL: " + "; ".join(problems)))
                failures.append((state, name))
                continue
            if after["id"] != before["id"]:
                problems.append(f"new blob {after['id']}")
            if "upload" not in allowed:
                l2_after = store_file(l2_root, before["id"], True)
                if l2_after != l2_before:
                    problems.append(f"L2 blob changed {l2_before} -> {l2_after}")
                if after["l2"] != before["l2"]:
                    problems.append(f"l2 bits {before['l2']} -> {after['l2']}")
            if "dirty" not in allowed and after["dirty"] != before["dirty"]:
                problems.append(f"dirty bits {before['dirty']} -> {after['dirty']}")
            if "fetch" not in allowed and after["l1"] != before["l1"]:
                problems.append(f"l1 bits {before['l1']} -> {after['l1']}")
            if "wtime" not in allowed and after["wtime"] != before["wtime"]:
                problems.append("new write time")
            if "mtime" not in allowed and after["mtime"] != before["mtime"]:
                problems.append("new mtime")
            if "ctime" not in allowed and after["ctime"] != before["ctime"]:
                problems.append("new ctime")
            if after["size"] != before["size"]:
                problems.append(f"size {before['size']} -> {after['size']}")
            notes = []
            if "fetch" in allowed and after["l1"] != before["l1"]:
                notes.append(f"fetched (l1 {before['l1']} -> {after['l1']})")
            if "upload" in allowed and store_file(l2_root, before["id"], True) != l2_before:
                notes.append("uploaded")
            if problems:
                rows.append((state, name, "FAIL: " + "; ".join(problems)))
                failures.append((state, name))
            else:
                rows.append((state, name, "ok" + (" (" + ", ".join(notes) + ")" if notes else "")))
    for fd in HELD:
        os.close(fd)
    HELD.clear()
    for state, name, result in rows:
        print(f"  {state:3} {name:22} {result}")
    if failures:
        sys.exit(f"{len(failures)} operations did data work: {failures}")


def cmd_o_trunc_empty(db):
    """open(O_TRUNC) of an empty file changes no data. The kernel sends it
    as an open and a setattr to size 0 with the mtime and without a file
    handle (no FUSE_ATOMIC_O_TRUNC). The mtime and ctime may move: POSIX
    asks for that on every O_TRUNC of an existing file."""
    p = os.path.join(MNT, "a", "empty")
    os.close(os.open(p, os.O_WRONLY | os.O_CREAT, 0o644))
    time.sleep(2.5)
    with db_conn(db) as c:
        before = blob_state(c, p[len(MNT):])
    for flags in (os.O_RDWR | os.O_TRUNC, os.O_WRONLY | os.O_TRUNC):
        os.close(os.open(p, flags))
    time.sleep(2.5)
    with db_conn(db) as c:
        after = blob_state(c, p[len(MNT):])
    for s in (before, after):
        del s["mtime"], s["ctime"]
    if after != before:
        sys.exit(f"open(O_TRUNC) of an empty file changed it: {before} -> {after}")
    print("  open(O_TRUNC) of an empty file: ok")


def main():
    global MNT
    cmd, MNT = sys.argv[1], sys.argv[2].rstrip("/")
    if cmd == "prepare":
        cmd_prepare(sys.argv[3], int(sys.argv[4]))
    elif cmd == "wait-clean":
        cmd_wait_clean(sys.argv[3], sys.argv[4])
    elif cmd == "wait-evicted":
        cmd_wait_evicted(sys.argv[3], sys.argv[4])
    elif cmd == "run":
        cmd_run(sys.argv[3], sys.argv[4], sys.argv[6:], sys.argv[5])
    elif cmd == "o-trunc-empty":
        cmd_o_trunc_empty(sys.argv[3])
    else:
        sys.exit(f"unknown command {cmd}")


if __name__ == "__main__":
    main()
