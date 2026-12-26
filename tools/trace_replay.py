#!/usr/bin/env python3
"""Replay a tierfs trace against cache policies for L1.

tierfs writes the trace with a [trace] table in its config (see README,
"Trace"). This script reads it and simulates L1 at chunk granularity under
several policies, so the policy of the one cache for written and read data
(T20) can be chosen from real traffic.

Usage:

    python3 -I tools/trace_replay.py [options] TRACE...
    python3 -I tools/trace_replay.py --selftest

Pass the rotated file and the current one to replay both; the script
replays files in the order of their first records and warns when they
overlap. Lists of values are separated by commas:

    python3 -I tools/trace_replay.py --capacity 40G,90G trace.tsv.1 trace.tsv

Options:

    --policy P,...      current, lru2, lru1, wtinylfu (default: all)
    --capacity S,...    L1 sizes to simulate (default: the L1 size of the
                        header minus min_free). Sizes take K, M, G, T.
    --warmup DUR        leave the start of the trace out of the results
                        (default 6h). Durations take ms, s, m, h.
    --window DUR        a second access within this time admits a chunk
                        (lru2 and current; default: read_cache_window of
                        the header, else 1h)
    --no-block-check    count a read of other bytes of a chunk as an
                        access too (see "An access" below)
    --fill-delay DUR    how long the copy of an admitted or read-ahead
                        chunk into L1 takes (default: the chunk's size at
                        --l2-bandwidth)
    --l2-bandwidth S    bytes per second a fill reads from L2 (default
                        20M, about 0.2 s for a chunk of 4 MiB)
    --ghost N           chunks the ghost list of lru2 remembers, the
                        oldest go first (default 65536, as tierfs's
                        probation map)
    --read-cache-max S  the read cache budget of current, a size or a
                        percentage of the L1 size of the header (default:
                        read_cache_max of the header, else 10%)
    --prefetch N        chunks read ahead of a sequential run (default:
                        prefetch_chunks of the header, else 4; 0 for none)
    --by-rule           a second table per capacity, split by rule
    --json FILE         also write the results as JSON (- for stdout)
    --selftest          run the built-in tests and exit

The model:

- L1 holds chunks (the chunk size of the header, 4 MiB). A chunk takes its
  size against the capacity: a whole chunk, or less for the last chunk of
  a blob. The size of a blob is the largest end its records reach in the
  whole trace (a first pass over the files finds it), or its length after
  a truncation.
- The capacity is all of L1 above min_free. Pinned files that sit in L1
  before the trace starts take part of it, but the replay only learns of
  them when a record touches them. So the default capacity is larger than
  what the cache really had; pass a smaller --capacity to correct for it.
- Written chunks are in L1. A chunk of a blob that is pinned without
  upload_early never leaves. Others can leave upload_delay after their
  last write (chunk_quiet if upload_early applies); until then they count
  against the capacity but cannot be evicted. When they become evictable,
  they enter the policy as a fresh entry. Over capacity with nothing
  evictable, L1 goes over: the report shows the peak and the time spent
  over.
- The state of a blob comes from the rule of its records (the header maps
  rule names to policies; unknown names, "default", "untracked" and "-"
  take the default policy) until a P record sets it. A P record (a rename,
  a link or an unlink changed it) locks the blob's chunks in L1 for good
  if the blob is now pinned without upload_early, and gives chunks locked
  for good an unlock time of upload_delay (chunk_quiet) from then if not.
  A read of a blob that is pinned without upload_early is a hit: tierfs
  keeps such blobs whole in L1, and the chunk is added to L1 for good.
- A read of a chunk in L1 is a hit, of another chunk a miss (a read from
  L2), counted in bytes. A miss of a chunk that no record read or wrote
  before is also a cold miss. That is the same for every policy, except
  where read-ahead brought a chunk into L1 before its first read: that
  read is a hit, and the policy has one cold miss less.
- Deletes drop the chunks of the blob; truncations drop the chunks past
  the new length.
- Sequential runs are found per handle as tierfs does (16 MiB of
  contiguous reads, 1 MiB slack, up to 32 runs per handle). Their reads
  are reported separately, with their own hit, miss and cold columns. They
  never admit a chunk and do not count as accesses; they only hit or miss.
  With --prefetch N each sequential read brings the N chunks from the
  second chunk after it on into L1 (read-ahead bytes), unless they are
  there or the blob is pinned without upload_early. Such a chunk is a
  read-ahead chunk, and every read that hits it a read-ahead hit, until
  it becomes a normal entry. In lru1, lru2 and wtinylfu (the rule of the
  one cache of T20): every read of its own run moves it to the victim end
  (it was used). A read of any other run, sequential or not, exempts it
  from the 30 s rule and is a hit as any other for the policy. A second
  access by other runs, counted as tierfs 0.4.0 counts it (see "An
  access" below; sequential reads are none), makes it a normal entry. So
  a second stream leaves it a read-ahead chunk, and random readers make
  it a normal one with their second access. A read-ahead chunk that 30 s
  after its fill was read by no run moves to the victim end. In current,
  as in 0.4.0: a read of its own run moves it to the front of the
  read-ahead list, a second access of other runs moves it to the read
  cache, and any other read of another run to the newest end of the
  read-ahead list.
- An access of a chunk, as tierfs's probation map counts it: the first
  read, or a read by another run than the chunk's last access, at least
  1 s after it, that reads bytes read before. A chunk has 256 blocks
  (16 KiB in a chunk of 4 MiB); a read takes the blocks it covers whole,
  or the block it starts in if it covers none, and an access must take a
  block that the reads since the last access took (--no-block-check
  drops this condition). After --window the count starts over. So readers
  that each take a chunk once, in pieces, make one access each, and
  admit nothing under lru2 and current. Writes count as accesses (for the
  frequencies of wtinylfu); the writes of one handle are one run.
- A fill (the copy of an admitted or read-ahead chunk into L1) takes
  --fill-delay. Until it is done, reads of the chunk are misses, also
  counted as "pending".
- Eviction: when writes (or chunks that become evictable, or a P record)
  bring L1 over its capacity, every policy evicts down to the capacity
  minus (target_free - min_free), as tierfs's evictor does. A fill evicts
  only what it needs, by the policy's order: the LRU tail for lru1 and
  lru2, the frequency duel for wtinylfu. current never evicts for a fill;
  it skips the fill.

Not modelled: whole fetches of blobs on reads (whole_fetch; the replay
warns when the header says 1); the pause of the read-ahead of a run that
outruns it; whole copies into L1, which the trace does not show: the
fetch of an evicted blob for a write (ensure_l1), copies on write and the
copies of share and make_private, and the pin thread's fetch of a blob
that became pinned (its chunks come in when they are read). A rename
between two rules of the same policy writes no P record, so --by-rule
counts the later records of the file under its old rule.

Policies:

- current: an approximation of tierfs 0.4.0. Evictable written chunks
  leave L1 whole-blob by the blob's last open or read, first. A read cache
  of chunks with its own budget (--read-cache-max) admits a chunk on its
  second access within --window, read-ahead goes into a budget of 1/16 of
  that (at most 256 MiB), and fills are skipped when L1 is full (counted
  as skipped; the next read of a skipped chunk admits it again). Under
  pressure it evicts down to target_free: whole blobs first, then
  read-ahead chunks, then cached chunks, each least recently used first.
  It leaves out the second eviction stage, and has no 30 s rule. Use it
  to check the model against the counters of a host.
- lru2: one LRU over all chunks. A read miss admits the chunk on its second
  access within --window (a ghost list of chunk ids).
- lru1: one LRU, a read miss admits at once.
- wtinylfu: a window LRU of 1 % of the capacity that admits on the first
  read, and a main segmented LRU (20 % probation, 80 % protected). A chunk
  leaves the window into the main part only if its access count is higher
  than that of the main part's victim. Counts are exact per chunk and all
  halve whenever the accesses reach 10 times the capacity in chunks.

The trace may hold several runs of tierfs (a restart appends a header with
a new "# run"); handles are told apart per run. Records may be up to about
a second out of time order; the reader sorts them within 2 s.
"""

import argparse
import heapq
import json
import os
import sys
import tempfile
from collections import OrderedDict

SEQ_TRIGGER = 16 << 20
SEQ_SLACK = 1 << 20
STREAMS = 32
CORRELATED = 1000
REORDER = 2000
PROBATION_CAPACITY = 65536
AHEAD_CAP = 256 << 20
# Blocks of a chunk that the access check tells apart (tierfs's BLOCKS).
BLOCKS = 256
ALL_BLOCKS = (1 << BLOCKS) - 1
# Unread read-ahead moves to the victim end after this long.
AHEAD_UNREAD = 30000
INF = float("inf")
POLICIES = ("current", "lru2", "lru1", "wtinylfu")
# tierfs's defaults, for a header without "# read_cache".
DEFAULT_READ_CACHE = 0.10
DEFAULT_WINDOW = 3600000
DEFAULT_PREFETCH = 4

# Counters per rule.
(
    HIT,
    MISS,
    COLD,
    SEQ_HIT,
    SEQ_MISS,
    SEQ_COLD,
    PEND,
    FILL,
    AHEAD,
    AHEAD_HIT,
    EV_W,
    EV_R,
    SKIP,
) = range(13)
COUNTERS = (
    "hit",
    "miss",
    "cold_miss",
    "seq_hit",
    "seq_miss",
    "seq_cold_miss",
    "pending",
    "fill",
    "ahead",
    "ahead_hit",
    "evicted_written",
    "evicted_read",
    "skipped_fills",
)


def parse_size(s):
    """Bytes of "123", "40G", "40GB" or "40GiB" (powers of 1024)."""
    t = s.strip().upper()
    if t.endswith("IB") and t[-3:-2] in ("K", "M", "G", "T"):
        t = t[:-2]
    elif t.endswith("B"):
        t = t[:-1]
    shift = {"K": 10, "M": 20, "G": 30, "T": 40}.get(t[-1:], 0)
    if shift:
        t = t[:-1]
    if not t.isdigit():
        raise ValueError("bad size %r: use K, M, G or T" % s)
    return int(t) << shift


def parse_duration(s):
    t = s.strip()
    for unit, ms in (("ms", 1), ("s", 1000), ("m", 60000), ("h", 3600000)):
        if t.endswith(unit) and t[: -len(unit)].isdigit():
            return int(t[: -len(unit)]) * ms
    raise ValueError("bad duration %r: use ms, s, m or h" % s)


def size_list(s):
    return [parse_size(x) for x in s.split(",") if x.strip()]


def policy_list(s):
    out = [x.strip() for x in s.split(",") if x.strip()]
    for p in out:
        if p not in POLICIES:
            raise argparse.ArgumentTypeError(
                "unknown policy %r (choose from %s)" % (p, ", ".join(POLICIES))
            )
    return out


def cache_size(s):
    t = s.strip()
    if t.endswith("%"):
        return float(t[:-1]) / 100
    return parse_size(t)


def unescape(s):
    if "\\" not in s:
        return s
    out = []
    i = 0
    while i < len(s):
        c = s[i]
        if c == "\\" and i + 1 < len(s):
            out.append({"t": "\t", "n": "\n", "r": "\r", "\\": "\\"}.get(s[i + 1], s[i + 1]))
            i += 2
        else:
            out.append(c)
            i += 1
    return "".join(out)


def human(n):
    for unit, shift in (("T", 40), ("G", 30), ("M", 20), ("K", 10)):
        if abs(n) >= 1 << shift:
            return "%.1f%s" % (n / (1 << shift), unit)
    return str(int(n))


def warn(msg):
    print("warning: " + msg, file=sys.stderr)


class Header:
    """The configuration a trace file starts with."""

    def __init__(self):
        self.version = None
        self.chunk = 4 << 20
        self.slot = 64 << 10
        self.l1_total = 0
        self.min_free = 0
        self.target_free = 0
        self.upload_delay = 60000
        self.chunk_quiet = 45000
        self.read_cache_max = None
        self.read_cache_window = None
        self.prefetch_chunks = None
        self.whole_fetch = False
        self.default_pinned = False
        # name -> (pinned, early)
        self.rules = {}
        self.seen = False

    def line(self, line):
        f = line[1:].strip().split(" ")
        key = f[0]
        if key == "tierfs-trace":
            self.version = int(f[1])
            if self.version != 1:
                raise SystemExit("unknown trace version %d" % self.version)
        elif key == "chunk":
            self.chunk = int(f[1])
        elif key == "slot":
            self.slot = int(f[1])
        elif key == "l1":
            self.l1_total, self.min_free, self.target_free = (int(x) for x in f[1:4])
        elif key == "upload_delay":
            self.upload_delay = int(f[1])
        elif key == "chunk_quiet":
            self.chunk_quiet = int(f[1])
        elif key == "read_cache":
            self.read_cache_max, self.read_cache_window, self.prefetch_chunks = (
                int(x) for x in f[1:4]
            )
        elif key == "whole_fetch":
            self.whole_fetch = f[1] == "1"
        elif key == "default":
            self.default_pinned = f[1] == "pinned"
        elif key == "rule":
            # The name may hold spaces: it is all but the last two fields.
            rest = line[1:].strip()[len("rule ") :]
            name, policy, early = rest.rsplit(" ", 2)
            self.rules[unescape(name)] = (policy == "pinned", early == "1")

    def rule_of(self, name):
        """(pinned, early) of a rule name; the default for unknown names
        ('default', 'untracked', '-')."""
        return self.rules.get(name, (self.default_pinned, False))


def peek_header(path):
    """The header at the start of a trace file."""
    hdr = Header()
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            if not line.startswith("#"):
                break
            if not line.startswith("# run "):
                hdr.line(line)
    return hdr


class Reader:
    """Streams the records of trace files, sorted by time within REORDER
    milliseconds. Each record is a tuple (t, seq, kind, ...)."""

    def __init__(self, paths, blobs):
        self.paths = paths
        self.header = Header()
        self.blobs = blobs
        self.malformed = 0
        self.dropped = 0
        self.records = 0
        self.first_t = None
        self.last_t = None
        # Rule names of R and W records.
        self.rule_names = set()
        # Records whose time was raised to that of a record before them.
        self.clamped = 0
        # Headers of later runs that differ from the first one.
        self.header_changes = []

    def blob(self, s):
        b = self.blobs.get(s)
        if b is None:
            b = len(self.blobs) + 1
            self.blobs[s] = b
        return b

    def events(self):
        """The records in time order. A record more than REORDER behind
        the newest one gets the time of the record before it, so time
        never runs backwards."""
        for rec in self.sorted_events():
            t = rec[0]
            if self.last_out is not None and t < self.last_out:
                self.clamped += 1
                rec = (self.last_out,) + rec[1:]
            else:
                self.last_out = t
            yield rec

    last_out = None

    def sorted_events(self):
        heap = []
        seq = 0
        maxt = 0
        run = 0
        hdr = self.header
        first_lines = None
        lines = []
        for path in self.paths:
            with open(path, encoding="utf-8", errors="replace") as f:
                for line in f:
                    if line.startswith("#"):
                        # Every run and every rotated file starts with a
                        # header. The first one sets the model; later ones
                        # only start a new run of handle numbers.
                        if line.startswith("# run "):
                            run = int(line.split()[2])
                        elif not line.startswith("# start "):
                            lines.append(line.rstrip("\n"))
                            if not hdr.seen:
                                hdr.line(line)
                        continue
                    if lines:
                        if first_lines is None:
                            first_lines = lines
                        elif lines != first_lines:
                            self.header_changes.append((path, run, sorted(set(lines) ^ set(first_lines))))
                        lines = []
                    hdr.seen = True
                    line = line.rstrip("\n")
                    if not line:
                        continue
                    try:
                        rec = self.parse(line, run, seq)
                    except (ValueError, IndexError):
                        self.malformed += 1
                        continue
                    if rec is None:
                        continue
                    seq += 1
                    t = rec[0]
                    heapq.heappush(heap, rec)
                    if t > maxt:
                        maxt = t
                    while heap and heap[0][0] <= maxt - REORDER:
                        yield heapq.heappop(heap)
        while heap:
            yield heapq.heappop(heap)

    def parse(self, line, run, seq):
        f = line.split("\t")
        k = f[0]
        t = int(f[1])
        if k == "X":
            self.dropped += int(f[2])
            return None
        self.records += 1
        if self.first_t is None or t < self.first_t:
            self.first_t = t
        if self.last_t is None or t > self.last_t:
            self.last_t = t
        if k == "R":
            rule = unescape(f[7])
            self.rule_names.add(rule)
            return (t, seq, "R", (run, int(f[2])), self.blob(f[3]), int(f[4]), int(f[5]), f[6], rule)
        if k == "W":
            rule = unescape(f[6])
            self.rule_names.add(rule)
            return (t, seq, "W", (run, int(f[2])), self.blob(f[3]), int(f[4]), int(f[5]), rule)
        if k == "T":
            return (t, seq, "T", (run, int(f[2])), self.blob(f[3]), int(f[4]))
        if k == "O":
            return (t, seq, "O", (run, int(f[2])), self.blob(f[3]))
        if k == "C":
            return (t, seq, "C", (run, int(f[2])))
        if k == "D":
            return (t, seq, "D", self.blob(f[2]))
        if k == "P":
            return (t, seq, "P", self.blob(f[2]), f[3] == "pinned", f[4] == "1", unescape(f[5]))
        raise ValueError(k)


def first_pass(paths, blobs):
    """Reads the files once. Returns the largest end any record reached,
    per blob (the size of the blob's chunks in L1; the read-ahead never
    goes past it), and the time of the first and the last record of each
    file, (None, None) for a file without records."""
    ext = {}
    spans = {}
    r = Reader(paths, blobs)
    for path in paths:
        first = last = None
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                k = line[:1]
                if k == "#" or k == "\n" or not k:
                    continue
                f2 = line.rstrip("\n").split("\t")
                try:
                    t = int(f2[1])
                    if first is None:
                        first = t
                    last = t
                    if k not in ("R", "W", "T"):
                        continue
                    b = r.blob(f2[3])
                    end = int(f2[4]) if k == "T" else int(f2[4]) + int(f2[5])
                except (ValueError, IndexError):
                    continue
                if end > ext.get(b, 0):
                    ext[b] = end
        spans[path] = (first, last)
    return ext, spans


def order_files(paths, spans, warnings):
    """The files in the order of their first records. Warns when that is
    not the order given, and when a file starts before the one before it
    ends (more than REORDER), which the replay cannot sort."""
    out = sorted(paths, key=lambda p: (spans[p][0] is None, spans[p][0] or 0))
    if out != list(paths):
        warnings.append("files replayed in the order of their first records: " + ", ".join(out))
    prev = None
    for p in out:
        first, last = spans[p]
        if first is None:
            continue
        if prev is not None and first < spans[prev][1] - REORDER:
            warnings.append(
                "%s starts %.1f s before %s ends: the records in between are replayed late"
                % (p, (spans[prev][1] - first) / 1000, prev)
            )
        prev = p
    return out


class Seg:
    """The part of a read in one chunk."""

    __slots__ = ("key", "n", "size", "seq", "new", "second", "cold", "run", "ahead")

    def __init__(self, key, n, size, seq, new, cold, run, ahead):
        self.key = key
        self.n = n
        self.size = size
        self.seq = seq
        # An access (`Shared.new_access`), and one that is not the
        # first: a second access of the chunk, as tierfs's probe admits.
        self.new = new > 0
        self.second = new == 2
        self.cold = cold
        self.run = run
        # (key, size) of the chunks to read ahead.
        self.ahead = ahead


class Shared:
    """What does not depend on the policy: the runs of each handle, which
    reads are accesses, which chunks were seen before, the size of each
    blob and its state."""

    def __init__(self, hdr, args, extents):
        self.hdr = hdr
        self.chunk = hdr.chunk
        self.block = -(-hdr.chunk // BLOCKS)
        self.prefetch = args.prefetch
        self.window = args.window
        self.block_check = not args.no_block_check
        self.extents = extents
        self.handles = {}
        self.write_runs = {}
        # key -> [time, run, blocks]: the chunk's last access, and the
        # blocks read since (tierfs's Probe).
        self.corr = {}
        self.seen = set()
        self.runs = 0
        # The largest end the records of a blob reached so far.
        self.size = {}
        # blob -> (pinned, early) of its last P record.
        self.state = {}

    def lock_of(self, blob, rule):
        """How long written chunks of `blob` stay locked: INF for a blob
        pinned without upload_early, else the delay in ms."""
        st = self.state.get(blob)
        pinned, early = st if st is not None else self.hdr.rule_of(rule)
        if pinned and not early:
            return INF
        return self.hdr.chunk_quiet if early else self.hdr.upload_delay

    def chunk_size(self, blob, c, end):
        return max(1, min(self.chunk, end - c * self.chunk))

    def stream(self, hk, off, n, t):
        """tierfs's SeqTrack.note: returns (run, bytes of the run before)."""
        streams = self.handles.get(hk)
        if streams is None:
            streams = self.handles[hk] = []
        end = off + n
        best = None
        bestd = None
        for s in streams:
            nxt = s[1]
            near = off + SEQ_SLACK >= nxt and off <= nxt + SEQ_SLACK
            if near and (end > nxt or t - s[3] < CORRELATED):
                d = abs(off - nxt)
                if bestd is None or d < bestd:
                    best, bestd = s, d
        if best is not None:
            before = best[2]
            best[2] += n
            if end > best[1]:
                best[1] = end
            best[3] = t
            return best[0], before
        self.runs += 1
        s = [self.runs, end, n, t]
        if len(streams) < STREAMS:
            streams.append(s)
        else:
            i = min(range(len(streams)), key=lambda j: streams[j][3])
            streams[i] = s
        return self.runs, 0

    def blocks(self, lo, hi):
        """The blocks a read of the bytes lo..hi of a chunk takes, as
        tierfs's Touch::new: those it covers whole, or the block it starts
        in if it covers none."""
        b = self.block
        first = -(-lo // b)
        last = min(hi // b, BLOCKS)
        if first < last:
            return ((1 << last) - 1) ^ ((1 << first) - 1)
        return 1 << min(lo // b, BLOCKS - 1)

    def new_access(self, key, t, run, blocks):
        """An access as tierfs's probation map (ReadCache::probe) counts
        one: 1 for the first read, or one after the window; 2 for a read
        by another run at least CORRELATED after the last access that
        takes a block read since (the second access that tierfs admits);
        0 for a read that is no access."""
        e = self.corr.get(key)
        if e is None or t - e[0] > self.window:
            self.corr[key] = [t, run, blocks]
            return 1
        if e[1] != run and t - e[0] >= CORRELATED and (not self.block_check or e[2] & blocks):
            self.corr[key] = [t, run, blocks]
            return 2
        e[2] |= blocks
        return 0

    def grow(self, blob, end):
        """The size of `blob` after a record that reached `end`: the
        largest end its records reach in the whole trace (the first pass),
        or what they reached so far if that is more (after a truncation)."""
        size = self.size.get(blob, 0)
        if end > size:
            self.size[blob] = size = end
        return max(size, self.extents.get(blob, 0))

    def read(self, t, hk, blob, off, n):
        C = self.chunk
        run, before = self.stream(hk, off, n, t)
        end = off + n
        size = self.grow(blob, end)
        segs = []
        base = blob << 32
        for c in range(off // C, (end - 1) // C + 1):
            a = max(off, c * C)
            b = min(end, (c + 1) * C)
            key = base | c
            seq = before + (b - off) >= SEQ_TRIGGER
            new = 0 if seq else self.new_access(key, t, run, self.blocks(a - c * C, b - c * C))
            cold = key not in self.seen
            if cold:
                self.seen.add(key)
            ahead = ()
            if seq and self.prefetch:
                ahead = tuple(
                    (base | i, self.chunk_size(blob, i, size))
                    for i in range(c + 2, c + 2 + self.prefetch)
                    if i * C < size
                )
            segs.append(
                Seg(key, b - a, self.chunk_size(blob, c, size), seq, new, cold, run, ahead)
            )
        return segs

    def write(self, t, hk, blob, off, n):
        C = self.chunk
        out = []
        if n == 0:
            return out
        run = self.write_runs.get(hk)
        if run is None:
            self.runs += 1
            run = self.write_runs[hk] = self.runs
        size = self.grow(blob, off + n)
        base = blob << 32
        for c in range(off // C, (off + n - 1) // C + 1):
            key = base | c
            self.seen.add(key)
            new = self.new_access(key, t, run, ALL_BLOCKS) > 0
            out.append((key, new, self.chunk_size(blob, c, size)))
        return out

    def truncate(self, blob, length):
        self.size[blob] = length
        self.extents[blob] = length

    def close(self, hk):
        self.handles.pop(hk, None)
        self.write_runs.pop(hk, None)

    def delete(self, blob):
        self.size.pop(blob, None)
        self.state.pop(blob, None)


class Sim:
    """L1 under one policy and one capacity. Subclasses keep the order of
    the evictable chunks."""

    name = "?"
    # Unread read-ahead moves to the victim end after AHEAD_UNREAD.
    ahead_timeout = True

    def __init__(self, cap_bytes, hdr, args):
        self.C = hdr.chunk
        self.cap = cap_bytes
        self.hdr = hdr
        self.args = args
        # Resident chunks: key -> [origin 'w' | 'r' | 'a', rule id, size].
        self.meta = {}
        self.used = 0
        # Written chunks that cannot leave yet: key -> unlock time.
        self.locked = {}
        self.heap = []
        self.blob_res = {}
        # Fills under way: key -> (ready time, origin, rule, size, run),
        # and their ready times in a heap.
        self.pending = {}
        self.fills = []
        # Read-ahead chunks by the time they came in, for the 30 s rule,
        # and the state of each chunk that is still "ahead": [the run it
        # was read ahead for, whether another run read it, whether its own
        # run read it, the time it came in] (see `ahead_read`; not for
        # current, which keeps its own).
        self.ahead_q = []
        self.ahead_info = {}
        self.stats = {}
        self.counting = False
        self.last_t = None
        self.over_ms = 0
        self.over_peak = 0
        # Over capacity, the evictor frees target_free (tierfs's
        # hysteresis): it evicts down to this.
        self.low = max(0, cap_bytes - max(0, hdr.target_free - hdr.min_free))
        # The rule of the read being served.
        self.rule = 0

    def st(self, rule):
        s = self.stats.get(rule)
        if s is None:
            s = self.stats[rule] = [0] * len(COUNTERS)
        return s

    # -- the policy's part -------------------------------------------------

    def add_evictable(self, key, origin, run=None):
        raise NotImplementedError

    def remove(self, key):
        raise NotImplementedError

    def victims(self):
        raise NotImplementedError

    def demote(self, key):
        """Moves an evictable chunk to the victim end."""

    def on_hit(self, key, seg, t):
        pass

    def on_miss(self, key, seg, t):
        raise NotImplementedError

    def admit_ahead(self, key, size):
        return True

    def can_fill(self, key, origin, size, t):
        """Whether a fill that is ready may copy its chunk now."""
        return True

    def on_access(self, key):
        pass

    def on_blob(self, blob):
        pass

    # -- the common part ---------------------------------------------------

    def advance(self, t, counting):
        if self.last_t is not None and self.used > self.cap and counting:
            self.over_ms += t - self.last_t
        self.last_t = t
        self.counting = counting
        heap = self.heap
        freed = False
        while heap and heap[0][0] <= t:
            ut, key = heapq.heappop(heap)
            if self.locked.get(key) == ut:
                del self.locked[key]
                self.add_evictable(key, "w")
                freed = True
        if freed:
            self.make_room(True)
        fills = self.fills
        while fills and fills[0][0] <= t:
            ready, key = heapq.heappop(fills)
            p = self.pending.get(key)
            if p is None or p[0] != ready:
                continue
            del self.pending[key]
            # At its ready time: the 30 s rule counts from there.
            self.fill(key, p, ready)
        q = self.ahead_q
        while q and q[0][0] + AHEAD_UNREAD <= t:
            came, key = heapq.heappop(q)
            info = self.ahead_info.get(key)
            m = self.meta.get(key)
            # Only for the copy this entry is for (an evicted chunk read
            # ahead again has an entry of its own), and only while it is a
            # read-ahead chunk (a write makes it written data).
            if (
                info is not None
                and info[3] == came
                and m is not None
                and m[0] == "a"
                and not info[1]
                and not info[2]
            ):
                # Nobody read it in 30 s.
                self.demote(key)

    def ahead_read(self, key, m, seg):
        """A read of a chunk that is still "ahead", as the one cache of T20
        treats it. Every such read is a read-ahead hit. Returns True if the
        policy must leave the chunk's place alone.

        Its own run reads it: it was used, and every read of the run moves
        it to the victim end. Another run reads it, sequential or not: the
        30 s rule no longer applies, and the policy handles the hit as any
        other. A second access of the chunk by other runs, as tierfs's
        probation map counts it (non-sequential, another run, a second
        later, a block read before: `Seg.second`), makes it a normal entry
        ("r")."""
        info = self.ahead_info.get(key)
        if info is None:
            m[0] = "r"
            return False
        if seg.run == info[0]:
            info[2] = True
            self.demote(key)
            return True
        info[1] = True
        if seg.second:
            del self.ahead_info[key]
            m[0] = "r"
        return False

    def admit(self, key, origin, rule, size, run, t):
        """Starts the fill of a chunk; it is in L1 after the fill delay."""
        args = self.args
        delay = args.fill_delay if args.fill_delay is not None else size * 1000 // args.l2_bandwidth
        ready = t + delay
        self.pending[key] = (ready, origin, rule, size, run)
        heapq.heappush(self.fills, (ready, key))
        if delay <= 0:
            del self.pending[key]
            self.fill(key, (ready, origin, rule, size, run), t)

    def fill(self, key, p, t):
        _, origin, rule, size, run = p
        if key in self.meta:
            # A write brought the chunk in meanwhile.
            return
        if not self.can_fill(key, origin, size, t):
            if self.counting:
                self.st(rule)[SKIP] += 1
            return
        self.insert(key, origin, rule, size, run)
        if self.counting:
            self.st(rule)[AHEAD if origin == "a" else FILL] += size
        if origin == "a" and self.ahead_timeout:
            heapq.heappush(self.ahead_q, (t, key))
            self.ahead_info[key] = [run, False, False, t]
        self.make_room(False)

    def place(self, key, origin, rule, size):
        """Puts a chunk into L1, without a place in the policy yet."""
        self.meta[key] = [origin, rule, size]
        self.used += size
        b = key >> 32
        s = self.blob_res.get(b)
        if s is None:
            s = self.blob_res[b] = set()
        s.add(key & 0xFFFFFFFF)

    def unplace(self, key):
        self.ahead_info.pop(key, None)
        m = self.meta.pop(key)
        self.used -= m[2]
        b = key >> 32
        s = self.blob_res.get(b)
        if s is not None:
            s.discard(key & 0xFFFFFFFF)
            if not s:
                del self.blob_res[b]
        return m

    def resize(self, m, size):
        if m[2] != size:
            self.used += size - m[2]
            m[2] = size

    def insert(self, key, origin, rule, size, run=None):
        self.place(key, origin, rule, size)
        self.add_evictable(key, origin, run)

    def evict(self, key):
        m = self.unplace(key)
        if self.counting:
            self.st(m[1])[EV_W if m[0] == "w" else EV_R] += m[2]

    def make_room(self, pressure):
        """Evicts once L1 is over its capacity: down to `low` under
        pressure (writes, unlocks, P records), only down to the capacity
        for a fill."""
        if self.used > self.cap:
            target = self.low if pressure else self.cap
            while self.used > target:
                v = self.victims()
                if not v:
                    break
                for k in v:
                    self.evict(k)
        over = self.used - self.cap
        if over > 0 and self.counting and over > self.over_peak:
            self.over_peak = over

    def lock(self, key, until):
        """Locks a resident chunk until `until` (INF: for good)."""
        if key not in self.locked:
            self.remove(key)
        self.locked[key] = until
        if until != INF:
            heapq.heappush(self.heap, (until, key))

    def drop(self, key):
        self.pending.pop(key, None)
        if key not in self.meta:
            return
        if self.locked.pop(key, None) is None:
            self.remove(key)
        self.unplace(key)

    def open(self, blob):
        self.on_blob(blob)

    def read(self, t, blob, segs, rule, pinned):
        """A read. `pinned`: the blob is pinned without upload_early, so
        tierfs holds it whole in L1."""
        self.on_blob(blob)
        self.rule = rule
        meta = self.meta
        pending = self.pending
        st = self.st(rule) if self.counting else None
        for seg in segs:
            key = seg.key
            if seg.new:
                self.on_access(key)
            m = meta.get(key)
            if m is None and pinned:
                pending.pop(key, None)
                self.place(key, "w", rule, seg.size)
                self.locked[key] = INF
                m = meta[key]
                self.make_room(True)
            if m is not None:
                self.resize(m, seg.size)
                served = m[0] == "a"
                handled = False
                if served and self.ahead_timeout and key not in self.locked:
                    handled = self.ahead_read(key, m, seg)
                if st is not None:
                    st[SEQ_HIT if seg.seq else HIT] += seg.n
                    if served:
                        st[AHEAD_HIT] += seg.n
                if key not in self.locked and not handled:
                    self.on_hit(key, seg, t)
            else:
                waiting = key in pending
                if st is not None:
                    if seg.seq:
                        st[SEQ_MISS] += seg.n
                        if seg.cold:
                            st[SEQ_COLD] += seg.n
                    else:
                        st[MISS] += seg.n
                        if seg.cold:
                            st[COLD] += seg.n
                    if waiting:
                        st[PEND] += seg.n
                if not waiting and not seg.seq and self.on_miss(key, seg, t):
                    self.admit(key, "r", rule, seg.size, None, t)
            if pinned:
                # tierfs holds the blob whole in L1 and reads nothing ahead.
                continue
            for k, size in seg.ahead:
                if k not in meta and k not in pending and self.admit_ahead(k, size):
                    self.admit(k, "a", rule, size, seg.run, t)

    def write(self, t, keys, rule, until):
        meta = self.meta
        locked = self.locked
        for key, new, size in keys:
            if new:
                self.on_access(key)
            self.pending.pop(key, None)
            m = meta.get(key)
            if m is None:
                self.place(key, "w", rule, size)
            else:
                if key not in locked:
                    self.remove(key)
                m[0] = "w"
                m[1] = rule
                self.ahead_info.pop(key, None)
                self.resize(m, size)
            locked[key] = until
            if until != INF:
                heapq.heappush(self.heap, (until, key))
        self.make_room(True)

    def repolicy(self, t, blob, until):
        """A P record: the blob is pinned for good now (`until` INF), or
        its chunks locked for good unlock at `until`. A blob pinned for
        good loses its pending fills: its reads bring its chunks in."""
        if until == INF:
            self.drop_pending(blob)
        s = self.blob_res.get(blob)
        if not s:
            return
        for i in list(s):
            key = (blob << 32) | i
            if until == INF:
                self.meta[key][0] = "w"
                self.ahead_info.pop(key, None)
                self.lock(key, INF)
            elif self.locked.get(key) == INF:
                self.locked[key] = until
                heapq.heappush(self.heap, (until, key))
        self.make_room(True)

    def drop_pending(self, blob, first=0):
        for k in [k for k in self.pending if k >> 32 == blob and k & 0xFFFFFFFF >= first]:
            del self.pending[k]

    def truncate(self, blob, length):
        first = -(-length // self.C)
        self.drop_pending(blob, first)
        s = self.blob_res.get(blob)
        if not s:
            return
        for i in [i for i in s if i >= first]:
            self.drop((blob << 32) | i)
        if first > 0 and (first - 1) in s:
            key = (blob << 32) | (first - 1)
            self.resize(self.meta[key], max(1, min(self.C, length - (first - 1) * self.C)))

    def delete(self, blob):
        self.drop_pending(blob)
        s = self.blob_res.get(blob)
        if not s:
            return
        for i in list(s):
            self.drop((blob << 32) | i)

    def result(self):
        total = [0] * len(COUNTERS)
        for s in self.stats.values():
            for i, v in enumerate(s):
                total[i] += v
        return total


class LruSim(Sim):
    """lru1 and lru2: one LRU over the evictable chunks."""

    def __init__(self, cap_bytes, hdr, args, second):
        super().__init__(cap_bytes, hdr, args)
        self.name = "lru2" if second else "lru1"
        self.second = second
        self.window = args.window
        self.ghost_max = args.ghost
        self.od = OrderedDict()
        self.ghost = OrderedDict()

    def add_evictable(self, key, origin, run=None):
        self.od[key] = None

    def remove(self, key):
        self.od.pop(key, None)

    def victims(self):
        if not self.od:
            return ()
        k, _ = self.od.popitem(last=False)
        return (k,)

    def demote(self, key):
        if key in self.od:
            self.od.move_to_end(key, last=False)

    def on_hit(self, key, seg, t):
        # Sequential reads leave the order alone.
        if not seg.seq:
            self.od.move_to_end(key)

    def on_miss(self, key, seg, t):
        if not self.second:
            return True
        if not seg.new:
            return False
        ghost = self.ghost
        limit = t - self.window
        while ghost:
            first = next(iter(ghost.values()))
            if first >= limit:
                break
            ghost.popitem(last=False)
        if key in ghost:
            del ghost[key]
            return True
        ghost[key] = t
        while len(ghost) > self.ghost_max:
            ghost.popitem(last=False)
        return False


class TinySim(Sim):
    """wtinylfu: window LRU, segmented main LRU, admission by frequency."""

    name = "wtinylfu"

    def __init__(self, cap_bytes, hdr, args):
        super().__init__(cap_bytes, hdr, args)
        chunks = max(1, cap_bytes // hdr.chunk)
        self.wcap = max(1, chunks // 100)
        main = max(1, chunks - self.wcap)
        self.pcap = max(1, int(main * 0.8))
        self.window = OrderedDict()
        self.prob = OrderedDict()
        self.prot = OrderedDict()
        self.freq = {}
        self.ops = 0
        self.sample = 10 * chunks

    def on_access(self, key):
        self.freq[key] = self.freq.get(key, 0) + 1
        self.ops += 1
        if self.ops >= self.sample:
            self.ops = 0
            self.freq = {k: v >> 1 for k, v in self.freq.items() if v > 1}

    def add_evictable(self, key, origin, run=None):
        self.window[key] = None
        # While L1 has room, the window spills into the main part.
        while len(self.window) > self.wcap and self.used <= self.cap:
            k, _ = self.window.popitem(last=False)
            self.prob[k] = None

    def remove(self, key):
        for seg in (self.window, self.prob, self.prot):
            if key in seg:
                del seg[key]
                return

    def victims(self):
        window, prob, prot = self.window, self.prob, self.prot
        if not prob and not prot:
            if not window:
                return ()
            k, _ = window.popitem(last=False)
            return (k,)
        if len(window) > self.wcap:
            cand = next(iter(window))
            del window[cand]
            main = prob if prob else prot
            victim = next(iter(main))
            if self.freq.get(cand, 0) > self.freq.get(victim, 0):
                del main[victim]
                prob[cand] = None
                return (victim,)
            return (cand,)
        main = prob if prob else prot
        k, _ = main.popitem(last=False)
        return (k,)

    def demote(self, key):
        # The victim end of the whole cache: the front of the probation
        # segment, which `victims` takes first once the window is in
        # bounds.
        for s in (self.window, self.prot):
            if key in s:
                del s[key]
                self.prob[key] = None
                break
        if key in self.prob:
            self.prob.move_to_end(key, last=False)

    def on_hit(self, key, seg, t):
        window, prob, prot = self.window, self.prob, self.prot
        if seg.seq:
            # Sequential reads leave the order alone.
            return
        if key in window:
            window.move_to_end(key)
        elif key in prob:
            del prob[key]
            prot[key] = None
            while len(prot) > self.pcap:
                k, _ = prot.popitem(last=False)
                prob[k] = None
        elif key in prot:
            prot.move_to_end(key)

    def on_miss(self, key, seg, t):
        return True


class CurrentSim(Sim):
    """An approximation of tierfs 0.4.0 (see the module docs)."""

    name = "current"
    ahead_timeout = False

    def __init__(self, cap_bytes, hdr, args):
        super().__init__(cap_bytes, hdr, args)
        rc = args.read_cache_max
        if isinstance(rc, float):
            rc = int(hdr.l1_total * rc)
        self.rc = max(0, rc)
        # As tierfs's cache_budgets.
        if args.prefetch:
            window = min((args.prefetch + 1) * self.C, rc // 4)
            self.ahead_max = max(min(rc // 16, AHEAD_CAP), window)
        else:
            self.ahead_max = 0
        self.rc -= self.ahead_max
        self.window_ms = args.window
        self.blob_lru = OrderedDict()
        self.blob_ev = {}
        self.cache = OrderedDict()
        self.cache_used = 0
        self.ahead = OrderedDict()
        self.ahead_used = 0
        self.ahead_run = {}
        self.prob = OrderedDict()
        # Chunks whose admitted fill was skipped, with the time of the
        # admission: their next read admits them again (ReadCache::readmit).
        self.readmit = {}

    def on_blob(self, blob):
        if blob in self.blob_lru:
            self.blob_lru.move_to_end(blob)

    def add_evictable(self, key, origin, run=None):
        size = self.meta[key][2]
        if origin == "w":
            b = key >> 32
            s = self.blob_ev.get(b)
            if s is None:
                s = self.blob_ev[b] = set()
                self.blob_lru[b] = None
            s.add(key)
        elif origin == "r":
            self.cache[key] = size
            self.cache_used += size
            while self.cache_used > self.rc and self.cache:
                k, sz = self.cache.popitem(last=False)
                self.cache_used -= sz
                self.evict(k)
        else:
            self.ahead[key] = size
            self.ahead_used += size
            self.ahead_run[key] = run
            while self.ahead_used > self.ahead_max and self.ahead:
                k, sz = self.ahead.popitem(last=False)
                self.ahead_used -= sz
                self.ahead_run.pop(k, None)
                self.evict(k)

    def remove(self, key):
        if key in self.cache:
            self.cache_used -= self.cache.pop(key)
            return
        if key in self.ahead:
            self.ahead_used -= self.ahead.pop(key)
            self.ahead_run.pop(key, None)
            return
        b = key >> 32
        s = self.blob_ev.get(b)
        if s is not None:
            s.discard(key)
            if not s:
                del self.blob_ev[b]
                self.blob_lru.pop(b, None)

    def victims(self):
        while self.blob_lru:
            b, _ = self.blob_lru.popitem(last=False)
            s = self.blob_ev.pop(b, None)
            if s:
                return tuple(s)
        if self.ahead:
            k, sz = self.ahead.popitem(last=False)
            self.ahead_used -= sz
            self.ahead_run.pop(k, None)
            return (k,)
        if self.cache:
            k, sz = self.cache.popitem(last=False)
            self.cache_used -= sz
            return (k,)
        return ()

    def second_access(self, key, t):
        """The probation map: True on a second access within the window."""
        prob = self.prob
        first = prob.get(key)
        if first is not None and t - first <= self.window_ms:
            del prob[key]
            return True
        prob[key] = t
        prob.move_to_end(key)
        if len(prob) > PROBATION_CAPACITY:
            prob.popitem(last=False)
        return False

    def on_hit(self, key, seg, t):
        if key in self.cache:
            if not seg.seq:
                self.cache.move_to_end(key)
        elif key in self.ahead:
            # As ReadCache::note of 0.4.0: its own run moves it to the
            # front (first to go) on every read; a second access of other
            # runs makes it a cached chunk; any other read of another run
            # moves it to the newest end of the read-ahead list.
            if self.ahead_run.get(key) == seg.run:
                self.ahead.move_to_end(key, last=False)
            elif not seg.seq and seg.new and self.second_access(key, t):
                self.ahead_used -= self.ahead.pop(key)
                self.ahead_run.pop(key, None)
                self.meta[key][0] = "r"
                self.add_evictable(key, "r")
            else:
                self.ahead.move_to_end(key)

    def on_miss(self, key, seg, t):
        if self.rc <= 0:
            return False
        first = self.readmit.pop(key, None)
        if first is not None and t - first <= self.window_ms:
            return True
        if not seg.new:
            return False
        return self.second_access(key, t)

    def admit_ahead(self, key, size):
        return self.ahead_max > 0

    def can_fill(self, key, origin, size, t):
        # A fill never evicts: without room above min_free it is skipped,
        # and an admitted chunk is admitted again by its next read.
        if self.used + size <= self.cap:
            return True
        if origin == "r":
            self.readmit[key] = t
            if len(self.readmit) > PROBATION_CAPACITY:
                del self.readmit[next(iter(self.readmit))]
        return False


def make_sim(name, cap, hdr, args):
    if name == "lru1":
        return LruSim(cap, hdr, args, False)
    if name == "lru2":
        return LruSim(cap, hdr, args, True)
    if name == "wtinylfu":
        return TinySim(cap, hdr, args)
    return CurrentSim(cap, hdr, args)


def resolve_defaults(args, hdr):
    """Options left unset take the values of the header, else tierfs's
    defaults."""
    if args.read_cache_max is None:
        args.read_cache_max = (
            hdr.read_cache_max if hdr.read_cache_max is not None else DEFAULT_READ_CACHE
        )
    if args.window is None:
        args.window = (
            hdr.read_cache_window if hdr.read_cache_window is not None else DEFAULT_WINDOW
        )
    if args.prefetch is None:
        args.prefetch = hdr.prefetch_chunks if hdr.prefetch_chunks is not None else DEFAULT_PREFETCH


def replay(paths, args):
    """Replays the trace files against every policy and capacity. Returns
    the results as a dict."""
    warnings = []
    blobs = {}
    extents, spans = first_pass(paths, blobs)
    paths = order_files(paths, spans, warnings)
    resolve_defaults(args, peek_header(paths[0]))
    reader = Reader(paths, blobs)
    sims = None
    flat = []
    shared = None
    rule_ids = {}
    rule_names = []
    warm_end = None
    hdr = reader.header

    def rid(name):
        i = rule_ids.get(name)
        if i is None:
            i = rule_ids[name] = len(rule_names)
            rule_names.append(name)
        return i

    for ev in reader.events():
        t = ev[0]
        if sims is None:
            caps = args.capacity or [hdr.l1_total - hdr.min_free]
            if not caps[0] or caps[0] <= 0:
                raise SystemExit("no capacity: the header has no L1 size, use --capacity")
            sims = [(c, [make_sim(p, c, hdr, args) for p in args.policy]) for c in caps]
            flat = [s for _, ss in sims for s in ss]
            shared = Shared(hdr, args, extents)
            warm_end = t + args.warmup
        counting = t >= warm_end
        for s in flat:
            s.advance(t, counting)
        k = ev[2]
        if k == "R":
            _, _, _, hk, blob, off, n, _layer, rule = ev
            if n <= 0:
                continue
            segs = shared.read(t, hk, blob, off, n)
            r = rid(rule)
            pinned = shared.lock_of(blob, rule) == INF
            for s in flat:
                s.read(t, blob, segs, r, pinned)
        elif k == "W":
            _, _, _, hk, blob, off, n, rule = ev
            keys = shared.write(t, hk, blob, off, n)
            if not keys:
                continue
            lock = shared.lock_of(blob, rule)
            until = INF if lock == INF else t + lock
            r = rid(rule)
            for s in flat:
                s.write(t, keys, r, until)
        elif k == "T":
            shared.truncate(ev[4], ev[5])
            for s in flat:
                s.truncate(ev[4], ev[5])
        elif k == "D":
            shared.delete(ev[3])
            for s in flat:
                s.delete(ev[3])
        elif k == "P":
            _, _, _, blob, pinned, early, _rule = ev
            shared.state[blob] = (pinned, early)
            if pinned and not early:
                until = INF
            else:
                until = t + (hdr.chunk_quiet if early else hdr.upload_delay)
            for s in flat:
                s.repolicy(t, blob, until)
        elif k == "O":
            for s in flat:
                s.open(ev[4])
        elif k == "C":
            shared.close(ev[3])

    if warm_end is not None and reader.last_t is not None and warm_end > reader.last_t:
        warnings.append(
            "the warmup (%.2f h) is longer than the trace (%.2f h): nothing was counted"
            % (args.warmup / 3600000, (reader.last_t - reader.first_t) / 3600000)
        )
    if hdr.whole_fetch:
        warnings.append(
            "tierfs ran with whole_fetch = true: its whole fetches on reads are not "
            "modelled, so current and the L2 traffic differ from the host"
        )
    if reader.clamped:
        warnings.append(
            "%d records were more than %d ms out of order and were replayed late"
            % (reader.clamped, REORDER)
        )
    for path, run, diff in reader.header_changes:
        warnings.append(
            "the header of run %d in %s differs from the first one, the replay keeps "
            "the first: %s" % (run, path, "; ".join(diff))
        )
    if any(p for p, _ in hdr.rules.values()) and reader.rule_names and reader.rule_names <= {"-"}:
        warnings.append(
            "the header has pinned rules, but no record has a rule name (tierfs ran "
            "without metrics_listen): every blob takes the default policy"
        )
    out = {
        "trace": {
            "files": list(paths),
            "records": reader.records,
            "malformed_lines": reader.malformed,
            "late_records": reader.clamped,
            "dropped_events": reader.dropped,
            "first_ms": reader.first_t,
            "last_ms": reader.last_t,
            "chunk": hdr.chunk,
            "l1_total": hdr.l1_total,
            "min_free": hdr.min_free,
            "target_free": hdr.target_free,
        },
        "options": {
            "warmup_ms": args.warmup,
            "window_ms": args.window,
            "ghost": args.ghost,
            "block_check": not args.no_block_check,
            "fill_delay_ms": args.fill_delay,
            "l2_bandwidth": args.l2_bandwidth,
            "prefetch": args.prefetch,
            "read_cache_max": args.read_cache_max,
        },
        "notes": ["current is an approximation of tierfs 0.4.0, see the script's docs"],
        "warnings": warnings,
        "capacities": [],
    }
    for cap, ss in sims or []:
        entry = {"capacity": cap, "policies": {}}
        for s in ss:
            total = s.result()
            p = dict(zip(COUNTERS, total))
            served = p["hit"] + p["miss"]
            p["hit_rate"] = p["hit"] / served if served else 0.0
            p["l2_bytes"] = p["miss"] + p["seq_miss"] + p["fill"] + p["ahead"]
            p["over_peak"] = s.over_peak
            p["over_seconds"] = s.over_ms / 1000
            p["by_rule"] = {rule_names[r]: dict(zip(COUNTERS, v)) for r, v in sorted(s.stats.items())}
            entry["policies"][s.name] = p
        out["capacities"].append(entry)
    return out


COLUMNS = (
    ("hit", "hit"),
    ("miss", "miss"),
    ("hit%", "hit_rate"),
    ("cold", "cold_miss"),
    ("seq hit", "seq_hit"),
    ("seq miss", "seq_miss"),
    ("seq cold", "seq_cold_miss"),
    ("fill", "fill"),
    ("ahead", "ahead"),
    ("ahead hit", "ahead_hit"),
    ("pending", "pending"),
    ("ev written", "evicted_written"),
    ("ev read", "evicted_read"),
    ("skipped", "skipped_fills"),
    ("L2 total", "l2_bytes"),
    ("over peak", "over_peak"),
    ("over s", "over_seconds"),
)
# The columns of the table by rule: the counters.
RULE_COLUMNS = tuple(c for c in COLUMNS if c[1] in COUNTERS)


def cell(key, v):
    if key == "hit_rate":
        return "%.1f" % (100 * v)
    if key == "skipped_fills":
        return str(v)
    if key == "over_seconds":
        return "%.0f" % v
    return human(v)


def table(rows, head):
    widths = [max(len(head[i]), *(len(r[i]) for r in rows)) for i in range(len(head))]
    lines = ["  ".join(h.rjust(w) if i else h.ljust(w) for i, (h, w) in enumerate(zip(head, widths)))]
    for r in rows:
        lines.append("  ".join(c.rjust(w) if i else c.ljust(w) for i, (c, w) in enumerate(zip(r, widths))))
    return "\n".join(lines)


def report(res, by_rule, out):
    tr = res["trace"]
    span = ((tr["last_ms"] or 0) - (tr["first_ms"] or 0)) / 3600000
    print(
        "trace: %d records over %.1f h, %d dropped events, %d malformed lines"
        % (tr["records"], span, tr["dropped_events"], tr["malformed_lines"]),
        file=out,
    )
    print(
        "bytes; hit%% = hit / (hit + miss) of reads outside sequential runs; warmup %.2f h"
        % (res["options"]["warmup_ms"] / 3600000),
        file=out,
    )
    print(
        "rank policies by L2 total (misses, fills and read-ahead read from L2) and hit% "
        "together: a policy can buy hits with fills",
        file=out,
    )
    print("note: " + "; ".join(res["notes"]), file=out)
    for entry in res["capacities"]:
        print("\ncapacity %s" % human(entry["capacity"]), file=out)
        head = ["policy"] + [c[0] for c in COLUMNS]
        rows = []
        for name, p in entry["policies"].items():
            rows.append([name] + [cell(k, p[k]) for _, k in COLUMNS])
        print(table(rows, head), file=out)
        if by_rule:
            head = ["policy", "rule"] + [c[0] for c in RULE_COLUMNS]
            rows = []
            for name, p in entry["policies"].items():
                for rule, r in p["by_rule"].items():
                    rows.append([name, rule] + [cell(k, r[k]) for _, k in RULE_COLUMNS])
            if rows:
                print("\ncapacity %s by rule" % human(entry["capacity"]), file=out)
                print(table(rows, head), file=out)


def parse_args(argv):
    ap = argparse.ArgumentParser(
        description="Replay a tierfs trace against cache policies.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument("traces", nargs="*", metavar="TRACE")
    ap.add_argument("--policy", type=policy_list, default=list(POLICIES), metavar="P,...")
    ap.add_argument("--capacity", type=size_list, default=None, metavar="SIZE,...")
    ap.add_argument("--warmup", type=parse_duration, default=parse_duration("6h"))
    ap.add_argument("--window", type=parse_duration, default=None)
    ap.add_argument("--ghost", type=int, default=PROBATION_CAPACITY)
    ap.add_argument("--no-block-check", action="store_true")
    ap.add_argument("--fill-delay", type=parse_duration, default=None)
    ap.add_argument("--l2-bandwidth", type=parse_size, default=parse_size("20M"))
    ap.add_argument("--read-cache-max", type=cache_size, default=None)
    ap.add_argument("--prefetch", type=int, default=None)
    ap.add_argument("--by-rule", action="store_true")
    ap.add_argument("--json", metavar="FILE")
    ap.add_argument("--selftest", action="store_true")
    args = ap.parse_args(argv)
    if args.prefetch is not None and args.prefetch < 0:
        ap.error("--prefetch must be 0 or more")
    if args.ghost < 1:
        ap.error("--ghost must be at least 1")
    if args.l2_bandwidth < 1:
        ap.error("--l2-bandwidth must be at least 1")
    if not args.selftest and not args.traces:
        ap.error("no trace file given")
    return args


# -- self-test ---------------------------------------------------------------

MiB = 1 << 20
CH = 4 * MiB


class TraceText:
    """Builds a small trace: 8 chunks of L1, no min_free."""

    def __init__(self, rules=(), target=0):
        self.lines = [
            "# tierfs-trace 1",
            "# start 0",
            "# run 1",
            "# chunk %d" % CH,
            "# slot 65536",
            "# l1 %d 0 %d" % (8 * CH, target),
            "# upload_delay 60000",
            "# chunk_quiet 45000",
            "# read_cache %d 3600000 0" % (8 * CH),
            "# default tiered",
        ]
        for name, policy, early in rules:
            self.lines.append("# rule %s %s %d" % (name, policy, early))
        self.h = 0
        self.t = 1000

    def tick(self, ms=2000):
        self.t += ms

    def read(self, blob, chunk, n=4096, rule="default", off=0):
        """A read by a new handle, a separate access, at `off` in the
        chunk."""
        self.h += 1
        b = "%032x" % blob
        self.lines.append("O\t%d\t%d\t%s\t-\t0" % (self.t, self.h, b))
        self.lines.append("R\t%d\t%d\t%s\t%d\t%d\t2\t%s" % (self.t, self.h, b, chunk * CH + off, n, rule))
        self.lines.append("C\t%d\t%d" % (self.t, self.h))
        self.tick()

    def write(self, blob, chunk, n=CH, rule="default"):
        self.h += 1
        b = "%032x" % blob
        self.lines.append("O\t%d\t%d\t%s\t-\t1" % (self.t, self.h, b))
        self.lines.append("W\t%d\t%d\t%s\t%d\t%d\t%s" % (self.t, self.h, b, chunk * CH, n, rule))
        self.lines.append("C\t%d\t%d" % (self.t, self.h))
        self.tick()

    def delete(self, blob):
        self.lines.append("D\t%d\t%032x" % (self.t, blob))
        self.tick()

    def policy(self, blob, pinned, early, rule="default"):
        self.lines.append(
            "P\t%d\t%032x\t%s\t%d\t%s"
            % (self.t, blob, "pinned" if pinned else "tiered", early, rule)
        )
        self.tick()

    def mark(self):
        """Starts the counted part: returns the warmup that ends here
        (the first record is at 1000)."""
        self.tick(10000)
        return self.t - 1000

    def run(self, policies, **kw):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "trace.tsv")
            with open(path, "w") as f:
                f.write("\n".join(self.lines) + "\n")
            argv = ["--policy", ",".join(policies)]
            for k, v in kw.items():
                if v is True:
                    argv.append("--" + k.replace("_", "-"))
                else:
                    argv += ["--" + k.replace("_", "-"), str(v)]
            argv.append(path)
            args = parse_args(argv)
            res = replay([path], args)
        return res["capacities"][0]["policies"]


def selftest():
    failures = []

    def check(what, cond):
        print("%s: %s" % ("ok" if cond else "FAILED", what))
        if not cond:
            failures.append(what)

    # Options come before the paths; lists take commas.
    args = parse_args(["--capacity", "40G,90G", "--policy", "lru2,wtinylfu", "a.tsv", "b.tsv"])
    check(
        "options before the paths",
        args.capacity == [40 << 30, 90 << 30]
        and args.policy == ["lru2", "wtinylfu"]
        and args.traces == ["a.tsv", "b.tsv"],
    )

    # A hot set of 4 chunks, read often; then a scan of 20 chunks read once
    # each, not sequentially; then the hot set again. The warmup ends
    # after the scan, so only the last reads of the hot set count.
    tr = TraceText()
    for _ in range(3):
        for c in range(4):
            tr.read(1, c)
    for c in range(20):
        tr.read(2, c)
    warm = tr.mark()
    for c in range(4):
        tr.read(1, c)
    res = tr.run(POLICIES, warmup="%dms" % warm)
    for p in ("lru2", "wtinylfu"):
        check("a scan keeps the hot set under %s" % p, res[p]["miss"] == 0 and res[p]["hit"] == 4 * 4096)
    check("a scan evicts the hot set under lru1", res["lru1"]["miss"] == 4 * 4096)

    # A chunk read twice: the second read hits under lru1 and under
    # wtinylfu, whose window admits on the first read, not under lru2.
    tr = TraceText()
    tr.read(3, 0)
    tr.read(3, 0)
    res = tr.run(POLICIES, warmup="0ms")
    check("the second read hits under lru1", res["lru1"]["hit"] == 4096 and res["lru1"]["miss"] == 4096)
    check(
        "the second read hits under wtinylfu",
        res["wtinylfu"]["hit"] == 4096 and res["wtinylfu"]["miss"] == 4096,
    )
    check("the second read misses under lru2", res["lru2"]["hit"] == 0 and res["lru2"]["miss"] == 2 * 4096)
    check("both reads are misses under current", res["current"]["hit"] == 0)
    check("the first read is a cold miss everywhere", all(r["cold_miss"] == 4096 for r in res.values()))

    # One slow reader that goes through a chunk in contiguous reads, 2 s
    # apart: one run, so one access, and lru2 admits nothing.
    tr = TraceText()
    tr.lines.append("O\t%d\t99\t%032x\t-\t0" % (tr.t, 9))
    for i in range(8):
        tr.lines.append("R\t%d\t99\t%032x\t%d\t%d\t2\tdefault" % (tr.t, 9, i * 65536, 65536))
        tr.tick()
    tr.lines.append("C\t%d\t99" % tr.t)
    res = tr.run(("lru2", "current"), warmup="0ms")
    for p in ("lru2", "current"):
        check("a slow contiguous reader admits nothing under %s" % p, res[p]["fill"] == 0)

    # Readers that take disjoint 16 KiB blocks of a chunk, each once, 2 s
    # apart, make no second access; a read of a block read before does.
    tr = TraceText()
    for i in range(4):
        tr.read(13, 0, n=16384, off=i * MiB)
    res = tr.run(("lru2", "current"), warmup="0ms")
    for p in ("lru2", "current"):
        check("disjoint blocks admit nothing under %s" % p, res[p]["fill"] == 0)
    res = tr.run(("lru2",), warmup="0ms", no_block_check=True)
    check("without the block check they admit", res["lru2"]["fill"] > 0)
    tr.read(13, 0, n=16384, off=MiB)
    tr.read(13, 0, n=16384, off=2 * MiB)
    res = tr.run(("lru2", "current"), warmup="0ms")
    for p in ("lru2", "current"):
        check("a block read again admits under %s" % p, res[p]["fill"] > 0 and res[p]["hit"] == 16384)

    # A fill takes time: reads of the chunk before it is done are misses.
    tr = TraceText()
    tr.lines.append("O\t%d\t98\t%032x\t-\t0" % (tr.t, 14))
    for i in range(256):
        tr.lines.append("R\t%d\t98\t%032x\t%d\t16384\t2\tdefault" % (tr.t, 14, i * 16384))
        tr.tick(2)
    tr.lines.append("C\t%d\t98" % tr.t)
    res = tr.run(("lru1",), warmup="0ms")
    r = res["lru1"]
    # 4 MiB at 20 MiB/s: 200 ms, 100 reads 2 ms apart.
    check("reads during a fill are pending misses", r["pending"] == 99 * 16384 and r["miss"] == 100 * 16384)
    res = tr.run(("lru1",), warmup="0ms", fill_delay="0ms")
    check("without a fill delay only the first read misses", res["lru1"]["miss"] == 16384)

    # Writes over the capacity evict down to target_free, fills only what
    # they need.
    # One blob per chunk, so current's whole blobs are chunks too.
    tr = TraceText(target=2 * CH)
    for c in range(9):
        if c == 8:
            tr.tick(120000)
        tr.write(20 + c, 0)
    res = tr.run(POLICIES, warmup="0ms")
    for p, r in res.items():
        check("writes evict down to target_free under %s" % p, r["evicted_written"] == 3 * CH)
    tr.tick(120000)
    for c in range(3):
        tr.read(16, c)
    res = tr.run(("lru1",), warmup="0ms")
    check("a fill evicts only what it needs", res["lru1"]["evicted_written"] == 4 * CH)

    # Read-ahead that nobody reads moves to the victim end after 30 s. Two
    # chunks of blob 18 are admitted (read twice), then a sequential run
    # gets 3 chunks read ahead that it never reads, then 4 more chunks
    # are admitted: one chunk must go, a read-ahead one, not one of 18.
    tr = TraceText()
    # Single reads past the chunks used, so these are whole chunks.
    tr.read(17, 9)
    tr.read(18, 5)
    tr.read(19, 7)
    for _ in range(2):
        tr.read(18, 0)
        tr.read(18, 1)
    tr.lines.append("O\t%d\t97\t%032x\t-\t0" % (tr.t, 17))
    off = 0
    while off < 16 * MiB + 65536:
        tr.lines.append("R\t%d\t97\t%032x\t%d\t65536\t2\tdefault" % (tr.t, 17, off))
        off += 65536
        tr.tick(5)
    tr.lines.append("C\t%d\t97" % tr.t)
    tr.tick(40000)
    for _ in range(2):
        for c in range(4):
            tr.read(19, c)
    warm = tr.mark()
    tr.read(18, 0)
    tr.read(18, 1)
    res = tr.run(("lru2",), warmup="%dms" % warm, prefetch=2)
    check("unread read-ahead leaves before older chunks", res["lru2"]["hit"] == 2 * 4096)

    # A chunk read ahead and read by its own run, then hit by a random
    # reader: the chunk is the most recent one, not one that the 30 s rule
    # demotes.
    def own_run_then_random():
        tr = TraceText()
        tr.lines.append("O\t%d\t97\t%032x\t-\t0" % (tr.t, 21))
        off = 0
        while off < 28 * MiB:
            tr.lines.append("R\t%d\t97\t%032x\t%d\t65536\t2\tdefault" % (tr.t, 21, off))
            off += 65536
            tr.tick(5)
        tr.lines.append("C\t%d\t97" % tr.t)
        tr.read(21, 6)
        return tr

    # The first random reads are read-ahead hits; the second access (a
    # second later, another run, the same block) makes the chunk a normal
    # entry, and the third read is a plain hit.
    tr = own_run_then_random()
    tr.read(21, 6)
    tr.read(21, 6)
    res = tr.run(("lru2",), warmup="0ms", prefetch=2)
    r = res["lru2"]
    check("a second access of other runs ends read-ahead hits", r["ahead_hit"] == r["seq_hit"] + 2 * 4096)
    # A second stream reads the chunks ahead of the first and leaves them
    # read-ahead chunks: its reads are no accesses.
    tr = own_run_then_random()
    tr.lines.append("O\t%d\t93\t%032x\t-\t0" % (tr.t, 21))
    off = 0
    while off < 28 * MiB:
        tr.lines.append("R\t%d\t93\t%032x\t%d\t65536\t2\tdefault" % (tr.t, 21, off))
        off += 65536
        tr.tick(5)
    before = tr.run(("lru2",), warmup="0ms", prefetch=2)["lru2"]["ahead_hit"]
    tr.read(21, 5)
    after = tr.run(("lru2",), warmup="0ms", prefetch=2)["lru2"]["ahead_hit"]
    check("a second stream does not end read-ahead hits", after - before == 4096)
    tr = own_run_then_random()
    tr.tick(40000)
    for c in range(4):
        tr.read(30, c)
    warm = tr.mark()
    tr.read(21, 6)
    tr.read(21, 0)
    res = tr.run(("lru1",), warmup="%dms" % warm, prefetch=2)
    check("a chunk hit after its own run read it stays", res["lru1"]["hit"] == 4096 and res["lru1"]["miss"] == 4096)

    # Two streams of one file 10 s apart: the second stream reads the
    # chunks read ahead for the first, which then keep their place after
    # 30 s. One chunk must go later: the oldest one (23/0), not one of
    # them.
    tr = TraceText()
    for _ in range(2):
        tr.read(23, 0)
    tr.read(23, 3)
    for h, end in ((95, 16 * MiB + 65536), (96, 32 * MiB)):
        tr.lines.append("O\t%d\t%d\t%032x\t-\t0" % (tr.t, h, 22))
        off = 0
        while off < end:
            tr.lines.append("R\t%d\t%d\t%032x\t%d\t65536\t2\tdefault" % (tr.t, h, 22, off))
            off += 65536
            tr.tick(5)
        tr.lines.append("C\t%d\t%d" % (tr.t, h))
        tr.tick(10000)
    # L1 is full now: 23/0, the read-ahead 22/5..7, and 22/0..3, which
    # the second stream's first 16 MiB admitted (a second access).
    tr.tick(40000)
    tr.read(24, 0)
    tr.read(24, 0)
    tr.read(24, 7)
    warm = tr.mark()
    for c in (5, 6, 7):
        tr.read(22, c)
    res = tr.run(("lru2",), warmup="%dms" % warm, prefetch=2)
    check("another stream protects read-ahead from the 30 s rule", res["lru2"]["hit"] == 3 * 4096)

    # No read-ahead for a blob pinned without upload_early: tierfs holds
    # it whole in L1.
    tr = TraceText(rules=[("pin", "pinned", 0)])
    tr.lines.append("O\t%d\t94\t%032x\t-\t0" % (tr.t, 25))
    off = 0
    while off < 24 * MiB:
        tr.lines.append("R\t%d\t94\t%032x\t%d\t65536\t2\tpin" % (tr.t, 25, off))
        off += 65536
        tr.tick(5)
    res = tr.run(("lru2", "current"), warmup="0ms", prefetch=2)
    for p, r in res.items():
        check("no read-ahead for a pinned blob under %s" % p, r["ahead"] == 0 and r["miss"] == 0)

    # A header with whole_fetch = 1 warns.
    tr = TraceText()
    tr.lines.insert(9, "# whole_fetch 1")
    tr.read(26, 0)
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "trace.tsv")
        with open(path, "w") as f:
            f.write("\n".join(tr.lines) + "\n")
        res = replay([path], parse_args(["--warmup", "0ms", path]))
    check("whole_fetch = 1 warns", any("whole_fetch" in w for w in res["warnings"]))

    # A stale 30 s entry: a read-ahead chunk evicted and read ahead again
    # keeps its new copy's 30 s. Later a chunk must go: an old one of blob
    # 31, not one read ahead again.
    def stream(tr, h, blob, end):
        tr.lines.append("O\t%d\t%d\t%032x\t-\t0" % (tr.t, h, blob))
        off = 0
        while off < end:
            tr.lines.append("R\t%d\t%d\t%032x\t%d\t65536\t2\tdefault" % (tr.t, h, blob, off))
            off += 65536
            tr.tick(5)
        tr.lines.append("C\t%d\t%d" % (tr.t, h))

    tr = TraceText()
    stream(tr, 91, 31, 16 * MiB + 65536)
    for c in range(8):
        tr.write(32, c)
    tr.delete(32)
    tr.tick(8000)
    stream(tr, 92, 31, 16 * MiB + 65536)
    # L1 holds 31/0..3 (admitted at once) and 31/5..7 (read ahead): 7
    # chunks. 30 s after the first stream two writes need two chunks.
    tr.tick(14000)
    tr.write(33, 0)
    tr.write(33, 1)
    warm = tr.mark()
    for c in (5, 6, 7):
        tr.read(31, c)
    res = tr.run(("lru1", "wtinylfu"), warmup="%dms" % warm, prefetch=2, fill_delay="0ms")
    for p, r in res.items():
        check("a stale 30 s entry leaves a new copy alone under %s" % p, r["hit"] == 3 * 4096)

    # A write over a read-ahead chunk makes it written data: with an
    # upload_delay under 30 s it is evictable before the 30 s of its
    # read-ahead end, and the 30 s rule must leave it alone. Later three
    # chunks must go: the unread read-ahead 40/6 and 40/7, then the
    # oldest (39/0), not the written 40/5.
    tr = TraceText()
    tr.lines[6] = "# upload_delay 5000"
    tr.read(40, 9)
    tr.read(39, 0)
    tr.read(39, 0)
    stream(tr, 89, 40, 16 * MiB + 65536)
    tr.write(40, 5)
    tr.tick(40000)
    for c in range(7):
        tr.write(41, c)
    res = tr.run(("lru1", "lru2", "wtinylfu"), warmup="0ms", prefetch=2, fill_delay="0ms")
    for p, r in res.items():
        check("the 30 s rule leaves a written chunk alone under %s" % p, r["evicted_written"] == 0)

    # current: a read of another run that is no second access moves a
    # read-ahead chunk to the newest end of the read-ahead list (0.4.0),
    # so the read-ahead of the next stream pushes out others first.
    tr = TraceText()
    tr.lines[8] = "# read_cache %d 3600000 2" % (16 * CH)
    stream(tr, 81, 34, 16 * MiB + 65536)
    tr.tick(3000)
    tr.read(34, 5)
    stream(tr, 82, 35, 16 * MiB)
    tr.read(35, 30)
    tr.read(34, 30)
    warm = tr.mark()
    tr.read(34, 5)
    res = tr.run(("current",), warmup="%dms" % warm, prefetch=2, fill_delay="0ms", read_cache_max=16 * CH)
    check("current moves a read-ahead chunk that another run hits", res["current"]["hit"] == 4096)

    # wtinylfu: a demoted chunk is the next victim, also from the
    # protected segment.
    hdr = Header()
    hdr.chunk = CH
    sim = TinySim(8 * CH, hdr, parse_args(["--selftest"]))
    for k in range(1, 6):
        sim.insert(k, "r", 0, CH)
    sim.prob.pop(3)
    sim.prot[3] = None
    sim.demote(3)
    check("a demoted chunk is the next victim under wtinylfu", sim.victims() == (3,))

    # A pinned write never leaves: 9 chunks pinned in 8 chunks of L1.
    tr = TraceText(rules=[("pin me", "pinned", 0)])
    for c in range(9):
        tr.write(4, c, rule="pin me")
    for c in range(10):
        tr.read(5, c)
        tr.read(5, c)
    tr.tick(120000)
    for c in range(9):
        tr.read(4, c, rule="pin me")
    res = tr.run(POLICIES, warmup="0ms")
    for p in POLICIES:
        r = res[p]
        check(
            "pinned chunks stay in L1 under %s" % p,
            r["by_rule"]["pin me"]["hit"] == 9 * 4096 and r["evicted_written"] == 0,
        )
        check("L1 went over under %s" % p, r["over_peak"] == CH and r["over_seconds"] > 0)

    # A move out of the pinned path (a P record) unlocks the pinned
    # chunks: upload_delay later they can leave for reads of other data.
    tr = TraceText(rules=[("incomplete", "pinned", 0)])
    for c in range(8):
        tr.write(10, c, rule="incomplete")
    tr.policy(10, False, 0)
    tr.tick(120000)
    for _ in range(2):
        for c in range(8):
            tr.read(11, c)
    res = tr.run(("lru1", "lru2", "wtinylfu"), warmup="0ms")
    for p, r in res.items():
        check("pinned data unlocks after a P record under %s" % p, r["evicted_written"] > 0)
    # Without the P record it stays.
    tr.lines = [l for l in tr.lines if not l.startswith("P\t")]
    res = tr.run(("lru1",), warmup="0ms")
    check("pinned data stays without a P record", res["lru1"]["evicted_written"] == 0)
    # A blob pinned by a P record is held in L1 when it is read.
    tr = TraceText()
    tr.policy(12, True, 0)
    tr.read(12, 0)
    tr.read(12, 0)
    res = tr.run(("lru2",), warmup="0ms")
    check("reads of a pinned blob are hits", res["lru2"]["hit"] == 2 * 4096 and res["lru2"]["miss"] == 0)

    # A delete frees space: 8 written chunks fill L1, the blob is deleted,
    # then 8 chunks are read in and stay.
    tr = TraceText()
    for c in range(8):
        tr.write(6, c)
    tr.tick(120000)
    tr.delete(6)
    for _ in range(2):
        for c in range(8):
            tr.read(7, c)
    for c in range(8):
        tr.read(7, c)
    res = tr.run(("lru1", "lru2", "wtinylfu"), warmup="0ms")
    for p, r in res.items():
        check(
            "a delete frees space under %s" % p,
            r["evicted_written"] == 0 and r["evicted_read"] == 0 and r["hit"] >= 8 * 4096,
        )

    # Small blobs take their size, not a chunk each: 16 blobs of 1 MiB fit
    # into 8 chunks of L1.
    tr = TraceText()
    for b in range(16):
        tr.write(100 + b, 0, n=MiB)
    tr.tick(120000)
    for b in range(16):
        tr.read(100 + b, 0)
    res = tr.run(("lru1",), warmup="0ms")
    check("small blobs take their size", res["lru1"]["evicted_written"] == 0 and res["lru1"]["hit"] == 16 * 4096)

    # A sequential run: 32 MiB in 64 KiB reads of one handle. With
    # read-ahead, the run hits the chunks read ahead of it.
    tr = TraceText()
    tr.lines.append("O\t%d\t99\t%032x\t-\t0" % (tr.t, 8))
    off = 0
    while off < 32 * MiB:
        tr.lines.append("R\t%d\t99\t%032x\t%d\t%d\t2\tdefault" % (tr.t, 8, off, 65536))
        off += 65536
        tr.tick(5)
    tr.lines.append("C\t%d\t99" % tr.t)
    res = tr.run(("lru2",), warmup="0ms", prefetch=2)
    r = res["lru2"]
    check("a sequential run admits nothing by itself", r["fill"] == 0)
    # The read that reaches 16 MiB is the first sequential one.
    check("its first 16 MiB are no sequential reads", r["miss"] == 16 * MiB - 65536)
    check("cold misses split like misses", r["cold_miss"] == 4 * 65536 and r["seq_cold_miss"] > 0)
    check("read-ahead serves the run", r["ahead_hit"] > 0 and r["ahead"] > 0 and r["seq_hit"] == r["ahead_hit"])

    if failures:
        print("%d checks failed" % len(failures))
        return 1
    print("all checks passed")
    return 0


def main(argv):
    args = parse_args(argv)
    if args.selftest:
        return selftest()
    for p in args.traces:
        if not os.path.exists(p):
            raise SystemExit("no such file: %s" % p)
    res = replay(args.traces, args)
    for w in res["warnings"]:
        warn(w)
    report(res, args.by_rule, sys.stdout)
    if args.json:
        if args.json == "-":
            json.dump(res, sys.stdout, indent=1)
            print()
        else:
            with open(args.json, "w") as f:
                json.dump(res, f, indent=1)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
