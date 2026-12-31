# 0078. The replica store becomes an append-only segment log — the disk is the limit, not the B-tree

- **Status:** Accepted
- **Date:** 2026-09-28
- **Deciders:** project maintainers
- **Delivery:** [docs/delivery/0078-replica-segment-log.md](../delivery/0078-replica-segment-log.md) — plan, progress, and changelog
- **Related:** [ADR 0018](0018-on-disk-persistence.md) (redb; the deferred segmented WAL),
  [ADR 0027](0027-replica-group-commit.md) / [0071](0071-owner-side-group-commit.md) (group commit),
  [ADR 0075](0075-pipelined-durable-appends.md) (pipelined appends),
  [ADR 0076](0076-self-measuring-sharded-store.md) (the barrier probe; K files rejected),
  issue [#568](https://github.com/mbilling/fss-mqtt-broker/issues/568)

## Context

Durable QoS 1/2 throughput should be bounded by the disk each node drew. It is
not. The first durable QoS 1 lane E calibration (2026-09-28, 3 × CCX23, v1.0.18,
persistent consumers, #568) and a profile of the writer's commit path found the
limit inside the commit, upstream of the device.

**What the calibration measured.** Knee between 2,000 and 6,000 msg/s per node:
GREEN at 6,000 msg/s for the cluster, not carried at 18,000 (11% of publishes
late). At the heaviest rung (36,000 offered, 30,159 delivered), per broker, over
the steady window:

| broker | barrier floor (fsync/s) | writer ops/s | ops per commit | commit time | time per op | one flush's share of a commit |
|---|---|---|---|---|---|---|
| broker2 | 1,492 | 30,498 | 573 | 18.50 ms | 0.032 ms | 4% |
| broker1 | 2,349 | 33,011 | 568 | 18.28 ms | 0.032 ms | 2% |
| broker0 | 2,783 | 30,531 | 333 | 10.74 ms | 0.032 ms | 3% |

- **Flush share** is `(1000 / F) / C`, where `F` is the broker's single-writer
  barrier floor (flushes per second, its own boot probe) and `C` the mean commit
  time in ms. At `F = 1,492` and `C = 18.50`: `(1000 / 1,492) / 18.50 = 0.67 /
  18.50 = 3.6%`. A disk-bound commit would be mostly flush; these are ~97% other
  work.
- **Time per op is identical on disks 1.9× apart** (`2,783 / 1,492`): the cost
  is not the disk's.
- The hub thread was at most 24% busy; every core kept 28–39% idle; iowait ~2%.
- `replicas.redb` on one broker reached 4.2 GB in a 27-minute run of 200-byte
  payloads, nearly all acknowledged and truncated.

**Where the commit time goes** (local profile of the real `apply_batch_sharded`
path, 2,304 keys, 260 B records, a 400k-entry backlog; tmpfs, so CPU and
syscalls only, fsync ~0):

| share of samples | where |
|---|---|
| ~60% | redb copy-on-write: each op dirties its own 4 KiB B-tree leaf, then copied, checksummed, tracked and freed at commit |
| ~14% | `pwrite` of those pages |
| ~20% | our bookkeeping — fence rows rewritten every commit, whole-backlog `retain` per truncate |
| ~0.1% | encoding |

The bookkeeping share was removed in PR #657 (−15% to −18% time per op, the same
reproducer). What remains is the engine's shape, not its tuning.

**Write and space amplification** (same reproducer, `/proc/self/io` `wchar`
per writer op): 6.8–15.6 KB written per op against ~320 B of logical data per
message — 21× to 49×; a live entry occupies 675–1,078 B of file.

**Why the engine does not fit the workload.** Per replica, one durable message is
two writer ops: an Append when it is published and a Truncate when it is
acknowledged. The store is a set of FIFO queues: append at the tail, drop from the
head, and never read on the hot path. `ReplicaState` already holds every live
entry, fence, truncation low-water and caught-up set **in memory**
(`ReplicaLogs`, `cluster_log.rs:142`); `load_all` reads the whole file once at
open, and every read after that is served from memory. The file is only a durable
record of changes. A copy-on-write B-tree turns that append-and-drop-prefix stream
into random page rewrites, 4 KiB at a time, and pays per-op CPU to maintain an
index nothing queries.

ADR 0018 chose redb and deferred exactly this option. A dedicated segmented WAL
"for the high-volume session message log is a possible later optimization", and
its Alternatives keep it "as a targeted later optimization for the one
high-volume store". ADR 0076 rejected
K parallel redb files because group commit makes throughput `D × F` (batch depth
× flush rate) and K files divide `D`; that holds while the flush dominates the
commit. On this hardware it does not — the commit is 97% per-op work — which is
why neither more files nor a deeper batch moves the knee.

## Decision

Replace **`replicas.redb`** — the replica state (`ReplicaState`) — with an
append-only **segment log**, per shard. `lease.redb` (the Raft log of the lease
group), `retained.redb` and the single-node `sessions.redb` are unchanged: they
are low-volume or out of scope for the clustered durable path.

### 1. Format

- A shard's log is a directory of **segments**, `seg-<first-lsn>.log`, each
  **written full of zeros** and flushed before its first record, so a flush
  never has to update file metadata.

  *Amended 2026-09-29 (#693).* As first written this said "preallocated
  (`fallocate`)", and T1 shipped `set_len` — a sparse file. Neither meets the
  goal. On ext4 a record written into a hole needs a block allocation, and one
  written into an `fallocate`d range needs its unwritten extent converted; both
  are metadata, so each `fdatasync` also commits the journal. Measured on a
  RAM-backed ext4 (`fdatasync` per batch of 250-byte records): sparse,
  `fallocate` and a growing file all took 3 device writes per batch, a
  pre-zeroed segment 2. Through `SegmentLog` itself, main against the branch,
  512 MiB per run, three rounds each:

  | records per batch | batches/s, sparse | batches/s, zeroed | p99, sparse | p99, zeroed |
  |---|---|---|---|---|
  | 16 | 5,232–10,988 | 23,211–24,178 | 0.83–2.38 ms | 0.30–0.31 ms |
  | 512 | 1,829–1,877 | 2,575–2,642 | 0.71–0.91 ms | 0.60–0.68 ms |

  At one record per batch the two are level within noise, since a 267-byte
  record seldom starts a new block. The cost is writing each segment twice,
  once as zeros; the tables above include it. To keep that off the ack path,
  the next segment is zeroed on a background thread once the active one is half
  full. The zeros go down in 1 MiB flushed pieces, so a commit never queues
  behind a whole segment; one-shot zeroing had put 5–28 ms spikes into p99.9.
  A roll is then a rename. Segments start at 1 MiB and double on each roll up
  to the configured size (64 MiB): a small log costs a small file, and a node
  under a tight per-file limit (the `RLIMIT_FSIZE` crash test, 8 MiB) comes up.
  Since 1.4.0 that size is the room behind a segment's head: the file is as
  much longer as the head records it begins with, so that a store whose head
  is as long as a segment still has a segment's room for writes
  ([ADR 0094](0094-agreed-replica-sets.md), delivery record, 2026-12-30).
  Recycling dead segments would skip the zero writes, but their stale tails are
  non-zero, and the no-ghosts rule (§3) would have to zero them at every open.
  Kernels from 6.17 offer `FALLOC_FL_WRITE_ZEROES`, written extents without
  the writes, where the device can offload them; the loop device measured here
  cannot, so it is untested and not used.
- A segment is a sequence of **records**:
  `[len: u32][crc32c: u32][kind: u8][lsn: u64][payload]`. Kinds mirror the ops
  that exist today, plus the metadata the tables hold:
  `Append{key, offset, epoch, seq, record}`, `Truncate{key, up_to, low_water}`,
  `Remove{key}`, `Fence{group, epoch}`, `CaughtUp{group, members}`, and
  `Checkpoint` (below). `Truncate` carries both bounds because they differ: a
  late, lower ack deletes through its own `up_to` while the low-water stays at
  the committed maximum, so a stale leftover between them must survive a
  replay exactly as it survives in the table.
- The record **is** the durable message plus its framing (17 bytes), key and
  three 8-byte fields — about 50–80 bytes for the `q/{client}` keys in use — not
  a 4 KiB page. For a 200-byte payload that is ~1.3× written per logical byte,
  against 21–49× measured on redb (expected, not yet measured).

### 2. Commit — the flush is the only cost

- The single writer per shard (unchanged, `spawn_replica_writer`) serializes a
  batch's records into one buffer, appends it with one `write` at the segment's
  tail, and calls `fdatasync` once. Then it acks — **persist-before-ack is
  unchanged**, at batch granularity exactly as today.
- Ordering is the log's order, which is the writer's FIFO — the property the code
  already relies on ("one file, one writer, one FIFO", `durable_plane.rs:427`).
- All decisions stay where they are, in memory and under the lock: the fence
  check, the ADR 0042 T7 stale-attempt guard, the monotonic truncation low-water.
  The log records outcomes; it decides nothing.
- A `Fence` record is written only when a fence moves (as #657 does for the
  table), before the ops at that epoch in the same batch.

### 3. Recovery

- At open, replay every segment in LSN order into the in-memory state — what
  `load_all` does from the tables today. A record whose CRC fails, or a short
  record at the tail of the last segment, is a **torn tail**: the segment is
  zeroed from there (by writing zeros, keeping the blocks allocated), since
  nothing past it was ever acked (acks follow the flush).
- A torn or corrupt record **before** the tail is not recoverable locally and
  fails the open with the store's offset, exactly as a corrupt redb file does
  today. The key is then recovered the way a lost replica is today: the new
  owner's quorum merge of replica logs (`merge_replica_logs_tagged`).

**A step that fails while the broker runs** (added 2026-12-30, for 1.4.0). The rules
above are about a crash. A full disk, a descriptor that is not to be had or a device
error stop one step and leave the process running, and 1.3.0 went on over what the
step had left: a segment's file under its name without its zeros or its head, the
bytes of a refused batch behind the valid end, a file that was not removed and was
forgotten. Each could make a later open refuse the directory, or lose the metadata a
head restates. Since 1.4.0:

- A roll builds its segment under the spare's name, head included, and names it when
  it is whole and flushed. Nothing in memory changes before the name. So a roll that
  fails leaves the log as it was, and a segment that has its name has its whole
  head, also after a power cut.
- A batch that fails is zeroed out of its segment before the next write and before
  the segment stops being the last, and a write that made the file longer gives the
  length back. While that cannot be done the log refuses writes; when it can, it goes
  on. The zeros are written again at every try: a flush that failed proves nothing.
- A flush of the directory that fails, after a name was made or removed, closes the
  log to writes until it is opened again. Whether the name outlives a power cut is
  then not known, and a later flush that succeeds does not say. The directory is held
  open for the log's life, so that this flush cannot fail for want of a descriptor.
- A dropped prefix is forgotten file by file, each once it is gone.
- Where the disk has no room for a whole segment, a roll makes one of the first
  size. The log then takes the removals that give room back. It asks for no
  larger segment until it has dropped one: the attempt that fails fills the disk
  for a moment, for every store on it, and is not made at every roll. That holds
  also where the disk filled under the segment being prepared in the background.
  After a drop the size grows as a new log's does, doubling from the small
  segment at each roll, and not to a whole segment at once.
- An open flushes the active segment and the directory before it returns.

Every state these rules leave is one a 1.3.0 binary opens: no new file name, no new
record. A test fails each step of the writer's file work once, in a script of
batches, rolls and drops, and opens the directory by both releases' rules.

Not covered, and written down so that it has an owner:

- A directory that an older build already left in one of those states is not
  repaired. It is refused as before.
- An open reads through the page cache. After a flush that failed, a restart on the
  same boot can read back bytes that are not on the disk, and its own flush then has
  nothing to write. Reading the file past the cache at an open would close this.
- A store that is closed, or whose clearing keeps failing, logs a warning for every
  batch it refuses, and no metric counts them.
- With more than one shard, a shard that refuses writes holds back a change of the
  replication factor, which raises its fences in every shard or in none.
- A catch-up stamp whose write fails is not tried again until the sweep has another
  reason to run. Older than this change.
- A new store's shard directories are made one after another with the first already
  stamped; a crash between them needs the directory removed by hand. Older than this
  change, and nothing is lost by it.

### 4. Space reclamation

- Each segment keeps an in-memory count of its **live** Appends (not yet
  truncated or removed). The oldest segments are deleted while their count is
  zero — only ever a **prefix** of the log, never the active segment, so a
  `Truncate` or `Remove` record can never be deleted while an entry it
  suppresses survives in an older segment. This is the common case for a queue
  whose consumers keep up: whole segments die as acks pass them.
- Metadata is **restated at the head of every new segment**: the format stamp,
  the shard's fences and caught-up sets, and every key's low-water — the last
  as a `LowWater{key, low_water}` record that sets the low-water and deletes
  nothing (restating it as a `Truncate` would delete a stale leftover below
  it). A dropped prefix therefore never takes the only copy of any metadata.
- When space amplification (log bytes / live bytes) passes **2×**, the oldest
  segment's still-live entries are re-appended — a bounded step per batch (a
  quarter of a segment, at most 1 MiB) — and the segment is deleted once it is
  empty. Incremental because the oldest segment may be dense (a slow consumer's
  entries, compacted together) and, under the prefix rule, nothing behind it
  can go before it does; the step bounds the stall, since the copy runs under
  the replica state's lock. It must: a copy taken outside it could re-append an
  entry a concurrent truncate had just removed, and a replay would resurrect it.
- Bounded by design: a slow consumer pins only its own live entries, which are
  in memory already; the log holds them once more on disk, plus at most the
  garbage the 2× bound allows.

### 5. Rollout

- Behind a config switch, `MQTTD_REPLICA_STORE=redb|log`, default `redb`, so the
  two run side by side on the same harness.
- Migration: a node that finds `replicas.redb` and is set to `log` imports it once
  (load, write one checkpoint, flush) and keeps the redb file, renamed, until the
  operator removes it. The reverse is not supported; a node rolls back by
  restoring the kept file.
- The default flips to `log` only on the evidence in §6.

### 6. What counts as done

On the calibration shape (`bench/scale/qos1-campaign/durable-calibrate-n3.env`,
3 × CCX23, persistent consumers, iostat captured per PR #656):

1. **The writer's hot path is not the limit.** At the most loaded durable rung,
   `summarize-curve.py`'s verdict is DISK-BOUND or NOT STORE-BOUND — never
   WRITER-BOUND (amended 2026-09-28, below).
2. ~~**Throughput follows the disk where the disk binds.** On a DISK-BOUND rung,
   durable appends per second across the three brokers track each broker's
   barrier floor.~~ **Dropped 2026-10-23** (below).
3. **The knee moves.** The GREEN knee per node rises above the 2,000–6,000 msg/s
   bracket measured on redb.
4. **Nothing is lost or reordered.** The existing durability and failover suites
   pass with the log store selected, plus crash tests that cut a batch mid-write
   (torn tail) and kill the node between write and flush.
5. **Recovery is bounded.** Replay time at open is measured and stated per GB of
   log.

**Amendment, 2026-09-28 — criterion 1.** As first written, criterion 1 asked for
DISK-BOUND alone: one flush explaining ≥ 50% of a commit, or the disk ≥ 80%
utilised. Under group commit the first half cannot hold at saturation, whatever
the store. Let

- `c` = the writer's per-op work, in ms (encode, write, apply, reclaim);
- `f` = one device flush, in ms (`1000 / F`, `F` the broker's barrier floor);
- `B` = ops per commit (the batch depth).

A commit takes `B × c + f`, so one flush explains `f / (B × c + f)` of it,
which falls below 50% as soon as `B × c > f`, i.e. `B > f / c`. On the
calibration's disks (`F` = 804 to 2,819/s, so `f` = 1.244 to 0.355 ms) and a
log-store `c` of 0.0039 ms (ADR 0079's local measurement, musl + mimalloc),
that is `B` ≥ 319 on the slowest disk (`1.244 / 0.0039 = 318.9`) and `B` ≥ 91 on
the fastest (`0.355 / 0.0039 = 90.9`). Batches at the
knee were 37 to 2,268 ops deep. The test would fail on any store that keeps up,
because keeping up is what makes batches deep.

The amended verdict asks the question the criterion was for — is the store the
limit? — from one more measured quantity: the writer's **work share**, the
share of each second it spends on per-op work, `commits/s × (C − f) / 1000`
with `C` the mean commit in ms. Three verdicts:

| verdict | condition | reading |
|---|---|---|
| DISK-BOUND | one flush ≥ 50% of a commit, or disk ≥ 80% utilised | the disk binds |
| WRITER-BOUND | work share ≥ 50% | the hot path binds — not done |
| NOT STORE-BOUND | neither | the store has room; the limit is upstream of it |

Re-read under this verdict, both 2026-09-28 calibrations (redb, and the log
store on the musl allocator) are WRITER-BOUND: work share up to 104% (commits
overlap in the window).

**Amendment, 2026-10-23: criterion 2 is dropped.** Decided by the maintainer. On the
2026-10-21 run (`bench/scale/durable-knees-2026-10-21.md`), the log store's knee rung at
3 nodes read DISK-BOUND, but the brokers' durable appends were even (38,626 to 41,118
per second) across barrier floors 2.9× apart (996 to 2,906 per second). At 10 nodes it
was the same: floors 751 to 2,863 per second, appends with no relation to them. The
criterion cannot hold on this shape, whatever the store, for two reasons:

- **Placement sets each broker's share of the writes.** A broker owns about 1/N of the
  sessions and writes for them; a faster disk is not given more of them.
- **Group commit absorbs a slower disk.** A slower flush gathers a deeper batch, so one
  flush covers more appends and the slower broker keeps up with its share.

What the criterion was for, that the store is not what limits throughput, is already
asked by criterion 1, which the 2026-10-21 log-store arms meet (DISK-BOUND at 10 and 3
nodes, disks at most 42% and 34% utilised, no broker WRITER-BOUND). The default changes
on criteria 1, 3, 4 and 5.

## Consequences

- The durable path's cost per message becomes `record bytes + one share of a
  flush`. The ceiling per node becomes the disk's: flushes per second × batch
  depth, or write bandwidth / record size, whichever binds first.
- mqttd owns a storage format: framing, checksums, torn-tail handling,
  compaction, and a migration. That is new code with durability consequences, and
  it is tested accordingly (§6.4), not assumed.
- Memory is unchanged: live entries are already held in memory by
  `ReplicaState`; the log does not add a cache.
- Space is reclaimed by deleting whole segments rather than freeing pages inside
  one file, so the 4.2 GB file of a 27-minute run becomes a handful of 64 MiB
  segments while consumers keep up.
- ADR 0076's sharding switch (`MQTTD_STORE_SHARDS`) keeps its meaning: K shards
  are K segment directories with K writers. Whether K > 1 pays off is measured
  again once the commit is mostly flush.

## Alternatives considered

- **Keep redb and tune it.** PR #657 removed our own overhead (−15% to −18%).
  Raising `set_cache_size` above 1 GiB helps only once the file outgrows the
  cache. Neither changes the page-per-op copy-on-write that is ~60% of the
  commit.
- **K redb files (ADR 0076).** Spreads per-op CPU over cores, but keeps the
  21–49× write amplification and the growing files. Rejected as a default on a
  flush-bound host; not the fix on a CPU-bound one.
- **RocksDB.** An LSM: sequential WAL plus memtable — the right shape. ADR 0018
  rejected it as a heavy C++ dependency, and its memtable would duplicate state
  `ReplicaState` already holds, while compaction would rewrite it again.
- **fjall** (pure-Rust LSM). The same shape and the same duplication, and a
  second storage engine to audit, for a store whose reads never touch disk.
- **LMDB, sled.** LMDB is a copy-on-write B-tree too (the same amplification);
  sled's format is beta and its maintenance stalled (ADR 0018).
- **Relax durability (`Durability::Eventual`).** Rejected by ADR 0027 and 0072:
  an acked QoS 1/2 message must survive node loss.
