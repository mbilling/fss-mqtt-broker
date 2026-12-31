//! The replica store on the segment log (ADR 0078 T2).
//!
//! `ReplicaState` keeps every live entry, fence, truncation low-water and
//! caught-up set in memory; its store only has to record, in order, what
//! changed. This module is that record, on [`SegmentLog`]: one directory per
//! shard under `<data dir>/replicas-log/`, one record per change, and a replay
//! that rebuilds exactly the state the redb tables would have held.
//!
//! Every record mirrors one redb row operation, so the two backends cannot mean
//! different things:
//!
//! | record | redb equivalent |
//! |---|---|
//! | `Format{version, shards}` | the schema stamp and the committed shard count |
//! | `Append{key, offset, epoch, seq, record}` | `replica_entries` insert |
//! | `Truncate{key, up_to, low_water}` | delete `(key, 0..=up_to)`, then `replica_trunc[key] = low_water` |
//! | `Remove{key}` | delete every entry of `key` and its `replica_trunc` row |
//! | `Fence{group, epoch}` | `replica_meta["fence/<group>"] = epoch` |
//! | `Caught{group, members}` | `replica_caught_up[group] = members` |
//! | `LowWater{key, low_water}` | `replica_trunc[key] = low_water` alone — no delete |
//!
//! A `Truncate` carries both bounds because they differ: a late, lower ack
//! deletes through its own `up_to` while the low-water stays at the committed
//! maximum, and an entry left between the two (a stale leftover) must survive a
//! replay exactly as it survives in the table.

use super::{drop_through, CaughtUp, Fences, Loaded, ReplicaLogs, ReplicaState, R_MAX_SHARDS};
use crate::lease::Epoch;
use crate::lease_raft::GroupId;
use crate::segment_log::{LogError, Lsn, SegmentLog, HEADER_BYTES};
use crate::NodeId;
use mqtt_storage::repl::ReplError;
use mqtt_storage::Offset;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The log store's directory under the data dir.
pub const LOG_DIR: &str = "replicas-log";
/// Where an import from redb is written before it is renamed into place.
const STAGING_DIR: &str = "replicas-log.importing";
/// The log format this build reads and writes.
pub const FORMAT_VERSION: u32 = 1;

const K_FORMAT: u8 = 1;
const K_APPEND: u8 = 2;
const K_TRUNCATE: u8 = 3;
const K_REMOVE: u8 = 4;
const K_FENCE: u8 = 5;
const K_CAUGHT: u8 = 6;
const K_LOW_WATER: u8 = 7;

/// Records per flush during an import: bounded, so a large store is not one
/// giant buffer, and big enough that the import is not flush-bound.
const IMPORT_CHUNK: usize = 4096;

fn lg(e: &LogError) -> ReplError {
    ReplError::Backend(e.to_string())
}

/// A shard's directory.
#[must_use]
pub fn shard_dir(root: &Path, shard: usize) -> PathBuf {
    root.join(LOG_DIR).join(format!("shard-{shard}"))
}

// ── encoding ─────────────────────────────────────────────────────────────────

/// One change, as the log records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rec<'a> {
    /// The format stamp: version, and the store's committed shard count.
    Format {
        /// Log format version.
        version: u32,
        /// Shards in this store.
        shards: u32,
    },
    /// An entry.
    Append {
        /// The logical key.
        key: &'a str,
        /// Its offset.
        offset: Offset,
        /// The leadership epoch it was written under.
        epoch: Epoch,
        /// Its attempt sequence (ADR 0042 T7).
        seq: u64,
        /// The payload.
        record: &'a [u8],
    },
    /// Entries of `key` through `up_to` dropped; its low-water is `low_water`.
    Truncate {
        /// The logical key.
        key: &'a str,
        /// Delete entries at or below this offset.
        up_to: Offset,
        /// The resulting monotonic low-water.
        low_water: Offset,
    },
    /// Every entry of `key` and its low-water dropped.
    Remove {
        /// The logical key.
        key: &'a str,
    },
    /// A group's fence.
    Fence {
        /// The placement group.
        group: GroupId,
        /// Its fence epoch.
        epoch: Epoch,
    },
    /// A group's caught-up replica set.
    Caught {
        /// The placement group.
        group: GroupId,
        /// The node ids.
        members: Vec<String>,
    },
    /// A key's low-water, restated at a segment head (T3). Deletes nothing:
    /// a stale leftover below the low-water must survive the restatement, as
    /// it survives in the table.
    LowWater {
        /// The logical key.
        key: &'a str,
        /// Its low-water.
        low_water: Offset,
    },
}

fn put_str(b: &mut Vec<u8>, s: &[u8]) {
    let len = u32::try_from(s.len()).expect("a key or record is bounded by the log's MAX_PAYLOAD");
    b.extend_from_slice(&len.to_be_bytes());
    b.extend_from_slice(s);
}

impl Rec<'_> {
    /// `(kind, payload)` for the log.
    #[must_use]
    pub fn encode(&self) -> (u8, Vec<u8>) {
        let mut b = Vec::new();
        let kind = match self {
            Rec::Format { version, shards } => {
                b.extend_from_slice(&version.to_be_bytes());
                b.extend_from_slice(&shards.to_be_bytes());
                K_FORMAT
            }
            Rec::Append {
                key,
                offset,
                epoch,
                seq,
                record,
            } => {
                b.extend_from_slice(&offset.to_be_bytes());
                b.extend_from_slice(&epoch.to_be_bytes());
                b.extend_from_slice(&seq.to_be_bytes());
                put_str(&mut b, key.as_bytes());
                b.extend_from_slice(record);
                K_APPEND
            }
            Rec::Truncate {
                key,
                up_to,
                low_water,
            } => {
                b.extend_from_slice(&up_to.to_be_bytes());
                b.extend_from_slice(&low_water.to_be_bytes());
                b.extend_from_slice(key.as_bytes());
                K_TRUNCATE
            }
            Rec::Remove { key } => {
                b.extend_from_slice(key.as_bytes());
                K_REMOVE
            }
            Rec::Fence { group, epoch } => {
                b.extend_from_slice(&group.to_be_bytes());
                b.extend_from_slice(&epoch.to_be_bytes());
                K_FENCE
            }
            Rec::Caught { group, members } => {
                b.extend_from_slice(&group.to_be_bytes());
                for m in members {
                    put_str(&mut b, m.as_bytes());
                }
                K_CAUGHT
            }
            Rec::LowWater { key, low_water } => {
                b.extend_from_slice(&low_water.to_be_bytes());
                b.extend_from_slice(key.as_bytes());
                K_LOW_WATER
            }
        };
        (kind, b)
    }
}

/// A bounds-checked reader over one payload: a malformed record is an error,
/// never a guess.
struct Reader<'a> {
    b: &'a [u8],
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        if self.b.len() < n {
            return Err(format!("{n} bytes wanted, {} left", self.b.len()));
        }
        let (head, rest) = self.b.split_at(n);
        self.b = rest;
        Ok(head)
    }
    fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().expect("4")))
    }
    fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().expect("8")))
    }
    fn prefixed(&mut self) -> Result<&'a [u8], String> {
        let n = self.u32()? as usize;
        self.take(n)
    }
    fn rest(&mut self) -> &'a [u8] {
        std::mem::take(&mut self.b)
    }
    fn utf8(b: &'a [u8]) -> Result<&'a str, String> {
        std::str::from_utf8(b).map_err(|e| format!("a key that is not UTF-8: {e}"))
    }
}

/// Decode one record.
///
/// # Errors
/// A payload that does not decode as `kind`.
pub fn decode(kind: u8, payload: &[u8]) -> Result<Rec<'_>, String> {
    let mut r = Reader { b: payload };
    let rec = match kind {
        K_FORMAT => Rec::Format {
            version: r.u32()?,
            shards: r.u32()?,
        },
        K_APPEND => {
            let offset = r.u64()?;
            let epoch = r.u64()?;
            let seq = r.u64()?;
            let key = Reader::utf8(r.prefixed()?)?;
            Rec::Append {
                key,
                offset,
                epoch,
                seq,
                record: r.rest(),
            }
        }
        K_TRUNCATE => {
            let up_to = r.u64()?;
            let low_water = r.u64()?;
            Rec::Truncate {
                key: Reader::utf8(r.rest())?,
                up_to,
                low_water,
            }
        }
        K_REMOVE => Rec::Remove {
            key: Reader::utf8(r.rest())?,
        },
        K_FENCE => Rec::Fence {
            group: r.u64()?,
            epoch: r.u64()?,
        },
        K_CAUGHT => {
            let group = r.u64()?;
            let mut members = Vec::new();
            while !r.b.is_empty() {
                members.push(Reader::utf8(r.prefixed()?)?.to_string());
            }
            Rec::Caught { group, members }
        }
        K_LOW_WATER => {
            let low_water = r.u64()?;
            Rec::LowWater {
                key: Reader::utf8(r.rest())?,
                low_water,
            }
        }
        other => return Err(format!("unknown record kind {other}")),
    };
    Ok(rec)
}

// ── replay ───────────────────────────────────────────────────────────────────

/// What a replay rebuilds, before it becomes a `ReplicaState`.
#[derive(Debug, Default)]
struct Replay {
    fences: Fences,
    logs: ReplicaLogs,
    truncated: BTreeMap<String, Offset>,
    caught_up: CaughtUp,
    format: Option<(u32, u32)>,
    /// Where each live entry's current Append record is: its LSN and size.
    loc: Locations,
}

/// key -> offset -> (LSN or segment of the entry's current Append, record bytes).
type Locations = BTreeMap<String, BTreeMap<Offset, (Lsn, u64)>>;

impl Replay {
    /// Apply one record with its redb row's exact meaning (module docs),
    /// and track where each live entry's record sits (T3).
    fn apply(&mut self, lsn: Lsn, bytes: u64, rec: Rec<'_>) {
        match &rec {
            Rec::Append { key, offset, .. } => {
                self.loc
                    .entry((*key).to_string())
                    .or_default()
                    .insert(*offset, (lsn, bytes));
            }
            Rec::Truncate { key, up_to, .. } => {
                if let Some(l) = self.loc.get_mut(*key) {
                    drop_through(l, *up_to);
                    if l.is_empty() {
                        self.loc.remove(*key);
                    }
                }
            }
            Rec::Remove { key } => {
                self.loc.remove(*key);
            }
            _ => {}
        }
        match rec {
            Rec::Format { version, shards } => self.format = Some((version, shards)),
            Rec::Append {
                key,
                offset,
                epoch,
                seq,
                record,
            } => {
                self.logs
                    .entry(key.to_string())
                    .or_default()
                    .insert(offset, ((epoch, seq), record.to_vec()));
            }
            Rec::Truncate {
                key,
                up_to,
                low_water,
            } => {
                if let Some(log) = self.logs.get_mut(key) {
                    drop_through(log, up_to);
                    if log.is_empty() {
                        // A table holds no rows for a key with no entries; the
                        // rebuilt map must not hold an empty one either.
                        self.logs.remove(key);
                    }
                }
                self.truncated.insert(key.to_string(), low_water);
            }
            Rec::Remove { key } => {
                self.logs.remove(key);
                self.truncated.remove(key);
            }
            Rec::Fence { group, epoch } => {
                self.fences.insert(group, epoch);
            }
            Rec::Caught { group, members } => {
                self.caught_up.insert(
                    group,
                    members.into_iter().map(NodeId).collect::<BTreeSet<_>>(),
                );
            }
            Rec::LowWater { key, low_water } => {
                self.truncated.insert(key.to_string(), low_water);
            }
        }
    }
}

// ── one shard: the log, and what reclaiming its space needs (T3) ─────────────

/// One shard of the log store: the log, where each live entry's current record
/// sits, and a mirror of the shard's metadata.
///
/// **Reclamation (ADR 0078 T3).** A segment is dropped once it holds no live
/// entry — and only as a PREFIX of the log, oldest first, so a Truncate or
/// Remove record can never be dropped while an entry it suppresses survives in
/// an older segment. Metadata (the format stamp, fences, caught-up sets and
/// low-waters) is restated at the head of every new segment, so a dropped
/// prefix never takes the only copy with it. When the log holds more than
/// twice its live bytes, the oldest segment's live entries are re-appended and
/// it is dropped too (see [`LogShard::reclaim`]).
#[derive(Debug)]
pub(super) struct LogShard {
    log: SegmentLog,
    shards: u32,
    /// key -> offset -> (first LSN of the segment holding its record, bytes).
    loc: BTreeMap<Arc<str>, BTreeMap<Offset, (Lsn, u64)>>,
    /// Per segment (by first LSN): live entries and their bytes.
    live: BTreeMap<Lsn, (u64, u64)>,
    /// Per segment: every entry appended into it, in order — checked lazily
    /// against `loc` (a truncated or moved entry is skipped), so compaction
    /// finds a segment's live entries without scanning every key.
    appended: BTreeMap<Lsn, VecDeque<(Arc<str>, Offset)>>,
    fences: Fences,
    caught: CaughtUp,
    lows: BTreeMap<String, Offset>,
}

/// The most one reclaim call copies forward: a quarter of a segment, capped at
/// 1 MiB — the copy runs under the replica state's lock, so its size is the
/// stall a compaction step can add to one batch.
const COMPACT_STEP_MAX: u64 = 1 << 20;

/// The most queued entries one reclaim call examines. Skipping a dead entry
/// is cheap but not free, and it happens under the same lock: a segment that
/// is one live entry after thousands of acked ones must not turn one batch's
/// reclaim into a scan of all of them.
const COMPACT_EXAMINE_MAX: usize = 4096;

impl LogShard {
    fn new(log: SegmentLog, shards: u32) -> Self {
        Self {
            log,
            shards,
            loc: BTreeMap::new(),
            live: BTreeMap::new(),
            appended: BTreeMap::new(),
            fences: Fences::new(),
            caught: CaughtUp::new(),
            lows: BTreeMap::new(),
        }
    }

    /// Rebuild the bookkeeping from a replay: each entry's LSN becomes the
    /// segment that holds it.
    fn from_replay(log: SegmentLog, shards: u32, replay: &Replay) -> Self {
        let firsts: Vec<Lsn> = log.segments().iter().map(|s| s.first).collect();
        let seg_of = |lsn: Lsn| {
            let i = firsts.partition_point(|f| *f <= lsn);
            firsts[i.saturating_sub(1)]
        };
        let mut shard = Self::new(log, shards);
        for (key, offsets) in &replay.loc {
            let key: Arc<str> = Arc::from(key.as_str());
            let m = shard.loc.entry(key.clone()).or_default();
            for (offset, (lsn, bytes)) in offsets {
                let seg = seg_of(*lsn);
                m.insert(*offset, (seg, *bytes));
                let l = shard.live.entry(seg).or_default();
                l.0 += 1;
                l.1 += bytes;
                shard
                    .appended
                    .entry(seg)
                    .or_default()
                    .push_back((key.clone(), *offset));
            }
        }
        shard.fences = replay.fences.clone();
        shard.caught = replay.caught_up.clone();
        shard.lows = replay.truncated.clone();
        // The log has seen no head since it was opened: say how long the next one
        // is, so that the segment it prepares ahead has room for it.
        let head = shard.head();
        let head: Vec<(u8, &[u8])> = head.iter().map(|(k, p)| (*k, p.as_slice())).collect();
        shard.log.expect_head(SegmentLog::encoded_len(&head));
        shard
    }

    /// The log's next LSN (1 on a fresh log).
    pub(super) fn next_lsn(&self) -> Lsn {
        self.log.next_lsn()
    }

    /// Bytes of valid records across every segment.
    pub(super) fn bytes(&self) -> u64 {
        self.log.bytes()
    }

    /// Bytes of live entries' records.
    pub(super) fn live_bytes(&self) -> u64 {
        self.live.values().map(|(_, b)| *b).sum()
    }

    /// Segments the log holds.
    #[cfg(test)]
    pub(super) fn segment_count(&self) -> usize {
        self.log.segments().len()
    }

    /// Everything a new segment must restate, as records.
    fn head(&self) -> Vec<(u8, Vec<u8>)> {
        let mut head = vec![Rec::Format {
            version: FORMAT_VERSION,
            shards: self.shards,
        }
        .encode()];
        for (group, epoch) in &self.fences {
            head.push(
                Rec::Fence {
                    group: *group,
                    epoch: *epoch,
                }
                .encode(),
            );
        }
        for (group, set) in &self.caught {
            head.push(
                Rec::Caught {
                    group: *group,
                    members: set.iter().map(|n| n.0.clone()).collect(),
                }
                .encode(),
            );
        }
        for (key, low_water) in &self.lows {
            head.push(
                Rec::LowWater {
                    key,
                    low_water: *low_water,
                }
                .encode(),
            );
        }
        head
    }

    /// Append `recs` as one batch — one write, one flush — rolling first, with
    /// a restated head, when the batch would overflow the active segment; then
    /// track what was written. The batch follows the head in one segment even
    /// when it is larger than that segment.
    ///
    /// # Errors
    /// An I/O failure: the batch is then NOT durable and must not be acked.
    pub(super) fn append(&mut self, recs: &[(u8, Vec<u8>)]) -> Result<(), ReplError> {
        if recs.is_empty() {
            return Ok(());
        }
        let batch: Vec<(u8, &[u8])> = recs.iter().map(|(k, p)| (*k, p.as_slice())).collect();
        // Before a segment is begun for it: a batch the log will not take would
        // leave a segment with a head and nothing else, one for every time it came.
        SegmentLog::check(&batch).map_err(|e| lg(&e))?;
        if self.log.would_roll(SegmentLog::encoded_len(&batch)) {
            let head = self.head();
            let head: Vec<(u8, &[u8])> = head.iter().map(|(k, p)| (*k, p.as_slice())).collect();
            self.log.roll(&head).map_err(|e| lg(&e))?;
            // Into the segment that head began, however large the batch: left to roll
            // again it would land in a segment with no head, and the one that held only
            // the head would be dropped as dead.
            self.log.append_here(&batch).map_err(|e| lg(&e))?;
        } else {
            self.log.append(&batch).map_err(|e| lg(&e))?;
        }
        let seg = self.log.segments().last().map_or(1, |s| s.first);
        for (kind, payload) in recs {
            // The records were just encoded by this build; decoding is the same
            // code path a replay takes, so live and replayed tracking agree.
            if let Ok(rec) = decode(*kind, payload) {
                self.track(seg, (HEADER_BYTES + payload.len()) as u64, &rec);
            }
        }
        Ok(())
    }

    fn untrack(&mut self, seg: Lsn, bytes: u64) {
        if let Some(l) = self.live.get_mut(&seg) {
            l.0 = l.0.saturating_sub(1);
            l.1 = l.1.saturating_sub(bytes);
        }
    }

    fn track(&mut self, seg: Lsn, bytes: u64, rec: &Rec<'_>) {
        match rec {
            Rec::Format { .. } => {}
            Rec::Append { key, offset, .. } => {
                let key: Arc<str> = match self.loc.get_key_value(*key) {
                    Some((k, _)) => k.clone(),
                    None => Arc::from(*key),
                };
                let old = self
                    .loc
                    .entry(key.clone())
                    .or_default()
                    .insert(*offset, (seg, bytes));
                if let Some((old_seg, old_bytes)) = old {
                    self.untrack(old_seg, old_bytes);
                }
                let l = self.live.entry(seg).or_default();
                l.0 += 1;
                l.1 += bytes;
                self.appended
                    .entry(seg)
                    .or_default()
                    .push_back((key, *offset));
            }
            Rec::Truncate {
                key,
                up_to,
                low_water,
            } => {
                let mut dropped = Vec::new();
                if let Some(m) = self.loc.get_mut(*key) {
                    while let Some(first) = m.first_entry() {
                        if *first.key() > *up_to {
                            break;
                        }
                        dropped.push(first.remove());
                    }
                    if m.is_empty() {
                        self.loc.remove(*key);
                    }
                }
                for (seg, bytes) in dropped {
                    self.untrack(seg, bytes);
                }
                self.lows.insert((*key).to_string(), *low_water);
            }
            Rec::Remove { key } => {
                if let Some(m) = self.loc.remove(*key) {
                    for (seg, bytes) in m.into_values() {
                        self.untrack(seg, bytes);
                    }
                }
                self.lows.remove(*key);
            }
            Rec::Fence { group, epoch } => {
                self.fences.insert(*group, *epoch);
            }
            Rec::Caught { group, members } => {
                self.caught
                    .insert(*group, members.iter().cloned().map(NodeId).collect());
            }
            Rec::LowWater { key, low_water } => {
                self.lows.insert((*key).to_string(), *low_water);
            }
        }
    }

    /// Give space back (ADR 0078 T3).
    ///
    /// 1. Drop the oldest segments while they hold no live entry — a prefix,
    ///    never the active segment.
    /// 2. While the log holds more than twice its live bytes, copy the oldest
    ///    segment's live entries forward — their current values, from `entry`
    ///    — a bounded STEP per call (a quarter of a segment, at most 1 MiB), and
    ///    drop the segment once it is empty. Incremental because the oldest
    ///    segment may be dense (a slow consumer's entries, compacted together)
    ///    and, the prefix rule being what it is, nothing behind it can go
    ///    before it does.
    ///
    /// Must run under the replica state's lock, with `entry` reading that
    /// state: a copy taken outside it could re-append an entry a concurrent
    /// truncate had just removed, and a replay would resurrect it.
    ///
    /// # Errors
    /// An I/O failure; nothing acked is affected.
    pub(super) fn reclaim<'s>(
        &mut self,
        entry: impl Fn(&str, Offset) -> Option<(Epoch, u64, &'s [u8])>,
    ) -> Result<usize, ReplError> {
        let mut dropped = self.drop_dead_prefix()?;
        // One segment besides the active one is enough to compact: waiting for
        // a third would let a 64 MiB-segment log sit well above the 2x bound.
        if self.log.segments().len() < 2 || self.bytes() <= 2 * self.live_bytes() {
            return Ok(dropped);
        }
        let oldest = self.log.segments()[0].first;
        let step = (self.log.segment_bytes() / 4).clamp(1, COMPACT_STEP_MAX);
        let mut copied = 0u64;
        let mut examined = 0usize;
        let mut recs = Vec::new();
        // Live entries taken off the queue for this copy — put back if the
        // append fails, or the segment would stay pinned with nothing queued to
        // move it (until a reopen rebuilt the queue).
        let mut taken: Vec<(Arc<str>, Offset)> = Vec::new();
        let mut orphans: Vec<(Arc<str>, Offset)> = Vec::new();
        while copied < step && examined < COMPACT_EXAMINE_MAX {
            let Some((key, offset)) = self.appended.get_mut(&oldest).and_then(VecDeque::pop_front)
            else {
                break;
            };
            examined += 1;
            // Still here? A truncated, removed or already-moved entry is skipped.
            let here = self
                .loc
                .get(&key)
                .and_then(|m| m.get(&offset))
                .is_some_and(|(seg, _)| *seg == oldest);
            if !here {
                continue;
            }
            if let Some((epoch, seq, record)) = entry(&key, offset) {
                let rec = Rec::Append {
                    key: &key,
                    offset,
                    epoch,
                    seq,
                    record,
                }
                .encode();
                copied += (HEADER_BYTES + rec.1.len()) as u64;
                recs.push(rec);
                taken.push((key, offset));
            } else {
                // Tracked as live here, absent from the state: nothing to copy,
                // and nothing a replay needs — it is dead, so stop counting it
                // rather than let it pin the segment forever.
                orphans.push((key, offset));
            }
        }
        for (key, offset) in orphans {
            let gone = self.loc.get_mut(&key).and_then(|m| m.remove(&offset));
            if self.loc.get(&key).is_some_and(BTreeMap::is_empty) {
                self.loc.remove(&key);
            }
            if let Some((seg, bytes)) = gone {
                self.untrack(seg, bytes);
            }
        }
        if let Err(e) = self.append(&recs) {
            if let Some(q) = self.appended.get_mut(&oldest) {
                for item in taken.into_iter().rev() {
                    q.push_front(item);
                }
            }
            return Err(e);
        }
        dropped += self.drop_dead_prefix()?;
        Ok(dropped)
    }

    fn drop_dead_prefix(&mut self) -> Result<usize, ReplError> {
        let segs = self.log.segments();
        let mut cut = None;
        for w in segs.windows(2) {
            if self.live.get(&w[0].first).is_some_and(|(n, _)| *n > 0) {
                break;
            }
            cut = Some(w[1].first);
        }
        let Some(cut) = cut else { return Ok(0) };
        let dropped = self.log.drop_before(cut).map_err(|e| lg(&e));
        // By what the log still lists: a drop that failed half way has let go of
        // the segments before the one it could not remove.
        let oldest = self.log.segments().first().map_or(cut, |s| s.first);
        self.live.retain(|seg, _| *seg >= oldest);
        self.appended.retain(|seg, _| *seg >= oldest);
        dropped
    }
}

/// An opened log store: one shard per shard, and the state they replayed to.
#[derive(Debug)]
pub(super) struct Opened {
    /// One shard, in shard order.
    pub(super) logs: Vec<LogShard>,
    /// The state the shards replay to.
    pub(super) loaded: Loaded,
}

fn open_shard(dir: &Path, segment_bytes: u64) -> Result<(SegmentLog, Replay), ReplError> {
    let mut replay = Replay::default();
    let (log, recovery) = SegmentLog::open(dir, segment_bytes, |lsn, kind, payload| {
        let rec = decode(kind, payload).map_err(|detail| LogError::Corrupt {
            segment: dir.display().to_string(),
            offset: lsn,
            detail: format!("record {lsn}: {detail}"),
        })?;
        replay.apply(lsn, (HEADER_BYTES + payload.len()) as u64, rec);
        Ok(())
    })
    .map_err(|e| lg(&e))?;
    if recovery.torn_bytes > 0 || recovery.empty_segments_removed > 0 {
        tracing::warn!(
            shard = %dir.display(),
            torn_bytes = recovery.torn_bytes,
            empty_segments_removed = recovery.empty_segments_removed,
            "replica log recovered from an interrupted write: the torn tail was never \
             acknowledged and is discarded"
        );
    }
    Ok((log, replay))
}

/// Open the log store under `root` (the data dir), creating a fresh one with
/// `shards` shards if none exists.
///
/// # Errors
/// A shard that is missing, corrupt, of another format version, or stamped
/// with a different shard count.
pub(super) fn open(root: &Path, shards: usize, segment_bytes: u64) -> Result<Opened, ReplError> {
    let base = root.join(LOG_DIR);
    std::fs::create_dir_all(&base)
        .map_err(|e| ReplError::Backend(format!("creating {}: {e}", base.display())))?;
    // Shard 0 is replayed once: its format stamp is where the committed shard
    // count lives, and that — never the argument — decides K (ADR 0076 T2).
    let (log0, replay0) = open_shard(&shard_dir(root, 0), segment_bytes)?;
    // The store is COMMITTED once shard 0 carries its format stamp — not once
    // its directory exists: opening a shard creates the directory and an empty
    // segment before the stamp is written, so a crash in between leaves an
    // unstamped shard 0 of a store that never existed. Only a stamped store
    // treats a missing sibling shard as lost data.
    let committed = replay0.format.is_some();
    let k = match replay0.format {
        Some((_, n)) => (n as usize).max(1),
        None if log0.next_lsn() == 1 => shards.clamp(1, R_MAX_SHARDS),
        None => {
            return Err(ReplError::Backend(format!(
                "{} holds records but no format stamp",
                shard_dir(root, 0).display()
            )))
        }
    };
    let k32 = u32::try_from(k).unwrap_or(1);
    let mut loaded = Loaded {
        fences: Fences::new(),
        logs: ReplicaLogs::new(),
        truncated: BTreeMap::new(),
        caught_up: CaughtUp::new(),
    };
    let mut shard_logs = Vec::with_capacity(k);
    let mut first_shard = Some((log0, replay0));
    for shard in 0..k {
        let dir = shard_dir(root, shard);
        let (log, replay) = if let Some(opened) = first_shard.take() {
            opened
        } else {
            if committed && !dir.exists() {
                return Err(ReplError::Backend(format!(
                    "replica log at {} has {k} shards but {} is missing — a shard is \
                     not optional: restore it (or the whole data dir) from backup",
                    base.display(),
                    dir.display()
                )));
            }
            open_shard(&dir, segment_bytes)?
        };
        let mut log_shard = LogShard::from_replay(log, k32, &replay);
        match replay.format {
            Some((FORMAT_VERSION, n)) if n as usize == k => {}
            Some((FORMAT_VERSION, n)) => {
                return Err(ReplError::Backend(format!(
                    "{} is stamped as one of {n} shards, but the store has {k}",
                    dir.display()
                )))
            }
            Some((v, _)) => {
                return Err(ReplError::Backend(format!(
                    "{} is replica log format {v}; this build reads format {FORMAT_VERSION} \
                     — fail closed rather than misread it",
                    dir.display()
                )))
            }
            None if log_shard.next_lsn() == 1 => {
                // Fresh, or created and never stamped before a crash: stamp it.
                log_shard.append(&[Rec::Format {
                    version: FORMAT_VERSION,
                    shards: k32,
                }
                .encode()])?;
            }
            None => {
                return Err(ReplError::Backend(format!(
                    "{} holds records but no format stamp",
                    dir.display()
                )))
            }
        }
        loaded.fences.extend(replay.fences);
        loaded.logs.extend(replay.logs);
        loaded.truncated.extend(replay.truncated);
        loaded.caught_up.extend(replay.caught_up);
        shard_logs.push(log_shard);
    }
    Ok(Opened {
        logs: shard_logs,
        loaded,
    })
}

// ── import from redb ─────────────────────────────────────────────────────────

/// Write `state` (a redb store, already loaded) into a fresh log store under
/// `root` with the same shard count, flushed, then rename it into place.
///
/// Written to a staging directory first: a crash mid-import leaves the staging
/// directory — deleted and redone on the next open — and never a half-written
/// `replicas-log`. The redb files are left untouched; the caller renames them
/// once this returns. Written through [`LogShard`], so an import large enough
/// to roll segments restates its metadata at every head like any commit.
///
/// # Errors
/// I/O failures writing, flushing or renaming.
pub(super) fn import(
    root: &Path,
    state: &ReplicaState,
    segment_bytes: u64,
) -> Result<(), ReplError> {
    let staging = root.join(STAGING_DIR);
    let io = |what: &str, e: std::io::Error| ReplError::Backend(format!("import: {what}: {e}"));
    if staging.exists() {
        std::fs::remove_dir_all(&staging).map_err(|e| io("clearing a stale staging dir", e))?;
    }
    let k = state.shard_count();
    let k32 = u32::try_from(k).unwrap_or(1);
    let shard_of = |group: GroupId| super::shard_of_group(group, k);
    for shard in 0..k {
        let (log, _) = SegmentLog::open(
            staging.join(format!("shard-{shard}")),
            segment_bytes,
            |_, _, _| Ok(()),
        )
        .map_err(|e| lg(&e))?;
        let mut out = LogShard::new(log, k32);
        let mut recs: Vec<(u8, Vec<u8>)> = vec![Rec::Format {
            version: FORMAT_VERSION,
            shards: k32,
        }
        .encode()];
        for (group, epoch) in state.fences.iter().filter(|(g, _)| shard_of(**g) == shard) {
            recs.push(
                Rec::Fence {
                    group: *group,
                    epoch: *epoch,
                }
                .encode(),
            );
        }
        for (group, set) in state
            .caught_up
            .iter()
            .filter(|(g, _)| shard_of(**g) == shard)
        {
            recs.push(
                Rec::Caught {
                    group: *group,
                    members: set.iter().map(|n| n.0.clone()).collect(),
                }
                .encode(),
            );
        }
        let keys: BTreeSet<&String> = state.logs.keys().chain(state.truncated.keys()).collect();
        for key in keys {
            if shard_of(crate::placement::group_of_key(key)) != shard {
                continue;
            }
            // The low-water alone — it deletes nothing — then the entries exactly
            // as the table held them, stale leftovers below the low-water included.
            if let Some(lw) = state.truncated.get(key) {
                recs.push(
                    Rec::LowWater {
                        key,
                        low_water: *lw,
                    }
                    .encode(),
                );
            }
            for (offset, ((epoch, seq), record)) in state.logs.get(key).into_iter().flatten() {
                recs.push(
                    Rec::Append {
                        key,
                        offset: *offset,
                        epoch: *epoch,
                        seq: *seq,
                        record,
                    }
                    .encode(),
                );
                if recs.len() >= IMPORT_CHUNK {
                    out.append(&recs)?;
                    recs.clear();
                }
            }
        }
        out.append(&recs)?;
    }
    let target = root.join(LOG_DIR);
    std::fs::rename(&staging, &target)
        .map_err(|e| io("renaming the staged store into place", e))?;
    #[cfg(unix)]
    std::fs::File::open(root)
        .and_then(|d| d.sync_all())
        .map_err(|e| io("flushing the data dir", e))?;
    Ok(())
}

/// Whether an interrupted import left its staging directory behind.
#[must_use]
pub fn staging_exists(root: &Path) -> bool {
    root.join(STAGING_DIR).exists()
}

#[cfg(test)]
mod tests {
    use super::super::{Epoch, Offset, ReplOp, ReplicaState, StoreBackend};
    use super::*;

    type Snapshot = (Fences, ReplicaLogs, BTreeMap<String, Offset>, CaughtUp);

    fn snap(r: &ReplicaState) -> Snapshot {
        (
            r.fences.clone(),
            r.logs.clone(),
            r.truncated.clone(),
            r.caught_up.clone(),
        )
    }

    fn ap(key: &str, offset: u64, seq: u64, rec: &[u8]) -> ReplOp {
        ReplOp::Append {
            key: key.to_string(),
            offset,
            seq,
            record: rec.to_vec(),
        }
    }

    fn tr(key: &str, up_to: u64) -> ReplOp {
        ReplOp::Truncate {
            key: key.into(),
            up_to,
        }
    }

    /// Every kind of change the store records: appends across many keys (so a
    /// sharded store fans them out), a superseded attempt, truncates coalesced
    /// in one batch, a late lower ack, a Remove after a truncate, a fence that
    /// moves, caught-up stamps — through all three apply paths.
    fn workload(state: &std::sync::Mutex<ReplicaState>) {
        let keys: Vec<String> = (0..24).map(|i| format!("q/k{i}")).collect();
        let shards = state.lock().unwrap().shard_count();
        let run = |batch: &[(Epoch, ReplOp)]| {
            // Route each op to its shard's writer, as the durable plane does.
            let mut by_shard: BTreeMap<usize, Vec<(Epoch, ReplOp)>> = BTreeMap::new();
            for (e, op) in batch {
                let g = crate::placement::group_of_key(super::super::op_key(op));
                by_shard
                    .entry(super::super::shard_of_group(g, shards))
                    .or_default()
                    .push((*e, op.clone()));
            }
            for (shard, ops) in by_shard {
                let out = ReplicaState::apply_batch_sharded(state, shard, &ops);
                assert!(out.iter().all(|ok| *ok), "every op accepted: {out:?}");
            }
        };
        let mut b = Vec::new();
        for k in &keys {
            for o in 1..=6 {
                b.push((3, ap(k, o, o, format!("{k}/{o}").as_bytes())));
            }
        }
        run(&b);
        run(&keys.iter().map(|k| (3, tr(k, 2))).collect::<Vec<_>>());
        run(&[
            (3, tr("q/k0", 3)),
            (3, tr("q/k0", 1)), // late, lower: the low-water stays at 3
            (3, ap("q/k0", 7, 7, b"k0/7")),
            (3, tr("q/k0", 4)),
            (5, ap("q/k1", 7, 1, b"k1/7@5")), // the fence moves to 5
            (3, tr("q/k2", 6)),
            (3, ReplOp::Remove { key: "q/k2".into() }),
        ]);
        // A stale leftover: a late re-append BELOW the low-water (4), then a
        // late lower ack. The ack deletes through its own up_to (2), not the
        // low-water, so offset 3 survives — in the table, and so in the log.
        run(&[(5, ap("q/k0", 3, 9, b"k0/3 late")), (5, tr("q/k0", 2))]);
        {
            // The single-op and whole-batch paths (ADR 0018 / 0027) too.
            let mut r = state.lock().unwrap();
            assert!(r.apply(5, &ap("q/k3", 7, 1, b"k3/7")));
            // A superseded attempt: accepted, and nothing overwritten.
            // Same epoch, lower seq: a late duplicate of an older attempt.
            assert!(r.apply(5, &ap("q/k3", 7, 0, b"stale")));
            assert!(r
                .apply_batch(&[(5, tr("q/k4", 5)), (5, ap("q/k4", 7, 1, b"k4/7"))])
                .iter()
                .all(|x| *x));
            r.mark_groups_current(&[
                (
                    crate::placement::group_of_key("q/k0"),
                    vec![crate::NodeId("a".into()), crate::NodeId("b".into())],
                ),
                (
                    crate::placement::group_of_key("q/k9"),
                    vec![crate::NodeId("c".into())],
                ),
            ]);
        }
    }

    fn run_on(dir: &Path, shards: usize, backend: StoreBackend) -> (Snapshot, Snapshot) {
        let live = {
            let state = std::sync::Mutex::new(
                ReplicaState::open_store_with(dir, shards, backend, 4096).unwrap(),
            );
            workload(&state);
            let r = state.lock().unwrap();
            snap(&r)
        };
        let reopened = ReplicaState::open_store_with(dir, shards, backend, 4096).unwrap();
        (live, snap(&reopened))
    }

    /// The log is a second engine for ONE meaning: the same changes, applied
    /// through every path, give the same state as redb — live, and after a
    /// reopen, which is where the log's replay has to agree with the tables.
    #[test]
    fn the_log_store_equals_the_redb_store_live_and_after_reopen() {
        for shards in [1, 4] {
            let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let (redb_live, redb_reopened) = run_on(a.path(), shards, StoreBackend::Redb);
            let (log_live, log_reopened) = run_on(b.path(), shards, StoreBackend::Log);
            assert_eq!(
                redb_live, redb_reopened,
                "redb round-trips ({shards} shards)"
            );
            assert_eq!(
                log_live, redb_live,
                "same changes, same state ({shards} shards)"
            );
            assert_eq!(
                log_reopened, redb_reopened,
                "same state after a reopen ({shards} shards)"
            );
            assert_eq!(log_reopened.2.get("q/k0"), Some(&4));
            assert!(
                !log_reopened.1.contains_key("q/k2"),
                "Remove survived the replay"
            );
            assert!(b.path().join(LOG_DIR).exists());
        }
    }

    /// A data dir that holds a redb store is imported once: the log opens to
    /// the same state, the redb files are kept under `*.imported`, a second
    /// open reads the log, and redb is then refused rather than read empty.
    #[test]
    fn a_redb_store_is_imported_once_and_retired() {
        for shards in [1, 4] {
            let dir = tempfile::tempdir().unwrap();
            let (_, before) = run_on(dir.path(), shards, StoreBackend::Redb);
            let imported =
                ReplicaState::open_store_with(dir.path(), shards, StoreBackend::Log, 4096).unwrap();
            assert_eq!(
                snap(&imported),
                before,
                "the import carries every row ({shards} shards)"
            );
            assert_eq!(imported.shard_count(), shards);
            drop(imported);
            assert!(
                ReplicaState::redb_is_fresh(dir.path()),
                "the redb files are retired"
            );
            let kept = if shards == 1 {
                super::super::R_LEGACY_FILE.to_string()
            } else {
                super::super::shard_file_name(0)
            };
            assert!(dir.path().join(format!("{kept}.imported")).exists());
            let again =
                ReplicaState::open_store_with(dir.path(), shards, StoreBackend::Log, 4096).unwrap();
            assert_eq!(snap(&again), before);
            drop(again);
            let err = ReplicaState::open_store_with(dir.path(), shards, StoreBackend::Redb, 4096)
                .unwrap_err();
            assert!(err.to_string().contains("segment-log"), "{err}");
        }
    }

    /// An import a crash interrupted leaves its staging dir and the untouched
    /// redb store; the next open redoes it from the redb files.
    #[test]
    fn an_interrupted_import_is_redone() {
        let dir = tempfile::tempdir().unwrap();
        let (_, before) = run_on(dir.path(), 1, StoreBackend::Redb);
        let staging = dir.path().join(STAGING_DIR).join("shard-0");
        std::fs::create_dir_all(&staging).unwrap();
        std::fs::write(
            staging.join("seg-00000000000000000001.log"),
            b"half an import",
        )
        .unwrap();
        let r = ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, 4096).unwrap();
        assert_eq!(snap(&r), before);
        assert!(!staging_exists(dir.path()));
    }

    /// A crash that tears the last batch loses exactly that batch — never
    /// acked — and the store reopens to the state before it.
    /// ADR 0078's 1.3.0 default (option A): unset, a fresh data dir gets the segment
    /// log; an existing redb store is kept, not imported; a log store stays a log
    /// store; no data dir is in memory.
    #[test]
    fn the_default_store_is_the_log_for_a_fresh_dir_and_keeps_an_existing_one() {
        let fresh = tempfile::tempdir().unwrap();
        assert_eq!(
            StoreBackend::for_data_dir(Some(fresh.path())).0,
            StoreBackend::Log
        );
        assert_eq!(StoreBackend::for_data_dir(None).0, StoreBackend::Log);

        let redb = tempfile::tempdir().unwrap();
        drop(ReplicaState::open_store_with(redb.path(), 1, StoreBackend::Redb, 4096).unwrap());
        assert_eq!(
            StoreBackend::for_data_dir(Some(redb.path())).0,
            StoreBackend::Redb,
            "an existing redb store is kept: an upgrade changes nothing on disk"
        );
        assert!(
            redb.path().join(super::super::shard_file_name(0)).exists()
                || redb.path().join(super::super::R_LEGACY_FILE).exists(),
            "and nothing was imported or renamed"
        );

        let log = tempfile::tempdir().unwrap();
        drop(ReplicaState::open_store_with(log.path(), 1, StoreBackend::Log, 4096).unwrap());
        assert_eq!(
            StoreBackend::for_data_dir(Some(log.path())).0,
            StoreBackend::Log
        );
    }

    #[test]
    fn a_torn_last_batch_reopens_to_the_state_before_it() {
        let dir = tempfile::tempdir().unwrap();
        let before = {
            let state = std::sync::Mutex::new(
                ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, 1 << 20).unwrap(),
            );
            assert!(ReplicaState::apply_batch_sharded(&state, 0, &[(2, ap("q/t", 1, 1, b"a"))])[0]);
            let before = snap(&state.lock().unwrap());
            assert!(
                ReplicaState::apply_batch_sharded(&state, 0, &[(2, ap("q/t", 2, 2, b"torn"))])[0]
            );
            before
        };
        let seg = std::fs::read_dir(shard_dir(dir.path(), 0))
            .unwrap()
            .map(|e| e.unwrap().path())
            .next()
            .unwrap();
        let bytes = std::fs::read(&seg).unwrap();
        let used = bytes.iter().rposition(|b| *b != 0).unwrap() + 1;
        let mut torn = bytes.clone();
        torn[used - 1] ^= 0xff; // the last batch's final byte never reached the disk
        std::fs::write(&seg, &torn).unwrap();
        let r = ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, 1 << 20).unwrap();
        assert_eq!(snap(&r), before);
    }

    /// The one segment file of a one-shard log store under `dir`, and how much of it
    /// is written.
    fn written(dir: &Path) -> (std::path::PathBuf, Vec<u8>, usize) {
        let seg = std::fs::read_dir(shard_dir(dir, 0))
            .unwrap()
            .map(|e| e.unwrap().path())
            .next()
            .unwrap();
        let bytes = std::fs::read(&seg).unwrap();
        let used = bytes.iter().rposition(|b| *b != 0).unwrap() + 1;
        (seg, bytes, used)
    }

    /// A fill that is cut anywhere leaves a store that either does not read as filled,
    /// or has a start for every group. The starts are flushed before the fences and
    /// the mark for that: a store that holds the mark and a fence for every group, and
    /// lacks a start, would be taken for one that stood from the beginning. And a fill
    /// tried again on what the cut left ends with the starts the whole fill gives.
    #[test]
    fn a_fill_cut_at_any_record_never_leaves_a_filled_store_without_its_starts() {
        const SEG: u64 = 1 << 16;
        let epoch_of = |group: u64| group % 5 + 2;
        let dir = tempfile::tempdir().unwrap();
        let open = |dir: &Path| ReplicaState::open_store_with(dir, 1, StoreBackend::Log, SEG);
        let before = {
            let mut r = open(dir.path()).unwrap();
            assert!(r.apply(3, &ap("q/t", 1, 1, b"a")));
            drop(r);
            written(dir.path()).2
        };
        let whole: Vec<Epoch> = {
            let mut r = open(dir.path()).unwrap();
            assert!(r.fill_fences(epoch_of));
            (0..crate::placement::NUM_GROUPS)
                .map(|g| r.start_of(g))
                .collect()
        };
        let (seg, bytes, used) = written(dir.path());
        assert!(
            used > before + 513 * 16,
            "the fill wrote {} bytes",
            used - before
        );
        let mut cut_states = [0_usize; 3];
        for cut in (before..used).step_by(5).chain([used]) {
            let mut torn = bytes.clone();
            torn[cut..].fill(0);
            std::fs::write(&seg, &torn).unwrap();
            let mut r = open(dir.path()).unwrap();
            let started = (0..crate::placement::NUM_GROUPS)
                .filter(|g| r.fences.contains_key(&(ReplicaState::START_BASE + g)))
                .count();
            if r.filled() {
                assert_eq!(started, 256, "cut at {cut}: filled, with {started} starts");
            }
            cut_states[usize::from(started == 256) + usize::from(r.filled())] += 1;
            assert!(r.fill_fences(epoch_of), "cut at {cut}");
            let again: Vec<Epoch> = (0..crate::placement::NUM_GROUPS)
                .map(|g| r.start_of(g))
                .collect();
            assert_eq!(again, whole, "cut at {cut}");
            assert!(r.filled());
            drop(r);
            std::fs::write(&seg, &bytes).unwrap();
        }
        // Cuts before the starts were whole, after them, and after the whole fill.
        assert!(cut_states.iter().all(|n| *n > 0), "{cut_states:?}");
    }

    /// 1.3.0's reader of a record, its decode of a fence record (kind 5) and what its
    /// replay does with one, word for word.
    fn fences_as_1_3(dir: &Path, shards: usize) -> BTreeMap<u64, u64> {
        struct Reader<'a> {
            b: &'a [u8],
        }
        impl<'a> Reader<'a> {
            fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
                if self.b.len() < n {
                    return Err(format!("{n} bytes wanted, {} left", self.b.len()));
                }
                let (head, rest) = self.b.split_at(n);
                self.b = rest;
                Ok(head)
            }
            fn u64(&mut self) -> Result<u64, String> {
                Ok(u64::from_be_bytes(self.take(8)?.try_into().expect("8")))
            }
        }
        const K_FENCE: u8 = 5;
        let mut fences = BTreeMap::new();
        for shard in 0..shards {
            SegmentLog::open(shard_dir(dir, shard), 1 << 20, |_, kind, payload| {
                if kind == K_FENCE {
                    let mut r = Reader { b: payload };
                    let (group, epoch) = (r.u64().unwrap(), r.u64().unwrap());
                    assert!(r.b.is_empty(), "a fence record of another length");
                    fences.insert(group, epoch);
                }
                Ok(())
            })
            .unwrap();
        }
        fences
    }

    /// What a 1.3.0 binary makes of a log store that holds the fill's mark and the
    /// starts: fence records of groups it does not have, which it keeps and never asks
    /// for. Every group it has reads the fence it had, also after the segment's head
    /// was written again with every row in it.
    #[test]
    fn a_1_3_binary_reads_the_start_rows_as_fences_of_groups_it_does_not_have() {
        use crate::placement::NUM_GROUPS;
        let dir = tempfile::tempdir().unwrap();
        let had: Vec<Epoch> = {
            let mut r =
                ReplicaState::open_store_with(dir.path(), 2, StoreBackend::Log, 1 << 20).unwrap();
            assert!(r.apply(90, &ap("q/t", 1, 1, b"a")));
            assert!(r.fill_fences(|group| group + 3));
            (0..NUM_GROUPS).map(|g| r.group_fence(g)).collect()
        };
        let wrote = crate::placement::group_of_key("q/t");
        let fences = fences_as_1_3(dir.path(), 2);
        for group in 0..NUM_GROUPS {
            assert_eq!(
                fences.get(&group),
                Some(&had[usize::try_from(group).unwrap()])
            );
            let start = if group == wrote { 90 } else { group + 3 };
            assert_eq!(fences.get(&(840 + group)), Some(&start), "group {group}");
        }
        let beyond: Vec<_> = fences.keys().filter(|g| **g >= NUM_GROUPS).collect();
        assert_eq!(
            beyond.len(),
            257,
            "the mark and a start a group, and nothing else"
        );
        assert!(beyond
            .iter()
            .all(|g| **g == 256 || (840..840 + 256).contains(*g)));
    }

    /// ADR 0078 §6 criterion 5: replay time at open, per GB of log. Writes
    /// `MQTTD_REPLAY_BENCH_MB` (default 1024) of LIVE appends (nothing truncated, so
    /// every byte is replayed: the worst case) over 10,000 sessions in batches of
    /// 1,000 on one shard, closes the store, and times `open_store` on the default
    /// segment size.
    /// Prints MB, records and ms per GB. Run in release, on the disk being measured:
    /// `cargo test --release -p mqtt-cluster replay_time_at_open -- --ignored --nocapture`.
    #[test]
    #[ignore = "measurement: writes a GB to disk; run in release"]
    #[allow(clippy::cast_precision_loss)] // sizes and counts printed as MB and rates
    fn replay_time_at_open_per_gb() {
        let mb: u64 = std::env::var("MQTTD_REPLAY_BENCH_MB")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(1024);
        let dir = tempfile::tempdir().unwrap();
        let record = vec![0x5a_u8; 200];
        let sessions = 10_000u64;
        let per_batch = 1_000u64;
        let target = mb * 1024 * 1024;
        let mut written = 0u64;
        let mut records = 0u64;
        // One shard: every key's batch goes to the shard that owns it.
        let shards = 1;
        {
            let state = std::sync::Mutex::new(
                ReplicaState::open_store(dir.path(), shards, StoreBackend::Log).unwrap(),
            );
            let mut next = std::collections::HashMap::<u64, u64>::new();
            while written < target {
                let batch: Vec<(Epoch, ReplOp)> = (0..per_batch)
                    .map(|i| {
                        let s = (records + i) % sessions;
                        let off = next.entry(s).or_insert(0);
                        *off += 1;
                        (2, ap(&format!("s/{s}"), *off, *off, &record))
                    })
                    .collect();
                let applied = ReplicaState::apply_batch_sharded(&state, 0, &batch);
                assert!(applied.iter().all(|ok| *ok), "every append applied");
                records += per_batch;
                written += per_batch * record.len() as u64;
            }
        }
        let on_disk: u64 = walk(dir.path());
        let started = std::time::Instant::now();
        let reopened = ReplicaState::open_store(dir.path(), shards, StoreBackend::Log).unwrap();
        let open = started.elapsed();
        assert_eq!(
            reopened.keys().len() as u64,
            sessions,
            "every session replayed"
        );
        let gb = on_disk as f64 / (1024.0 * 1024.0 * 1024.0);
        eprintln!(
            "replay at open: {records} records, {:.0} MB payload, {:.0} MB on disk, open {open:?}, \
             {:.0} ms per GB of log, {:.0} records/s",
            written as f64 / 1_048_576.0,
            on_disk as f64 / 1_048_576.0,
            open.as_secs_f64() * 1000.0 / gb,
            records as f64 / open.as_secs_f64()
        );
    }

    /// Bytes under `dir`, recursively.
    fn walk(dir: &std::path::Path) -> u64 {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|e| {
                let e = e.unwrap();
                let m = e.metadata().unwrap();
                if m.is_dir() {
                    walk(&e.path())
                } else {
                    m.len()
                }
            })
            .sum()
    }

    // --- T3: space reclamation ---------------------------------------------

    fn log_stats(state: &std::sync::Mutex<ReplicaState>) -> (usize, u64, u64, Lsn) {
        let r = state.lock().unwrap();
        let super::super::Shard::Log(l) = &r.dbs[0] else {
            panic!("a log store")
        };
        let l = l.lock().unwrap();
        (
            l.segment_count(),
            l.bytes(),
            l.live_bytes(),
            l.log.segments()[0].first,
        )
    }

    /// Consumers that keep up: each round appends to every key and acks what
    /// the previous round appended. `slow` keys are never acked.
    fn churn(state: &std::sync::Mutex<ReplicaState>, rounds: u64, keys: usize, slow: &[&str]) {
        for round in 1..=rounds {
            let mut b: Vec<(Epoch, ReplOp)> = Vec::new();
            for k in 0..keys {
                let key = format!("q/c{k}");
                b.push((4, ap(&key, round, round, &[0x42; 200])));
                if round > 1 {
                    b.push((4, tr(&key, round - 1)));
                }
            }
            for key in slow {
                b.push((4, ap(key, round, round, &[0x17; 200])));
            }
            assert!(ReplicaState::apply_batch_sharded(state, 0, &b)
                .iter()
                .all(|ok| *ok));
        }
    }

    fn reference(ops: impl Fn(&std::sync::Mutex<ReplicaState>)) -> Snapshot {
        let dir = tempfile::tempdir().unwrap();
        let state = std::sync::Mutex::new(
            ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Redb, 0).unwrap(),
        );
        ops(&state);
        drop(state);
        snap(&ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Redb, 0).unwrap())
    }

    /// Consumers that keep up leave whole segments dead behind them: those are
    /// dropped, so the log stays a few segments however much is written through
    /// it — and what remains still replays to exactly the redb state.
    #[test]
    fn a_log_whose_consumers_keep_up_stays_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let seg = 16 << 10;
        let ops = |s: &std::sync::Mutex<ReplicaState>| churn(s, 400, 8, &[]);
        let state = std::sync::Mutex::new(
            ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, seg).unwrap(),
        );
        ops(&state);
        let (segments, bytes, live, first) = log_stats(&state);
        // 400 rounds x 8 keys x ~260 B is ~830 KiB written through a 16 KiB-segment log.
        assert!(first > 1, "the log's first segments were dropped");
        assert!(segments <= 4, "{segments} segments for {live} live bytes");
        assert!(bytes <= 4 * seg, "{bytes} bytes held");
        drop(state);
        let reopened =
            ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, seg).unwrap();
        assert_eq!(snap(&reopened), reference(ops));
    }

    /// A consumer that never acks pins its entries — and only those. Compaction
    /// moves them forward so the segments they sat in can go; the log stays
    /// bounded by the live data, and the slow consumer's entries survive every
    /// move and a reopen.
    #[test]
    fn a_slow_consumer_is_compacted_forward_not_left_to_pin_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let seg = 16 << 10;
        let ops = |s: &std::sync::Mutex<ReplicaState>| churn(s, 400, 8, &["q/slow"]);
        let state = std::sync::Mutex::new(
            ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, seg).unwrap(),
        );
        ops(&state);
        let (segments, bytes, live, first) = log_stats(&state);
        // The slow key holds 400 x ~240 B = ~94 KiB live: about 6 segments' worth.
        assert!(first > 1, "compaction let the first segments go");
        assert!(
            bytes <= 2 * live + 3 * seg,
            "{bytes} bytes held for {live} live ({segments} segments)"
        );
        assert_eq!(state.lock().unwrap().entries("q/slow").len(), 400);
        drop(state);
        let reopened =
            ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, seg).unwrap();
        assert_eq!(reopened.entries("q/slow").len(), 400);
        assert_eq!(snap(&reopened), reference(ops));
    }

    /// A batch larger than a whole segment goes into the segment the roll began, right
    /// after its head. It used to roll a second time, into a segment with no head; the
    /// one that held only the head was then dropped as dead, and until the next roll
    /// the log held no format stamp, no fence, no caught-up stamp and no low-water. A
    /// restart in between could not open the store.
    #[test]
    fn a_batch_larger_than_a_segment_keeps_the_head_it_rolled_with() {
        let dir = tempfile::tempdir().unwrap();
        let seg = 16 << 10;
        let group = crate::placement::group_of_key("q/meta");
        let ops = |s: &std::sync::Mutex<ReplicaState>| {
            // What a head restates, written once: a fence, a low-water, a stamp. All
            // that the first segment holds is dead after it.
            assert!(ReplicaState::apply_batch_sharded(
                s,
                0,
                &[
                    (9, ap("q/meta", 1, 1, b"m")),
                    (9, ap("q/meta", 2, 2, b"m")),
                    (9, tr("q/meta", 2))
                ]
            )
            .iter()
            .all(|ok| *ok));
            s.lock()
                .unwrap()
                .mark_groups_current(&[(group, vec![crate::NodeId("n1".into())])]);
            // One batch of three records, each half a segment.
            let big = vec![0x33; 8 << 10];
            let batch: Vec<(Epoch, ReplOp)> =
                (1..=3).map(|o| (9, ap("q/big", o, o, &big))).collect();
            assert!(ReplicaState::apply_batch_sharded(s, 0, &batch)
                .iter()
                .all(|ok| *ok));
        };
        let state = std::sync::Mutex::new(
            ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, seg).unwrap(),
        );
        ops(&state);
        let (_, _, _, first) = log_stats(&state);
        drop(state);
        let reopened = ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, seg)
            .expect("the store opens again");
        assert_eq!(snap(&reopened), reference(ops));
        assert_eq!(reopened.fence_for_key("q/meta"), 9);
        assert_eq!(reopened.watermark("q/meta"), 2);
        assert!(reopened.caught_up_set(group).is_some());
        // Only meaningful if the segment they were written in is gone.
        assert!(first > 1, "the first segment was dropped");
    }

    /// A head longer than a segment is written once for a segment's room of batches,
    /// not once for every batch. A store with a low-water for each of very many keys
    /// has such a head. With the segment sized to its room alone the head filled it,
    /// and every later batch rolled again and restated every low-water.
    #[test]
    fn a_head_longer_than_a_segment_is_not_restated_for_every_batch() {
        let dir = tempfile::tempdir().unwrap();
        let seg = 16 << 10;
        let state = std::sync::Mutex::new(
            ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, seg).unwrap(),
        );
        let apply = |ops: &[(Epoch, ReplOp)]| {
            let taken = ReplicaState::apply_batch_sharded(&state, 0, ops);
            assert!(taken.iter().all(|ok| *ok));
        };
        // A low-water for each of a thousand keys: some forty KiB of head.
        for i in 0..1000 {
            let key = format!("q/drained-{i:04}");
            apply(&[(9, ap(&key, 1, 1, b"m")), (9, tr(&key, 1))]);
        }
        // Where the active segment begins: another value is another roll.
        let active = || {
            let r = state.lock().unwrap();
            let super::super::Shard::Log(l) = &r.dbs[0] else {
                panic!("a log store")
            };
            let l = l.lock().unwrap();
            l.log.segments().last().map(|segment| segment.first)
        };
        // Two hundred small batches, some ten KiB in all: less than a segment's room.
        let mut begun = std::collections::BTreeSet::new();
        for offset in 1..=200 {
            apply(&[(9, ap("q/live", offset, offset, b"a record"))]);
            begun.insert(active());
        }
        assert!(begun.len() <= 2, "{} segments begun", begun.len());
        drop(state);
        let reopened = ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, seg)
            .expect("the store opens again");
        assert_eq!(reopened.entries("q/live").len(), 200);
        assert_eq!(reopened.watermark("q/drained-0999"), 1);
    }

    /// Metadata written once, early — a fence, a caught-up stamp, a low-water —
    /// lives on in every segment head, so dropping the segment it was written
    /// in loses nothing.
    #[test]
    fn metadata_outlives_the_segment_it_was_written_in() {
        let dir = tempfile::tempdir().unwrap();
        let seg = 16 << 10;
        let ops = |s: &std::sync::Mutex<ReplicaState>| {
            assert!(ReplicaState::apply_batch_sharded(
                s,
                0,
                &[
                    (9, ap("q/meta", 1, 1, b"m")),
                    (9, ap("q/meta", 2, 2, b"m")),
                    (9, tr("q/meta", 1))
                ]
            )
            .iter()
            .all(|ok| *ok));
            s.lock().unwrap().mark_groups_current(&[(
                crate::placement::group_of_key("q/meta"),
                vec![crate::NodeId("n1".into())],
            )]);
            churn(s, 300, 8, &[]);
        };
        let state = std::sync::Mutex::new(
            ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, seg).unwrap(),
        );
        ops(&state);
        let (_, _, _, first) = log_stats(&state);
        drop(state);
        let reopened =
            ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, seg).unwrap();
        let expected = reference(ops);
        assert_eq!(snap(&reopened), expected);
        assert_eq!(reopened.fence_for_key("q/meta"), 9);
        assert_eq!(reopened.watermark("q/meta"), 1);
        assert!(reopened
            .caught_up_set(crate::placement::group_of_key("q/meta"))
            .is_some());
        // Only meaningful if the segment holding them really was dropped: the
        // entry at offset 2 is live, so it was compacted forward, not left.
        assert!(first > 1, "the first segment was dropped");
    }

    fn with_shard<T>(
        state: &std::sync::Mutex<ReplicaState>,
        f: impl FnOnce(&mut LogShard) -> T,
    ) -> T {
        let r = state.lock().unwrap();
        let super::super::Shard::Log(l) = &r.dbs[0] else {
            panic!("a log store")
        };
        let mut l = l.lock().unwrap();
        f(&mut l)
    }

    /// A slow consumer whose oldest segment needs compacting. Built through
    /// `apply_batch`, which does not reclaim (only the shard writer's path
    /// does), so the garbage is still there when the test calls `reclaim`.
    fn pinned_log(dir: &Path, seg: u64) -> std::sync::Mutex<ReplicaState> {
        let state = std::sync::Mutex::new(
            ReplicaState::open_store_with(dir, 1, StoreBackend::Log, seg).unwrap(),
        );
        for round in 1..=60u64 {
            let mut b: Vec<(Epoch, ReplOp)> = Vec::new();
            for k in 0..8 {
                let key = format!("q/c{k}");
                b.push((4, ap(&key, round, round, &[0x42; 200])));
                if round > 1 {
                    b.push((4, tr(&key, round - 1)));
                }
            }
            b.push((4, ap("q/slow", round, round, &[0x17; 200])));
            assert!(state.lock().unwrap().apply_batch(&b).iter().all(|ok| *ok));
        }
        with_shard(&state, |l| {
            assert!(
                l.bytes() > 2 * l.live_bytes(),
                "the fixture needs compacting"
            );
            assert!(l.segment_count() > 2);
        });
        state
    }

    /// A compaction whose append fails puts back what it took: the next
    /// reclaim still finds the segment's live entries, moves them, and the
    /// segment goes — the failure costs a retry, not a permanent pin.
    #[test]
    fn a_failed_compaction_append_is_retried_not_a_permanent_pin() {
        let dir = tempfile::tempdir().unwrap();
        let seg = 16 << 10;
        let state = pinned_log(dir.path(), seg);
        let oldest = with_shard(&state, |l| l.log.segments()[0].first);
        let segments = with_shard(&state, |l| l.segment_count());
        let huge = vec![0u8; crate::segment_log::MAX_PAYLOAD + 1];
        // An oversized record fails the append before anything is written.
        let err = with_shard(&state, |l| l.reclaim(|_, _| Some((4, 1, huge.as_slice()))));
        assert!(err.is_err());
        // Before a segment is begun for it, too: refused after the roll, it left a
        // segment with a head and nothing else, one for every time it was tried.
        assert_eq!(
            with_shard(&state, |l| l.segment_count()),
            segments,
            "a segment was begun for a batch the log does not take"
        );
        let r = state.lock().unwrap();
        let values: BTreeMap<(String, Offset), Vec<u8>> = r
            .logs
            .iter()
            .flat_map(|(k, m)| {
                m.iter()
                    .map(move |(o, (_, v))| ((k.clone(), *o), v.clone()))
            })
            .collect();
        drop(r);
        for _ in 0..64 {
            with_shard(&state, |l| {
                l.reclaim(|k, o| {
                    values
                        .get(&(k.to_string(), o))
                        .map(|v| (4, o, v.as_slice()))
                })
                .unwrap()
            });
        }
        let first = with_shard(&state, |l| l.log.segments()[0].first);
        assert!(
            first > oldest,
            "the pinned segment was compacted and dropped after the failure"
        );
    }

    /// The store goes on after a step of its log's file work failed: a segment
    /// that could not be zeroed, a flush that failed, a segment file that could not
    /// be removed. A batch that met one of the first two in its own write is
    /// refused and is taken when it comes again; a removal that failed, and any
    /// fault in the reclamation after a batch, costs no batch. A restart reads back what the
    /// store held: every key's entries, and the low-water of every key, also of
    /// keys whose only truncation was in a segment that has been dropped since,
    /// which a restart has from the heads alone.
    #[test]
    fn a_store_goes_on_after_a_step_of_its_log_failed() {
        use crate::segment_log::fault::{self, Step};
        let dir = tempfile::tempdir().unwrap();
        let seg = 16 << 10;
        let state = pinned_log(dir.path(), seg);
        let _faults = fault::scope();
        let store = |b: &[(Epoch, ReplOp)]| -> bool {
            ReplicaState::apply_batch_sharded(&state, 0, b)
                .iter()
                .all(|ok| *ok)
        };
        // Keys written and truncated once, now: their low-waters are soon in
        // dropped segments only, and in every head.
        for k in 0..20 {
            let key = format!("q/once{k}");
            assert!(store(&[(4, ap(&key, 1, 1, &[0x33; 60])), (4, tr(&key, 1))]));
        }
        let first = with_shard(&state, |l| l.log.segments()[0].first);
        let round = |n: u64| -> Vec<(Epoch, ReplOp)> {
            let mut b = Vec::new();
            for k in 0..8 {
                let key = format!("q/c{k}");
                b.push((4, ap(&key, n, n, &[0x42; 200])));
                b.push((4, tr(&key, n - 1)));
            }
            b
        };
        let mut fired = Vec::new();
        let mut refused = 0;
        for n in 61..=200_u64 {
            // Every segment is made at its roll, on this thread, where the plan is.
            fault::clear();
            fault::no_spare();
            match n % 3 {
                0 => fault::at(Step::Zero, 1),
                1 => fault::at(Step::Flush, 1),
                _ => fault::at(Step::Unlink, 1),
            }
            let b = round(n);
            let taken = store(&b);
            fired.extend(fault::fired());
            if !taken {
                refused += 1;
                fault::clear();
                fault::no_spare();
                assert!(store(&b), "round {n} is refused twice");
            }
        }
        fault::clear();
        for step in [Step::Zero, Step::Flush, Step::Unlink] {
            let times = fired.iter().filter(|f| **f == step).count();
            assert!(times > 0, "no {step:?} failed in the rounds: {fired:?}");
        }
        // A fault in the batch's own write refuses it. One in the reclamation
        // that follows a batch, in a copy forward or its roll, costs no batch.
        let others = fired.iter().filter(|f| **f != Step::Unlink).count();
        assert!(refused > 10 && refused <= others, "{refused} of {others}");
        assert!(
            with_shard(&state, |l| l.log.segments()[0].first) > first,
            "no segment was dropped: the heads were not needed"
        );
        // A key that holds a low-water and no entry is in `logs` for as long as
        // the process lives, and after a restart only if a record of it is still
        // in a segment: the same key either way, so empty ones are left out.
        let held = |r: &ReplicaState| {
            let entries: BTreeMap<_, _> = r
                .logs
                .iter()
                .filter(|(_, entries)| !entries.is_empty())
                .map(|(key, entries)| (key.clone(), entries.clone()))
                .collect();
            (entries, r.truncated.clone())
        };
        let want = held(&state.lock().unwrap());
        assert_eq!(want.1.get("q/once7"), Some(&1));
        assert_eq!(want.0.get("q/slow").map(BTreeMap::len), Some(60));
        drop(state);
        let again = ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, seg).unwrap();
        assert_eq!(held(&again), want);
    }

    /// A store that is opened tells its log how long its head is, and the segment
    /// the log prepares ahead has room for it: the first roll after a start takes
    /// that segment. Untold, the log prepares one without room for a head.
    #[test]
    fn a_store_that_is_opened_has_its_next_segment_prepared_for_its_head() {
        let dir = tempfile::tempdir().unwrap();
        let seg = 16 << 10;
        let state = std::sync::Mutex::new(
            ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, seg).unwrap(),
        );
        // A hundred keys with a low-water each: a head of some kilobytes.
        for k in 0..100 {
            let key = format!("q/c{k}");
            let b = [(4, ap(&key, 1, 1, &[0x42; 60])), (4, tr(&key, 1))];
            assert!(state.lock().unwrap().apply_batch(&b).iter().all(|ok| *ok));
        }
        drop(state);
        let state = std::sync::Mutex::new(
            ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, seg).unwrap(),
        );
        let (told, segments) = with_shard(&state, |l| {
            let head = l.head();
            let head: Vec<(u8, &[u8])> = head.iter().map(|(k, p)| (*k, p.as_slice())).collect();
            (SegmentLog::encoded_len(&head), l.segment_count())
        });
        assert!(told > 2048, "a head of {told} bytes");
        // Until the log rolls. Each batch adds a key with a low-water, so the head
        // at the roll is not the one that was told, and a segment made at the roll
        // would not have the prepared one's length.
        let mut n = 0;
        while with_shard(&state, |l| l.segment_count()) == segments {
            n += 1;
            assert!(n < 1000, "the log never rolled");
            let key = format!("q/late{n}");
            let b = [(4, ap(&key, 1, 1, &[0x17; 200])), (4, tr(&key, 1))];
            assert!(state.lock().unwrap().apply_batch(&b).iter().all(|ok| *ok));
        }
        let rolled = with_shard(&state, |l| {
            let last = l.log.segments().last().unwrap().path.clone();
            std::fs::metadata(last).unwrap().len()
        });
        assert_eq!(rolled, seg + told, "the prepared segment was not taken");
    }

    /// An entry tracked as live that the state no longer holds is dead, not a
    /// reason to keep its segment forever.
    #[test]
    fn a_tracked_entry_the_state_lacks_does_not_wedge_reclamation() {
        let dir = tempfile::tempdir().unwrap();
        let state = pinned_log(dir.path(), 16 << 10);
        let oldest = with_shard(&state, |l| l.log.segments()[0].first);
        for _ in 0..64 {
            with_shard(&state, |l| l.reclaim(|_, _| None).unwrap());
        }
        let first = with_shard(&state, |l| l.log.segments()[0].first);
        assert!(
            first > oldest,
            "the orphans were untracked and the segment dropped"
        );
    }

    /// One reclaim call examines at most `COMPACT_EXAMINE_MAX` queued entries,
    /// however many acked entries sit ahead of the live one.
    #[test]
    fn one_reclaim_examines_a_bounded_number_of_entries() {
        let dir = tempfile::tempdir().unwrap();
        let state = std::sync::Mutex::new(
            ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, 4 << 20).unwrap(),
        );
        // Built through `apply_batch`, which does not reclaim: the oldest
        // segment ends up as thousands of acked entries and one live one, and
        // the log far above twice its live bytes.
        let n = COMPACT_EXAMINE_MAX as u64 * 2;
        let apply = |b: &[(Epoch, ReplOp)]| {
            assert!(state.lock().unwrap().apply_batch(b).iter().all(|ok| *ok));
        };
        apply(
            &(1..=n)
                .map(|o| (4, ap("q/many", o, o, b"x")))
                .collect::<Vec<_>>(),
        );
        apply(&[(4, tr("q/many", n - 1))]);
        let big = vec![0x33u8; 64 << 10];
        apply(
            &(1..=80)
                .map(|o| (4, ap("q/big", o, o, &big)))
                .collect::<Vec<_>>(),
        );
        apply(&[(4, tr("q/big", 79))]);
        let queued = |state: &std::sync::Mutex<ReplicaState>| {
            with_shard(state, |l| {
                let oldest = l.log.segments()[0].first;
                l.appended.get(&oldest).map_or(0, VecDeque::len)
            })
        };
        with_shard(&state, |l| {
            assert!(
                l.segment_count() >= 2 && l.bytes() > 2 * l.live_bytes(),
                "the fixture needs compacting"
            );
        });
        let before = queued(&state);
        assert!(
            before > COMPACT_EXAMINE_MAX,
            "the fixture queues more than one call's worth: {before}"
        );
        with_shard(&state, |l| l.reclaim(|_, _| None).unwrap());
        let after = queued(&state);
        assert!(
            after > 0 && before - after <= COMPACT_EXAMINE_MAX,
            "examined {} in one call",
            before - after
        );
    }

    #[test]
    fn a_foreign_format_or_shard_count_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        drop(ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, 4096).unwrap());
        let (mut log, _) =
            SegmentLog::open(shard_dir(dir.path(), 0), 4096, |_, _, _| Ok(())).unwrap();
        let (k, p) = Rec::Format {
            version: 99,
            shards: 1,
        }
        .encode();
        log.append(&[(k, &p)]).unwrap();
        drop(log);
        let err =
            ReplicaState::open_store_with(dir.path(), 1, StoreBackend::Log, 4096).unwrap_err();
        assert!(err.to_string().contains("format 99"), "{err}");
    }

    /// A crash after shard 0's directory and empty segment were created, and
    /// before its format stamp: that store never existed, and a multi-shard
    /// reopen must create it whole — not refuse it as a store that lost shards.
    #[test]
    fn an_unstamped_shard_zero_is_a_fresh_store_not_a_lost_one() {
        let dir = tempfile::tempdir().unwrap();
        drop(SegmentLog::open(shard_dir(dir.path(), 0), 4096, |_, _, _| Ok(())).unwrap());
        assert!(shard_dir(dir.path(), 0).exists());
        let r = ReplicaState::open_store_with(dir.path(), 4, StoreBackend::Log, 4096).unwrap();
        assert_eq!(r.shard_count(), 4);
        drop(r);
        // …and now it IS committed: a missing shard is lost data.
        std::fs::remove_dir_all(shard_dir(dir.path(), 2)).unwrap();
        let err =
            ReplicaState::open_store_with(dir.path(), 4, StoreBackend::Log, 4096).unwrap_err();
        assert!(err.to_string().contains("is missing"), "{err}");
    }

    #[test]
    fn records_round_trip() {
        let recs = [
            Rec::Format {
                version: 1,
                shards: 4,
            },
            Rec::Append {
                key: "q/ünïcode",
                offset: 9,
                epoch: 3,
                seq: 2,
                record: b"",
            },
            Rec::Append {
                key: "q/b",
                offset: u64::MAX,
                epoch: 1,
                seq: 0,
                record: b"payload",
            },
            Rec::Truncate {
                key: "q/b",
                up_to: 4,
                low_water: 7,
            },
            Rec::Remove { key: "q/b" },
            Rec::Fence {
                group: 255,
                epoch: 17,
            },
            Rec::Caught {
                group: 1,
                members: vec!["n1".into(), "n-2".into()],
            },
            Rec::Caught {
                group: 2,
                members: vec![],
            },
        ];
        for rec in recs {
            let (kind, payload) = rec.encode();
            assert_eq!(decode(kind, &payload).unwrap(), rec);
        }
        assert!(
            decode(K_APPEND, &[0u8; 5]).is_err(),
            "a short record is an error, not a guess"
        );
        assert!(decode(42, b"").is_err());
    }
}
