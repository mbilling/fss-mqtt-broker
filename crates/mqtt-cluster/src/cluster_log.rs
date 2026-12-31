//! Epoch-fenced, quorum-replicated [`ReplicatedLog`] — the durable backend's core
//! ([ADR 0006](../../../docs/adr/0006-consensus-and-replication.md) §1, workstream
//! E step 3).
//!
//! ADR 0006 scopes consensus to the *ownership lease* (rare, low-traffic — managed
//! by openraft, workstream E step 3b). The per-session append-log itself is **not**
//! pushed through per-entry consensus; the lease-holder replicates it by
//! **epoch-fenced quorum-append** — one quorum round-trip per append, never a leader
//! election per entry. That is what this module implements, and it is *our* code on
//! top of the engine's leadership term, not the engine's.
//!
//! It is sans-I/O: the leader ([`ClusterLog`]) talks to replicas only through the
//! [`ReplicaTransport`] seam, and the follower side ([`ReplicaState`]) is a pure
//! apply function. Tests drive a deterministic in-memory transport with injectable
//! reachability (the SWIM-sim discipline), so the durability contract is pinned
//! without a network. Step 3b supplies the real transport over the mTLS peer mesh.
//!
//! ## Durability contract (what the tests pin)
//!
//! - [`append`](ClusterLog::append) returns `Ok(offset)` **only** once the record is
//!   durable on a quorum (leader + enough followers). At R=3 / quorum=2 it survives
//!   one replica loss; below quorum it returns [`ReplError::NoQuorum`] and the
//!   producer's QoS≥1 PUBACK must not be released.
//! - A superseded lease-holder is **fenced**: followers that moved to a newer epoch
//!   reject its appends, so it cannot reach quorum and cannot diverge the log.
//! - A failed append does **not** advance the commit watermark; the next append
//!   retries at the same offset (no committed holes). Any minority-stored orphan is
//!   reconciled at takeover (workstream F).
//! - [`truncate`](ClusterLog::truncate) is local-first and lazy — propagated
//!   best-effort, never gated on a cross-node round-trip.

use crate::lease::{Epoch, OwnershipLease};
use crate::lease_raft::GroupId;
use crate::placement::group_of_key;
use crate::NodeId;
use async_trait::async_trait;
use mqtt_storage::repl::{DurabilityTier, LogEntry, PendingAppend, ReplError, ReplicatedLog};
use mqtt_storage::Offset;
use redb::{Database, Durability, ReadableTable, TableDefinition};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included};
use std::path::Path;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

pub mod replica_log;

/// Which engine holds the replica store (ADR 0078): the redb tables, or the
/// append-only segment log. Chosen by `MQTTD_REPLICA_STORE`; `Redb` until the
/// log's evidence (ADR 0078 §6) flips the default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StoreBackend {
    /// `replicas.redb` (or its shards): a copy-on-write B-tree per file.
    #[default]
    Redb,
    /// `replicas-log/shard-<k>/`: an append-only segment log per shard.
    Log,
}

impl StoreBackend {
    /// The store a node opens when `MQTTD_REPLICA_STORE` is unset (ADR 0078, the
    /// 1.3.0 default): the segment log for a FRESH data dir, and whatever a data dir
    /// already holds otherwise. An existing redb store is KEPT, not imported, so an
    /// upgrade from 1.2 changes nothing on disk and stays rollback-safe; setting
    /// `MQTTD_REPLICA_STORE=log` migrates it, once. Returns the choice and why.
    #[must_use]
    pub fn for_data_dir(dir: Option<&Path>) -> (Self, &'static str) {
        match dir {
            None => (Self::Log, "no data dir: the replica store is in memory"),
            Some(d) if d.join(replica_log::LOG_DIR).exists() => {
                (Self::Log, "the data dir holds a segment-log store")
            }
            Some(d) if !ReplicaState::redb_is_fresh(d) => (
                Self::Redb,
                "the data dir holds a redb store, which is kept; set MQTTD_REPLICA_STORE=log \
                 to import it into the segment log (once; there is no conversion back)",
            ),
            Some(_) => (Self::Log, "a fresh data dir: the segment log (ADR 0078)"),
        }
    }
}

impl std::str::FromStr for StoreBackend {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "redb" => Ok(Self::Redb),
            "log" => Ok(Self::Log),
            other => Err(format!(
                "{other:?} is not a replica store: use `redb` or `log`"
            )),
        }
    }
}

/// One shard of the replica store: a redb file, or a segment log. Cloned out
/// of the state lock so its commit runs unlocked (ADR 0076 T2); a log is behind
/// its own mutex only because the type must be shareable — each shard has ONE
/// writer, so it is never contended.
#[derive(Debug, Clone)]
enum Shard {
    Redb(Arc<Database>),
    Log(Arc<std::sync::Mutex<replica_log::LogShard>>),
}

/// Whether follower replication overlaps the leader's own write, from
/// `MQTTD_REPLICATION_OVERLAP=1`. Read once.
///
/// **Default off.** Without it a durable append waits for the leader's barrier
/// and THEN a follower's, two barriers in series; the local fsync sweep behind
/// `mqttd_durable_stage_seconds` measured `local_durable` and `quorum` as near
/// equal halves of the store wait. Overlapping them changes no ack rule (the
/// local outcome is still awaited and counted exactly as before) and reaches no
/// replica state the serial path cannot: a follower already holds entries the
/// owner never made durable whenever the local write fails and the fan-out
/// proceeds. Whether it pays is a measurement; until then it stays off.
fn overlap_replication() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| {
        let on = std::env::var("MQTTD_REPLICATION_OVERLAP").is_ok_and(|v| v.trim() == "1");
        if on {
            tracing::warn!(
                "MQTTD_REPLICATION_OVERLAP engages the EXPERIMENTAL overlapped replication: \
                 follower deliveries start before the leader's own write is durable"
            );
        }
        on
    })
}

/// One queued durable write for the node-wide writer task (ADR 0027 follower
/// half, ADR 0071 owner half): the op at its epoch, plus where to send whether
/// it was durably applied (accepted / not fenced).
pub type DurableWrite = (Epoch, ReplOp, WriteReply);

/// Where the writer sends a [`DurableWrite`]'s verdict.
#[derive(Debug)]
pub enum WriteReply {
    /// To a task awaiting it: the owner's local ack, and [`DurablePlane::handle`].
    ///
    /// [`DurablePlane::handle`]: crate::durable_plane::DurablePlane::handle
    Oneshot(oneshot::Sender<bool>),
    /// Straight onto the peer link a follower's `Replicate` arrived on, as its
    /// `ReplicateAck`. No task waits in between: a task spawned per replicated op
    /// to await a oneshot and forward the answer was a spawn plus three wake-ups
    /// per op, on a path that carries every durable message twice per node.
    Ack {
        /// The link's control lane; dead if the link has since dropped, and then
        /// the owner's RPC timeout is the designed recovery.
        lane: mpsc::WeakUnboundedSender<crate::peer::PeerMessage>,
        /// The `Replicate` being answered.
        req_id: u64,
        /// When the `Replicate` arrived, for the `replica_apply` stage.
        received: std::time::Instant,
    },
}

impl WriteReply {
    /// Deliver the verdict. A receiver that has gone is not an error: the op's
    /// durability is decided either way, and the requester times out.
    pub fn send(self, accepted: bool) {
        match self {
            Self::Oneshot(tx) => {
                let _ = tx.send(accepted);
            }
            Self::Ack {
                lane,
                req_id,
                received,
            } => {
                crate::stage_timing::record(
                    crate::stage_timing::Stage::ReplicaApply,
                    received.elapsed(),
                );
                if let Some(lane) = lane.upgrade() {
                    let _ = lane.send(crate::peer::PeerMessage::ReplicateAck {
                        req_id,
                        accepted,
                        queued: crate::peer::Queued::sampled(),
                    });
                }
            }
        }
    }
}

impl From<oneshot::Sender<bool>> for WriteReply {
    fn from(tx: oneshot::Sender<bool>) -> Self {
        Self::Oneshot(tx)
    }
}

/// A replication operation the lease-holder ships to a replica. Carried with the
/// holder's [`Epoch`] so the replica can fence a stale holder.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ReplOp {
    /// Store `record` at the leader-assigned `offset` in `key`'s log.
    Append {
        /// The log this entry belongs to.
        key: String,
        /// The leader-assigned offset.
        offset: Offset,
        /// The leader's per-key **write attempt** counter (ADR 0042 T7). Strictly
        /// increasing per append call within an owner generation, so two attempts
        /// that reused one offset (a failed quorum, then the next append) are
        /// ordered: a replica keeps the higher `(epoch, seq)` version of an
        /// offset, and the recovery merge resolves cross-replica conflicts the
        /// same way — divergence at an acked offset cannot survive.
        seq: u64,
        /// The opaque record bytes.
        record: Vec<u8>,
    },
    /// Drop `key`'s entries with offset `<= up_to`.
    Truncate {
        /// The log to truncate.
        key: String,
        /// Inclusive high offset to drop up to.
        up_to: Offset,
    },
    /// Drop `key`'s log entirely.
    Remove {
        /// The log to remove.
        key: String,
    },
}

/// The replica store's on-disk layout version (ADR 0038 T2). v1 includes the
/// per-group fence rows (ADR 0037 P4).
/// Reset to 1 with the postcard codec succession (ADR 0052): nothing is released,
/// so the pre-release version history (v2 app-props rows, v3 `(epoch, seq)` entry
/// prefixes) was retired rather than extended — v1 now means "all of the above,
/// with postcard-encoded property blobs", and the incremental bump history starts
/// at 1.0.0. A file stamped with a retired pre-release version fails closed at
/// the gate (wipe-and-rejoin).
pub const R_SCHEMA_VERSION: u32 = 1;

/// In-place migrations for `replicas.redb` (ADR 0058). Empty by design at 1.0 — the first
/// post-1.0 schema bump lands its `MigrationStep` here in the same PR, or the coverage
/// test fails.
const R_MIGRATIONS: &[mqtt_storage::schema::MigrationStep] = &[];
/// Oldest `replicas.redb` version the contract migrates from (ADR 0058). Pinned to the
/// layout the v1.0.0 tag shipped — a literal, not [`R_SCHEMA_VERSION`], so a version
/// raise without its `MigrationStep` fails the coverage test rather than moving the
/// floor with the ceiling. Raised only when a release retires migrations (ADR 0039).
#[cfg(test)]
const R_MIGRATE_FLOOR: u32 = 1;

const R_ENTRIES: TableDefinition<&[u8], &[u8]> = TableDefinition::new("replica_entries");
const R_META: TableDefinition<&str, u64> = TableDefinition::new("replica_meta");
/// Per logical key, the highest truncation low-water this replica has applied (ADR 0018
/// phase 3b): entries at or below it are already-acked, so a recovery must not resurrect
/// them from a stale replica that missed the truncation.
const R_TRUNC: TableDefinition<&str, u64> = TableDefinition::new("replica_trunc");
/// `R_META` key prefix for a placement group's fence row (`fence/<group>`). The fence
/// is **per group**: lease epochs are minted from one globally-monotonic counter, so
/// two healthy groups hold different epochs at all times — a single cross-group fence
/// would let whichever group carries the highest epoch permanently fence out every
/// other group's (perfectly current) lease-holder on this replica.
const R_FENCE_PREFIX: &str = "fence/";
/// Per placement group, the replica set this node was last **caught up** against —
/// the durable caught-up watermark of [ADR 0043](../../../docs/adr/0043-elastic-cluster-resize.md)
/// P1. Key: the group id (decimal string); value: the set's node ids, `\n`-joined.
/// A node whose stored set differs from the current one answers recovery reads as
/// **incomplete** (its copy may predate history written under another set), so a
/// hollow joiner can never anchor a recovery merge — and a restart mid-catch-up
/// reopens exactly the stamps it had, resuming (never faking) the back-fill.
/// Additive table: a pre-P1 binary opening this file simply never reads it.
const R_CAUGHT: TableDefinition<&str, &[u8]> = TableDefinition::new("replica_caught_up");

/// Per placement group, the replica set this node last completed catch-up against.
type CaughtUp = BTreeMap<GroupId, std::collections::BTreeSet<NodeId>>;

/// Serialize a caught-up set row: sorted node ids, `\n`-joined.
fn r_caught_value(set: &std::collections::BTreeSet<NodeId>) -> Vec<u8> {
    set.iter()
        .map(|n| n.0.as_str())
        .collect::<Vec<_>>()
        .join("\n")
        .into_bytes()
}

/// A replica's stored entries: per logical key, offset → the entry's writing
/// `(epoch, seq)` tags (ADR 0042 T7) and record bytes.
type ReplicaLogs = BTreeMap<String, BTreeMap<Offset, ((Epoch, u64), Vec<u8>)>>;

/// Encode an entry row's value: `epoch_be ++ seq_be ++ record` (schema v3).
fn r_entry_value(epoch: Epoch, seq: u64, record: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(16 + record.len());
    out.extend_from_slice(&epoch.to_be_bytes());
    out.extend_from_slice(&seq.to_be_bytes());
    out.extend_from_slice(record);
    out
}

/// Decode an entry row's value into `((epoch, seq), record)`. A short row (a
/// corrupt write) decodes as tag zero with the raw bytes, never a panic.
fn r_decode_value(v: &[u8]) -> ((Epoch, u64), Vec<u8>) {
    if v.len() < 16 {
        return ((0, 0), v.to_vec());
    }
    let epoch = Epoch::from_be_bytes(v[..8].try_into().expect("checked length"));
    let seq = u64::from_be_bytes(v[8..16].try_into().expect("checked length"));
    ((epoch, seq), v[16..].to_vec())
}

/// Per placement group, the highest leadership epoch this replica has acknowledged.
type Fences = BTreeMap<GroupId, Epoch>;

/// The state recovered from a persistent replica's tables.
#[derive(Debug)]
struct Loaded {
    fences: Fences,
    logs: ReplicaLogs,
    truncated: BTreeMap<String, Offset>,
    caught_up: CaughtUp,
}

/// The logical key an op addresses (every op carries exactly one).
#[must_use]
pub fn op_key(op: &ReplOp) -> &str {
    match op {
        ReplOp::Append { key, .. } | ReplOp::Truncate { key, .. } | ReplOp::Remove { key } => key,
    }
}

/// Map a `redb` error into the storage backend error.
fn rdb<E: std::fmt::Display>(e: E) -> ReplError {
    ReplError::Backend(e.to_string())
}

/// Encode a replica entry key: `len(key) ++ key ++ offset_be` (range-scannable per key).
fn r_entry_key(key: &str, offset: Offset) -> Vec<u8> {
    let kb = key.as_bytes();
    let mut out = Vec::with_capacity(4 + kb.len() + 8);
    out.extend_from_slice(&(u32::try_from(kb.len()).unwrap_or(u32::MAX)).to_be_bytes());
    out.extend_from_slice(kb);
    out.extend_from_slice(&offset.to_be_bytes());
    out
}

/// Delete a logical key's entries in the inclusive offset range `[lo, hi]`.
fn delete_entry_range(
    entries: &mut redb::Table<'_, &[u8], &[u8]>,
    key: &str,
    lo: Offset,
    hi: Offset,
) -> Result<(), ReplError> {
    let lo_k = r_entry_key(key, lo);
    let hi_k = r_entry_key(key, hi);
    let doomed: Vec<Vec<u8>> = entries
        .range(lo_k.as_slice()..=hi_k.as_slice())
        .map_err(rdb)?
        .map(|item| item.map(|(k, _)| k.value().to_vec()))
        .collect::<Result<_, _>>()
        .map_err(rdb)?;
    for k in doomed {
        entries.remove(k.as_slice()).map_err(rdb)?;
    }
    Ok(())
}

/// Drop every entry of an offset-keyed map at or below `up_to`.
///
/// Truncation removes a PREFIX, so this pops from the front — O(dropped · log n).
/// `retain` walked the whole map on every truncate, and the whole map is the
/// key's live backlog: 15–17% of the durable writer's time at ~170 live entries
/// per key (#568).
fn drop_through<V>(map: &mut BTreeMap<Offset, V>, up_to: Offset) {
    while let Some(first) = map.first_entry() {
        if *first.key() > up_to {
            break;
        }
        first.remove();
    }
}

/// Decode `(key, offset)` from a replica entry key.
fn r_decode_key(bytes: &[u8]) -> (String, Offset) {
    let len = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
    let key = String::from_utf8_lossy(&bytes[4..4 + len]).into_owned();
    let mut o = [0u8; 8];
    o.copy_from_slice(&bytes[4 + len..]);
    (key, Offset::from_be_bytes(o))
}

/// What a copy of a group is ([`ReplicaState::facts`]): what a reader judges it by.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CopyFacts {
    /// Whether the store has its fences from the lease state and has kept its rows
    /// since ([`ReplicaState::filled`]).
    pub filled: bool,
    /// The epoch from which the copy stands ([`ReplicaState::start_of`]).
    pub start: Epoch,
    /// The set the copy's caught-up stamp names; empty without one.
    pub stamp: BTreeSet<NodeId>,
}

/// One page of a group's keys on a copy ([`ReplicaState::group_keys_page`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KeysPage {
    /// The page's keys, in key order.
    pub keys: Vec<String>,
    /// Where the next page starts, to pass as its `after`. `None`: the group has no
    /// more.
    pub next: Option<String>,
}

/// The keys a copy holds of a group, with what the copy is
/// ([`ReplicaTransport::list_group`]): for a reader that judges copies by their facts
/// (ADR 0094 D4), as a [`VouchedRead`] is for one key.
///
/// It is no snapshot. A key that comes to be at or before a page's cursor while the
/// listing runs is not in it, and the facts do not show that. Whoever lists a copy
/// fences it first, so that nothing of an earlier epoch can still land on it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GroupListing {
    /// Every key the copy holds of the group with an entry or a truncation mark above
    /// 0, in key order.
    pub keys: Vec<String>,
    /// What the copy is, taken at its least over the listing's pages.
    pub facts: CopyFacts,
}

impl CopyFacts {
    /// What two pages of one read say of a copy, taken at its least: filled only if
    /// both said so, the higher start, and a stamp only if both named the same set.
    /// A copy that changed between two pages vouches for no more than it did at
    /// either.
    #[must_use]
    pub fn least(self, later: Self) -> Self {
        Self {
            filled: self.filled && later.filled,
            start: self.start.max(later.start),
            stamp: if self.stamp == later.stamp {
                later.stamp
            } else {
                BTreeSet::default()
            },
        }
    }
}

/// The follower side of replication: a replica's stored copy plus its fence epochs.
///
/// [`apply`](ReplicaState::apply) is the entire follower protocol. The in-memory `logs`
/// map and `fences` are the source of truth for reads; when opened with
/// [`open`](ReplicaState::open) (ADR 0018 phase 3) every accepted `apply` is also
/// **write-through fsync'd** to a `redb` database (persist-before-mutate), so the
/// follower's committed copy survives a restart — what a clustered durable session needs
/// to survive a *full-cluster* restart, not only a single-node failure.
///
/// The fence is **per placement group** (the group derived from the op's key): an
/// epoch is a *group's* leadership term, and terms from one shared, globally-monotonic
/// counter mean two healthy groups always hold different epochs — fencing across
/// groups would reject a current lease-holder because an unrelated group is newer.
#[derive(Debug, Default)]
pub struct ReplicaState {
    fences: Fences,
    /// The fences as they stand ON DISK. A commit writes only the groups whose
    /// fence moved past this, rather than every touched group's row on every
    /// commit — the fence changes once per leadership term and was rewritten on
    /// every batch (3.5–11% of commit time, #568). Kept apart from `fences`
    /// because the in-memory fence may lead the disk: a batch of nothing but
    /// superseded attempts advances `fences` without persisting, and comparing
    /// against `fences` would then never write that epoch — after a restart the
    /// replica would accept ops its pre-crash self had fenced (ADR 0042).
    persisted_fences: Fences,
    logs: ReplicaLogs,
    /// Per-key truncation low-water (ADR 0018 phase 3b): the highest acked offset this
    /// replica knows was dropped. Propagated on recovery so a stale replica cannot
    /// resurrect a truncated prefix.
    truncated: BTreeMap<String, Offset>,
    /// Per group, the replica set this node last completed catch-up against —
    /// the durable caught-up watermark (ADR 0043 P1). See [`R_CAUGHT`].
    caught_up: CaughtUp,
    /// The store's files, one per shard (ADR 0076 T2). Empty for the in-memory
    /// default; exactly one entry for a single-file store (every store written
    /// before T2, and every store an operator pinned to K=1).
    ///
    /// A shard owns whole placement groups — [`shard_of_group`] — and every
    /// row in every table is group-derived (`fence/<group>`, the caught-up
    /// row, and the entry/trunc rows via [`group_of_key`]), so the K files
    /// partition the store with no row belonging to two of them. That is what
    /// makes the split pure-performance: per-shard FIFO is per-group FIFO.
    dbs: Vec<Shard>,
    /// Held shared by a batch from its decision to its apply
    /// ([`apply_batch_sharded`](Self::apply_batch_sharded) lets go of the state lock in
    /// between), and alone by whatever writes from outside the shard writers
    /// ([`alone`](Self::alone)): the factor change's raise of the fences and the
    /// collection's delete of a copy. Such a write waits for the batches under way, and
    /// none is decided while it runs.
    gate: Arc<std::sync::RwLock<()>>,
    /// Per group, the keys this copy holds a row for: entries, or a truncation mark,
    /// also a mark of 0. `None` until a group is first listed
    /// ([`keys_of_group`](Self::keys_of_group)); from then on every apply keeps it. A
    /// copy that never lists a group pays one branch an op. One that has pays, an op,
    /// the key's hash and a lookup, and holds every key's text a second time.
    by_group: Option<BTreeMap<GroupId, BTreeSet<String>>>,
    /// Whether a listing, a carry or a purge read `by_group` since it was last asked
    /// ([`drop_group_index_if_unused`](Self::drop_group_index_if_unused)).
    index_used: bool,
    /// Per group, how many keys this copy holds: an entry, or a truncation mark above
    /// 0 ([`holds_key`](Self::holds_key)). A group without one has no entry. `None`
    /// until [`count_rows`](Self::count_rows); from then on every apply keeps it, for
    /// two lookups of the op's key. A store that never counts pays one branch an op.
    /// What asks whether a copy holds anything of a group, for every group at every
    /// pass and at a first write of an epoch, reads a number and builds no index
    /// (ADR 0094 D4).
    counts: Option<BTreeMap<GroupId, usize>>,
    /// How often this copy was emptied of each group since the store was opened
    /// ([`purge_group`](Self::purge_group)), a section counting as one. In memory
    /// only: what decided on a caught-up stamp before a purge and lays it after
    /// compares the two readings ([`purges_of`](Self::purges_of)).
    purged: BTreeMap<GroupId, u64>,
    /// How many of those wrote something: cleared a stamp, raised a start, removed a
    /// key ([`purges`](Self::purges)).
    purges_stored: u64,
    /// Set once the store was found [filled](Self::filled). A fence row is written
    /// and never taken away, so a store that is filled stays so for this value's
    /// life, and the question, which every read that carries the copy's facts asks,
    /// is 513 lookups only until then.
    known_filled: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
thread_local! {
    /// Run once by the next [`ReplicaState::apply_batch_sharded`] on this thread, after
    /// it has decided and before it writes: where a test puts what happens meanwhile.
    static AFTER_DECIDE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Which shard owns `group` (ADR 0076 T2).
///
/// [`GroupId`] is already a uniform hash output in `0..NUM_GROUPS`, so the
/// modulo needs no re-hashing — and being derived from the group (never from
/// the key directly) is what keeps the fence, the caught-up stamp and the
/// entries of one group in one file. Stated once here so the router and the
/// writer can never disagree, the same argument [`group_of_key`] makes.
#[must_use]
pub fn shard_of_group(group: GroupId, shards: usize) -> usize {
    if shards <= 1 {
        return 0;
    }
    usize::try_from(group % shards as u64).unwrap_or(0)
}

/// The `schema_meta` fact recording how many files this store was created with
/// (ADR 0076 T2). Absent means one — which is exactly what every store written
/// before T2 reads as, and why an upgrade never reshards.
pub const R_SHARD_COUNT_FACT: &str = "shard_count";

/// The upper bound on K. The device's measured parallel-barrier headroom is the
/// calibration input, but the bound is a property of the design: past a handful
/// of files the per-shard batches get too shallow to amortize their own barrier,
/// and every shard is another open redb handle to release at shutdown.
pub const R_MAX_SHARDS: usize = 8;

// A group's start row is numbered 840 above the group ([`ReplicaState::start_of`]) and
// has to lie in the group's own file, whatever the number of files.
const _: () = {
    let mut files = 1;
    while files <= R_MAX_SHARDS {
        assert!(840 % files == 0);
        files += 1;
    }
};

/// A shard's file name within the data dir. Shard 0 of a **sharded** store is
/// `replicas.0.redb`; a single-file store is `replicas.redb` and keeps that name
/// forever (no rename on upgrade — the file an operator backed up is the file
/// the next boot opens).
#[must_use]
pub fn shard_file_name(shard: usize) -> String {
    format!("replicas.{shard}.redb")
}

/// The legacy single-file store's name.
pub const R_LEGACY_FILE: &str = "replicas.redb";

/// One shard's share of a batch: what to persist, and the bookkeeping needed to
/// finish the batch once the (unlocked) commit answers.
///
/// Borrows the ops from the caller's batch — the batch outlives every phase, and
/// a durable record is the message payload itself, so copying one per op would
/// put a memcpy of the whole batch on the hot path to save nothing.
#[derive(Debug, Default)]
struct ShardPlan<'a> {
    /// Fences this sub-batch advances, per group (all groups on this shard).
    advanced: Fences,
    /// The ops to persist.
    ops: Vec<(Epoch, &'a ReplOp)>,
    /// The per-key truncation low-water each `Truncate` op must write, computed
    /// under the lock so the commit itself needs no state access.
    watermarks: BTreeMap<String, Offset>,
}

/// What a node's lease state says of the node in a group, asked while a batch is
/// decided ([`ReplicaState::apply_batch_gated`]).
pub type CustodyGate<'a> = &'a (dyn Fn(GroupId) -> crate::custody::Custody + Sync);

/// What became of a batch that was put to the custody rules
/// ([`ReplicaState::apply_batch_gated`]).
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Gated {
    /// Op by op, whether the copy took it.
    pub accepted: Vec<bool>,
    /// The groups whose copy has to be emptied before it takes what was refused.
    pub empty: BTreeSet<GroupId>,
    /// How many ops the custody rules refused, by why ([`Gated::WHY`]).
    pub refused: [u64; 5],
}

impl Gated {
    /// What each count of [`refused`](Self::refused) is for: an epoch ahead of this
    /// node's lease state; below the first epoch that names the node; an append at
    /// an epoch whose set does not name it; rows held by a newcomer until the
    /// group's first seal; a copy that is emptied first.
    pub const WHY: [&'static str; 5] = [
        "ahead of the lease state",
        "below the naming epoch",
        "not named at the epoch",
        "held until the seal",
        "being emptied",
    ];
}

/// What phase 1 of a sharded batch decided, under the state lock.
struct Decided<'a> {
    gated: Gated,
    /// Ops that are late duplicates of a superseded attempt: accepted, not applied.
    superseded: Vec<bool>,
    advanced: Fences,
    plan: ShardPlan<'a>,
    db: Option<Shard>,
}

impl ReplicaState {
    /// A fresh, empty **in-memory** replica (non-persistent).
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Open (creating if absent) a **persistent** replica at `path`, recovering its
    /// fence and stored entries from disk.
    ///
    /// # Errors
    /// [`ReplError::Backend`] if the database cannot be opened or its contents decoded.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ReplError> {
        let db = Self::open_one(path.as_ref(), None)?;
        let mut state = Self {
            dbs: vec![Shard::Redb(Arc::new(db))],
            gate: Arc::default(),
            ..Self::default()
        };
        state.load_all()?;
        Ok(state)
    }

    /// Open (creating if absent) the replica store under `dir`, sharded per
    /// ADR 0076 T2.
    ///
    /// The layout is decided by what is already on disk, never by the argument:
    ///
    /// - a `replicas.redb` present ⇒ **K = 1 on that exact file**, forever. An
    ///   upgrade never reshards: resharding moves committed data, and doing it
    ///   implicitly under an operator who only changed binaries is the silent
    ///   migration this ADR refuses.
    /// - `replicas.0.redb` present ⇒ K is read from its committed
    ///   `shard_count` fact and every shard `0..K` must be present; a missing
    ///   one is data loss, not a layout to guess at, so the open fails closed.
    /// - nothing present ⇒ a **fresh** store: `shards` files are created and K
    ///   is committed into every one of them.
    ///
    /// `shards` is therefore only ever the *calibration input for a fresh
    /// store*, clamped to `1..=`[`R_MAX_SHARDS`].
    ///
    /// # Errors
    /// [`ReplError::Backend`] if a shard cannot be opened, its schema gate
    /// refuses, its committed shard count disagrees, or a shard file is missing.
    pub fn open_sharded(dir: impl AsRef<Path>, shards: usize) -> Result<Self, ReplError> {
        let dir = dir.as_ref();
        let legacy = dir.join(R_LEGACY_FILE);
        if legacy.exists() {
            return Self::open(legacy);
        }
        let first = dir.join(shard_file_name(0));
        // Snapshot BEFORE anything is created: opening shard 0 below makes
        // `first` exist, and a fresh store would then look like a committed one
        // missing every other shard.
        let committed = first.exists();
        // The DEFAULT layout is the original one. A fresh single-file store is
        // `replicas.redb` — not `replicas.0.redb` — so every name the rest of
        // the system already knows (the disk-watermark scan, the restore
        // guard, an operator's backup script, a downgrade to a pre-T2 binary)
        // keeps working with no special case. Shard names appear only when an
        // operator deliberately asks for shards.
        if !committed && shards <= 1 {
            return Self::open(legacy);
        }
        let k = if committed {
            // Committed layout: read K before opening anything else.
            let probe = mqtt_storage::open::create_with_lock_retry(&first).map_err(rdb)?;
            let k = mqtt_storage::schema::read_fact(&probe, R_SHARD_COUNT_FACT)
                .map_err(rdb)?
                .unwrap_or(1);
            drop(probe);
            usize::try_from(k).unwrap_or(1).max(1)
        } else {
            shards.clamp(1, R_MAX_SHARDS)
        };
        let mut dbs = Vec::with_capacity(k);
        for shard in 0..k {
            let path = dir.join(shard_file_name(shard));
            // A committed layout with a hole is a store that lost a file: every
            // key it held is silently unreadable, and creating the missing shard
            // empty would turn that into "recovered, with data gone". Refuse.
            if committed && shard > 0 && !path.exists() {
                return Err(ReplError::Backend(format!(
                    "replica store at {} says it has {k} shards but {} is missing — \
                     a shard file is not optional: restore it (or the whole data dir) \
                     from backup rather than starting with a hole",
                    dir.display(),
                    path.display()
                )));
            }
            let db = Self::open_one(&path, Some(k))?;
            dbs.push(Shard::Redb(Arc::new(db)));
        }
        let mut state = Self {
            dbs,
            gate: Arc::default(),
            ..Self::default()
        };
        state.load_all()?;
        Ok(state)
    }

    /// Whether `dir` holds no replica store yet — the one moment a fresh K may
    /// be chosen (ADR 0076 T2). Cheap: `exists` checks, no open. A segment log
    /// store (ADR 0078) counts as a store.
    #[must_use]
    pub fn is_fresh(dir: impl AsRef<Path>) -> bool {
        let dir = dir.as_ref();
        Self::redb_is_fresh(dir) && !dir.join(replica_log::LOG_DIR).exists()
    }

    fn redb_is_fresh(dir: &Path) -> bool {
        !dir.join(R_LEGACY_FILE).exists() && !dir.join(shard_file_name(0)).exists()
    }

    /// Open the replica store under `dir` on `backend` (ADR 0078).
    ///
    /// - [`StoreBackend::Redb`]: exactly [`open_sharded`](Self::open_sharded).
    ///   A data dir whose store is already a segment log is REFUSED — there is
    ///   no path back from the log, and reading an empty redb beside it would
    ///   silently present an empty replica.
    /// - [`StoreBackend::Log`]: the segment log. A data dir that still holds a
    ///   redb store is IMPORTED once — loaded, written to a staged log, flushed,
    ///   renamed into place — and its redb files are then renamed
    ///   `*.imported`, kept until an operator removes them. An import a crash
    ///   interrupted is redone from the untouched redb files.
    ///
    /// # Errors
    /// Whatever the chosen backend's open refuses, or an import failure.
    pub fn open_store(
        dir: impl AsRef<Path>,
        shards: usize,
        backend: StoreBackend,
    ) -> Result<Self, ReplError> {
        Self::open_store_with(
            dir.as_ref(),
            shards,
            backend,
            crate::segment_log::DEFAULT_SEGMENT_BYTES,
        )
    }

    pub(crate) fn open_store_with(
        dir: &Path,
        shards: usize,
        backend: StoreBackend,
        segment_bytes: u64,
    ) -> Result<Self, ReplError> {
        let log_dir = dir.join(replica_log::LOG_DIR);
        match backend {
            StoreBackend::Redb => {
                if log_dir.exists() {
                    return Err(ReplError::Backend(format!(
                        "{} holds a segment-log replica store (ADR 0078), but \
                         MQTTD_REPLICA_STORE selects redb — set it to `log`. There is no \
                         conversion back; restore the data dir from backup to return to redb",
                        dir.display()
                    )));
                }
                Self::open_sharded(dir, shards)
            }
            StoreBackend::Log => {
                if !log_dir.exists() && !Self::redb_is_fresh(dir) {
                    let old = Self::open_sharded(dir, shards)?;
                    replica_log::import(dir, &old, segment_bytes)?;
                    let k = old.shard_count();
                    drop(old);
                    tracing::warn!(
                        dir = %dir.display(), shards = k,
                        "replica store imported from redb into the segment log (ADR 0078); \
                         the redb files are kept as *.imported until you remove them"
                    );
                }
                if log_dir.exists() {
                    Self::retire_redb_files(dir)?;
                }
                let opened = replica_log::open(dir, shards, segment_bytes)?;
                let Loaded {
                    fences,
                    logs,
                    truncated,
                    caught_up,
                } = opened.loaded;
                Ok(Self {
                    persisted_fences: fences.clone(),
                    fences,
                    logs,
                    truncated,
                    caught_up,
                    dbs: opened
                        .logs
                        .into_iter()
                        .map(|l| Shard::Log(Arc::new(std::sync::Mutex::new(l))))
                        .collect(),
                    gate: Arc::default(),
                    by_group: None,
                    index_used: false,
                    counts: None,
                    purged: BTreeMap::new(),
                    purges_stored: 0,
                    known_filled: std::sync::atomic::AtomicBool::new(false),
                })
            }
        }
    }

    /// Rename every redb replica file beside a log store to `*.imported`: the
    /// import finished (the log exists), so they are history, and leaving them
    /// under their live names would make every tool that finds stores by name
    /// (the disk watch, the restore guard, a downgrade) see two stores.
    fn retire_redb_files(dir: &Path) -> Result<(), ReplError> {
        let names = std::iter::once(R_LEGACY_FILE.to_string())
            .chain((0..R_MAX_SHARDS).map(shard_file_name));
        for name in names {
            let from = dir.join(&name);
            if from.exists() {
                let to = dir.join(format!("{name}.imported"));
                std::fs::rename(&from, &to)
                    .map_err(|e| ReplError::Backend(format!("retiring {}: {e}", from.display())))?;
            }
        }
        Ok(())
    }

    /// Open one shard file: lock-retry, schema gate, shard-count stamp, tables.
    fn open_one(path: &Path, shards: Option<usize>) -> Result<Database, ReplError> {
        let db = mqtt_storage::open::create_with_lock_retry(path).map_err(rdb)?;
        // Layout version gate (ADR 0038 T2): stamp fresh, fail closed on foreign.
        mqtt_storage::schema::gate_or_migrate(&db, R_LEGACY_FILE, R_SCHEMA_VERSION, R_MIGRATIONS)
            .map_err(rdb)?;
        if let Some(k) = shards {
            // Write-once, and fail closed if this file was created as part of a
            // differently-sized store (ADR 0076 T2: K is committed, not tuned).
            mqtt_storage::schema::stamp_fact_once(
                &db,
                R_LEGACY_FILE,
                R_SHARD_COUNT_FACT,
                u32::try_from(k).unwrap_or(1),
            )
            .map_err(rdb)?;
        }
        let txn = db.begin_write().map_err(rdb)?;
        {
            let _ = txn.open_table(R_ENTRIES).map_err(rdb)?;
            let _ = txn.open_table(R_META).map_err(rdb)?;
            let _ = txn.open_table(R_TRUNC).map_err(rdb)?;
            let _ = txn.open_table(R_CAUGHT).map_err(rdb)?;
        }
        txn.commit().map_err(rdb)?;
        Ok(db)
    }

    /// Rebuild the in-memory cache from every shard. The shards partition the
    /// keyspace, so the merge is a disjoint union — no conflict resolution.
    fn load_all(&mut self) -> Result<(), ReplError> {
        for shard in &self.dbs.clone() {
            let Shard::Redb(db) = shard else {
                continue; // a log shard replayed at open (replica_log::open)
            };
            let Loaded {
                fences,
                logs,
                truncated,
                caught_up,
            } = Self::load(db)?;
            self.persisted_fences
                .extend(fences.iter().map(|(g, e)| (*g, *e)));
            self.fences.extend(fences);
            self.logs.extend(logs);
            self.truncated.extend(truncated);
            self.caught_up.extend(caught_up);
        }
        Ok(())
    }

    /// How many files this store spans (1 for in-memory and single-file stores).
    #[must_use]
    pub fn shard_count(&self) -> usize {
        self.dbs.len().max(1)
    }

    /// Reconstruct the in-memory cache from the on-disk tables.
    fn load(db: &Database) -> Result<Loaded, ReplError> {
        let txn = db.begin_read().map_err(rdb)?;
        let mut fences = Fences::new();
        for item in txn
            .open_table(R_META)
            .map_err(rdb)?
            .range::<&str>(..)
            .map_err(rdb)?
        {
            let (k, v) = item.map_err(rdb)?;
            if let Some(group) = k.value().strip_prefix(R_FENCE_PREFIX) {
                if let Ok(group) = group.parse::<GroupId>() {
                    fences.insert(group, v.value());
                }
            }
        }
        let mut logs: ReplicaLogs = BTreeMap::new();
        let entries = txn.open_table(R_ENTRIES).map_err(rdb)?;
        for item in entries.range::<&[u8]>(..).map_err(rdb)? {
            let (k, v) = item.map_err(rdb)?;
            let (key, offset) = r_decode_key(k.value());
            logs.entry(key)
                .or_default()
                .insert(offset, r_decode_value(v.value()));
        }
        let mut truncated = BTreeMap::new();
        let trunc = txn.open_table(R_TRUNC).map_err(rdb)?;
        for item in trunc.range::<&str>(..).map_err(rdb)? {
            let (k, v) = item.map_err(rdb)?;
            truncated.insert(k.value().to_string(), v.value());
        }
        let mut caught_up = CaughtUp::new();
        let caught = txn.open_table(R_CAUGHT).map_err(rdb)?;
        for item in caught.range::<&str>(..).map_err(rdb)? {
            let (k, v) = item.map_err(rdb)?;
            if let Ok(group) = k.value().parse::<GroupId>() {
                let set = String::from_utf8_lossy(v.value())
                    .lines()
                    .map(|id| NodeId(id.to_string()))
                    .collect();
                caught_up.insert(group, set);
            }
        }
        Ok(Loaded {
            fences,
            logs,
            truncated,
            caught_up,
        })
    }

    /// Take `advanced` as the fences, and `stored` as what the disk now holds, wherever
    /// they are higher. A fence never falls.
    fn raise(&mut self, advanced: &Fences, stored: Option<&Fences>) {
        let lift = |fences: &mut Fences, to: &Fences| {
            for (group, epoch) in to {
                let fence = fences.entry(*group).or_insert(*epoch);
                *fence = (*fence).max(*epoch);
            }
        };
        if let Some(stored) = stored {
            lift(&mut self.persisted_fences, stored);
        }
        lift(&mut self.fences, advanced);
    }

    /// The subset of `advanced` that moves a fence past what is on disk — the
    /// only fence rows a commit needs to write.
    fn unpersisted(&self, advanced: &Fences) -> Fences {
        advanced
            .iter()
            .filter(|(g, e)| {
                self.persisted_fences
                    .get(g)
                    .is_none_or(|on_disk| on_disk < *e)
            })
            .map(|(g, e)| (*g, *e))
            .collect()
    }

    /// Durably apply a batch of ops (with the per-group fences they advanced to) in
    /// **one** fsync'd transaction — the on-disk mirror of the in-memory mutations,
    /// coalesced so a burst of replicated messages costs a single fsync rather than one
    /// each (ADR 0027). Ops apply in slice order. No-op (`Ok`) when in-memory.
    fn persist_batch(&self, fences: &Fences, ops: &[(Epoch, &ReplOp)]) -> Result<(), ReplError> {
        if self.dbs.is_empty() {
            return Ok(());
        }
        if self.dbs.len() == 1 {
            let watermarks = ops
                .iter()
                .filter_map(|(_, op)| match op {
                    ReplOp::Truncate { key, .. } => Some((key.clone(), self.watermark(key))),
                    _ => None,
                })
                .collect();
            let plan = ShardPlan {
                advanced: fences.clone(),
                ops: ops.to_vec(),
                watermarks,
            };
            return commit_shard(&self.dbs[0], &plan);
        }
        // Sharded (ADR 0076 T2): one transaction per shard, committed
        // concurrently — the device's parallel-barrier capacity is exactly what
        // the split buys, and it is only reachable with separate files.
        let mut plans: BTreeMap<usize, ShardPlan> = BTreeMap::new();
        for (group, epoch) in fences {
            plans
                .entry(shard_of_group(*group, self.dbs.len()))
                .or_default()
                .advanced
                .insert(*group, *epoch);
        }
        for (epoch, op) in ops {
            let key = op_key(op);
            let shard = shard_of_group(group_of_key(key), self.dbs.len());
            let plan = plans.entry(shard).or_default();
            if let ReplOp::Truncate { key, .. } = op {
                if !plan.watermarks.contains_key(key) {
                    plan.watermarks.insert(key.clone(), self.watermark(key));
                }
            }
            plan.ops.push((*epoch, op));
        }
        let mut failures = Vec::new();
        std::thread::scope(|scope| {
            let handles: Vec<_> = plans
                .iter()
                .map(|(shard, plan)| {
                    let db = &self.dbs[*shard];
                    scope.spawn(move || commit_shard(db, plan))
                })
                .collect();
            for h in handles {
                match h.join() {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => failures.push(e.to_string()),
                    Err(_) => failures.push("shard commit thread panicked".to_string()),
                }
            }
        });
        if failures.is_empty() {
            Ok(())
        } else {
            Err(ReplError::Backend(failures.join("; ")))
        }
    }
}

/// Where a plan's effects land: one redb write transaction, or one log batch.
/// [`drive_plan`] decides WHAT is written, in which order; a sink only knows
/// HOW its engine writes it — so the two backends cannot drift in meaning.
trait PlanSink<'k> {
    fn fence(&mut self, group: GroupId, epoch: Epoch) -> Result<(), ReplError>;
    fn append(
        &mut self,
        key: &'k str,
        offset: Offset,
        epoch: Epoch,
        seq: u64,
        record: &'k [u8],
    ) -> Result<(), ReplError>;
    /// Drop `key`'s entries through `up_to`; its low-water becomes `low_water`.
    fn truncate(&mut self, key: &'k str, up_to: Offset, low_water: Offset)
        -> Result<(), ReplError>;
    fn remove(&mut self, key: &'k str) -> Result<(), ReplError>;
}

/// Turn a shard's plan into its ordered effects.
///
/// Fences first (only those that moved past the disk, #568), then the ops in
/// batch order. Truncates are COALESCED per key: a key's run of truncates in
/// one batch becomes one delete and one low-water write, at the highest
/// `up_to` (truncation is a monotonic prefix drop, so the last of a run
/// subsumes the rest). A pending truncate is flushed before any other op on
/// its key, so per-key op order — the only order these rows can observe, every
/// row being keyed by its key — is unchanged. The low-water compounds over the
/// batch on top of the committed one (`plan.watermarks`), so it never moves
/// backwards on disk (ADR 0018 phase 3b).
fn drive_plan<'k>(plan: &'k ShardPlan<'k>, sink: &mut impl PlanSink<'k>) -> Result<(), ReplError> {
    for (group, epoch) in &plan.advanced {
        sink.fence(*group, *epoch)?;
    }
    let mut wm: BTreeMap<&str, Offset> = BTreeMap::new();
    let mut pending: BTreeMap<&str, Offset> = BTreeMap::new();
    let flush = |sink: &mut _, wm: &mut BTreeMap<&'k str, Offset>, key: &'k str, up_to: Offset| {
        let base = wm
            .get(key)
            .copied()
            .or_else(|| plan.watermarks.get(key).copied())
            .unwrap_or(0);
        let low_water = base.max(up_to);
        PlanSink::truncate(sink, key, up_to, low_water)?;
        wm.insert(key, low_water);
        Ok::<(), ReplError>(())
    };
    for (epoch, op) in &plan.ops {
        match op {
            ReplOp::Append {
                key,
                offset,
                seq,
                record,
            } => {
                if let Some(up_to) = pending.remove(key.as_str()) {
                    flush(sink, &mut wm, key, up_to)?;
                }
                sink.append(key, *offset, *epoch, *seq, record)?;
            }
            ReplOp::Truncate { key, up_to } => {
                let p = pending.entry(key.as_str()).or_insert(*up_to);
                *p = (*p).max(*up_to);
            }
            ReplOp::Remove { key } => {
                // A pending truncate is subsumed: Remove drops every entry and
                // the low-water with it.
                pending.remove(key.as_str());
                sink.remove(key)?;
                wm.remove(key.as_str());
            }
        }
    }
    for (key, up_to) in std::mem::take(&mut pending) {
        flush(sink, &mut wm, key, up_to)?;
    }
    Ok(())
}

/// The redb sink: rows in the four tables of one write transaction.
struct RedbSink<'t, 'txn> {
    meta: &'t mut redb::Table<'txn, &'static str, u64>,
    entries: &'t mut redb::Table<'txn, &'static [u8], &'static [u8]>,
    trunc: &'t mut redb::Table<'txn, &'static str, u64>,
}

impl<'k> PlanSink<'k> for RedbSink<'_, '_> {
    fn fence(&mut self, group: GroupId, epoch: Epoch) -> Result<(), ReplError> {
        self.meta
            .insert(format!("{R_FENCE_PREFIX}{group}").as_str(), epoch)
            .map_err(rdb)?;
        Ok(())
    }
    fn append(
        &mut self,
        key: &'k str,
        offset: Offset,
        epoch: Epoch,
        seq: u64,
        record: &'k [u8],
    ) -> Result<(), ReplError> {
        self.entries
            .insert(
                r_entry_key(key, offset).as_slice(),
                r_entry_value(epoch, seq, record).as_slice(),
            )
            .map_err(rdb)?;
        Ok(())
    }
    fn truncate(
        &mut self,
        key: &'k str,
        up_to: Offset,
        low_water: Offset,
    ) -> Result<(), ReplError> {
        delete_entry_range(self.entries, key, 0, up_to)?;
        self.trunc.insert(key, low_water).map_err(rdb)?;
        Ok(())
    }
    fn remove(&mut self, key: &'k str) -> Result<(), ReplError> {
        delete_entry_range(self.entries, key, 0, Offset::MAX)?;
        self.trunc.remove(key).map_err(rdb)?;
        Ok(())
    }
}

/// The log sink: the same effects as records, appended as one batch.
#[derive(Default)]
struct LogSink {
    recs: Vec<(u8, Vec<u8>)>,
}

impl<'k> PlanSink<'k> for LogSink {
    fn fence(&mut self, group: GroupId, epoch: Epoch) -> Result<(), ReplError> {
        self.recs
            .push(replica_log::Rec::Fence { group, epoch }.encode());
        Ok(())
    }
    fn append(
        &mut self,
        key: &'k str,
        offset: Offset,
        epoch: Epoch,
        seq: u64,
        record: &'k [u8],
    ) -> Result<(), ReplError> {
        self.recs.push(
            replica_log::Rec::Append {
                key,
                offset,
                epoch,
                seq,
                record,
            }
            .encode(),
        );
        Ok(())
    }
    fn truncate(
        &mut self,
        key: &'k str,
        up_to: Offset,
        low_water: Offset,
    ) -> Result<(), ReplError> {
        self.recs.push(
            replica_log::Rec::Truncate {
                key,
                up_to,
                low_water,
            }
            .encode(),
        );
        Ok(())
    }
    fn remove(&mut self, key: &'k str) -> Result<(), ReplError> {
        self.recs.push(replica_log::Rec::Remove { key }.encode());
        Ok(())
    }
}

fn log_append(
    log: &std::sync::Mutex<replica_log::LogShard>,
    recs: &[(u8, Vec<u8>)],
) -> Result<(), ReplError> {
    log.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .append(recs)
}

/// Commit one shard's share of a batch with ONE flush: a single redb
/// `Durability::Immediate` transaction, or a single log batch.
///
/// Takes no `ReplicaState`: every state read a commit needs (the per-key
/// truncation low-water) is resolved into the plan while the caller holds the
/// lock, so the commit — the expensive, blocking part — runs against nothing
/// but this shard's own store. That is what lets K of them run at once.
fn commit_shard(shard: &Shard, plan: &ShardPlan) -> Result<(), ReplError> {
    match shard {
        Shard::Redb(db) => {
            let mut txn = db.begin_write().map_err(rdb)?;
            txn.set_durability(Durability::Immediate); // one fsync for the whole batch (ADR 0018/0027)
            {
                let mut meta = txn.open_table(R_META).map_err(rdb)?;
                let mut entries = txn.open_table(R_ENTRIES).map_err(rdb)?;
                let mut trunc = txn.open_table(R_TRUNC).map_err(rdb)?;
                drive_plan(
                    plan,
                    &mut RedbSink {
                        meta: &mut meta,
                        entries: &mut entries,
                        trunc: &mut trunc,
                    },
                )?;
            }
            txn.commit().map_err(rdb)?;
            Ok(())
        }
        Shard::Log(log) => {
            let mut sink = LogSink::default();
            drive_plan(plan, &mut sink)?;
            log_append(log, &sink.recs)
        }
    }
}

impl ReplicaState {
    /// Apply one op's mutation to the in-memory copy (after it is durable on disk).
    /// The one place that changes what the copy holds after the load: the group
    /// index and the row counts are kept here and nowhere else.
    fn apply_in_memory(&mut self, epoch: Epoch, op: &ReplOp) {
        let held = self.counts.is_some() && self.holds_key(op_key(op));
        match op {
            ReplOp::Append {
                key,
                offset,
                seq,
                record,
            } => {
                self.logs
                    .entry(key.clone())
                    .or_default()
                    .insert(*offset, ((epoch, *seq), record.clone()));
            }
            ReplOp::Truncate { key, up_to } => {
                if let Some(log) = self.logs.get_mut(key) {
                    drop_through(log, *up_to);
                }
                let wm = self.truncated.entry(key.clone()).or_default();
                *wm = (*wm).max(*up_to);
            }
            ReplOp::Remove { key } => {
                self.logs.remove(key);
                self.truncated.remove(key);
            }
        }
        if let Some(index) = &mut self.by_group {
            let key = op_key(op);
            let group = group_of_key(key);
            if matches!(op, ReplOp::Remove { .. }) {
                // A group with no row has no entry: the index does not grow with the
                // groups a copy once held.
                if let Some(keys) = index.get_mut(&group) {
                    keys.remove(key);
                    if keys.is_empty() {
                        index.remove(&group);
                    }
                }
            } else {
                let keys = index.entry(group).or_default();
                if !keys.contains(key) {
                    keys.insert(key.to_owned());
                }
            }
        }
        if self.counts.is_some() {
            self.count_after(op_key(op), held);
        }
    }

    /// Move the count of the key's group after an op: `held` is whether the copy
    /// held the key before it.
    fn count_after(&mut self, key: &str, held: bool) {
        let holds = self.holds_key(key);
        let Some(counts) = self.counts.as_mut().filter(|_| held != holds) else {
            return;
        };
        let group = group_of_key(key);
        if holds {
            *counts.entry(group).or_default() += 1;
        } else if let Some(count) = counts.get_mut(&group) {
            *count -= 1;
            if *count == 0 {
                counts.remove(&group);
            }
        }
    }

    /// Count the keys this copy holds, group by group, and keep the counts from here
    /// on ([`rows_held`](Self::rows_held)). One pass over what the copy holds, with
    /// no key copied; nothing when the counts stand.
    pub fn count_rows(&mut self) {
        if self.counts.is_some() {
            return;
        }
        let mut counts: BTreeMap<GroupId, usize> = BTreeMap::new();
        let entries = (self.logs.iter()).filter(|(_, log)| !log.is_empty());
        for (key, _) in entries {
            *counts.entry(group_of_key(key)).or_default() += 1;
        }
        // A key with entries and a mark is one key.
        let has_entries = |key: &String| self.logs.get(key).is_some_and(|log| !log.is_empty());
        let marks = (self.truncated.iter()).filter(|(key, mark)| **mark > 0 && !has_entries(key));
        for (key, _) in marks {
            *counts.entry(group_of_key(key)).or_default() += 1;
        }
        self.counts = Some(counts);
    }

    /// Whether this copy holds an entry or a truncation mark above 0 for any key of
    /// `group`: the count where one is kept, else a pass over every key the copy
    /// holds.
    #[must_use]
    pub fn rows_held(&self, group: GroupId) -> bool {
        if let Some(counts) = &self.counts {
            return counts.contains_key(&group);
        }
        let entries = (self.logs.iter()).filter(|(_, log)| !log.is_empty());
        let marks = (self.truncated.iter()).filter(|(_, mark)| **mark > 0);
        let mut keys = entries.map(|(key, _)| key).chain(marks.map(|(key, _)| key));
        keys.any(|key| group_of_key(key) == group)
    }

    /// What a node answers a group listing asked over the wire with: the page of
    /// `group`'s keys after `after` ([`group_keys_page`](Self::group_keys_page)) and
    /// what the copy is ([`facts`](Self::facts)), under the one lock the caller holds.
    /// A number that is no group's holds nothing and vouches for nothing: it comes
    /// off the wire, and the copy's start row is found by adding it to a base.
    pub fn listing_page(
        &mut self,
        group: GroupId,
        after: &str,
        max_bytes: usize,
    ) -> (KeysPage, CopyFacts) {
        if group >= crate::placement::NUM_GROUPS {
            return Default::default();
        }
        (
            self.group_keys_page(group, after, max_bytes),
            self.facts(group),
        )
    }

    /// Empty this copy of `group`, at most `at_most` keys at a time: what a node does
    /// with a copy its lease state names nowhere, or names anew after a time it did
    /// not (ADR 0094 D4, [`crate::custody`]). Returns how many keys went, and whether
    /// more are left.
    ///
    /// In this order, each step durable before the next. The group's caught-up stamp
    /// is cleared, in a write of its own: a copy that is being emptied vouches for
    /// nothing, and if that write does not take, nothing is removed. Then, in one
    /// batch, the group's start is raised to its fence, since the copy no longer
    /// holds the group as its epochs left it, and the keys are removed at the group's
    /// own fence, also one whose only row is a mark of 0. Memory follows the disk. A
    /// batch that is cut leaves the stamp cleared and the start raised with keys still
    /// there: the copy vouches for nothing below its fence, and the next call goes on.
    ///
    /// The fence, the start and the mark of a filled store are never removed, and
    /// the fence is not raised: the copy still refuses what it refused. A store that
    /// was never [filled](Self::filled) is left alone; it has no start to raise.
    ///
    /// On a state the shard writers share it has to run [`alone`](Self::alone), as
    /// [`forget`](Self::forget) does.
    pub fn purge_group(&mut self, group: GroupId, at_most: usize) -> (usize, bool) {
        if !self.filled() {
            return (0, false);
        }
        let stamped = |r: &Self| r.caught_up.get(&group).is_some_and(|set| !set.is_empty());
        // Counted before anything goes: a stamp decided on what the copy held until
        // now is not to be laid, also when this call is cut short.
        *self.purged.entry(group).or_default() += 1;
        if stamped(self) {
            self.mark_groups_current(&[(group, Vec::new())]);
            if stamped(self) {
                return (0, true);
            }
            self.purges_stored += 1;
        }
        let fence = self.group_fence(group);
        // One key more than this section removes says whether another is needed.
        // The list is not the group's: a section costs what it removes.
        let mut keys: Vec<String> = {
            let rows = self.group_rows(group).into_iter().flatten();
            rows.take(at_most.saturating_add(1)).cloned().collect()
        };
        let more = keys.len() > at_most;
        keys.truncate(at_most);
        let removes: Vec<ReplOp> = (keys.into_iter())
            .map(|key| ReplOp::Remove { key })
            .collect();
        let rows = Fences::from([(group, fence), (Self::START_BASE + group, fence)]);
        let to_store = self.unpersisted(&rows);
        if removes.is_empty() && to_store.is_empty() {
            return (0, false);
        }
        let ops: Vec<(Epoch, &ReplOp)> = removes.iter().map(|op| (fence, op)).collect();
        if let Err(e) = self.persist_batch(&to_store, &ops) {
            tracing::warn!(group, error = %e, "replica persist failed; the copy is not emptied");
            return (0, true);
        }
        self.raise(&rows, Some(&to_store));
        for op in &removes {
            self.apply_in_memory(fence, op);
        }
        self.purges_stored += 1;
        (removes.len(), more)
    }

    /// Whether the rows are counted group by group.
    #[cfg(test)]
    pub(crate) fn counts_rows(&self) -> bool {
        self.counts.is_some()
    }

    /// Whether the index the group listings are answered from stands.
    #[cfg(test)]
    pub(crate) fn has_group_index(&self) -> bool {
        self.by_group.is_some()
    }

    /// Let go of the index the group listings are answered from. It holds every key's
    /// text a second time and costs every apply a hash and a lookup, so whoever lists
    /// groups drops it when it has no more to list. The next listing builds it again.
    pub fn drop_group_index(&mut self) {
        self.by_group = None;
    }

    /// Let go of that index if nothing read it since this was last asked; whether it
    /// went. Asked at an interval, an index that a listing, a carry or a purge still
    /// uses stands, and one nobody used for two askings in a row is gone: the first
    /// finds the mark of its last use and clears it, the second finds none.
    pub fn drop_group_index_if_unused(&mut self) -> bool {
        if std::mem::take(&mut self.index_used) {
            return false;
        }
        self.by_group.take().is_some()
    }

    /// The keys of `group` this copy holds a row for. The first call builds the index,
    /// for every group, in one pass over what the copy holds.
    fn group_rows(&mut self, group: GroupId) -> Option<&BTreeSet<String>> {
        // Marked at every use, not only where the index is built: one that stands
        // and is read is in use.
        self.index_used = true;
        if self.by_group.is_none() {
            let mut index: BTreeMap<GroupId, BTreeSet<String>> = BTreeMap::new();
            for key in self.logs.keys().chain(self.truncated.keys()) {
                index
                    .entry(group_of_key(key))
                    .or_default()
                    .insert(key.clone());
            }
            self.by_group = Some(index);
        }
        self.by_group.as_ref().and_then(|index| index.get(&group))
    }

    /// Whether the copy holds something of `key`: an entry, or a truncation mark above
    /// 0. A mark of 0 alone is the row a fence leaves, and is no key.
    fn holds_key(&self, key: &str) -> bool {
        self.logs.get(key).is_some_and(|log| !log.is_empty())
            || self.truncated.get(key).is_some_and(|mark| *mark > 0)
    }

    /// Every key of `group` this copy holds an entry or a truncation mark for, in key
    /// order.
    ///
    /// [`keys`](Self::keys) lists the keys with entries. A queue that was read to its
    /// end holds none, and a mark at its last offset: it is listed here. What takes a
    /// group over has to find it, or the queue's next record is written below the mark
    /// the older copies hold, and a later merge drops it (ADR 0094 D4 step 5).
    pub fn keys_of_group(&mut self, group: GroupId) -> Vec<String> {
        self.group_rows(group);
        let rows = self.by_group.as_ref().and_then(|index| index.get(&group));
        let held = rows.into_iter().flatten().filter(|key| self.holds_key(key));
        held.cloned().collect()
    }

    /// [`keys_of_group`](Self::keys_of_group) in pages: the keys after `after`, and
    /// where the next page starts.
    ///
    /// A page costs what it walks, not what the group holds. It walks rows in key
    /// order until their key text passes `max_bytes`, and at least one. Every row it
    /// walks counts, also one that is no key: a copy holds a mark of 0 for every key
    /// that was recovered empty, and a run of those is not walked in one go. So a page
    /// can hold no key and still say that more follow.
    ///
    /// The cursor is a key and not a position, so a key removed between two pages
    /// moves nothing. A key that comes to be at or before the cursor between two pages
    /// is not seen: whoever pages has to see to it that none can, as a takeover does by
    /// fencing the copy first and listing what its own writes add by itself.
    pub fn group_keys_page(&mut self, group: GroupId, after: &str, max_bytes: usize) -> KeysPage {
        use std::ops::Bound::{Excluded, Unbounded};
        self.group_rows(group);
        let rows = self.by_group.as_ref().and_then(|index| index.get(&group));
        let later = rows
            .into_iter()
            .flat_map(|rows| rows.range::<str, _>((Excluded(after), Unbounded)));
        let mut page = KeysPage::default();
        let (mut walked, mut last) = (0, None::<&String>);
        for row in later {
            walked += row.len();
            if walked > max_bytes && last.is_some() {
                page.next = last.cloned();
                return page;
            }
            if self.holds_key(row) {
                page.keys.push(row.clone());
            }
            last = Some(row);
        }
        page
    }

    /// How often this copy was emptied of `group` since the store was opened, a
    /// section counting as one.
    #[must_use]
    pub fn purges_of(&self, group: GroupId) -> u64 {
        self.purged.get(&group).copied().unwrap_or(0)
    }

    /// How many purges of any group wrote something since the store was opened: a
    /// stamp cleared, a start raised, a key removed. One that could not write is not
    /// among them: what waits for a copy to be emptied has nothing to do after it.
    #[must_use]
    pub fn purges(&self) -> u64 {
        self.purges_stored
    }

    /// Every key of `group` this copy holds a row for, also one whose only row is a
    /// truncation mark of 0: what emptying the copy of the group has to remove.
    #[cfg(test)]
    pub(crate) fn rows_of_group(&mut self, group: GroupId) -> Vec<String> {
        let rows = self.group_rows(group);
        rows.into_iter().flatten().cloned().collect()
    }

    /// Whether this copy holds an entry or a truncation mark for any key of `group`
    /// ([`rows_held`](Self::rows_held)).
    #[must_use]
    pub fn holds_rows(&self, group: GroupId) -> bool {
        self.rows_held(group)
    }

    /// The highest leadership epoch this replica has acknowledged **for `key`'s
    /// placement group** (`0` if it has accepted nothing for that group). Fences are
    /// group-scoped because epochs are group-scoped leadership terms minted from one
    /// shared counter — see the type docs.
    #[must_use]
    pub fn fence_for_key(&self, key: &str) -> Epoch {
        self.fences.get(&group_of_key(key)).copied().unwrap_or(0)
    }

    /// Apply a lease-holder's `op` sent at `epoch`.
    ///
    /// Returns `false` (fenced) without mutating if `epoch` is stale (`<` the epoch
    /// this replica has acknowledged **for the op's placement group**). Otherwise it
    /// durably persists the op (when persistent, **before** mutating the in-memory
    /// copy), learns `epoch` (monotonically, for that group), applies the op, and
    /// returns `true`. A persist failure also returns `false` (the op was not durably
    /// stored, so the follower must not ack it).
    pub fn apply(&mut self, epoch: Epoch, op: &ReplOp) -> bool {
        let group = group_of_key(op_key(op));
        if epoch < self.fences.get(&group).copied().unwrap_or(0) {
            return false;
        }
        // Stale-attempt guard (ADR 0042 T7): an Append for an offset this replica
        // already holds at a HIGHER `(epoch, seq)` is a late duplicate of an older
        // attempt — discharged idempotently (accepted, nothing overwritten): the
        // newer version stands, on disk and in memory alike.
        if self.is_stale_attempt(epoch, op) {
            self.fences.insert(
                group,
                epoch.max(self.fences.get(&group).copied().unwrap_or(0)),
            );
            return true;
        }
        // Persist-before-mutate: a `true` ack means the op is on disk (ADR 0018 phase 3).
        let to_fence = self.unpersisted(&Fences::from([(group, epoch)]));
        if let Err(e) = self.persist_batch(&to_fence, &[(epoch, op)]) {
            tracing::warn!(error = %e, "replica persist failed; not acking the replication op");
            return false;
        }
        self.persisted_fences.extend(to_fence);
        self.fences.insert(group, epoch);
        self.apply_in_memory(epoch, op);
        true
    }

    /// Raise every placement group's fence to at least `floor`, durably (ADR 0080
    /// §4). A replication-factor change re-mints every lease above its `since`, so
    /// once this node has applied it, an op at `since` or below comes from a log
    /// built before the change, counting acks by the old rule: refusing it here is
    /// what keeps an owner that has not applied the change yet from committing
    /// on the old quorum alone. Returns whether the raised fences were stored.
    pub fn raise_fences(&mut self, floor: Epoch) -> bool {
        let advanced: Fences = (0..crate::placement::NUM_GROUPS)
            .filter(|g| self.fences.get(g).copied().unwrap_or(0) < floor)
            .map(|g| (g, floor))
            .collect();
        if advanced.is_empty() {
            return true;
        }
        let to_fence = self.unpersisted(&advanced);
        if let Err(e) = self.persist_batch(&to_fence, &[]) {
            tracing::warn!(error = %e, "raising the replica fences failed; retrying");
            return false;
        }
        self.persisted_fences.extend(to_fence);
        self.fences.extend(advanced);
        true
    }

    /// The fence row that [`fill_fences`](Self::fill_fences) leaves beside the groups'
    /// own: a row for a group number no group has, which nothing else writes. A store
    /// that holds it was filled and has lost nothing since. Counting the groups' rows
    /// would not say that: the fence raise of a replication-factor change writes one
    /// for every group too, also in a release that knows nothing of the fill.
    const FILLED: GroupId = crate::placement::NUM_GROUPS;

    /// Whether the store was [filled](Self::fill_fences) and has kept its rows since
    /// (ADR 0094 D5). One that was not is new, or was never opened with that rule on,
    /// or has lost its rows, and with them what it had promised to refuse.
    ///
    /// The mark, and a fence and a [start](Self::start_of) for every group, all three.
    /// The mark lies in one of the store's files; a store that lost another of them,
    /// and opened without it, has the mark and lacks that file's groups. And a store
    /// that got its mark before starts were written has the mark and every fence: it
    /// is filled once more, or it would give 0 for every start, which says that the
    /// copy stands from the beginning.
    #[must_use]
    pub fn filled(&self) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        if self.known_filled.load(Relaxed) {
            return true;
        }
        let row = |row: GroupId| self.fences.contains_key(&row);
        let filled = row(Self::FILLED)
            && (0..crate::placement::NUM_GROUPS).all(|g| row(g) && row(Self::START_BASE + g));
        if filled {
            self.known_filled.store(true, Relaxed);
        }
        filled
    }

    /// The first of the rows that hold the groups' starts: group `g`'s is the fence
    /// row numbered `START_BASE + g`. A row for a group number no group has, like
    /// [`FILLED`](Self::FILLED): a release that knows nothing of it reads a fence for a
    /// group it does not have, and never asks for it. 840 is a multiple of every
    /// number of files a store can have, so a group's start lies in the group's own
    /// file ([`shard_of_group`] is a remainder) and is lost and kept with its rows.
    const START_BASE: GroupId = 840;

    /// The epoch from which this copy of `group` stands: what it took of an epoch
    /// above this one it holds, as far as its own writes go; of this epoch and the
    /// ones below it may hold a part, or nothing (ADR 0094 D5). 0 on a store that was
    /// never [filled](Self::fill_fences).
    #[must_use]
    pub fn start_of(&self, group: GroupId) -> Epoch {
        (self.fences.get(&(Self::START_BASE + group)).copied()).unwrap_or(0)
    }

    /// The highest epoch this copy has answered for in `group`; 0 if none.
    #[must_use]
    pub fn group_fence(&self, group: GroupId) -> Epoch {
        self.fences.get(&group).copied().unwrap_or(0)
    }

    /// Store `rows` where the disk has none or a lower one, then take them where they
    /// are higher. The one way a start is written: a row never falls, on disk or in
    /// memory, also where the engine reads back the row it was given last.
    fn raise_rows(&mut self, rows: &Fences) -> bool {
        let to_store = self.unpersisted(rows);
        if !to_store.is_empty() {
            if let Err(e) = self.persist_batch(&to_store, &[]) {
                tracing::warn!(error = %e, "writing the replica fences failed; retrying");
                return false;
            }
        }
        self.raise(rows, Some(&to_store));
        true
    }

    /// Give every group that has no fence one, durably, at `epoch_of` the group: the
    /// epoch its lease stands at by this node's applied lease state, once that state is
    /// current (ADR 0094 D5); and leave the mark that says so ([`filled`](Self::filled)).
    /// A fence that exists is left alone. The rows are of the kind an accepted write
    /// leaves, so a release that knows nothing of this reads them. Returns whether they
    /// were stored.
    ///
    /// Before that, each group that has no fence or no start gets its
    /// [start](Self::start_of): the highest of the start and the fence it has and
    /// `epoch_of` the group. Group by group, so a store that lost one of its files
    /// starts that file's groups anew and no other; a store that was never filled gets
    /// a start for every group. The starts are flushed first: a store that reads as
    /// filled then has them, wherever the fill was cut. Tried again, a fill raises
    /// them and never lowers one. A group without a lease starts at 0, and holds
    /// nothing: a group gets its lease when the cluster is founded and keeps one from
    /// then on, so no write was ever made for a group that has none.
    ///
    /// On a state the shard writers share it has to run [`alone`](Self::alone), as
    /// [`raise_fences`](Self::raise_fences) does.
    pub fn fill_fences(&mut self, epoch_of: impl Fn(GroupId) -> Epoch) -> bool {
        let starts: Fences = (0..crate::placement::NUM_GROUPS)
            .filter(|g| {
                !self.fences.contains_key(g) || !self.fences.contains_key(&(Self::START_BASE + g))
            })
            .map(|g| {
                let start = self.start_of(g).max(self.group_fence(g)).max(epoch_of(g));
                (Self::START_BASE + g, start)
            })
            .collect();
        if !self.raise_rows(&starts) {
            return false;
        }
        let mut missing: Fences = (0..crate::placement::NUM_GROUPS)
            .filter(|g| !self.fences.contains_key(g))
            .map(|g| (g, epoch_of(g)))
            .collect();
        if !self.fences.contains_key(&Self::FILLED) {
            missing.insert(Self::FILLED, 0);
        }
        if missing.is_empty() {
            return true;
        }
        if let Err(e) = self.persist_batch(&missing, &[]) {
            tracing::warn!(error = %e, "writing the replica fences failed; retrying");
            return false;
        }
        self.persisted_fences.extend(missing.clone());
        self.fences.extend(missing);
        true
    }

    /// Raise every group's start to `epoch`: the copy as one that lost its rows and
    /// was filled again when the leases stood there, without the fences that fill
    /// would have found. For tests of what such a copy vouches for.
    #[cfg(test)]
    pub(crate) fn start_from(&mut self, epoch: Epoch) -> bool {
        let starts = (0..crate::placement::NUM_GROUPS)
            .map(|g| (Self::START_BASE + g, epoch))
            .collect();
        self.raise_rows(&starts)
    }

    /// What this copy of `group` is, for whoever reads it to judge by (ADR 0094 D4):
    /// whether the store is [filled](Self::filled), the group's
    /// [start](Self::start_of), and the set its caught-up stamp names, empty if it has
    /// none.
    #[must_use]
    pub fn facts(&self, group: GroupId) -> CopyFacts {
        CopyFacts {
            filled: self.filled(),
            start: self.start_of(group),
            stamp: self.caught_up.get(&group).cloned().unwrap_or_default(),
        }
    }

    /// Run `write` on a state the shard writers share, with no batch under way: it
    /// waits for those that are and holds back the next. A batch decides, lets go of
    /// the state while it writes to its file, and applies afterwards. Whatever writes
    /// from outside the writers has to come through here, or it lands in between: a
    /// raised fence was put back to the batch's epoch, and a deleted key got back the
    /// entry the batch had decided on.
    ///
    /// It blocks, for as long as a batch takes to reach the disk: not for an async
    /// worker.
    pub fn alone<R>(state: &std::sync::Mutex<Self>, write: impl FnOnce(&mut Self) -> R) -> R {
        let lock = || {
            state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        };
        let gate = lock().gate.clone();
        let _alone = gate
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        write(&mut lock())
    }

    /// [`raise_fences`](Self::raise_fences) on a state the shard writers share
    /// ([`alone`](Self::alone)).
    pub fn raise_fences_on(state: &std::sync::Mutex<Self>, floor: Epoch) -> bool {
        Self::alone(state, |replicas| replicas.raise_fences(floor))
    }

    /// Delete this node's copy of `key` (ADR 0080 §4 collection): a `Remove`
    /// applied at the group's own fence, so it persists like any op and leaves
    /// the fence where it was: a later owner's writes are judged exactly as
    /// before. Returns whether it was stored.
    ///
    /// On a [filled](Self::filled) store the copy also stops standing for what it
    /// lets go of (ADR 0094 D5). First the group's caught-up stamp is cleared, in a
    /// write of its own, and nothing is deleted while it stands. Then one write holds
    /// the removal and raises the group's [start](Self::start_of) to its fence: the
    /// copy no longer holds the group as its epochs left it. A store that was never
    /// filled does what it did.
    pub fn forget(&mut self, key: &str) -> bool {
        let group = group_of_key(key);
        let fence = self.fence_for_key(key);
        let remove = ReplOp::Remove {
            key: key.to_string(),
        };
        if !self.filled() {
            return self.apply(fence, &remove);
        }
        // The fence was read above: clearing a stamp writes no fence and moves none.
        let stamped = |r: &Self| r.caught_up.get(&group).is_some_and(|set| !set.is_empty());
        if stamped(self) {
            self.mark_groups_current(&[(group, Vec::new())]);
            if stamped(self) {
                return false;
            }
        }
        let rows = Fences::from([(group, fence), (Self::START_BASE + group, fence)]);
        let to_store = self.unpersisted(&rows);
        if let Err(e) = self.persist_batch(&to_store, &[(fence, &remove)]) {
            tracing::warn!(error = %e, "replica persist failed; the key is not deleted");
            return false;
        }
        self.raise(&rows, Some(&to_store));
        self.apply_in_memory(fence, &remove);
        true
    }

    /// Whether `op` is an Append for an offset already held at a higher
    /// `(epoch, seq)` — a late duplicate of a superseded attempt (ADR 0042 T7).
    fn is_stale_attempt(&self, epoch: Epoch, op: &ReplOp) -> bool {
        if let ReplOp::Append {
            key, offset, seq, ..
        } = op
        {
            if let Some((held, _)) = self.logs.get(key).and_then(|log| log.get(offset)) {
                return *held > (epoch, *seq);
            }
        }
        false
    }

    /// Durably apply a **batch** of `(epoch, op)` in one fsync'd transaction (ADR 0027).
    ///
    /// Each op is fence-checked in slice order with exactly the semantics of [`apply`]:
    /// an op whose `epoch` is older than the fence reached so far **for its group** is
    /// rejected (its slot in the returned vec is `false`) and not persisted; an accepted
    /// op advances its group's fence. All accepted ops are persisted in a **single**
    /// `Durability::Immediate` transaction, so the per-message fsync cost collapses to
    /// one per batch under load. The persist-before-ack invariant holds at batch
    /// granularity: every `true` means the op is on disk (the batch transaction
    /// committed); if that commit fails the whole batch is rejected (all `false`), since
    /// nothing was durably stored.
    pub fn apply_batch(&mut self, batch: &[(Epoch, ReplOp)]) -> Vec<bool> {
        let mut accepted = Vec::with_capacity(batch.len());
        let mut stale = vec![false; batch.len()];
        let mut advanced = Fences::new();
        let mut to_persist: Vec<(Epoch, &ReplOp)> = Vec::new();
        for (i, (epoch, op)) in batch.iter().enumerate() {
            let group = group_of_key(op_key(op));
            let running = advanced
                .get(&group)
                .or_else(|| self.fences.get(&group))
                .copied()
                .unwrap_or(0);
            if *epoch < running {
                accepted.push(false);
            } else if self.is_stale_attempt(*epoch, op) {
                // A late duplicate of a superseded attempt: accepted (idempotent
                // discharge) but neither persisted nor applied (ADR 0042 T7).
                advanced.insert(group, *epoch);
                stale[i] = true;
                accepted.push(true);
            } else {
                advanced.insert(group, *epoch);
                to_persist.push((*epoch, op));
                accepted.push(true);
            }
        }
        if to_persist.is_empty() {
            self.raise(&advanced, None);
            return accepted;
        }
        // One fsync for every accepted op in the batch (persist-before-mutate).
        let to_fence = self.unpersisted(&advanced);
        if let Err(e) = self.persist_batch(&to_fence, &to_persist) {
            tracing::warn!(error = %e, "replica batch persist failed; not acking the batch");
            return vec![false; batch.len()];
        }
        self.raise(&advanced, Some(&to_fence));
        for (i, ((epoch, op), ok)) in batch.iter().zip(&accepted).enumerate() {
            if *ok && !stale[i] {
                self.apply_in_memory(*epoch, op);
            }
        }
        accepted
    }

    /// [`apply_batch`](Self::apply_batch) for one shard's writer, with the fsync
    /// taken **outside** the state lock (ADR 0076 T2).
    ///
    /// Three phases: decide under the lock, commit this shard's file with the
    /// lock released, apply under the lock. The K writers therefore hold the
    /// device concurrently instead of queueing behind one another — the reason K
    /// files exist at all, since redb serializes writers within one database.
    ///
    /// **Why this is safe.** Every op in `batch` belongs to `shard` (the sender
    /// routes by group), and a shard's groups have exactly ONE writer. The two
    /// writes that come from outside the writers, the factor change's raise of
    /// the fences and the collection's delete of a copy, wait at the state's gate
    /// ([`alone`](Self::alone)), so no decision
    /// made in phase 1 can be invalidated before phase 3 — the property the
    /// single-writer design already relied on, now stated per shard. Readers
    /// between the phases see pre-apply state, exactly as they do today between
    /// batches. Persist-before-mutate is unchanged: nothing is applied in memory
    /// that is not already on disk.
    ///
    /// A commit failure rejects this shard's whole batch, as before.
    #[must_use]
    pub fn apply_batch_sharded(
        state: &std::sync::Mutex<Self>,
        shard: usize,
        batch: &[(Epoch, ReplOp)],
    ) -> Vec<bool> {
        Self::apply_batch_gated(state, shard, batch, None).accepted
    }

    /// [`apply_batch_sharded`](Self::apply_batch_sharded), every op first put to the
    /// custody rules when `custody` is given (ADR 0094 D4, [`crate::custody::judge`]).
    /// Without it no custody is read and no row is asked for: it is that function.
    ///
    /// Op by op, in the order they came, inside the decision: an op the fence
    /// refuses is refused as ever, and one the fence would take is judged by what
    /// this node's own lease state says of the node in the op's group, by the
    /// group's fence as it stood before the batch, and by whether the copy holds
    /// anything of the group. An op that is refused, or that needs the copy emptied
    /// first, is not stored and raises no fence: the copy has answered for nothing
    /// by it. The custody of a group is read once a batch, under the state lock, the
    /// copy first and then the lease state; whether the copy holds rows is a count
    /// ([`rows_held`](Self::rows_held)) and builds nothing.
    ///
    /// Nothing is remembered between two batches: a batch whose commit failed has
    /// admitted nothing for a later one.
    #[must_use]
    pub fn apply_batch_gated(
        state: &std::sync::Mutex<Self>,
        shard: usize,
        batch: &[(Epoch, ReplOp)],
        custody: Option<CustodyGate<'_>>,
    ) -> Gated {
        let lock = || {
            state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        };
        let gate = lock().gate.clone();
        let _batch = gate
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // ── phase 1: decide (locked) ────────────────────────────────────────
        let Decided {
            mut gated,
            superseded,
            advanced,
            plan,
            db,
        } = lock().decide(shard, batch, custody);
        #[cfg(test)]
        AFTER_DECIDE.with(|hook| {
            if let Some(hook) = hook.borrow_mut().take() {
                hook();
            }
        });
        if plan.ops.is_empty() {
            lock().raise(&advanced, None);
            return gated;
        }
        // ── phase 2: commit (UNLOCKED — this is the win) ────────────────────
        if let Some(db) = &db {
            if let Err(e) = commit_shard(db, &plan) {
                tracing::warn!(
                    error = %e, shard,
                    "replica batch persist failed; not acking the batch"
                );
                gated.accepted = vec![false; batch.len()];
                return gated;
            }
        }
        // ── phase 3: apply (locked) ─────────────────────────────────────────
        let mut this = lock();
        this.raise(&advanced, db.is_some().then_some(&plan.advanced));
        for (i, ((epoch, op), ok)) in batch.iter().zip(&gated.accepted).enumerate() {
            if *ok && !superseded[i] {
                this.apply_in_memory(*epoch, op);
            }
        }
        this.reclaim_shard(shard);
        gated
    }

    /// Phase 1 of a sharded batch: which ops the copy takes, the fences they
    /// advance and what is to be stored. Called with the state locked.
    fn decide<'a>(
        &self,
        shard: usize,
        batch: &'a [(Epoch, ReplOp)],
        custody: Option<CustodyGate<'_>>,
    ) -> Decided<'a> {
        use crate::custody::{judge, Verdict, Why};
        let mut gated = Gated {
            accepted: Vec::with_capacity(batch.len()),
            ..Gated::default()
        };
        let mut superseded = vec![false; batch.len()];
        let mut advanced = Fences::new();
        let mut plan = ShardPlan::default();
        // What the lease state says of this node, once a group of the batch.
        let mut custodies: BTreeMap<GroupId, crate::custody::Custody> = BTreeMap::new();
        for (i, (epoch, op)) in batch.iter().enumerate() {
            let group = group_of_key(op_key(op));
            let earlier = advanced.get(&group).copied();
            if *epoch < earlier.unwrap_or_else(|| self.group_fence(group)) {
                gated.accepted.push(false);
                continue;
            }
            if let Some(custody) = custody {
                let c = custodies.entry(group).or_insert_with(|| custody(group));
                let before = self.group_fence(group);
                let append = matches!(op, ReplOp::Append { .. });
                // An op of the group taken earlier in this batch, at a lower epoch:
                // the copy may hold rows by now, whatever the count says. It is taken
                // to, also where the earlier op left none (a fence, a removal): the
                // refusal is on the safe side, and the sender asks again.
                let pending = earlier.is_some_and(|taken| taken < *epoch);
                let refused =
                    match judge(c, *epoch, append, before, || self.rows_held(group), pending) {
                        Verdict::Admit => None,
                        Verdict::Refuse(Why::Ahead) => Some(0),
                        Verdict::Refuse(Why::BelowNaming) => Some(1),
                        Verdict::Refuse(Why::NotNamedAt) => Some(2),
                        Verdict::Refuse(Why::HeldUntilSeal) => Some(3),
                        Verdict::Empty => {
                            gated.empty.insert(group);
                            Some(4)
                        }
                    };
                if let Some(why) = refused {
                    gated.refused[why] += 1;
                    gated.accepted.push(false);
                    continue;
                }
            }
            advanced.insert(group, *epoch);
            gated.accepted.push(true);
            if self.is_stale_attempt(*epoch, op) {
                superseded[i] = true;
                continue;
            }
            if let ReplOp::Truncate { key, .. } = op {
                if !plan.watermarks.contains_key(key) {
                    plan.watermarks.insert(key.clone(), self.watermark(key));
                }
            }
            plan.ops.push((*epoch, op));
        }
        plan.advanced = self.unpersisted(&advanced);
        Decided {
            gated,
            superseded,
            advanced,
            plan,
            db: self.dbs.get(shard).cloned(),
        }
    }

    /// Give a log shard's dead space back (ADR 0078 T3) — a no-op for redb.
    ///
    /// Called with the state lock held (it is `&self` of the locked state):
    /// compaction re-appends live entries from THIS state, and a copy taken
    /// outside the lock could resurrect an entry a concurrent truncate removed.
    /// A failure is logged and left for the next batch — the batch that got
    /// here is already durable and acked.
    fn reclaim_shard(&self, shard: usize) {
        let Some(Shard::Log(log)) = self.dbs.get(shard) else {
            return;
        };
        let mut log = log
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = |key: &str, offset: Offset| {
            self.logs
                .get(key)
                .and_then(|l| l.get(&offset))
                .map(|((epoch, seq), record)| (*epoch, *seq, record.as_slice()))
        };
        if let Err(e) = log.reclaim(entry) {
            tracing::warn!(error = %e, shard, "replica log reclamation failed; retried after the next batch");
        }
    }

    /// The truncation low-water for `key`: the highest acked offset this replica knows
    /// was dropped (ADR 0018 phase 3b). `0` if it has applied no truncation for the key.
    #[must_use]
    pub fn watermark(&self, key: &str) -> Offset {
        self.truncated.get(key).copied().unwrap_or(0)
    }

    /// Whether this replica's copy of `key` is **complete**: its stored offsets
    /// run contiguously from just above its truncation low-water to its highest
    /// entry, with no gap ([ADR 0043](../../../docs/adr/0043-elastic-cluster-resize.md) P1).
    /// A replica that entered the key's replica set mid-history accepts new
    /// appends above a hole it never received — its copy is real but HOLLOW, and
    /// a recovery merge counting it as authoritative could silently truncate the
    /// history it lacks. An empty copy is complete (a fresh key looks the same
    /// everywhere). Derived from the stored entries themselves, so it survives
    /// restart by construction and can never drift from the data.
    #[must_use]
    pub fn complete(&self, key: &str) -> bool {
        let Some(log) = self.logs.get(key) else {
            return true; // nothing stored: indistinguishable from a fresh key
        };
        let floor = self.watermark(key);
        let mut expected = floor + 1;
        for offset in log.keys() {
            if *offset < expected {
                continue; // below the low-water: stale leftover, not a gap
            }
            if *offset != expected {
                return false;
            }
            expected += 1;
        }
        true
    }

    /// Whether this node's copy of `group` is **current** for `set` — the durable
    /// caught-up watermark (ADR 0043 P1). True only when the stored stamp equals
    /// the group's current replica set: a joiner (no stamp, or a stamp from an
    /// older cohort) answers recovery reads as incomplete until its catch-up sweep
    /// completes and re-stamps, so a merge can never anchor on a copy that may
    /// predate history written under another set.
    ///
    /// Never for an empty `set`: a stamp that was cleared is the empty set, and
    /// would be current for it. No set gossip forms is empty, its owner is in it.
    #[must_use]
    pub fn group_current(&self, group: GroupId, set: &[NodeId]) -> bool {
        !set.is_empty()
            && self.caught_up.get(&group).is_some_and(|stored| {
                stored.len() == set.len() && set.iter().all(|n| stored.contains(n))
            })
    }

    /// The replica set this node last completed catch-up against for `group`
    /// (`None` if never stamped) — what the sweep compares to decide between
    /// "pure shrink of a cohort I was current with" (re-stamp immediately) and
    /// "new cohort members" (full catch-up first).
    #[must_use]
    pub fn caught_up_set(&self, group: GroupId) -> Option<&std::collections::BTreeSet<NodeId>> {
        self.caught_up.get(&group)
    }

    /// The caught-up watermark summarized for the observability gauges (ADR 0054):
    /// `(current, tracked)` — of every group this node holds a stamp for, how many
    /// stamps match that group's current replica set per `set_of`. `tracked -
    /// current` is this node's replication lag in groups.
    #[must_use]
    pub fn caught_up_summary(&self, set_of: impl Fn(GroupId) -> Vec<NodeId>) -> (usize, usize) {
        // A cleared stamp (the empty set — this node left the group's set,
        // ADR 0080) certifies nothing and is not lag.
        let stamped = || self.caught_up.iter().filter(|(_, s)| !s.is_empty());
        let tracked = stamped().count();
        let current = stamped()
            .filter(|(g, _)| self.group_current(**g, &set_of(**g)))
            .count();
        (current, tracked)
    }

    /// Durably stamp each `(group, set)` as caught up, in **one** fsync'd
    /// transaction (a boot sweep stamps every owned group at once). On a persist
    /// failure nothing is stamped in memory either — the watermark never claims
    /// more than the disk holds (a restart must resume, not fake, the catch-up).
    ///
    /// An EMPTY set clears the group's stamp: it matches no replica set and is no
    /// cohort a pure shrink could start from (the sweep writes one when this node
    /// leaves the group's set, ADR 0080) — the same record in both engines, so no
    /// format change.
    pub fn mark_groups_current(&mut self, stamps: &[(GroupId, Vec<NodeId>)]) {
        if stamps.is_empty() {
            return;
        }
        if !self.dbs.is_empty() {
            // A sweep stamps arbitrary groups, so the stamps fan across shards
            // exactly like a batch does (ADR 0076 T2). One transaction per
            // shard that owns any of them; a shard whose commit fails leaves
            // ITS groups pending, and the others still advance — the watermark
            // per group still never claims more than that group's disk holds.
            let mut by_shard: BTreeMap<usize, Vec<&(GroupId, Vec<NodeId>)>> = BTreeMap::new();
            for stamp in stamps {
                by_shard
                    .entry(shard_of_group(stamp.0, self.dbs.len()))
                    .or_default()
                    .push(stamp);
            }
            let mut persisted: Vec<GroupId> = Vec::with_capacity(stamps.len());
            for (shard, stamps) in &by_shard {
                let persist = || -> Result<(), ReplError> {
                    let db = match &self.dbs[*shard] {
                        Shard::Redb(db) => db,
                        Shard::Log(log) => {
                            let recs: Vec<(u8, Vec<u8>)> = stamps
                                .iter()
                                .map(|(group, set)| {
                                    replica_log::Rec::Caught {
                                        group: *group,
                                        members: set.iter().map(|n| n.0.clone()).collect(),
                                    }
                                    .encode()
                                })
                                .collect();
                            return log_append(log, &recs);
                        }
                    };
                    let mut txn = db.begin_write().map_err(rdb)?;
                    txn.set_durability(Durability::Immediate);
                    {
                        let mut caught = txn.open_table(R_CAUGHT).map_err(rdb)?;
                        for (group, set) in stamps {
                            let value = r_caught_value(&set.iter().cloned().collect());
                            caught
                                .insert(group.to_string().as_str(), value.as_slice())
                                .map_err(rdb)?;
                        }
                    }
                    txn.commit().map_err(rdb)?;
                    Ok(())
                };
                if let Err(e) = persist() {
                    tracing::warn!(
                        error = %e, shard,
                        "caught-up stamp persist failed; this shard's groups stay pending"
                    );
                } else {
                    persisted.extend(stamps.iter().map(|(g, _)| *g));
                }
            }
            for (group, set) in stamps {
                if persisted.contains(group) {
                    self.caught_up.insert(*group, set.iter().cloned().collect());
                }
            }
            return;
        }
        for (group, set) in stamps {
            self.caught_up.insert(*group, set.iter().cloned().collect());
        }
    }

    /// Every logical key this replica currently holds entries for (ADR 0009 §3): a new
    /// owner reads these at takeover to find the session metadata it inherited, so it can
    /// schedule those sessions' expiry. Only non-empty logs are reported.
    #[must_use]
    pub fn keys(&self) -> Vec<String> {
        self.logs
            .iter()
            .filter(|(_, log)| !log.is_empty())
            .map(|(k, _)| k.clone())
            .collect()
    }

    /// This replica's stored entries for `key`, in offset order (for takeover /
    /// tests). Followers store what they are sent; commit is the leader's notion.
    #[must_use]
    pub fn entries(&self, key: &str) -> Vec<LogEntry> {
        self.logs
            .get(key)
            .map(|log| {
                log.iter()
                    .map(|(offset, (_, record))| LogEntry {
                        offset: *offset,
                        record: record.clone(),
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// This replica's stored entries for `key` **with their writing tags**, in
    /// offset order — what a recovery read carries so the merge can resolve
    /// same-offset conflicts and stale tails (ADR 0042 T7).
    #[must_use]
    pub fn epoch_entries(&self, key: &str) -> Vec<EpochEntry> {
        self.logs
            .get(key)
            .map(|log| {
                log.iter()
                    .map(|(offset, ((epoch, seq), record))| EpochEntry {
                        epoch: *epoch,
                        seq: *seq,
                        offset: *offset,
                        record: record.clone(),
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// One page of [`epoch_entries`](Self::epoch_entries) (#758): the entries with
    /// offset above `after`, in offset order, whose records fit in `max_bytes`,
    /// and whether more remain above the page. The budget is never exceeded
    /// except by a page's single first entry, so a page is at most
    /// `max(max_bytes, one record)`: adding the entry that crosses the budget
    /// could push a page of small entries plus one large message past the peer
    /// frame limit, and that page could then never be sent. Walks the log from
    /// `after`, so paging a long log costs its size once, not once per page.
    ///
    /// A page holds an entry whenever one remains above `after`, whatever its budget.
    /// The catch-up sweep counts on that: it asks for a page of one byte to learn
    /// whether a copy holds anything above an offset
    /// ([`PeerReplicaTransport::holds_above`](crate::repl_net::PeerReplicaTransport::holds_above)).
    #[must_use]
    pub fn epoch_entries_page(
        &self,
        key: &str,
        after: Offset,
        max_bytes: usize,
    ) -> (Vec<EpochEntry>, bool) {
        let Some(log) = self.logs.get(key) else {
            return (Vec::new(), false);
        };
        let mut page = Vec::new();
        let mut bytes = 0usize;
        let mut rest = log
            .range((Excluded(after), std::ops::Bound::Unbounded))
            .peekable();
        while let Some((offset, ((epoch, seq), record))) =
            rest.next_if(|(_, (_, r))| page.is_empty() || bytes + r.len() <= max_bytes)
        {
            page.push(EpochEntry {
                epoch: *epoch,
                seq: *seq,
                offset: *offset,
                record: record.clone(),
            });
            bytes += record.len();
        }
        (page, rest.peek().is_some())
    }
}

impl KeyState {
    /// One pipelined append resolved (ADR 0075): when the key's pipeline
    /// drains, retries resume from the watermark — a failed tail's offsets are
    /// reused at a higher seq, exactly as the serial scheme reused
    /// `committed + 1`.
    fn resolved(&mut self) {
        self.pending = self.pending.saturating_sub(1);
        if self.pending == 0 {
            self.assigned = self.committed;
            self.abort_floor = None;
        }
    }

    /// A write quorum holds this key's truncation up to `mark`. A mark a removal left
    /// ([`ClusterLog::let_go`]) is counted by it when it is not above: a later removal
    /// can have left a higher one while this count was under way.
    fn counted_to(&mut self, mark: Offset) {
        if self.truncated <= mark {
            self.uncounted = false;
        }
    }

    /// The append staged at `offset` failed: it and everything staged above it are
    /// taken back, and it counts as resolved. The watermark does not move; the retries
    /// reuse these offsets at a higher seq (ADR 0042 T7), superseding any replica that
    /// stored a failed attempt.
    fn fail_from(&mut self, offset: Offset) {
        self.abort_floor = Some(self.abort_floor.map_or(offset, |f| f.min(offset)));
        let doomed: Vec<Offset> = self
            .entries
            .range((Excluded(self.committed), Included(self.assigned)))
            .map(|(o, _)| *o)
            .filter(|o| *o >= offset)
            .collect();
        for o in doomed {
            self.entries.remove(&o);
            self.tags.remove(&o);
        }
        self.resolved();
    }
}

/// An append that was submitted and whose wait has not resolved. If the wait is
/// dropped instead, by a caller that gave up or a task that was aborted, the append
/// fails as one without a quorum does. Left staged it would be counted as under way
/// for good: every later append to the key would wait behind its offset, and a log
/// that was replaced would be kept for it ([`ClusterLog::busy`]).
struct Unresolved {
    state: Arc<tokio::sync::Mutex<BTreeMap<String, KeyState>>>,
    notify: Arc<tokio::sync::Notify>,
    key: String,
    /// The life of the key the append was staged in ([`KeyState::incarnation`]).
    incarnation: u64,
    offset: Offset,
    armed: bool,
}

impl Unresolved {
    /// The wait ran to its end and did its own bookkeeping.
    fn resolved(mut self) {
        self.armed = false;
    }
}

impl Drop for Unresolved {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let (key, offset) = (std::mem::take(&mut self.key), self.offset);
        let incarnation = self.incarnation;
        let fail = move |state: &mut BTreeMap<String, KeyState>| {
            // Only the life of the key the append was staged in: removed since, and
            // perhaps created again, the key holds nothing of this append.
            if let Some(ks) = state
                .get_mut(&key)
                .filter(|ks| ks.incarnation == incarnation)
            {
                ks.fail_from(offset);
            }
        };
        if let Ok(mut state) = self.state.try_lock() {
            fail(&mut state);
            drop(state);
            self.notify.notify_waiters();
            return;
        }
        // The state is in use this instant. Without a runtime the process is going
        // down: the append stays counted, on a log that goes down with it, and there
        // is nobody left to wait behind the offset.
        let (state, notify) = (Arc::clone(&self.state), Arc::clone(&self.notify));
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                fail(&mut *state.lock().await);
                notify.notify_waiters();
            });
        }
    }
}

/// Sends replication ops from the lease-holder to its followers.
///
/// The seam between the sans-I/O quorum logic and the wire. A `deliver` returns
/// `true` iff the replica accepted (was reachable and not fenced); the leader
/// counts acks to decide quorum. Best-effort: an unreachable replica is a `false`,
/// not an error.
#[async_trait]
pub trait ReplicaTransport: Send + Sync {
    /// Deliver `op` to `replica` at `epoch`; return whether it accepted.
    ///
    /// A delivery puts its frame on the link when it is first polled, before it waits
    /// for anything, and its time limit runs from then. A takeover's re-commit starts a
    /// follower's deliveries in the order they have to arrive and awaits them
    /// afterwards; it counts on both.
    async fn deliver(&self, replica: &NodeId, epoch: Epoch, op: &ReplOp) -> bool;

    /// Whether a link to `replica` is registered. A delivery that came back with a no
    /// over one was refused, or not answered; one over none was not sent. A link that
    /// has died and was not taken down yet still counts. A transport that cannot tell
    /// says yes.
    fn linked(&self, _replica: &NodeId) -> bool {
        true
    }

    /// The link to `replica`, if one is registered: a count that is another one
    /// for every registration. A reader that keeps what a node said can tell by it
    /// that the link it heard the node over was replaced, also where it never saw
    /// the link gone: the node may have started again in between. A transport that
    /// keeps no count gives 0 for a link that is there.
    fn link(&self, replica: &NodeId) -> Option<u64> {
        self.linked(replica).then_some(0)
    }

    /// Read `replica`'s copy of `key` with what the copy is ([`VouchedRead`]): for a
    /// reader that judges copies by their facts (ADR 0094 D4). `None` if the replica
    /// is unreachable, or cannot be asked: the frames are of a protocol version the
    /// link has to have. The default asks nobody.
    async fn read_vouched(&self, _replica: &NodeId, _key: &str) -> Option<VouchedRead> {
        None
    }

    /// List the keys `replica`'s copy holds of `group`, with what the copy is
    /// ([`GroupListing`]): for a holder that carries a group's keys forward (ADR 0094
    /// D4). `None` if the replica is unreachable, did not answer every page, or cannot
    /// be asked, as for [`read_vouched`](Self::read_vouched). The default asks nobody.
    /// To be asked only of a copy the caller has fenced: see [`GroupListing`].
    async fn list_group(&self, _replica: &NodeId, _group: GroupId) -> Option<GroupListing> {
        None
    }

    /// Whether [`read_vouched`](Self::read_vouched) can be asked of `replica` over its
    /// link as it stands: no when a link to it is up at a protocol version that does
    /// not know the frames. A reader then leaves the replica alone, its fence too: a
    /// copy it can never read never counts. A replica with no link is not ruled out
    /// by this, and a transport that cannot tell says yes.
    fn reads_facts(&self, _replica: &NodeId) -> bool {
        true
    }

    /// Read `replica`'s stored log for `key` (with its truncation low-water), for a new
    /// owner to rebuild the committed log on takeover (workstream F). Returns `None` if
    /// the replica is unreachable. The default supports no recovery-reads (single-node
    /// transports).
    async fn read_replica(&self, _replica: &NodeId, _key: &str) -> Option<ReplicaRead> {
        None
    }

    /// The union of replicated log keys held by every reachable replica
    /// (ADR 0042 T9, exhibit ⑥): a takeover scan's key discovery. Best-effort —
    /// an unreachable replica contributes nothing (its keys are recovered later
    /// via the per-key quorum read wherever a reachable copy exists). The
    /// default supports no key discovery (single-node transports).
    async fn list_remote_keys(&self) -> Vec<String> {
        Vec::new()
    }
}

/// Forward through an [`Arc`](std::sync::Arc) so a test can hold the transport to
/// inject reachability while the [`ClusterLog`] also owns it.
#[async_trait]
impl<T: ReplicaTransport + ?Sized> ReplicaTransport for std::sync::Arc<T> {
    async fn deliver(&self, replica: &NodeId, epoch: Epoch, op: &ReplOp) -> bool {
        (**self).deliver(replica, epoch, op).await
    }

    fn linked(&self, replica: &NodeId) -> bool {
        (**self).linked(replica)
    }

    fn link(&self, replica: &NodeId) -> Option<u64> {
        (**self).link(replica)
    }

    async fn read_vouched(&self, replica: &NodeId, key: &str) -> Option<VouchedRead> {
        (**self).read_vouched(replica, key).await
    }

    async fn list_group(&self, replica: &NodeId, group: GroupId) -> Option<GroupListing> {
        (**self).list_group(replica, group).await
    }

    fn reads_facts(&self, replica: &NodeId) -> bool {
        (**self).reads_facts(replica)
    }

    async fn read_replica(&self, replica: &NodeId, key: &str) -> Option<ReplicaRead> {
        (**self).read_replica(replica, key).await
    }

    async fn list_remote_keys(&self) -> Vec<String> {
        (**self).list_remote_keys().await
    }
}

/// The leader's per-key state: its own copy of the log and the commit watermark.
#[derive(Debug, Default)]
struct KeyState {
    /// Leader's copy (may hold an uncommitted pipelined tail above `committed`).
    entries: BTreeMap<Offset, Vec<u8>>,
    /// The `seq` each held entry was written or re-committed under at THIS log's
    /// epoch (issue #634), maintained beside `entries` at every insert and removal.
    ///
    /// A same-epoch re-delivery — the replica-set rebuild's re-commit, the ADR 0043
    /// catch-up back-fill, the decommission hand-off — must re-send an entry at the
    /// tag it already carries, never lower. A replica treats a same-offset write at
    /// a lower `(epoch, seq)` as a stale attempt and drops it while still acking it
    /// (`is_stale_attempt`), so a lower re-tag silently does nothing on replicas that
    /// hold the entry and plants a DIPPING tag on replicas that did not — and the
    /// recovery merge cuts a copy at its first dip as "a deposed owner's orphan
    /// tail". That is how acked `QoS` 1 publishes were lost in #634.
    tags: BTreeMap<Offset, u64>,
    /// Highest quorum-durable offset. Reads never expose beyond this.
    committed: Offset,
    /// Entries with offset `<= truncated` have been dropped.
    truncated: Offset,
    /// The per-key write-attempt counter (ADR 0042 T7): bumped on every append
    /// call — including failed ones, so a reused offset's next attempt carries a
    /// higher `seq` and supersedes any replica still holding the failed one.
    seq: u64,
    /// Highest offset handed out to an in-flight (pipelined) append (ADR 0075);
    /// `>= committed` while the pipeline is busy, reset to `committed` when it
    /// drains — which is what makes a retry after failure reuse the failed
    /// offset, exactly as the serial scheme did.
    assigned: Offset,
    /// In-flight pipelined appends for this key.
    pending: usize,
    /// The lowest offset that failed in the current pipeline (ADR 0075): every
    /// pending append at or above it fails too (tail-fail — the committed range
    /// stays gap-free by construction). Cleared when the pipeline drains.
    abort_floor: Option<Offset>,
    /// The group's newer log has read this key from the copies
    /// ([`ClusterLog::settle`]): nothing staged here commits any more.
    sealed: bool,
    /// Which life of the key this state is: set by the first append submitted to it,
    /// never used twice. A key can be removed while an append to it is under way, and
    /// created again by the next one; the wait of the first then finds this state under
    /// its key's name, and must leave it alone.
    incarnation: u64,
    /// The key was removed under a chain that is not sealed
    /// ([`ClusterLog::let_go`]), and the mark that removal left, `truncated`, is not
    /// known to be held by a write quorum: no offset is handed out until one holds it
    /// ([`ClusterLog::count_start`]).
    uncounted: bool,
    /// This state began with a removal's mark ([`ClusterLog::let_go`]). A later
    /// removal of the key on this log keeps a mark too, sealed chain or not: a
    /// truncation up to the first mark can still be on its way to a follower, and a
    /// key begun again at offset 1 would lie below it there. The log that replaces
    /// this one needs no such memory: it writes at a higher epoch, and a truncation
    /// of this log's that comes late is refused by the fence.
    marked: bool,
}

/// Why [`ClusterLog::submit_open`] took nothing. The record comes back.
#[derive(Debug)]
pub enum Refused {
    /// The log is [closed](ClusterLog::close): the group has a newer one.
    Closed(Vec<u8>),
    /// The key was removed under a chain that is not sealed, and the mark that removal
    /// left is not held by a write quorum yet ([`ClusterLog::count_start`]).
    StartNotCounted(Vec<u8>),
}

/// The source of [`KeyState::incarnation`].
static INCARNATIONS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The submit half's view of the owner's own durability (ADR 0075): either
/// already known (inline apply, or a closed writer reading as not-durable) or
/// pending on the shared writer's completion.
enum LocalAck {
    /// The self-ack outcome is already known.
    Done(bool),
    /// The op is queued on the ADR 0071 writer; the receiver resolves when its
    /// batch commits (or fails / the writer shuts down — read as not durable).
    Pending(oneshot::Receiver<bool>),
}

/// The write (and recovery-read) quorum of one group's ordered replica set
/// (ADR 0080 §4). Normally a majority of the set. While a replication-factor
/// change is open, the set is the larger of the old and new sets and the smaller
/// is its prefix; an op then needs a majority of the whole set **and** a
/// majority of the prefix (the Raft joint-consensus rule), so it intersects any
/// later quorum of either set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Quorum {
    /// Whether each member of the ordered set lies in the prefix.
    in_prefix: Vec<bool>,
    /// Acks needed from the whole set.
    need: usize,
    /// Acks needed from the prefix; 0 outside a change.
    need_prefix: usize,
}

impl Quorum {
    /// A majority of a set of `width` members.
    #[must_use]
    pub fn majority(width: usize) -> Self {
        Self {
            in_prefix: vec![true; width],
            need: width / 2 + 1,
            need_prefix: 0,
        }
    }

    /// The joint rule over a set of `width` members whose first `prefix` form the
    /// other set. A prefix as wide as the set is just a majority.
    #[must_use]
    pub fn joint(width: usize, prefix: usize) -> Self {
        let prefix = prefix.min(width);
        if prefix == width {
            return Self::majority(width);
        }
        Self {
            in_prefix: (0..width).map(|i| i < prefix).collect(),
            need: width / 2 + 1,
            need_prefix: prefix / 2 + 1,
        }
    }

    /// Acks needed from the whole set.
    #[must_use]
    pub fn need(&self) -> usize {
        self.need
    }

    /// Whether the member at `index` of the ordered set lies in the prefix.
    #[must_use]
    pub fn in_prefix(&self, index: usize) -> bool {
        self.in_prefix.get(index).copied().unwrap_or(false)
    }

    /// Whether a joint rule is in force.
    #[must_use]
    pub fn is_joint(&self) -> bool {
        self.need_prefix > 0
    }

    /// Whether `tally` meets the rule.
    #[must_use]
    pub fn met(&self, tally: Tally) -> bool {
        tally.all >= self.need && tally.prefix >= self.need_prefix
    }

    /// Whether the members at `indices` of the ordered set meet the rule.
    #[must_use]
    pub fn met_by(&self, indices: impl IntoIterator<Item = usize>) -> bool {
        let mut tally = Tally::default();
        for i in indices {
            tally.add(self.in_prefix(i));
        }
        self.met(tally)
    }
}

/// Acks counted toward a [`Quorum`]: all of them, and those from the prefix.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tally {
    all: usize,
    prefix: usize,
}

impl Tally {
    /// Count one ack from a member inside or outside the prefix.
    pub fn add(&mut self, in_prefix: bool) {
        self.all += 1;
        self.prefix += usize::from(in_prefix);
    }
}

/// The lease-holder's quorum-replicated [`ReplicatedLog`].
///
/// Constructed for the node that currently holds the group's [`OwnershipLease`];
/// it assigns offsets and quorum-replicates each append across the replica set
/// before committing. See the module docs for the contract.
pub struct ClusterLog<T: ReplicaTransport> {
    local: NodeId,
    lease: OwnershipLease,
    followers: Vec<NodeId>,
    /// Whether the owner, and each of `followers` by index, lies in the joint
    /// prefix; with `quorum`, how acks are counted (ADR 0080 §4).
    local_in_prefix: bool,
    followers_in_prefix: Vec<bool>,
    quorum: Quorum,
    transport: T,
    /// Arc'd so a pipelined append's durability wait (ADR 0075) can carry a
    /// `'static` handle to the commit watermark without borrowing the log.
    state: Arc<tokio::sync::Mutex<BTreeMap<String, KeyState>>>,
    /// Wakes parked pipelined appends whenever any append resolves, so
    /// in-order commits cascade (ADR 0075).
    commit_notify: Arc<tokio::sync::Notify>,
    /// The node's own **durable** replica copy (ADR 0042 T8, exhibit ④). When
    /// attached, the owner's self-ack counts toward a write quorum only after
    /// the op is durably applied here — so an acked entry exists on a full
    /// quorum of durable copies, and a restarted owner's recovery read (which
    /// includes its own copy) cannot lose it. `None` keeps the volatile
    /// self-ack (single-node/in-memory harnesses).
    local_store: Option<Arc<std::sync::Mutex<ReplicaState>>>,
    /// The node-wide durable-write serializer (ADR 0071): when attached, the
    /// owner's local ack is routed through this channel into the shared writer
    /// task, which drains concurrent owner appends (across all groups) and
    /// follower replica applies into ONE fsync'd `apply_batch` transaction —
    /// group commit for the owner path, mirroring ADR 0027's follower half.
    /// `None` falls back to the inline one-op apply against `local_store`.
    writer: Option<mpsc::UnboundedSender<DurableWrite>>,
    /// Start the follower fan-out before the owner's own write is durable
    /// (experimental; [`overlap_replication`] is the process default).
    overlap: bool,
    /// Set once the group has a newer log ([`close`](Self::close)): this one then
    /// gives out no offset. What it has under way may still commit, until the newer
    /// log reads the key ([`settle`](Self::settle)).
    closed: Arc<std::sync::atomic::AtomicBool>,
    /// The highest seq this log has given out or taken over, for any key.
    seq_high: Arc<std::sync::atomic::AtomicU64>,
    /// Every seq this log gives out is above this: what the log it replaced had
    /// reached ([`with_seq_base`](Self::with_seq_base)).
    seq_base: u64,
    /// Whether a re-commit sends a follower the top entry by itself, and nothing below
    /// it unless the follower took that one ([`with_top_alone`](Self::with_top_alone)).
    top_alone: bool,
    /// What a write needs beside its quorum ([`with_holder_copy`](Self::with_holder_copy)).
    /// Read by [`counted`] and [`follows`] only.
    write_rule: WriteRule,
}

/// What a write needs beside the group's quorum to count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteRule {
    /// Nothing: the holder's own copy is one vote among the others.
    AnyQuorum,
    /// The holder's own copy, which also goes first: a write it did not take is sent
    /// to no follower.
    HolderFirst,
}

/// Whether a write is counted: the group's quorum rule over `acks`, and, in a log
/// whose holder's copy is in every acknowledgement, that copy (`local`) among them.
fn counted(quorum: &Quorum, rule: WriteRule, local: bool, acks: Tally) -> bool {
    (local || rule == WriteRule::AnyQuorum) && quorum.met(acks)
}

/// Whether the followers are sent a write that the holder's own copy answered with
/// `local`: always, except in a log that puts the holder's copy first, where a write
/// that copy did not take goes to nobody.
fn follows(rule: WriteRule, local: bool) -> bool {
    local || rule == WriteRule::AnyQuorum
}

// Manual Debug so the transport `T` need not be `Debug` (the trait requires
// `ClusterLog` itself to be); the transport is opaque to the log's identity.
impl<T: ReplicaTransport> std::fmt::Debug for ClusterLog<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterLog")
            .field("local", &self.local)
            .field("lease", &self.lease)
            .field("followers", &self.followers)
            .field("quorum", &self.quorum)
            .finish_non_exhaustive()
    }
}

impl<T: ReplicaTransport> ClusterLog<T> {
    /// A log for `lease.holder` (which must be `local`) over `replica_set` (which
    /// includes `local`), with a majority quorum.
    ///
    /// # Panics
    /// Panics if `local` is not in `replica_set`, or is not the lease-holder — a
    /// `ClusterLog` only exists on the owner.
    #[must_use]
    pub fn new(local: NodeId, lease: OwnershipLease, replica_set: &[NodeId], transport: T) -> Self {
        assert!(
            replica_set.contains(&local),
            "the local node must be in its own replica set"
        );
        assert_eq!(
            lease.holder, local,
            "a ClusterLog is the lease-holder's log"
        );
        let mut log = Self {
            local,
            lease,
            followers: Vec::new(),
            local_in_prefix: true,
            followers_in_prefix: Vec::new(),
            quorum: Quorum::majority(replica_set.len()),
            transport,
            state: Arc::new(tokio::sync::Mutex::new(BTreeMap::new())),
            commit_notify: Arc::new(tokio::sync::Notify::new()),
            local_store: None,
            writer: None,
            overlap: overlap_replication(),
            closed: Arc::default(),
            seq_high: Arc::default(),
            seq_base: 0,
            top_alone: false,
            write_rule: WriteRule::AnyQuorum,
        };
        log.set_quorum(replica_set, Quorum::majority(replica_set.len()));
        log
    }

    /// Place `replica_set`'s members under `quorum`: the followers in set order,
    /// and which of them (and the owner) lie in the joint prefix.
    fn set_quorum(&mut self, replica_set: &[NodeId], quorum: Quorum) {
        self.followers.clear();
        self.followers_in_prefix.clear();
        for (i, node) in replica_set.iter().enumerate() {
            if *node == self.local {
                self.local_in_prefix = quorum.in_prefix(i);
            } else {
                self.followers.push(node.clone());
                self.followers_in_prefix.push(quorum.in_prefix(i));
            }
        }
        self.quorum = quorum;
    }

    /// Count this log's writes and re-commits under the joint rule of a live
    /// replication-factor change (ADR 0080 §4): `replica_set` (the one this log
    /// was built over) is the larger set, and its first `prefix` members the
    /// smaller one.
    #[must_use]
    pub fn with_joint_prefix(mut self, replica_set: &[NodeId], prefix: usize) -> Self {
        self.set_quorum(replica_set, Quorum::joint(replica_set.len(), prefix));
        self
    }

    /// A fresh tally holding the owner's own ack if `local` is true.
    fn tally_with_local(&self, local: bool) -> Tally {
        let mut tally = Tally::default();
        if local {
            tally.add(self.local_in_prefix);
        }
        tally
    }

    /// Attach the node's own durable replica copy (ADR 0042 T8): see the field
    /// docs — self-acks become durable-or-not-counted.
    #[must_use]
    pub fn with_local_store(mut self, store: Arc<std::sync::Mutex<ReplicaState>>) -> Self {
        self.local_store = Some(store);
        self
    }

    /// Override the overlapped-replication default ([`overlap_replication`]).
    #[must_use]
    pub fn with_overlap(mut self, overlap: bool) -> Self {
        self.overlap = overlap;
        self
    }

    /// Route the owner's local acks through the node-wide durable-write
    /// serializer (ADR 0071): concurrent owner appends across groups — and the
    /// follower's replica applies — share one fsync per batch instead of paying
    /// one each. Only meaningful with a local store attached; without one the
    /// volatile self-ack never touches disk and the writer is ignored.
    #[must_use]
    pub fn with_owner_writer(mut self, writer: mpsc::UnboundedSender<DurableWrite>) -> Self {
        self.writer = Some(writer);
        self
    }

    /// [`with_owner_writer`](Self::with_owner_writer) taking an `Option` — the
    /// builder form call sites that may or may not have a serializer need.
    #[must_use]
    pub fn maybe_owner_writer(
        mut self,
        writer: Option<mpsc::UnboundedSender<DurableWrite>>,
    ) -> Self {
        self.writer = writer;
        self
    }

    /// Apply `op` to the node's own durable replica copy and report whether the
    /// owner's self-ack may count toward quorum (ADR 0042 T8). Without an
    /// attached copy the (volatile) self-ack stands, as before.
    ///
    /// With a writer attached (ADR 0071) the apply is queued to the shared
    /// group-commit task and awaited — same result semantics, one fsync per
    /// concurrent batch, and the fsync runs on the blocking pool instead of
    /// this async worker thread. A closed writer (shutdown) reads as NOT
    /// durable — fail closed, matching the follower path.
    async fn local_ack(&self, epoch: Epoch, op: &ReplOp) -> bool {
        match self.local_ack_split(epoch, op) {
            LocalAck::Done(b) => b,
            LocalAck::Pending(rx) => rx.await.unwrap_or(false),
        }
    }

    /// One pipelined append resolved (ADR 0075): when the key's pipeline
    /// drains, retries resume from the watermark — a failed tail's offsets are
    /// reused at a higher seq, exactly as the serial scheme reused
    /// `committed + 1`.
    fn pipeline_resolved(ks: &mut KeyState) {
        ks.resolved();
    }

    /// The submit half of [`local_ack`](Self::local_ack) (ADR 0075): hands the
    /// op to the writer (or applies it inline) WITHOUT awaiting durability, so
    /// a pipelined submit can enqueue same-key ops in offset order — the
    /// writer's FIFO then preserves it — while the wait rides in the pending.
    fn local_ack_split(&self, epoch: Epoch, op: &ReplOp) -> LocalAck {
        match (&self.writer, &self.local_store) {
            (Some(writer), Some(_)) => {
                let (tx, rx) = oneshot::channel();
                if writer.send((epoch, op.clone(), tx.into())).is_err() {
                    // Writer gone (shutdown): fail closed, matching the
                    // follower path.
                    LocalAck::Done(false)
                } else {
                    LocalAck::Pending(rx)
                }
            }
            (_, Some(store)) => LocalAck::Done(
                store
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .apply(epoch, op),
            ),
            (_, None) => LocalAck::Done(true),
        }
    }

    /// A log whose committed state is **recovered** from `logs` — per key, the
    /// entries a new owner gathered from a quorum of the replica set after a
    /// takeover (workstream F). Each key's commit watermark is the highest recovered
    /// offset and the truncation low-water is just below the lowest, so reads return
    /// exactly the recovered live range and appends continue from the watermark.
    ///
    /// # Panics
    /// As [`new`](Self::new).
    #[must_use]
    pub fn recovered(
        local: NodeId,
        lease: OwnershipLease,
        replica_set: &[NodeId],
        transport: T,
        logs: BTreeMap<String, Vec<LogEntry>>,
    ) -> Self {
        assert!(
            replica_set.contains(&local),
            "the local node must be in its own replica set"
        );
        assert_eq!(
            lease.holder, local,
            "a ClusterLog is the lease-holder's log"
        );
        let mut state = BTreeMap::new();
        for (key, entries) in logs {
            let mut ks = KeyState::default();
            let mut lowest: Option<Offset> = None;
            for entry in entries {
                lowest = Some(lowest.map_or(entry.offset, |l| l.min(entry.offset)));
                ks.committed = ks.committed.max(entry.offset);
                ks.entries.insert(entry.offset, entry.record);
                // The re-commit convention (ADR 0042 T7) of a log that replaced none:
                // recovered entries were re-delivered with seqs 1..=n, so appends
                // continue above them.
                ks.seq += 1;
                ks.tags.insert(entry.offset, ks.seq);
            }
            ks.truncated = lowest.map_or(0, |l| l.saturating_sub(1));
            ks.assigned = ks.committed;
            state.insert(key, ks);
        }
        let mut log = Self {
            local,
            lease,
            followers: Vec::new(),
            local_in_prefix: true,
            followers_in_prefix: Vec::new(),
            quorum: Quorum::majority(replica_set.len()),
            transport,
            state: Arc::new(tokio::sync::Mutex::new(state)),
            commit_notify: Arc::new(tokio::sync::Notify::new()),
            local_store: None,
            writer: None,
            overlap: overlap_replication(),
            closed: Arc::default(),
            seq_high: Arc::default(),
            seq_base: 0,
            top_alone: false,
            write_rule: WriteRule::AnyQuorum,
        };
        log.set_quorum(replica_set, Quorum::majority(replica_set.len()));
        log
    }

    /// The acks a write needs from the whole replica set.
    #[must_use]
    pub fn quorum(&self) -> usize {
        self.quorum.need()
    }

    /// The group's quorum rule, joint while a factor change is open.
    #[must_use]
    pub fn quorum_rule(&self) -> &Quorum {
        &self.quorum
    }

    /// The leadership epoch this log writes at (its lease's epoch).
    #[must_use]
    pub fn epoch(&self) -> Epoch {
        self.lease.epoch
    }

    /// The group has a newer log, built over another replica set or lease. This one
    /// gives out no offset from now on: the new log recovers each key from the copies
    /// and gives the next offsets out itself. What this one has under way can still
    /// commit, until the new log reads the key ([`settle`](Self::settle)). Answers the
    /// highest seq this log reached, for the new one to start above
    /// ([`with_seq_base`](Self::with_seq_base)).
    pub fn close(&self) -> u64 {
        use std::sync::atomic::Ordering::SeqCst;
        self.closed.store(true, SeqCst);
        self.seq_high.load(SeqCst).max(self.seq_base)
    }

    /// Whether the group has a newer log ([`close`](Self::close)).
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The group's newer log is about to read `key` from the copies. Wait, for `wait`
    /// at most, until this log has nothing under way for the key, and then let nothing
    /// staged for it commit. Called on a [closed](Self::close) log.
    ///
    /// An append that was under way when the log was replaced is so either
    /// acknowledged before the new log reads, and then a write quorum holds it for that
    /// read to find, or it is not acknowledged at all. It used to be acknowledged
    /// whenever its answers came in, also after the new log had read without it and
    /// given its offset to another record. The wait is why it is seldom refused: an
    /// append with nobody to send it again, a Will for one, would be lost by a refusal.
    pub async fn settle(&self, key: &str, wait: std::time::Duration) {
        let idle = async {
            loop {
                let resolved = self.commit_notify.notified();
                tokio::pin!(resolved);
                resolved.as_mut().enable();
                let busy = self
                    .state
                    .lock()
                    .await
                    .get(key)
                    .is_some_and(|ks| ks.pending > 0);
                if !busy {
                    return;
                }
                resolved.await;
            }
        };
        let _ = tokio::time::timeout(wait, idle).await;
        if let Some(ks) = self.state.lock().await.get_mut(key) {
            ks.sealed = true;
        }
        self.commit_notify.notify_waiters();
    }

    /// Wait, for `wait` at most, until this log has nothing under way for any key. It
    /// seals nothing: what is still under way afterwards goes on, and
    /// [`settle`](Self::settle) is what stops it for a key.
    ///
    /// A fence for the whole group at a newer epoch (ADR 0094 D4 step 1) makes every
    /// copy refuse what this log still has on its way. Waiting first lets those
    /// writes land, as [`settle`](Self::settle) does for one key: an append with nobody
    /// to send it again would be lost by the refusal.
    pub async fn quiesce(&self, wait: std::time::Duration) {
        let idle = async {
            loop {
                let resolved = self.commit_notify.notified();
                tokio::pin!(resolved);
                resolved.as_mut().enable();
                let busy = self.state.lock().await.values().any(|ks| ks.pending > 0);
                if !busy {
                    return;
                }
                resolved.await;
            }
        };
        let _ = tokio::time::timeout(wait, idle).await;
    }

    /// Whether anything is still under way on this log, for any key. A log that cannot
    /// be asked right now counts as busy.
    #[must_use]
    pub fn busy(&self) -> bool {
        self.state
            .try_lock()
            .map_or(true, |state| state.values().any(|ks| ks.pending > 0))
    }

    /// Give out seqs above `base` only: what the log this one replaces had reached
    /// ([`close`](Self::close)). A write of that log can still be on its way to a copy;
    /// under an equal tag it would replace what this log wrote at the same offset.
    #[must_use]
    pub fn with_seq_base(mut self, base: u64) -> Self {
        self.seq_base = base;
        self
    }

    /// Send a re-commit's top entry to a follower by itself and wait for the answer;
    /// a follower that does not take it is sent nothing below it. For a cluster whose
    /// copies can refuse now and take writes a moment later, as a store whose barrier
    /// lifts does (ADR 0094 D5): sent the whole burst, such a copy keeps the top at its
    /// old tag and takes the entries below at the new ones. It costs every re-commit
    /// one more round trip to each follower, so it comes on with those rules.
    #[must_use]
    pub fn with_top_alone(mut self, on: bool) -> Self {
        self.top_alone = on;
        self
    }

    /// Count a write only when this node's own copy holds it, and send no follower a
    /// write that copy did not take: the write rule of a log over an agreed replica
    /// set (ADR 0094 D2).
    ///
    /// It is what lets a takeover read the holder's copy alone
    /// (`cluster_store::agreed`): every write this log ever counted is on that copy,
    /// and no other copy holds an attempt at this epoch that the holder's copy never
    /// took, whose tag a later life of the holder could give out again. It goes for
    /// every counted write: an append, a re-commit and its empty fence, a truncation
    /// mark, a key's start above a floor, and a durable truncation. A `Local`-tier
    /// append then means the holder's own durable copy and nothing else. Overlapped
    /// replication, which sends before the own copy has answered, is off in such a log.
    #[must_use]
    pub fn with_holder_copy(mut self, on: bool) -> Self {
        self.write_rule = if on {
            WriteRule::HolderFirst
        } else {
            WriteRule::AnyQuorum
        };
        self
    }

    /// `seq` was given out or taken over.
    fn note_seq(&self, seq: u64) {
        self.seq_high
            .fetch_max(seq, std::sync::atomic::Ordering::SeqCst);
    }

    /// Seed `key`'s committed state from `entries` recovered from a quorum of
    /// replicas on takeover (workstream F), with `floor` the highest **truncation
    /// low-water** seen across the recovery reads. Idempotent and non-clobbering:
    /// only a key with no state yet is seeded, so a re-recovery or a concurrent
    /// builder is a no-op.
    ///
    /// Appends continue from the recovered watermark **or `floor`, whichever is
    /// higher** (ADR 0042 T6, exhibit ②): a fully-truncated queue legitimately
    /// merges *empty*, but restarting its offset space at 1 would put every new
    /// acked write at or below some replica's durable truncation watermark — and
    /// any later recovery reading that replica silently drops those offsets. The
    /// key's offset space is monotonic across owners, truncation included.
    pub async fn seed_key(
        &self,
        key: &str,
        entries: Vec<EpochEntry>,
        floor: Offset,
        seq_floor: u64,
    ) {
        if entries.is_empty() && floor == 0 && seq_floor == 0 {
            return;
        }
        let mut state = self.state.lock().await;
        let ks = state.entry(key.to_string()).or_default();
        if !ks.entries.is_empty() || ks.committed != 0 {
            return; // already has state — do not clobber
        }
        let mut lowest: Option<Offset> = None;
        for entry in entries {
            lowest = Some(lowest.map_or(entry.offset, |l| l.min(entry.offset)));
            ks.committed = ks.committed.max(entry.offset);
            ks.entries.insert(entry.offset, entry.record);
            // Each entry keeps the tag `recommit_tagged` re-delivered it under, so a
            // later catch-up re-sends it at that tag rather than a lower one (#634).
            ks.tags.insert(entry.offset, entry.seq);
            ks.seq = ks.seq.max(entry.seq);
        }
        // Continue ABOVE every seq this epoch has already used for the key — including
        // ones only a replica still holds (#634). Counting the recovered entries was
        // right only when recovery ran at a NEW epoch, where any seq outranks the old
        // tags; a replica-set rebuild recovers at the SAME epoch, and counting from `n`
        // stamped the next appends below the tags already on disk.
        ks.seq = ks.seq.max(seq_floor);
        self.note_seq(ks.seq);
        // Recovered entries all sit above `floor` (the merge dropped anything at
        // or below it), so both watermarks are at least `floor`.
        ks.committed = ks.committed.max(floor);
        ks.truncated = lowest.map_or(floor, |l| l.saturating_sub(1)).max(floor);
    }
}

impl<T: ReplicaTransport> ClusterLog<T> {
    /// The owner's committed entries for `key`, in offset order — the source a
    /// catch-up re-commit re-delivers (ADR 0043 P1). Never exposes the
    /// uncommitted tail.
    pub async fn committed_entries(&self, key: &str) -> Vec<LogEntry> {
        let state = self.state.lock().await;
        let Some(ks) = state.get(key) else {
            return Vec::new();
        };
        ks.entries
            .range(..=ks.committed)
            .map(|(offset, record)| LogEntry {
                offset: *offset,
                record: record.clone(),
            })
            .collect()
    }

    /// The tag every entry of a re-delivered base carries at THIS epoch (issue
    /// #634) — one rule for the rebuild's re-commit, the catch-up back-fill and the
    /// decommission hand-off, so none of them can disagree.
    ///
    /// An entry already tagged at this epoch keeps its seq; everything else (an
    /// older epoch's copy, or an entry whose tag is unknown) takes the next seq in
    /// offset order, which is the ADR 0042 T7 takeover convention unchanged. Either
    /// way the result is strictly increasing along offsets, raising a seq only where
    /// it must — so the re-delivered copy is exactly as ordered as the one it
    /// replaces, never dips, and never outranks a later in-flight append the way
    /// re-tagging ABOVE the counter would.
    ///
    /// The count starts above the seqs of the log this one replaced
    /// ([`with_seq_base`](Self::with_seq_base)), not at 1: that log may have been
    /// re-committing the same key at this epoch, numbering from 1 as well, and a
    /// delivery of its still on the way would land under an equal tag.
    #[must_use]
    pub fn retag(&self, entries: &[EpochEntry]) -> Vec<EpochEntry> {
        self.retag_above(entries, 0)
    }

    /// [`retag`](Self::retag), with every seq above `above` as well: for a takeover
    /// that read copies holding tags of this epoch up to `above`. They are what an
    /// earlier try of the same takeover left, which may have merged other copies and
    /// so put other records at these offsets. Numbered from the same start, this try's
    /// records would stand under that try's tags on the copies that took both, and
    /// beside them on a copy that took only the first.
    fn retag_above(&self, entries: &[EpochEntry], above: u64) -> Vec<EpochEntry> {
        let mut prev = self.seq_base.max(above);
        entries
            .iter()
            .map(|e| {
                let seq = if e.epoch == self.lease.epoch {
                    e.seq.max(prev + 1)
                } else {
                    prev + 1
                };
                prev = seq;
                EpochEntry {
                    epoch: self.lease.epoch,
                    seq,
                    offset: e.offset,
                    record: e.record.clone(),
                }
            })
            .collect()
    }

    /// [`committed_entries`](Self::committed_entries) with each entry's tag at this
    /// epoch (issue #634) — what a same-epoch re-delivery must re-send. An entry with
    /// no recorded tag reads as epoch 0, which `recommit_tagged` numbers in order.
    pub async fn committed_entries_tagged(&self, key: &str) -> Vec<EpochEntry> {
        let state = self.state.lock().await;
        let Some(ks) = state.get(key) else {
            return Vec::new();
        };
        ks.entries
            .range(..=ks.committed)
            .map(|(offset, record)| {
                let seq = ks.tags.get(offset).copied();
                EpochEntry {
                    epoch: seq.map_or(0, |_| self.lease.epoch),
                    seq: seq.unwrap_or(0),
                    offset: *offset,
                    record: record.clone(),
                }
            })
            .collect()
    }

    /// The owner's truncation low-water for `key` (`0` if untracked) — a catch-up
    /// re-commit fans this to the replicas too (ADR 0043 P1): a back-filled copy
    /// whose history starts above 1 is only gap-free once its watermark says the
    /// missing prefix was acked away, not lost.
    pub async fn committed_floor(&self, key: &str) -> Offset {
        self.state
            .lock()
            .await
            .get(key)
            .map_or(0, |ks| ks.truncated)
    }

    /// Re-commit `key`'s committed log to ONE node (ADR 0043 P3): the
    /// decommission hand-off. Every committed entry is re-delivered to `target`
    /// at [`retag`](Self::retag)'s tag — the tag it already carries at this epoch,
    /// or the next seq in offset order under a new one (issue #634; a target
    /// already holding an offset at a higher `(epoch, seq)` keeps its version),
    /// followed by the truncation
    /// floor so an acked-away prefix reads as truncated, not missing. Additive
    /// and best-effort: no quorum gate — the requesting drain verifies by
    /// reading the target back, and re-asks while its content falls short.
    pub async fn recommit_key_to(&self, key: &str, target: &NodeId) {
        let floor = self.committed_floor(key).await;
        let entries = self.retag(&self.committed_entries_tagged(key).await);
        if entries.is_empty() && floor == 0 {
            return;
        }
        // Each entry at the tag it already carries (#634), so the target's copy can
        // never dip below the owner's and the other replicas'.
        for entry in &entries {
            let op = ReplOp::Append {
                key: key.to_string(),
                offset: entry.offset,
                seq: entry.seq,
                record: entry.record.clone(),
            };
            let _ = self.transport.deliver(target, self.lease.epoch, &op).await;
        }
        if floor > 0 {
            let op = ReplOp::Truncate {
                key: key.to_string(),
                up_to: floor,
            };
            let _ = self.transport.deliver(target, self.lease.epoch, &op).await;
        }
    }
}

impl<T: ReplicaTransport + Clone + 'static> ClusterLog<T> {
    /// Send `op` to `nodes` at once, this node's own copy included if it is one of them.
    /// Yields each node's index with whether it accepted.
    fn send_to(&self, nodes: &[NodeId], op: &ReplOp) -> tokio::task::JoinSet<(usize, bool)> {
        let mut sends = tokio::task::JoinSet::new();
        let epoch = self.lease.epoch;
        for (i, node) in nodes.iter().enumerate() {
            if *node == self.local {
                match self.local_ack_split(epoch, op) {
                    LocalAck::Done(accepted) => sends.spawn(async move { (i, accepted) }),
                    LocalAck::Pending(rx) => {
                        sends.spawn(async move { (i, rx.await.unwrap_or(false)) })
                    }
                };
                continue;
            }
            let (transport, node, op) = (self.transport.clone(), node.clone(), op.clone());
            sends.spawn(async move { (i, transport.deliver(&node, epoch, &op).await) });
        }
        sends
    }

    /// Start `key`'s offsets above `floor`, unless it has a record. A write quorum has the
    /// start on disk first, as a truncation up to it: a copy that begins above offset 1
    /// without one reads as a copy with a hole ([`ReplicaState::complete`]). That goes for
    /// a start this log took over from a recovery as well, which may have found it on one
    /// copy only.
    ///
    /// Nothing may append to `key` until this returns: the truncation would drop it.
    ///
    /// # Errors
    /// [`ReplError::NoQuorum`]. This log's own view of the key has not moved then. The
    /// copies that took the truncation keep it, which does no harm: the next try
    /// truncates up to the same floor or a higher one.
    pub async fn start_above(&self, key: &str, floor: Offset) -> Result<(), ReplError> {
        let floor = match self.state.lock().await.get(key) {
            Some(ks) if !ks.entries.is_empty() || ks.pending > 0 => return Ok(()),
            Some(ks) => floor.max(ks.committed),
            None => floor,
        };
        if floor == 0 {
            return Ok(());
        }
        let op = ReplOp::Truncate {
            key: key.to_string(),
            up_to: floor,
        };
        // Everyone at once, this node's own copy among them, at index 0. Or, where the
        // holder's copy goes first, that copy alone and then the followers.
        let mut acks = Tally::default();
        let (set, first) = if self.write_rule == WriteRule::HolderFirst {
            if !self.local_ack(self.lease.epoch, &op).await {
                return Err(ReplError::NoQuorum);
            }
            acks.add(self.local_in_prefix);
            (self.followers.clone(), 0)
        } else {
            let mut set = vec![self.local.clone()];
            set.extend(self.followers.iter().cloned());
            (set, 1)
        };
        let mut sends = self.send_to(&set, &op);
        while !self.quorum.met(acks) {
            match sends.join_next().await {
                Some(Ok((i, true))) if i < first => acks.add(self.local_in_prefix),
                Some(Ok((i, true))) => acks.add(self.followers_in_prefix[i - first]),
                Some(_) => {}
                None => return Err(ReplError::NoQuorum),
            }
        }
        sends.detach_all(); // the rest still get theirs
        let mut state = self.state.lock().await;
        let ks = state.entry(key.to_string()).or_default();
        // A removal's mark at or below this floor was counted with it (`let_go`).
        ks.counted_to(floor);
        ks.committed = ks.committed.max(floor);
        ks.truncated = ks.truncated.max(floor);
        ks.assigned = ks.assigned.max(floor);
        Ok(())
    }

    /// This node, the followers and `members`, each once.
    fn everyone(&self, members: &BTreeSet<NodeId>) -> Vec<NodeId> {
        let mut nodes: BTreeSet<&NodeId> = members.iter().chain(&self.followers).collect();
        nodes.insert(&self.local);
        nodes.into_iter().cloned().collect()
    }

    /// The first half of letting go of `key`, whose one live record is at `last`: this
    /// node and every one of `members` confirms, durably, that it dropped everything
    /// before `last`. So what a member that then misses the second half,
    /// [`forget_on`](Self::forget_on), keeps is the record at `last` or a truncation
    /// mark, never something older. (Except a copy that already missed the removal of a
    /// 1.3.0 owner, after which the offsets started over: what that one keeps is older
    /// and has a higher offset, and only the second half clears it away.)
    ///
    /// `members` are asked whether they are in the replica set or not. One outside it
    /// can hold a copy from when it was, and come back into the set with it.
    ///
    /// # Errors
    /// [`ReplError::Backend`] naming the members that did not confirm.
    pub async fn drop_before(
        &self,
        members: &BTreeSet<NodeId>,
        key: &str,
        last: Offset,
    ) -> Result<(), ReplError> {
        let nodes = self.everyone(members);
        let mut sends = self.send_to(
            &nodes,
            &ReplOp::Truncate {
                key: key.to_string(),
                up_to: last.saturating_sub(1),
            },
        );
        let mut silent: BTreeSet<usize> = (0..nodes.len()).collect();
        while let Some(answer) = sends.join_next().await {
            if let Ok((i, true)) = answer {
                silent.remove(&i);
            }
        }
        if !silent.is_empty() {
            let silent: Vec<&str> = silent.iter().map(|i| nodes[*i].0.as_ref()).collect();
            return Err(ReplError::Backend(format!(
                "{} did not confirm letting go of what came before offset {last}",
                silent.join(", ")
            )));
        }
        Ok(())
    }

    /// Raise the fence of this node's own copy, for `key`'s group, to this log's epoch,
    /// and answer when the copy holds it durably (ADR 0094 D4 step 1). It is a
    /// truncation up to 0: it changes no data, and it goes through the writer every
    /// write to the copy goes through, so what was queued before it is in the copy
    /// when it answers and what comes after at an older epoch is refused. `false`
    /// when the copy refused or could not store it. It touches no key of this log.
    pub async fn fence_own_copy(&self, key: &str) -> bool {
        let fence = ReplOp::Truncate {
            key: key.to_string(),
            up_to: 0,
        };
        self.local_ack(self.lease.epoch, &fence).await
    }

    /// Tell `nodes` to drop `key`, at this log's epoch, all at once: nodes that are
    /// not this log's followers, which a removal through the log does not reach.
    /// Whether each did is not judged, only that it has answered or not.
    pub async fn remove_on(&self, nodes: &[NodeId], key: &str) {
        let removal = ReplOp::Remove {
            key: key.to_string(),
        };
        let mut sends = self.send_to(nodes, &removal);
        while sends.join_next().await.is_some() {}
    }

    /// The second half of letting go of `key`: the record at `last` goes, on this node and
    /// `members`. Whether it did is not waited for, only that each has answered or not.
    ///
    /// Answers `false`, with the record still there, when it is no longer the last one.
    pub async fn forget_on(&self, members: &BTreeSet<NodeId>, key: &str, last: Offset) -> bool {
        {
            let mut state = self.state.lock().await;
            if state
                .get(key)
                .is_none_or(|ks| ks.committed != last || ks.pending > 0)
            {
                return false;
            }
            // Also a key this log has let go (`KeyState::marked`): what is forgotten
            // here starts again above its group's floor, which is above its mark.
            state.remove(key);
        }
        let mut sends = self.send_to(
            &self.everyone(members),
            &ReplOp::Remove {
                key: key.to_string(),
            },
        );
        while sends.join_next().await.is_some() {}
        true
    }

    /// Re-commit a recovered log to a **write quorum** at this owner's epoch
    /// ([ADR 0042](../../../docs/adr/0042-durable-plane-stress-harness.md) T6,
    /// exhibit ②).
    ///
    /// A takeover merge can *adopt* an entry that lives on a single replica — an
    /// orphan a crashed owner's partial fan-out left behind, contiguous with the
    /// committed run and therefore indistinguishable from it. Building on an
    /// adopted base without restoring its quorum spread lets the **next** takeover
    /// gap out at that offset when its read quorum misses the orphan-holder, and
    /// the merge's contiguity rule then discards the acked tail above the gap.
    ///
    /// So before a recovered key is served or appended to, every recovered entry
    /// is re-delivered to the followers (idempotent: same offset, same bytes) at
    /// this owner's **new epoch** — which also advances the followers' group
    /// fences — and each entry must reach the write quorum (the owner's own copy
    /// counts as one ack, as on [`append`](Self::append)). An owner that cannot
    /// re-commit its base must not serve it: the caller propagates
    /// [`ReplError::NoQuorum`] and recovery is retried on the next touch, the
    /// ADR 0017 posture.
    ///
    /// # Errors
    /// [`ReplError::NoQuorum`] if any recovered entry cannot reach the quorum.
    pub async fn recommit_key(&self, key: &str, entries: &[LogEntry]) -> Result<(), ReplError> {
        let untagged: Vec<EpochEntry> = entries
            .iter()
            .map(|e| EpochEntry {
                epoch: 0,
                seq: 0,
                offset: e.offset,
                record: e.record.clone(),
            })
            .collect();
        self.recommit_tagged(key, &untagged).await.map(|_| ())
    }

    /// A truncation of `key` up to `up_to`, at this log's epoch, counted like a write:
    /// this node's own copy first, then every follower at once. Whether a write quorum
    /// holds it durably.
    async fn truncate_counted(&self, key: &str, up_to: Offset) -> bool {
        let mark = ReplOp::Truncate {
            key: key.to_string(),
            up_to,
        };
        let local = self.local_ack(self.lease.epoch, &mark).await;
        if !follows(self.write_rule, local) {
            return false;
        }
        let mut acks = self.tally_with_local(local);
        let mut inflight = tokio::task::JoinSet::new();
        for (f, follower) in self.followers.iter().enumerate() {
            let transport = self.transport.clone();
            let follower = follower.clone();
            let epoch = self.lease.epoch;
            let op = mark.clone();
            inflight.spawn(async move { (f, transport.deliver(&follower, epoch, &op).await) });
        }
        while let Some(res) = inflight.join_next().await {
            if let Ok((f, true)) = res {
                acks.add(self.followers_in_prefix[f]);
            }
        }
        counted(&self.quorum, self.write_rule, local, acks)
    }

    /// Remove `key` and keep a mark where it ended: the removal of a group whose
    /// chain is not sealed (ADR 0094, task T8, choice 7). A plain removal leaves
    /// nothing, and the key's next life starts at offset 1; a member of an earlier set
    /// that missed the removal still holds the old life's mark, and the takeover that
    /// reads it drops every offset of the new life at or below that mark.
    ///
    /// The mark is the key's committed top, and the next life is numbered above it.
    /// Never higher: a mark above what was committed, on this node's copy alone,
    /// would hide what the next holder acknowledges at those offsets, for the next
    /// holder numbers on from what it reads. (The `Local` tier commits on this copy
    /// alone, and its top can do the same: ADR 0094, "What it does not fix".) An
    /// attempt that failed, or was under way, above the top is left where it is: the
    /// next life writes over it, at a higher tag.
    ///
    /// The mark goes to this node's own copy first and then to every follower, all
    /// awaited. When the write rule counts it the key may live again at once. When
    /// not, the key is given no offset until [`count_start`](Self::count_start) has
    /// put the mark on a write quorum: a follower that missed the mark and took the
    /// next life's appends would hold the old life with the new one written over its
    /// start, and as the next holder serve that.
    ///
    /// What was under way for the key belongs to the life that ended, and is refused.
    /// A key nothing was committed to has nothing to keep a mark at, and is removed
    /// as before.
    ///
    /// # Errors
    /// None of its own: the removal answers as `remove` does, counted or not.
    pub async fn let_go(&self, key: &str) -> Result<(), ReplError> {
        let top = {
            let mut state = self.state.lock().await;
            let top = state
                .get(key)
                .map_or(0, |ks| ks.committed.max(ks.truncated));
            if top > 0 {
                let left = KeyState {
                    committed: top,
                    truncated: top,
                    assigned: top,
                    seq: state.get(key).map_or(0, |ks| ks.seq),
                    uncounted: true,
                    marked: true,
                    ..KeyState::default()
                };
                state.insert(key.to_owned(), left);
            }
            top
        };
        if top == 0 {
            return self.remove_plain(key).await;
        }
        // A wait parked behind an earlier offset of the old life looks again, and
        // finds that its key is not the one it was staged in.
        self.commit_notify.notify_waiters();
        if self.truncate_counted(key, top).await {
            self.start_counted(key, top).await;
        } else {
            tracing::debug!(
                key,
                mark = top,
                "a removal's mark reached no write quorum: the key gets no offset until one holds it"
            );
        }
        Ok(())
    }

    /// The removal that leaves nothing of `key`: its state here, and its rows on this
    /// node's own copy and on every follower. Nobody's answer is judged.
    async fn remove_plain(&self, key: &str) -> Result<(), ReplError> {
        {
            let mut state = self.state.lock().await;
            // Whether the key's count of attempts outlives it. A count begun again
            // gives the record at offset k an attempt number of k or more above the
            // log's base. A copy that misses this removal keeps the old life's tags,
            // and it takes the next life's record at an equal or higher tag only: at
            // a lower one it answers for the record and stores nothing
            // (`is_stale_attempt`). So the count can go where every tag the old life
            // left is at most its offset above the base, which is so exactly while
            // the count has not run ahead of the committed top: no attempt failed
            // or is under way, in this life or in an earlier one whose count was
            // kept. Else it stays, and the next life is numbered on from it. A key
            // that once had a failed attempt therefore keeps its count through
            // every later removal on this log, and has to.
            let ahead = |ks: &KeyState| ks.seq.saturating_sub(self.seq_base) > ks.committed;
            if let Some(ks) = state.remove(key).filter(ahead) {
                let count = KeyState {
                    seq: ks.seq,
                    ..KeyState::default()
                };
                state.insert(key.to_owned(), count);
            }
        }
        // A wait parked behind an earlier offset looks again, and finds its key gone.
        self.commit_notify.notify_waiters();
        let op = ReplOp::Remove {
            key: key.to_owned(),
        };
        let _ = self.local_ack(self.lease.epoch, &op).await;
        for follower in &self.followers {
            let _ = self
                .transport
                .deliver(follower, self.lease.epoch, &op)
                .await;
        }
        Ok(())
    }

    /// Put the mark a removal left for `key` ([`let_go`](Self::let_go)) on a write
    /// quorum, at this log's epoch, so that the key may be given offsets again. A key
    /// whose mark is counted, or that holds none, needs nothing.
    ///
    /// # Errors
    /// [`ReplError::NoQuorum`]: no write quorum holds the mark, and the key stays
    /// without offsets, as an append without a quorum is refused.
    pub async fn count_start(&self, key: &str) -> Result<(), ReplError> {
        let mark = match self.state.lock().await.get(key) {
            Some(ks) if ks.uncounted => ks.truncated,
            // Counted by another caller, or removed for good since.
            _ => return Ok(()),
        };
        if !self.truncate_counted(key, mark).await {
            return Err(ReplError::NoQuorum);
        }
        self.start_counted(key, mark).await;
        Ok(())
    }

    /// A write quorum holds `key`'s mark up to `mark`: the key may live again,
    /// unless a later removal has left a higher mark meanwhile.
    async fn start_counted(&self, key: &str, mark: Offset) {
        if let Some(ks) = self.state.lock().await.get_mut(key) {
            ks.counted_to(mark);
        }
    }

    /// Put `key`'s truncation mark, `floor`, on a write quorum of this log's set, at
    /// this log's epoch.
    ///
    /// A takeover reads the mark with the entries, and kept it in memory only: the
    /// copies it read from had it, and its own copy and the new members did not. An
    /// owner that then came back by its own copy alone, which ADR 0094 D4 lets a
    /// holder do, started the key's offsets below the mark the older copies still
    /// held, and the next recovery that read one of those dropped everything the
    /// owner had acknowledged since.
    ///
    /// # Errors
    /// [`ReplError::NoQuorum`] when no write quorum took it.
    pub async fn commit_floor(&self, key: &str, floor: Offset) -> Result<(), ReplError> {
        if self.truncate_counted(key, floor).await {
            Ok(())
        } else {
            tracing::warn!(
                key,
                floor,
                epoch = self.lease.epoch,
                "a takeover could not put the key's truncation mark on a write quorum; \
                 refusing to serve the key"
            );
            Err(ReplError::NoQuorum)
        }
    }

    /// [`recommit_tagged`](Self::recommit_tagged), with the truncation mark the
    /// recovery read: the mark goes to a write quorum first
    /// ([`commit_floor`](Self::commit_floor)), then the entries. A mark of 0 is none.
    /// With a mark and no entry the mark's round is all there is: it has raised the
    /// fences of a quorum as the empty re-commit would. The entries are numbered above
    /// `above`, the highest seq of this epoch on any copy the recovery read
    /// (`retag_above`); 0 when it read none.
    ///
    /// The mark and the entries are counted in two rounds, so they can land on two
    /// different quorums. A later read finds both all the same: every read rule meets
    /// every acknowledgement of this epoch, the mark's and the entries' alike.
    ///
    /// # Errors
    /// [`ReplError::NoQuorum`] as for the two.
    pub async fn recommit_with_floor(
        &self,
        key: &str,
        entries: &[EpochEntry],
        floor: Offset,
        above: u64,
    ) -> Result<Vec<EpochEntry>, ReplError> {
        if floor > 0 {
            self.commit_floor(key, floor).await?;
            if entries.is_empty() {
                return Ok(Vec::new());
            }
        }
        self.recommit_numbered(key, self.retag_above(entries, above))
            .await
    }

    /// [`recommit_key`](Self::recommit_key) over a TAGGED base (issue #634): each
    /// entry is re-delivered at [`retag`](Self::retag)'s tag, and the entries as
    /// re-delivered are returned so the caller seeds the log with the tags the
    /// replicas now hold. The owner's own counter and per-entry tags move up to
    /// match whatever was sent, success or not: a delivery that reached some
    /// replica before quorum failed has still been stored there.
    ///
    /// # Errors
    /// [`ReplError::NoQuorum`] as for [`recommit_key`](Self::recommit_key).
    pub async fn recommit_tagged(
        &self,
        key: &str,
        entries: &[EpochEntry],
    ) -> Result<Vec<EpochEntry>, ReplError> {
        self.recommit_numbered(key, self.retag(entries)).await
    }

    /// Re-deliver `entries` at the tags they carry, which are this epoch's.
    async fn recommit_numbered(
        &self,
        key: &str,
        entries: Vec<EpochEntry>,
    ) -> Result<Vec<EpochEntry>, ReplError> {
        // Noted before anything is sent: a log that replaces this one meanwhile has to
        // start above these seqs too.
        if let Some(top) = entries.last() {
            self.note_seq(top.seq);
        }
        let result = self.recommit_retagged(key, &entries).await;
        if let Some(ks) = self.state.lock().await.get_mut(key) {
            for e in &entries {
                if ks.entries.contains_key(&e.offset) {
                    let tag = ks.tags.entry(e.offset).or_insert(e.seq);
                    *tag = (*tag).max(e.seq);
                }
                ks.seq = ks.seq.max(e.seq);
            }
            self.note_seq(ks.seq);
        }
        result.map(|()| entries)
    }

    async fn recommit_retagged(&self, key: &str, entries: &[EpochEntry]) -> Result<(), ReplError> {
        if entries.is_empty() {
            // #168: an empty recovered log is NOT a licence to serve without fencing.
            // Re-committing entries is what advances the followers' group fences to this
            // owner's epoch (each `apply` bumps the fence), which is what fences out a
            // deposed-but-alive old owner. Skipping that on an empty log left the window
            // the audit flagged: the old owner could still reach quorum on the key at its
            // stale epoch, ack a publisher, and be overwritten by this owner's offset 1.
            //
            // So run a fence round even with nothing to re-commit: a `Truncate up_to = 0`
            // is a data no-op on a 1-based log (it retains every offset `> 0`) but routes
            // through `apply`, advancing each follower's fence to this epoch. It must reach
            // the same write quorum a real re-commit would — an owner that cannot fence to
            // quorum must not serve (ADR 0042 T6, ADR 0017).
            return if self.truncate_counted(key, 0).await {
                Ok(())
            } else {
                tracing::warn!(
                    key,
                    epoch = self.lease.epoch,
                    "takeover fence (empty recovered log) could not reach quorum; refusing \
                     to serve the key (#168, ADR 0042 T6)"
                );
                Err(ReplError::NoQuorum)
            };
        }
        // From the top down, on the owner's own copy and on each follower (ADR 0094 D8).
        // Whenever the re-commit stops, what it re-tagged on a copy is then the top of
        // that copy, with no new tag below an old one, and the next owner's merge reads
        // tags that rise along the offsets. (A follower that takes the top entry, loses
        // the next frames and takes later ones, over a link that came back in between,
        // is the exception; this owner sees it in the answers, and tries the re-commit
        // again if it has no quorum without that follower.) Going from the lowest offset up left
        // new tags below old ones, and the merge took the old ones, acknowledged
        // entries, for a deposed owner's tail and cut them. Each entry goes out at the
        // tag `retag` chose: under a NEW epoch that is n rising seqs (ADR 0042 T7),
        // from 1 or from above the seqs of a log this one replaced, superseding every
        // older copy; under the SAME epoch it is the tag the entry
        // already carries, so the delivery is a pure re-apply (#634).
        let recommit_op = |entry: &EpochEntry| ReplOp::Append {
            key: key.to_string(),
            offset: entry.offset,
            seq: entry.seq,
            record: entry.record.clone(),
        };
        // The owner's copy counts only once the entry is applied to it (durable, ADR
        // 0042 T8), one entry after the other. It stops at the first write its copy
        // refuses: going on would put new tags below the old one it left there.
        let mut acks = vec![Tally::default(); entries.len()];
        let mut stored = vec![false; entries.len()];
        for (i, entry) in entries.iter().enumerate().rev() {
            stored[i] = self.local_ack(self.lease.epoch, &recommit_op(entry)).await;
            acks[i] = self.tally_with_local(stored[i]);
            if !stored[i] {
                break;
            }
        }
        // Where the holder's copy goes first, a re-commit that copy did not take whole
        // goes to no follower.
        if !follows(self.write_rule, stored.iter().all(|took| *took)) {
            tracing::warn!(
                key,
                epoch = self.lease.epoch,
                "the holder's own copy did not take a takeover's re-commit; refusing to serve \
                 the recovered log"
            );
            return Err(ReplError::NoQuorum);
        }
        // One task for each follower (`send_top_down`).
        let top_alone = self.top_alone;
        let mut inflight = tokio::task::JoinSet::new();
        for (f, follower) in self.followers.iter().enumerate() {
            let transport = self.transport.clone();
            let follower = follower.clone();
            let epoch = self.lease.epoch;
            let ops: Vec<ReplOp> = entries.iter().rev().map(recommit_op).collect();
            inflight.spawn(async move {
                let accepted = send_top_down(&transport, &follower, epoch, &ops, top_alone).await;
                (f, accepted)
            });
        }
        while let Some(res) = inflight.join_next().await {
            if let Ok((f, accepted)) = res {
                // `accepted` is in the order sent: the top entry first.
                for (i, _) in accepted.iter().rev().enumerate().filter(|(_, ok)| **ok) {
                    acks[i].add(self.followers_in_prefix[f]);
                }
            }
        }
        let all_counted = (acks.iter().zip(&stored))
            .all(|(acks, took)| counted(&self.quorum, self.write_rule, *took, *acks));
        if all_counted {
            Ok(())
        } else {
            tracing::warn!(
                key,
                epoch = self.lease.epoch,
                "takeover re-commit could not reach quorum; refusing to serve the recovered log (ADR 0042 T6)"
            );
            Err(ReplError::NoQuorum)
        }
    }
}

/// Send one follower a re-commit's entries, `ops`, top entry first, and say which it
/// took, in that order.
///
/// With `top_alone` the top entry goes by itself and is answered first, and a follower
/// that does not take it is sent nothing below it ([`ClusterLog::with_top_alone`]).
/// The others are started in order, and a delivery puts its frame on the link when it
/// starts, so the follower is sent them, and applies them, top down as well. Their
/// answers are awaited together.
async fn send_top_down<T: ReplicaTransport>(
    transport: &T,
    follower: &NodeId,
    epoch: Epoch,
    ops: &[ReplOp],
    top_alone: bool,
) -> Vec<bool> {
    let mut accepted = Vec::with_capacity(ops.len());
    let mut ops = ops.iter();
    if top_alone {
        if let Some(top) = ops.next() {
            accepted.push(transport.deliver(follower, epoch, top).await);
        }
        if accepted.first() != Some(&true) {
            accepted.resize(accepted.len() + ops.len(), false);
            return accepted;
        }
    }
    let mut sent = Vec::with_capacity(ops.len());
    for op in ops {
        let mut delivery = transport.deliver(follower, epoch, op);
        let started =
            std::future::poll_fn(|cx| std::task::Poll::Ready(delivery.as_mut().poll(cx))).await;
        sent.push((delivery, started));
    }
    for (delivery, started) in sent {
        accepted.push(match started {
            std::task::Poll::Ready(accepted) => accepted,
            std::task::Poll::Pending => delivery.await,
        });
    }
    accepted
}

/// One stored entry together with its writing tags (ADR 0042 T7): the leadership
/// `epoch` it was delivered under and the leader's per-key attempt `seq`. The
/// tags order every version of an offset — across owners (epoch) and across
/// attempts that reused an offset within one owner (seq) — which is what lets a
/// recovery merge pick the surviving version instead of trusting read order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EpochEntry {
    /// The leadership epoch the entry was delivered under.
    pub epoch: Epoch,
    /// The leader's per-key write-attempt counter at delivery.
    pub seq: u64,
    /// The entry's offset in the key's log.
    pub offset: Offset,
    /// The record bytes.
    pub record: Vec<u8>,
}

/// One replica's read for recovery: its truncation low-water and its stored
/// entries, tagged (ADR 0042 T7).
#[derive(Debug, Clone, Default)]
pub struct ReplicaRead {
    /// The replica's truncation low-water for the key (ADR 0018 phase 3b).
    pub watermark: Offset,
    /// Whether the replica's copy is gap-free (ADR 0043 P1,
    /// [`ReplicaState::complete`]): a recovery merge requires at least one
    /// complete read — a hollow joiner's copy contributes entries but never
    /// authority. Reads from pre-P1 peers arrive as `false` (conservative).
    pub complete: bool,
    /// The replica's stored entries for the key, in offset order, with tags.
    pub entries: Vec<EpochEntry>,
}

/// A copy's read with what the copy is ([`ReplicaTransport::read_vouched`]): the reader
/// judges the copy by its facts, entry by entry (ADR 0094 D4).
#[derive(Debug, Clone, Default)]
pub struct VouchedRead {
    /// The read. Its `complete` says that the key is gap-free on the copy, and
    /// nothing else: no stamp and no set went into it.
    pub read: ReplicaRead,
    /// What the copy of the key's group is, read under the lock the entries were
    /// read under.
    pub facts: CopyFacts,
}

/// Merge per-replica reads of one key's log into its recovered committed log: drop any
/// entry at or below the **highest truncation low-water** seen, take the union of the
/// rest by offset — resolving a same-offset conflict to the **highest `(epoch, seq)`**
/// version (ADR 0042 T7) — and keep the contiguous run from the lowest present,
/// stopping at the first gap **or the first `(epoch, seq)` regression**.
///
/// A gap marks an uncommitted tail: the owner commits offsets in order, so it cannot
/// have committed past a missing offset; reading from a **quorum** guarantees every
/// committed entry is seen (any committed entry is on ≥ quorum replicas, which intersect
/// any quorum read). The low-water filter is what stops a **stale replica** — one that
/// was down and missed a truncation — from resurrecting an already-acked prefix: the
/// recovering owner's own (current) watermark is among the reads, so a truncated offset
/// is excluded even if the stale replica still holds it (ADR 0018 phase 3b).
///
/// The tag rules are the log-matching property (ADR 0042 T7, exhibit ③): a committed
/// log's tags are non-decreasing along offsets, so (a) when two replicas hold
/// **different versions of one offset** — a failed attempt whose reuse one replica
/// missed, or a deposed owner's write superseded at a higher epoch — the higher tag is
/// the surviving version, never whichever replica happened to be read first; and (b) an
/// entry whose tag **regresses** below its predecessor's is a deposed owner's orphan
/// adopted above a newer owner's write — a stale tail, truncated rather than served
/// (the retained face: a recovered retained value can never regress behind an acked
/// one).
#[must_use]
pub fn merge_replica_logs(reads: &[ReplicaRead]) -> Vec<LogEntry> {
    merge_replica_logs_tagged(reads)
        .into_iter()
        .map(|e| LogEntry {
            offset: e.offset,
            record: e.record,
        })
        .collect()
}

/// [`merge_replica_logs`] keeping each surviving entry's `(epoch, seq)` — the tag a
/// same-epoch re-commit must re-send it under (issue #634).
#[must_use]
pub fn merge_replica_logs_tagged(reads: &[ReplicaRead]) -> Vec<EpochEntry> {
    let low_water = reads.iter().map(|r| r.watermark).max().unwrap_or(0);
    let mut by_offset: BTreeMap<Offset, (Epoch, u64, Vec<u8>)> = BTreeMap::new();
    for r in reads {
        for entry in &r.entries {
            if entry.offset > low_water {
                let newer = match by_offset.get(&entry.offset) {
                    Some((epoch, seq, _)) => (entry.epoch, entry.seq) > (*epoch, *seq),
                    None => true,
                };
                if newer {
                    by_offset.insert(entry.offset, (entry.epoch, entry.seq, entry.record.clone()));
                }
            }
        }
    }
    let mut out = Vec::new();
    let mut expected: Option<Offset> = None;
    let mut high: Option<(Epoch, u64)> = None;
    for (offset, (epoch, seq, record)) in by_offset {
        if let Some(e) = expected {
            if offset != e {
                break; // a gap — the rest is an uncommitted tail
            }
        }
        if let Some(h) = high {
            if (epoch, seq) < h {
                break; // a tag regression — a deposed owner's stale orphan tail
            }
        }
        expected = Some(offset + 1);
        high = Some((epoch, seq));
        out.push(EpochEntry {
            epoch,
            seq,
            offset,
            record,
        });
    }
    out
}

impl<T: ReplicaTransport + Clone + 'static> ClusterLog<T> {
    // One straight-line pipeline stage (submit → wait → in-order commit);
    // splitting it would scatter the ordering invariants it exists to keep
    // adjacent (ADR 0075).
    //
    /// [`ReplicatedLog::submit_tiered`], unless this log was [closed](Self::close) or
    /// the key was [let go](Self::let_go) and its mark is not counted: then nothing is
    /// staged or sent, and the record comes back, for the group's newer log or for
    /// another try once the mark is counted.
    ///
    /// Whoever holds the pending has to drive it: the group's newer log waits for it
    /// before it reads the key ([`settle`](Self::settle)).
    ///
    /// # Errors
    /// [`Refused`], with the record.
    #[allow(clippy::too_many_lines)]
    pub async fn submit_open(
        &self,
        key: &str,
        record: Vec<u8>,
        tier: DurabilityTier,
    ) -> Result<PendingAppend, Refused> {
        // ADR 0072: `Local` returns once the owner's OWN durable copy has the
        // op (required acks = 1, and the local ack only counts when durable —
        // ADR 0042 T8 — so this is single-copy durability, not zero-copy);
        // replication to followers continues detached, best-effort. `Relaxed`
        // is an ACK-GATE tier handled above this layer; here it appends with
        // full quorum semantics, exactly like `Quorum`.
        let local_only = matches!(tier, DurabilityTier::Local);
        // Stage timing (mqttd_durable_stage_seconds): local_durable runs from here.
        let submitted = std::time::Instant::now();
        // SUBMIT (ADR 0075): under a SHORT lock — assign the next offset,
        // stage the entry, and hand the op to the shared writer, whose FIFO
        // then preserves same-key offset order. No durability is awaited here,
        // so a session's whole window can be in flight at once.
        let incarnation;
        let (offset, op, local) = {
            let mut state = self.state.lock().await;
            let ks = state.entry(key.to_owned()).or_default();
            // The seq is noted before the log is found open: a close that reads the
            // high-water after this has it, and one that came before is seen here.
            let seq = ks.seq.max(self.seq_base) + 1;
            self.note_seq(seq);
            // A closed log first: its mark is not this log's to count any more.
            if self.closed.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(Refused::Closed(record));
            }
            if ks.uncounted {
                return Err(Refused::StartNotCounted(record));
            }
            if ks.incarnation == 0 {
                ks.incarnation =
                    INCARNATIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
            }
            incarnation = ks.incarnation;
            if ks.assigned < ks.committed {
                ks.assigned = ks.committed;
            }
            let offset = ks.assigned + 1;
            ks.assigned = offset;
            ks.pending += 1;
            ks.entries.insert(offset, record.clone());
            // Every attempt gets a fresh seq (ADR 0042 T7) — a retry that
            // reuses this offset after a failure supersedes the failed attempt
            // everywhere.
            ks.seq = seq;
            ks.tags.insert(offset, ks.seq);
            let op = ReplOp::Append {
                key: key.to_owned(),
                offset,
                seq: ks.seq,
                record,
            };
            let local = self.local_ack_split(self.lease.epoch, &op);
            (offset, op, local)
        };

        // WAIT: everything below runs without the state lock, concurrently
        // with later submits. The future captures only Arc'd plain state, the
        // writer's completion, and the transport — never a store handle — so
        // whoever drives it (the session lane, a hub-owned task) carries the
        // right teardown semantics for free (ADR 0061 / issue #242).
        let state = Arc::clone(&self.state);
        let notify = Arc::clone(&self.commit_notify);
        let transport = self.transport.clone();
        let followers = self.followers.clone();
        let followers_in_prefix = self.followers_in_prefix.clone();
        let local_in_prefix = self.local_in_prefix;
        let epoch = self.lease.epoch;
        let quorum = self.quorum.clone();
        let overlap = self.overlap;
        let write_rule = self.write_rule;
        let key = key.to_owned();
        let unresolved = Unresolved {
            state: Arc::clone(&self.state),
            notify: Arc::clone(&self.commit_notify),
            key: key.clone(),
            incarnation,
            offset,
            armed: true,
        };
        let wait = async move {
            // Fan out to every follower **concurrently** and count acks until
            // the requirement is met — the leader's own copy is one ack,
            // counted only once it is DURABLY applied (ADR 0042 T8). A slow or
            // wedged replica does not serialize the append: once the
            // requirement is met the remaining deliveries are abandoned (their
            // frames were already sent, so a reachable replica still applies
            // them for best-effort spread).
            // OVERLAP (experimental, `MQTTD_REPLICATION_OVERLAP`): start the
            // follower fan-out BEFORE awaiting the local write, so the leader's
            // and followers' barriers run concurrently instead of in series.
            // The ack rule below is unchanged — the same tally, counted only
            // after the local outcome is known — so this moves timing only.
            let mut inflight = tokio::task::JoinSet::new();
            let overlapped = !local_only && overlap && follows(write_rule, false);
            if overlapped {
                for (f, follower) in followers.iter().enumerate() {
                    let transport = transport.clone();
                    let follower = follower.clone();
                    let op = op.clone();
                    inflight
                        .spawn(async move { (f, transport.deliver(&follower, epoch, &op).await) });
                }
            }
            let local_durable = match local {
                LocalAck::Done(b) => b,
                LocalAck::Pending(rx) => rx.await.unwrap_or(false),
            };
            let local_at = std::time::Instant::now();
            crate::stage_timing::record(
                crate::stage_timing::Stage::LocalDurable,
                local_at.duration_since(submitted),
            );
            let mut acks = Tally::default();
            if local_durable {
                acks.add(local_in_prefix);
            }
            // `Local` needs the owner's own copy only; the others the group's
            // quorum rule, joint while a factor change is open (ADR 0080 §4).
            // Where the holder's copy goes first, a write it did not take is sent to no
            // follower, and the one vote of a `Local` append can only be that copy.
            let met_now = |acks: Tally| {
                if local_only {
                    acks.all >= 1
                } else {
                    counted(&quorum, write_rule, local_durable, acks)
                }
            };
            if !met_now(acks) {
                if !overlapped && follows(write_rule, local_durable) {
                    for (f, follower) in followers.iter().enumerate() {
                        let transport = transport.clone();
                        let follower = follower.clone();
                        let op = op.clone();
                        inflight.spawn(async move {
                            (f, transport.deliver(&follower, epoch, &op).await)
                        });
                    }
                }
                while !met_now(acks) {
                    match inflight.join_next().await {
                        Some(Ok((f, true))) => acks.add(followers_in_prefix[f]),
                        // A reject/unreachable, or a delivery task that failed —
                        // keep waiting for the other followers.
                        Some(Ok((_, false)) | Err(_)) => {}
                        // Every follower has reported; not reached.
                        None => break,
                    }
                }
            } else if local_only {
                // A Local-tier append satisfied by the owner's copy must still
                // start its replication, detached and best-effort — the entry
                // reaching followers is what lets a later owner recover it if
                // this node's disk dies.
                for follower in &followers {
                    let transport = transport.clone();
                    let follower = follower.clone();
                    let op = op.clone();
                    tokio::spawn(async move {
                        let _ = transport.deliver(&follower, epoch, &op).await;
                    });
                }
            }
            let met = met_now(acks);
            let quorum_at = std::time::Instant::now();
            if met {
                crate::stage_timing::record(
                    crate::stage_timing::Stage::Quorum,
                    quorum_at.duration_since(local_at),
                );
            }

            // COMMIT, strictly in offset order (ADR 0075): a success is only
            // ever reported at or below the watermark, so an acked append can
            // never be retroactively lost to an earlier offset's failure; a
            // failure fails every staged offset above it (tail-fail) and the
            // committed range stays gap-free by construction.
            loop {
                let notified = notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                {
                    let mut guard = state.lock().await;
                    let Some(ks) = guard
                        .get_mut(&key)
                        .filter(|ks| ks.incarnation == incarnation)
                    else {
                        // The key was removed mid-flight (session discard), and
                        // perhaps created again by a later append: there is no
                        // watermark left to commit into, and the new one is not
                        // this append's.
                        return Err(ReplError::NoQuorum);
                    };
                    if ks.abort_floor.is_some_and(|floor| offset >= floor) {
                        // An earlier offset failed under us: tail-fail.
                        ks.entries.remove(&offset);
                        ks.tags.remove(&offset);
                        Self::pipeline_resolved(ks);
                        notify.notify_waiters();
                        return Err(ReplError::NoQuorum);
                    }
                    if !met || ks.sealed {
                        // Not durable, or the group's newer log has read the key
                        // without this append (`settle`): fail this offset and
                        // everything staged above it. Do not advance the watermark; the retries
                        // reuse these offsets at a higher seq (ADR 0042 T7),
                        // superseding any replica that stored a failed attempt.
                        ks.fail_from(offset);
                        notify.notify_waiters();
                        return Err(ReplError::NoQuorum);
                    }
                    if ks.committed + 1 == offset {
                        ks.committed = offset;
                        crate::stage_timing::record(
                            crate::stage_timing::Stage::Order,
                            quorum_at.elapsed(),
                        );
                        Self::pipeline_resolved(ks);
                        notify.notify_waiters();
                        return Ok(offset);
                    }
                    // An earlier offset is still pending: park until any
                    // append resolves, then re-check.
                }
                notified.await;
            }
        };
        Ok(PendingAppend::new(async move {
            let result = wait.await;
            unresolved.resolved();
            result
        }))
    }
}

#[async_trait]
impl<T: ReplicaTransport + Clone + 'static> ReplicatedLog for ClusterLog<T> {
    type Key = String;

    async fn append(&self, key: &String, record: Vec<u8>) -> Result<Offset, ReplError> {
        self.append_tiered(key, record, DurabilityTier::Quorum)
            .await
    }

    async fn append_tiered(
        &self,
        key: &String,
        record: Vec<u8>,
        tier: DurabilityTier,
    ) -> Result<Offset, ReplError> {
        self.submit_tiered(key, record, tier).await.await
    }

    async fn submit_tiered(
        &self,
        key: &String,
        mut record: Vec<u8>,
        tier: DurabilityTier,
    ) -> PendingAppend {
        loop {
            match self.submit_open(key, record, tier).await {
                Ok(pending) => return pending,
                // The key was let go: its mark is counted first, and without a
                // quorum for it the append is refused as one without a quorum is.
                Err(Refused::StartNotCounted(back)) if self.count_start(key).await.is_ok() => {
                    record = back;
                }
                // Or the group has a newer log. Whoever routes by group asks for it
                // and submits there; a caller that holds this one is refused.
                Err(_) => return PendingAppend::ready(Err(ReplError::NoQuorum)),
            }
        }
    }

    async fn read(
        &self,
        key: &String,
        after: Offset,
        limit: usize,
    ) -> Result<Vec<LogEntry>, ReplError> {
        let state = self.state.lock().await;
        let Some(ks) = state.get(key) else {
            return Ok(Vec::new());
        };
        // Only committed entries are visible, and only above `after`.
        Ok(ks
            .entries
            .range((Excluded(after), Included(ks.committed)))
            .take(limit)
            .map(|(offset, record)| LogEntry {
                offset: *offset,
                record: record.clone(),
            })
            .collect())
    }

    async fn live_range(&self, key: &String) -> Result<Option<(Offset, Offset)>, ReplError> {
        // O(1) from the watermarks: the live committed range is (truncated,
        // committed], i.e. low = truncated + 1, high = committed.
        let state = self.state.lock().await;
        Ok(state.get(key).and_then(|ks| {
            (ks.committed > ks.truncated).then_some((ks.truncated + 1, ks.committed))
        }))
    }

    async fn truncate_durable(&self, key: &String, up_to: Offset) -> Result<(), ReplError> {
        // Do not clamp and claim success for a prefix beyond known committed data.
        // A lazy QoS 1 truncate may already have changed the local watermark, but
        // that is NOT a quorum certificate: still replicate this operation on retry.
        {
            let state = self.state.lock().await;
            if state.get(key).is_none_or(|ks| up_to > ks.committed) {
                return Err(ReplError::Backend(
                    "durable truncate exceeds the committed watermark".into(),
                ));
            }
        }
        let op = ReplOp::Truncate {
            key: key.clone(),
            up_to,
        };
        let local = self.local_ack(self.lease.epoch, &op).await;
        if !follows(self.write_rule, local) {
            return Err(ReplError::NoQuorum);
        }
        let mut acks = self.tally_with_local(local);
        for (f, follower) in self.followers.iter().enumerate() {
            if self
                .transport
                .deliver(follower, self.lease.epoch, &op)
                .await
            {
                acks.add(self.followers_in_prefix[f]);
            }
        }
        if !counted(&self.quorum, self.write_rule, local, acks) {
            return Err(ReplError::NoQuorum);
        }
        if let Some(ks) = self.state.lock().await.get_mut(key) {
            drop_through(&mut ks.entries, up_to);
            drop_through(&mut ks.tags, up_to);
            ks.truncated = ks.truncated.max(up_to);
        }
        Ok(())
    }

    async fn truncate(&self, key: &String, up_to: Offset) -> Result<(), ReplError> {
        let mut state = self.state.lock().await;
        let mut op = None;
        if let Some(ks) = state.get_mut(key) {
            // Never truncate past the commit watermark.
            let up = up_to.min(ks.committed);
            drop_through(&mut ks.entries, up);
            drop_through(&mut ks.tags, up);
            ks.truncated = ks.truncated.max(up);
            op = Some(ReplOp::Truncate {
                key: key.clone(),
                up_to: up,
            });
        }
        drop(state);
        // Local-first and lazy: propagate best-effort, do not gate on acks. The
        // node's own durable copy truncates too (ADR 0042 T8) — best-effort, since
        // a failure only leaves a lower watermark (the safe direction). The
        // followers are told concurrently: the caller (the hub's truncate
        // flusher) holds one of a few slots for the whole call, so a sequential
        // fan-out made every truncate cost the SUM of the round trips.
        if let Some(op) = op {
            let _ = self.local_ack(self.lease.epoch, &op).await;
            let mut sends = tokio::task::JoinSet::new();
            for follower in &self.followers {
                let transport = self.transport.clone();
                let follower = follower.clone();
                let op = op.clone();
                let epoch = self.lease.epoch;
                sends.spawn(async move { transport.deliver(&follower, epoch, &op).await });
            }
            while sends.join_next().await.is_some() {}
        }
        Ok(())
    }

    async fn remove(&self, key: &String) -> Result<(), ReplError> {
        // A key this log has let go keeps a mark at every later removal too
        // (`KeyState::marked`).
        let marked = {
            let state = self.state.lock().await;
            state.get(key).is_some_and(|ks| ks.marked)
        };
        if marked {
            return self.let_go(key).await;
        }
        self.remove_plain(key).await
    }

    async fn epoch_for(&self, _key: &String) -> Result<u64, ReplError> {
        // One `ClusterLog` instance exists per lease epoch; every op it fans out is
        // stamped with exactly this value (ADR 0037 token).
        Ok(self.lease.epoch)
    }
}
#[cfg(test)]
mod tests {
    /// ADR 0058 T2: the replicas.redb migration registry must cover the contract range, so a
    /// future schema bump without its migration fails here, not at an operator's upgrade.
    #[test]
    fn the_migration_registry_covers_the_contract_range() {
        mqtt_storage::schema::assert_migrations_cover(
            super::R_MIGRATE_FLOOR,
            super::R_SCHEMA_VERSION,
            super::R_MIGRATIONS,
        )
        .expect("replicas.redb migration registry has a gap");
    }

    use super::{
        drop_through, merge_replica_logs, merge_replica_logs_tagged, shard_file_name,
        shard_of_group, ClusterLog, Fences, ReplOp, ReplicaRead, ReplicaState, ReplicaTransport,
        R_LEGACY_FILE,
    };
    use crate::lease::{Epoch, OwnershipLease};
    use crate::placement::group_of_key;
    use crate::NodeId;
    use async_trait::async_trait;
    use mqtt_storage::logged::ReplicatedSessionStore;
    use mqtt_storage::repl::{LogEntry, ReplicatedLog};
    use mqtt_storage::SessionStore;
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::{Arc, Mutex};

    fn n(s: &str) -> NodeId {
        NodeId(s.to_string())
    }

    /// ADR 0038 T2: a replica store stamped by a foreign layout version refuses to
    /// open, naming both versions.
    #[test]
    fn a_foreign_replica_schema_version_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("replicas.redb");
        drop(ReplicaState::open(&path).unwrap()); // stamped with the current version
        {
            let db = redb::Database::create(&path).unwrap();
            mqtt_storage::schema::force_version(&db, 999).unwrap();
        }
        let err = ReplicaState::open(&path).unwrap_err().to_string();
        let expected = format!("expects v{}", super::R_SCHEMA_VERSION);
        assert!(err.contains("v999") && err.contains(&expected), "{err}");
    }

    /// ADR 0043 P1: `complete` tells a real copy of a key's log from a HOLLOW one —
    /// a replica that entered the set mid-history and accepted new appends above a
    /// hole it never received. Complete = the stored offsets run contiguously from
    /// just above the truncation low-water; empty is complete (indistinguishable
    /// from a fresh key); stale leftovers below the low-water are not gaps.
    #[test]
    fn completeness_is_gap_freedom_above_the_truncation_watermark() {
        let ap = |offset| ReplOp::Append {
            key: "q/c".to_string(),
            offset,
            seq: offset,
            record: b"m".to_vec(),
        };
        // Nothing stored: complete.
        let mut r = ReplicaState::new();
        assert!(r.complete("q/c"));

        // Contiguous from 1: complete.
        assert!(r.apply(1, &ap(1)));
        assert!(r.apply(1, &ap(2)));
        assert!(r.complete("q/c"));

        // A joiner's copy: new appends landed above history it never received.
        let mut joiner = ReplicaState::new();
        assert!(joiner.apply(1, &ap(3)));
        assert!(
            !joiner.complete("q/c"),
            "entries above a never-received prefix are a hollow copy"
        );
        // Back-fill (the catch-up re-commit) heals it.
        assert!(joiner.apply(1, &ap(1)));
        assert!(joiner.apply(1, &ap(2)));
        assert!(joiner.complete("q/c"));

        // A mid-log gap is hollow even with a matching prefix.
        let mut gappy = ReplicaState::new();
        assert!(gappy.apply(1, &ap(1)));
        assert!(gappy.apply(1, &ap(3)));
        assert!(!gappy.complete("q/c"));

        // Truncation moves the floor: [3] alone is complete once 1..=2 are acked
        // away (watermark 2) — a drained prefix is not a gap.
        let mut truncated = ReplicaState::new();
        for off in 1..=3 {
            assert!(truncated.apply(1, &ap(off)));
        }
        assert!(truncated.apply(
            1,
            &ReplOp::Truncate {
                key: "q/c".into(),
                up_to: 2
            }
        ));
        assert!(truncated.complete("q/c"));
    }

    /// A copy is never current for the empty set: not without a stamp, and not with
    /// one that was cleared, which is the empty set and would match it. In both
    /// engines, and after a reopen.
    #[test]
    fn an_empty_set_is_never_current() {
        for backend in [super::StoreBackend::Redb, super::StoreBackend::Log] {
            let dir = tempfile::tempdir().unwrap();
            let open = || ReplicaState::open_store(dir.path(), 2, backend).unwrap();
            let mut r = open();
            assert!(!r.group_current(7, &[]), "{backend:?}: no stamp");
            r.mark_groups_current(&[(7, Vec::new()), (9, vec![n("a")])]);
            assert!(r
                .caught_up_set(7)
                .is_some_and(std::collections::BTreeSet::is_empty));
            assert!(!r.group_current(7, &[]), "{backend:?}: a cleared stamp");
            assert!(r.group_current(9, &[n("a")]) && !r.group_current(9, &[]));
            drop(r);
            let r = open();
            assert!(!r.group_current(7, &[]), "{backend:?}: after a reopen");
            assert!(r.group_current(9, &[n("a")]));
        }
    }

    /// ADR 0043 P1: the caught-up watermark gates currency per (group, replica
    /// set) and is durable — a restart mid-catch-up reopens exactly the stamps
    /// it had (resuming, never faking, the back-fill), and a set change makes
    /// the old stamp non-current.
    #[test]
    fn caught_up_stamps_gate_currency_and_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("replica.redb");
        let solo = vec![n("a")];
        let grown = vec![n("a"), n("b"), n("c")];
        {
            let mut r = ReplicaState::open(&path).unwrap();
            assert!(!r.group_current(7, &solo), "never stamped: not current");
            r.mark_groups_current(&[(7, solo.clone()), (9, grown.clone())]);
            assert!(r.group_current(7, &solo));
            assert!(
                !r.group_current(7, &grown),
                "a stamp is per replica set: a grown set is a new cohort"
            );
            assert_eq!(
                r.caught_up_set(9).map(std::collections::BTreeSet::len),
                Some(3),
                "the stored cohort is readable for the sweep's shrink rule"
            );
            // drop → close (a crash mid-catch-up: group 8 was never stamped)
        }
        let r = ReplicaState::open(&path).unwrap();
        assert!(r.group_current(7, &solo), "stamps survive the restart");
        assert!(r.group_current(9, &grown));
        assert!(
            !r.group_current(8, &solo),
            "a group whose catch-up never completed stays pending after restart"
        );
    }

    /// ADR 0018 phase 3: a persistent replica's stored entries and fence epoch survive
    /// the database being closed and reopened — what lets a clustered durable session
    /// be recovered after a *full-cluster* restart, not only a single-node failure.
    #[test]
    fn replica_state_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("replica.redb");
        let ap = |key: &str, offset, rec: &[u8]| ReplOp::Append {
            key: key.to_string(),
            offset,
            seq: offset,
            record: rec.to_vec(),
        };
        {
            let mut r = ReplicaState::open(&path).unwrap();
            assert!(r.apply(2, &ap("q/c", 1, b"a")));
            assert!(r.apply(2, &ap("q/c", 2, b"b")));
            assert!(r.apply(
                2,
                &ReplOp::Truncate {
                    key: "q/c".into(),
                    up_to: 1
                }
            )); // drop offset 1, keep 2
            assert_eq!(r.fence_for_key("q/c"), 2);
            // drop closes the database
        }

        let mut r = ReplicaState::open(&path).unwrap();
        // The fence persisted: a stale-epoch op is still fenced after reopen.
        assert!(
            !r.apply(1, &ap("q/c", 9, b"stale")),
            "fence survived reopen"
        );
        // The surviving entry (offset 2) is recovered.
        let entries = r.entries("q/c");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].offset, 2);
        assert_eq!(&entries[0].record, b"b");
        // The truncation low-water persisted too (ADR 0018 §3b), so recovery still
        // fences the acked prefix after a restart.
        assert_eq!(r.watermark("q/c"), 1);
    }

    // --- ADR 0076 T2: the sharded store -------------------------------------

    /// A sharded store is the single-file store's behaviour, spread over K
    /// files: the same keys survive a reopen with the same entries, fences and
    /// watermarks, and each key lands in the ONE file its group maps to. The
    /// keys here deliberately span several groups, so a batch fans across
    /// shards — the case a single-file store never exercised.
    #[test]
    fn a_sharded_store_round_trips_every_key_and_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let keys: Vec<String> = (0..40).map(|i| format!("q/c{i}")).collect();
        {
            let mut r = ReplicaState::open_sharded(dir.path(), 4).unwrap();
            assert_eq!(r.shard_count(), 4, "a fresh store takes the requested K");
            let batch: Vec<(Epoch, ReplOp)> = keys.iter().map(|k| (2, ap(k, 1, b"one"))).collect();
            assert!(
                r.apply_batch(&batch).iter().all(|ok| *ok),
                "every op in a cross-shard batch is accepted"
            );
        }
        // The files exist, and only those files.
        for shard in 0..4 {
            assert!(
                dir.path().join(shard_file_name(shard)).exists(),
                "shard {shard} must be on disk"
            );
        }
        assert!(
            !dir.path().join(R_LEGACY_FILE).exists(),
            "a sharded store never writes the single-file name"
        );

        // Reopen WITHOUT saying how many shards: K comes from the committed fact.
        let r = ReplicaState::open_sharded(dir.path(), 1).unwrap();
        assert_eq!(
            r.shard_count(),
            4,
            "the committed shard count wins over the caller's request — an \
             existing store keeps its layout"
        );
        for key in &keys {
            let entries = r.entries(key);
            assert_eq!(entries.len(), 1, "{key} recovered from its shard");
            assert_eq!(&entries[0].record, b"one");
            assert_eq!(r.fence_for_key(key), 2, "{key}'s fence recovered");
        }
    }

    /// The default layout is ONE file (ADR 0076 T2, amended): `open_sharded`
    /// with `shards = 1` creates exactly the store every pre-T2 build wrote,
    /// under its original name. Sharding is an explicit operator act, and the
    /// measurement says it is a losing one on ordinary volumes — so the shape
    /// a node gets without asking is the shape that measured fastest.
    #[test]
    fn the_default_layout_is_a_single_file_under_its_original_name() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut r = ReplicaState::open_sharded(dir.path(), 1).unwrap();
            assert_eq!(r.shard_count(), 1);
            assert!(r.apply(2, &ap("q/plain", 1, b"x")));
        }
        assert!(
            dir.path().join(R_LEGACY_FILE).exists(),
            "the default store is replicas.redb — the name every backup, \
             watermark scan and restore guard already knows"
        );
        assert!(
            !dir.path().join(shard_file_name(0)).exists(),
            "no shard file is created for the default layout"
        );
        let r = ReplicaState::open_sharded(dir.path(), 1).unwrap();
        assert_eq!(r.entries("q/plain").len(), 1);
    }

    /// An existing SINGLE-FILE store is never resharded by an upgrade, however
    /// many shards the new binary would like: the file an operator backed up is
    /// the file the next boot opens (ADR 0076 T2's no-silent-migration rule).
    #[test]
    fn an_existing_single_file_store_is_never_resharded() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut r = ReplicaState::open(dir.path().join(R_LEGACY_FILE)).unwrap();
            assert!(r.apply(2, &ap("q/legacy", 1, b"old")));
        }
        let r = ReplicaState::open_sharded(dir.path(), 8).unwrap();
        assert_eq!(r.shard_count(), 1, "an upgrade never reshards");
        assert_eq!(r.entries("q/legacy").len(), 1, "its data is right there");
        assert!(
            !dir.path().join(shard_file_name(0)).exists(),
            "no shard file is created beside a single-file store"
        );
    }

    /// A committed layout with a shard file missing is a store that lost data.
    /// Opening it and creating the gap empty would report a healthy recovery
    /// over silently-vanished keys, so the open fails closed and says which
    /// file is gone.
    #[test]
    fn a_missing_shard_fails_the_open_closed() {
        let dir = tempfile::tempdir().unwrap();
        {
            let _ = ReplicaState::open_sharded(dir.path(), 4).unwrap();
        }
        std::fs::remove_file(dir.path().join(shard_file_name(2))).unwrap();
        let err = ReplicaState::open_sharded(dir.path(), 4)
            .expect_err("a store missing a shard must not open");
        let msg = err.to_string();
        assert!(
            msg.contains("replicas.2.redb") && msg.contains("missing"),
            "the error must name the missing shard: {msg}"
        );
    }

    /// Each key's rows live in exactly ONE shard — the property that makes the
    /// split pure-performance (per-shard FIFO is per-group FIFO). Proven from
    /// disk: after writing every key, exactly one shard's file can produce each.
    #[test]
    fn a_key_lives_in_exactly_one_shard() {
        let dir = tempfile::tempdir().unwrap();
        let keys: Vec<String> = (0..24).map(|i| format!("q/k{i}")).collect();
        {
            let mut r = ReplicaState::open_sharded(dir.path(), 4).unwrap();
            for key in &keys {
                assert!(r.apply(3, &ap(key, 1, b"x")));
            }
        }
        for key in &keys {
            let want = shard_of_group(group_of_key(key), 4);
            let mut found = Vec::new();
            for shard in 0..4 {
                // Open each shard alone and ask whether it holds the key.
                let one = ReplicaState::open(dir.path().join(shard_file_name(shard))).unwrap();
                if !one.entries(key).is_empty() {
                    found.push(shard);
                }
            }
            assert_eq!(
                found,
                vec![want],
                "{key} must live only in the shard its group maps to"
            );
        }
    }

    /// The valve on the writer path: `apply_batch_sharded` — which commits with
    /// the state lock RELEASED — must be observationally identical to
    /// `apply_batch` for a batch of one shard's ops: same verdicts, same
    /// persisted entries, same fences after a reopen.
    #[test]
    fn the_unlocked_shard_writer_matches_apply_batch() {
        let dir = tempfile::tempdir().unwrap();
        let keys: Vec<String> = (0..40).map(|i| format!("q/w{i}")).collect();
        let shard = 1;
        let mine: Vec<&String> = keys
            .iter()
            .filter(|k| shard_of_group(group_of_key(k), 4) == shard)
            .collect();
        assert!(!mine.is_empty(), "the fixture must reach shard {shard}");
        {
            let state = std::sync::Mutex::new(ReplicaState::open_sharded(dir.path(), 4).unwrap());
            let batch: Vec<(Epoch, ReplOp)> = mine.iter().map(|k| (5, ap(k, 1, b"via"))).collect();
            let out = ReplicaState::apply_batch_sharded(&state, shard, &batch);
            assert!(out.iter().all(|ok| *ok), "every op accepted");
            // A stale epoch for the same group is still fenced — the decision
            // half is unchanged by moving the commit out of the lock.
            let fenced: Vec<(Epoch, ReplOp)> = vec![(1, ap(mine[0], 2, b"stale"))];
            assert_eq!(
                ReplicaState::apply_batch_sharded(&state, shard, &fenced),
                vec![false],
                "the fence still rejects a stale epoch"
            );
        }
        let r = ReplicaState::open_sharded(dir.path(), 4).unwrap();
        for key in &mine {
            let entries = r.entries(key);
            assert_eq!(entries.len(), 1, "{key} persisted through the shard writer");
            assert_eq!(&entries[0].record, b"via");
            assert_eq!(r.fence_for_key(key), 5);
        }
    }

    fn ap(key: &str, offset: u64, rec: &[u8]) -> ReplOp {
        ReplOp::Append {
            key: key.to_string(),
            offset,
            seq: offset,
            record: rec.to_vec(),
        }
    }

    /// ADR 0027: a batch of appends applied in one `apply_batch` is durable (survives a
    /// reopen) and accepts every op — the group-commit equivalent of N single `apply`s.
    #[test]
    fn apply_batch_persists_a_whole_burst_in_one_commit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("replica.redb");
        {
            let mut r = ReplicaState::open(&path).unwrap();
            let batch = vec![
                (5, ap("q/a", 1, b"a1")),
                (5, ap("q/a", 2, b"a2")),
                (5, ap("q/b", 1, b"b1")),
            ];
            assert_eq!(r.apply_batch(&batch), vec![true, true, true]);
            assert_eq!(r.fence_for_key("q/a"), 5);
            assert_eq!(r.fence_for_key("q/b"), 5);
        }
        // All three survive the reopen, on their respective keys.
        let r = ReplicaState::open(&path).unwrap();
        assert_eq!(
            r.entries("q/a")
                .iter()
                .map(|e| e.offset)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(r.entries("q/b").len(), 1);
        // Both groups' fences survive the reopen.
        assert_eq!(r.fence_for_key("q/a"), 5);
        assert_eq!(r.fence_for_key("q/b"), 5);
    }

    /// Per-op fencing inside a batch matches sequential `apply`: an op older than the
    /// fence reached so far is rejected in place, the rest still apply, and the fence
    /// advances to the last accepted epoch.
    #[test]
    fn apply_batch_fences_stale_ops_in_slice_order() {
        let mut r = ReplicaState::new();
        let batch = vec![
            (3, ap("k", 1, b"x")), // accept, fence -> 3
            (2, ap("k", 2, b"y")), // 2 < 3 -> reject
            (4, ap("k", 3, b"z")), // accept, fence -> 4
        ];
        assert_eq!(r.apply_batch(&batch), vec![true, false, true]);
        assert_eq!(r.fence_for_key("k"), 4);
        // Only the accepted offsets are present (the rejected one never applied).
        assert_eq!(
            r.entries("k").iter().map(|e| e.offset).collect::<Vec<_>>(),
            vec![1, 3]
        );
    }

    /// Ops apply in slice order within the batch, including a truncate after appends —
    /// and the truncation low-water survives a reopen (ADR 0018 §3b under ADR 0027).
    #[test]
    fn apply_batch_applies_in_order_with_a_trailing_truncate() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("replica.redb");
        {
            let mut r = ReplicaState::open(&path).unwrap();
            let batch = vec![
                (7, ap("q/c", 1, b"a")),
                (7, ap("q/c", 2, b"b")),
                (7, ap("q/c", 3, b"c")),
                (
                    7,
                    ReplOp::Truncate {
                        key: "q/c".into(),
                        up_to: 2,
                    },
                ),
            ];
            assert_eq!(r.apply_batch(&batch), vec![true, true, true, true]);
            // Only offset 3 survives the in-batch truncate.
            assert_eq!(
                r.entries("q/c")
                    .iter()
                    .map(|e| e.offset)
                    .collect::<Vec<_>>(),
                vec![3]
            );
            assert_eq!(r.watermark("q/c"), 2);
        }
        // ...and that state is exactly what reopens from disk (one fsync'd commit).
        let r = ReplicaState::open(&path).unwrap();
        assert_eq!(
            r.entries("q/c")
                .iter()
                .map(|e| e.offset)
                .collect::<Vec<_>>(),
            vec![3]
        );
        assert_eq!(r.watermark("q/c"), 2);
    }

    // --- #568: the writer's per-op work -------------------------------------

    /// A fence row is written when the fence MOVES past what is on disk, and
    /// only then — yet every fence that moved survives a reopen. Driven through
    /// the unlocked shard writer, the production hot path.
    #[test]
    fn fences_persist_when_they_move_and_only_then() {
        let dir = tempfile::tempdir().unwrap();
        {
            let state = std::sync::Mutex::new(ReplicaState::open_sharded(dir.path(), 1).unwrap());
            for (epoch, offset) in [(5, 1), (5, 2), (5, 3), (9, 4)] {
                let out = ReplicaState::apply_batch_sharded(
                    &state,
                    0,
                    &[(epoch, ap("q/c", offset, b"x"))],
                );
                assert_eq!(out, vec![true]);
            }
            let r = state.lock().unwrap();
            assert_eq!(r.persisted_fences.get(&group_of_key("q/c")), Some(&9));
            // Nothing left to write for an epoch the disk already holds.
            assert!(r
                .unpersisted(&Fences::from([(group_of_key("q/c"), 9)]))
                .is_empty());
            assert_eq!(
                r.unpersisted(&Fences::from([(group_of_key("q/c"), 10)]))
                    .len(),
                1
            );
        }
        let state = std::sync::Mutex::new(ReplicaState::open_sharded(dir.path(), 1).unwrap());
        assert_eq!(
            state.lock().unwrap().fence_for_key("q/c"),
            9,
            "the moved fence survived reopen"
        );
        assert_eq!(
            ReplicaState::apply_batch_sharded(&state, 0, &[(8, ap("q/c", 5, b"stale"))]),
            vec![false],
            "and still fences an older epoch"
        );
    }

    /// Truncates are coalesced per key inside a commit, and the result — in
    /// memory and on disk — is exactly the ops applied one by one: per-key order
    /// kept around interleaved appends, a lower (late) truncate never lowering
    /// the committed low-water, and a Remove subsuming a pending truncate.
    #[test]
    fn coalesced_truncates_equal_the_ops_applied_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let tr = |key: &str, up_to| ReplOp::Truncate {
            key: key.into(),
            up_to,
        };
        let offsets = |r: &ReplicaState, key: &str| {
            r.entries(key).iter().map(|e| e.offset).collect::<Vec<_>>()
        };
        {
            let state = std::sync::Mutex::new(ReplicaState::open_sharded(dir.path(), 1).unwrap());
            let mut setup: Vec<(Epoch, ReplOp)> =
                (1..=5).map(|o| (3, ap("q/c", o, b"c"))).collect();
            setup.extend((1..=4).map(|o| (3, ap("q/d", o, b"d"))));
            setup.extend((1..=2).map(|o| (3, ap("q/r", o, b"r"))));
            setup.push((3, tr("q/c", 3)));
            setup.push((3, tr("q/d", 3)));
            assert!(ReplicaState::apply_batch_sharded(&state, 0, &setup)
                .iter()
                .all(|ok| *ok));
            let batch = vec![
                (3, tr("q/c", 4)),
                (3, tr("q/c", 2)), // a late, lower ack: the low-water must not move back
                (3, ap("q/c", 6, b"c")),
                (3, tr("q/c", 5)),
                (3, ap("q/c", 7, b"c")),
                (3, tr("q/d", 1)), // below the COMMITTED low-water of 3
                (3, tr("q/r", 1)),
                (3, ReplOp::Remove { key: "q/r".into() }),
            ];
            assert!(ReplicaState::apply_batch_sharded(&state, 0, &batch)
                .iter()
                .all(|ok| *ok));
            let r = state.lock().unwrap();
            assert_eq!(offsets(&r, "q/c"), vec![6, 7]);
            assert_eq!(r.watermark("q/c"), 5);
            assert_eq!(offsets(&r, "q/d"), vec![4]);
            assert_eq!(r.watermark("q/d"), 3);
            assert!(offsets(&r, "q/r").is_empty());
            assert_eq!(r.watermark("q/r"), 0);
        }
        // The disk says exactly what memory said.
        let r = ReplicaState::open_sharded(dir.path(), 1).unwrap();
        assert_eq!(offsets(&r, "q/c"), vec![6, 7]);
        assert_eq!(
            r.watermark("q/c"),
            5,
            "coalesced low-water persisted at the run's highest up_to"
        );
        assert_eq!(offsets(&r, "q/d"), vec![4]);
        assert_eq!(
            r.watermark("q/d"),
            3,
            "a late lower truncate never lowers the persisted low-water"
        );
        assert!(
            offsets(&r, "q/r").is_empty(),
            "Remove subsumed the pending truncate"
        );
        assert_eq!(r.watermark("q/r"), 0);
    }

    #[test]
    fn drop_through_removes_exactly_the_prefix() {
        let mut m: BTreeMap<Offset, u8> = (1..=5).map(|o| (o, 0)).collect();
        drop_through(&mut m, 0);
        assert_eq!(m.keys().copied().collect::<Vec<_>>(), vec![1, 2, 3, 4, 5]);
        drop_through(&mut m, 3);
        assert_eq!(m.keys().copied().collect::<Vec<_>>(), vec![4, 5]);
        drop_through(&mut m, Offset::MAX);
        assert!(m.is_empty());
        drop_through(&mut m, 7); // empty map: nothing to do
    }

    /// Fences are **per placement group**. Lease epochs are minted from ONE
    /// globally-monotonic counter, so two healthy groups always run at different
    /// epochs — a shared cross-group fence would let whichever group carries the
    /// highest epoch permanently reject every other group's (perfectly current)
    /// lease-holder on this replica. This is the regression test for exactly that
    /// bug, exposed by the first workload replicating two groups through one
    /// follower (ADR 0037 P4's everyday-race test).
    #[test]
    fn a_groups_fence_does_not_reject_another_groups_older_epoch() {
        use crate::placement::group_of_key;
        // Two keys in different placement groups.
        let ka = "q/k0".to_string();
        let kb = (1..10_000)
            .map(|i| format!("q/k{i}"))
            .find(|k| group_of_key(k) != group_of_key(&ka))
            .expect("some key lands in another group");

        let mut r = ReplicaState::new();
        // Group A's holder writes at a late epoch (minted after many assignments)...
        assert!(r.apply(200, &ap(&ka, 1, b"hot")));
        // ...which must NOT fence group B's current holder at its own, older epoch.
        assert!(
            r.apply(60, &ap(&kb, 1, b"current")),
            "another group's current lease-holder must not be fenced"
        );
        // Within one group the fence still holds exactly as before.
        assert!(
            !r.apply(199, &ap(&ka, 2, b"stale")),
            "same-group fence holds"
        );
        assert!(r.apply(201, &ap(&ka, 2, b"newer")));
        assert_eq!(r.fence_for_key(&ka), 201);
        assert_eq!(r.fence_for_key(&kb), 60);
    }

    /// A single-element `apply_batch` is exactly `apply` — same accept and same fence.
    #[test]
    fn apply_batch_of_one_equals_apply() {
        let mut a = ReplicaState::new();
        let mut b = ReplicaState::new();
        assert_eq!(
            a.apply(9, &ap("k", 1, b"v")),
            b.apply_batch(&[(9, ap("k", 1, b"v"))])[0]
        );
        assert_eq!(a.fence_for_key("k"), b.fence_for_key("k"));
        assert_eq!(a.entries("k"), b.entries("k"));
    }

    /// Deterministic in-process transport holding the follower replicas, with an
    /// injectable reachable-set (partition / kill a replica). Every reachable
    /// delivery's accept/refuse decision is recorded into a [`FenceLog`], so any
    /// test over this transport can close with the ADR 0042 fencing check.
    #[derive(Debug)]
    struct SimCluster {
        replicas: Mutex<BTreeMap<NodeId, ReplicaState>>,
        reachable: Mutex<BTreeSet<NodeId>>,
        fences: Mutex<crate::invariants::FenceLog>,
    }

    impl SimCluster {
        fn new(followers: &[NodeId]) -> Arc<Self> {
            let replicas = followers
                .iter()
                .map(|f| (f.clone(), ReplicaState::new()))
                .collect();
            let reachable = followers.iter().cloned().collect();
            Arc::new(Self {
                replicas: Mutex::new(replicas),
                reachable: Mutex::new(reachable),
                fences: Mutex::new(crate::invariants::FenceLog::new()),
            })
        }

        /// Assert the epoch-fencing invariant over every replica decision this
        /// transport has carried (ADR 0042 T1 catalog).
        fn assert_fencing_held(&self) {
            crate::invariants::assert_holds(&self.fences.lock().unwrap().verify());
        }

        /// Take `node` offline (its deliveries now fail) — a crash or partition.
        fn down(&self, node: &NodeId) {
            self.reachable.lock().unwrap().remove(node);
        }

        /// Bring `node` back online (a heal).
        fn up(&self, node: &NodeId) {
            self.reachable.lock().unwrap().insert(node.clone());
        }

        /// Stored entries on a replica (for assertions).
        fn entries(&self, node: &NodeId, key: &str) -> Vec<u64> {
            self.replicas
                .lock()
                .unwrap()
                .get(node)
                .map(|r| r.entries(key).into_iter().map(|e| e.offset).collect())
                .unwrap_or_default()
        }

        /// A replica's recovery read for `key`, exactly as `read_replica` builds it.
        fn read(&self, node: &NodeId, key: &str) -> ReplicaRead {
            let replicas = self.replicas.lock().unwrap();
            let r = replicas.get(node).expect("known replica");
            ReplicaRead {
                watermark: r.watermark(key),
                complete: r.complete(key),
                entries: r.epoch_entries(key),
            }
        }

        /// Deliver `op` at `epoch` straight to one replica — to plant state.
        fn plant(&self, node: &NodeId, epoch: Epoch, op: &ReplOp) -> bool {
            self.replicas
                .lock()
                .unwrap()
                .get_mut(node)
                .is_some_and(|r| r.apply(epoch, op))
        }

        /// The fence a replica currently holds for `key`'s group (#168 tests).
        fn fence(&self, node: &NodeId, key: &str) -> Epoch {
            self.replicas
                .lock()
                .unwrap()
                .get(node)
                .map_or(0, |r| r.fence_for_key(key))
        }
    }

    #[async_trait]
    impl ReplicaTransport for SimCluster {
        async fn deliver(&self, replica: &NodeId, epoch: Epoch, op: &ReplOp) -> bool {
            if !self.reachable.lock().unwrap().contains(replica) {
                return false; // unreachable, not a fencing decision
            }
            let mut replicas = self.replicas.lock().unwrap();
            let accepted = replicas
                .get_mut(replica)
                .is_some_and(|r| r.apply(epoch, op));
            self.fences.lock().unwrap().observe(
                crate::placement::group_of_key(super::op_key(op)),
                epoch,
                accepted,
            );
            accepted
        }
    }

    /// R=3, quorum=2: a leader plus two followers, the leader being the holder.
    fn group(epoch: Epoch) -> (ClusterLog<Arc<SimCluster>>, Arc<SimCluster>, Vec<NodeId>) {
        let local = n("a");
        let followers = vec![n("b"), n("c")];
        let set = vec![n("a"), n("b"), n("c")];
        let sim = SimCluster::new(&followers);
        let lease = OwnershipLease {
            holder: local.clone(),
            epoch,
        };
        let log = ClusterLog::new(local, lease, &set, sim.clone());
        (log, sim, followers)
    }

    #[tokio::test]
    async fn append_is_quorum_durable_and_assigns_offsets() {
        let (log, _sim, _f) = group(1);
        let k = "x".to_string();
        assert_eq!(log.quorum(), 2);
        assert_eq!(log.append(&k, b"0".to_vec()).await.unwrap(), 1);
        assert_eq!(log.append(&k, b"1".to_vec()).await.unwrap(), 2);
        let all = log.read(&k, 0, 100).await.unwrap();
        assert_eq!(all.iter().map(|e| e.offset).collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(&all[0].record, b"0");
    }

    /// The headline durability test: with one of three replicas down, the leader
    /// plus the surviving follower still form a quorum, so the append commits.
    #[tokio::test]
    async fn append_survives_single_replica_loss() {
        let (log, sim, followers) = group(1);
        let k = "x".to_string();
        sim.down(&followers[0]); // b is gone; {a (leader), c} remain = quorum 2
        let off = log.append(&k, b"hi".to_vec()).await.unwrap();
        assert_eq!(off, 1);
        // The surviving follower has it; reads see it.
        assert_eq!(sim.entries(&followers[1], &k), vec![1]);
        assert_eq!(log.read(&k, 0, 100).await.unwrap().len(), 1);
    }

    /// Below quorum (two of three down) the append is rejected and leaves no
    /// committed entry; the next append, once quorum returns, reuses the offset.
    #[tokio::test]
    async fn append_below_quorum_is_rejected_and_leaves_no_committed_hole() {
        let (log, sim, followers) = group(1);
        let k = "x".to_string();
        sim.down(&followers[0]);
        sim.down(&followers[1]); // only the leader remains: 1 < quorum 2
        assert!(matches!(
            log.append(&k, b"lost".to_vec()).await,
            Err(mqtt_storage::repl::ReplError::NoQuorum)
        ));
        // Nothing committed — reads are empty.
        assert!(log.read(&k, 0, 100).await.unwrap().is_empty());
        // Quorum returns; the retry reuses offset 1 (no hole).
        // (bring one follower back)
        sim.reachable.lock().unwrap().insert(followers[1].clone());
        assert_eq!(log.append(&k, b"kept".to_vec()).await.unwrap(), 1);
        let all = log.read(&k, 0, 100).await.unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(&all[0].record, b"kept");
    }

    /// #758: a page walks the log from `after`, stops before an entry that would
    /// cross the budget (never empty while entries remain), and says whether more remain.
    #[test]
    fn a_log_is_paged_from_an_offset_within_a_byte_budget() {
        let mut r = ReplicaState::new();
        for off in 1..=5u64 {
            assert!(r.apply(
                1,
                &ReplOp::Append {
                    key: "q/p".into(),
                    offset: off,
                    seq: off,
                    record: vec![0; 10],
                }
            ));
        }
        let offsets = |p: &[super::EpochEntry]| p.iter().map(|e| e.offset).collect::<Vec<_>>();
        // 10-byte records, a 25-byte budget: two fit, the third would cross it.
        let (page, more) = r.epoch_entries_page("q/p", 0, 25);
        assert_eq!((offsets(&page), more), (vec![1, 2], true));
        let (page, more) = r.epoch_entries_page("q/p", 2, 25);
        assert_eq!((offsets(&page), more), (vec![3, 4], true));
        let (page, more) = r.epoch_entries_page("q/p", 4, 25);
        assert_eq!((offsets(&page), more), (vec![5], false));
        let (page, more) = r.epoch_entries_page("q/p", 0, 20);
        assert_eq!(
            (offsets(&page), more),
            (vec![1, 2], true),
            "exactly at the budget fits"
        );
        let (page, more) = r.epoch_entries_page("q/p", 0, 1);
        assert_eq!(
            (offsets(&page), more),
            (vec![1], true),
            "at least one entry"
        );
        let (page, more) = r.epoch_entries_page("q/p", 5, 25);
        assert!(page.is_empty() && !more);
        assert_eq!(r.epoch_entries_page("q/none", 0, 25), (Vec::new(), false));
    }

    /// A fence does not fall. A batch decides with the state locked, writes with it
    /// released and applies with it locked again. A factor change that raised the fences
    /// in between had its raise put back to the batch's epoch when the batch applied, in
    /// memory and on disk, and the node then took writes from before the change again.
    #[test]
    fn a_fence_raised_while_a_batch_is_written_does_not_fall() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("replicas.redb");
        let ap = |offset| ReplOp::Append {
            key: "q/a".to_string(),
            offset,
            seq: offset,
            record: b"v".to_vec(),
        };
        {
            let state = Arc::new(Mutex::new(ReplicaState::open(&path).unwrap()));
            let (start, started) = std::sync::mpsc::channel::<()>();
            let (raised, done) = std::sync::mpsc::channel::<()>();
            let change = {
                let state = state.clone();
                std::thread::spawn(move || {
                    started.recv().unwrap();
                    let stored = ReplicaState::raise_fences_on(&state, 9);
                    let _ = raised.send(());
                    stored
                })
            };
            super::AFTER_DECIDE.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    start.send(()).unwrap();
                    // SETTLE(fence-raise-waits): the raise has to wait for this batch,
                    // and a raise that is waiting shows nothing to poll. It used to go
                    // ahead here and answer at once, which ends the wait early; with the
                    // fix the wait runs out and the batch goes on.
                    let _ = done.recv_timeout(std::time::Duration::from_millis(200));
                }));
            });
            let accepted = ReplicaState::apply_batch_sharded(&state, 0, &[(5, ap(1))]);
            assert_eq!(accepted, [true], "the batch was decided before the raise");
            let stored = change.join().unwrap();
            assert!(stored, "the raise was stored");

            let mut r = state.lock().unwrap();
            assert_eq!(r.fence_for_key("q/a"), 9, "the raise stands");
            assert!(
                !r.apply(5, &ap(2)),
                "a write from before the change is refused"
            );
        }
        let mut r = ReplicaState::open(&path).unwrap();
        assert!(!r.apply(5, &ap(2)), "and the raise is what the disk holds");
    }

    /// The collection deletes a copy this node no longer has to hold, from outside the
    /// shard writers. A delete that ran between a batch's decision and its apply left
    /// the entry the batch had decided on behind, in memory and on disk: a copy that was
    /// checked and deleted, with one entry in it again and a hole below.
    #[test]
    fn a_copy_deleted_while_a_batch_is_written_stays_deleted_or_whole() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("replicas.redb");
        let ap = |offset| ReplOp::Append {
            key: "q/a".to_string(),
            offset,
            seq: offset,
            record: b"v".to_vec(),
        };
        let offsets =
            |r: &ReplicaState| -> Vec<u64> { r.entries("q/a").iter().map(|e| e.offset).collect() };
        let held = {
            let state = Arc::new(Mutex::new(ReplicaState::open(&path).unwrap()));
            assert!(state.lock().unwrap().apply(5, &ap(1)));
            let (start, started) = std::sync::mpsc::channel::<()>();
            let (deleted, done) = std::sync::mpsc::channel::<()>();
            let collection = {
                let state = state.clone();
                std::thread::spawn(move || {
                    started.recv().unwrap();
                    let stored = ReplicaState::alone(&state, |r| r.forget("q/a"));
                    let _ = deleted.send(());
                    stored
                })
            };
            super::AFTER_DECIDE.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    start.send(()).unwrap();
                    // SETTLE(copy-delete-waits): the delete has to wait for this batch,
                    // and a delete that is waiting shows nothing to poll. It used to go
                    // ahead here and answer at once, which ends the wait early; with the
                    // fix the wait runs out and the batch goes on.
                    let _ = done.recv_timeout(std::time::Duration::from_millis(200));
                }));
            });
            let accepted = ReplicaState::apply_batch_sharded(&state, 0, &[(5, ap(2))]);
            assert_eq!(accepted, [true]);
            let stored = collection.join().unwrap();
            assert!(stored, "the delete was stored");
            let held = offsets(&state.lock().unwrap());
            assert!(held.is_empty(), "the deleted copy holds {held:?}");
            held
        };
        let reopened = ReplicaState::open(&path).unwrap();
        assert_eq!(offsets(&reopened), held, "and the disk holds the same");
    }

    /// Whatever a batch brings back from its decision, a fence only rises, and so does
    /// what the state takes the disk to hold.
    #[test]
    fn a_batch_cannot_lower_a_fence() {
        let mut r = ReplicaState::new();
        let op = ReplOp::Append {
            key: "q/a".to_string(),
            offset: 1,
            seq: 1,
            record: b"v".to_vec(),
        };
        assert!(r.apply(9, &op));
        let group = group_of_key("q/a");
        let older = super::Fences::from([(group, 5)]);
        r.raise(&older, Some(&older));
        assert_eq!(r.fence_for_key("q/a"), 9);
        let between = super::Fences::from([(group, 7)]);
        assert!(
            r.unpersisted(&between).is_empty(),
            "the disk is still taken to hold 9"
        );
    }

    /// ADR 0080 §4: once a node has applied a factor change, an op at or below the
    /// change's `since` is refused for every group, and an op above it is taken; a
    /// fence already higher is left alone, and the raise survives a reopen.
    #[test]
    fn raised_fences_refuse_every_pre_change_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("replicas.redb");
        let ap = |key: &str| ReplOp::Append {
            key: key.to_string(),
            offset: 1,
            seq: 1,
            record: b"v".to_vec(),
        };
        {
            let mut r = ReplicaState::open(&path).unwrap();
            assert!(r.apply(12, &ap("q/high")));
            assert!(r.raise_fences(8));
            assert!(!r.apply(7, &ap("q/a")), "a pre-change log is refused");
            assert_eq!(r.fence_for_key("q/high"), 12, "a higher fence is kept");
        }
        let mut r = ReplicaState::open(&path).unwrap();
        assert!(!r.apply(7, &ap("q/b")), "the raise was stored");
        assert!(r.apply(8, &ap("q/b")));
    }

    /// ADR 0080 §4: the joint rule needs a majority of the whole set AND of its
    /// prefix; a prefix as wide as the set is a plain majority.
    #[test]
    fn the_joint_rule_needs_both_majorities() {
        use super::Quorum;
        // Shrinking 3 → 2: set [a, b, c], prefix [a, b].
        let shrink = Quorum::joint(3, 2);
        assert!(shrink.is_joint());
        assert!(shrink.met_by([0, 1]));
        assert!(
            !shrink.met_by([0, 2]),
            "a majority of 3 but one of the prefix"
        );
        assert!(!shrink.met_by([1, 2]));
        // Growing 3 → 4: set [a, b, c, d], prefix [a, b, c].
        let grow = Quorum::joint(4, 3);
        assert_eq!(grow.need(), 3);
        assert!(grow.met_by([0, 1, 3]));
        assert!(grow.met_by([1, 2, 3]), "the owner's own ack is not special");
        assert!(!grow.met_by([0, 3]), "two of four is not a majority");
        // A membership-truncated set no wider than the prefix: plain majority.
        assert_eq!(Quorum::joint(2, 3), Quorum::majority(2));
        assert!(!Quorum::joint(3, 3).is_joint());
    }

    /// A shrink's joint phase (3 → 2 over [a, b, c]): an append acked by the
    /// owner and the member being dropped is a majority of the old set but not
    /// of the new one, so it must not commit; with the kept follower it does.
    #[tokio::test]
    async fn a_joint_append_needs_a_quorum_of_the_new_set_too() {
        let (log, sim, followers) = group(1);
        let set = vec![n("a"), n("b"), n("c")];
        let log = log.with_joint_prefix(&set, 2);
        let k = "x".to_string();
        sim.down(&followers[0]); // b, the kept follower
        assert!(matches!(
            log.append(&k, b"lost".to_vec()).await,
            Err(mqtt_storage::repl::ReplError::NoQuorum)
        ));
        sim.up(&followers[0]);
        sim.down(&followers[1]); // c, the member being dropped
        assert_eq!(log.append(&k, b"kept".to_vec()).await.unwrap(), 1);
        assert_eq!(sim.entries(&followers[0], &k), vec![1]);
        sim.assert_fencing_held();
    }

    /// The re-commit and the empty-log fence round count by the same joint rule.
    #[tokio::test]
    async fn a_joint_recommit_and_fence_need_a_quorum_of_the_new_set_too() {
        let (log, sim, followers) = group(5);
        let set = vec![n("a"), n("b"), n("c")];
        let log = log.with_joint_prefix(&set, 2);
        let k = "x".to_string();
        let base = vec![LogEntry {
            offset: 1,
            record: b"acked".to_vec(),
        }];
        sim.down(&followers[0]);
        assert!(matches!(
            log.recommit_key(&k, &base).await,
            Err(mqtt_storage::repl::ReplError::NoQuorum)
        ));
        assert!(matches!(
            log.recommit_key("empty", &[]).await,
            Err(mqtt_storage::repl::ReplError::NoQuorum)
        ));
        sim.up(&followers[0]);
        sim.down(&followers[1]);
        log.recommit_key(&k, &base).await.unwrap();
        log.recommit_key("empty", &[]).await.unwrap();
        sim.assert_fencing_held();
    }

    /// ADR 0072 — the LOCAL tier: an append whose publisher chose
    /// `mqttd-durability: local` returns once the owner's own durable copy has
    /// it (required acks = 1), WITHOUT waiting for any follower — here both
    /// followers' deliveries are slow — and replication still completes
    /// best-effort afterwards (the detached fan-out). The quorum tier on the
    /// same log still waits for a follower ack.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_local_tier_append_returns_on_the_owners_durability_alone() {
        use mqtt_storage::repl::DurabilityTier;

        /// Every follower delivery applies after a long delay, and counts arrivals.
        #[derive(Clone)]
        struct SlowFollowers {
            delivered: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        }
        #[async_trait]
        impl ReplicaTransport for SlowFollowers {
            async fn deliver(&self, _replica: &NodeId, _epoch: Epoch, _op: &ReplOp) -> bool {
                // SETTLE(local-tier-slow-followers): the delay IS the fault under test —
                // followers slower than the local-tier ack window. Nothing to poll for;
                // a slower machine only makes the injected followers slower, which is
                // still a valid instance of the fault.
                tokio::time::sleep(std::time::Duration::from_millis(400)).await;
                self.delivered
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                true
            }
        }

        let local = n("a");
        let set = vec![n("a"), n("b"), n("c")]; // R=3, quorum=2
        let lease = OwnershipLease {
            holder: local.clone(),
            epoch: 1,
        };
        let delivered = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let log = ClusterLog::new(
            local,
            lease,
            &set,
            SlowFollowers {
                delivered: delivered.clone(),
            },
        )
        // A durable local store: the local tier's single ack must be DURABLE
        // (ADR 0042 T8) — local means single-copy, never zero-copy.
        .with_local_store(std::sync::Arc::new(std::sync::Mutex::new(
            ReplicaState::new(),
        )));

        // Local tier: returns well before any 400 ms follower delivery resolves.
        let k = "x".to_string();
        let started = std::time::Instant::now();
        let offset = tokio::time::timeout(
            std::time::Duration::from_millis(300),
            log.append_tiered(&k, b"v".to_vec(), DurabilityTier::Local),
        )
        .await
        .expect("a local-tier append must not wait for slow followers")
        .unwrap();
        assert_eq!(offset, 1);
        assert!(started.elapsed() < std::time::Duration::from_millis(300));
        assert_eq!(
            delivered.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "no follower delivery had resolved when the local-tier ack returned"
        );
        assert_eq!(log.read(&k, 0, 10).await.unwrap().len(), 1, "committed");

        // Best-effort replication still completes: the detached fan-out reaches
        // both followers shortly after.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        while delivered.load(std::sync::atomic::Ordering::SeqCst) < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "the detached fan-out must still deliver to every follower"
            );
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }

        // Control: the same log's QUORUM append waits for a follower (>=400 ms).
        let started = std::time::Instant::now();
        let offset = log
            .append_tiered(&k, b"w".to_vec(), DurabilityTier::Quorum)
            .await
            .unwrap();
        assert_eq!(offset, 2);
        assert!(
            started.elapsed() >= std::time::Duration::from_millis(350),
            "the quorum tier still waits on a follower ack"
        );
    }

    /// A wedged follower (its delivery never completes — a half-open link) does not
    /// block an append: the leader plus the healthy follower form a quorum, so the
    /// append commits promptly and the stuck delivery is abandoned. With the old
    /// sequential fan-out this would hang on the wedged replica.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn append_commits_at_quorum_without_waiting_on_a_wedged_replica() {
        /// Delivers instantly to every replica except `wedged`, whose delivery never
        /// resolves.
        #[derive(Clone)]
        struct WedgedFor {
            wedged: NodeId,
        }
        #[async_trait]
        impl ReplicaTransport for WedgedFor {
            async fn deliver(&self, replica: &NodeId, _epoch: Epoch, _op: &ReplOp) -> bool {
                if *replica == self.wedged {
                    std::future::pending::<()>().await;
                }
                true
            }
        }

        let local = n("a");
        let set = vec![n("a"), n("b"), n("c")]; // R=3, quorum=2
        let lease = OwnershipLease {
            holder: local.clone(),
            epoch: 1,
        };
        // b is wedged; the leader + c still make quorum.
        let log = ClusterLog::new(local, lease, &set, WedgedFor { wedged: n("b") });

        let k = "x".to_string();
        let appended = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            log.append(&k, b"v".to_vec()),
        )
        .await
        .expect("append must not hang on the wedged replica");
        assert_eq!(appended.unwrap(), 1);
        assert_eq!(log.read(&k, 0, 100).await.unwrap().len(), 1);
    }

    /// A superseded lease-holder is fenced: once a quorum of followers has moved to
    /// a newer epoch, the old holder cannot commit.
    #[tokio::test]
    async fn stale_leader_is_fenced() {
        let local = n("a");
        let set = vec![n("a"), n("b"), n("c")];
        let followers = vec![n("b"), n("c")];
        let sim = SimCluster::new(&followers);

        // The new leader (epoch 2) commits first, advancing the followers' fence.
        let new = ClusterLog::new(
            local.clone(),
            OwnershipLease {
                holder: local.clone(),
                epoch: 2,
            },
            &set,
            sim.clone(),
        );
        let k = "x".to_string();
        new.append(&k, b"new".to_vec()).await.unwrap();

        // The stale leader (epoch 1) cannot reach quorum: both followers reject it.
        let stale = ClusterLog::new(
            local.clone(),
            OwnershipLease {
                holder: local,
                epoch: 1,
            },
            &set,
            sim.clone(),
        );
        assert!(matches!(
            stale.append(&k, b"stale".to_vec()).await,
            Err(mqtt_storage::repl::ReplError::NoQuorum)
        ));
        // The catalog states the same thing once, over every decision the
        // transport carried: no replica accepted a stale epoch (ADR 0042 T1).
        sim.assert_fencing_held();
    }

    /// Takeover re-commit (ADR 0042 T6, exhibit ②): an owner that cannot restore
    /// its recovered base to a write quorum refuses to serve it (`NoQuorum`), and
    /// once the followers heal the same re-commit succeeds — landing the adopted
    /// base on every reachable replica at the owner's epoch (advancing fences).
    #[tokio::test]
    async fn recommit_requires_a_write_quorum_for_the_recovered_base() {
        let (log, sim, followers) = group(5);
        let k = "x".to_string();
        let base = vec![
            LogEntry {
                offset: 1,
                record: b"adopted-orphan".to_vec(),
            },
            LogEntry {
                offset: 2,
                record: b"acked".to_vec(),
            },
        ];

        // Both followers down: only the owner's own (volatile) ack — no quorum,
        // no service.
        sim.down(&followers[0]);
        sim.down(&followers[1]);
        assert!(matches!(
            log.recommit_key(&k, &base).await,
            Err(mqtt_storage::repl::ReplError::NoQuorum)
        ));

        // One follower heals: owner + one replica = quorum. The base spreads to
        // the reachable follower and its group fence advances to the new epoch.
        sim.up(&followers[0]);
        log.recommit_key(&k, &base).await.unwrap();
        assert_eq!(sim.entries(&followers[0], &k), vec![1, 2]);
        assert!(sim.entries(&followers[1], &k).is_empty());
        sim.assert_fencing_held();
    }

    // ---------------------------------------------------------------------
    // Issue #634: acked appends lost after a SAME-EPOCH rebuild.
    //
    // `cluster_store` rebuilds a group's log when its replica set changes under
    // an unchanged lease (ADR 0043 P1). The rebuilt instance re-commits the
    // recovered base and seeds its write counter. Both used to assume a NEW
    // epoch: the re-commit re-tagged the base `1..=n`, and the seed continued
    // from the entry COUNT. Under the same epoch a replica drops a lower re-tag
    // as a stale attempt while acking it, so the stored tags stayed at their
    // original seqs — which exceed `n` whenever an acked prefix was truncated —
    // and the next appends were stamped BELOW them. The recovery merge later
    // cut those genuinely committed, acked appends as a "deposed owner's orphan
    // tail". Reproduced out of process by `cluster_proc::
    // a_disk_bound_crash_mid_write_loses_no_acked_fact` (~35% of runs).
    // ---------------------------------------------------------------------

    /// The rebuild path as `cluster_store::log_for_key` runs it, over the sim.
    async fn rebuild_same_epoch(
        sim: &Arc<SimCluster>,
        followers: &[NodeId],
        epoch: Epoch,
        k: &str,
    ) -> ClusterLog<Arc<SimCluster>> {
        let rebuilt = ClusterLog::new(
            n("a"),
            OwnershipLease {
                holder: n("a"),
                epoch,
            },
            &[n("a"), n("b"), n("c")],
            sim.clone(),
        );
        let reads: Vec<ReplicaRead> = followers.iter().map(|f| sim.read(f, k)).collect();
        let floor = reads.iter().map(|r| r.watermark).max().unwrap_or(0);
        let high = reads
            .iter()
            .flat_map(|r| r.entries.iter())
            .map(|e| (e.epoch, e.seq))
            .max();
        let recommitted = rebuilt
            .recommit_tagged(k, &merge_replica_logs_tagged(&reads))
            .await
            .unwrap();
        let seq_floor = high.filter(|(e, _)| *e == epoch).map_or(0, |(_, s)| s);
        rebuilt.seed_key(k, recommitted, floor, seq_floor).await;
        rebuilt
    }

    fn merged_offsets(sim: &SimCluster, followers: &[NodeId], k: &str) -> Vec<u64> {
        let reads: Vec<ReplicaRead> = followers.iter().map(|f| sim.read(f, k)).collect();
        merge_replica_logs(&reads)
            .iter()
            .map(|e| e.offset)
            .collect()
    }

    /// The #634 scenario itself: appends acked after a same-epoch rebuild survive
    /// the next recovery.
    ///
    /// Fails if the re-commit goes back to re-tagging a same-epoch base `1..=n`:
    /// the replicas keep `(171, 4..6)`, the counter seeds at 3, the two new appends
    /// land at `(171, 4)` and `(171, 5)` on offsets 7 and 8, and the merge stops at
    /// offset 7 — two committed, acknowledged messages gone.
    #[tokio::test]
    async fn appends_acked_after_a_same_epoch_rebuild_survive_the_next_recovery() {
        let (log, sim, followers) = group(171);
        let k = "q/c".to_string();
        for i in 1..=6 {
            log.append(&k, format!("m{i}").into_bytes()).await.unwrap();
        }
        // The acked prefix is truncated: live offsets 4..6 carry seqs 4..6, so the
        // entry COUNT (3) now lags the stored tags — the precondition for #634.
        log.truncate_durable(&k, 3).await.unwrap();

        let rebuilt = rebuild_same_epoch(&sim, &followers, 171, &k).await;
        assert_eq!(rebuilt.append(&k, b"m7".to_vec()).await.unwrap(), 7);
        assert_eq!(rebuilt.append(&k, b"m8".to_vec()).await.unwrap(), 8);

        assert_eq!(
            merged_offsets(&sim, &followers, &k),
            vec![4, 5, 6, 7, 8],
            "appends acked after a same-epoch rebuild were cut by the merge's \
             tag-regression rule (#634)"
        );
        sim.assert_fencing_held();
    }

    /// The seq floor: a same-epoch tail the merge DROPS (beyond a gap) still bounds
    /// the next appends from below, or the replica holding it keeps its orphan and
    /// a later merge serves the orphan's bytes as if they were committed.
    ///
    /// Fails without `seq_floor` in `seed_key`: the append at offset 8 carries
    /// `(171, 8)`, replica c drops it as a stale attempt against its planted
    /// `(171, 12)`, and a recovery reading c serves `orphan` at offset 8.
    #[tokio::test]
    async fn a_dropped_same_epoch_tail_still_bounds_the_next_seq() {
        let (log, sim, followers) = group(171);
        let k = "q/c".to_string();
        for i in 1..=6 {
            log.append(&k, format!("m{i}").into_bytes()).await.unwrap();
        }
        log.truncate_durable(&k, 3).await.unwrap();
        // An uncommitted attempt at offset 8 on c alone, above a hole at 7: the
        // merge stops at the gap, so this tail is DROPPED from the recovered base.
        assert!(sim.plant(
            &followers[1],
            171,
            &ReplOp::Append {
                key: k.clone(),
                offset: 8,
                seq: 12,
                record: b"orphan".to_vec(),
            }
        ));

        let rebuilt = rebuild_same_epoch(&sim, &followers, 171, &k).await;
        assert_eq!(rebuilt.append(&k, b"m7".to_vec()).await.unwrap(), 7);
        assert_eq!(rebuilt.append(&k, b"m8".to_vec()).await.unwrap(), 8);

        for f in &followers {
            let got = merge_replica_logs(&[sim.read(f, &k)]);
            let at8 = got.iter().find(|e| e.offset == 8).map(|e| e.record.clone());
            assert_eq!(
                at8.as_deref(),
                Some(&b"m8"[..]),
                "replica {} still serves a dropped same-epoch orphan at offset 8 (#634)",
                f.0
            );
        }
    }

    /// Catch-up re-sends each entry at the tag it already carries, so a back-filled
    /// replica's own copy never dips — and a recovery reading only that replica
    /// still serves the whole log.
    ///
    /// Fails if the back-fill goes back to `1..=n`: c keeps offset 4 at `(171, 4)`
    /// and receives 5 and 6 at `(171, 2)` and `(171, 3)`, and a merge of c's copy
    /// stops at offset 5.
    #[tokio::test]
    async fn a_catch_up_back_fill_never_plants_a_dipping_tag() {
        let (log, sim, followers) = group(171);
        let k = "q/c".to_string();
        for i in 1..=4 {
            log.append(&k, format!("m{i}").into_bytes()).await.unwrap();
        }
        sim.down(&followers[1]); // c misses 5 and 6
        for i in 5..=6 {
            log.append(&k, format!("m{i}").into_bytes()).await.unwrap();
        }
        log.truncate_durable(&k, 3).await.unwrap();
        sim.up(&followers[1]);

        // The ADR 0043 catch-up, exactly as `catch_up_key` drives it.
        let entries = log.committed_entries_tagged(&k).await;
        log.recommit_tagged(&k, &entries).await.unwrap();

        let tags: Vec<(u64, u64)> = sim
            .read(&followers[1], &k)
            .entries
            .iter()
            .map(|e| (e.offset, e.seq))
            .collect();
        assert!(
            tags.windows(2).all(|w| w[1].1 > w[0].1),
            "the back-filled replica's tags dip along its offsets: {tags:?} (#634)"
        );
        let served: Vec<u64> = merge_replica_logs(&[sim.read(&followers[1], &k)])
            .iter()
            .map(|e| e.offset)
            .filter(|o| *o > 3)
            .collect();
        assert_eq!(served, vec![4, 5, 6]);
        sim.assert_fencing_held();
    }

    /// #168 — an EMPTY recovered log must still fence the old owner. Re-committing
    /// entries is what advances the followers' fences; skipping it on an empty log left a
    /// deposed owner able to reach quorum on the untouched key at its stale epoch and ack
    /// a write this owner then overwrites at offset 1. After the fix, `recommit_key` on an
    /// empty base runs a fence round, so a stale-epoch write to a follower is REJECTED.
    #[tokio::test]
    async fn an_empty_recovered_log_still_fences_the_old_owner() {
        // Owner at epoch 7; followers start with fence 0 for the key's group.
        let (log, sim, followers) = group(7);
        let k = "x".to_string();
        assert_eq!(sim.fence(&followers[0], &k), 0, "precondition: unfenced");

        // Recover an EMPTY log for the key and serve it. This must fence, not no-op.
        log.recommit_key(&k, &[]).await.unwrap();
        assert_eq!(
            sim.fence(&followers[0], &k),
            7,
            "the empty-log recommit must advance the follower's fence to this epoch"
        );

        // The deposed old owner (epoch 6 < 7) now cannot get a write accepted — the
        // lost-acked-write window is closed.
        let stale = ReplOp::Append {
            key: k.clone(),
            offset: 1,
            seq: 1,
            record: b"stale-owner-write".to_vec(),
        };
        assert!(
            !sim.deliver(&followers[0], 6, &stale).await,
            "a stale-epoch write must be REJECTED after the empty-log fence (#168)"
        );
        sim.assert_fencing_held();
    }

    /// The fence round is held to the same write quorum a real re-commit is: an owner
    /// that cannot fence to quorum on an empty recovered log must NOT serve it.
    #[tokio::test]
    async fn an_empty_recommit_still_requires_a_write_quorum() {
        let (log, sim, followers) = group(7);
        let k = "y".to_string();
        sim.down(&followers[0]);
        sim.down(&followers[1]);
        assert!(
            matches!(
                log.recommit_key(&k, &[]).await,
                Err(mqtt_storage::repl::ReplError::NoQuorum)
            ),
            "no quorum for the fence round => refuse to serve, even with nothing to recommit"
        );
    }

    /// `live_range` reflects the committed watermarks: an uncommitted (below-quorum)
    /// append is excluded, and truncation advances the low edge. This is the O(1)
    /// count the queue cap relies on.
    #[tokio::test]
    async fn live_range_reflects_committed_watermarks() {
        let (log, sim, followers) = group(1);
        let k = "x".to_string();
        assert_eq!(log.live_range(&k).await.unwrap(), None);

        for _ in 0..4 {
            log.append(&k, b"x".to_vec()).await.unwrap();
        }
        assert_eq!(log.live_range(&k).await.unwrap(), Some((1, 4)));

        // An append that cannot reach quorum does not commit → range unchanged.
        sim.down(&followers[0]);
        sim.down(&followers[1]);
        assert!(log.append(&k, b"lost".to_vec()).await.is_err());
        assert_eq!(log.live_range(&k).await.unwrap(), Some((1, 4)));

        // Truncation advances the low edge (local-first, no quorum needed).
        log.truncate(&k, 2).await.unwrap();
        assert_eq!(log.live_range(&k).await.unwrap(), Some((3, 4)));
    }

    #[tokio::test]
    async fn truncate_is_local_first_and_propagates() {
        let (log, sim, followers) = group(1);
        let k = "x".to_string();
        for _ in 0..5 {
            log.append(&k, b"x".to_vec()).await.unwrap();
        }
        log.truncate(&k, 2).await.unwrap();
        assert_eq!(
            log.read(&k, 0, 100)
                .await
                .unwrap()
                .iter()
                .map(|e| e.offset)
                .collect::<Vec<_>>(),
            vec![3, 4, 5]
        );
        // Followers received the truncate too.
        assert_eq!(sim.entries(&followers[0], &k), vec![3, 4, 5]);
    }

    /// Truncate still succeeds (local-first, lazy) when all followers are down — it
    /// never gates on a cross-node round-trip.
    #[tokio::test]
    async fn truncate_succeeds_with_followers_down() {
        let (log, sim, followers) = group(1);
        let k = "x".to_string();
        for _ in 0..3 {
            log.append(&k, b"x".to_vec()).await.unwrap();
        }
        sim.down(&followers[0]);
        sim.down(&followers[1]);
        assert!(log.truncate(&k, 2).await.is_ok());
        assert_eq!(log.read(&k, 0, 100).await.unwrap().len(), 1);
    }

    /// End to end: the step-2 `ReplicatedSessionStore` runs unchanged over the
    /// quorum-replicated cluster log, and an enqueue survives one replica down —
    /// durable sessions, the whole stack composed.
    #[tokio::test]
    async fn session_store_over_cluster_log_survives_replica_loss() {
        use mqtt_core::{ClientId, Message, QoS};
        let (log, sim, followers) = group(1);
        sim.down(&followers[0]); // one replica down, quorum still met

        let store = ReplicatedSessionStore::new(log);
        let c = ClientId("client".into());
        let msg = Message::new(
            "t".to_string(),
            bytes::Bytes::from_static(b"payload"),
            QoS::AtLeastOnce,
            false,
        );
        store.ensure_session(&c).await.unwrap();
        store.enqueue(&c, &msg).await.unwrap();

        let pending = store.pending(&c, 0, 100).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(&pending[0].message.payload[..], b"payload");
    }

    /// A tagged input entry for merge tests: epoch 1, seq = offset (one attempt
    /// per offset — tags non-decreasing along offsets, a legal committed log).
    fn entry(offset: u64, record: &[u8]) -> super::EpochEntry {
        super::EpochEntry {
            epoch: 1,
            seq: offset,
            offset,
            record: record.to_vec(),
        }
    }

    /// A replica read with no truncation (`watermark = 0`).
    fn rd(entries: Vec<super::EpochEntry>) -> ReplicaRead {
        ReplicaRead {
            watermark: 0,
            complete: true,
            entries,
        }
    }

    fn offsets(entries: &[super::LogEntry]) -> Vec<u64> {
        entries.iter().map(|e| e.offset).collect()
    }

    /// The quorum-recovery merge takes the contiguous run from the union of reads.
    #[test]
    fn merge_takes_the_contiguous_run_from_a_quorum() {
        // Two overlapping replica reads; their union is contiguous 1..=4.
        let merged = merge_replica_logs(&[
            rd(vec![entry(1, b"a"), entry(2, b"b"), entry(3, b"c")]),
            rd(vec![entry(2, b"b"), entry(3, b"c"), entry(4, b"d")]),
        ]);
        assert_eq!(offsets(&merged), vec![1, 2, 3, 4]);
    }

    /// A gap drops the uncommitted tail beyond it; a truncated prefix starts above
    /// 1; nothing merges to nothing.
    #[test]
    fn merge_stops_at_gaps_and_handles_truncation() {
        // 1,2 then a gap at 3 with an uncommitted 4 → recovered [1,2].
        assert_eq!(
            offsets(&merge_replica_logs(&[rd(vec![
                entry(1, b"a"),
                entry(2, b"b"),
                entry(4, b"d")
            ])])),
            vec![1, 2],
        );
        // Truncated to start at 5 (acked) → recovered [5,6].
        assert_eq!(
            offsets(&merge_replica_logs(&[rd(vec![
                entry(5, b"e"),
                entry(6, b"f")
            ])])),
            vec![5, 6],
        );
        assert!(merge_replica_logs(&[]).is_empty());
        assert!(merge_replica_logs(&[rd(vec![])]).is_empty());
    }

    /// Exhibit ③ regression (ADR 0042 T7): when two replicas hold **different
    /// versions of one offset** — a failed attempt whose reuse one replica missed
    /// — the merge picks the higher `(epoch, seq)` version, whichever replica is
    /// read first. Before the tags, read order decided, and a never-acked record
    /// could shadow the acked one.
    #[test]
    fn merge_resolves_a_same_offset_conflict_by_tag_not_read_order() {
        let tagged = |epoch, seq, offset, rec: &[u8]| super::EpochEntry {
            epoch,
            seq,
            offset,
            record: rec.to_vec(),
        };
        // Replica A holds the failed attempt (seq 1); replica B holds the acked
        // reuse (seq 2, different bytes) plus the next acked entry.
        let a = rd(vec![tagged(1, 1, 1, b"failed-attempt")]);
        let b = rd(vec![
            tagged(1, 2, 1, b"acked-reuse"),
            tagged(1, 3, 2, b"next"),
        ]);
        for reads in [[a.clone(), b.clone()], [b, a]] {
            let merged = merge_replica_logs(&reads);
            assert_eq!(offsets(&merged), vec![1, 2]);
            assert_eq!(
                &merged[0].record, b"acked-reuse",
                "the higher (epoch, seq) version wins under either read order"
            );
        }
    }

    /// Exhibit ③'s retained face (ADR 0042 T7): a deposed owner's never-acked
    /// orphans sitting at offsets **above** a newer owner's write are a stale
    /// tail — the tags regress along offsets, so the merge truncates them
    /// (log matching) instead of adopting them over the acked value.
    #[test]
    fn merge_truncates_a_tail_whose_tag_regresses() {
        let tagged = |epoch, seq, offset, rec: &[u8]| super::EpochEntry {
            epoch,
            seq,
            offset,
            record: rec.to_vec(),
        };
        // Replica A: the new owner's re-committed base (epoch 3). Replica B: a
        // deposed owner's unacked orphans at offsets 2..3 (epoch 2).
        let a = rd(vec![tagged(3, 1, 1, b"acked-e3")]);
        let b = rd(vec![
            tagged(2, 5, 2, b"stale-orphan"),
            tagged(2, 6, 3, b"stale-orphan-2"),
        ]);
        for reads in [[a.clone(), b.clone()], [b, a]] {
            let merged = merge_replica_logs(&reads);
            assert_eq!(
                offsets(&merged),
                vec![1],
                "the epoch-regressing tail is truncated, not adopted"
            );
            assert_eq!(&merged[0].record, b"acked-e3");
        }
    }

    /// The owner's own copy refuses one write and takes the next ones. The re-commit
    /// stops on that copy there: had it gone on, the entries below would carry new tags
    /// under the old one it left, and the merge would cut that one, acknowledged, as a
    /// tail.
    #[tokio::test]
    async fn a_takeover_whose_own_copy_refuses_a_write_leaves_no_new_tag_below_it() {
        let (a, b, c) = (n("a"), n("b"), n("c"));
        let set = vec![a.clone(), b.clone(), c.clone()];
        let sim = SimCluster::new(&[b.clone(), c.clone()]);
        let local = Arc::new(Mutex::new(ReplicaState::new()));
        let key = "q/x".to_string();
        for (offset, record) in [(1, b"one".as_slice()), (2, b"two"), (3, b"three")] {
            let op = ReplOp::Append {
                key: key.clone(),
                offset,
                seq: offset,
                record: record.to_vec(),
            };
            assert!(local.lock().unwrap().apply(1, &op));
            assert!(sim.plant(&b, 1, &op) && sim.plant(&c, 1, &op));
        }
        let recovered = super::merge_replica_logs_tagged(&[sim.read(&b, &key), sim.read(&c, &key)]);

        // The writer refuses its first write, as after a failed commit, and makes the
        // rest. The owner dies before it sends anything.
        let (writer, mut ops) = tokio::sync::mpsc::unbounded_channel::<super::DurableWrite>();
        let store = local.clone();
        tokio::spawn(async move {
            let mut first = true;
            while let Some((epoch, op, reply)) = ops.recv().await {
                let stored = !std::mem::take(&mut first) && store.lock().unwrap().apply(epoch, &op);
                reply.send(stored);
            }
        });
        let transport = StopsAfter {
            to: sim.clone(),
            left: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            stopped: Arc::new(tokio::sync::Notify::new()),
        };
        let stopped = transport.stopped.clone();
        let lease = OwnershipLease {
            holder: a.clone(),
            epoch: 2,
        };
        let log = ClusterLog::new(a, lease, &set, transport)
            .with_local_store(local.clone())
            .with_owner_writer(writer);
        let takeover = {
            let key = key.clone();
            tokio::spawn(async move { log.recommit_tagged(&key, &recovered).await })
        };
        stopped.notified().await;
        takeover.abort();

        let own = {
            let r = local.lock().unwrap();
            ReplicaRead {
                watermark: r.watermark(&key),
                complete: r.complete(&key),
                entries: r.epoch_entries(&key),
            }
        };
        let merged = merge_replica_logs(&[own, sim.read(&b, &key)]);
        let records: Vec<_> = merged.iter().map(|e| e.record.as_slice()).collect();
        assert_eq!(records, [b"one".as_slice(), b"two", b"three"]);
    }

    /// A log that replaces another gives out seqs above every seq the other gave out,
    /// also those of a re-commit the other was still sending when it was replaced, and
    /// re-tags from there itself. Both number a key's entries in offset order at the
    /// same epoch; counted from 1 on both, a delivery of the old log's that is still on
    /// its way would land under an equal tag on what the new one wrote.
    #[tokio::test]
    async fn a_log_that_replaces_another_retags_above_its_recommit() {
        let (a, b, c) = (n("a"), n("b"), n("c"));
        let set = vec![a.clone(), b.clone(), c.clone()];
        let sim = SimCluster::new(&[b, c]);
        let entry = |offset: u64| super::EpochEntry {
            epoch: 1,
            seq: offset,
            offset,
            record: vec![0],
        };
        let recovered = vec![entry(1), entry(2), entry(3)];
        let lease = || OwnershipLease {
            holder: a.clone(),
            epoch: 2,
        };
        // The old log's re-commit is on its way: no delivery has been answered.
        let transport = StopsAfter {
            to: sim.clone(),
            left: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            stopped: Arc::new(tokio::sync::Notify::new()),
        };
        let stopped = transport.stopped.clone();
        let old = Arc::new(ClusterLog::new(a.clone(), lease(), &set, transport));
        let recommit = {
            let (old, recovered) = (old.clone(), recovered.clone());
            tokio::spawn(async move { old.recommit_tagged("q/x", &recovered).await })
        };
        stopped.notified().await;

        let base = old.close();
        assert_eq!(base, 3, "the seqs the old log is sending count");
        let new = ClusterLog::new(a.clone(), lease(), &set, sim).with_seq_base(base);
        let seqs: Vec<u64> = new.retag(&recovered).iter().map(|e| e.seq).collect();
        assert_eq!(seqs, [4, 5, 6]);
        recommit.abort();
    }

    /// A store counts as filled only once it was filled, keeps that and a fence for
    /// every group over a reopen, and is not made so by anything else: that is how a
    /// store that lost its rows is told from one that did not (ADR 0094 D5). A fence it
    /// already had is left alone. Both backends.
    #[test]
    fn a_filled_store_holds_a_fence_for_every_group_and_keeps_them() {
        use crate::placement::NUM_GROUPS;
        for backend in [super::StoreBackend::Redb, super::StoreBackend::Log] {
            let dir = tempfile::tempdir().unwrap();
            let key = "q/held".to_string();
            let held = group_of_key(&key);
            {
                let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
                assert!(!r.filled(), "a new store");
                let op = ReplOp::Append {
                    key: key.clone(),
                    offset: 1,
                    seq: 1,
                    record: b"m".to_vec(),
                };
                assert!(r.apply(9, &op));
                assert!(!r.filled(), "a write");
                // Some at 0: a group without a lease is filled so, and the row counts.
                assert!(r.fill_fences(|group| if group % 2 == 0 { 0 } else { group + 3 }));
                assert!(r.filled());
            }
            let r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
            assert!(r.filled(), "{backend:?}: lost over a reopen");
            for group in 0..NUM_GROUPS {
                let expected = match group {
                    g if g == held => 9,
                    g if g % 2 == 0 => 0,
                    g => g + 3,
                };
                assert_eq!(r.fences.get(&group), Some(&expected), "{backend:?}");
            }

            // A factor change's fence raise gives every group a fence too. It is not
            // a fill, now or after a reopen.
            let dir = tempfile::tempdir().unwrap();
            {
                let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
                assert!(r.raise_fences(5));
                assert!((0..NUM_GROUPS).all(|g| r.fences.get(&g) == Some(&5)));
                assert!(!r.filled(), "{backend:?}: a fence raise counted as a fill");
            }
            let r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
            assert!(!r.filled(), "{backend:?}: a fence raise counted as a fill");
        }
    }

    /// Keys of one group, for the listing tests: `n` of them, in key order.
    fn keys_in_one_group(n: usize) -> (crate::lease_raft::GroupId, Vec<String>) {
        let group = group_of_key("q/first");
        let mut keys: Vec<String> = (0..1_000_000)
            .map(|i| format!("q/k{i}"))
            .filter(|key| group_of_key(key) == group)
            .take(n)
            .collect();
        keys.sort();
        (group, keys)
    }

    fn append_at(key: &str, offset: Offset) -> ReplOp {
        ReplOp::Append {
            key: key.to_string(),
            offset,
            seq: offset,
            record: b"m".to_vec(),
        }
    }

    fn truncate_to(key: &str, up_to: Offset) -> ReplOp {
        ReplOp::Truncate {
            key: key.to_string(),
            up_to,
        }
    }

    /// A queue that was read to its end holds no entry and a mark at its last offset.
    /// The listing of keys with entries does not have it; the listing of a group does,
    /// before and after a reopen. A mark of 0 alone, which a fence leaves, is a row and
    /// no key. A removed key is in neither. Both backends.
    #[test]
    fn a_drained_queue_is_listed_by_its_mark() {
        for backend in [super::StoreBackend::Redb, super::StoreBackend::Log] {
            let dir = tempfile::tempdir().unwrap();
            let (group, keys) = keys_in_one_group(4);
            let [drained, live, fenced, removed] = [&keys[0], &keys[1], &keys[2], &keys[3]];
            let check = |r: &mut ReplicaState, when: &str| {
                assert_eq!(r.keys(), vec![live.clone()], "{backend:?} {when}");
                let listed = vec![drained.clone(), live.clone()];
                assert_eq!(r.keys_of_group(group), listed, "{backend:?} {when}");
                let rows = vec![drained.clone(), live.clone(), fenced.clone()];
                assert_eq!(r.rows_of_group(group), rows, "{backend:?} {when}");
                assert!(r.holds_rows(group), "{backend:?} {when}");
                let elsewhere = (0..crate::placement::NUM_GROUPS)
                    .find(|g| *g != group)
                    .unwrap();
                assert_eq!(r.keys_of_group(elsewhere), Vec::<String>::new());
                assert!(!r.holds_rows(elsewhere));
            };
            {
                let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
                // Listed once before anything is applied: the index exists from here on.
                assert_eq!(r.keys_of_group(group), Vec::<String>::new());
                for offset in 1..=3 {
                    assert!(r.apply(1, &append_at(drained, offset)));
                }
                assert!(r.apply(1, &truncate_to(drained, 3)));
                assert!(r.apply(1, &append_at(live, 1)));
                assert!(r.apply(1, &truncate_to(fenced, 0)));
                assert!(r.apply(1, &append_at(removed, 1)));
                assert!(r.apply(
                    1,
                    &ReplOp::Remove {
                        key: removed.clone()
                    }
                ));
                check(&mut r, "as applied");
            }
            let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
            check(&mut r, "after a reopen");
        }
    }

    /// The group's keys in pages: every key once, in order, each page within its
    /// budget but never without a row; and a key removed between two pages moves
    /// nothing.
    #[test]
    fn pages_of_a_groups_keys_survive_a_removal_between_them() {
        let (group, keys) = keys_in_one_group(9);
        let mut r = ReplicaState::new();
        for key in &keys {
            assert!(r.apply(1, &append_at(key, 1)));
        }
        // Two keys a page by the budget; a budget below one key still gives one.
        let budget = keys[0].len() + keys[1].len();
        let first = r.group_keys_page(group, "", budget);
        assert_eq!(
            (&first.keys[..], &first.next),
            (&keys[..2], &Some(keys[1].clone()))
        );
        let one = r.group_keys_page(group, &keys[1], 1);
        assert_eq!(
            (&one.keys[..], &one.next),
            (&keys[2..3], &Some(keys[2].clone()))
        );
        // The page's last key and the one after it are removed before the next page.
        for gone in [&keys[2], &keys[3]] {
            assert!(r.apply(1, &ReplOp::Remove { key: gone.clone() }));
        }
        let mut seen = Vec::new();
        let mut after = one.next;
        while let Some(from) = after {
            let page = r.group_keys_page(group, &from, budget);
            assert!(page.keys.len() <= 2 && !page.keys.is_empty());
            seen.extend(page.keys);
            after = page.next;
        }
        assert_eq!(seen, keys[4..]);
        // Past the last key, and in a group the copy holds nothing of: no key, no more.
        let last = keys.last().unwrap();
        assert_eq!(
            r.group_keys_page(group, last, budget),
            super::KeysPage::default()
        );
        let elsewhere = (0..crate::placement::NUM_GROUPS)
            .find(|g| *g != group)
            .unwrap();
        assert_eq!(
            r.group_keys_page(elsewhere, "", budget),
            super::KeysPage::default()
        );
    }

    /// A page counts every row it walks, also one that is no key. A copy holds a mark
    /// of 0 for every key that was recovered empty; a run of them is walked a budget
    /// at a time, in pages that hold no key and say where the next one starts.
    #[test]
    fn a_page_walks_no_further_than_its_budget_over_rows_that_are_no_keys() {
        let (group, keys) = keys_in_one_group(12);
        let mut r = ReplicaState::new();
        // Ten rows that are no keys, between a key at each end.
        assert!(r.apply(1, &append_at(&keys[0], 1)));
        for fenced in &keys[1..11] {
            assert!(r.apply(1, &truncate_to(fenced, 0)));
        }
        assert!(r.apply(1, &append_at(&keys[11], 1)));
        assert_eq!(r.keys_of_group(group), [keys[0].clone(), keys[11].clone()]);

        let budget: usize = keys[..3].iter().map(String::len).sum();
        let first = r.group_keys_page(group, "", budget);
        assert_eq!(
            (&first.keys[..], &first.next),
            (&keys[..1], &Some(keys[2].clone()))
        );
        let second = r.group_keys_page(group, &keys[2], budget);
        assert!(second.keys.is_empty(), "{second:?}");
        assert!(second
            .next
            .as_ref()
            .is_some_and(|next| *next > keys[2] && *next < keys[11]));

        let (mut seen, mut pages, mut after) = (Vec::new(), 0, Some(String::new()));
        while let Some(from) = after {
            let page = r.group_keys_page(group, &from, budget);
            seen.extend(page.keys);
            after = page.next;
            pages += 1;
        }
        assert_eq!(seen, [keys[0].clone(), keys[11].clone()]);
        assert!(
            pages >= 4,
            "twelve rows at about three a page took {pages} pages"
        );
    }

    /// The index holds no entry for a group the copy has no row of: a removal makes
    /// none for a group that had none, and takes the entry of a group it empties. And
    /// the index can be let go of; the next listing builds it again.
    #[test]
    fn the_group_index_keeps_no_empty_group_and_can_be_dropped() {
        let (group, keys) = keys_in_one_group(2);
        let other = (0..1_000_000)
            .map(|i| format!("q/o{i}"))
            .find(|key| group_of_key(key) != group)
            .unwrap();
        let mut r = ReplicaState::new();
        assert!(r.apply(1, &append_at(&keys[0], 1)));
        assert!(r.apply(1, &truncate_to(&keys[1], 0)));
        assert_eq!(r.keys_of_group(group), keys[..1]);
        let indexed = |r: &ReplicaState| -> Vec<crate::lease_raft::GroupId> {
            r.by_group.as_ref().unwrap().keys().copied().collect()
        };
        assert_eq!(indexed(&r), [group]);
        // A removal in a group the copy holds nothing of.
        assert!(r.apply(1, &ReplOp::Remove { key: other.clone() }));
        assert_eq!(indexed(&r), [group]);
        // The group's last rows go.
        for key in &keys {
            assert!(r.apply(1, &ReplOp::Remove { key: key.clone() }));
        }
        assert!(indexed(&r).is_empty());
        assert!(!r.holds_rows(group));

        assert!(r.apply(1, &append_at(&keys[1], 1)));
        r.drop_group_index();
        assert!(r.by_group.is_none());

        // Asked at an interval, the index goes two askings after its last use: the
        // first clears the mark of that use, the second lets the index go. A use in
        // between keeps it, also one that only read an index that stood.
        assert_eq!(r.keys_of_group(group), keys[1..]);
        assert!(!r.drop_group_index_if_unused() && r.has_group_index());
        assert_eq!(r.keys_of_group(group), keys[1..]);
        assert!(!r.drop_group_index_if_unused() && r.has_group_index());
        assert!(r.drop_group_index_if_unused() && !r.has_group_index());
        assert!(!r.drop_group_index_if_unused(), "there was none to let go");
        assert!(r.apply(1, &append_at(&other, 1)));
        assert_eq!(r.keys_of_group(group), keys[1..]);
        assert_eq!(
            indexed(&r),
            [
                group_of_key(&other).min(group),
                group_of_key(&other).max(group)
            ]
        );
    }

    /// The index of a group's keys follows every apply: over seeded appends,
    /// truncations and removals, a copy that has listed a group before lists what a
    /// copy that never did finds by looking at everything it holds.
    #[test]
    fn the_group_index_follows_every_apply() {
        let (group, keys) = keys_in_one_group(6);
        let other = (0..1_000_000)
            .map(|i| format!("q/o{i}"))
            .find(|key| group_of_key(key) != group)
            .unwrap();
        let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        let mut kept = ReplicaState::new();
        assert!(kept.keys_of_group(group).is_empty());
        let mut ops = Vec::new();
        for step in 0..600 {
            let key = match next(7) {
                6 => &other,
                i => &keys[usize::try_from(i).unwrap()],
            };
            let op = match next(10) {
                0..=5 => append_at(key, next(8) + 1),
                6..=8 => truncate_to(key, next(9)),
                _ => ReplOp::Remove { key: key.clone() },
            };
            // Through the batch path every other time: it keeps the index as well.
            if step % 2 == 0 {
                assert!(kept.apply(1, &op));
            } else {
                assert_eq!(kept.apply_batch(&[(1, op.clone())]), [true]);
            }
            ops.push(op);
            // A copy that is given the same ops and lists the group for the first time.
            let mut fresh = ReplicaState::new();
            for op in &ops {
                assert!(fresh.apply(1, op));
            }
            assert_eq!(
                kept.keys_of_group(group),
                fresh.keys_of_group(group),
                "step {step}"
            );
            assert_eq!(
                kept.rows_of_group(group),
                fresh.rows_of_group(group),
                "step {step}"
            );
            assert_eq!(
                kept.holds_rows(group),
                fresh.holds_rows(group),
                "step {step}"
            );
        }
        assert!(ops.len() == 600 && !kept.rows_of_group(group).is_empty());
    }

    /// What the fence round of ADR 0094 D4 sends is a truncation up to 0 at the new
    /// epoch. On a copy it raises the group's fence and changes nothing else, for a key
    /// the copy holds and for one it does not; it is on disk when it is answered; and
    /// from then on the copy takes nothing at an older epoch. Both backends.
    #[test]
    fn a_truncation_to_zero_raises_the_groups_fence_and_changes_no_data() {
        for backend in [super::StoreBackend::Redb, super::StoreBackend::Log] {
            let dir = tempfile::tempdir().unwrap();
            let key = "q/held".to_string();
            let group = group_of_key(&key);
            let other = (0..100_000)
                .map(|i| format!("f/{i}"))
                .find(|k| group_of_key(k) == group)
                .unwrap();
            let append = |offset| ReplOp::Append {
                key: key.clone(),
                offset,
                seq: offset,
                record: b"m".to_vec(),
            };
            let fence = |key: &str| ReplOp::Truncate {
                key: key.to_string(),
                up_to: 0,
            };
            let state = |r: &ReplicaState| {
                let held: Vec<Offset> = r.entries(&key).iter().map(|e| e.offset).collect();
                (
                    held,
                    r.watermark(&key),
                    r.keys(),
                    r.complete(&key),
                    r.complete(&other),
                )
            };
            {
                let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
                assert!(r.apply(3, &append(1)));
                assert!(r.apply(3, &append(2)));
                let before = state(&r);
                assert_eq!(r.fence_for_key(&key), 3);
                // On a key of the group the copy does not hold, then on one it does.
                assert!(r.apply(9, &fence(&other)));
                assert_eq!(r.fence_for_key(&key), 9, "{backend:?}");
                assert!(r.apply(11, &fence(&key)));
                assert_eq!(r.fence_for_key(&key), 11, "{backend:?}");
                assert_eq!(state(&r), before, "{backend:?}: the fence changed data");
                assert!(
                    !r.apply(10, &append(3)),
                    "{backend:?}: an older epoch got in"
                );
                assert!(!r.apply(10, &fence(&key)), "{backend:?}: a fence fell");
            }
            let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
            assert_eq!(r.fence_for_key(&key), 11, "{backend:?}: lost over a reopen");
            assert!(!r.apply(10, &append(3)));
            assert!(r.apply(11, &append(3)));
        }
    }

    /// The holder fences its own copy through the log: at the log's epoch, on the
    /// copy the log writes to, and with the copy's answer.
    #[tokio::test]
    async fn the_holder_fences_its_own_copy_at_its_epoch() {
        let (a, b) = (n("a"), n("b"));
        let set = vec![a.clone(), b.clone()];
        let key = "q/held";
        let copy = Arc::new(std::sync::Mutex::new(ReplicaState::new()));
        let log_at = |epoch| {
            let lease = OwnershipLease {
                holder: a.clone(),
                epoch,
            };
            ClusterLog::new(
                a.clone(),
                lease,
                &set,
                SimCluster::new(std::slice::from_ref(&b)),
            )
            .with_local_store(copy.clone())
        };
        assert!(log_at(7).fence_own_copy(key).await);
        assert_eq!(copy.lock().unwrap().fence_for_key(key), 7);
        assert!(copy.lock().unwrap().keys().is_empty());
        // A log at an older epoch is refused by the copy, and says so.
        assert!(!log_at(6).fence_own_copy(key).await);
        assert_eq!(copy.lock().unwrap().fence_for_key(key), 7);
    }

    /// A log of `a` at `epoch` over [a, b, c], writing to `own` as its own copy.
    fn log_over_three(
        epoch: Epoch,
        sim: &Arc<SimCluster>,
        own: &Arc<std::sync::Mutex<ReplicaState>>,
    ) -> ClusterLog<Arc<SimCluster>> {
        let set = vec![n("a"), n("b"), n("c")];
        let lease = OwnershipLease {
            holder: n("a"),
            epoch,
        };
        ClusterLog::new(n("a"), lease, &set, sim.clone()).with_local_store(own.clone())
    }

    /// A takeover writes the truncation mark it read: to its own copy and to its
    /// followers, counted like a write. With entries above the mark, the mark goes
    /// first and the entries after it.
    #[tokio::test]
    async fn a_takeover_writes_the_mark_it_read() {
        let (b, c) = (n("b"), n("c"));
        let sim = SimCluster::new(&[b.clone(), c.clone()]);
        let own = Arc::new(std::sync::Mutex::new(ReplicaState::new()));
        let log = log_over_three(2, &sim, &own);
        let watermarks = |key: &str| {
            let followers = sim.replicas.lock().unwrap();
            let on = |node: &NodeId| followers.get(node).unwrap().watermark(key);
            [own.lock().unwrap().watermark(key), on(&b), on(&c)]
        };

        // A mark and no entry.
        assert_eq!(
            log.recommit_with_floor("q/empty", &[], 100, 0)
                .await
                .unwrap(),
            []
        );
        assert_eq!(watermarks("q/empty"), [100, 100, 100]);
        assert_eq!(own.lock().unwrap().fence_for_key("q/empty"), 2);

        // A mark and two entries above it.
        let entries: Vec<super::EpochEntry> = [101, 102]
            .into_iter()
            .map(|offset| super::EpochEntry {
                epoch: 1,
                seq: offset,
                offset,
                record: vec![1],
            })
            .collect();
        let sent = log
            .recommit_with_floor("q/two", &entries, 100, 0)
            .await
            .unwrap();
        assert_eq!(
            sent.iter().map(|e| e.offset).collect::<Vec<_>>(),
            [101, 102]
        );
        assert_eq!(watermarks("q/two"), [100, 100, 100]);
        assert_eq!(sim.entries(&b, "q/two"), [101, 102]);
        assert_eq!(own.lock().unwrap().entries("q/two").len(), 2);

        // No mark: the re-commit as it was, its fence for an empty log included.
        assert_eq!(
            log.recommit_with_floor("q/none", &[], 0, 0).await.unwrap(),
            []
        );
        assert_eq!(watermarks("q/none"), [0, 0, 0]);
        let followers = sim.replicas.lock().unwrap();
        assert_eq!(followers.get(&b).unwrap().fence_for_key("q/none"), 2);
    }

    /// The mark is a counted write: without a write quorum the takeover is refused,
    /// and the entries are not sent.
    #[tokio::test]
    async fn a_mark_that_no_quorum_took_refuses_the_takeover() {
        let (b, c) = (n("b"), n("c"));
        let entry = super::EpochEntry {
            epoch: 1,
            seq: 1,
            offset: 101,
            record: vec![1],
        };
        // Its own copy refuses (it has taken a later epoch), and one follower is down.
        let sim = SimCluster::new(&[b.clone(), c.clone()]);
        sim.down(&c);
        let own = Arc::new(std::sync::Mutex::new(ReplicaState::new()));
        let later = ReplOp::Truncate {
            key: "q/k".to_string(),
            up_to: 0,
        };
        assert!(own.lock().unwrap().apply(9, &later));
        let log = log_over_three(2, &sim, &own);
        let refused = log
            .recommit_with_floor("q/k", std::slice::from_ref(&entry), 100, 0)
            .await;
        assert!(matches!(refused, Err(ReplError::NoQuorum)));
        assert_eq!(
            sim.entries(&b, "q/k"),
            Vec::<u64>::new(),
            "the entries went out"
        );

        // Its own copy alone is no quorum of three either.
        let sim = SimCluster::new(&[b.clone(), c.clone()]);
        sim.down(&b);
        sim.down(&c);
        let own = Arc::new(std::sync::Mutex::new(ReplicaState::new()));
        let log = log_over_three(2, &sim, &own);
        let refused = log.recommit_with_floor("q/k", &[], 100, 0).await;
        assert!(matches!(refused, Err(ReplError::NoQuorum)));
    }

    /// Why the mark has to be written. A group moves to a node whose copy is new; the
    /// node restarts and comes back by its own copy; then it is lost. With the mark
    /// only in the first takeover's memory, the node's copy says the key starts at 1,
    /// its appends go below the mark the older copies hold, and the next recovery
    /// drops every one of them.
    #[tokio::test]
    async fn a_move_a_restart_and_a_failover_keep_what_was_appended() {
        let (b, c) = (n("b"), n("c"));
        let key = "q/moved".to_string();
        let sim = SimCluster::new(&[b.clone(), c.clone()]);
        // The older copies: everything up to 100 was acknowledged and let go of.
        let mark = ReplOp::Truncate {
            key: key.clone(),
            up_to: 100,
        };
        for node in [&b, &c] {
            assert!(sim
                .replicas
                .lock()
                .unwrap()
                .get_mut(node)
                .unwrap()
                .apply(1, &mark));
        }
        let own = Arc::new(std::sync::Mutex::new(ReplicaState::new()));

        // The group moves to `a` at epoch 2. Its recovery reads no entry and a mark.
        let log = log_over_three(2, &sim, &own);
        log.recommit_with_floor(&key, &[], 100, 0).await.unwrap();
        log.seed_key(&key, Vec::new(), 100, 0).await;
        drop(log);

        // `a` restarts and goes by its own copy, as the holder of an epoch may.
        let floor = own.lock().unwrap().watermark(&key);
        let log = log_over_three(2, &sim, &own);
        log.seed_key(&key, Vec::new(), floor, 0).await;
        for record in 0..5u8 {
            log.append(&key, vec![record]).await.unwrap();
        }

        // `a` is lost. The next holder reads the two copies that are left.
        let reads = [sim.read(&b, &key), sim.read(&c, &key)];
        let kept = merge_replica_logs(&reads);
        assert_eq!(
            kept.iter().map(|e| e.record[0]).collect::<Vec<_>>(),
            [0, 1, 2, 3, 4],
            "acknowledged appends were dropped below an older copy's mark"
        );
        assert_eq!(kept[0].offset, 101);
    }

    /// A removal through the log reaches the log's followers. A node outside them
    /// can hold a copy of the key too: one that an earlier set named. `remove_on`
    /// reaches the nodes it is given.
    #[tokio::test]
    async fn a_removal_reaches_a_node_that_is_no_follower() {
        let (a, b, d) = (n("a"), n("b"), n("d"));
        let set = vec![a.clone(), b.clone()];
        let sim = SimCluster::new(&[b.clone(), d.clone()]);
        let lease = OwnershipLease {
            holder: a.clone(),
            epoch: 4,
        };
        let log = ClusterLog::new(a, lease, &set, sim.clone());
        let key = "q/gone".to_string();
        // The node outside the set holds a copy from an earlier epoch.
        let old = ReplOp::Append {
            key: key.clone(),
            offset: 1,
            seq: 1,
            record: b"old".to_vec(),
        };
        assert!(sim
            .replicas
            .lock()
            .unwrap()
            .get_mut(&d)
            .unwrap()
            .apply(2, &old));
        log.append(&key, b"new".to_vec()).await.unwrap();
        log.remove(&key).await.unwrap();
        assert_eq!(sim.entries(&b, &key), Vec::<u64>::new());
        assert_eq!(
            sim.entries(&d, &key),
            [1],
            "the removal reached a node it does not name"
        );
        log.remove_on(std::slice::from_ref(&d), &key).await;
        assert_eq!(sim.entries(&d, &key), Vec::<u64>::new());
        // A node that is down is not waited for.
        sim.down(&d);
        log.remove_on(&[d], &key).await;
    }

    /// A store that lost one of its files and opened without it is not a filled store,
    /// although the fill's mark may lie in a file it kept: with three files the mark is
    /// in the second, and the first is the one a store can open without.
    #[test]
    fn a_store_that_lost_a_file_is_not_a_filled_store() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut r = ReplicaState::open_sharded(dir.path(), 3).unwrap();
            assert!(r.fill_fences(|_| 4));
            assert!(r.filled());
        }
        assert!(ReplicaState::open_sharded(dir.path(), 3).unwrap().filled());
        std::fs::remove_file(dir.path().join(super::shard_file_name(0))).unwrap();
        let r = ReplicaState::open_sharded(dir.path(), 3).unwrap();
        assert!(
            r.fences.contains_key(&ReplicaState::FILLED),
            "the mark is kept"
        );
        assert!(
            !r.filled(),
            "a store without one of its files counted as filled"
        );
    }

    /// The start of every group on `r`.
    fn starts(r: &ReplicaState) -> Vec<Epoch> {
        (0..crate::placement::NUM_GROUPS)
            .map(|g| r.start_of(g))
            .collect()
    }

    /// A key of `group`, and a first record for it.
    fn first_of(group: crate::lease_raft::GroupId) -> (String, ReplOp) {
        let key = (0..1_000_000)
            .map(|i| format!("q/s{i}"))
            .find(|key| group_of_key(key) == group)
            .unwrap();
        let op = append_at(&key, 1);
        (key, op)
    }

    /// A store that is filled for the first time gets a start for every group, with
    /// the fence: the epoch the group's lease stands at, also where that is 0, and the
    /// fence of a group it had answered for above it. The rows are there after a
    /// reopen. Both backends.
    #[test]
    fn a_filled_store_starts_every_group_at_the_fill() {
        use crate::placement::NUM_GROUPS;
        let epoch_of = |group| if group % 2 == 0 { 0 } else { group + 3 };
        for backend in [super::StoreBackend::Redb, super::StoreBackend::Log] {
            let dir = tempfile::tempdir().unwrap();
            let (_, wrote) = first_of(7);
            {
                let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
                assert_eq!(starts(&r), vec![0; 256], "a new store has no start");
                assert!(r.apply(90, &wrote));
                assert!((0..NUM_GROUPS).all(|g| !r.fences.contains_key(&(840 + g))));
                assert!(r.fill_fences(epoch_of));
            }
            let r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
            for group in 0..NUM_GROUPS {
                let row = r.fences.get(&(ReplicaState::START_BASE + group));
                let expected = if group == 7 { 90 } else { epoch_of(group) };
                assert_eq!(row, Some(&expected), "{backend:?} group {group}");
                assert_eq!(r.start_of(group), expected);
            }
            assert!(r.filled());
        }
    }

    /// A store that has the fill's mark and a fence for every group, and no starts,
    /// got its mark before starts were written. It does not read as filled: left so,
    /// every start would read 0, which says the copy stands from the beginning. It
    /// is filled once more and has its starts then.
    #[test]
    fn a_store_with_the_mark_and_no_starts_is_filled_once_more() {
        for backend in [super::StoreBackend::Redb, super::StoreBackend::Log] {
            let dir = tempfile::tempdir().unwrap();
            {
                let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
                assert!(r.raise_fences(5));
                assert!(r.raise_rows(&super::Fences::from([(ReplicaState::FILLED, 0)])));
                assert!(!r.filled(), "{backend:?}: filled without a start");
            }
            let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
            assert!(!r.filled(), "{backend:?}: filled without a start");
            assert!(r.fill_fences(|_| 3));
            assert!(r.filled());
            assert_eq!(starts(&r), vec![5; 256]);
        }
    }

    /// A group that had a fence before the store was filled, from a factor change's
    /// fence raise or from a write, still gets its start: at that fence, where the
    /// lease stands below it.
    #[test]
    fn a_group_fenced_before_the_fill_still_gets_its_start() {
        for backend in [super::StoreBackend::Redb, super::StoreBackend::Log] {
            let dir = tempfile::tempdir().unwrap();
            {
                let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
                assert!(r.raise_fences(5));
                assert_eq!(starts(&r), vec![0; 256]);
                assert!(r.fill_fences(|group| if group < 100 { 3 } else { 8 }));
            }
            let r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
            for group in 0..crate::placement::NUM_GROUPS {
                let start = if group < 100 { 5 } else { 8 };
                assert_eq!(r.start_of(group), start, "{backend:?} group {group}");
                assert_eq!(
                    r.group_fence(group),
                    5,
                    "a fence that was there is left alone"
                );
            }
        }
    }

    /// A group's start row lies in the group's own file, whatever the number of files:
    /// it is lost with the group's rows and kept with them.
    #[test]
    fn a_start_row_lies_in_its_groups_file() {
        for files in 1..=super::R_MAX_SHARDS {
            for group in 0..crate::placement::NUM_GROUPS {
                let row = ReplicaState::START_BASE + group;
                assert_eq!(
                    super::shard_of_group(row, files),
                    super::shard_of_group(group, files),
                    "{files} files, group {group}"
                );
            }
        }
    }

    /// A store that lost one of its files starts that file's groups anew when it is
    /// filled again, and no other group: with four files the lost one holds the fill's
    /// mark, with three it does not, and it makes no difference.
    #[test]
    fn a_store_that_lost_a_file_starts_only_that_files_groups_anew() {
        use crate::placement::NUM_GROUPS;
        for files in [4_u64, 3] {
            let dir = tempfile::tempdir().unwrap();
            let files_n = usize::try_from(files).unwrap();
            {
                let mut r = ReplicaState::open_sharded(dir.path(), files_n).unwrap();
                assert!(r.fill_fences(|_| 4));
            }
            std::fs::remove_file(dir.path().join(super::shard_file_name(0))).unwrap();
            let mark_lost = ReplicaState::FILLED.is_multiple_of(files);
            assert_eq!(mark_lost, files == 4);
            {
                let mut r = ReplicaState::open_sharded(dir.path(), files_n).unwrap();
                assert_eq!(r.fences.contains_key(&ReplicaState::FILLED), !mark_lost);
                assert!(!r.filled());
                for group in 0..NUM_GROUPS {
                    let kept = !group.is_multiple_of(files);
                    assert_eq!(r.fences.contains_key(&(840 + group)), kept, "group {group}");
                }
                assert!(r.fill_fences(|_| 9));
                assert!(r.filled());
            }
            let r = ReplicaState::open_sharded(dir.path(), files_n).unwrap();
            assert!(r.filled(), "{files} files");
            for group in 0..NUM_GROUPS {
                let expected = if group.is_multiple_of(files) { 9 } else { 4 };
                assert_eq!(r.start_of(group), expected, "{files} files, group {group}");
                assert_eq!(
                    r.group_fence(group),
                    expected,
                    "{files} files, group {group}"
                );
            }
        }
    }

    /// A start never falls. Here a group's start stands above its fence, because the
    /// lease had moved on when the store was filled; deleting a key of the group
    /// raises the start to the fence, which is lower, and the start stays. Both
    /// backends, and after a reopen.
    #[test]
    fn a_start_never_falls() {
        for backend in [super::StoreBackend::Redb, super::StoreBackend::Log] {
            let dir = tempfile::tempdir().unwrap();
            let (key, wrote) = first_of(7);
            {
                let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
                assert!(r.apply(5, &wrote));
                assert!(r.fill_fences(|_| 9));
                assert_eq!((r.group_fence(7), r.start_of(7)), (5, 9));
                assert!(r.forget(&key));
                assert_eq!((r.group_fence(7), r.start_of(7)), (5, 9), "{backend:?}");
                // And a fill tried again does not lower one either.
                assert!(r.fill_fences(|_| 1));
                assert_eq!(r.start_of(7), 9);
            }
            let r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
            assert_eq!((r.group_fence(7), r.start_of(7)), (5, 9), "{backend:?}");
            assert!(r.keys().is_empty());
        }
    }

    /// Deleting a key on a filled store raises its group's start to the group's
    /// fence: the copy no longer holds the group as its epochs left it. On a store
    /// that was never filled the deletion writes what it always wrote, and no start.
    #[test]
    fn a_collected_key_raises_its_groups_start_on_a_filled_store_and_writes_no_row_on_another() {
        for backend in [super::StoreBackend::Redb, super::StoreBackend::Log] {
            for filled in [true, false] {
                let dir = tempfile::tempdir().unwrap();
                let (key, wrote) = first_of(7);
                {
                    let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
                    if filled {
                        assert!(r.fill_fences(|_| 2));
                    }
                    assert!(r.apply(6, &wrote));
                    assert_eq!(r.start_of(7), if filled { 2 } else { 0 });
                    assert!(r.forget(&key));
                }
                let r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
                let which = format!("{backend:?}, filled {filled}");
                assert!(r.keys().is_empty(), "{which}");
                assert_eq!(r.group_fence(7), 6, "{which}");
                assert_eq!(r.start_of(7), if filled { 6 } else { 0 }, "{which}");
                assert_eq!(r.fences.contains_key(&(840 + 7)), filled, "{which}");
                assert_eq!(r.start_of(8), if filled { 2 } else { 0 }, "another group");
            }
        }
    }

    /// On a filled store a deletion clears the group's caught-up stamp first: a copy
    /// that lets go of a key does not go on vouching for the group. A store that was
    /// never filled keeps its stamp, as it did.
    #[test]
    fn a_collected_key_clears_its_groups_stamp_first_on_a_filled_store() {
        for backend in [super::StoreBackend::Redb, super::StoreBackend::Log] {
            for filled in [true, false] {
                let dir = tempfile::tempdir().unwrap();
                let (key, wrote) = first_of(7);
                let set = vec![n("a"), n("b")];
                {
                    let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
                    if filled {
                        assert!(r.fill_fences(|_| 2));
                    }
                    assert!(r.apply(6, &wrote));
                    r.mark_groups_current(&[(7, set.clone()), (8, set.clone())]);
                    assert!(r.forget(&key));
                }
                let r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
                let which = format!("{backend:?}, filled {filled}");
                assert_eq!(r.group_current(7, &set), !filled, "{which}");
                assert!(r.group_current(8, &set), "{which}: another group's stamp");
            }
        }
    }

    /// An armed lease state that has minted up to `high`, for a leased group at
    /// `high` whose entry from before the arming is sealed, naming this node at
    /// `named_at`.
    fn custody_at(high: Epoch, named_at: &[Epoch]) -> crate::custody::Custody {
        crate::custody::Custody {
            armed: true,
            high,
            leased: true,
            present: high,
            legacy: None,
            named_at: named_at.to_vec(),
        }
    }

    /// The file of a two-file store that holds group 7, which a batch for it names.
    const SHARD_OF_7: usize = 1;

    /// A filled store that counts its rows, as a guarded node's is.
    fn guarded(dir: &std::path::Path, backend: super::StoreBackend) -> Mutex<ReplicaState> {
        assert_eq!(super::shard_of_group(7, 2), SHARD_OF_7);
        let mut r = ReplicaState::open_store(dir, 2, backend).unwrap();
        assert!(r.fill_fences(|_| 0));
        r.count_rows();
        Mutex::new(r)
    }

    /// The gated apply with no custody is the sharded apply, and so is one under a
    /// lease state that is not armed and has minted every epoch it is asked about:
    /// over seeded batches of appends, truncations, removals and stale epochs, the
    /// same answers, and the same rows on disk, as the batch apply that decides and
    /// writes under one lock gives. The sharded apply is the gated one by now, and
    /// would be no measure of it. Both backends.
    #[test]
    fn the_gated_apply_with_no_custody_is_the_sharded_apply() {
        let unarmed = |_| crate::custody::Custody {
            high: u64::MAX,
            ..crate::custody::Custody::default()
        };
        for backend in [super::StoreBackend::Redb, super::StoreBackend::Log] {
            let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
            let keys: Vec<String> = (0..9).map(|i| format!("q/g{i}")).collect();
            let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
            let mut next = |n: u64| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed % n
            };
            let mut batches = Vec::new();
            for _ in 0..60 {
                let batch: Vec<(Epoch, ReplOp)> = (0..=next(4))
                    .map(|_| {
                        let key = &keys[usize::try_from(next(9)).unwrap()];
                        let op = match next(10) {
                            0..=5 => append_at(key, next(6) + 1),
                            6..=8 => truncate_to(key, next(7)),
                            _ => ReplOp::Remove { key: key.clone() },
                        };
                        (next(4) + 1, op)
                    })
                    .collect();
                batches.push(batch);
            }
            let content = |r: &ReplicaState| {
                let of =
                    |key: &String| (r.epoch_entries(key), r.watermark(key), r.fence_for_key(key));
                keys.iter().map(of).collect::<Vec<_>>()
            };
            let mut answers = Vec::new();
            for (way, dir) in dirs.iter().enumerate() {
                let state = Mutex::new(ReplicaState::open_store(dir.path(), 1, backend).unwrap());
                let mut said = Vec::new();
                for batch in &batches {
                    said.push(match way {
                        0 => state.lock().unwrap().apply_batch(batch),
                        1 => ReplicaState::apply_batch_gated(&state, 0, batch, None).accepted,
                        _ => {
                            let gated =
                                ReplicaState::apply_batch_gated(&state, 0, batch, Some(&unarmed));
                            assert_eq!((gated.empty.len(), gated.refused), (0, [0; 5]));
                            gated.accepted
                        }
                    });
                }
                drop(state);
                let reopened = ReplicaState::open_store(dir.path(), 1, backend).unwrap();
                answers.push((said, content(&reopened)));
            }
            assert!(answers[0].0.iter().flatten().any(|taken| *taken));
            assert!(answers[0].0.iter().flatten().any(|taken| !*taken));
            assert_eq!(answers[0], answers[1], "{backend:?}: no custody");
            assert_eq!(
                answers[0], answers[2],
                "{backend:?}: a state that is not armed"
            );
        }
    }

    /// An older op that is in line before the first write of the epoch that names
    /// the node: a truncation at the old epoch, then an append at the new one. On a
    /// copy without rows the truncation is refused and leaves no mark, and the
    /// append is taken. On a copy with rows both are refused, and the group is to be
    /// emptied first. Neither refusal raises the fence. Both backends.
    #[test]
    fn an_older_op_queued_before_the_first_write_of_the_naming_epoch_leaves_no_mark() {
        for backend in [super::StoreBackend::Redb, super::StoreBackend::Log] {
            for rows in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let (key, _) = first_of(7);
                let state = guarded(dir.path(), backend);
                if rows {
                    assert!(state.lock().unwrap().apply(2, &append_at(&key, 1)));
                }
                let custody = |_| custody_at(5, &[5]);
                let batch = [(2, truncate_to(&key, 9)), (5, append_at(&key, 1))];
                let gated =
                    ReplicaState::apply_batch_gated(&state, SHARD_OF_7, &batch, Some(&custody));
                let which = format!("{backend:?}, rows {rows}");
                let r = state.lock().unwrap();
                if rows {
                    assert_eq!(gated.accepted, [false, false], "{which}");
                    assert_eq!(gated.empty, BTreeSet::from([7]), "{which}");
                    assert_eq!(gated.refused, [0, 1, 0, 0, 1], "{which}");
                    assert_eq!(r.group_fence(7), 2, "{which}: no fence was raised");
                } else {
                    assert_eq!(gated.accepted, [false, true], "{which}");
                    assert!(gated.empty.is_empty(), "{which}");
                    assert_eq!(gated.refused, [0, 1, 0, 0, 0], "{which}");
                    assert_eq!((r.watermark(&key), r.group_fence(7)), (0, 5), "{which}");
                    assert_eq!(r.entries(&key).len(), 1, "{which}");
                }
            }
        }
    }

    /// Two new epochs of one group in one batch, on a node whose lease state has
    /// minted the first only: the second is ahead of the state, which cannot say
    /// whom it names, and an append of it is refused. So is any op ahead of the
    /// state that follows a lower one taken in the same batch: the copy holds rows
    /// by then. Alone on an empty copy, an op ahead that is no append is taken, a
    /// fence among them, and an append is not.
    #[test]
    fn an_op_ahead_of_the_state_is_taken_only_as_no_append_onto_an_empty_copy() {
        for backend in [super::StoreBackend::Redb, super::StoreBackend::Log] {
            let (key, _) = first_of(7);
            let custody = |_| custody_at(5, &[5]);
            let gate = |batch: &[(Epoch, ReplOp)]| {
                let dir = tempfile::tempdir().unwrap();
                let state = guarded(dir.path(), backend);
                let gated =
                    ReplicaState::apply_batch_gated(&state, SHARD_OF_7, batch, Some(&custody));
                let fence = state.lock().unwrap().group_fence(7);
                (gated.accepted, gated.refused[0], fence)
            };
            let two_epochs = [(5, append_at(&key, 1)), (6, append_at(&key, 2))];
            assert_eq!(gate(&two_epochs), (vec![true, false], 1, 5), "{backend:?}");
            let then_a_fence = [(5, append_at(&key, 1)), (6, truncate_to(&key, 0))];
            assert_eq!(
                gate(&then_a_fence),
                (vec![true, false], 1, 5),
                "{backend:?}"
            );
            let a_fence = [(6, truncate_to(&key, 0))];
            assert_eq!(gate(&a_fence), (vec![true], 0, 6), "{backend:?}");
            let an_append = [(6, append_at(&key, 1))];
            assert_eq!(gate(&an_append), (vec![false], 1, 0), "{backend:?}");
        }
    }

    /// One op of group 7 through the gate, onto a copy whose fence is `fence`, with
    /// rows or without, under `custody`: whether it was taken, why it was refused,
    /// whether the copy is to be emptied, and the copy's fence afterwards.
    fn gate_one(
        custody: &crate::custody::Custody,
        (rows, fence): (bool, Epoch),
        (epoch, op): (Epoch, &ReplOp),
    ) -> (bool, Option<usize>, bool, Epoch) {
        let dir = tempfile::tempdir().unwrap();
        let state = guarded(dir.path(), super::StoreBackend::Redb);
        let key = super::op_key(op).to_owned();
        let held = if rows {
            append_at(&key, 1)
        } else {
            truncate_to(&key, 0)
        };
        assert!(state.lock().unwrap().apply(fence, &held));
        assert_eq!(state.lock().unwrap().rows_held(7), rows);
        let reading = |_| custody.clone();
        let batch = [(epoch, op.clone())];
        let gated = ReplicaState::apply_batch_gated(&state, SHARD_OF_7, &batch, Some(&reading));
        let why = gated.refused.iter().position(|count| *count == 1);
        assert_eq!(gated.refused.iter().sum::<u64>(), u64::from(why.is_some()));
        let after = state.lock().unwrap().group_fence(7);
        (gated.accepted[0], why, gated.empty.contains(&7), after)
    }

    /// Every rule of the gate, reached through the batch apply: one op against a
    /// copy of group 7 with a fence of 4, with and without rows, under a lease state
    /// built for the rule. What the copy answers, why it refused, whether it is to be
    /// emptied, and that a refusal raises no fence.
    #[test]
    fn every_rule_of_the_gate_is_reached_through_the_batch_apply() {
        use crate::custody::Custody;
        let (key, _) = first_of(7);
        let state = |legacy: Option<bool>, named_at: &[Epoch]| Custody {
            legacy,
            ..custody_at(10, named_at)
        };
        let unleased = Custody {
            leased: false,
            present: 0,
            ..custody_at(10, &[])
        };
        let unarmed = Custody {
            high: 10,
            ..Custody::default()
        };
        let (fence, append) = (truncate_to(&key, 0), append_at(&key, 9));
        let (rows, empty) = ((true, 4), (false, 4));
        let taken = |at: Epoch| (true, None, false, at);
        let refused = |why: usize| (false, Some(why), false, 4);
        let named = state(None, &[10]);

        // 1: an epoch the state has not minted.
        assert_eq!(gate_one(&named, empty, (11, &append)), refused(0));
        assert_eq!(gate_one(&named, rows, (11, &fence)), refused(0));
        assert_eq!(gate_one(&named, empty, (11, &fence)), taken(11));
        assert_eq!(
            gate_one(&named, (true, 12), (12, &fence)),
            taken(12),
            "answered for"
        );
        // 2: a state that is not armed, a group without a lease.
        assert_eq!(gate_one(&unarmed, rows, (10, &append)), taken(10));
        assert_eq!(gate_one(&unleased, rows, (10, &append)), taken(10));
        // 3: below the first epoch that names the node, which is above the fence.
        assert_eq!(gate_one(&state(None, &[8]), empty, (6, &fence)), refused(1));
        // 4: an append at an epoch whose set names another node.
        assert_eq!(
            gate_one(&state(None, &[8]), empty, (9, &append)),
            refused(2)
        );
        // 5: at the fence.
        assert_eq!(gate_one(&state(None, &[]), rows, (4, &fence)), taken(4));
        // 6: the node is in the set from before the arming.
        let from_before = state(Some(true), &[2, 10]);
        assert_eq!(gate_one(&from_before, rows, (10, &append)), taken(10));
        // 7: named at or below the fence: the ordinary new epoch of a kept copy.
        assert_eq!(
            gate_one(&state(None, &[3, 10]), rows, (10, &append)),
            taken(10)
        );
        // 8: nothing names the node, before the first seal.
        assert_eq!(
            gate_one(&state(Some(false), &[]), rows, (10, &fence)),
            taken(10)
        );
        // 9: named anew, and the copy holds nothing.
        assert_eq!(gate_one(&named, empty, (10, &append)), taken(10));
        // 10: a newcomer with rows, before the first seal.
        let newcomer = state(Some(false), &[10]);
        assert_eq!(gate_one(&newcomer, rows, (10, &append)), refused(3));
        assert_eq!(gate_one(&newcomer, rows, (10, &fence)), refused(3));
        // 11: named anew, with rows: the copy is emptied first.
        assert_eq!(
            gate_one(&named, rows, (10, &append)),
            (false, Some(4), true, 4)
        );
    }

    /// One batch over two groups that the node's lease state says different things
    /// of: each op is judged by its own group's reading. Here one group names the
    /// node at the epoch and the other names another node there.
    #[test]
    fn two_groups_in_one_batch_are_each_judged_by_their_own_reading() {
        let dir = tempfile::tempdir().unwrap();
        let state = guarded(dir.path(), super::StoreBackend::Redb);
        let (ours, _) = first_of(7);
        // A group of the same file of the store.
        let other = (8..crate::placement::NUM_GROUPS)
            .find(|group| super::shard_of_group(*group, 2) == SHARD_OF_7)
            .unwrap();
        let (theirs, _) = first_of(other);
        let reading = |group| custody_at(5, if group == 7 { &[5] } else { &[] });
        for order in [[&theirs, &ours], [&ours, &theirs]] {
            let batch = order.map(|key| (5, append_at(key, 1)));
            let gated = ReplicaState::apply_batch_gated(&state, SHARD_OF_7, &batch, Some(&reading));
            let taken = order.map(|key| *key == ours);
            assert_eq!(gated.accepted, taken);
            assert_eq!(gated.refused, [0, 0, 1, 0, 0]);
        }
        let copy = state.lock().unwrap();
        assert_eq!((copy.group_fence(7), copy.group_fence(other)), (5, 0));
    }

    /// The first write of a new epoch asks whether the copy holds anything of the
    /// group. It reads a count: the index of the keys is not built for it.
    #[test]
    fn a_first_write_of_a_new_epoch_on_a_copy_whose_index_was_dropped_builds_none() {
        let dir = tempfile::tempdir().unwrap();
        let (key, wrote) = first_of(7);
        let state = guarded(dir.path(), super::StoreBackend::Redb);
        assert!(state.lock().unwrap().apply(2, &wrote));
        let _ = state.lock().unwrap().keys_of_group(7);
        state.lock().unwrap().drop_group_index();
        // Named from 5 on a copy with rows: the rows decide, and are asked for.
        let custody = |_| custody_at(5, &[5]);
        let batch = [(5, append_at(&key, 2))];
        let gated = ReplicaState::apply_batch_gated(&state, SHARD_OF_7, &batch, Some(&custody));
        assert_eq!((gated.accepted, gated.refused[4]), (vec![false], 1));
        assert!(!state.lock().unwrap().has_group_index());
    }

    /// A purge empties a copy from outside the shard writers. One that ran between
    /// a batch's decision and its apply would leave what the batch had decided on
    /// behind, in a copy that was emptied: a mark with nothing under it. The purge
    /// waits for the batch, and takes what the batch wrote with the rest.
    #[test]
    fn a_write_decided_while_a_purge_runs_lands_whole_or_not_at_all() {
        let dir = tempfile::tempdir().unwrap();
        let (key, wrote) = first_of(7);
        {
            let state = Arc::new(guarded(dir.path(), super::StoreBackend::Redb));
            assert!(state.lock().unwrap().apply(2, &wrote));
            let (start, started) = std::sync::mpsc::channel::<()>();
            let (purged, done) = std::sync::mpsc::channel::<()>();
            // The group is past this copy's fence, and nothing names the node.
            let custody = |_| custody_at(5, &[]);
            let purge = {
                let state = state.clone();
                std::thread::spawn(move || {
                    started.recv().unwrap();
                    let keys = crate::custody::purge(&state, &custody, 7, &|| true);
                    let _ = purged.send(());
                    keys
                })
            };
            super::AFTER_DECIDE.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    start.send(()).unwrap();
                    // SETTLE(purge-waits-for-batch): the purge has to wait for this
                    // batch, and a purge that is waiting shows nothing to poll. Were it
                    // to go ahead here it would answer at once and end the wait early;
                    // as built the wait runs out and the batch goes on.
                    let _ = done.recv_timeout(std::time::Duration::from_millis(200));
                }));
            });
            // A truncation at the epoch the copy has answered for: taken.
            let batch = [(2, truncate_to(&key, 1))];
            let gated = ReplicaState::apply_batch_gated(&state, SHARD_OF_7, &batch, Some(&custody));
            assert_eq!(gated.accepted, [true], "decided before the purge");
            assert_eq!(purge.join().unwrap(), 1, "the purge took the key");
            let mut r = state.lock().unwrap();
            assert!(r.rows_of_group(7).is_empty(), "a mark was left behind");
        }
        let mut r = ReplicaState::open_store(dir.path(), 2, super::StoreBackend::Redb).unwrap();
        assert!(r.rows_of_group(7).is_empty(), "and on disk");
    }

    /// What a count of the rows has to come to: for every group, the keys the copy
    /// holds an entry or a truncation mark above 0 of, found by looking at everything.
    fn recount(r: &ReplicaState) -> BTreeMap<crate::lease_raft::GroupId, usize> {
        let mut keys: std::collections::BTreeSet<&String> = r.logs.keys().collect();
        keys.extend(r.truncated.keys());
        let mut counts = BTreeMap::new();
        for key in keys.into_iter().filter(|key| r.holds_key(key)) {
            *counts.entry(group_of_key(key)).or_default() += 1;
        }
        counts
    }

    /// The counts of a copy's rows follow every apply: over seeded appends,
    /// truncations to 0 and above, removals and keys that come back, they are what a
    /// recount finds, group by group, and a group without a key has no count. A store
    /// that is opened again holds none until it counts, and then counts the same.
    /// Both backends.
    #[test]
    fn the_row_counts_equal_a_recount_after_seeded_ops_and_after_a_reopen() {
        for backend in [super::StoreBackend::Redb, super::StoreBackend::Log] {
            let dir = tempfile::tempdir().unwrap();
            let keys: Vec<String> = (0..12).map(|i| format!("q/c{i}")).collect();
            let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
            let mut next = |n: u64| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed % n
            };
            let last = {
                let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
                // Something is held before the count is taken.
                assert!(r.apply(1, &append_at(&keys[0], 1)));
                assert!(r.apply(1, &truncate_to(&keys[1], 0)));
                assert!(r.apply(1, &truncate_to(&keys[2], 3)));
                r.count_rows();
                assert_eq!(r.counts.as_ref(), Some(&recount(&r)), "{backend:?}");
                for step in 0..400 {
                    let key = &keys[usize::try_from(next(12)).unwrap()];
                    let op = match next(10) {
                        0..=4 => append_at(key, next(8) + 1),
                        5..=7 => truncate_to(key, next(9)),
                        _ => ReplOp::Remove { key: key.clone() },
                    };
                    if step % 2 == 0 {
                        assert!(r.apply(1, &op));
                    } else {
                        assert_eq!(r.apply_batch(&[(1, op)]), [true]);
                    }
                    let counted = r.counts.clone().expect("the counts are kept");
                    assert_eq!(counted, recount(&r), "{backend:?}, step {step}");
                    assert!(counted.values().all(|count| *count > 0));
                    for group in 0..crate::placement::NUM_GROUPS {
                        assert_eq!(r.rows_held(group), counted.contains_key(&group));
                    }
                }
                assert!(!recount(&r).is_empty(), "the ops left nothing to count");
                recount(&r)
            };
            let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
            assert_eq!(r.counts, None, "{backend:?}: a count that was never taken");
            r.count_rows();
            assert_eq!(r.counts, Some(last), "{backend:?}: after a reopen");
        }
    }

    /// A truncation mark of 0 alone is the row a fence leaves for a key that was
    /// recovered empty, and is no key: the group holds nothing, counted or not. A mark
    /// above 0 is a queue read to its end, and is one.
    #[test]
    fn a_mark_of_zero_alone_is_no_row() {
        for counted in [true, false] {
            let (key, _) = first_of(7);
            let mut r = ReplicaState::new();
            if counted {
                r.count_rows();
            }
            assert!(r.apply(1, &truncate_to(&key, 0)));
            assert!(!r.rows_held(7), "counted {counted}");
            assert_eq!(r.rows_of_group(7), vec![key.clone()], "the row is there");
            assert!(r.apply(1, &truncate_to(&key, 4)));
            assert!(r.rows_held(7), "counted {counted}");
            assert!(!r.rows_held(8));
            assert!(r.apply(1, &ReplOp::Remove { key: key.clone() }));
            assert!(!r.rows_held(7), "counted {counted}");
        }
    }

    /// A store that never asked for the counts keeps none, whatever it applies, and
    /// answers by looking at what it holds.
    #[test]
    fn an_unguarded_store_keeps_no_count() {
        let (key, wrote) = first_of(7);
        let mut r = ReplicaState::new();
        assert!(r.apply(1, &wrote));
        assert_eq!(r.apply_batch(&[(1, append_at(&key, 2))]), [true]);
        assert!(r.forget(&key));
        assert!(r.apply(1, &wrote));
        assert_eq!(r.counts, None);
        assert!(r.rows_held(7) && !r.rows_held(8));
    }

    /// Emptying a copy of a group removes every key of the group, also one that is
    /// only a mark of 0, a section at a time, and nothing of another group. The fence
    /// stays where it was, the start is raised to it, the stamp is cleared, and the
    /// store is still filled. After a reopen the same. Both backends.
    #[test]
    fn a_purged_group_is_gone_with_its_marks_and_its_stamp_and_keeps_its_fence() {
        for backend in [super::StoreBackend::Redb, super::StoreBackend::Log] {
            let dir = tempfile::tempdir().unwrap();
            let (group, keys) = keys_in_one_group(5);
            let (other_key, other) = first_of(if group == 7 { 8 } else { 7 });
            let other_group = group_of_key(&other_key);
            let set = vec![n("a"), n("b")];
            {
                let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
                assert!(r.fill_fences(|_| 2));
                r.count_rows();
                assert!(r.apply(6, &append_at(&keys[0], 1)));
                assert!(r.apply(6, &append_at(&keys[1], 1)));
                assert!(r.apply(6, &truncate_to(&keys[2], 9)));
                assert!(r.apply(6, &truncate_to(&keys[3], 0)));
                assert!(r.apply(4, &other));
                r.mark_groups_current(&[(group, set.clone()), (other_group, set.clone())]);

                assert_eq!(r.purge_group(group, 3), (3, true), "{backend:?}");
                assert!(!r.group_current(group, &set), "the stamp goes first");
                assert_eq!(r.start_of(group), 6, "and the start with the first section");
                assert_eq!(r.purge_group(group, 3), (1, false), "{backend:?}");
                assert_eq!(r.purge_group(group, 3), (0, false), "nothing is left");
                assert!(r.rows_of_group(group).is_empty() && !r.rows_held(group));
            }
            let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
            let which = format!("{backend:?}, after a reopen");
            assert!(r.rows_of_group(group).is_empty(), "{which}");
            assert_eq!((r.group_fence(group), r.start_of(group)), (6, 6), "{which}");
            assert!(!r.group_current(group, &set), "{which}");
            assert!(r.filled(), "{which}");
            // Another group is as it was.
            assert_eq!(r.keys(), vec![other_key.clone()], "{which}");
            assert_eq!(
                (r.group_fence(other_group), r.start_of(other_group)),
                (4, 2)
            );
            assert!(r.group_current(other_group, &set), "{which}");
            // And the copy still refuses what it refused.
            assert!(!r.apply(5, &append_at(&keys[0], 1)), "{which}");
        }
    }

    /// A start never falls when a copy is emptied either, and a store that was never
    /// filled is not emptied: it has no start to raise, and nothing counts its copies
    /// by one.
    #[test]
    fn a_purge_raises_no_start_above_its_own_and_leaves_an_unfilled_store_alone() {
        let (key, wrote) = first_of(7);
        let mut r = ReplicaState::new();
        assert!(r.apply(5, &wrote));
        assert_eq!(r.purge_group(7, 10), (0, false));
        assert_eq!(r.keys(), vec![key.clone()]);

        assert!(r.fill_fences(|_| 9));
        assert_eq!((r.group_fence(7), r.start_of(7)), (5, 9));
        assert_eq!(r.purge_group(7, 10), (1, false));
        assert_eq!((r.group_fence(7), r.start_of(7)), (5, 9));
        assert!(r.keys().is_empty());
    }

    /// The start rows change nothing the fences are read for: a write is judged by
    /// its group's fence and not by the start, a key's fence is its group's, a factor
    /// change's fence raise moves the groups' fences and leaves the starts, and the
    /// store is filled as before.
    #[test]
    fn the_start_rows_change_nothing_the_fences_are_read_for() {
        for backend in [super::StoreBackend::Redb, super::StoreBackend::Log] {
            let dir = tempfile::tempdir().unwrap();
            let (key, wrote) = first_of(7);
            let mut r = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
            assert!(r.apply(5, &wrote));
            assert!(r.fill_fences(|_| 9));
            assert_eq!((r.fence_for_key(&key), r.start_of(7)), (5, 9));
            // Below the start and at the fence: taken. Below the fence: refused.
            assert!(r.apply(5, &append_at(&key, 2)));
            assert!(!r.apply(4, &append_at(&key, 3)));
            let before = starts(&r);
            assert!(r.raise_fences(7));
            assert_eq!(r.group_fence(7), 7);
            assert_eq!(r.group_fence(8), 9, "a fence above the floor stays");
            assert_eq!(starts(&r), before, "{backend:?}");
            assert_eq!(r.fences.get(&ReplicaState::FILLED), Some(&0));
            assert!(r.filled());
        }
    }

    /// What a copy says of itself: whether its store is filled, the group's start, and
    /// the set its caught-up stamp names.
    #[test]
    fn the_facts_of_a_copy_are_its_fill_its_start_and_its_stamp() {
        let set = vec![n("a"), n("b")];
        let mut r = ReplicaState::new();
        assert_eq!(r.facts(7), super::CopyFacts::default());
        r.mark_groups_current(&[(7, set.clone())]);
        assert!(r.fill_fences(|group| group + 1));
        let facts = r.facts(7);
        assert!(facts.filled);
        assert_eq!(facts.start, 8);
        assert_eq!(facts.stamp, set.iter().cloned().collect());
        let other = r.facts(9);
        assert_eq!(
            (other.filled, other.start, other.stamp.len()),
            (true, 10, 0)
        );
    }

    /// What a 1.3.0 binary makes of a store that holds the fill's mark and the starts.
    /// This is 1.3.0's loop over the fence rows of the redb engine, word for word: it
    /// parses the number after `fence/` and keeps the row. The starts and the mark are
    /// fences of groups it does not have, which it never asks for; every group it has
    /// reads the fence it had.
    #[test]
    fn a_1_3_binary_reads_the_start_rows_as_fences_of_groups_it_does_not_have() {
        use crate::placement::NUM_GROUPS;
        let dir = tempfile::tempdir().unwrap();
        let (_, wrote) = first_of(7);
        let had: Vec<Epoch> = {
            let mut r = ReplicaState::open_store(dir.path(), 2, super::StoreBackend::Redb).unwrap();
            assert!(r.apply(90, &wrote));
            assert!(r.fill_fences(|group| group + 3));
            (0..NUM_GROUPS).map(|g| r.group_fence(g)).collect()
        };
        let mut fences = super::Fences::new();
        let mut rows = Vec::new();
        for file in 0..2 {
            let db = redb::Database::open(dir.path().join(super::shard_file_name(file))).unwrap();
            let txn = db.begin_read().unwrap();
            for item in txn
                .open_table(super::R_META)
                .unwrap()
                .range::<&str>(..)
                .unwrap()
            {
                let (k, v) = item.unwrap();
                if let Some(group) = k.value().strip_prefix(super::R_FENCE_PREFIX) {
                    if let Ok(group) = group.parse::<crate::lease_raft::GroupId>() {
                        fences.insert(group, v.value());
                    }
                }
                rows.push(k.value().to_string());
            }
        }
        for group in 0..NUM_GROUPS {
            assert_eq!(
                fences.get(&group),
                Some(&had[usize::try_from(group).unwrap()])
            );
            assert!(
                rows.contains(&format!("fence/{}", 840 + group)),
                "group {group}"
            );
        }
        assert_eq!(
            fences.get(&(840 + 7)),
            Some(&90),
            "the start, as a fence of group 847"
        );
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

    /// An append whose wait is dropped, by a task that was aborted here, is no longer
    /// under way: the log is not busy with it, and the next append to the key takes its
    /// offset instead of waiting behind it for good.
    #[tokio::test]
    async fn an_append_whose_wait_is_dropped_is_no_longer_under_way() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let (a, b, c) = (n("a"), n("b"), n("c"));
        let set = vec![a.clone(), b, c];
        let sim = SimCluster::new(&[n("b"), n("c")]);
        let transport = StopsAfter {
            to: sim,
            left: Arc::new(AtomicUsize::new(0)),
            stopped: Arc::new(tokio::sync::Notify::new()),
        };
        let (left, stopped) = (transport.left.clone(), transport.stopped.clone());
        let lease = OwnershipLease {
            holder: a.clone(),
            epoch: 1,
        };
        let log = Arc::new(ClusterLog::new(a, lease, &set, transport));
        let key = "q/x".to_string();

        // Its deliveries are out and never answered; whoever waited for it gives up.
        let wait = {
            let (log, key) = (log.clone(), key.clone());
            tokio::spawn(async move { log.append(&key, b"given up".to_vec()).await })
        };
        stopped.notified().await;
        assert!(log.busy());
        wait.abort();
        assert!(wait.await.is_err_and(|e| e.is_cancelled()));
        assert!(!log.busy(), "a dropped wait still counts as under way");

        // The same while the log's state is in use: the guard cannot have it there and
        // then, and takes the append back as soon as it can.
        let wait = {
            let (log, key) = (log.clone(), key.clone());
            tokio::spawn(async move { log.append(&key, b"given up too".to_vec()).await })
        };
        for _ in 0..100 {
            if log.busy() {
                break;
            }
            tokio::task::yield_now().await;
        }
        let in_use = log.state.lock().await;
        wait.abort();
        assert!(wait.await.is_err_and(|e| e.is_cancelled()));
        assert_eq!(in_use.get(&key).map(|ks| ks.pending), Some(1));
        drop(in_use);
        for _ in 0..100 {
            if !log.busy() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(!log.busy(), "the guard never took the append back");

        left.store(usize::MAX, Ordering::SeqCst);
        assert_eq!(log.append(&key, b"next".to_vec()).await.unwrap(), 1);
        let read = log.read(&key, 0, 10).await.unwrap();
        let records: Vec<_> = read.iter().map(|e| e.record.as_slice()).collect();
        assert_eq!(records, [b"next".as_slice()]);
    }

    /// A transport whose deliveries wait until the test opens it.
    #[derive(Clone)]
    struct Held {
        to: Arc<SimCluster>,
        open: tokio::sync::watch::Receiver<bool>,
        waiting: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl ReplicaTransport for Held {
        async fn deliver(&self, replica: &NodeId, epoch: Epoch, op: &ReplOp) -> bool {
            self.waiting
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut open = self.open.clone();
            if open.wait_for(|open| *open).await.is_err() {
                return false;
            }
            self.to.deliver(replica, epoch, op).await
        }
    }

    /// A log of `a` over [a, b, c] with one append under way: both deliveries are out
    /// and wait for `open`.
    async fn one_append_under_way() -> (
        Arc<ClusterLog<Held>>,
        tokio::task::JoinHandle<Result<Offset, ReplError>>,
        tokio::sync::watch::Sender<bool>,
    ) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let (a, b, c) = (n("a"), n("b"), n("c"));
        let set = vec![a.clone(), b, c];
        let (open, opened) = tokio::sync::watch::channel(false);
        let waiting = Arc::new(AtomicUsize::new(0));
        let transport = Held {
            to: SimCluster::new(&[n("b"), n("c")]),
            open: opened,
            waiting: waiting.clone(),
        };
        let lease = OwnershipLease {
            holder: a.clone(),
            epoch: 1,
        };
        let log = Arc::new(ClusterLog::new(a, lease, &set, transport));
        let append = {
            let log = log.clone();
            tokio::spawn(async move { log.append(&"q/x".to_string(), b"held".to_vec()).await })
        };
        for _ in 0..1000 {
            if waiting.load(Ordering::SeqCst) >= 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            waiting.load(Ordering::SeqCst),
            2,
            "the append's deliveries are not out"
        );
        assert!(log.busy());
        (log, append, open)
    }

    /// The wait for a whole log is no wait when nothing is under way: not a moment of
    /// its bound passes.
    #[tokio::test(start_paused = true)]
    async fn quiesce_returns_at_once_when_nothing_is_under_way() {
        let (a, b) = (n("a"), n("b"));
        let lease = OwnershipLease {
            holder: a.clone(),
            epoch: 1,
        };
        let set = vec![a.clone(), b.clone()];
        let log = ClusterLog::new(a, lease, &set, SimCluster::new(&[b]));
        log.append(&"q/x".to_string(), b"done".to_vec())
            .await
            .unwrap();
        let before = tokio::time::Instant::now();
        log.quiesce(std::time::Duration::from_hours(1)).await;
        assert_eq!(tokio::time::Instant::now(), before);
    }

    /// It returns when the last thing under way resolves, and not before.
    #[tokio::test(start_paused = true)]
    async fn quiesce_returns_when_the_last_append_resolves() {
        let (log, append, open) = one_append_under_way().await;
        let before = tokio::time::Instant::now();
        let quiet = {
            let log = log.clone();
            tokio::spawn(async move { log.quiesce(std::time::Duration::from_hours(1)).await })
        };
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert!(
            !quiet.is_finished(),
            "it did not wait for the append under way"
        );
        open.send(true).unwrap();
        quiet.await.unwrap();
        assert_eq!(append.await.unwrap().unwrap(), 1);
        assert!(!log.busy());
        assert!(
            before.elapsed() < std::time::Duration::from_hours(1),
            "it waited out its bound"
        );
    }

    /// It gives up after its bound and stops nothing: the append commits when its
    /// followers answer later.
    #[tokio::test(start_paused = true)]
    async fn quiesce_gives_up_after_its_bound_and_seals_nothing() {
        let (log, append, open) = one_append_under_way().await;
        let before = tokio::time::Instant::now();
        log.quiesce(std::time::Duration::from_secs(2)).await;
        assert_eq!(before.elapsed(), std::time::Duration::from_secs(2));
        assert!(log.busy(), "the append is still under way");
        open.send(true).unwrap();
        assert_eq!(
            append.await.unwrap().unwrap(),
            1,
            "the wait stopped the append"
        );
    }

    /// The two lives of a key, all under way at once: an append, the key's removal,
    /// and the next append, which creates the key again at the same offset. Every
    /// delivery waits for `open`.
    struct TwoLives<T: ReplicaTransport = Held> {
        log: Arc<ClusterLog<T>>,
        key: String,
        old: tokio::task::JoinHandle<Result<Offset, ReplError>>,
        removal: tokio::task::JoinHandle<Result<(), ReplError>>,
        new: tokio::task::JoinHandle<Result<Offset, ReplError>>,
        open: tokio::sync::watch::Sender<bool>,
    }

    async fn two_lives() -> TwoLives {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let (a, b, c) = (n("a"), n("b"), n("c"));
        let set = vec![a.clone(), b, c];
        let (open, opened) = tokio::sync::watch::channel(false);
        let waiting = Arc::new(AtomicUsize::new(0));
        let transport = Held {
            to: SimCluster::new(&[n("b"), n("c")]),
            open: opened,
            waiting: waiting.clone(),
        };
        let lease = OwnershipLease {
            holder: a.clone(),
            epoch: 1,
        };
        let log = Arc::new(ClusterLog::new(a, lease, &set, transport));
        let key = "q/x".to_string();
        let held = |deliveries: usize| {
            let waiting = waiting.clone();
            async move {
                for _ in 0..1000 {
                    if waiting.load(Ordering::SeqCst) >= deliveries {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                assert!(waiting.load(Ordering::SeqCst) >= deliveries);
            }
        };
        let append = |record: &'static [u8]| {
            let (log, key) = (log.clone(), key.clone());
            tokio::spawn(async move { log.append(&key, record.to_vec()).await })
        };
        // An append to both followers; the removal, which tells them one after the
        // other and has dropped the key by then; the next append.
        let old = append(b"old");
        held(2).await;
        let removal = {
            let (log, key) = (log.clone(), key.clone());
            tokio::spawn(async move { log.remove(&key).await })
        };
        held(3).await;
        let new = append(b"new");
        held(5).await;
        TwoLives {
            log,
            key,
            old,
            removal,
            new,
            open,
        }
    }

    /// A wait that outlived its key is dropped. Its guard finds the key's next life
    /// under the same name, with an append staged at the offset its own had, and must
    /// leave it alone: it took that append back, and the offset was handed out again.
    #[tokio::test]
    async fn a_dropped_wait_leaves_the_next_life_of_its_key_alone() {
        let lives = two_lives().await;
        lives.old.abort();
        assert!(lives.old.await.is_err_and(|e| e.is_cancelled()));
        assert!(
            lives.log.busy(),
            "the old wait's guard took the new append back"
        );
        lives.open.send(true).unwrap();
        assert_eq!(lives.new.await.unwrap().unwrap(), 1);
        lives.removal.await.unwrap().unwrap();
        let read = lives.log.read(&lives.key, 0, 10).await.unwrap();
        let records: Vec<_> = read.iter().map(|e| e.record.as_slice()).collect();
        assert_eq!(records, [b"new".as_slice()]);
    }

    /// The same when the old wait runs to its end. It used to commit into the key's
    /// next life: its own offset there, at which the new append then waited for good.
    #[tokio::test(start_paused = true)]
    async fn a_wait_that_outlived_its_key_does_not_commit_into_its_next_life() {
        let lives = two_lives().await;
        lives.open.send(true).unwrap();
        assert!(lives.old.await.unwrap().is_err(), "it has no key any more");
        let new = tokio::time::timeout(std::time::Duration::from_secs(5), lives.new).await;
        assert_eq!(
            new.expect("the new append never resolved")
                .unwrap()
                .unwrap(),
            1
        );
        lives.removal.await.unwrap().unwrap();
    }

    /// A transport that holds the appends at one offset until the test opens it, and
    /// counts them. Everything else, a removal's mark among it, goes straight through.
    #[derive(Clone)]
    struct HeldAt {
        to: Arc<SimCluster>,
        offset: Offset,
        open: tokio::sync::watch::Receiver<bool>,
        waiting: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl ReplicaTransport for HeldAt {
        async fn deliver(&self, replica: &NodeId, epoch: Epoch, op: &ReplOp) -> bool {
            if matches!(op, ReplOp::Append { offset, .. } if *offset == self.offset) {
                self.waiting
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let mut open = self.open.clone();
                if open.wait_for(|open| *open).await.is_err() {
                    return false;
                }
            }
            self.to.deliver(replica, epoch, op).await
        }
    }

    type HeldLog = (
        Arc<ClusterLog<HeldAt>>,
        tokio::sync::watch::Sender<bool>,
        Arc<std::sync::atomic::AtomicUsize>,
    );

    /// A log of `a` over [a, b, c] whose appends at `offset` wait for the sender.
    fn log_holding(offset: Offset) -> HeldLog {
        let (a, b, c) = (n("a"), n("b"), n("c"));
        let set = vec![a.clone(), b, c];
        let (open, opened) = tokio::sync::watch::channel(false);
        let waiting = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let transport = HeldAt {
            to: SimCluster::new(&[n("b"), n("c")]),
            offset,
            open: opened,
            waiting: waiting.clone(),
        };
        let lease = OwnershipLease {
            holder: a.clone(),
            epoch: 1,
        };
        let log = Arc::new(ClusterLog::new(a, lease, &set, transport));
        (log, open, waiting)
    }

    /// Let the tasks run until `deliveries` appends are held back.
    async fn held_back(waiting: &std::sync::atomic::AtomicUsize, deliveries: usize) {
        use std::sync::atomic::Ordering::SeqCst;
        for _ in 0..1000 {
            if waiting.load(SeqCst) >= deliveries {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(waiting.load(SeqCst) >= deliveries);
    }

    /// The two lives of a key around a removal that keeps a mark. One record is
    /// committed; an append at the next offset is under way; then the removal, which
    /// has returned; then the next append, which is given the offset the old one had.
    /// The deliveries of both appends wait for `open`; the mark's do not.
    async fn two_lives_around_a_mark() -> TwoLives<HeldAt> {
        let (log, open, waiting) = log_holding(2);
        let key = "q/x".to_string();
        log.append(&key, b"base".to_vec()).await.unwrap();
        let append = |record: &'static [u8]| {
            let (log, key) = (log.clone(), key.clone());
            tokio::spawn(async move { log.append(&key, record.to_vec()).await })
        };
        let old = append(b"old");
        held_back(&waiting, 2).await;
        let removal = {
            let (log, key) = (log.clone(), key.clone());
            tokio::spawn(async move { log.let_go(&key).await })
        };
        for _ in 0..1000 {
            if removal.is_finished() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(removal.is_finished(), "the mark waited for an append");
        let new = append(b"new");
        held_back(&waiting, 4).await;
        TwoLives {
            log,
            key,
            old,
            removal,
            new,
            open,
        }
    }

    /// An append under way at a removal that keeps a mark belongs to the life that
    /// ended. Its wait, dropped, leaves the next life alone: the append staged there,
    /// at the offset its own had, is not its own.
    #[tokio::test]
    async fn a_dropped_wait_leaves_the_life_after_a_removals_mark_alone() {
        let lives = two_lives_around_a_mark().await;
        lives.old.abort();
        assert!(lives.old.await.is_err_and(|e| e.is_cancelled()));
        assert!(
            lives.log.busy(),
            "the old wait's guard took the new append back"
        );
        lives.open.send(true).unwrap();
        assert_eq!(lives.new.await.unwrap().unwrap(), 2, "above the mark");
        lives.removal.await.unwrap().unwrap();
        let read = lives.log.read(&lives.key, 0, 10).await.unwrap();
        let records: Vec<_> = (read.iter())
            .map(|e| (e.offset, e.record.as_slice()))
            .collect();
        assert_eq!(records, [(2, b"new".as_slice())]);
    }

    /// The same when the old wait runs to its end: it is refused, for its key is not
    /// the one it was staged in, and it commits nothing into the next life.
    #[tokio::test(start_paused = true)]
    async fn an_append_under_way_at_a_removal_belongs_to_the_life_that_ended() {
        let lives = two_lives_around_a_mark().await;
        lives.open.send(true).unwrap();
        assert!(lives.old.await.unwrap().is_err(), "it has no key any more");
        let new = tokio::time::timeout(std::time::Duration::from_secs(5), lives.new).await;
        assert_eq!(
            new.expect("the new append never resolved")
                .unwrap()
                .unwrap(),
            2
        );
        lives.removal.await.unwrap().unwrap();
        let read = lives.log.read(&lives.key, 0, 10).await.unwrap();
        let records: Vec<_> = (read.iter())
            .map(|e| (e.offset, e.record.as_slice()))
            .collect();
        assert_eq!(records, [(2, b"new".as_slice())]);
    }

    /// An append whose own deliveries are in, and which waits behind an earlier offset
    /// that is still under way, is woken by the removal and refused then: not when
    /// some other append of the log happens to resolve. With a record committed the
    /// removal keeps a mark; without one it is the plain removal.
    #[tokio::test(start_paused = true)]
    async fn a_wait_behind_an_earlier_offset_is_woken_by_the_removal() {
        for committed in [true, false] {
            let (log, open, waiting) = log_holding(if committed { 2 } else { 1 });
            let key = "q/x".to_string();
            if committed {
                log.append(&key, b"base".to_vec()).await.unwrap();
            }
            let append = |record: &'static [u8]| {
                let (log, key) = (log.clone(), key.clone());
                tokio::spawn(async move { log.append(&key, record.to_vec()).await })
            };
            let first = append(b"one");
            held_back(&waiting, 2).await;
            let second = append(b"two");
            for _ in 0..100 {
                tokio::task::yield_now().await;
            }
            assert!(!second.is_finished(), "it waits behind the first");
            log.let_go(&key).await.unwrap();
            let second = tokio::time::timeout(std::time::Duration::from_secs(1), second).await;
            let second = second.expect("nothing woke it");
            assert!(second.unwrap().is_err(), "committed: {committed}");
            open.send(true).unwrap();
            assert!(first.await.unwrap().is_err());
        }
    }

    /// The mark is the committed top, and an attempt above it is left where it is:
    /// here one that is still queued for this node's own copy when the removal comes,
    /// its wait given up. The next life is given that offset again and writes over
    /// the attempt.
    #[tokio::test]
    async fn the_next_life_writes_over_an_attempt_the_removal_left_above_its_mark() {
        let copy = Arc::new(std::sync::Mutex::new(ReplicaState::new()));
        let (writer, mut queued) = tokio::sync::mpsc::unbounded_channel::<super::DurableWrite>();
        let (park, mut parked) = tokio::sync::watch::channel(false);
        let store = copy.clone();
        tokio::spawn(async move {
            while let Some((epoch, op, reply)) = queued.recv().await {
                let _ = parked.wait_for(|parked| !*parked).await;
                reply.send(store.lock().unwrap().apply(epoch, &op));
            }
        });
        let set = vec![n("a"), n("b"), n("c")];
        let lease = OwnershipLease {
            holder: n("a"),
            epoch: 1,
        };
        let followers = SimCluster::new(&[n("b"), n("c")]);
        let log = ClusterLog::new(n("a"), lease, &set, followers)
            .with_local_store(copy.clone())
            .with_owner_writer(writer);
        let log = Arc::new(log);
        let key = "q/x".to_string();
        for _ in 0..5 {
            log.append(&key, b"r".to_vec()).await.unwrap();
        }
        // A sixth is handed to the writer, which is held back, and given up.
        park.send(true).unwrap();
        let tier = mqtt_storage::repl::DurabilityTier::Quorum;
        drop(log.submit_tiered(&key, b"six".to_vec(), tier).await);
        let removal = {
            let (log, key) = (log.clone(), key.clone());
            tokio::spawn(async move { log.let_go(&key).await })
        };
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        park.send(false).unwrap();
        removal.await.unwrap().unwrap();
        let held = || {
            let copy = copy.lock().unwrap();
            let entries = copy.entries(&key);
            let entries: Vec<_> = (entries.iter())
                .map(|e| (e.offset, e.record.clone()))
                .collect();
            (copy.watermark(&key), entries)
        };
        assert_eq!(held(), (5, vec![(6, b"six".to_vec())]), "left as it is");
        assert_eq!(log.append(&key, b"new".to_vec()).await.unwrap(), 6);
        assert_eq!(held(), (5, vec![(6, b"new".to_vec())]), "written over");
    }

    /// A key let go while no write quorum takes the mark is removed all the same, and
    /// is given no offset until a write quorum holds the mark. The follower that
    /// missed it holds it before it holds the first record of the key's next life.
    #[tokio::test]
    async fn a_key_let_go_without_a_quorum_gets_no_offset_before_its_mark_is_counted() {
        let (log, sim, followers) = group(1);
        let key = "q/x".to_string();
        for _ in 0..3 {
            log.append(&key, b"old".to_vec()).await.unwrap();
        }
        sim.down(&followers[0]);
        sim.down(&followers[1]);
        log.let_go(&key).await.unwrap();
        assert_eq!(log.live_range(&key).await.unwrap(), None, "removed");
        // No offset: the record comes back, and an append is refused as one without
        // a quorum is.
        let tier = mqtt_storage::repl::DurabilityTier::Quorum;
        match log.submit_open(&key, b"new".to_vec(), tier).await {
            Err(super::Refused::StartNotCounted(record)) => assert_eq!(record, b"new"),
            other => panic!("not refused for its start: {:?}", other.map(|_| ())),
        }
        assert!(matches!(
            log.count_start(&key).await,
            Err(ReplError::NoQuorum)
        ));
        let refused = log.append(&key, b"new".to_vec()).await;
        assert!(matches!(refused, Err(ReplError::NoQuorum)));
        // One follower back makes a write quorum with this node.
        sim.up(&followers[0]);
        assert_eq!(log.append(&key, b"new".to_vec()).await.unwrap(), 4);
        let read = sim.read(&followers[0], &key);
        let held: Vec<Offset> = read.entries.iter().map(|e| e.offset).collect();
        assert_eq!((read.watermark, held), (3, vec![4]));
    }

    /// A key let go while a write quorum takes the mark may live again at once: the
    /// removal's own count is the count, and nothing is asked a second time. And a log
    /// that was closed hands a record back for the group's newer log whatever its key's
    /// mark: that mark is not this log's to count any more.
    #[tokio::test]
    async fn a_key_let_go_with_a_quorum_may_live_again_at_once() {
        let tier = mqtt_storage::repl::DurabilityTier::Quorum;
        let (log, sim, followers) = group(1);
        let (counted, short) = ("q/counted".to_string(), "q/short".to_string());
        for key in [&counted, &short] {
            log.append(key, b"old".to_vec()).await.unwrap();
        }
        log.let_go(&counted).await.unwrap();
        // Nothing reaches the followers from here on: an offset now needs no count.
        sim.down(&followers[0]);
        sim.down(&followers[1]);
        assert!(log
            .submit_open(&counted, b"new".to_vec(), tier)
            .await
            .is_ok());

        log.let_go(&short).await.unwrap();
        log.close();
        let refused = log.submit_open(&short, b"new".to_vec(), tier).await;
        assert!(matches!(refused, Err(super::Refused::Closed(_))));
    }

    /// A count frees the key only when it reached the mark: a later removal can have
    /// left a higher one while the count was under way.
    #[tokio::test]
    async fn a_count_below_the_mark_does_not_free_the_key() {
        let (log, sim, followers) = group(1);
        let key = "q/x".to_string();
        for _ in 0..3 {
            log.append(&key, b"old".to_vec()).await.unwrap();
        }
        sim.down(&followers[0]);
        sim.down(&followers[1]);
        log.let_go(&key).await.unwrap();
        let tier = mqtt_storage::repl::DurabilityTier::Quorum;
        log.start_counted(&key, 2).await;
        let refused = log.submit_open(&key, b"new".to_vec(), tier).await;
        assert!(matches!(refused, Err(super::Refused::StartNotCounted(_))));
        log.start_counted(&key, 3).await;
        assert!(log.submit_open(&key, b"new".to_vec(), tier).await.is_ok());
    }

    /// A key that starts above a floor has its removal's mark counted with the floor:
    /// the truncation the floor is put with reaches the mark.
    #[tokio::test]
    async fn starting_above_a_floor_counts_a_removals_mark_with_it() {
        let (log, sim, followers) = group(1);
        let key = "r/x".to_string();
        for _ in 0..3 {
            log.append(&key, b"old".to_vec()).await.unwrap();
        }
        sim.down(&followers[0]);
        sim.down(&followers[1]);
        log.let_go(&key).await.unwrap();
        sim.up(&followers[0]);
        sim.up(&followers[1]);
        log.start_above(&key, 0).await.unwrap();
        let tier = mqtt_storage::repl::DurabilityTier::Quorum;
        let pending = log.submit_open(&key, b"new".to_vec(), tier).await;
        let pending = pending.expect("the floor's count was the mark's");
        assert_eq!(pending.await.unwrap(), 4);
        assert_eq!(sim.read(&followers[1], &key).watermark, 3);
    }

    /// A key that never reached an offset has nothing to keep a mark at. It is removed
    /// as before, from the followers too: one of them can hold what this log never
    /// read.
    #[tokio::test]
    async fn a_key_that_never_reached_an_offset_is_removed_as_before() {
        let (log, sim, followers) = group(1);
        let key = "q/x".to_string();
        let stray = ReplOp::Append {
            key: key.clone(),
            offset: 5,
            seq: 1,
            record: b"stray".to_vec(),
        };
        assert!(sim.plant(&followers[0], 1, &stray));
        log.let_go(&key).await.unwrap();
        assert_eq!(sim.entries(&followers[0], &key), Vec::<u64>::new());
        assert_eq!(log.append(&key, b"new".to_vec()).await.unwrap(), 1);
    }

    /// A mark that no write quorum took is on this node's copy alone, and it is not
    /// above what was committed, an attempt that failed above it or not. The next
    /// holder numbers on from what it reads, and a mark above that would hide what it
    /// then acknowledges.
    #[tokio::test]
    async fn a_removals_mark_is_never_above_what_was_committed() {
        let copy = Arc::new(std::sync::Mutex::new(ReplicaState::new()));
        let (b, set) = (n("b"), vec![n("a"), n("b"), n("c")]);
        let lease = OwnershipLease {
            holder: n("a"),
            epoch: 1,
        };
        let sim = SimCluster::new(&[n("b"), n("c")]);
        let log = ClusterLog::new(n("a"), lease, &set, sim.clone()).with_local_store(copy.clone());
        let key = "q/x".to_string();
        for _ in 0..2 {
            log.append(&key, b"old".to_vec()).await.unwrap();
        }
        sim.down(&b);
        sim.down(&n("c"));
        // An attempt that fails: on this node's copy, and nowhere else.
        assert!(log.append(&key, b"lost".to_vec()).await.is_err());
        assert_eq!(copy.lock().unwrap().entries(&key).len(), 3);
        log.let_go(&key).await.unwrap();
        assert_eq!(copy.lock().unwrap().watermark(&key), 2);

        sim.up(&b);
        assert_eq!(log.append(&key, b"new".to_vec()).await.unwrap(), 3);
        let read = sim.read(&b, &key);
        let held: Vec<_> = (read.entries.iter())
            .map(|e| (e.offset, e.record.clone()))
            .collect();
        assert_eq!((read.watermark, held), (2, vec![(3, b"new".to_vec())]));
    }

    /// Why the mark is not put above the committed top. A holder took a removal's mark
    /// onto its own copy alone and was deposed; the next holder numbered on from what
    /// it read, the two committed records, and acknowledged a third. A merge that
    /// reads the old holder's copy again keeps that record with the mark at the top.
    /// With the mark one higher, at an attempt of the old holder's that failed, the
    /// merge drops it.
    #[test]
    fn a_mark_above_the_committed_top_would_hide_what_the_next_holder_acknowledged() {
        let key = "q/x".to_string();
        let read_of = |epoch: Epoch, records: [&str; 3], mark: Offset| {
            let mut copy = ReplicaState::new();
            for (offset, record) in (1..).zip(records) {
                let op = ReplOp::Append {
                    key: key.clone(),
                    offset,
                    seq: offset,
                    record: record.as_bytes().to_vec(),
                };
                assert!(copy.apply(epoch, &op));
            }
            let mark = ReplOp::Truncate {
                key: key.clone(),
                up_to: mark,
            };
            assert!(copy.apply(epoch, &mark));
            ReplicaRead {
                watermark: copy.watermark(&key),
                complete: copy.complete(&key),
                entries: copy.epoch_entries(&key),
            }
        };
        let merged = |old_holders_mark: Offset| -> Vec<(Offset, Vec<u8>)> {
            let old = read_of(1, ["a", "b", "an attempt that failed"], old_holders_mark);
            let next = read_of(2, ["a", "b", "acknowledged"], 0);
            let merged = super::merge_replica_logs_tagged(&[old, next]);
            merged.into_iter().map(|e| (e.offset, e.record)).collect()
        };
        assert_eq!(merged(2), [(3, b"acknowledged".to_vec())]);
        assert!(merged(3).is_empty(), "the mark the removal must not leave");
    }

    /// A transport whose followers store what they are sent while their answers are
    /// lost, and miss removals, for as long as `lossy` says.
    #[derive(Clone)]
    struct Lossy {
        to: Arc<SimCluster>,
        lossy: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait]
    impl ReplicaTransport for Lossy {
        async fn deliver(&self, replica: &NodeId, epoch: Epoch, op: &ReplOp) -> bool {
            let lossy = self.lossy.load(std::sync::atomic::Ordering::SeqCst);
            if lossy && matches!(op, ReplOp::Remove { .. }) {
                return false;
            }
            self.to.deliver(replica, epoch, op).await && !lossy
        }
    }

    /// A key that is removed and begun again is numbered above the attempts of the
    /// life that ended, where one of them was not committed. Two attempts failed
    /// here, the second stored on the followers with its answer lost, and the
    /// removal missed them. Begun at attempt 1 again, the next life's first record
    /// carried a lower tag than what the followers held: they answered that they had
    /// it and stored nothing, and the record was acknowledged on this node alone.
    #[tokio::test]
    async fn the_next_life_of_a_removed_key_is_numbered_above_its_old_attempts() {
        use std::sync::atomic::Ordering::SeqCst;
        let (b, set) = (n("b"), vec![n("a"), n("b"), n("c")]);
        let sim = SimCluster::new(&[n("b"), n("c")]);
        let lossy = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let transport = Lossy {
            to: sim.clone(),
            lossy: lossy.clone(),
        };
        let lease = OwnershipLease {
            holder: n("a"),
            epoch: 1,
        };
        let log = ClusterLog::new(n("a"), lease, &set, transport);
        let key = "q/x".to_string();
        for attempt in [b"first".to_vec(), b"second".to_vec()] {
            assert!(log.append(&key, attempt).await.is_err());
        }
        let held = || {
            let read = sim.read(&b, &key);
            let held = read.entries.into_iter();
            held.map(|e| (e.offset, e.record)).collect::<Vec<_>>()
        };
        assert_eq!(held(), [(1, b"second".to_vec())], "the attempt it kept");
        log.remove(&key).await.unwrap();
        assert_eq!(held().len(), 1, "it missed the removal");

        lossy.store(false, SeqCst);
        assert_eq!(log.append(&key, b"next".to_vec()).await.unwrap(), 1);
        assert_eq!(held(), [(1, b"next".to_vec())], "acknowledged, not stored");
    }

    /// A key whose every attempt was committed is numbered from 1 again after its
    /// removal, and a key's first write is numbered 1 whatever the log's other keys
    /// have reached: as in every release before. A holder that restarts at its epoch
    /// numbers from 1 too, so these are the tags a copy that missed a removal can be
    /// outdone at; a count that only ever rose would leave such a copy above every
    /// record of the key's next life.
    #[tokio::test]
    async fn a_key_whose_every_attempt_was_committed_is_numbered_from_1_again() {
        let (log, sim, followers) = group(1);
        let (key, busy) = ("q/x".to_string(), "q/busy".to_string());
        let first_tag = |key: &String| {
            let read = sim.read(&followers[0], key);
            read.entries.first().map(|e| (e.offset, e.seq))
        };
        for _ in 0..9 {
            log.append(&busy, b"b".to_vec()).await.unwrap();
        }
        for _ in 0..3 {
            log.append(&key, b"old".to_vec()).await.unwrap();
        }
        assert_eq!(
            first_tag(&key),
            Some((1, 1)),
            "whatever another key reached"
        );
        log.remove(&key).await.unwrap();
        log.append(&key, b"new".to_vec()).await.unwrap();
        assert_eq!(first_tag(&key), Some((1, 1)), "from 1 again");
    }

    /// A key that once had a failed attempt keeps its count of attempts through every
    /// later removal, also one of a life in which every attempt was committed: that
    /// life's records carry tags above their offsets on every copy, and a count
    /// begun again would number the next life below them.
    #[tokio::test]
    async fn a_count_that_ran_ahead_once_is_kept_through_every_later_removal() {
        let (log, sim, followers) = group(1);
        let key = "q/x".to_string();
        let first_tag = || {
            let read = sim.read(&followers[0], &key);
            read.entries.first().map(|e| (e.offset, e.seq))
        };
        sim.down(&followers[0]);
        sim.down(&followers[1]);
        assert!(log.append(&key, b"lost".to_vec()).await.is_err());
        sim.up(&followers[0]);
        sim.up(&followers[1]);
        log.remove(&key).await.unwrap();
        // A life in which every attempt is committed, numbered on from the first.
        log.append(&key, b"second".to_vec()).await.unwrap();
        assert_eq!(first_tag(), Some((1, 2)));
        log.remove(&key).await.unwrap();
        log.append(&key, b"third".to_vec()).await.unwrap();
        assert_eq!(first_tag(), Some((1, 3)), "the count was begun again");
    }

    /// On a log that numbers above a base, which is every log that replaced another,
    /// a key's first record carries the base plus one. Its count has not run ahead by
    /// that, and goes with the key as on any log: the next life is numbered from the
    /// base again.
    #[tokio::test]
    async fn a_key_on_a_log_with_a_base_is_numbered_from_the_base_again() {
        let followers = vec![n("b"), n("c")];
        let set = vec![n("a"), n("b"), n("c")];
        let sim = SimCluster::new(&followers);
        let lease = OwnershipLease {
            holder: n("a"),
            epoch: 1,
        };
        let log = ClusterLog::new(n("a"), lease, &set, sim.clone()).with_seq_base(100);
        let key = "q/x".to_string();
        let first_tag = || {
            let read = sim.read(&followers[0], &key);
            read.entries.first().map(|e| (e.offset, e.seq))
        };
        for _ in 0..3 {
            log.append(&key, b"old".to_vec()).await.unwrap();
        }
        assert_eq!(first_tag(), Some((1, 101)));
        log.remove(&key).await.unwrap();
        log.append(&key, b"new".to_vec()).await.unwrap();
        assert_eq!(first_tag(), Some((1, 101)), "not from the base again");

        // A count that ran ahead on such a log is kept all the same: one attempt
        // fails, the key is removed, lives a life in which every attempt commits, and
        // is removed again. The base taken off, its count is still ahead.
        let key = "q/y".to_string();
        let first_tag = || {
            let read = sim.read(&followers[0], &key);
            read.entries.first().map(|e| (e.offset, e.seq))
        };
        sim.down(&followers[0]);
        sim.down(&followers[1]);
        assert!(log.append(&key, b"lost".to_vec()).await.is_err());
        sim.up(&followers[0]);
        sim.up(&followers[1]);
        log.remove(&key).await.unwrap();
        log.append(&key, b"second".to_vec()).await.unwrap();
        assert_eq!(first_tag(), Some((1, 102)));
        log.remove(&key).await.unwrap();
        log.append(&key, b"third".to_vec()).await.unwrap();
        assert_eq!(first_tag(), Some((1, 103)), "the count was begun again");
    }

    /// An append under way at a removal is an attempt beyond what was committed: the
    /// count is kept, and the key's next record is numbered above it. At an equal
    /// tag the old attempt, coming late to a follower, would take the place of the
    /// record that was acknowledged there.
    #[tokio::test]
    async fn the_next_record_is_numbered_above_an_append_that_was_under_way_at_the_removal() {
        let (a, b) = (n("a"), n("b"));
        let sim = SimCluster::new(&[n("b"), n("c")]);
        let (open, opened) = tokio::sync::watch::channel(false);
        let waiting = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let transport = HeldAt {
            to: sim.clone(),
            offset: 1,
            open: opened,
            waiting: waiting.clone(),
        };
        let lease = OwnershipLease {
            holder: a.clone(),
            epoch: 1,
        };
        let set = vec![a.clone(), n("b"), n("c")];
        let log = Arc::new(ClusterLog::new(a, lease, &set, transport));
        let key = "q/x".to_string();
        let append = |record: &'static [u8]| {
            let (log, key) = (log.clone(), key.clone());
            tokio::spawn(async move { log.append(&key, record.to_vec()).await })
        };
        let old = append(b"old");
        held_back(&waiting, 2).await;
        log.remove(&key).await.unwrap();
        let new = append(b"new");
        held_back(&waiting, 4).await;
        open.send(true).unwrap();
        assert!(old.await.unwrap().is_err());
        assert_eq!(new.await.unwrap().unwrap(), 1);
        // Whichever of the two reached the follower first.
        let read = sim.read(&b, &key);
        let held: Vec<_> = (read.entries.iter())
            .map(|e| (e.offset, e.seq, e.record.clone()))
            .collect();
        assert_eq!(held, [(1, 2, b"new".to_vec())], "offset, attempt, record");
    }

    /// A key this log has let go keeps a mark at every later removal on the log, the
    /// plain one too: a truncation up to the first mark can still be on its way to a
    /// follower, and a key begun again at 1 would lie below it there. A key the log
    /// never let go is removed as before.
    #[tokio::test]
    async fn a_key_let_go_once_keeps_a_mark_at_every_later_removal_on_the_log() {
        let (log, sim, followers) = group(1);
        let (key, other) = ("q/x".to_string(), "q/y".to_string());
        for _ in 0..3 {
            log.append(&key, b"first".to_vec()).await.unwrap();
            log.append(&other, b"first".to_vec()).await.unwrap();
        }
        log.let_go(&key).await.unwrap();
        assert_eq!(log.append(&key, b"second".to_vec()).await.unwrap(), 4);
        log.remove(&key).await.unwrap();
        assert_eq!(sim.read(&followers[0], &key).watermark, 4);
        assert_eq!(log.append(&key, b"third".to_vec()).await.unwrap(), 5);

        log.remove(&other).await.unwrap();
        assert_eq!(sim.read(&followers[0], &other).watermark, 0);
        assert_eq!(log.append(&other, b"second".to_vec()).await.unwrap(), 1);
    }

    /// A transport that refuses the first delivery to `refuser`, without passing it on,
    /// and makes every other: a copy that takes no write now and does a moment later.
    #[derive(Clone)]
    struct RefusesFirst {
        to: Arc<SimCluster>,
        refuser: NodeId,
        refused: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait]
    impl ReplicaTransport for RefusesFirst {
        async fn deliver(&self, replica: &NodeId, epoch: Epoch, op: &ReplOp) -> bool {
            use std::sync::atomic::Ordering::SeqCst;
            if *replica == self.refuser && !self.refused.swap(true, SeqCst) {
                return false;
            }
            self.to.deliver(replica, epoch, op).await
        }
    }

    /// A follower that does not take the top entry of a re-commit is sent nothing below
    /// it. A store whose barrier lifts (ADR 0094 D5) refuses and then takes: sent the
    /// whole burst, it kept the top at its old tag and took the entries below at the
    /// new ones, which is the copy a later merge cuts acknowledged entries from.
    #[tokio::test]
    async fn a_follower_that_refuses_the_top_of_a_recommit_is_sent_nothing_below_it() {
        let (a, b, c) = (n("a"), n("b"), n("c"));
        let set = vec![a.clone(), b.clone(), c.clone()];
        let sim = SimCluster::new(&[b.clone(), c.clone()]);
        let local = Arc::new(Mutex::new(ReplicaState::new()));
        let key = "q/x".to_string();
        for (offset, record) in [(1, b"one".as_slice()), (2, b"two"), (3, b"three")] {
            let op = ReplOp::Append {
                key: key.clone(),
                offset,
                seq: offset,
                record: record.to_vec(),
            };
            assert!(local.lock().unwrap().apply(1, &op));
            assert!(sim.plant(&b, 1, &op) && sim.plant(&c, 1, &op));
        }
        let recovered = super::merge_replica_logs_tagged(&[sim.read(&b, &key), sim.read(&c, &key)]);
        let transport = RefusesFirst {
            to: sim.clone(),
            refuser: c.clone(),
            refused: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let lease = OwnershipLease {
            holder: a.clone(),
            epoch: 2,
        };
        let log = ClusterLog::new(a, lease, &set, transport)
            .with_local_store(local)
            .with_top_alone(true);
        // The owner's copy and one follower make the quorum.
        log.recommit_tagged(&key, &recovered).await.unwrap();

        let tags = |node: &NodeId| -> Vec<(Epoch, u64)> {
            let read = sim.read(node, &key);
            read.entries.iter().map(|e| (e.epoch, e.seq)).collect()
        };
        assert_eq!(tags(&b), [(2, 1), (2, 2), (2, 3)]);
        assert_eq!(
            tags(&c),
            [(1, 1), (1, 2), (1, 3)],
            "new tags went in below the top it kept"
        );
    }

    /// A transport that makes `left` deliveries and then none: every later one hangs,
    /// as the deliveries of an owner that has died do for those who wait for them.
    #[derive(Clone)]
    struct StopsAfter {
        to: Arc<SimCluster>,
        left: Arc<std::sync::atomic::AtomicUsize>,
        stopped: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl ReplicaTransport for StopsAfter {
        async fn deliver(&self, replica: &NodeId, epoch: Epoch, op: &ReplOp) -> bool {
            use std::sync::atomic::Ordering::SeqCst;
            let made = self.left.fetch_update(SeqCst, SeqCst, |n| n.checked_sub(1));
            if made.is_ok() {
                return self.to.deliver(replica, epoch, op).await;
            }
            self.stopped.notify_one();
            std::future::pending().await
        }
    }

    /// The same when the owner dies in its fan-out. Its own copy has every entry at the
    /// new epoch, one follower has them all and the other the two at the top. Whatever a
    /// follower was sent before the owner died is the top of its copy.
    #[tokio::test]
    async fn a_takeover_that_stops_in_its_fan_out_costs_nothing_acknowledged() {
        let (a, b, c) = (n("a"), n("b"), n("c"));
        let set = vec![a.clone(), b.clone(), c.clone()];
        let sim = SimCluster::new(&[b.clone(), c.clone()]);
        let local = Arc::new(Mutex::new(ReplicaState::new()));
        let key = "q/x".to_string();
        for (offset, record) in [(1, b"one".as_slice()), (2, b"two"), (3, b"three")] {
            let op = ReplOp::Append {
                key: key.clone(),
                offset,
                seq: offset,
                record: record.to_vec(),
            };
            assert!(local.lock().unwrap().apply(1, &op));
            assert!(sim.plant(&b, 1, &op) && sim.plant(&c, 1, &op));
        }
        let recovered = super::merge_replica_logs_tagged(&[sim.read(&b, &key), sim.read(&c, &key)]);
        let untouched = ReplicaRead {
            watermark: 0,
            complete: true,
            entries: recovered.clone(),
        };

        // All three to the first follower, and the two at the top to the second.
        let transport = StopsAfter {
            to: sim.clone(),
            left: Arc::new(std::sync::atomic::AtomicUsize::new(5)),
            stopped: Arc::new(tokio::sync::Notify::new()),
        };
        let stopped = transport.stopped.clone();
        let lease = OwnershipLease {
            holder: a.clone(),
            epoch: 2,
        };
        let log = ClusterLog::new(a, lease, &set, transport).with_local_store(local);
        let takeover = {
            let key = key.clone();
            tokio::spawn(async move { log.recommit_tagged(&key, &recovered).await })
        };
        stopped.notified().await;
        takeover.abort();

        let tags = |node: &NodeId| -> Vec<(Epoch, u64)> {
            let read = sim.read(node, &key);
            read.entries.iter().map(|e| (e.epoch, e.seq)).collect()
        };
        assert_eq!(tags(&b), [(2, 1), (2, 2), (2, 3)], "what the owner left");
        assert_eq!(tags(&c), [(1, 1), (2, 2), (2, 3)], "what the owner left");
        // The next owner reads the second follower and a copy the owner never reached.
        let merged = merge_replica_logs(&[sim.read(&c, &key), untouched]);
        let records: Vec<_> = merged.iter().map(|e| e.record.as_slice()).collect();
        assert_eq!(records, [b"one".as_slice(), b"two", b"three"]);
    }

    /// A takeover that dies half way costs nothing that was acknowledged. It re-tags a
    /// key's entries at its own epoch, on its own copy first, from the top down. It used
    /// to go from the lowest offset up: an owner that died after one or two of three left
    /// a copy with new tags below old ones, the next merge read the old ones as a stale
    /// tail, and two acknowledged entries, or one, were gone.
    #[tokio::test]
    async fn a_takeover_that_stops_half_way_costs_nothing_acknowledged() {
        for writes in [1, 2] {
            let (a, b, c) = (n("a"), n("b"), n("c"));
            let set = vec![a.clone(), b.clone(), c.clone()];
            let sim = SimCluster::new(&[b.clone(), c.clone()]);
            let local = Arc::new(Mutex::new(ReplicaState::new()));
            let key = "q/x".to_string();
            // Three entries, acknowledged at epoch 1, on every copy.
            for (offset, record) in [(1, b"one".as_slice()), (2, b"two"), (3, b"three")] {
                let op = ReplOp::Append {
                    key: key.clone(),
                    offset,
                    seq: offset,
                    record: record.to_vec(),
                };
                assert!(local.lock().unwrap().apply(1, &op));
                assert!(sim.plant(&b, 1, &op) && sim.plant(&c, 1, &op));
            }
            let copies = |local: &Arc<Mutex<ReplicaState>>| {
                let own = {
                    let r = local.lock().unwrap();
                    ReplicaRead {
                        watermark: r.watermark(&key),
                        complete: r.complete(&key),
                        entries: r.epoch_entries(&key),
                    }
                };
                [own, sim.read(&b, &key), sim.read(&c, &key)]
            };

            // The new owner's writer makes `writes` of its own writes and then stops,
            // as a node that dies does.
            let (writer, mut ops) = tokio::sync::mpsc::unbounded_channel::<super::DurableWrite>();
            let (stopped, at_the_stop) = tokio::sync::oneshot::channel();
            let store = local.clone();
            tokio::spawn(async move {
                let mut never_made = Vec::new();
                let mut stopped = Some(stopped);
                let mut made = 0;
                while let Some((epoch, op, reply)) = ops.recv().await {
                    if made < writes {
                        made += 1;
                        let stored = store.lock().unwrap().apply(epoch, &op);
                        reply.send(stored);
                    } else {
                        never_made.push(reply);
                        if let Some(stopped) = stopped.take() {
                            let _ = stopped.send(());
                        }
                    }
                }
            });
            let lease = OwnershipLease {
                holder: a.clone(),
                epoch: 2,
            };
            let log = ClusterLog::new(a, lease, &set, sim.clone())
                .with_local_store(local.clone())
                .with_owner_writer(writer);
            let recovered = super::merge_replica_logs_tagged(&copies(&local));
            let takeover = {
                let key = key.clone();
                tokio::spawn(async move { log.recommit_tagged(&key, &recovered).await })
            };
            at_the_stop.await.unwrap();
            takeover.abort();

            // The next owner reads every copy.
            let merged = merge_replica_logs(&copies(&local));
            let records: Vec<_> = merged.iter().map(|e| e.record.as_slice()).collect();
            assert_eq!(
                records,
                [b"one".as_slice(), b"two", b"three"],
                "after {writes} of the dead owner's writes"
            );
        }
    }

    /// The replica-side stale-attempt guard (ADR 0042 T7): a late duplicate of a
    /// superseded attempt — same offset, lower `(epoch, seq)` — is discharged
    /// idempotently: accepted, but the newer version stands, across a reopen too.
    #[test]
    fn a_replica_keeps_the_newer_version_of_an_offset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("replica.redb");
        let ap = |seq, rec: &[u8]| ReplOp::Append {
            key: "q/c".to_string(),
            offset: 1,
            seq,
            record: rec.to_vec(),
        };
        {
            let mut r = ReplicaState::open(&path).unwrap();
            assert!(
                r.apply(2, &ap(4, b"acked-reuse")),
                "the current attempt lands"
            );
            assert!(
                r.apply(2, &ap(3, b"late-duplicate")),
                "a stale attempt is accepted (idempotent discharge)..."
            );
            assert_eq!(
                &r.entries("q/c")[0].record,
                b"acked-reuse",
                "...but never overwrites the newer version"
            );
        }
        // The guard held on disk too: the reopened replica serves the newer bytes.
        let r = ReplicaState::open(&path).unwrap();
        assert_eq!(&r.entries("q/c")[0].record, b"acked-reuse");
        assert_eq!(r.epoch_entries("q/c")[0].seq, 4);
    }

    /// ADR 0018 phase 3b: a stale replica that missed a truncation must not resurrect
    /// the already-acked prefix. The recovery merge drops every entry at or below the
    /// highest truncation low-water seen across the quorum.
    #[test]
    fn merge_does_not_resurrect_a_stale_replicas_truncated_prefix() {
        // A live replica truncated up to 5 (watermark 5) holding [6,7]; a stale replica
        // (down through the truncation, watermark 0) still holds [1..7].
        let live = ReplicaRead {
            watermark: 5,
            complete: true,
            entries: vec![entry(6, b"f"), entry(7, b"g")],
        };
        let stale = ReplicaRead {
            watermark: 0,
            complete: true,
            entries: vec![
                entry(1, b"a"),
                entry(2, b"b"),
                entry(3, b"c"),
                entry(4, b"d"),
                entry(5, b"e"),
                entry(6, b"f"),
                entry(7, b"g"),
            ],
        };
        // Whatever order the quorum read returns them, the acked prefix [1..5] is gone.
        let merged = merge_replica_logs(&[stale.clone(), live.clone()]);
        assert_eq!(
            offsets(&merged),
            vec![6, 7],
            "the truncated prefix must not be resurrected"
        );
        assert_eq!(offsets(&merge_replica_logs(&[live, stale])), vec![6, 7]);
    }

    /// A recovered `ClusterLog` serves its seeded committed entries and continues
    /// appending after the recovered watermark — the takeover rebuild (workstream F).
    #[tokio::test]
    async fn recovered_log_serves_seeded_entries_and_continues() {
        let local = n("a");
        let set = vec![n("a")]; // 1-node group, quorum 1
        let sim = SimCluster::new(&[]);
        let lease = OwnershipLease {
            holder: local.clone(),
            epoch: 5,
        };
        let mut logs = BTreeMap::new();
        let le = |offset, rec: &[u8]| LogEntry {
            offset,
            record: rec.to_vec(),
        };
        logs.insert("q/c".to_string(), vec![le(1, b"m1"), le(2, b"m2")]);
        let log = ClusterLog::recovered(local, lease, &set, sim, logs);

        let k = "q/c".to_string();
        // The recovered entries replay.
        let got = log.read(&k, 0, 100).await.unwrap();
        assert_eq!(got.iter().map(|e| e.offset).collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(&got[1].record, b"m2");
        // Appends continue after the recovered watermark, committing locally.
        assert_eq!(log.append(&k, b"m3".to_vec()).await.unwrap(), 3);
        assert_eq!(log.read(&k, 0, 100).await.unwrap().len(), 3);
    }

    /// ADR 0018 phase 5: a durable session's log survives a **full-cluster restart**.
    /// Committed entries replicated to a quorum of *persistent* replicas are recovered
    /// from disk after every node restarts, and a new owner serves them. (Restart
    /// durability needs R≥2 — a 1-node group keeps committed data in the leader's
    /// in-memory log until a follower has it; this is exactly why followers persist.)
    #[tokio::test]
    async fn a_durable_session_log_survives_a_full_restart_via_persisted_replicas() {
        let tmp = tempfile::tempdir().unwrap();
        let (pb, pc) = (tmp.path().join("b.redb"), tmp.path().join("c.redb"));
        let k = "q/client".to_string();
        let ap = |offset, rec: &[u8]| ReplOp::Append {
            key: k.clone(),
            offset,
            seq: offset,
            record: rec.to_vec(),
        };

        // Everything acknowledged goes in the ledger; the recovery is verified
        // against it below (ADR 0042 T1: acked durability, no resurrection).
        let mut ledger = crate::invariants::AckLedger::new();

        // The owner replicated two committed entries (epoch 7) to a quorum of persistent
        // followers; their on-disk replica copies fsync'd before the ack.
        {
            let mut b = ReplicaState::open(&pb).unwrap();
            let mut c = ReplicaState::open(&pc).unwrap();
            for (off, rec) in [(1u64, b"m1".as_slice()), (2, b"m2")] {
                assert!(b.apply(7, &ap(off, rec)));
                assert!(c.apply(7, &ap(off, rec)));
                ledger.ack_append(&k, off, rec);
            }
            // drop → close the databases (every node is now "down")
        }

        // --- full-cluster restart: reopen the persisted replicas from disk ---
        let b = ReplicaState::open(&pb).unwrap();
        let c = ReplicaState::open(&pc).unwrap();

        // A surviving node takes over and recovers the group from a quorum of the
        // reopened replicas...
        let recovered = merge_replica_logs(&[
            ReplicaRead {
                watermark: b.watermark(&k),
                complete: b.complete(&k),
                entries: b.epoch_entries(&k),
            },
            ReplicaRead {
                watermark: c.watermark(&k),
                complete: c.complete(&k),
                entries: c.epoch_entries(&k),
            },
        ]);
        assert_eq!(
            recovered.iter().map(|e| e.offset).collect::<Vec<_>>(),
            vec![1, 2],
            "the committed log is recovered from the persisted replicas"
        );
        crate::invariants::assert_holds(&ledger.verify_recovered(&k, &recovered));

        // ...and serves it through a recovered ClusterLog, continuing to append.
        let owner = n("d");
        let set = vec![n("d"), n("b"), n("c")];
        let lease = OwnershipLease {
            holder: owner.clone(),
            epoch: 8, // a fresh epoch fences the old owner
        };
        let mut logs = BTreeMap::new();
        logs.insert(k.clone(), recovered);
        let log =
            ClusterLog::recovered(owner, lease, &set, SimCluster::new(&[n("b"), n("c")]), logs);
        let served = log.read(&k, 0, 100).await.unwrap();
        assert_eq!(
            served.iter().map(|e| e.offset).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(&served[1].record, b"m2");
        crate::invariants::assert_holds(&ledger.verify_recovered(&k, &served));
    }

    // --- ADR 0075: pipelined appends -------------------------------------

    use mqtt_storage::repl::{DurabilityTier, ReplError};
    use mqtt_storage::Offset;

    /// A follower transport whose per-offset verdicts are released by the test:
    /// a delivery parks until `release(offset, ok)` decides it. Both followers
    /// behave identically, so releasing an offset `true` grants the one
    /// follower ack a quorum-2 append needs beyond the (storeless) local ack.
    #[derive(Clone)]
    struct GatedFollowers {
        inner: Arc<GatedInner>,
    }
    struct GatedInner {
        decisions: std::sync::Mutex<BTreeMap<Offset, bool>>,
        notify: tokio::sync::Notify,
    }
    impl GatedFollowers {
        fn new() -> Self {
            Self {
                inner: Arc::new(GatedInner {
                    decisions: std::sync::Mutex::new(BTreeMap::new()),
                    notify: tokio::sync::Notify::new(),
                }),
            }
        }
        fn release(&self, offset: Offset, ok: bool) {
            self.inner.decisions.lock().unwrap().insert(offset, ok);
            self.inner.notify.notify_waiters();
        }
    }
    #[async_trait]
    impl ReplicaTransport for GatedFollowers {
        async fn deliver(&self, _replica: &NodeId, _epoch: Epoch, op: &ReplOp) -> bool {
            let ReplOp::Append { offset, .. } = op else {
                return true;
            };
            let offset = *offset;
            loop {
                let notified = self.inner.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if let Some(d) = self.inner.decisions.lock().unwrap().get(&offset) {
                    return *d;
                }
                notified.await;
            }
        }
    }

    fn pipelined_log(transport: GatedFollowers) -> ClusterLog<GatedFollowers> {
        let local = n("a");
        let set = vec![n("a"), n("b"), n("c")]; // R=3, quorum=2
        let lease = OwnershipLease {
            holder: local.clone(),
            epoch: 1,
        };
        ClusterLog::new(local, lease, &set, transport)
    }

    /// Three same-key submits overlap their quorum waits, yet report success in
    /// offset order even when the acks arrive in reverse — a success is only
    /// ever reported at or below the commit watermark (ADR 0075).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pipelined_appends_overlap_and_commit_in_offset_order() {
        let gate = GatedFollowers::new();
        let log = Arc::new(pipelined_log(gate.clone()));
        let k = "x".to_string();
        let done: Arc<std::sync::Mutex<Vec<Offset>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut waits = tokio::task::JoinSet::new();
        for i in 1..=3u8 {
            let pending = log.submit_tiered(&k, vec![i], DurabilityTier::Quorum).await;
            let done = done.clone();
            waits.spawn(async move {
                let off = pending.await.unwrap();
                done.lock().unwrap().push(off);
            });
        }
        // Acks arrive in REVERSE offset order; nothing may complete while
        // offset 1 is still pending.
        gate.release(3, true);
        gate.release(2, true);
        // SETTLE(pipelined-commit-holdback): the wait IS the assertion window for
        // a must-NOT-happen — offsets 2/3 completing while offset 1 is pending.
        // There is no observable to poll (we assert absence); a slower machine
        // only narrows the window, which can only make the check more lenient,
        // never flaky. The positive half (completion order) is asserted after.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(
            done.lock().unwrap().is_empty(),
            "no append may report success while an earlier offset is pending"
        );
        gate.release(1, true);
        while waits.join_next().await.is_some() {}
        // Releasing offset 1 commits 1..=3 in ONE watermark step, so all three
        // pending futures wake together and their tasks push into `done` in
        // whatever order the multi-thread runtime schedules them — CI observed
        // [1, 3, 2]. The ordering property lives in the absence check above (no
        // success below the watermark); here only completeness is asserted.
        let mut completed = done.lock().unwrap().clone();
        completed.sort_unstable();
        assert_eq!(completed, vec![1, 2, 3]);
        let all = log.read(&k, 0, 100).await.unwrap();
        assert_eq!(
            all.iter().map(|e| e.offset).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
    }

    /// A transport that acks at once and counts the deliveries it has seen.
    #[derive(Clone, Default)]
    struct CountingFollowers(Arc<std::sync::atomic::AtomicUsize>);
    #[async_trait]
    impl ReplicaTransport for CountingFollowers {
        async fn deliver(&self, _replica: &NodeId, _epoch: Epoch, _op: &ReplOp) -> bool {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            true
        }
    }

    /// `MQTTD_REPLICATION_OVERLAP`: with overlap on, the follower fan-out is
    /// under way while the owner's own write is still parked in the writer —
    /// and the append still does NOT succeed until that local write answers
    /// (the ack rule is unchanged). With it off, nothing is sent to a follower
    /// before the local write is durable: the serial default.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn overlap_starts_the_fan_out_before_the_local_write_is_durable() {
        for overlap in [true, false] {
            let followers = CountingFollowers::default();
            let (writer, mut parked) =
                tokio::sync::mpsc::unbounded_channel::<super::DurableWrite>();
            let local = n("a");
            let set = vec![n("a"), n("b"), n("c")];
            let lease = OwnershipLease {
                holder: local.clone(),
                epoch: 1,
            };
            let log = ClusterLog::new(local, lease, &set, followers.clone())
                .with_local_store(Arc::new(std::sync::Mutex::new(ReplicaState::new())))
                .with_owner_writer(writer)
                .with_overlap(overlap);
            let k = "x".to_string();
            let pending = log
                .submit_tiered(&k, b"m".to_vec(), DurabilityTier::Quorum)
                .await;
            let append = tokio::spawn(pending);
            // The local write reaches the writer and parks there: the test IS
            // the writer and has not answered.
            let (_, _, reply) = parked.recv().await.expect("the owner's local write");
            if overlap {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
                while followers.0.load(std::sync::atomic::Ordering::SeqCst) < 2 {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "overlap on: the followers were never sent the op while the \
                         local write was pending"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            } else {
                // SETTLE(serial-fan-out): asserting an absence — nothing may reach a
                // follower while the local write is parked. A slower machine only
                // narrows the window, which makes the check more lenient, never flaky.
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                assert_eq!(
                    followers.0.load(std::sync::atomic::Ordering::SeqCst),
                    0,
                    "overlap off: a follower was sent the op before the local write was durable"
                );
            }
            assert!(
                !append.is_finished(),
                "overlap={overlap}: the append succeeded before the owner's own write answered"
            );
            reply.send(true);
            assert_eq!(append.await.unwrap().unwrap(), 1, "overlap={overlap}");
            assert!(followers.0.load(std::sync::atomic::Ordering::SeqCst) >= 1);
        }
    }

    /// A local write that FAILS after an early fan-out ends exactly as it does on
    /// the serial path: the owner's copy is not counted, and the outcome is decided
    /// by the followers alone. With R=3 and both followers accepting, that is still
    /// a majority, so the append succeeds in both modes. Overlap changes when the
    /// followers are asked, never what their answers mean.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_local_failure_after_an_early_fan_out_ends_as_the_serial_path_does() {
        for overlap in [true, false] {
            let followers = CountingFollowers::default();
            let (writer, mut parked) =
                tokio::sync::mpsc::unbounded_channel::<super::DurableWrite>();
            let local = n("a");
            let set = vec![n("a"), n("b"), n("c")];
            let lease = OwnershipLease {
                holder: local.clone(),
                epoch: 1,
            };
            let log = ClusterLog::new(local, lease, &set, followers.clone())
                .with_local_store(Arc::new(std::sync::Mutex::new(ReplicaState::new())))
                .with_owner_writer(writer)
                .with_overlap(overlap);
            let pending = log
                .submit_tiered(&"x".to_string(), b"m".to_vec(), DurabilityTier::Quorum)
                .await;
            let append = tokio::spawn(pending);
            let (_, _, reply) = parked.recv().await.expect("the owner's local write");
            // The owner's own write is NOT durable.
            reply.send(false);
            assert_eq!(
                append.await.unwrap().unwrap(),
                1,
                "overlap={overlap}: two accepting followers are a majority of three"
            );
            assert_eq!(
                followers.0.load(std::sync::atomic::Ordering::SeqCst),
                2,
                "overlap={overlap}: both followers were asked"
            );
        }
    }

    // --- ADR 0094 D2: the holder's own copy in every counted write ----------

    type CountedLog = Arc<ClusterLog<CountingFollowers>>;
    type Parked = tokio::sync::mpsc::UnboundedReceiver<super::DurableWrite>;

    /// A log of `a` over [a, b, c] at epoch 1. Its own writes go to a writer the test
    /// answers; its followers take everything and count what they are sent.
    fn log_with_a_parked_writer(holder_copy: bool) -> (CountedLog, CountingFollowers, Parked) {
        let followers = CountingFollowers::default();
        let (writer, parked) = tokio::sync::mpsc::unbounded_channel::<super::DurableWrite>();
        let set = vec![n("a"), n("b"), n("c")];
        let lease = OwnershipLease {
            holder: n("a"),
            epoch: 1,
        };
        let log = ClusterLog::new(n("a"), lease, &set, followers.clone())
            .with_local_store(Arc::new(std::sync::Mutex::new(ReplicaState::new())))
            .with_owner_writer(writer)
            .with_overlap(false)
            .with_holder_copy(holder_copy);
        (Arc::new(log), followers, parked)
    }

    /// Run `write` while the test, as the node's writer, answers the log's own writes
    /// with `answers`, in turn.
    async fn answering<F: std::future::Future>(
        parked: &mut Parked,
        answers: &[bool],
        write: F,
    ) -> F::Output {
        tokio::pin!(write);
        let mut answers = answers.iter();
        loop {
            tokio::select! {
                done = &mut write => return done,
                Some((_, _, reply)) = parked.recv() => {
                    reply.send(*answers.next().expect("an own write the test did not script"));
                }
            }
        }
    }

    /// One counted write: its name, what the own copy answers to the writes it makes,
    /// how many of those come before the one under test, and the write itself, which
    /// says whether it was counted.
    type CountedWrite = (
        &'static str,
        &'static [bool],
        usize,
        fn(CountedLog) -> futures_util::future::BoxFuture<'static, bool>,
    );

    fn two_entries() -> Vec<super::EpochEntry> {
        let entry = |offset| super::EpochEntry {
            epoch: 0,
            seq: 0,
            offset,
            record: vec![1],
        };
        vec![entry(1), entry(2)]
    }

    fn key_x() -> String {
        "x".to_string()
    }

    /// Append one record to the key "x" at `tier`.
    async fn append_x(log: &CountedLog, tier: DurabilityTier) -> Result<Offset, ReplError> {
        let key = key_x();
        log.submit_tiered(&key, b"m".to_vec(), tier).await.await
    }

    /// Every write the log counts, each with an own copy that refuses it.
    fn counted_writes() -> [CountedWrite; 7] {
        use futures_util::FutureExt;
        [
            ("an append", &[false], 0, |log| {
                async move { append_x(&log, DurabilityTier::Quorum).await.is_ok() }.boxed()
            }),
            ("a Local-tier append", &[false], 0, |log| {
                async move { append_x(&log, DurabilityTier::Local).await.is_ok() }.boxed()
            }),
            ("the fence of an empty re-commit", &[false], 0, |log| {
                async move { log.recommit_tagged(&key_x(), &[]).await.is_ok() }.boxed()
            }),
            // The top entry is taken and the one below it refused.
            ("a re-commit", &[true, false], 0, |log| {
                async move { log.recommit_tagged(&key_x(), &two_entries()).await.is_ok() }.boxed()
            }),
            ("a truncation mark", &[false], 0, |log| {
                async move { log.commit_floor(&key_x(), 5).await.is_ok() }.boxed()
            }),
            ("a key's start above a floor", &[false], 0, |log| {
                async move { log.start_above(&key_x(), 5).await.is_ok() }.boxed()
            }),
            // One append first, which the own copy takes: there is something to let go.
            ("a durable truncation", &[true, false], 1, |log| {
                async move {
                    assert_eq!(append_x(&log, DurabilityTier::Quorum).await.unwrap(), 1);
                    log.truncate_durable(&key_x(), 1).await.is_ok()
                }
                .boxed()
            }),
        ]
    }

    /// In a log that puts the holder's copy first, a write that copy does not take is
    /// not counted, whatever the followers would have said, and no follower is sent it.
    /// That goes for every write the log counts. Without the rule each of them is
    /// counted by the two followers, as it always was.
    #[tokio::test]
    async fn a_write_the_holders_copy_did_not_take_is_not_counted_and_goes_to_nobody() {
        for (name, answers, before, write) in counted_writes() {
            for holder_copy in [true, false] {
                let (log, followers, mut parked) = log_with_a_parked_writer(holder_copy);
                let sent = || followers.0.load(std::sync::atomic::Ordering::SeqCst);
                let counted = answering(&mut parked, answers, write(log)).await;
                // What the followers were sent before the write under test: each of
                // those went to both.
                let after = sent() - 2 * before;
                if holder_copy {
                    assert!(!counted, "{name}: counted without the holder's copy");
                    assert_eq!(after, 0, "{name}: a follower was sent it");
                } else {
                    assert!(counted, "{name}: two followers of three are a quorum");
                    assert!(after >= 2, "{name}: the followers were not sent it");
                }
            }
        }
    }

    /// The same writes with an own copy that takes them: counted with the rule as
    /// without it, and sent to the followers. And the followers are sent nothing
    /// before the own copy has answered.
    #[tokio::test]
    async fn a_write_the_holders_copy_took_is_counted_as_before() {
        for (name, answers, _, write) in counted_writes() {
            for holder_copy in [true, false] {
                let (log, followers, mut parked) = log_with_a_parked_writer(holder_copy);
                let all = vec![true; answers.len()];
                assert!(
                    answering(&mut parked, &all, write(log)).await,
                    "{name}, holder's copy first {holder_copy}"
                );
                // A `Local` append sends to its followers from a task of its own.
                for _ in 0..100 {
                    tokio::task::yield_now().await;
                }
                let sent = followers.0.load(std::sync::atomic::Ordering::SeqCst);
                assert!(sent >= 2, "{name}: the followers were sent {sent} frames");
            }
        }
        let (log, followers, mut parked) = log_with_a_parked_writer(true);
        let append = {
            let log = log.clone();
            tokio::spawn(async move { append_x(&log, DurabilityTier::Quorum).await })
        };
        let (_, _, reply) = parked.recv().await.expect("the own write");
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert_eq!(followers.0.load(std::sync::atomic::Ordering::SeqCst), 0);
        reply.send(true);
        assert_eq!(append.await.unwrap().unwrap(), 1);
    }

    /// The two rules by themselves. A write is counted with the holder's copy among a
    /// quorum, never by the others alone; and it follows to the others only once the
    /// holder's copy took it. Without the rule both are what they were. (At a write's
    /// site the count cannot be reached without the holder's copy while the write is
    /// not sent without it: the count is the second lock on the same door.)
    #[test]
    fn the_holders_copy_rules_by_themselves() {
        use super::{counted, follows, Quorum, Tally, WriteRule};
        let (any, first) = (WriteRule::AnyQuorum, WriteRule::HolderFirst);
        let tally = |n: usize| {
            let mut tally = Tally::default();
            for _ in 0..n {
                tally.add(true);
            }
            tally
        };
        for width in 1..=7 {
            let quorum = Quorum::majority(width);
            for acks in 0..=width {
                let met = acks > width / 2;
                for local in [true, false] {
                    let name = format!("{width} members, {acks} acks, own copy {local}");
                    assert_eq!(counted(&quorum, any, local, tally(acks)), met, "{name}");
                    assert_eq!(
                        counted(&quorum, first, local, tally(acks)),
                        met && local,
                        "{name}"
                    );
                }
            }
        }
        assert!(follows(any, false) && follows(any, true) && follows(first, true));
        assert!(!follows(first, false));
    }

    /// Overlapped replication sends to the followers before the own copy has answered.
    /// A log that puts the holder's copy first does not overlap, whatever it was told.
    #[tokio::test]
    async fn a_log_that_puts_the_holders_copy_first_does_not_overlap() {
        let followers = CountingFollowers::default();
        let (writer, mut parked) = tokio::sync::mpsc::unbounded_channel::<super::DurableWrite>();
        let set = vec![n("a"), n("b"), n("c")];
        let lease = OwnershipLease {
            holder: n("a"),
            epoch: 1,
        };
        let log: CountedLog = Arc::new(
            ClusterLog::new(n("a"), lease, &set, followers.clone())
                .with_local_store(Arc::new(std::sync::Mutex::new(ReplicaState::new())))
                .with_owner_writer(writer)
                .with_overlap(true)
                .with_holder_copy(true),
        );
        let append = {
            let log = log.clone();
            tokio::spawn(async move { append_x(&log, DurabilityTier::Quorum).await })
        };
        let (_, _, reply) = parked.recv().await.expect("the own write");
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert_eq!(followers.0.load(std::sync::atomic::Ordering::SeqCst), 0);
        reply.send(false);
        assert!(matches!(append.await.unwrap(), Err(ReplError::NoQuorum)));
        assert_eq!(followers.0.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    /// A mid-pipeline failure fails every staged offset above it (tail-fail),
    /// leaves the committed range gap-free, and the drained pipeline reuses
    /// the failed offsets at a higher seq — exactly the serial retry contract.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_failed_pipelined_append_fails_the_staged_tail_and_leaves_no_hole() {
        let gate = GatedFollowers::new();
        let log = Arc::new(pipelined_log(gate.clone()));
        let k = "x".to_string();
        let p1 = log
            .submit_tiered(&k, b"1".to_vec(), DurabilityTier::Quorum)
            .await;
        let p2 = log
            .submit_tiered(&k, b"2".to_vec(), DurabilityTier::Quorum)
            .await;
        let p3 = log
            .submit_tiered(&k, b"3".to_vec(), DurabilityTier::Quorum)
            .await;
        gate.release(1, true);
        gate.release(2, false); // offset 2 cannot reach quorum
        gate.release(3, true); // offset 3's replication SUCCEEDS — and must still fail
        let (r1, r2, r3) = tokio::join!(p1, p2, p3);
        assert_eq!(r1.unwrap(), 1);
        assert!(matches!(r2, Err(ReplError::NoQuorum)));
        assert!(
            matches!(r3, Err(ReplError::NoQuorum)),
            "an acked offset above a failed one must fail too — committing it would leave a hole"
        );
        let all = log.read(&k, 0, 100).await.unwrap();
        assert_eq!(all.iter().map(|e| e.offset).collect::<Vec<_>>(), vec![1]);
        // The drained pipeline reuses offsets 2 and 3 (higher seq supersedes).
        gate.release(2, true);
        assert_eq!(log.append(&k, b"2r".to_vec()).await.unwrap(), 2);
        assert_eq!(log.append(&k, b"3r".to_vec()).await.unwrap(), 3);
        let all = log.read(&k, 0, 100).await.unwrap();
        assert_eq!(
            all.iter().map(|e| e.offset).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(&all[1].record, b"2r");
    }

    /// A LATER offset failing does not disturb an earlier in-flight append: the
    /// tail-fail floor only covers offsets at or above the failure.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_earlier_pipelined_append_is_unaffected_by_a_later_failure() {
        let gate = GatedFollowers::new();
        let log = Arc::new(pipelined_log(gate.clone()));
        let k = "x".to_string();
        let p1 = log
            .submit_tiered(&k, b"1".to_vec(), DurabilityTier::Quorum)
            .await;
        let p2 = log
            .submit_tiered(&k, b"2".to_vec(), DurabilityTier::Quorum)
            .await;
        // Offset 2 fails FIRST, while offset 1 is still replicating.
        gate.release(2, false);
        let r2 = p2.await;
        assert!(matches!(r2, Err(ReplError::NoQuorum)));
        gate.release(1, true);
        assert_eq!(p1.await.unwrap(), 1);
        let all = log.read(&k, 0, 100).await.unwrap();
        assert_eq!(all.iter().map(|e| e.offset).collect::<Vec<_>>(), vec![1]);
        // Pipeline drained: the next append reuses offset 2.
        gate.release(2, true);
        assert_eq!(log.append(&k, b"2r".to_vec()).await.unwrap(), 2);
    }
}
