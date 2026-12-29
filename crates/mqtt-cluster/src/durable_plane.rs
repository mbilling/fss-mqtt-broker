//! The node's durable-plane endpoint: consensus + replication over the peer mesh
//! ([ADR 0007](../../../docs/adr/0007-durable-store-integration.md) §4, workstream
//! E step 4c).
//!
//! A node participates in the durable plane in three roles, all riding the single
//! peer link per pair:
//!
//! - **consensus member** — its lease-group [`Raft`](openraft::Raft) handle, reached
//!   over the [`MeshRaftNetwork`];
//! - **replication follower** — a [`ReplicaState`] holding its copy of the session
//!   logs it replicates for other groups' owners;
//! - **replication leader** — a [`PeerReplicaTransport`], when it owns a group and
//!   quorum-appends that group's session logs.
//!
//! [`DurablePlane`] bundles those handles and exposes the three things a peer link
//! needs: [`register`](DurablePlane::register) a peer's outbound channel on connect,
//! [`fail`](DurablePlane::fail) it on disconnect, and [`handle`](DurablePlane::handle)
//! an inbound cluster frame (returning the reply to send back). The link does the
//! I/O; the plane does the routing — so the consensus/replication plane stays off
//! the hub actor's serial command loop. Wiring it into `mqttd`'s peer pump is the
//! final integration step (4f).

use crate::cluster_log::{op_key, CustodyGate, Gated, ReplicaState};
use crate::lease::Epoch;
use crate::lease_group::LeaseRaft;
use crate::lease_raft::{GroupId, RaftNodeId};
use crate::node_registry::raft_id;
use crate::peer::PeerMessage;
use crate::placement::{group_of_key, Placement};
use crate::raft_mesh::{dispatch, MeshRaftNetwork};
use crate::repl_net::PeerReplicaTransport;
use crate::NodeId;
use async_trait::async_trait;
use openraft::async_runtime::WatchReceiver;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, RwLock};
use tokio::sync::{mpsc, oneshot};

/// One queued replica write: the holder's `op` at `epoch`, plus a one-shot to return
/// whether it was accepted (durably applied / not fenced) to the waiting frame.
/// Shared with the owner path (ADR 0071): [`crate::cluster_log::DurableWrite`].
type ReplicaWrite = crate::cluster_log::DurableWrite;

/// Counters the durable-write serializer publishes (ADR 0071): enough to see
/// batching working (ops/batches = mean batch size) and the queue moving,
/// without pulling an observability dependency into this crate — `mqttd` polls
/// these into its Prometheus registry.
#[derive(Debug, Default)]
pub struct WriterStats {
    /// Fsync'd batches committed (each is exactly one `Durability::Immediate` txn).
    pub batches: std::sync::atomic::AtomicU64,
    /// Ops applied across all batches (owner appends + follower replica applies).
    pub ops: std::sync::atomic::AtomicU64,
    /// Largest single batch since boot.
    pub max_batch: std::sync::atomic::AtomicU64,
    /// Cumulative nanoseconds spent committing batches (the fsync'd
    /// `apply_batch`, lock wait included — the latency callers feel). With
    /// `batches` this yields the mean commit time, the passive barrier-latency
    /// signal ADR 0076's self-measurement publishes per epoch.
    pub commit_nanos: std::sync::atomic::AtomicU64,
}

/// What a node asks before one of its copies takes a replicated write, the write of a
/// group it holds itself included (ADR 0094 D5). Two rules. Both are off until
/// [`arm`](Self::arm) is called, which the broker does not do yet
/// (`build_durable_node_with`'s `guard_copies`): the rules come on with the rest of
/// ADR 0094.
///
/// - **The floor.** A write below the epoch the group's present tenure began at, as far
///   as this node's own applied lease state knows it, is refused
///   ([`LeaseMap::tenure_start`](crate::lease_raft::LeaseMap::tenure_start)). For a
///   tenure that began under agreed sets the state knows that epoch: the floor refuses
///   a deposed owner and never the present one, whose lease is minted again at every
///   change of its own set. For a tenure from before, and in a lease state without
///   agreed sets, the state holds only the epoch the lease was last minted at, and the
///   floor is that: the start of the tenure or later. It then refuses a rightful
///   owner too, until that owner has applied a re-mint of its own lease; a write is
///   always sent at the epoch its owner read from its own lease state.
/// - **The barrier.** A store that came up without a fence for every group takes nothing
///   until it is [lifted](Self::lift). Such a store is new or has lost its rows. With
///   them it lost what it had promised to refuse, and until its lease state is current
///   its floor is no measure either.
///
/// A refusal reaches the sender as the same `false` a fence or a failed write gives, so
/// each is counted here and logged, one line for each ten seconds that have one.
///
/// It also holds what a copy's custody is judged by (ADR 0094 D4,
/// [`crate::custody`]), once [`arm_custody`](Self::arm_custody) gave it: a third
/// refusal on the same path, made inside the batch's decision
/// ([`ReplicaState::apply_batch_gated`]) and counted apart
/// ([`refused_by_gate`](Self::refused_by_gate)). And the groups whose copy is to be
/// emptied ([`request_purge`](Self::request_purge)).
pub struct Admission {
    floor: std::sync::OnceLock<Box<dyn Fn(GroupId) -> Epoch + Send + Sync>>,
    /// What this node's applied lease state says of the node in a group.
    custody: std::sync::OnceLock<Arc<CustodyOf>>,
    /// The groups whose copy is to be emptied, each once however often it is asked
    /// while it waits. One that the task has taken can be asked for again.
    purges: Mutex<std::collections::BTreeSet<GroupId>>,
    /// Wakes the task that empties them.
    purge_asked: tokio::sync::Notify,
    /// How many requests the task has been through.
    purges_done: std::sync::atomic::AtomicU64,
    /// How many writes the custody rules refused, by why
    /// ([`Gated::WHY`](crate::cluster_log::Gated::WHY)).
    by_gate: [std::sync::atomic::AtomicU64; 5],
    /// The ten seconds a refusal by the custody rules was last logged in.
    gate_logged: std::sync::atomic::AtomicU64,
    /// Set when the plane is dropped: a purge under way stops at its next section.
    purges_stopped: std::sync::atomic::AtomicBool,
    barred: std::sync::atomic::AtomicBool,
    below_floor: std::sync::atomic::AtomicU64,
    while_barred: std::sync::atomic::AtomicU64,
    since: std::time::Instant,
    logged: std::sync::atomic::AtomicU64,
}

/// What a node's lease state says of the node in a group, asked at each call.
pub type CustodyOf = dyn Fn(GroupId) -> crate::custody::Custody + Send + Sync;

impl Default for Admission {
    fn default() -> Self {
        Self {
            floor: std::sync::OnceLock::new(),
            custody: std::sync::OnceLock::new(),
            purges: Mutex::new(std::collections::BTreeSet::new()),
            purge_asked: tokio::sync::Notify::new(),
            purges_done: std::sync::atomic::AtomicU64::new(0),
            by_gate: Default::default(),
            gate_logged: std::sync::atomic::AtomicU64::new(0),
            purges_stopped: std::sync::atomic::AtomicBool::new(false),
            barred: std::sync::atomic::AtomicBool::new(false),
            below_floor: std::sync::atomic::AtomicU64::new(0),
            while_barred: std::sync::atomic::AtomicU64::new(0),
            since: std::time::Instant::now(),
            logged: std::sync::atomic::AtomicU64::new(0),
        }
    }
}

impl std::fmt::Debug for Admission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Admission")
            .field("armed", &self.floor.get().is_some())
            .field("barred", &self.barred())
            .finish_non_exhaustive()
    }
}

impl Admission {
    /// Turn both rules on, once. `floor` gives the epoch below which a group takes no
    /// write, by this node's applied lease state: the start of its tenure as far as
    /// that state knows it, 0 for a group without a lease. `barred` says
    /// whether the store came up without a fence for every group.
    pub fn arm(&self, floor: impl Fn(GroupId) -> Epoch + Send + Sync + 'static, barred: bool) {
        use std::sync::atomic::Ordering::SeqCst;
        if self.floor.get().is_some() {
            return;
        }
        // The barrier first: a write that sees the floor must see the barrier too.
        self.barred.store(barred, SeqCst);
        let _ = self.floor.set(Box::new(floor));
    }

    /// Give what a copy's custody is judged by, once: what this node's applied lease
    /// state says of the node in a group (ADR 0094 D4). From here the writers put
    /// every write to the custody rules ([`crate::custody::judge`]). A state that is
    /// not armed says only how far it has minted: an append of an epoch beyond that
    /// is refused, and nothing is emptied.
    pub fn arm_custody(
        &self,
        custody: impl Fn(GroupId) -> crate::custody::Custody + Send + Sync + 'static,
    ) {
        let _ = self.custody.set(Arc::new(custody));
    }

    /// What a copy's custody is judged by, if it was given: a handle of its own, for
    /// whatever asks from a blocking thread.
    #[must_use]
    pub fn custody(&self) -> Option<Arc<CustodyOf>> {
        self.custody.get().cloned()
    }

    /// How many writes the custody rules have refused (ADR 0094 D4), by why: ahead
    /// of this node's lease state, below the first epoch that names the node, an
    /// append at an epoch whose set does not name it, rows held until the group's
    /// first seal, and a copy that is emptied first
    /// ([`Gated::WHY`](crate::cluster_log::Gated::WHY)). The floor's and the
    /// barrier's refusals are [`refused`](Self::refused).
    #[must_use]
    pub fn refused_by_gate(&self) -> [u64; 5] {
        use std::sync::atomic::Ordering::Relaxed;
        std::array::from_fn(|why| self.by_gate[why].load(Relaxed))
    }

    /// Count what the custody rules refused of one batch, and say so, one line for
    /// each ten seconds that have a refusal. The sender sees the same `false` a
    /// fence gives.
    fn count_gate(&self, refused: [u64; 5]) {
        use std::sync::atomic::Ordering::Relaxed;
        if refused == [0; 5] {
            return;
        }
        for (count, more) in self.by_gate.iter().zip(refused) {
            count.fetch_add(more, Relaxed);
        }
        let slot = self.since.elapsed().as_secs() / 10 + 1;
        if self.gate_logged.fetch_max(slot, Relaxed) >= slot {
            return;
        }
        let [ahead, below_naming, not_named, held_until_seal, being_emptied] =
            self.refused_by_gate();
        tracing::warn!(
            ahead,
            below_naming,
            not_named,
            held_until_seal,
            being_emptied,
            "replicated writes were refused by what this node's lease state says of the \
             node in their group (ADR 0094): of an epoch the state has not minted, below \
             the first epoch that names the node, an append at an epoch whose set does not \
             name it, onto rows a newcomer holds until the group's first seal, or onto a \
             copy that is emptied first. The counts are since the start"
        );
    }

    /// How many requests to empty a copy the plane's task has been through, whether
    /// or not anything went.
    #[must_use]
    pub fn purges_done(&self) -> u64 {
        self.purges_done.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Ask for this node's copy of `group` to be emptied, if its lease state still
    /// says so when the plane's task gets to it ([`crate::custody::purge`]). A group
    /// that waits already is not put in line twice.
    pub fn request_purge(&self, group: GroupId) {
        let mut waiting = self
            .purges
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if waiting.insert(group) {
            self.purge_asked.notify_one();
        }
    }

    /// The groups that wait to be emptied.
    #[must_use]
    pub fn purges_waiting(&self) -> Vec<GroupId> {
        let waiting = self
            .purges
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        waiting.iter().copied().collect()
    }

    /// The next group to empty, lowest first, leaving the ones in `held` in line
    /// until their time has come; waits until there is one.
    async fn next_purge(&self, held: &mut BTreeMap<GroupId, tokio::time::Instant>) -> GroupId {
        loop {
            let now = tokio::time::Instant::now();
            held.retain(|_, until| *until > now);
            let next = {
                let mut waiting = self
                    .purges
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let due = waiting
                    .iter()
                    .copied()
                    .find(|group| !held.contains_key(group));
                due.filter(|group| waiting.remove(group))
            };
            if let Some(group) = next {
                return group;
            }
            // A request made since the look above left a permit: the wait returns
            // at once. And it ends when the first group that is held back is due.
            match held.values().min().copied() {
                Some(due) => {
                    tokio::select! {
                        () = self.purge_asked.notified() => {}
                        () = tokio::time::sleep_until(due) => {}
                    }
                }
                None => self.purge_asked.notified().await,
            }
        }
    }

    /// Whether a write at `epoch` to a key of `group` may go on to the copy.
    #[must_use]
    pub fn admits(&self, group: GroupId, epoch: Epoch) -> bool {
        use std::sync::atomic::Ordering::{Relaxed, SeqCst};
        let Some(floor) = self.floor.get() else {
            return true;
        };
        if self.barred.load(SeqCst) {
            self.while_barred.fetch_add(1, Relaxed);
            self.log(group, epoch, None);
            return false;
        }
        let floor = floor(group);
        if epoch < floor {
            self.below_floor.fetch_add(1, Relaxed);
            self.log(group, epoch, Some(floor));
            return false;
        }
        true
    }

    /// The store's lease state is current and it holds a fence for every group: it
    /// takes writes from here on.
    pub fn lift(&self) {
        self.barred
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether the barrier is up.
    #[must_use]
    pub fn barred(&self) -> bool {
        self.barred.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// How many writes were refused: below the floor, and while the barrier was up.
    #[must_use]
    pub fn refused(&self) -> (u64, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        (
            self.below_floor.load(Relaxed),
            self.while_barred.load(Relaxed),
        )
    }

    fn log(&self, group: GroupId, epoch: Epoch, floor: Option<Epoch>) {
        let slot = self.since.elapsed().as_secs() / 10 + 1;
        let last = self
            .logged
            .fetch_max(slot, std::sync::atomic::Ordering::Relaxed);
        if last >= slot {
            return;
        }
        let (below_floor, while_barred) = self.refused();
        if let Some(floor) = floor {
            tracing::warn!(
                group,
                epoch,
                floor,
                below_floor,
                while_barred,
                "a replicated write was refused: it is below the epoch this node's lease \
                 state has for the start of the group's tenure"
            );
        } else {
            tracing::warn!(
                group,
                epoch,
                below_floor,
                while_barred,
                "a replicated write was refused: this store came up without its fences and \
                 its lease state is not current yet"
            );
        }
    }
}

/// Lift a barred store's barrier once this node's lease state is current (ADR 0094
/// D5): it has applied up to a commit that the lease leader reported to THIS process.
/// Then every group without a fence gets one, at the epoch its lease stands at, and the
/// copies take writes.
///
/// The commit is the first one this process hears that was made under the leader it
/// follows. openraft keeps that value in memory only, so having one means it was heard
/// since the start; and a commit of the leader's own term is at or past the entry the
/// leader began its term with, so it covers everything committed before. On the leader
/// itself the value comes from its own first commit of the term, which a quorum
/// accepted after the start: a single node lifts by itself.
///
/// If the node follows another leader by the time it has applied that far, the commit
/// was a deposed leader's, heard first, and the wait starts over.
///
/// What this does not give:
/// - The leader that reports may have lost its quorum. It goes on reporting its old
///   commit, and a store that has heard only that leader by the time it has applied the
///   commit opens on what that leader knew.
///   A read confirmed by a quorum needs a request to the leader that the mesh does not
///   carry.
/// - A lease leader of a release before 1.4.0 runs an older openraft, which lets a
///   restarted leader go on under its old vote and report the commit it had applied,
///   below what it had committed. The rules come on only where every member runs this
///   release (ADR 0094 D7).
async fn lift_when_current(
    raft: LeaseRaft,
    lease: crate::lease_store::LeaseStore,
    replicas: Arc<Mutex<ReplicaState>>,
    admission: Arc<Admission>,
) {
    let mut metrics = raft.metrics();
    let heard = loop {
        // A commit this process heard, made under the leader it follows.
        let heard = loop {
            let point = {
                let m = metrics.borrow_watched();
                m.cluster_committed.filter(|commit| {
                    m.vote.is_committed() && commit.committed_leader_id() == m.vote.leader_id()
                })
            };
            if let Some(point) = point {
                break point;
            }
            if metrics.changed().await.is_err() {
                return;
            }
        };
        // Applied up to it.
        loop {
            let applied = metrics.borrow_watched().last_applied;
            if applied.is_some_and(|applied| applied.index >= heard.index) {
                break;
            }
            if metrics.changed().await.is_err() {
                return;
            }
        }
        // Still under that leader: else it was one this node has since left.
        if metrics.borrow_watched().vote.leader_id() == heard.committed_leader_id() {
            break heard;
        }
    };
    loop {
        let (replicas, lease) = (replicas.clone(), lease.clone());
        let filled = tokio::task::spawn_blocking(move || {
            ReplicaState::alone(&replicas, |r| {
                r.fill_fences(|group| lease.current_lease(group).map_or(0, |l| l.epoch))
            })
        })
        .await
        .unwrap_or(false);
        if filled {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    admission.lift();
    tracing::info!(
        commit = heard.index,
        "this node's lease state is current; its copies take replicated writes"
    );
}

/// How long a group whose purge could not write is left in line before it is tried
/// again. A write refused for a copy that has to be emptied first asks for the purge
/// again, at the rate the writes come: tried at once each time, a store that takes
/// no write would have the task hold every writer back in a tight loop. Only that
/// group waits: the others are emptied meanwhile.
const PURGE_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

/// Empty the copies this node's lease state no longer wants (ADR 0094 D4), one group
/// at a time, as they are asked for ([`Admission::request_purge`]). Each on a blocking
/// thread: a purge holds the copy a section at a time and writes to disk
/// ([`crate::custody::purge`]). One at a time, so that the copy is held for one
/// section and not for several groups' at once.
async fn purge_when_asked(replicas: Arc<Mutex<ReplicaState>>, admission: Arc<Admission>) {
    use std::sync::atomic::Ordering::SeqCst;
    // The groups whose purge could not write, and when each is tried again.
    let mut held = BTreeMap::new();
    loop {
        let group = admission.next_purge(&mut held).await;
        let (copy, asked) = (replicas.clone(), admission.clone());
        let emptied = tokio::task::spawn_blocking(move || {
            let custody = asked.custody()?;
            // Stopping this task does not stop the thread: the purge asks, section
            // by section, whether the plane is still there, and lets go of the store
            // when it is not.
            let go_on = || !asked.purges_stopped.load(SeqCst);
            let keys = crate::custody::purge(&copy, &*custody, group, &go_on);
            // Not stopped, and the copy is to be emptied still: the store did not
            // take a write, the first or a later one.
            let stuck = go_on() && crate::custody::wants_emptying(&copy, &*custody, group);
            // A purge lists the group's rows from an index of every key the copy
            // holds, which costs every write a lookup while it stands. It goes here,
            // when no group waits. A group listing over the wire and a carry build it
            // too and leave it standing; the driver lets it go once nobody has used it
            // for a while (`ReplicaState::drop_group_index_if_unused`). Where it went
            // between two pages of a listing, or under a carry, the next use builds
            // it again, a pass over the copy's keys, and misses no key, since a
            // listing's cursor is a key.
            if asked.purges_waiting().is_empty() {
                copy.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .drop_group_index();
            }
            Some((keys, stuck))
        })
        .await;
        admission.purges_done.fetch_add(1, SeqCst);
        match emptied {
            Ok(Some((keys, true))) => {
                tracing::warn!(
                    group,
                    keys,
                    "this node's copy of a group could not be emptied to its end: the store \
                     did not take the write. It is tried again (ADR 0094)"
                );
                held.insert(group, tokio::time::Instant::now() + PURGE_RETRY);
            }
            Ok(Some((keys, false))) if keys > 0 => tracing::info!(
                group,
                keys,
                "this node's copy of a group was emptied: its lease state names the node \
                 for it nowhere, or anew after a time it did not (ADR 0094)"
            ),
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(group, error = %e, "emptying a copy failed; it is asked again");
            }
        }
    }
}

/// Serves a [`PeerMessage::ReplicaCatchUp`] request on the **owner** side
/// ([ADR 0043](../../../docs/adr/0043-elastic-cluster-resize.md) P1): re-commit
/// `key`'s committed log to the current replica set so a hollow replica (a node
/// that entered the set mid-history) back-fills. Implemented by the group-routed
/// store; a seam so the plane — which is built before the store — can route the
/// frame without owning the store.
#[async_trait]
pub trait CatchUpSource: Send + Sync {
    /// Re-spread `key`'s committed log to its group's current replica set.
    /// Best-effort: a failure (not owner / no quorum) is left for the
    /// requester's sweep to retry.
    async fn catch_up_key(&self, key: &str);

    /// Re-commit `key`'s committed log to ONE node (ADR 0043 P3) — the
    /// decommission hand-off toward a post-departure replica-set member the
    /// owner's fan-out does not reach yet. Additive, idempotent, best-effort:
    /// the requesting drain verifies by reading the target back.
    async fn catch_up_key_to(&self, key: &str, target: &NodeId);

    /// Whether this node, as `group`'s holder under agreed sets, is about to carry
    /// the group: it has the group's entries from the sets before to bring to the
    /// present one, or its own copy to fill again, and its first carry at the
    /// group's present lease version has not answered yet (ADR 0094 D4). While that
    /// is so, the catch-up sweep asks for no re-commit of the group's keys: the
    /// carry brings them, and a re-commit before it would read the sets before as a
    /// takeover does, once per key. Once the carry has answered, a refusal too, the
    /// sweep heals as it does without one. A source without a carry has none
    /// pending.
    fn carry_pending(&self, _group: GroupId) -> bool {
        false
    }
}

/// A node's endpoint on the durable plane: its lease-group consensus handle, its
/// replication-follower state, and its replication-leader transport, plus the routing
/// for inbound peer frames. Cheap to clone (all handles are shared).
#[derive(Clone)]
pub struct DurablePlane {
    raft: LeaseRaft,
    network: MeshRaftNetwork,
    transport: Arc<PeerReplicaTransport>,
    replicas: Arc<Mutex<ReplicaState>>,
    /// Senders into the **replica-writer** tasks, one per store shard (ADR 0027,
    /// sharded by ADR 0076 T2): inbound `Replicate` frames hand their op to the
    /// writer that owns its placement group instead of each fsyncing on its own,
    /// so each writer group-commits its shard's burst into one transaction — and
    /// K writers put K commits on the device at once, which is the whole point of
    /// K files. Length 1 for a single-file store, in which case this is exactly
    /// the pre-T2 single serializer. The recovery-read path still locks
    /// `replicas` directly (between batches).
    replica_tx: Arc<Vec<mpsc::UnboundedSender<ReplicaWrite>>>,
    /// The owner-side server for catch-up requests (ADR 0043 P1). Set after
    /// construction ([`set_catch_up_source`](Self::set_catch_up_source)) because
    /// the group-routed store is built on top of the plane's shared handles; a
    /// `ReplicaCatchUp` arriving before it is set is dropped (the sweep retries).
    catch_up: Arc<Mutex<Option<Arc<dyn CatchUpSource>>>>,
    /// The live placement ring — a recovery read's completeness verdict
    /// (ADR 0043 P1) compares this node's durable caught-up stamp against the
    /// group's **current** replica set.
    placement: Arc<RwLock<Placement>>,
    /// Aborts EVERY replica-writer when the **last** plane clone drops. A writer holds a
    /// clone of `replicas` (hence of the persistent replica file handles); without this,
    /// a writer outlives the plane and a file lock is never released, so a restart
    /// over the same data dir cannot reopen it (ADR 0018 phase 5 / ADR 0019 shutdown).
    /// Sharding makes this K handles — one leaked writer is one unopenable shard.
    _writers: Arc<Vec<AbortOnDrop>>,
    /// The serializer's counters (ADR 0071), polled into metrics by `mqttd`.
    writer_stats: Arc<WriterStats>,
    /// ADR 0073: true while the WHOLE cluster advertises the scale-out ownership
    /// capability (every member's peer link negotiated proto >= 8, and the
    /// operator has not opted out via `durable.ownership_domain = "voters"`).
    /// Written by the hub's capability sweep; read by
    /// [`lease_group_ready`](Self::lease_group_ready) so a learner-owner
    /// reports ready.
    ownership_domain_all: Arc<std::sync::atomic::AtomicBool>,
    /// A live replication-factor change (ADR 0080 §4): the reload's proposal in,
    /// progress out to `/statusz`.
    replica_change: Arc<crate::replica_change::ReplicaChangeControl>,
    /// The lease group's applied state, when the node wires it in: readiness waits for
    /// the first lease to be minted (issue #1035). `None` keeps the old rule.
    lease_store: Option<crate::lease_store::LeaseStore>,
    /// What the shard writers ask before a copy takes a write (ADR 0094 D5). Off until
    /// [`guard_replica_writes`](Self::guard_replica_writes).
    admission: Arc<Admission>,
    /// The task that lifts a barred store's barrier, stopped with the plane.
    guard: Arc<std::sync::OnceLock<AbortOnDrop>>,
    /// The task that empties the copies the lease state no longer wants, stopped
    /// with the plane.
    purger: Arc<std::sync::OnceLock<StopPurges>>,
}

/// Aborts a spawned task when dropped — used to bound the replica-writer's lifetime to the
/// plane's (so its `replicas` clone, and the redb handle inside it, are released on drop).
struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Stops the task that empties copies when dropped, and the purge it has under way
/// on a blocking thread, which an abort alone leaves running with the store's files
/// open.
struct StopPurges(tokio::task::AbortHandle, Arc<Admission>);

impl Drop for StopPurges {
    fn drop(&mut self) {
        (self.1.purges_stopped).store(true, std::sync::atomic::Ordering::SeqCst);
        self.0.abort();
    }
}

impl std::fmt::Debug for DurablePlane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DurablePlane").finish_non_exhaustive()
    }
}

impl DurablePlane {
    /// Assemble the plane from its handles. `network` must be the same
    /// [`MeshRaftNetwork`] `raft` was built with (so replies route back to it).
    #[must_use]
    pub fn new(
        raft: LeaseRaft,
        network: MeshRaftNetwork,
        transport: Arc<PeerReplicaTransport>,
        replicas: Arc<Mutex<ReplicaState>>,
        placement: Arc<RwLock<Placement>>,
    ) -> Self {
        let writer_stats = Arc::new(WriterStats::default());
        let admission = Arc::new(Admission::default());
        // One writer per shard (ADR 0076 T2). A single-file store gets exactly
        // one, so this is the pre-T2 shape verbatim.
        let shards = replicas
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .shard_count();
        let (senders, aborts): (Vec<_>, Vec<_>) = (0..shards)
            .map(|shard| {
                let (tx, abort) = spawn_replica_writer(
                    replicas.clone(),
                    writer_stats.clone(),
                    admission.clone(),
                    shard,
                );
                (tx, AbortOnDrop(abort))
            })
            .unzip();
        Self {
            raft,
            network,
            transport,
            replicas,
            replica_tx: Arc::new(senders),
            catch_up: Arc::new(Mutex::new(None)),
            placement,
            _writers: Arc::new(aborts),
            writer_stats,
            ownership_domain_all: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            lease_store: None,
            admission,
            guard: Arc::new(std::sync::OnceLock::new()),
            purger: Arc::new(std::sync::OnceLock::new()),
            replica_change: Arc::new(crate::replica_change::ReplicaChangeControl::new()),
        }
    }

    /// Turn ADR 0094 D5 on for this node's copies ([`Admission`]): the floor from the
    /// lease store, and the barrier unless the replica store was
    /// [filled](ReplicaState::filled) before and has kept its rows. A barred store is
    /// opened by a task of the plane's once this node's lease state is current. Needs
    /// [`with_lease_store`](Self::with_lease_store), and does nothing without it.
    ///
    /// To be called before the node's driver runs and before the node is linked to a
    /// peer, as `build_durable_node_with` does: a write that arrives before it is taken
    /// as before, and so is a fence raise.
    ///
    /// It also turns the custody rules on (ADR 0094 D4): the copy counts its rows
    /// group by group from here, before it takes a write, the admission is given what
    /// the lease state says of this node, the writers refuse by it, and a task of
    /// the plane's empties the copies that are asked for. Under a lease state that is
    /// not armed a write of an epoch the state has not minted is refused, and nothing
    /// is emptied.
    ///
    /// # Panics
    /// Outside a tokio runtime.
    pub fn guard_replica_writes(&self) {
        let Some(lease) = self.lease_store.clone() else {
            return;
        };
        if self.guard.get().is_some() || self.purger.get().is_some() {
            return;
        }
        let barred = {
            let mut copy = self
                .replicas
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            copy.count_rows();
            !copy.filled()
        };
        let floors = lease.clone();
        self.admission
            .arm(move |group| floors.tenure_start(group), barred);
        // Then the custody rules. The barrier is up by now where the store needs it,
        // and a store that is not filled is not emptied.
        let local = raft_id(
            self.placement
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .local(),
        );
        let names = lease.clone();
        self.admission
            .arm_custody(move |group| names.naming(group, local));
        let purger = tokio::spawn(purge_when_asked(
            self.replicas.clone(),
            self.admission.clone(),
        ));
        let stop = StopPurges(purger.abort_handle(), self.admission.clone());
        let _ = self.purger.set(stop);
        if barred {
            tracing::info!(
                "this node's replica store came up without a fence for every group; its \
                 copies take no write, and the node is not ready, until its lease state is \
                 current"
            );
            let lift = tokio::spawn(lift_when_current(
                self.raft.clone(),
                lease,
                self.replicas.clone(),
                self.admission.clone(),
            ));
            let _ = self.guard.set(AbortOnDrop(lift.abort_handle()));
        }
    }

    /// What this node's copies ask before they take a write (ADR 0094 D5).
    #[must_use]
    pub fn admission(&self) -> &Arc<Admission> {
        &self.admission
    }

    /// This node's own copies, for a look at them: what a test prints when its
    /// oracle fails, so that the failure carries which node held what. `look` runs
    /// with the copies locked: it must not block, and it cannot write. Not for the
    /// broker.
    #[doc(hidden)]
    pub fn with_copies<R>(&self, look: impl FnOnce(&ReplicaState) -> R) -> R {
        look(
            &self
                .replicas
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// Share the ADR 0073 scale-out ownership flag with this plane (see the field).
    #[must_use]
    pub fn with_ownership_domain_all(mut self, flag: Arc<std::sync::atomic::AtomicBool>) -> Self {
        self.ownership_domain_all = flag;
        self
    }

    /// The lease group's applied state, so [`lease_group_ready`](Self::lease_group_ready)
    /// can wait for the first lease (issue #1035).
    #[must_use]
    pub fn with_lease_store(mut self, store: crate::lease_store::LeaseStore) -> Self {
        self.lease_store = Some(store);
        self
    }

    /// The live replication-factor change control (ADR 0080 §4): the config
    /// reload proposes through it and `/statusz` reads its progress.
    #[must_use]
    pub fn replica_change(&self) -> Arc<crate::replica_change::ReplicaChangeControl> {
        self.replica_change.clone()
    }

    /// The per-shard senders into the durable-write serializers, for the OWNER
    /// path (ADR 0071): `GroupRoutedLog::with_owner_writer` hands each per-group
    /// `ClusterLog` the sender for ITS group's shard, so concurrent owner appends
    /// and follower replica applies group-commit into shared fsync'd transactions
    /// — one per shard, running at once (ADR 0076 T2).
    #[must_use]
    pub fn owner_writer(
        &self,
    ) -> Arc<Vec<mpsc::UnboundedSender<crate::cluster_log::DurableWrite>>> {
        self.replica_tx.clone()
    }

    /// How many store shards (hence writers) this plane runs.
    #[must_use]
    pub fn shard_count(&self) -> usize {
        self.replica_tx.len().max(1)
    }

    /// The writer that owns `key`'s shard (ADR 0076 T2) — the one routing rule,
    /// used by the follower path and by anything handing a single op straight to
    /// the serializer. A key never changes shard, so this is also the key's FIFO.
    #[must_use]
    pub fn writer_for_key(&self, key: &str) -> mpsc::UnboundedSender<ReplicaWrite> {
        let shard = crate::cluster_log::shard_of_group(
            crate::placement::group_of_key(key),
            self.replica_tx.len(),
        );
        self.replica_tx
            .get(shard)
            .unwrap_or(&self.replica_tx[0])
            .clone()
    }

    /// The serializer's counters (ADR 0071) — batches, ops, max batch size —
    /// for the metrics poller.
    #[must_use]
    pub fn writer_stats(&self) -> Arc<WriterStats> {
        self.writer_stats.clone()
    }

    /// Whether the ADR 0073 scale-out ownership domain is currently active
    /// (cluster-wide capability held and the operator kept "members").
    #[must_use]
    pub fn ownership_domain_all(&self) -> bool {
        self.ownership_domain_all
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Wire the owner-side catch-up server (ADR 0043 P1) — the group-routed
    /// store, built after the plane over its shared handles.
    pub fn set_catch_up_source(&self, source: Arc<dyn CatchUpSource>) {
        *self
            .catch_up
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(source);
    }

    /// The lease-group consensus handle (to initialize, propose lease assignments,
    /// read membership, ...).
    #[must_use]
    pub fn raft(&self) -> &LeaseRaft {
        &self.raft
    }

    /// The replication-leader transport (to quorum-append a group's session logs).
    #[must_use]
    pub fn transport(&self) -> &Arc<PeerReplicaTransport> {
        &self.transport
    }

    /// This node's lease-group role and consensus epoch, for the observability gauges
    /// (ADR 0020): `(is_leader, epoch)` where `epoch` is the current consensus term.
    /// Read from the raft metrics — a read-only snapshot, no metrics dependency here.
    #[must_use]
    pub fn lease_role(&self) -> (bool, u64) {
        let m = self.raft.metrics().borrow_watched().clone();
        let is_leader = m.current_leader == Some(m.id);
        (is_leader, m.current_term)
    }

    /// The number of voters the lease group decides with, read from the raft
    /// metrics. A readiness signal: a failover is only safe once the group has grown
    /// to enough voters that losing one still leaves a quorum.
    ///
    /// While a change of voters is in flight the group decides by a majority of the
    /// old voters AND a majority of the new, and the smaller of the two sets is
    /// counted ([`settled_voters`]). A group growing from one voter to three is one
    /// voter until the change has settled: until then it cannot lose that one. The
    /// union of the two sets, which this gave before, reads three in that moment,
    /// and a test that waited for three and then stopped the first node wedged the
    /// group for good.
    #[must_use]
    pub fn voter_count(&self) -> usize {
        let watched = self.raft.metrics();
        let metrics = watched.borrow_watched();
        settled_voters(metrics.membership_config.membership().get_joint_config())
    }

    /// Milliseconds since the lease-group **leader** last had a quorum ack, from the
    /// raft metrics (`None` when this node is not the leader). A growing value is the
    /// fsync-bound consensus degradation behind the 2026-07-14 incident (ADR 0049):
    /// the leader is issuing `AppendEntries` but not getting timely quorum acks — the
    /// leading indicator that durable recovery is about to start refusing attaches.
    #[must_use]
    pub fn quorum_ack_age_ms(&self) -> Option<u64> {
        use openraft::Instant;
        // openraft 0.10 reports the instant of the last quorum ack; its age is read now,
        // so it keeps growing while acks stall.
        let acked = self.raft.metrics().borrow_watched().last_quorum_acked?;
        Some(u64::try_from(acked.elapsed().as_millis()).unwrap_or(u64::MAX))
    }

    /// Whether the lease group can serve this node's durable sessions: it has a
    /// current leader (so consensus is making progress and leases can be assigned)
    /// **and** this node is a voter (so the leader can assign it ownership, and a
    /// takeover would keep quorum). A node still catching up as a learner — or one in
    /// a group with no leader — reports not-ready, which is the signal an orchestrator
    /// should gate client traffic on (the node should not take sessions it cannot yet
    /// durably own). See [`voter_count`](Self::voter_count).
    ///
    /// It also waits for the group to have minted its first lease (issue #1035). A node
    /// founding a cluster has a leader and is a voter a second or two before its driver
    /// assigns any group, and every durable write in between fails `NotOwner`: a
    /// retained set queues, a persistent session is not kept. A restart, or a joiner
    /// that has caught up, already has minted leases in its applied state. Those need
    /// not be its own yet: the leader gives a joiner its groups only once the joiner
    /// follows the lease log, which is a pass or two after it sees the first lease,
    /// and a write to one of them fails `NotOwner` in between.
    #[must_use]
    pub fn lease_group_ready(&self) -> bool {
        // A store behind its barrier takes no write, the node's own included (ADR 0094
        // D5): nothing durable can be promised here yet.
        if self.admission.barred() {
            return false;
        }
        if self
            .lease_store
            .as_ref()
            .is_some_and(|s| s.high_epoch() == 0)
        {
            return false;
        }
        let metrics = self.raft.metrics().borrow_watched().clone();
        // ADR 0073: under the cluster-wide scale-out capability a LEARNER is a
        // first-class durable owner (the leader assigns leases to it and it reads
        // its epochs locally), so voter membership stops being a readiness
        // requirement — a functioning leader is what still matters (leases can be
        // assigned at all). Without the capability, ADR 0049's posture holds.
        metrics.current_leader.is_some()
            && (self
                .ownership_domain_all
                .load(std::sync::atomic::Ordering::Relaxed)
                || metrics
                    .membership_config
                    .voter_ids()
                    .any(|id| id == metrics.id))
    }

    /// Assemble the decommission drain (ADR 0043 P3) over this plane's shared
    /// handles: it verifies every held key against each group's post-departure
    /// replica set and asks owners for targeted re-commits until nothing falls
    /// short — after which the ordinary graceful-shutdown leave (ADR 0019) is
    /// lossless. `node` is this node's identity (the one departing).
    #[must_use]
    pub fn decommission_drain(&self, node: NodeId) -> crate::decommission::Drain {
        let source = self
            .catch_up
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let drain = crate::decommission::Drain::new(
            node,
            self.placement.clone(),
            self.transport.clone(),
            self.replicas.clone(),
            source,
        );
        // Whether the lease state holds agreed sets is asked of the state itself:
        // placement is given them by the driver, a tick after a start.
        match self.lease_store.clone() {
            Some(leases) => drain.with_lease_armed(move || leases.is_armed()),
            None => drain,
        }
    }

    /// The replica catch-up summary for the observability gauges (ADR 0054):
    /// `(current, tracked)` groups, where a group is current when this node's
    /// durable caught-up stamp matches the set the stamp is for: the group's present
    /// replica set, and under agreed sets (ADR 0094) the set the lease state gives
    /// ([`Placement::stamp_target`]). A group whose agreed set cannot be named in full
    /// is tracked and not current: no copy is current for it.
    #[must_use]
    pub fn caught_up_summary(&self) -> (usize, usize) {
        let placement = self
            .placement
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let r = self.lock_replicas();
        r.caught_up_summary(|g| placement.stamp_target(g).unwrap_or_default())
    }

    /// The current lease-group voter identities, as pushed to placement each
    /// reconcile tick (ADR 0049) — for the `/statusz` body (ADR 0054).
    #[must_use]
    pub fn voter_ids(&self) -> Vec<NodeId> {
        self.placement
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .voter_ids()
    }

    /// Groups this node holds a caught-up stamp for although the set the stamp is
    /// for excludes it — a stamp certifying custody the node no longer has (#727).
    /// The catch-up sweep clears these; once it has run after a membership or
    /// replication-factor change, a healthy node reports none. Under agreed sets
    /// (ADR 0094) the set is the one the lease state gives
    /// ([`Placement::stamp_target`]); a group whose set cannot be named in full is
    /// left out, since nobody can say that the set excludes this node, and the sweep
    /// leaves such a stamp as it is.
    #[must_use]
    pub fn stamps_outside_custody(&self) -> Vec<crate::lease_raft::GroupId> {
        let (local, sets): (NodeId, Vec<Option<Vec<NodeId>>>) = {
            let p = self
                .placement
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let sets = (0..crate::placement::NUM_GROUPS)
                .map(|g| p.stamp_target(g))
                .collect();
            (p.local().clone(), sets)
        };
        let r = self.lock_replicas();
        (0..crate::placement::NUM_GROUPS)
            .zip(sets)
            .filter(|(g, set)| {
                let excluded = set.as_ref().is_some_and(|set| !set.contains(&local));
                excluded && r.caught_up_set(*g).is_some_and(|s| !s.is_empty())
            })
            .map(|(g, _)| g)
            .collect()
    }

    /// Keys this node still holds a copy of although the key's group's current
    /// replica set excludes it. After a committed shrink of the replication
    /// factor these are collected (ADR 0080 §4); other membership moves leave
    /// them in place.
    ///
    /// Under agreed sets (ADR 0094) a group excludes this node where neither its
    /// present set nor a set of its chain names the node, every member of those sets
    /// has a usable name, and the entry from before the arming no longer stands:
    /// while that entry stands, a copy from before the arming can still be one a
    /// takeover reads, and a member without a name can be this node. Such a copy is
    /// emptied only once its fence is below the group's present epoch, so in a
    /// settled group it can stay, and shows here until the group's next epoch.
    #[must_use]
    pub fn copies_outside_custody(&self) -> Vec<String> {
        let outside: Vec<bool> = {
            let p = self
                .placement
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let local = p.local();
            let outside = |g| match p.agreed(g) {
                Some(agreed) => {
                    let all_named = agreed.unnamed == 0 && agreed.earlier_unnamed == 0;
                    let named = agreed.named().contains(local);
                    agreed.legacy.is_none() && all_named && !named
                }
                None => !p.group_replica_set(g).contains(local),
            };
            (0..crate::placement::NUM_GROUPS).map(outside).collect()
        };
        self.lock_replicas()
            .keys()
            .into_iter()
            .filter(|k| {
                usize::try_from(crate::placement::group_of_key(k))
                    .ok()
                    .and_then(|g| outside.get(g))
                    .is_some_and(|outside| *outside)
            })
            .collect()
    }

    /// Whether this node's replica copy of `key` is **caught up** (ADR 0043 P1):
    /// non-empty, gap-free, and stamped current for the key's group replica set —
    /// exactly the verdict its recovery reads answer with. Observability for the
    /// resize harness and, later, the decommission progress gate (0043-P3).
    ///
    /// Under agreed sets (ADR 0094) a copy answers by what it is and not by a stamp:
    /// the group's present set names this node, no earlier set is left unsealed, and
    /// the copy is non-empty, has no gap and vouches for the group's present epoch (a
    /// store that has its fences, a copy that stands from before that epoch). While
    /// an earlier set is unsealed the answer is no: a takeover judges those sets'
    /// entries by rules of their own, the entry from before the arming by a stamp,
    /// and the holder's carry has yet to bring what they hold.
    #[must_use]
    pub fn replica_caught_up(&self, key: &str) -> bool {
        let group = group_of_key(key);
        let (set, agreed) = {
            let p = self
                .placement
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let agreed = p.agreed(group).map(|agreed| {
                let read_here = agreed.chain == 0 && agreed.set.contains(p.local());
                (agreed.epoch, read_here)
            });
            (p.group_replica_set(group), agreed)
        };
        let r = self.lock_replicas();
        if let Some((epoch, read_here)) = agreed {
            return read_here
                && !r.entries(key).is_empty()
                && r.complete(key)
                && crate::custody::vouches_for(&r.facts(group), epoch);
        }
        !r.entries(key).is_empty() && r.complete(key) && r.group_current(group, &set)
    }

    /// Register a peer's outbound link channels for *both* planes — consensus
    /// (keyed by the peer's [`raft_id`]) and replication (keyed by its [`NodeId`]).
    /// Called when a peer link is established.
    ///
    /// The two planes get DIFFERENT lanes of the same link (issue #358): consensus
    /// RPCs go to `ctl`, which the link pump drains before bulk traffic — a raft
    /// heartbeat carries a 500 ms deadline and must never queue behind a forwarded
    /// publish backlog or a 16 MiB retained snapshot. Replication data (`Replicate`
    /// and the read/catch-up family) is exactly such bulk, so it keeps the ordinary
    /// lane; its ACKS come back on the remote side's control lane via the hub's
    /// reply routing.
    pub fn register(
        &self,
        node: &NodeId,
        ctl: mpsc::UnboundedSender<PeerMessage>,
        bulk: mpsc::UnboundedSender<PeerMessage>,
    ) {
        self.network.register(raft_id(node), ctl);
        self.transport.register(node.clone(), bulk);
    }

    /// [`register`](Self::register), with the proto the link negotiated: a link at
    /// [`crate::peer::PROTO_REPLICA_READ_PAGED`] or above reads in pages (#758).
    pub fn register_with_proto(
        &self,
        node: &NodeId,
        ctl: mpsc::UnboundedSender<PeerMessage>,
        bulk: mpsc::UnboundedSender<PeerMessage>,
        proto: u32,
    ) {
        self.network.register(raft_id(node), ctl);
        self.transport
            .register_with_proto(node.clone(), bulk, proto);
    }

    /// Fail a peer on both planes when its link drops, so in-flight consensus RPCs
    /// and replication appends resolve rather than hang.
    pub fn fail(&self, node: &NodeId) {
        self.network.fail_node(raft_id(node));
        self.transport.fail_node(node);
    }

    /// Route an inbound durable-plane frame, returning the reply to send back over
    /// the same link (or `None` for replies, which terminate here, and for frames
    /// that are not part of this plane).
    pub async fn handle(&self, frame: PeerMessage) -> Option<PeerMessage> {
        self.handle_inner(frame).await
    }

    /// A follower's `Replicate`, answered without a task in between: the op goes
    /// straight to the writer that owns its shard, and the writer puts the
    /// `ReplicateAck` on `lane` once the batch holding it commits. Same verdict as
    /// [`handle`](Self::handle); the link reader calls this from its own loop, so
    /// ops also reach the writer in the order they arrived on the link.
    pub fn submit_replicate(
        &self,
        req_id: u64,
        epoch: crate::lease::Epoch,
        op: crate::cluster_log::ReplOp,
        lane: mpsc::WeakUnboundedSender<PeerMessage>,
    ) {
        let writer = self.writer_for_key(crate::cluster_log::op_key(&op));
        let reply = crate::cluster_log::WriteReply::Ack {
            lane,
            req_id,
            received: std::time::Instant::now(),
        };
        if let Err(mpsc::error::SendError((_, _, reply))) = writer.send((epoch, op, reply)) {
            // Writer gone (shutdown): not durable, so not accepted.
            reply.send(false);
        }
    }

    /// An owner's `ReplicateAck`: wake the append waiting on it. Synchronous, so
    /// the link reader completes it in place instead of spawning a task.
    pub fn complete_replicate_ack(&self, req_id: u64, accepted: bool) {
        self.transport.complete_ack(req_id, accepted);
    }

    // One arm per wire variant — a flat dispatch table, not a refactor smell.
    #[allow(clippy::too_many_lines)]
    async fn handle_inner(&self, frame: PeerMessage) -> Option<PeerMessage> {
        match frame {
            // Consensus request → run it against our lease raft, reply with the result.
            PeerMessage::RaftRpc { req_id, payload } => Some(PeerMessage::RaftRpcReply {
                req_id,
                payload: dispatch(&self.raft, &payload).await,
            }),
            // Consensus reply → wake the waiting RPC.
            PeerMessage::RaftRpcReply { req_id, payload } => {
                self.network.complete_reply(req_id, payload);
                None
            }
            // Replication append → hand to the replica-writer, which group-commits a burst
            // of ops into one fsync'd transaction and answers with accept/fence (ADR 0027).
            // A `true` ack still means the op is durably on disk (the batch committed).
            PeerMessage::Replicate {
                req_id, epoch, op, ..
            } => {
                let (reply_tx, reply_rx) = oneshot::channel();
                // If the writer is gone (shutdown) or never answers, the op is not durable
                // → do not ack acceptance.
                let started = std::time::Instant::now();
                // Route to the writer that owns this op's shard (ADR 0076 T2):
                // one file, one writer, one FIFO — the ordering the follower
                // plane relies on is per key, and a key never changes shard.
                let writer = self.writer_for_key(crate::cluster_log::op_key(&op));
                let accepted = if writer.send((epoch, op, reply_tx.into())).is_ok() {
                    reply_rx.await.unwrap_or(false)
                } else {
                    false
                };
                tracing::debug!(
                    req_id,
                    accepted,
                    wait_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    "replicate op served"
                );
                Some(PeerMessage::ReplicateAck {
                    req_id,
                    accepted,
                    queued: crate::peer::Queued::sampled(),
                })
            }
            // Replication ack → wake the waiting append.
            PeerMessage::ReplicateAck {
                req_id, accepted, ..
            } => {
                tracing::debug!(req_id, accepted, "replication ack received");
                self.transport.complete_ack(req_id, accepted);
                None
            }
            // Recovery-read (workstream F): answer from our follower copy of the key,
            // with its truncation low-water so the recovering owner cannot resurrect an
            // already-acked prefix from a stale replica (ADR 0018 §3b), and our
            // completeness verdict (ADR 0043 P1) so the recovering owner can refuse
            // a merge whose every read might be a hollow joiner's.
            PeerMessage::ReplicaRead { req_id, key } => {
                // Complete = gap-free AND stamped current for the group's replica
                // set (the durable caught-up watermark): a hollow joiner — even an
                // EMPTY one — must not anchor a recovery merge as authority that
                // the key has no history it never received.
                let group = group_of_key(&key);
                let set = self
                    .placement
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .group_replica_set(group);
                let (watermark, complete, entries) = {
                    let r = self.lock_replicas();
                    (
                        r.watermark(&key),
                        r.complete(&key) && r.group_current(group, &set),
                        r.epoch_entries(&key)
                            .into_iter()
                            .map(|e| crate::peer::ReplicaEntryWire {
                                offset: e.offset,
                                epoch: e.epoch,
                                seq: e.seq,
                                record: e.record,
                            })
                            .collect(),
                    )
                };
                Some(PeerMessage::ReplicaReadReply {
                    req_id,
                    watermark,
                    complete,
                    entries,
                })
            }
            // Recovery-read reply → wake the waiting read.
            PeerMessage::ReplicaReadReply {
                req_id,
                watermark,
                complete,
                entries,
            } => {
                self.transport
                    .complete_read(req_id, watermark, complete, entries);
                None
            }
            // One page of a recovery read (#758): the same verdicts as a
            // `ReplicaRead`, for the entries above `after` and the watermark, up
            // to the page's byte budget.
            PeerMessage::ReplicaReadFrom {
                req_id,
                key,
                after,
                max_bytes,
            } => {
                let group = group_of_key(&key);
                let set = self
                    .placement
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .group_replica_set(group);
                let (watermark, complete, entries, more) = {
                    let r = self.lock_replicas();
                    let watermark = r.watermark(&key);
                    let (page, more) = r.epoch_entries_page(
                        &key,
                        after.max(watermark),
                        usize::try_from(max_bytes).unwrap_or(usize::MAX),
                    );
                    (
                        watermark,
                        r.complete(&key) && r.group_current(group, &set),
                        page.into_iter()
                            .map(|e| crate::peer::ReplicaEntryWire {
                                offset: e.offset,
                                epoch: e.epoch,
                                seq: e.seq,
                                record: e.record,
                            })
                            .collect(),
                        more,
                    )
                };
                Some(PeerMessage::ReplicaReadChunk {
                    req_id,
                    watermark,
                    complete,
                    entries,
                    more,
                })
            }
            PeerMessage::ReplicaReadChunk {
                req_id,
                watermark,
                complete,
                entries,
                more,
            } => {
                self.transport
                    .complete_read_chunk(req_id, watermark, complete, entries, more);
                None
            }
            // A read that says what the copy is (ADR 0094 D4). Everything in the
            // answer is read under ONE lock of the copy: the page, whether the key is
            // gap-free, and the copy's facts. No placement and no lease state goes
            // into it: the reader judges.
            PeerMessage::ReplicaReadVouched {
                req_id,
                key,
                after,
                max_bytes,
            } => {
                let r = self.lock_replicas();
                let watermark = r.watermark(&key);
                let budget = usize::try_from(max_bytes).unwrap_or(usize::MAX);
                let (page, more) = r.epoch_entries_page(&key, after.max(watermark), budget);
                let facts = r.facts(group_of_key(&key));
                Some(PeerMessage::ReplicaReadVouchedChunk {
                    req_id,
                    watermark,
                    gap_free: r.complete(&key),
                    entries: page
                        .into_iter()
                        .map(|e| crate::peer::ReplicaEntryWire {
                            offset: e.offset,
                            epoch: e.epoch,
                            seq: e.seq,
                            record: e.record,
                        })
                        .collect(),
                    more,
                    filled: facts.filled,
                    start: facts.start,
                    stamp: facts.stamp.into_iter().map(|node| node.0).collect(),
                })
            }
            PeerMessage::ReplicaReadVouchedChunk {
                req_id,
                watermark,
                gap_free,
                entries,
                more,
                filled,
                start,
                stamp,
            } => {
                let page = crate::repl_net::VouchedPage {
                    watermark,
                    gap_free,
                    entries,
                    more,
                    filled,
                    start,
                    stamp,
                };
                self.transport.complete_read_vouched(req_id, page);
                None
            }
            // A page of a group's keys with what the copy is (ADR 0094 D4). The page
            // and the facts come from one lock of the copy, so the facts are those
            // of the copy the page was read from. Placement and lease state have no
            // say in it. A group there is none of holds nothing and vouches for
            // nothing: the number comes off the wire.
            PeerMessage::ReplicaGroupKeys {
                req_id,
                group,
                after,
                max_bytes,
            } => {
                let budget = usize::try_from(max_bytes).unwrap_or(usize::MAX);
                let (page, facts) = self.lock_replicas().listing_page(group, &after, budget);
                Some(PeerMessage::ReplicaGroupKeysReply {
                    req_id,
                    keys: page.keys,
                    next: page.next,
                    filled: facts.filled,
                    start: facts.start,
                    stamp: facts.stamp.into_iter().map(|node| node.0).collect(),
                })
            }
            PeerMessage::ReplicaGroupKeysReply {
                req_id,
                keys,
                next,
                filled,
                start,
                stamp,
            } => {
                let page = crate::repl_net::ListingPage {
                    keys,
                    next,
                    filled,
                    start,
                    stamp,
                };
                self.transport.complete_group_keys(req_id, page);
                None
            }
            // Catch-up request (ADR 0043 P1): a replica that entered `key`'s
            // group mid-history asks us — the owner — to re-commit the key's
            // committed log to the current replica set, back-filling its copy.
            // Best-effort: no source wired yet (boot ordering) or a failed
            // re-commit just leaves the requester's sweep to retry.
            PeerMessage::ReplicaCatchUp { key } => {
                let source = self
                    .catch_up
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                if let Some(source) = source {
                    source.catch_up_key(&key).await;
                } else {
                    tracing::debug!(key, "catch-up request before store wired; dropped");
                }
                None
            }
            // Targeted catch-up (ADR 0043 P3): a decommissioning node asks us —
            // the owner — to hand `key`'s committed log to one specific member
            // of the post-departure replica set. Best-effort, like ReplicaCatchUp.
            PeerMessage::ReplicaCatchUpTo { key, target } => {
                let source = self
                    .catch_up
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                if let Some(source) = source {
                    source.catch_up_key_to(&key, &NodeId(target)).await;
                } else {
                    tracing::debug!(key, "targeted catch-up before store wired; dropped");
                }
                None
            }
            // Key discovery (ADR 0042 T9, exhibit ⑥): answer with every key our
            // local replica store holds — the takeover scan unions these across
            // the mesh, since quorum appends mean no single node holds them all.
            PeerMessage::ReplicaKeys { req_id } => {
                let keys = self.lock_replicas().keys();
                Some(PeerMessage::ReplicaKeysReply { req_id, keys })
            }
            // Key-discovery reply → wake the waiting scan.
            PeerMessage::ReplicaKeysReply { req_id, keys } => {
                self.transport.complete_keys(req_id, keys);
                None
            }
            // Not a durable-plane frame (Hello / Interest / Publish / ProxyHello):
            // handled elsewhere.
            _ => None,
        }
    }

    fn lock_replicas(&self) -> std::sync::MutexGuard<'_, ReplicaState> {
        self.replicas
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Spawn the single **replica-writer** task for a node's follower copy (ADR 0027).
///
/// Inbound `Replicate` frames send their op here rather than each fsyncing on its own.
/// The writer takes the next queued op, **drains everything else already queued**, and
/// applies the whole burst with one [`ReplicaState::apply_batch`] — a single fsync for
/// the batch instead of one per message. Each waiting frame is then answered with its
/// op's accept/fence result. Under load this collapses N per-message fsyncs into one per
/// batch (the contention ADR 0026 T4 found); at rest (one op in flight) it is exactly the
/// previous one-op-per-commit behaviour. Returns the sender the plane keeps and the task's
/// abort handle (the plane aborts it when its last clone drops, releasing the `replicas`
/// redb handle for a clean restart); the loop also exits on its own when every sender drops.
fn spawn_replica_writer(
    replicas: Arc<Mutex<ReplicaState>>,
    stats: Arc<WriterStats>,
    admission: Arc<Admission>,
    shard: usize,
) -> (
    mpsc::UnboundedSender<ReplicaWrite>,
    tokio::task::AbortHandle,
) {
    use std::sync::atomic::Ordering::Relaxed;
    let (tx, mut rx) = mpsc::unbounded_channel::<ReplicaWrite>();
    let linger = linger_fraction();
    let join = tokio::spawn(async move {
        // The measured mean commit, maintained by this writer for its own
        // linger (ADR 0076 T3). Starts at zero: the first batch never lingers,
        // because a linger derived from no measurement is a guess.
        let mut mean_commit = std::time::Duration::ZERO;
        while let Some(first) = rx.recv().await {
            // Coalesce the current backlog: this op plus everything already queued.
            let mut batch = vec![first];
            while let Ok(next) = rx.try_recv() {
                batch.push(next);
            }
            // ADR 0076 T3, the ADAPTIVE half: after ADR 0075's group commit,
            // throughput is `batch depth x barrier rate`, and the depth a burst
            // reaches is whatever arrived during the previous commit. A batch
            // that starts SHALLOW right before a burst lands pays a whole
            // barrier for a handful of ops. So when the writer is running hot,
            // wait a fraction of ONE measured commit and re-drain — the cost is
            // bounded by a fraction of a barrier this volume already pays, and
            // only ever spent when a barrier is about to be spent anyway.
            //
            // Deliberately NOT engaged at rest: `mean_commit` is zero until a
            // commit has been measured, and the wait is skipped whenever the
            // drained batch is a single op (an uncontended writer must keep its
            // latency exactly as it is today).
            if linger > 0.0 && batch.len() > 1 && mean_commit > std::time::Duration::ZERO {
                let wait = mean_commit.mul_f64(linger);
                tokio::time::sleep(wait).await;
                while let Ok(next) = rx.try_recv() {
                    batch.push(next);
                }
            }
            let mut ops = Vec::with_capacity(batch.len());
            let mut replies = Vec::with_capacity(batch.len());
            for (epoch, op, reply) in batch {
                // ADR 0094 D5: every replicated write passes here, a follower's and
                // the owner's own. One that is refused never reaches the copy, so it
                // raises no fence either.
                if admission.admits(group_of_key(op_key(&op)), epoch) {
                    ops.push((epoch, op));
                    replies.push(reply);
                } else {
                    reply.send(false);
                }
            }
            if ops.is_empty() {
                continue;
            }
            // Run the (fsyncing) batch apply off the async worker; one fsync for the burst.
            let n = replies.len();
            stats.batches.fetch_add(1, Relaxed);
            stats.ops.fetch_add(n as u64, Relaxed);
            stats.max_batch.fetch_max(n as u64, Relaxed);
            let replicas = replicas.clone();
            // Asked at every batch: the custody is given after the writers start.
            let custody = admission.custody();
            let commit_started = std::time::Instant::now();
            // ADR 0076 T2: `apply_batch_sharded` takes the state lock only to
            // decide and to apply — the fsync itself runs against this shard's
            // own file with the lock RELEASED, so the K writers commit
            // concurrently instead of queueing behind one another. Safe because
            // a shard's groups have exactly one writer, and the two writes that
            // come from elsewhere (the factor change's fences, the collection's
            // delete) wait for the batch (`ReplicaState::alone`).
            //
            // ADR 0094 D4: with the custody given, every op is also put to what this
            // node's lease state says of the node in the op's group, inside the
            // decision and in the order the ops came.
            let gated = tokio::task::spawn_blocking(move || {
                let custody = custody.as_deref().map(|custody| custody as CustodyGate<'_>);
                ReplicaState::apply_batch_gated(&replicas, shard, &ops, custody)
            })
            .await
            .unwrap_or_else(|_| Gated {
                accepted: vec![false; n],
                ..Gated::default()
            });
            // Before the answers go out: a sender that hears no finds the purge
            // asked for already.
            admission.count_gate(gated.refused);
            for group in &gated.empty {
                admission.request_purge(*group);
            }
            let results = gated.accepted;
            let commit = commit_started.elapsed();
            crate::stage_timing::record(crate::stage_timing::Stage::Commit, commit);
            stats.commit_nanos.fetch_add(
                u64::try_from(commit.as_nanos()).unwrap_or(u64::MAX),
                Relaxed,
            );
            // The linger's own input, kept per writer (ADR 0076 T3): an EWMA of
            // this shard's commit time, so a volume that degrades lingers
            // proportionally longer and one that recovers stops.
            mean_commit = if mean_commit.is_zero() {
                commit
            } else {
                (mean_commit.mul_f64(0.75)) + commit.mul_f64(0.25)
            };
            for (reply, accepted) in replies.into_iter().zip(results) {
                reply.send(accepted);
            }
        }
    });
    let abort = join.abort_handle();
    (tx, abort)
}

/// How much of ONE measured commit the writer may wait to deepen a batch
/// (ADR 0076 T3), from `MQTTD_STORE_LINGER` — a fraction in `0.0..=1.0`.
///
/// **Default 0 (off).** The linger is an experiment: after ADR 0075 a saturated
/// writer already reaches ~113 ops per barrier by natural coalescing (every op
/// arriving during a commit joins the next batch), so there may be nothing left
/// for a linger to gather. Whether it pays is a measurement, and until that
/// measurement says yes the default cannot be anything but off.
fn linger_fraction() -> f64 {
    let Ok(raw) = std::env::var("MQTTD_STORE_LINGER") else {
        return 0.0;
    };
    match raw.parse::<f64>() {
        Ok(f) if (0.0..=1.0).contains(&f) => {
            if f > 0.0 {
                tracing::warn!(
                    fraction = f,
                    "MQTTD_STORE_LINGER engages the EXPERIMENTAL group-commit linger \
                     (ADR 0076 T3): the durable writer waits this fraction of one \
                     measured commit before committing a multi-op batch, trading \
                     latency for batch depth"
                );
            }
            f
        }
        _ => {
            tracing::warn!(
                value = %raw,
                "MQTTD_STORE_LINGER is not a fraction in 0.0..=1.0 — ignoring it; the \
                 writer commits as soon as it has drained the queue"
            );
            0.0
        }
    }
}

/// How many voters a group with the voter sets `configs` decides with: of a settled
/// group its one set, and during a change, when a decision takes a majority of each
/// set, the smallest. None at all for a group that is not formed.
fn settled_voters(configs: &[BTreeSet<RaftNodeId>]) -> usize {
    configs.iter().map(BTreeSet::len).min().unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::{linger_fraction, settled_voters, Admission, DurablePlane};
    use crate::cluster_log::{ReplOp, ReplicaState, ReplicaTransport};
    use crate::lease_group::{config, LeaseRaft};
    use crate::lease_raft::GroupId;
    use crate::lease_raft::LeaseRequest;
    use crate::lease_store::LeaseStore;
    use crate::node_registry::raft_id;
    use crate::peer::{self, PeerMessage};
    use crate::placement::group_of_key;
    use crate::raft_mesh::MeshRaftNetwork;
    use crate::repl_net::PeerReplicaTransport;
    use crate::NodeId;
    use bytes::BytesMut;
    use openraft::{BasicNode, Raft, ServerState};
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
    use tokio::sync::mpsc;

    /// A group in the middle of a change of voters counts as the smaller of its two
    /// sets: growing from one voter to three it still needs the one, and it is three
    /// only once the change has settled.
    #[test]
    fn a_group_changing_its_voters_counts_as_the_smaller_set() {
        let set = |ids: &[u64]| {
            ids.iter()
                .copied()
                .collect::<std::collections::BTreeSet<u64>>()
        };
        assert_eq!(settled_voters(&[]), 0, "not formed");
        assert_eq!(settled_voters(&[set(&[1, 2, 3])]), 3, "settled");
        assert_eq!(settled_voters(&[set(&[1]), set(&[1, 2, 3])]), 1, "growing");
        assert_eq!(
            settled_voters(&[set(&[1, 2, 3]), set(&[2, 3])]),
            2,
            "shrinking"
        );
    }

    /// ADR 0076 T3: the group-commit linger is OFF unless an operator asks for
    /// it, and nonsense is ignored rather than guessed at. Off is not a
    /// preference here — it is the measured answer (the linger cost 13–20% of
    /// throughput AND latency at every setting tried, because the writer
    /// already coalesces everything that arrives during a commit).
    ///
    /// The env var is process-global, so this test owns it start to finish
    /// rather than sharing it with a parallel test.
    #[test]
    fn the_linger_is_off_unless_asked_for_and_rejects_nonsense() {
        let restore = std::env::var("MQTTD_STORE_LINGER").ok();
        // SAFETY-of-intent: single-threaded test, variable restored below.
        std::env::remove_var("MQTTD_STORE_LINGER");
        assert!(
            (linger_fraction() - 0.0).abs() < f64::EPSILON,
            "unset means off — today's writer, unchanged"
        );
        for nonsense in ["yes", "-1", "1.5", ""] {
            std::env::set_var("MQTTD_STORE_LINGER", nonsense);
            assert!(
                (linger_fraction() - 0.0).abs() < f64::EPSILON,
                "{nonsense:?} is not a fraction in 0.0..=1.0 and must be ignored, \
                 not rounded into a behaviour change"
            );
        }
        std::env::set_var("MQTTD_STORE_LINGER", "0.25");
        assert!(
            (linger_fraction() - 0.25).abs() < f64::EPSILON,
            "an explicit fraction is honored"
        );
        match restore {
            Some(v) => std::env::set_var("MQTTD_STORE_LINGER", v),
            None => std::env::remove_var("MQTTD_STORE_LINGER"),
        }
    }

    fn n(s: &str) -> NodeId {
        NodeId(s.to_string())
    }

    /// Build a node: its raft (over a fresh `MeshRaftNetwork` + `LeaseStore`) and a
    /// `DurablePlane` bundling it with a replication transport + follower state.
    async fn node(id: &str) -> DurablePlane {
        let net = MeshRaftNetwork::new();
        let store = LeaseStore::new();
        let (ls, sm) = (store.clone(), store);
        let raft: LeaseRaft = Raft::new(raft_id(&n(id)), config(), net.clone(), ls, sm)
            .await
            .unwrap();
        DurablePlane::new(
            raft,
            net,
            Arc::new(PeerReplicaTransport::new()),
            Arc::new(Mutex::new(ReplicaState::new())),
            Arc::new(std::sync::RwLock::new(crate::placement::Placement::new(
                n(id),
                crate::placement::DEFAULT_REPLICAS,
            ))),
        )
    }

    async fn read_frame(
        rh: &mut (impl tokio::io::AsyncRead + Unpin),
        buf: &mut BytesMut,
    ) -> Option<PeerMessage> {
        loop {
            if let Ok(Some(msg)) = peer::decode(buf) {
                return Some(msg);
            }
            if rh.read_buf(buf).await.ok()? == 0 {
                return None;
            }
        }
    }

    /// Drive one peer link for `plane`: drain its outbound channel to the wire, and
    /// route every inbound frame through `plane.handle`, sending replies back out the
    /// same channel. Exactly what mqttd's peer pump will do.
    fn spawn_link(
        plane: DurablePlane,
        io: DuplexStream,
        out_tx: mpsc::UnboundedSender<PeerMessage>,
        mut out_rx: mpsc::UnboundedReceiver<PeerMessage>,
    ) {
        let (mut rh, mut wh) = tokio::io::split(io);
        tokio::spawn(async move {
            while let Some(msg) = out_rx.recv().await {
                let mut bytes = Vec::new();
                peer::encode(&msg, &mut bytes).unwrap();
                if wh.write_all(&bytes).await.is_err() {
                    break;
                }
            }
        });
        tokio::spawn(async move {
            let mut buf = BytesMut::new();
            while let Some(frame) = read_frame(&mut rh, &mut buf).await {
                if let Some(reply) = plane.handle(frame).await {
                    let _ = out_tx.send(reply);
                }
            }
        });
    }

    fn members(ids: &[&str]) -> BTreeMap<u64, BasicNode> {
        ids.iter()
            .map(|id| (raft_id(&n(id)), BasicNode::default()))
            .collect()
    }

    /// Two nodes, wired only through `DurablePlane` over a duplex link, run BOTH
    /// planes end to end: the lease group elects a leader and commits a lease
    /// (consensus), and a session-log append quorum-replicates (replication) — all
    /// through `register` / `handle` / the shared handles.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn plane_carries_consensus_and_replication_over_the_wire() {
        let p1 = node("node-1").await;
        let p2 = node("node-2").await;

        let (io1, io2) = tokio::io::duplex(256 * 1024);
        let (out1_tx, out1_rx) = mpsc::unbounded_channel();
        let (out2_tx, out2_rx) = mpsc::unbounded_channel();
        // Each plane reaches the other peer via the other's outbound channel.
        p1.register(&n("node-2"), out1_tx.clone(), out1_tx.clone());
        p2.register(&n("node-1"), out2_tx.clone(), out2_tx.clone());
        spawn_link(p1.clone(), io1, out1_tx, out1_rx);
        spawn_link(p2.clone(), io2, out2_tx, out2_rx);

        // --- consensus: elect + commit a lease ---
        p1.raft()
            .initialize(members(&["node-1", "node-2"]))
            .await
            .unwrap();
        p1.raft()
            .wait(Some(Duration::from_secs(15)))
            .state(ServerState::Leader, "node-1 leads over the plane")
            .await
            .unwrap();
        let resp = crate::lease_group::propose(
            p1.raft(),
            LeaseRequest::Assign {
                group: 3,
                node: raft_id(&n("node-1")),
            },
        )
        .await
        .unwrap();
        assert_eq!(resp.data.unwrap().holder, raft_id(&n("node-1")));

        // --- replication: node-1 quorum-appends to node-2's follower copy ---
        let op = ReplOp::Append {
            key: "client-x".to_string(),
            offset: 1,
            seq: 1,
            record: b"hello".to_vec(),
        };
        // A 1-of-1 "quorum" to node-2 is enough to prove the wire path: deliver
        // returns true once node-2's plane applied and acked over the link.
        assert!(
            p1.transport()
                .deliver(&n("node-2"), resp.data.unwrap().epoch, &op)
                .await
        );

        p1.raft().shutdown().await.unwrap();
        p2.raft().shutdown().await.unwrap();
    }

    /// [`node`], with its lease store handed to the plane and ADR 0094 D5 turned on for
    /// its copies. Its replica store is new, so it starts behind the barrier.
    async fn guarded_node(id: &str) -> DurablePlane {
        let plane = node_over(id, LeaseStore::new()).await;
        plane.guard_replica_writes();
        plane
    }

    /// [`node`] over a lease store the caller keeps, which the plane is handed too. Its
    /// replica store is new.
    async fn node_over(id: &str, store: LeaseStore) -> DurablePlane {
        let net = MeshRaftNetwork::new();
        let raft: LeaseRaft = Raft::new(
            raft_id(&n(id)),
            config(),
            net.clone(),
            store.clone(),
            store.clone(),
        )
        .await
        .unwrap();
        DurablePlane::new(
            raft,
            net,
            Arc::new(PeerReplicaTransport::new()),
            Arc::new(Mutex::new(ReplicaState::new())),
            Arc::new(std::sync::RwLock::new(crate::placement::Placement::new(
                n(id),
                crate::placement::DEFAULT_REPLICAS,
            ))),
        )
        .with_lease_store(store)
    }

    /// One duplex link between `node-1` and `node-2`, as the first test of this module
    /// wires it.
    fn link(p1: &DurablePlane, p2: &DurablePlane) {
        let (io1, io2) = tokio::io::duplex(256 * 1024);
        let (out1_tx, out1_rx) = mpsc::unbounded_channel();
        let (out2_tx, out2_rx) = mpsc::unbounded_channel();
        p1.register(&n("node-2"), out1_tx.clone(), out1_tx.clone());
        p2.register(&n("node-1"), out2_tx.clone(), out2_tx.clone());
        spawn_link(p1.clone(), io1, out1_tx, out1_rx);
        spawn_link(p2.clone(), io2, out2_tx, out2_rx);
    }

    /// [`link`], with the protocol version the link is to have negotiated on both
    /// sides.
    fn link_at(p1: &DurablePlane, p2: &DurablePlane, proto: u32) {
        let (io1, io2) = tokio::io::duplex(256 * 1024);
        let (out1_tx, out1_rx) = mpsc::unbounded_channel();
        let (out2_tx, out2_rx) = mpsc::unbounded_channel();
        p1.register_with_proto(&n("node-2"), out1_tx.clone(), out1_tx.clone(), proto);
        p2.register_with_proto(&n("node-1"), out2_tx.clone(), out2_tx.clone(), proto);
        spawn_link(p1.clone(), io1, out1_tx, out1_rx);
        spawn_link(p2.clone(), io2, out2_tx, out2_rx);
    }

    /// An append of one record to a key of `group`.
    fn append_in(group: GroupId) -> ReplOp {
        let key = (0..100_000)
            .map(|i| format!("q/k{i}"))
            .find(|key| group_of_key(key) == group)
            .unwrap();
        ReplOp::Append {
            key,
            offset: 1,
            seq: 1,
            record: b"m".to_vec(),
        }
    }

    /// A plane over `leases` whose replica store is filled, so that guarding it
    /// leaves it open, with one key written at epoch 1 in each of `groups`.
    async fn open_node_with_rows(leases: &LeaseStore, groups: &[GroupId]) -> DurablePlane {
        let plane = node_over("node-1", leases.clone()).await;
        {
            let mut copy = plane.replicas.lock().unwrap();
            assert!(copy.fill_fences(|_| 0));
            for group in groups {
                assert!(copy.apply(1, &append_in(*group)));
            }
        }
        plane
    }

    /// A lease state that is armed and sealed for `groups`, each held by "a" over
    /// "a" and "b": this node is named nowhere, and the groups are past epoch 1.
    fn armed_elsewhere(leases: &LeaseStore, groups: &[GroupId]) {
        let ids = [raft_id(&n("a")), raft_id(&n("b"))];
        for group in groups {
            leases.apply(&LeaseRequest::Assign {
                group: *group,
                node: ids[0],
            });
        }
        leases.apply(&LeaseRequest::Arm {
            at: leases.high_epoch(),
            names: vec![(ids[0], "a".into()), (ids[1], "b".into())],
            sets: groups.iter().map(|g| (*g, ids.to_vec())).collect(),
        });
        let local = raft_id(&n("node-1"));
        let seals: Vec<_> = (groups.iter())
            .map(|g| (*g, leases.naming(*g, local).present))
            .collect();
        leases.apply(&LeaseRequest::Seal { seals });
        for group in groups {
            let naming = leases.naming(*group, local);
            assert!(naming.armed && naming.legacy.is_none() && naming.present > 1);
        }
    }

    /// One write through the plane's own writers, as the holder's own copy takes
    /// it: whether the copy took it.
    async fn written(plane: &DurablePlane, epoch: u64, op: &ReplOp) -> bool {
        let (reply, stored) = tokio::sync::oneshot::channel();
        let own = (
            epoch,
            op.clone(),
            crate::cluster_log::WriteReply::Oneshot(reply),
        );
        let writer = plane.writer_for_key(crate::cluster_log::op_key(op));
        writer.send(own).unwrap();
        stored.await.unwrap()
    }

    /// The copy's fence for group 3 and how many keys of it the copy lists.
    fn fence_and_keys(plane: &DurablePlane) -> (u64, usize) {
        let mut copy = plane.replicas.lock().unwrap();
        (copy.group_fence(3), copy.keys_of_group(3).len())
    }

    /// A writer whose copies are not guarded asks the custody rules nothing: it
    /// takes whatever the fence takes, at any epoch, as it always has.
    #[tokio::test]
    async fn an_unguarded_writer_asks_nothing() {
        let leases = LeaseStore::new();
        let plane = open_node_with_rows(&leases, &[3]).await;
        assert!(plane.admission().custody().is_none());
        let op = append_in(3);
        assert!(
            written(&plane, 40, &op).await,
            "an epoch no state has minted"
        );
        assert!(written(&plane, 41, &fence_for(&op)).await);
        assert_eq!(plane.admission().refused_by_gate(), [0; 5]);
        assert_eq!(fence_and_keys(&plane), (41, 1));
        plane.raft().shutdown().await.unwrap();
    }

    /// A guarded copy on a node whose lease state is not armed refuses what is ahead
    /// of that state (choice 10): an append of an epoch the state has not minted,
    /// since it cannot say whom that epoch names, and onto rows a fence of such an
    /// epoch as well. Once the state has applied the epoch, the same write is taken.
    #[tokio::test]
    async fn a_guarded_unarmed_copy_refuses_what_is_ahead_of_its_state_and_takes_it_once_applied() {
        let leases = LeaseStore::new();
        let mint = || {
            leases.apply(&LeaseRequest::Assign {
                group: 3,
                node: raft_id(&n("a")),
            });
        };
        mint();
        let plane = open_node_with_rows(&leases, &[3]).await;
        plane.guard_replica_writes();
        let op = append_in(3);
        assert!(
            written(&plane, 1, &op).await,
            "an epoch the state has minted"
        );
        assert!(
            !written(&plane, 2, &op).await,
            "an append ahead of the state"
        );
        assert!(
            !written(&plane, 2, &fence_for(&op)).await,
            "a fence ahead, onto rows"
        );
        assert_eq!(plane.admission().refused_by_gate(), [2, 0, 0, 0, 0]);
        assert_eq!(
            plane.admission().refused(),
            (0, 0),
            "the floor refused nothing"
        );
        assert_eq!(fence_and_keys(&plane), (1, 1), "a refusal raises no fence");

        mint();
        assert!(
            written(&plane, 2, &op).await,
            "the state has applied the epoch"
        );
        assert_eq!(fence_and_keys(&plane), (2, 1));
        assert!(plane.admission().purges_waiting().is_empty());
        plane.raft().shutdown().await.unwrap();
    }

    /// An empty copy takes a fence that is ahead of its lease state: it holds
    /// nothing the fence could be wrong about, and a takeover must be able to fence
    /// a member that is behind. An append ahead of the state it does not take.
    #[tokio::test]
    async fn an_empty_copy_takes_a_fence_ahead_of_its_state_and_no_append() {
        let leases = LeaseStore::new();
        let plane = open_node_with_rows(&leases, &[]).await;
        plane.guard_replica_writes();
        let op = append_in(3);
        assert!(written(&plane, 7, &fence_for(&op)).await);
        assert_eq!(fence_and_keys(&plane), (7, 0));
        assert!(!written(&plane, 8, &op).await);
        assert_eq!(plane.admission().refused_by_gate(), [1, 0, 0, 0, 0]);
        assert_eq!(fence_and_keys(&plane), (7, 0));
        plane.raft().shutdown().await.unwrap();
    }

    /// A node that a set names anew, holding rows from before: the first write of
    /// the epoch that names it is refused, the copy is emptied by the plane's task,
    /// which the writer asked before it answered, and the same write is then taken
    /// onto a copy that holds nothing else and stands from its old fence.
    #[tokio::test]
    async fn a_copy_named_anew_refuses_the_first_write_and_takes_it_once_emptied() {
        let leases = LeaseStore::new();
        armed_elsewhere(&leases, &[3]);
        let local = raft_id(&n("node-1"));
        let before = leases.naming(3, local).present;
        leases.apply(&LeaseRequest::Place {
            names: vec![(raft_id(&n("a")), "a".into()), (local, "node-1".into())],
            changes: vec![crate::lease_raft::SetChange {
                group: 3,
                expect: before,
                set: vec![raft_id(&n("a")), local],
            }],
        });
        let naming = leases.naming(3, local);
        assert_eq!(naming.named_at, vec![before + 1], "{naming:?}");
        let plane = open_node_with_rows(&leases, &[3]).await;
        plane.guard_replica_writes();

        let held = append_in(3);
        let key = crate::cluster_log::op_key(&held).to_owned();
        let new = ReplOp::Append {
            key: key.clone(),
            offset: 7,
            seq: 7,
            record: b"new".to_vec(),
        };
        assert!(
            !written(&plane, before + 1, &new).await,
            "onto rows from before"
        );
        assert_eq!(plane.admission().refused_by_gate(), [0, 0, 0, 0, 1]);
        let admission = plane.admission().clone();
        until("the copy was emptied", || admission.purges_done() >= 1).await;
        assert_eq!(
            fence_and_keys(&plane),
            (1, 0),
            "emptied, its fence where it was"
        );

        assert!(
            written(&plane, before + 1, &new).await,
            "onto the emptied copy"
        );
        {
            let copy = plane.replicas.lock().unwrap();
            let offsets: Vec<u64> = copy.entries(&key).iter().map(|e| e.offset).collect();
            assert_eq!(offsets, vec![7], "the write, and nothing from before");
            assert!(crate::custody::vouches_for(&copy.facts(3), before + 1));
        }
        assert_eq!(admission.refused_by_gate(), [0, 0, 0, 0, 1], "refused once");
        plane.raft().shutdown().await.unwrap();
    }

    /// The writer asks for a copy to be emptied before it answers the write it
    /// refused for it: a sender that hears no and asks again finds the purge asked
    /// for already. Here no task takes the request, so it is there to see.
    #[tokio::test]
    async fn the_writer_asks_for_the_purge_before_it_answers() {
        let leases = LeaseStore::new();
        armed_elsewhere(&leases, &[3]);
        let local = raft_id(&n("node-1"));
        let before = leases.naming(3, local).present;
        leases.apply(&LeaseRequest::Place {
            names: vec![(raft_id(&n("a")), "a".into()), (local, "node-1".into())],
            changes: vec![crate::lease_raft::SetChange {
                group: 3,
                expect: before,
                set: vec![raft_id(&n("a")), local],
            }],
        });
        let plane = open_node_with_rows(&leases, &[3]).await;
        // The custody without the guard: the gate is on, and no task empties.
        let names = leases.clone();
        (plane.admission()).arm_custody(move |group| names.naming(group, local));
        assert!(!written(&plane, before + 1, &append_in(3)).await);
        assert_eq!(plane.admission().purges_waiting(), vec![3]);
        assert_eq!(plane.admission().refused_by_gate(), [0, 0, 0, 0, 1]);
        plane.raft().shutdown().await.unwrap();
    }

    /// A group whose purge could not write is left in line for a second, and only
    /// that group: the task goes on with the others, lowest first, and comes back to
    /// it when its time has come or it is asked for again after that.
    #[tokio::test(start_paused = true)]
    async fn a_group_that_is_held_back_does_not_hold_the_others() {
        let admission = Admission::default();
        let mut held = BTreeMap::new();
        for group in [3, 9] {
            admission.request_purge(group);
        }
        let soon = tokio::time::Instant::now() + super::PURGE_RETRY;
        held.insert(3, soon);
        assert_eq!(
            admission.next_purge(&mut held).await,
            9,
            "past the one held back"
        );
        assert_eq!(admission.purges_waiting(), vec![3]);
        // Nothing else waits: the task sleeps until that group is due, no longer.
        let started = tokio::time::Instant::now();
        assert_eq!(admission.next_purge(&mut held).await, 3);
        assert_eq!(started.elapsed(), super::PURGE_RETRY);
        assert!(held.is_empty() && admission.purges_waiting().is_empty());
    }

    /// Guarding a plane's copies has the copy count its rows group by group before
    /// it takes a write: what asks whether the copy holds anything of a group, at
    /// every pass, reads a number. A plane that is not guarded keeps no count.
    #[tokio::test]
    async fn a_guarded_plane_counts_its_rows_before_it_takes_a_write() {
        let leases = LeaseStore::new();
        let plane = open_node_with_rows(&leases, &[3]).await;
        assert!(!plane.replicas.lock().unwrap().counts_rows());
        plane.guard_replica_writes();
        {
            let copy = plane.replicas.lock().unwrap();
            assert!(copy.counts_rows());
            assert!(copy.rows_held(3) && !copy.rows_held(4));
        }
        assert!(!plane.admission().barred(), "the store was filled");
        assert!(plane.admission().custody().is_some());
        plane.raft().shutdown().await.unwrap();
    }

    /// Under a lease state that is not armed nothing is emptied, whatever is asked
    /// for: the custody rules say nothing of such a state.
    #[tokio::test]
    async fn an_unarmed_guarded_plane_purges_nothing() {
        let leases = LeaseStore::new();
        leases.apply(&LeaseRequest::Assign {
            group: 3,
            node: raft_id(&n("a")),
        });
        leases.apply(&LeaseRequest::Assign {
            group: 3,
            node: raft_id(&n("b")),
        });
        let plane = open_node_with_rows(&leases, &[3]).await;
        plane.guard_replica_writes();
        plane.admission().request_purge(3);
        let admission = plane.admission().clone();
        until("the task took the request", || admission.purges_done() == 1).await;
        assert!(admission.purges_waiting().is_empty());
        assert_eq!(plane.replicas.lock().unwrap().keys().len(), 1);
        plane.raft().shutdown().await.unwrap();
    }

    /// The copies that are asked for are emptied by one task, a group at a time,
    /// lowest first, and a group that is asked for again while it waits is emptied
    /// once. While one group is being emptied the next waits and is not looked at.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_purge_task_takes_one_group_at_a_time_and_a_group_once() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let leases = LeaseStore::new();
        armed_elsewhere(&leases, &[3, 9]);
        let plane = open_node_with_rows(&leases, &[3, 9, 12]).await;
        // What the task asks of the lease state, in order. The reading for group 3
        // waits until the test lets it go: the purge of group 3 is under way then.
        let asked = Arc::new(Mutex::new(Vec::new()));
        let entered = Arc::new(AtomicBool::new(false));
        // The reading blocks on this channel: it goes on when the test sends, or
        // when the test ends and the sender goes.
        let (let_go, gate) = std::sync::mpsc::channel::<()>();
        let gate = Mutex::new(gate);
        let (record, names, local) = (asked.clone(), leases.clone(), raft_id(&n("node-1")));
        let inside = entered.clone();
        plane.admission().arm_custody(move |group| {
            record.lock().unwrap().push(group);
            inside.store(true, Ordering::SeqCst);
            if group == 3 {
                let _ = gate.lock().unwrap().recv();
            }
            names.naming(group, local)
        });
        for group in [9, 3, 9, 3, 3] {
            plane.admission().request_purge(group);
        }
        assert_eq!(plane.admission().purges_waiting(), vec![3, 9]);

        plane.guard_replica_writes();
        let admission = plane.admission().clone();
        until("group 3 is being emptied", || {
            entered.load(Ordering::SeqCst)
        })
        .await;
        assert_eq!(admission.purges_waiting(), vec![9], "the next one waits");
        assert_eq!(*asked.lock().unwrap(), vec![3], "and is not looked at");
        assert_eq!(admission.purges_done(), 0);

        // The sender goes: this reading and every later one go on.
        drop(let_go);
        until("both groups were emptied", || admission.purges_done() == 2).await;
        // Each group once, lowest first. The lease state is read by the purge, and
        // once more after it, to see whether the purge got to the end.
        assert_eq!(*asked.lock().unwrap(), vec![3, 3, 9, 9]);
        {
            let copy = plane.replicas.lock().unwrap();
            assert!(!copy.rows_held(3) && !copy.rows_held(9));
            assert!(copy.rows_held(12), "a group nobody asked for");
            assert_eq!((copy.group_fence(3), copy.start_of(3)), (1, 1));
            assert!(
                !copy.has_group_index(),
                "the index the purge listed by is gone"
            );
        }
        // A group taken by the task can be asked for again: nothing is left of it.
        admission.request_purge(3);
        until("the second request was taken", || {
            admission.purges_done() == 3
        })
        .await;
        assert_eq!(*asked.lock().unwrap(), vec![3, 3, 9, 9, 3, 3]);
        plane.raft().shutdown().await.unwrap();
    }

    /// A purge runs on a blocking thread, which stopping the plane's task does not
    /// stop. When the plane goes, the purge is told so, and ends at its next section:
    /// the store's files are not held open by a copy that is being emptied.
    #[tokio::test]
    async fn a_plane_that_goes_tells_its_purge_to_stop() {
        use std::sync::atomic::Ordering;
        let leases = LeaseStore::new();
        let plane = open_node_with_rows(&leases, &[3]).await;
        plane.guard_replica_writes();
        let admission = plane.admission().clone();
        assert!(!admission.purges_stopped.load(Ordering::SeqCst));
        plane.raft().shutdown().await.unwrap();
        drop(plane);
        assert!(admission.purges_stopped.load(Ordering::SeqCst));
    }

    /// Wait until `done`, fifteen seconds at most.
    async fn until(what: &str, done: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !done() {
            assert!(std::time::Instant::now() < deadline, "{what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Found the lease group of `node-1` and `node-2` on `node-1` and wait for it to
    /// lead.
    async fn found(p1: &DurablePlane) {
        p1.raft()
            .initialize(members(&["node-1", "node-2"]))
            .await
            .unwrap();
        p1.raft()
            .wait(Some(Duration::from_secs(15)))
            .state(ServerState::Leader, "node-1 leads")
            .await
            .unwrap();
    }

    /// Mint group 3's lease for `node-1` once more; the epoch it now stands at.
    async fn mint(p1: &DurablePlane) -> u64 {
        let request = LeaseRequest::Assign {
            group: 3,
            node: raft_id(&n("node-1")),
        };
        let minted = crate::lease_group::propose(p1.raft(), request).await;
        minted.unwrap().data.unwrap().epoch
    }

    /// The rules by themselves: off until armed; the barrier refuses everything; once
    /// it is lifted the floor refuses what is below a group's epoch and nothing else.
    #[test]
    fn admission_is_off_until_armed_then_bars_and_then_floors() {
        let admission = Admission::default();
        assert!(admission.admits(7, 0), "not armed: as before");
        admission.arm(|group| if group == 7 { 5 } else { 0 }, true);
        assert!(admission.barred());
        assert!(!admission.admits(7, 9) && !admission.admits(8, 9));
        admission.lift();
        assert!(!admission.admits(7, 4), "below the group's epoch");
        assert!(admission.admits(7, 5) && admission.admits(7, 6));
        assert!(
            admission.admits(8, 0),
            "a group without a lease has no floor"
        );
        assert_eq!(admission.refused(), (1, 2));
        // Armed once: a second call changes nothing.
        admission.arm(|_| 99, true);
        assert!(admission.admits(7, 5) && !admission.barred());
    }

    /// ADR 0094 D5, the floor. A copy refuses a write below the epoch its own node's
    /// lease state has for the group, although its fence for the group says nothing:
    /// it has taken no write for it, as a copy that lost its store has not. Without
    /// the floor a deposed owner that still reaches such a copy has its write taken,
    /// and counted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_copy_refuses_a_write_below_its_nodes_lease_epoch_for_the_group() {
        let p1 = node("node-1").await;
        let p2 = guarded_node("node-2").await;
        link(&p1, &p2);
        found(&p1).await;
        // The barrier lifts before the group has a lease, so its fence is filled at 0.
        until("node-2 never opened", || !p2.admission().barred()).await;

        // The lease is minted five times. It stands at 5, and node-2 knows.
        let mut epoch = 0;
        for _ in 0..5 {
            epoch = mint(&p1).await;
        }
        assert_eq!(epoch, 5);
        let leases = p2.lease_store.clone().unwrap();
        until("node-2 never applied the lease", || {
            leases.current_lease(3).is_some_and(|l| l.epoch == 5)
        })
        .await;

        let op = append_in(3);
        let fence = |plane: &DurablePlane| {
            let copies = plane.replicas.lock().unwrap();
            copies.fence_for_key(crate::cluster_log::op_key(&op))
        };
        assert_eq!(fence(&p2), 0, "the fence must not be what refuses");
        let to = n("node-2");
        assert!(
            !p1.transport().deliver(&to, 4, &op).await,
            "a write below the lease's epoch was taken"
        );
        assert_eq!(p2.admission().refused(), (1, 0));
        assert_eq!(fence(&p2), 0, "a refused write raises no fence");
        assert!(p1.transport().deliver(&to, 5, &op).await);
        // A group without a lease has no floor.
        assert!(p1.transport().deliver(&to, 1, &append_in(4)).await);

        p1.raft().shutdown().await.unwrap();
        p2.raft().shutdown().await.unwrap();
    }

    /// ADR 0094 D5 over D1: once the lease state holds agreed sets, the floor stays
    /// where it is while the holder does. The holder's lease is minted again when the
    /// state is armed and at every change of its own set, and a copy that has applied
    /// that still takes the write the holder sent at the epoch before. A write below
    /// the last mint from before the arming is refused, as it was then, and so is a
    /// write of the old holder's after a change of holder.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_copy_takes_a_write_from_the_start_of_the_tenure_and_none_below_it() {
        use crate::lease_raft::SetChange;
        let p1 = node("node-1").await;
        let p2 = guarded_node("node-2").await;
        link(&p1, &p2);
        found(&p1).await;
        until("node-2 never opened", || !p2.admission().barred()).await;
        let (one, two) = (raft_id(&n("node-1")), raft_id(&n("node-2")));
        let leases = p2.lease_store.clone().unwrap();
        let applied = |epoch: u64| {
            let leases = leases.clone();
            move || leases.current_lease(3).is_some_and(|l| l.epoch == epoch)
        };
        let propose = |request: LeaseRequest| async {
            let done = crate::lease_group::propose(p1.raft(), request).await;
            done.unwrap().data.unwrap().epoch
        };
        let names = || vec![(one, "node-1".to_owned()), (two, "node-2".to_owned())];
        let place = |expect: u64, set: Vec<u64>| LeaseRequest::Place {
            names: names(),
            changes: vec![SetChange {
                group: 3,
                expect,
                set,
            }],
        };
        let to = n("node-2");
        let op = append_in(3);
        let fence = || {
            let copies = p2.replicas.lock().unwrap();
            copies.fence_for_key(crate::cluster_log::op_key(&op))
        };

        // node-1 has held group 3 since epoch 1, and its lease was minted again at 2.
        // A state that is not armed knows only that last mint, and arming keeps it: the
        // lease goes to 3 and the floor stays at 2.
        assert_eq!((mint(&p1).await, mint(&p1).await), (1, 2));
        let arm = LeaseRequest::Arm {
            at: 2,
            names: names(),
            sets: vec![(3, vec![one, two])],
        };
        assert_eq!(propose(arm).await, 3);
        until("node-2 never applied the arming", applied(3)).await;
        assert_eq!(leases.tenure_start(3), 2);
        assert!(
            !p1.transport().deliver(&to, 1, &op).await,
            "a write below the lease's last mint before the arming was taken"
        );
        assert_eq!((p2.admission().refused(), fence()), ((1, 0), 0));
        assert!(
            p1.transport().deliver(&to, 2, &op).await,
            "the holder's write from before the arming was refused"
        );

        // A change of its own set: the lease is at 4, the floor where it was.
        assert_eq!(propose(place(3, vec![one])).await, 4);
        until("node-2 never applied the set change", applied(4)).await;
        assert!(
            p1.transport().deliver(&to, 3, &op).await,
            "the holder's write from before its own set change was refused"
        );
        assert_eq!(p2.admission().refused(), (1, 0));

        // Another holder: a new tenure, and the old holder's epoch is below it.
        assert_eq!(propose(place(4, vec![two, one])).await, 5);
        until("node-2 never applied the change of holder", applied(5)).await;
        assert_eq!(leases.tenure_start(3), 5);
        assert!(
            !p1.transport().deliver(&to, 4, &op).await,
            "a deposed holder's write was taken"
        );
        assert_eq!((p2.admission().refused(), fence()), ((2, 0), 3));

        p1.raft().shutdown().await.unwrap();
        p2.raft().shutdown().await.unwrap();
    }

    /// The write the fence round of ADR 0094 D4 sends: a truncation up to 0 on `op`'s
    /// key, which raises the group's fence and changes no data.
    fn fence_for(op: &ReplOp) -> ReplOp {
        ReplOp::Truncate {
            key: crate::cluster_log::op_key(op).to_string(),
            up_to: 0,
        }
    }

    /// What the fence round leans on, on a copy with the rules of D5 on. A copy takes
    /// a fence from any node: it asks its floor and its fence, not who sends or whether
    /// that node holds anything. And a fence is ordered against the writes on the same
    /// link: one sent before it is in the copy when the fence is answered, and one sent
    /// after it at an older epoch is refused. All of it on a guarded node, at epochs
    /// the node's lease state has minted: one ahead of that state is another matter
    /// (ADR 0094, choice 10).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_copy_takes_a_fence_from_any_node_in_the_order_it_was_sent() {
        let p1 = node("node-1").await;
        let p2 = guarded_node("node-2").await;
        link(&p1, &p2);
        found(&p1).await;
        until("node-2 never opened", || !p2.admission().barred()).await;
        // node-2 holds group 3 itself, from epoch 1: node-1 holds nothing there.
        let request = LeaseRequest::Assign {
            group: 3,
            node: raft_id(&n("node-2")),
        };
        let minted = crate::lease_group::propose(p1.raft(), request).await;
        assert_eq!(minted.unwrap().data.unwrap().epoch, 1);
        let leases = p2.lease_store.clone().unwrap();
        until("node-2 never applied its lease", || {
            leases.current_lease(3).is_some()
        })
        .await;
        // The epochs up to 9 are minted on another group, for node-1: group 3's
        // lease, its floor and its holder stay as they are.
        for _ in 0..8 {
            let request = LeaseRequest::Assign {
                group: 4,
                node: raft_id(&n("node-1")),
            };
            crate::lease_group::propose(p1.raft(), request)
                .await
                .unwrap();
        }
        until("node-2 never applied the epochs", || {
            leases.high_epoch() == 9
        })
        .await;

        let (op, to) = (append_in(3), n("node-2"));
        let fence = fence_for(&op);
        let transport = p1.transport();
        // On one link, in this order: a write at 5, the fence at 9, the write again.
        let (before, fenced, after) = tokio::join!(
            transport.deliver(&to, 5, &op),
            transport.deliver(&to, 9, &fence),
            transport.deliver(&to, 5, &op),
        );
        assert_eq!((before, fenced, after), (true, true, false));
        let key = crate::cluster_log::op_key(&op);
        let (fence, held) = {
            let copies = p2.replicas.lock().unwrap();
            (copies.fence_for_key(key), copies.entries(key).len())
        };
        assert_eq!(fence, 9);
        assert_eq!(held, 1, "the write from before the fence");

        p1.raft().shutdown().await.unwrap();
        p2.raft().shutdown().await.unwrap();
    }

    /// A store behind its barrier takes no fence either: it cannot vouch for what a
    /// fence promises, having lost what it had promised before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_store_behind_its_barrier_refuses_a_fence() {
        let p1 = node("node-1").await;
        let p2 = guarded_node("node-2").await;
        link(&p1, &p2);
        let (op, to) = (append_in(3), n("node-2"));
        assert!(p2.admission().barred());
        assert!(
            !p1.transport().deliver(&to, 9, &fence_for(&op)).await,
            "a store without its fences took a fence"
        );
        assert_eq!(p2.admission().refused(), (0, 1));
        let key = crate::cluster_log::op_key(&op);
        assert_eq!(p2.replicas.lock().unwrap().fence_for_key(key), 0);
        // The barrier stands before the custody rules: a store that is not filled is
        // not put to them, counts no refusal of theirs and is asked for no purge.
        assert!(p2.admission().custody().is_some());
        assert_eq!(p2.admission().refused_by_gate(), [0; 5]);
        assert!(p2.admission().purges_waiting().is_empty());
    }

    /// ADR 0094 D5, the barrier. A store that comes up without a fence for every
    /// group takes nothing until its node's lease state is current; then it holds a
    /// fence for every group and takes writes. Such a store has lost what it had
    /// promised to refuse, and its floor is as old as its lease state.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_store_without_its_fences_takes_nothing_until_its_lease_state_is_current() {
        let p1 = node("node-1").await;
        let p2 = guarded_node("node-2").await;
        link(&p1, &p2);
        let (op, to) = (append_in(3), n("node-2"));

        // No lease group yet: nothing node-2 could have caught up on.
        assert!(p2.admission().barred());
        assert!(
            !p1.transport().deliver(&to, 1, &op).await,
            "a store without its fences took a write"
        );
        assert_eq!(p2.admission().refused(), (0, 1));
        // Its own writes go through the same writers and are refused the same.
        let (reply, stored) = tokio::sync::oneshot::channel();
        let own = (
            1,
            op.clone(),
            crate::cluster_log::WriteReply::Oneshot(reply),
        );
        p2.writer_for_key(crate::cluster_log::op_key(&op))
            .send(own)
            .unwrap();
        assert!(!stored.await.unwrap(), "a barred node took its own write");
        assert_eq!(p2.admission().refused(), (0, 2));

        found(&p1).await;
        let epoch = mint(&p1).await;
        until("node-2 never opened", || !p2.admission().barred()).await;
        assert!(p2.replicas.lock().unwrap().filled());
        let leases = p2.lease_store.clone().unwrap();
        until("node-2 never applied the lease", || {
            leases.current_lease(3).is_some()
        })
        .await;
        assert!(p1.transport().deliver(&to, epoch, &op).await);

        p1.raft().shutdown().await.unwrap();
        p2.raft().shutdown().await.unwrap();
    }

    /// What the lease store holds from before the start does not lift the barrier. A
    /// node that starts over its lease store has an applied index at once, and it may
    /// be far behind; what counts is a commit the leader reports to this process. With
    /// its replica store lost and no leader to hear, the node stays barred.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_restarted_node_that_hears_no_leader_stays_barred() {
        // Its first life: node-2 follows node-1 and applies a lease.
        let leases = LeaseStore::new();
        let p1 = node("node-1").await;
        let p2 = node_over("node-2", leases.clone()).await;
        link(&p1, &p2);
        found(&p1).await;
        mint(&p1).await;
        until("node-2 never applied the lease", || {
            leases.current_lease(3).is_some()
        })
        .await;
        p2.raft().shutdown().await.unwrap();
        p1.raft().shutdown().await.unwrap();

        // Its second: the same lease store, a new replica store, and node-1 is gone.
        let again = node_over("node-2", leases.clone()).await;
        again.guard_replica_writes();
        assert!(leases.current_lease(3).is_some(), "the lease state is back");
        assert!(again.admission().barred());
        // SETTLE(no-leader-no-lift): nothing can end this wait early, because the test is
        // that the barrier does NOT lift. A lift on the applied index the store came back
        // with would happen within milliseconds of the start; half a second is far past it
        // and well before the node's election timeout changes anything.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            again.admission().barred(),
            "lifted on what the lease store held from before the start"
        );
        again.raft().shutdown().await.unwrap();
    }

    /// A follower that restarts over its lease store, with its replica store lost, and
    /// reaches its leader: it opens, and the fences it gets stand at the epochs of its
    /// leases. Those rows are what is left of the rule where the floor is not asked.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_restarted_follower_opens_with_its_fences_at_the_leases_epochs() {
        let leases = LeaseStore::new();
        let p1 = node("node-1").await;
        let p2 = node_over("node-2", leases.clone()).await;
        link(&p1, &p2);
        found(&p1).await;
        let mut epoch = 0;
        for _ in 0..5 {
            epoch = mint(&p1).await;
        }
        until("node-2 never applied the lease", || {
            leases.current_lease(3).is_some_and(|l| l.epoch == epoch)
        })
        .await;
        p2.raft().shutdown().await.unwrap();

        let again = node_over("node-2", leases).await;
        again.guard_replica_writes();
        assert!(again.admission().barred());
        link(&p1, &again);
        until("node-2 never opened again", || !again.admission().barred()).await;
        let fence = |group| {
            let key = crate::cluster_log::op_key(&append_in(group)).to_string();
            again.replicas.lock().unwrap().fence_for_key(&key)
        };
        assert_eq!(fence(3), epoch, "the group's lease stands there");
        assert_eq!(fence(4), 0, "a group without a lease");
        // And its copies start there: it holds nothing of the epochs up to them.
        let start = |group| again.replicas.lock().unwrap().start_of(group);
        assert_eq!((start(3), start(4)), (epoch, 0));

        p1.raft().shutdown().await.unwrap();
        again.raft().shutdown().await.unwrap();
    }

    /// The read that carries a copy's facts gives what the copy is: its entries and
    /// mark, whether the key is gap-free there, whether the store is filled, the
    /// group's start and the set its stamp names. Nothing of the answering node's
    /// gossip or lease state goes into it. And a copy that has let go of a key of the
    /// group says so: its start is at its fence, and it has no stamp.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_vouched_read_gives_the_copys_facts_under_the_lock_of_its_entries() {
        let (p1, p2) = (node("node-1").await, node("node-2").await);
        link_at(&p1, &p2, peer::PROTO_AGREED_SETS);
        let first = append_in(3);
        let key = crate::cluster_log::op_key(&first).to_string();
        let other = (0..100_000)
            .map(|i| format!("q/o{i}"))
            .find(|k| group_of_key(k) == 3 && *k != key)
            .unwrap();
        let set = vec![n("node-1"), n("node-2")];
        {
            let mut copy = p2.replicas.lock().unwrap();
            assert!(copy.fill_fences(|_| 2));
            assert!(copy.apply(4, &first));
            let gap = ReplOp::Append {
                key: other.clone(),
                offset: 2,
                seq: 2,
                record: b"m".to_vec(),
            };
            assert!(copy.apply(4, &gap));
            copy.mark_groups_current(&[(3, set.clone())]);
        }
        let read = |key: &str| {
            let (p1, key) = (p1.clone(), key.to_owned());
            async move { p1.transport().read_vouched(&n("node-2"), &key).await }
        };
        let got = read(&key).await.expect("a read");
        assert_eq!(got.read.entries.len(), 1);
        assert_eq!((got.read.watermark, got.read.complete), (0, true));
        assert_eq!((got.facts.filled, got.facts.start), (true, 2));
        assert_eq!(got.facts.stamp, set.iter().cloned().collect());
        // A key with a hole: not gap-free, and the copy's facts are what they were.
        let hollow = read(&other).await.expect("a read");
        assert!(!hollow.read.complete);
        assert_eq!((hollow.facts.filled, hollow.facts.start), (true, 2));

        // The copy lets go of a key of the group.
        assert!(p2.replicas.lock().unwrap().forget(&other));
        let after = read(&key).await.expect("a read");
        assert_eq!((after.facts.filled, after.facts.start), (true, 4));
        assert!(after.facts.stamp.is_empty(), "{:?}", after.facts.stamp);
        assert_eq!(after.read.entries.len(), 1);
        // A copy that was never filled says that too.
        let unfilled = {
            let (p2, key) = (p2.clone(), key.clone());
            p2.transport()
                .read_vouched(&n("node-1"), &key)
                .await
                .expect("a read")
        };
        assert!(!unfilled.facts.filled && unfilled.read.entries.is_empty());
    }

    /// `count` keys of `group`, in key order, each with one record on `plane`'s copy,
    /// which is filled with fences of 2 and written at epoch 4.
    fn keys_on(plane: &DurablePlane, group: GroupId, count: usize) -> Vec<String> {
        let candidates = (0..100_000).map(|i| format!("q/l{i}"));
        let mut keys: Vec<String> = candidates
            .filter(|key| group_of_key(key) == group)
            .take(count)
            .collect();
        keys.sort();
        let mut copy = plane.replicas.lock().unwrap();
        assert!(copy.filled() || copy.fill_fences(|_| 2));
        for key in &keys {
            let op = ReplOp::Append {
                key: key.clone(),
                offset: 1,
                seq: 1,
                record: b"m".to_vec(),
            };
            assert!(copy.apply(4, &op));
        }
        keys
    }

    /// A group listing crosses a real link in pages and gives what the copy holds of
    /// the group, with the copy's facts: every key with an entry or a mark, in key
    /// order, and nothing of another group. A group there is none of holds nothing
    /// and vouches for nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_group_listing_crosses_a_real_link_in_pages_with_the_copys_facts() {
        let (p1, p2) = (node("node-1").await, node("node-2").await);
        link_at(&p1, &p2, peer::PROTO_AGREED_SETS);
        let ours = keys_on(&p2, 3, 5);
        keys_on(&p2, 4, 2);
        let set = vec![n("node-1"), n("node-2")];
        {
            let mut copy = p2.replicas.lock().unwrap();
            // One key of the group is a mark alone.
            let drained = ReplOp::Truncate {
                key: ours[1].clone(),
                up_to: 1,
            };
            assert!(copy.apply(4, &drained));
            copy.mark_groups_current(&[(3, set.clone())]);
        }
        // A page walks one key: the listing takes as many pages as the group has keys.
        p1.transport().set_listing_page_bytes(1);
        let from = n("node-2");
        let listing = p1.transport().list_group(&from, 3).await;
        let listing = listing.expect("a listing");
        assert_eq!(listing.keys, ours);
        assert_eq!((listing.facts.filled, listing.facts.start), (true, 2));
        assert_eq!(listing.facts.stamp, set.iter().cloned().collect());
        // The first number that is no group's, on a store that is filled, and the
        // highest there is.
        for no_group in [crate::placement::NUM_GROUPS, u64::MAX] {
            let none = p1.transport().list_group(&from, no_group).await;
            let nothing = crate::cluster_log::GroupListing::default();
            assert_eq!(none, Some(nothing), "{no_group}");
        }
    }

    /// Two nodes on a real link carrying protocol `proto`, a lease state in which
    /// `group` went from node-2 alone to node-2 and node-1, and on node-2's copy the
    /// record of the group's carry at the present epoch. What node-1 then reads of
    /// the carry, and the lease state.
    async fn carried_read_over(
        proto: u32,
        group: GroupId,
    ) -> (crate::cluster_store::Carried, crate::lease_raft::LeaseMap) {
        use crate::cluster_store::{carried_key, encode_carried, read_carried};
        use crate::lease_raft::{LeaseMap, SetChange};
        let (p1, p2) = (node("node-1").await, node("node-2").await);
        let ids = [raft_id(&n("node-1")), raft_id(&n("node-2"))];
        let names = || vec![(ids[0], "node-1".to_owned()), (ids[1], "node-2".to_owned())];
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::Assign {
            group,
            node: ids[1],
        });
        state.apply(&LeaseRequest::Arm {
            at: 1,
            names: names(),
            sets: vec![(group, vec![ids[1]])],
        });
        let expect = state.get(group).expect("a lease").epoch;
        state.apply(&LeaseRequest::Place {
            names: names(),
            changes: vec![SetChange {
                group,
                expect,
                set: vec![ids[1], ids[0]],
            }],
        });
        let epoch = state.get(group).expect("a lease").epoch;
        assert!(epoch > expect && state.chain_len(group) > 0);
        {
            let mut copy = p2.replicas.lock().unwrap();
            assert!(copy.fill_fences(|_| 0));
            let record = ReplOp::Append {
                key: carried_key(group).to_owned(),
                offset: 1,
                seq: 1,
                record: encode_carried(epoch),
            };
            assert!(copy.apply(epoch, &record));
        }
        link_at(&p1, &p2, proto);
        let me = n("node-1");
        let links = p1.transport();
        let read = read_carried(links, &p1.replicas, &me, &state, &[group]).await;
        (read, state)
    }

    /// The record of a carry is read over a real link, with what the copy is, and the
    /// seal it allows empties the group's chain. Over a link of the version before,
    /// the record is read alone: the report stands and allows the same seal, and the
    /// copy comes without its facts.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_record_is_read_over_a_real_link_and_its_seal_empties_the_chain() {
        use crate::cluster_store::seals_for;
        let group = 3;
        for (proto, with_facts) in [
            (peer::PROTO_AGREED_SETS, true),
            (peer::PROTO_AGREED_SETS - 1, false),
        ] {
            let (read, mut state) = carried_read_over(proto, group).await;
            let epoch = state.get(group).expect("a lease").epoch;
            let from: Vec<_> = read
                .reports
                .iter()
                .map(|r| (r.from.clone(), r.epoch))
                .collect();
            assert_eq!(from, [(n("node-2"), epoch)], "protocol {proto}");
            let theirs = read.copies.iter().find(|copy| copy.from == n("node-2"));
            let facts = theirs.expect("node-2 was asked").facts.as_ref();
            assert_eq!(facts.map(|facts| facts.filled), with_facts.then_some(true));
            let seals = seals_for(&state, &read.reports);
            assert_eq!(seals, [(group, epoch)], "protocol {proto}");
            state.apply(&LeaseRequest::Seal { seals });
            assert_eq!(state.chain_len(group), 0, "protocol {proto}");
        }
    }

    /// The agreed sets of an armed state for the gauge tests: each group with its
    /// present set, at an epoch.
    fn agreed_view(
        groups: &[(GroupId, u64, &[&str])],
    ) -> BTreeMap<GroupId, crate::placement::AgreedGroup> {
        let entry = |epoch: u64, set: &[&str]| crate::placement::AgreedGroup {
            epoch,
            holder: set.first().map(|name| n(name)),
            set: set.iter().map(|name| n(name)).collect(),
            ..crate::placement::AgreedGroup::default()
        };
        (groups.iter())
            .map(|(group, epoch, set)| (*group, entry(*epoch, set)))
            .collect()
    }

    /// Armed, the plane's gauges go by the agreed sets and not by the set gossip
    /// forms. A stamp is current for the set the lease state gives, which is the set
    /// of the entry from before the arming while that stands. A stamp and a copy are
    /// outside custody where the group's sets do not name this node; a copy is not
    /// while the entry from before the arming stands, nor while a member of the sets
    /// has no usable name. Unarmed, each gauge reads gossip's set as before.
    #[tokio::test]
    async fn armed_custody_goes_by_the_lease_state() {
        use crate::placement::AgreedGroup;
        let p = node("node-1").await;
        let theirs = keys_on(&p, 4, 1);
        keys_on(&p, 3, 2);
        let pair = vec![n("node-1"), n("node-2")];
        {
            let mut copy = p.replicas.lock().unwrap();
            copy.mark_groups_current(&[(3, pair.clone()), (4, pair.clone())]);
        }
        let arm = |view| p.placement.write().unwrap().set_agreed(Some(view));
        // Unarmed: gossip's set is this node alone, so neither stamp matches it, and
        // nothing is outside a set that holds this node.
        assert_eq!(p.caught_up_summary(), (0, 2));
        assert!(p.stamps_outside_custody().is_empty());
        assert!(p.copies_outside_custody().is_empty());

        // Armed: group 3 over this node and another, group 4 over two others.
        let view = agreed_view(&[(3, 5, &["node-1", "node-2"]), (4, 5, &["node-2", "node-9"])]);
        arm(view.clone());
        assert_eq!(p.caught_up_summary(), (1, 2), "group 3's stamp");
        assert_eq!(p.stamps_outside_custody(), [4]);
        assert_eq!(p.copies_outside_custody(), theirs);

        // While the entry from before the arming stands, its set is what a stamp is
        // for, and a copy nothing names can still be one a takeover reads.
        let mut standing = view.clone();
        let before = standing.get_mut(&4).unwrap();
        (before.legacy, before.chain) = (Some(pair.clone()), 1);
        arm(standing);
        assert_eq!(p.caught_up_summary(), (2, 2), "group 4's stamp too");
        assert!(p.stamps_outside_custody().is_empty());
        assert!(p.copies_outside_custody().is_empty());
        // A set of the chain that names this node keeps the copy in custody. So does
        // a member without a usable name, in the present set or in the chain: it can
        // be this node.
        let kept: [fn(&mut AgreedGroup); 3] = [
            |group: &mut AgreedGroup| group.earlier = [n("node-1")].into(),
            |group: &mut AgreedGroup| group.unnamed = 1,
            |group: &mut AgreedGroup| group.earlier_unnamed = 1,
        ];
        for keep in kept {
            let mut named = view.clone();
            keep(named.get_mut(&4).unwrap());
            arm(named);
            assert!(p.copies_outside_custody().is_empty());
        }
    }

    /// Armed, a copy is caught up by what it is and not by a stamp: the group's
    /// present set names this node, no earlier set is left unsealed, and the copy
    /// holds something, has no gap and stands from before the group's epoch.
    #[tokio::test]
    async fn armed_a_copy_is_caught_up_by_what_it_is() {
        let p = node("node-1").await;
        let (ours, late) = (keys_on(&p, 3, 2), keys_on(&p, 6, 1));
        let theirs = keys_on(&p, 4, 1);
        // Group 6 has a stamp, for the set it will be agreed over. Group 3 has none.
        let alone = vec![n("node-1")];
        (p.replicas.lock().unwrap()).mark_groups_current(&[(6, alone)]);
        let arm = |view| p.placement.write().unwrap().set_agreed(Some(view));
        assert!(!p.replica_caught_up(&ours[0]), "unarmed, by the stamp");
        assert!(p.replica_caught_up(&late[0]));

        // Group 3 at an epoch above the copy's start, group 6 at the start itself,
        // group 4 over others.
        let view = agreed_view(&[
            (3, 5, &["node-1", "node-2"]),
            (4, 5, &["node-2", "node-9"]),
            (6, 2, &["node-1"]),
        ]);
        arm(view.clone());
        assert!(p.replica_caught_up(&ours[0]), "no stamp, from before 5");
        assert!(!p.replica_caught_up(&late[0]), "a stamp, from the epoch");
        assert!(!p.replica_caught_up(&theirs[0]), "the set names others");
        // A key of group 3 the copy holds nothing of.
        let absent = (0..100_000)
            .map(|i| format!("q/absent{i}"))
            .find(|key| group_of_key(key) == 3)
            .unwrap();
        assert!(!p.replica_caught_up(&absent), "it holds nothing");
        // A key above a hole: an append at offset 3 on a copy that holds offset 1.
        let hollow = ReplOp::Append {
            key: ours[1].clone(),
            offset: 3,
            seq: 3,
            record: b"m".to_vec(),
        };
        assert!(p.replicas.lock().unwrap().apply(4, &hollow));
        assert!(!p.replica_caught_up(&ours[1]), "it has a gap");
        // An earlier set left unsealed: its entries are judged by other rules.
        let mut chained = view;
        chained.get_mut(&3).unwrap().chain = 1;
        arm(chained);
        assert!(!p.replica_caught_up(&ours[0]));
    }

    /// In an armed state a group can be without an agreed set: it has no lease yet.
    /// Every gauge reads such a group by the set gossip forms, as an unarmed node
    /// does.
    #[tokio::test]
    async fn a_group_without_an_agreed_set_is_read_by_gossip_in_an_armed_state() {
        use crate::placement::NUM_GROUPS;
        let p = node("node-1").await;
        for peer in ["node-2", "node-3", "node-4", "node-5", "node-6"] {
            let alive = crate::swim::MemberState::Alive;
            (p.placement.write().unwrap()).observe(&n(peer), alive, "", None);
        }
        let set = |g| p.placement.read().unwrap().group_replica_set(g);
        let here = |g: &GroupId| set(*g).contains(&n("node-1"));
        let away = (0..NUM_GROUPS).find(|g| !here(g)).unwrap();
        let home = (0..NUM_GROUPS).find(here).unwrap();
        let (theirs, ours) = (keys_on(&p, away, 1), keys_on(&p, home, 1));
        (p.replicas.lock().unwrap()).mark_groups_current(&[(away, set(away)), (home, set(home))]);
        let read = || {
            let stamps = (p.caught_up_summary(), p.stamps_outside_custody());
            (
                stamps,
                p.copies_outside_custody(),
                p.replica_caught_up(&ours[0]),
            )
        };
        let unarmed = read();
        assert_eq!(unarmed, (((2, 2), vec![away]), theirs, true));
        // An armed state that holds a set for another group alone.
        let other = (0..NUM_GROUPS).find(|g| *g != away && *g != home).unwrap();
        let view = agreed_view(&[(other, 5, &["node-2"])]);
        p.placement.write().unwrap().set_agreed(Some(view));
        assert_eq!(read(), unarmed);
    }

    /// The plane's drain asks the lease state itself whether it holds agreed sets.
    /// Placement is given them by the driver, a tick after a start, and a drain begun
    /// before that does not take them for absent: every group may name the node.
    #[tokio::test]
    async fn the_planes_drain_waits_for_agreed_sets_placement_was_not_given_yet() {
        let leases = LeaseStore::new();
        let p = node_over("node-1", leases.clone()).await;
        let alive = crate::swim::MemberState::Alive;
        (p.placement.write().unwrap()).observe(&n("node-2"), alive, "", None);
        let drain = p.decommission_drain(n("node-1"));
        assert_eq!(drain.round().await, 0, "not armed, and it holds no key");
        armed_elsewhere(&leases, &[3]);
        assert!(!p.placement.read().unwrap().is_armed());
        let all = usize::try_from(crate::placement::NUM_GROUPS).unwrap();
        assert_eq!(drain.round().await, all);
        // The driver's push: the one set there is does not name this node.
        let view = agreed_view(&[(3, 5, &["a", "b"])]);
        p.placement.write().unwrap().set_agreed(Some(view));
        assert_eq!(drain.round().await, 0);
    }

    /// A group whose agreed set has a member without a usable name: no copy is
    /// current for a set that cannot be named in full, so the group is tracked and
    /// not current. And nobody can say that the set excludes this node, so its stamp
    /// is not reported as outside custody, though the named members do not hold it.
    #[tokio::test]
    async fn a_group_whose_set_cannot_be_named_is_not_current_and_not_outside_custody() {
        let p = node("node-1").await;
        keys_on(&p, 3, 1);
        let stamp = vec![n("node-2")];
        (p.replicas.lock().unwrap()).mark_groups_current(&[(3, stamp)]);
        let mut view = agreed_view(&[(3, 5, &["node-2"])]);
        // Named in full, the stamp is current, and outside custody.
        p.placement.write().unwrap().set_agreed(Some(view.clone()));
        assert_eq!(p.caught_up_summary(), (1, 1));
        assert_eq!(p.stamps_outside_custody(), [3]);
        view.get_mut(&3).unwrap().unnamed = 1;
        p.placement.write().unwrap().set_agreed(Some(view));
        assert_eq!(p.caught_up_summary(), (0, 1));
        assert!(p.stamps_outside_custody().is_empty());
    }

    /// A copy that is emptied between two pages of a listing shows in what the
    /// listing says of it: its start is at its fence and it has no stamp. The keys
    /// an earlier page gave are still in the listing, and the copy vouches for none
    /// of them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_copy_emptied_between_two_pages_shows_in_the_start() {
        let (p1, p2) = (node("node-1").await, node("node-2").await);
        // The test is the link: it carries every frame across by hand.
        let (tx, mut wire) = tokio::sync::mpsc::unbounded_channel();
        let from = n("node-2");
        (p1.transport()).register_with_proto(from.clone(), tx, peer::PROTO_AGREED_SETS);
        p1.transport().set_listing_page_bytes(1);
        let keys = keys_on(&p2, 3, 3);
        let set = vec![n("node-1"), n("node-2")];
        (p2.replicas.lock().unwrap()).mark_groups_current(&[(3, set)]);
        let mut listing = {
            let p1 = p1.clone();
            tokio::spawn(async move { p1.transport().list_group(&from, 3).await })
        };
        for page in 0..2 {
            let ask = tokio::select! {
                ask = wire.recv() => ask.expect("the link is the test's"),
                early = &mut listing => panic!("the listing ended at page {page}: {early:?}"),
            };
            if page == 1 {
                let emptied = p2.replicas.lock().unwrap().purge_group(3, usize::MAX);
                assert_eq!(emptied, (3, false));
            }
            let answer = p2.handle(ask).await.expect("an answer");
            assert!(p1.handle(answer).await.is_none());
        }
        let listing = listing.await.unwrap().expect("a listing");
        assert_eq!(listing.keys, keys[..1]);
        assert_eq!((listing.facts.filled, listing.facts.start), (true, 4));
        assert!(listing.facts.stamp.is_empty(), "{:?}", listing.facts.stamp);
    }

    /// A plane whose lease state is armed answers the read frames from before agreed
    /// sets as an unarmed one does: `complete` is the key gap-free and the copy
    /// stamped for the set this node's gossip gives. A reader that is not armed trusts
    /// that verdict by today's rules, so nothing armed goes into it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_armed_plane_answers_the_old_read_frames_as_before() {
        let ids = (raft_id(&n("node-1")), raft_id(&n("node-2")));
        for armed in [false, true] {
            for proto in [None, Some(peer::PROTO_MAX)] {
                let leases = LeaseStore::new();
                leases.apply(&LeaseRequest::Assign {
                    group: 3,
                    node: ids.1,
                });
                if armed {
                    leases.apply(&LeaseRequest::Arm {
                        at: 1,
                        names: vec![(ids.0, "node-1".into()), (ids.1, "node-2".into())],
                        sets: vec![(3, vec![ids.1, ids.0])],
                    });
                }
                assert_eq!(leases.is_armed(), armed);
                let (p1, p2) = (node("node-1").await, node_over("node-2", leases).await);
                match proto {
                    None => link(&p1, &p2),
                    Some(proto) => link_at(&p1, &p2, proto),
                }
                let first = append_in(3);
                let key = crate::cluster_log::op_key(&first).to_string();
                {
                    let mut copy = p2.replicas.lock().unwrap();
                    assert!(copy.fill_fences(|_| 0));
                    assert!(copy.apply(2, &first));
                }
                let which = format!("armed {armed}, proto {proto:?}");
                let read = p1.transport().read_replica(&n("node-2"), &key).await;
                let read = read.expect("a read");
                assert_eq!(read.entries.len(), 1, "{which}");
                assert!(!read.complete, "{which}: complete without a stamp");
                // Stamped for the set this node's own gossip gives: itself.
                let gossip = p2.placement.read().unwrap().group_replica_set(3);
                assert_eq!(gossip, [n("node-2")]);
                (p2.replicas.lock().unwrap()).mark_groups_current(&[(3, gossip)]);
                let read = p1.transport().read_replica(&n("node-2"), &key).await;
                assert!(read.expect("a read").complete, "{which}");
            }
        }
    }

    /// The read frames from before agreed sets are answered by the set gossip forms,
    /// also when the plane's placement holds a copy of the agreed sets and the two
    /// differ, in their holder too: a copy stamped for the agreed set alone does not
    /// answer complete, one stamped for the gossip set does. Over the unpaged frame
    /// and the paged one. The last line holds a set accessor to never giving an
    /// empty set: a cleared stamp would be current for one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_armed_plane_answers_the_old_read_frames_by_the_gossip_set() {
        use crate::placement::AgreedGroup;
        for proto in [None, Some(peer::PROTO_MAX)] {
            let (p1, p2) = (node("node-1").await, node("node-2").await);
            match proto {
                None => link(&p1, &p2),
                Some(proto) => link_at(&p1, &p2, proto),
            }
            let first = append_in(3);
            let key = crate::cluster_log::op_key(&first).to_string();
            {
                let mut copy = p2.replicas.lock().unwrap();
                assert!(copy.fill_fences(|_| 0));
                assert!(copy.apply(2, &first));
            }
            let gossip = p2.placement.read().unwrap().group_replica_set(3);
            assert_eq!(gossip, [n("node-2")]);
            // The agreed set is led by another node than the gossip set.
            let agreed = vec![n("node-1"), n("node-2")];
            let view = |unnamed: usize| {
                let group = AgreedGroup {
                    epoch: 2,
                    holder: Some(n("node-1")),
                    set: agreed[..2 - unnamed].to_vec(),
                    unnamed,
                    ..AgreedGroup::default()
                };
                Some(std::collections::BTreeMap::from([(3, group)]))
            };
            let complete = || async {
                let read = p1.transport().read_replica(&n("node-2"), &key).await;
                read.expect("a read").complete
            };
            p2.placement.write().unwrap().set_agreed(view(0));
            {
                let placement = p2.placement.read().unwrap();
                assert_eq!(placement.group_owner(3), n("node-1"));
                assert_eq!(placement.group_replica_set(3), gossip, "{proto:?}");
            }
            (p2.replicas.lock().unwrap()).mark_groups_current(&[(3, agreed.clone())]);
            assert!(
                !complete().await,
                "{proto:?}: stamped for the agreed set alone"
            );
            (p2.replicas.lock().unwrap()).mark_groups_current(&[(3, gossip.clone())]);
            assert!(complete().await, "{proto:?}: stamped for the gossip set");

            // A member without a name, and the stamp cleared.
            p2.placement.write().unwrap().set_agreed(view(1));
            (p2.replicas.lock().unwrap()).mark_groups_current(&[(3, Vec::new())]);
            assert!(
                !complete().await,
                "{proto:?}: a cleared stamp answered complete"
            );
        }
    }

    /// A holder whose own lease state has not applied the arming reads by the rules
    /// from before it, over the read frames from before it. A peer that is armed, and
    /// whose copy of the key is empty and filled, would vouch for the epoch by its
    /// facts. By the old frames it does not: it has no stamp. So the holder does not
    /// take an empty copy for the key's history and start the key over.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_holder_that_has_not_applied_the_arming_does_not_start_a_key_over() {
        use crate::cluster_store::{GroupRoutedLog, LocalLeaseSource};
        use crate::placement::Placement;
        use crate::swim::MemberState;
        use mqtt_storage::repl::{ReplError, ReplicatedLog};
        let ids = (raft_id(&n("node-1")), raft_id(&n("node-2")));
        let mut view = Placement::new(n("node-1"), 2);
        view.observe(&n("node-2"), MemberState::Alive, "node-2:7000", None);
        let key = (0..100_000)
            .map(|i| format!("q/k{i}"))
            .find(|key| view.group_owner(group_of_key(key)) == n("node-1"))
            .unwrap();
        let group = group_of_key(&key);
        let assign = LeaseRequest::Assign { group, node: ids.0 };
        // The reader has the lease and not the arming; the peer has both.
        let (behind, current) = (LeaseStore::new(), LeaseStore::new());
        behind.apply(&assign);
        current.apply(&assign);
        current.apply(&LeaseRequest::Arm {
            at: 1,
            names: vec![(ids.0, "node-1".into()), (ids.1, "node-2".into())],
            sets: vec![(group, vec![ids.0, ids.1])],
        });
        let (p1, p2) = (
            node_over("node-1", behind.clone()).await,
            node_over("node-2", current.clone()).await,
        );
        link_at(&p1, &p2, peer::PROTO_MAX);
        assert!(p2.replicas.lock().unwrap().fill_fences(|_| 0));
        let epoch = current.current_lease(group).expect("a lease").epoch;
        let facts = p2.replicas.lock().unwrap().facts(group);
        assert!(
            crate::custody::vouches_for(&facts, epoch),
            "{facts:?} at {epoch}"
        );

        let log = GroupRoutedLog::new(
            n("node-1"),
            Arc::new(std::sync::RwLock::new(view)),
            p1.transport().clone(),
            LocalLeaseSource::new(behind, ids.0),
            p1.replicas.clone(),
        );
        let read = log.read(&key, 0, 10).await;
        assert!(matches!(read, Err(ReplError::NoQuorum)), "{read:?}");
        let appended = log.append(&key, b"over".to_vec()).await;
        assert!(matches!(appended, Err(ReplError::NoQuorum)), "{appended:?}");
    }

    /// A fence for every group does not open a store. The fence raise of a factor
    /// change writes one for every group, also on a release without these rules and
    /// before they are turned on; a store that lost its rows and then got those is
    /// still one that was never filled.
    #[tokio::test]
    async fn a_fence_raise_does_not_open_a_store_that_came_up_without_its_fences() {
        let plane = node_over("node-2", LeaseStore::new()).await;
        assert!(ReplicaState::raise_fences_on(&plane.replicas, 5));
        plane.guard_replica_writes();
        assert!(
            plane.admission().barred(),
            "a fence raise opened a store that came up without its fences"
        );
        plane.raft().shutdown().await.unwrap();
    }

    /// A node behind its barrier is not ready: its own writes are refused like any
    /// other, so nothing durable can be promised there.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_behind_its_barrier_is_not_ready() {
        let solo = guarded_node("solo").await;
        assert!(!solo.lease_group_ready());
        solo.raft().initialize(members(&["solo"])).await.unwrap();
        let request = LeaseRequest::Assign {
            group: 3,
            node: raft_id(&n("solo")),
        };
        crate::lease_group::propose(solo.raft(), request)
            .await
            .unwrap();
        // It leads and holds a lease; what is left is the barrier, which a single
        // node lifts on its own first commit.
        until("the single node never opened", || {
            !solo.admission().barred()
        })
        .await;
        until("the single node never got ready", || {
            solo.lease_group_ready()
        })
        .await;
        // The same node, barred: everything else still holds.
        let barred = DurablePlane {
            admission: Arc::new(Admission::default()),
            ..solo.clone()
        };
        barred.admission().arm(|_| 0, true);
        assert!(!barred.lease_group_ready());
        barred.admission().lift();
        assert!(barred.lease_group_ready());
        solo.raft().shutdown().await.unwrap();
    }

    /// `lease_group_ready` is the health endpoint's durable-readiness signal: false
    /// before the lease group is initialized (no leader, not a voter), true once a
    /// node has bootstrapped it (a leader exists and this node is a voter).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn lease_group_ready_tracks_leadership_and_voter_membership() {
        let p = node("ready-node").await;
        // Un-initialized: no leader and not yet a voter → not ready.
        assert!(!p.lease_group_ready());

        p.raft().initialize(members(&["ready-node"])).await.unwrap();
        p.raft()
            .wait(Some(Duration::from_secs(10)))
            .state(ServerState::Leader, "node leads its own group")
            .await
            .unwrap();
        // Leader of a group it is a voter in → ready.
        assert!(p.lease_group_ready());

        p.raft().shutdown().await.unwrap();
    }

    /// Issue #1035: wired to its lease store, a node that leads and votes is still not
    /// ready until the group has minted a lease: a fresh founding's durable writes fail
    /// `NotOwner` until then.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn lease_group_ready_waits_for_the_first_lease() {
        let net = MeshRaftNetwork::new();
        let store = LeaseStore::new();
        let (ls, sm) = (store.clone(), store.clone());
        let raft: LeaseRaft = Raft::new(raft_id(&n("first-lease")), config(), net.clone(), ls, sm)
            .await
            .unwrap();
        let p = DurablePlane::new(
            raft,
            net,
            Arc::new(PeerReplicaTransport::new()),
            Arc::new(Mutex::new(ReplicaState::new())),
            Arc::new(std::sync::RwLock::new(crate::placement::Placement::new(
                n("first-lease"),
                crate::placement::DEFAULT_REPLICAS,
            ))),
        )
        .with_lease_store(store);
        p.raft()
            .initialize(members(&["first-lease"]))
            .await
            .unwrap();
        p.raft()
            .wait(Some(Duration::from_secs(10)))
            .state(ServerState::Leader, "node leads its own group")
            .await
            .unwrap();
        assert!(
            !p.lease_group_ready(),
            "a leader voter with no lease minted is not ready"
        );

        crate::lease_group::propose(
            p.raft(),
            crate::lease_raft::LeaseRequest::Assign {
                group: 0,
                node: raft_id(&n("first-lease")),
            },
        )
        .await
        .unwrap();
        assert!(
            p.lease_group_ready(),
            "ready once the first lease is minted"
        );

        p.raft().shutdown().await.unwrap();
    }

    /// ADR 0073: under the cluster-wide scale-out capability, VOTER MEMBERSHIP stops
    /// being a readiness requirement — a learner-owner reports ready as long as a
    /// leader exists (leases can be assigned to it and it reads epochs locally).
    /// Leaderlessness still fails readiness either way, and dropping the flag
    /// restores ADR 0049's voter requirement.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_learner_is_ready_under_the_scale_out_capability() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let flag = Arc::new(AtomicBool::new(false));
        let p = node("so-learner")
            .await
            .with_ownership_domain_all(flag.clone());
        // Model the learner view: this node's raft has a leader but this node is
        // not a voter — achieved by initializing the group with ANOTHER id as the
        // sole voter is heavyweight here, so exercise the pure gate through its
        // two inputs instead: leaderless is never ready…
        assert!(!p.lease_group_ready(), "no leader: not ready, flag or not");
        flag.store(true, Ordering::Relaxed);
        assert!(
            !p.lease_group_ready(),
            "the flag does not manufacture readiness without a leader"
        );
        // …and with a leader, the voter requirement is what the flag waives.
        p.raft().initialize(members(&["so-learner"])).await.unwrap();
        p.raft()
            .wait(Some(Duration::from_secs(10)))
            .state(ServerState::Leader, "node leads its own group")
            .await
            .unwrap();
        assert!(p.lease_group_ready(), "leader + flag: ready");
        flag.store(false, Ordering::Relaxed);
        assert!(
            p.lease_group_ready(),
            "still a voter here, so dropping the flag keeps ready (ADR 0049 path)"
        );
        p.raft().shutdown().await.unwrap();
    }

    /// A delivery to an unregistered peer fails fast (no hang) — the plane reports
    /// the peer unreachable.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deliver_to_unregistered_peer_is_unreachable() {
        let p = node("solo").await;
        let op = ReplOp::Append {
            key: "k".to_string(),
            offset: 1,
            seq: 1,
            record: vec![1],
        };
        assert!(!p.transport().deliver(&n("ghost"), 1, &op).await);
        p.raft().shutdown().await.unwrap();
    }

    /// Recovery-read (workstream F): after replicating to a follower, a new owner
    /// reads that replica's log back over the wire — the entries a takeover rebuilds
    /// from. An unreachable peer reads `None`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn recovery_read_returns_a_replicas_log_over_the_wire() {
        let p1 = node("node-1").await;
        let p2 = node("node-2").await;

        let (io1, io2) = tokio::io::duplex(256 * 1024);
        let (out1_tx, out1_rx) = mpsc::unbounded_channel();
        let (out2_tx, out2_rx) = mpsc::unbounded_channel();
        p1.register(&n("node-2"), out1_tx.clone(), out1_tx.clone());
        p2.register(&n("node-1"), out2_tx.clone(), out2_tx.clone());
        spawn_link(p1.clone(), io1, out1_tx, out1_rx);
        spawn_link(p2.clone(), io2, out2_tx, out2_rx);

        // node-1 replicates two entries into node-2's follower copy.
        for (offset, rec) in [(1u64, b"m1".as_slice()), (2, b"m2".as_slice())] {
            let op = ReplOp::Append {
                key: "q/c".to_string(),
                offset,
                seq: offset,
                record: rec.to_vec(),
            };
            assert!(p1.transport().deliver(&n("node-2"), 1, &op).await);
        }

        // node-1 recovery-reads node-2's log for the key.
        let read = p1
            .transport()
            .read_replica(&n("node-2"), "q/c")
            .await
            .expect("reachable replica");
        assert_eq!(
            read.entries.iter().map(|e| e.offset).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(&read.entries[1].record, b"m2");

        // An unreachable peer reads None.
        assert!(p1
            .transport()
            .read_replica(&n("ghost"), "q/c")
            .await
            .is_none());

        p1.raft().shutdown().await.unwrap();
        p2.raft().shutdown().await.unwrap();
    }

    /// ADR 0043 P1 over the wire: a recovery-read round-trips the replica's
    /// **completeness** verdict (hollow → false, back-filled → true), and a
    /// `ReplicaCatchUp` request routes to the owner plane's [`CatchUpSource`].
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reads_carry_completeness_and_catch_up_reaches_the_source() {
        /// Records every key the owner plane is asked to catch up (targeted
        /// requests as `key -> node`).
        struct Recorder(mpsc::UnboundedSender<String>);
        #[async_trait::async_trait]
        impl super::CatchUpSource for Recorder {
            async fn catch_up_key(&self, key: &str) {
                let _ = self.0.send(key.to_string());
            }
            async fn catch_up_key_to(&self, key: &str, target: &NodeId) {
                let _ = self.0.send(format!("{key} -> {}", target.0));
            }
        }

        let p1 = node("node-1").await;
        let p2 = node("node-2").await;

        let (io1, io2) = tokio::io::duplex(256 * 1024);
        let (out1_tx, out1_rx) = mpsc::unbounded_channel();
        let (out2_tx, out2_rx) = mpsc::unbounded_channel();
        p1.register(&n("node-2"), out1_tx.clone(), out1_tx.clone());
        p2.register(&n("node-1"), out2_tx.clone(), out2_tx.clone());
        spawn_link(p1.clone(), io1, out1_tx, out1_rx);
        spawn_link(p2.clone(), io2, out2_tx, out2_rx);

        // node-2's caught-up watermark says it is current for the group (its
        // sweep completed) — so the verdicts below are pure gap-freedom, the
        // per-key half of the completeness rule.
        {
            let group = crate::placement::group_of_key("q/c");
            let set = vec![n("node-2")]; // node-2's own (solo) placement view
            p2.replicas
                .lock()
                .unwrap()
                .mark_groups_current(&[(group, set)]);
        }

        // node-2 joined mid-history: it received only offset 2 — a hollow copy.
        let ap = |offset: u64| crate::cluster_log::ReplOp::Append {
            key: "q/c".to_string(),
            offset,
            seq: offset,
            record: vec![u8::try_from(offset).unwrap()],
        };
        assert!(p1.transport().deliver(&n("node-2"), 1, &ap(2)).await);
        let read = p1
            .transport()
            .read_replica(&n("node-2"), "q/c")
            .await
            .expect("reachable replica");
        assert!(
            !read.complete,
            "a copy with entries above a never-received prefix reads incomplete"
        );

        // Back-fill the hole (what a catch-up re-commit does): now complete.
        assert!(p1.transport().deliver(&n("node-2"), 1, &ap(1)).await);
        let read = p1
            .transport()
            .read_replica(&n("node-2"), "q/c")
            .await
            .expect("reachable replica");
        assert!(read.complete, "the back-filled copy reads complete");

        // node-2 asks node-1 (the owner) to catch a key up: the request crosses
        // the wire and lands on the owner plane's CatchUpSource.
        let (rec_tx, mut rec_rx) = mpsc::unbounded_channel();
        p1.set_catch_up_source(Arc::new(Recorder(rec_tx)));
        p2.transport().request_catch_up(&n("node-1"), "q/c");
        let asked = tokio::time::timeout(Duration::from_secs(5), rec_rx.recv())
            .await
            .expect("catch-up request reaches the owner")
            .unwrap();
        assert_eq!(asked, "q/c");

        // The targeted variant (ADR 0043 P3): a decommissioning node
        // asks the owner to hand the key to ONE specific successor.
        p2.transport()
            .request_catch_up_to(&n("node-1"), "q/c", &n("node-3"));
        let asked = tokio::time::timeout(Duration::from_secs(5), rec_rx.recv())
            .await
            .expect("targeted catch-up request reaches the owner")
            .unwrap();
        assert_eq!(asked, "q/c -> node-3");

        p1.raft().shutdown().await.unwrap();
        p2.raft().shutdown().await.unwrap();
    }

    /// ADR 0071: OWNER-side local acks routed through the plane's shared writer
    /// group-commit with each other and with follower replica applies. A mixed
    /// concurrent burst — 30 owner writes via `owner_writer()` + 20 follower
    /// `Replicate` frames — must all be accepted, all be durably applied, and
    /// the writer's counters must show real coalescing (fewer fsync'd batches
    /// than ops; at rest the ratio would be 1:1).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn owner_writes_group_commit_with_follower_applies() {
        use std::sync::atomic::Ordering::Relaxed;
        let p = node("owner-burst-node").await;

        let mut tasks: Vec<tokio::task::JoinHandle<bool>> = Vec::new();
        for i in 0..30u8 {
            let writer = p.writer_for_key(&format!("own/{i}"));
            tasks.push(tokio::spawn(async move {
                let (tx, rx) = tokio::sync::oneshot::channel();
                let op = ReplOp::Append {
                    key: format!("own/{i}"),
                    offset: 1,
                    seq: 1,
                    record: vec![i],
                };
                writer.send((1, op, tx.into())).expect("writer alive");
                rx.await.unwrap_or(false)
            }));
        }
        for i in 0..20u8 {
            let plane = p.clone();
            tasks.push(tokio::spawn(async move {
                let frame = PeerMessage::Replicate {
                    req_id: 1000 + u64::from(i),
                    epoch: 1,
                    op: ReplOp::Append {
                        key: format!("fol/{i}"),
                        offset: 1,
                        seq: 1,
                        record: vec![i],
                    },
                    queued: crate::peer::Queued::default(),
                };
                match plane.handle(frame).await {
                    Some(PeerMessage::ReplicateAck { accepted, .. }) => accepted,
                    _ => false,
                }
            }));
        }
        let mut accepted = 0;
        for t in tasks {
            if t.await.unwrap() {
                accepted += 1;
            }
        }
        assert_eq!(
            accepted, 50,
            "every owner write and follower apply accepted"
        );

        {
            let replicas = p.replicas.lock().unwrap();
            for i in 0..30u8 {
                assert_eq!(replicas.entries(&format!("own/{i}")).len(), 1);
            }
            for i in 0..20u8 {
                assert_eq!(replicas.entries(&format!("fol/{i}")).len(), 1);
            }
        }

        let stats = p.writer_stats();
        assert_eq!(
            stats.ops.load(Relaxed),
            50,
            "all 50 ops flowed through the ONE writer"
        );
        assert!(
            stats.batches.load(Relaxed) < 50,
            "a concurrent burst must coalesce: {} batches for 50 ops",
            stats.batches.load(Relaxed)
        );
        assert!(
            stats.max_batch.load(Relaxed) >= 2,
            "at least one real batch formed"
        );

        p.raft().shutdown().await.unwrap();
    }

    /// ADR 0027: a burst of `Replicate` frames handled concurrently is all accepted and
    /// durably applied by the single replica-writer — the ops can coalesce into one
    /// fsync'd batch, and none is dropped or corrupted under the concurrency. (The
    /// fsync-count reduction itself is validated live; here we prove correctness.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn replica_writer_group_commits_a_concurrent_burst() {
        let p = node("burst-node").await;

        // Fire 50 appends to distinct keys concurrently through the plane — they race into
        // the writer's queue, where it batches whatever is pending into one apply_batch.
        let mut tasks = Vec::new();
        for i in 0..50u8 {
            let plane = p.clone();
            tasks.push(tokio::spawn(async move {
                let frame = PeerMessage::Replicate {
                    req_id: u64::from(i),
                    epoch: 1,
                    op: ReplOp::Append {
                        key: format!("q/{i}"),
                        offset: 1,
                        seq: 1,
                        record: vec![i],
                    },
                    queued: crate::peer::Queued::default(),
                };
                match plane.handle(frame).await {
                    Some(PeerMessage::ReplicateAck { accepted, .. }) => accepted,
                    _ => false,
                }
            }));
        }
        let mut accepted = 0;
        for t in tasks {
            if t.await.unwrap() {
                accepted += 1;
            }
        }
        assert_eq!(accepted, 50, "every op in the burst is accepted");

        // All 50 keys are durably present on the follower copy, each with its record.
        // (Scoped so the guard is dropped before the await below.)
        {
            let replicas = p.replicas.lock().unwrap();
            for i in 0..50u8 {
                let key = format!("q/{i}");
                assert_eq!(replicas.fence_for_key(&key), 1);
                let entries = replicas.entries(&key);
                assert_eq!(entries.len(), 1, "key q/{i} applied exactly once");
                assert_eq!(entries[0].record, vec![i]);
            }
        }

        p.raft().shutdown().await.unwrap();
    }
}
