//! The durable cluster session store: assembling lease → epoch → per-group
//! `ClusterLog` → `ReplicatedSessionStore`
//! ([ADR 0007](../../../docs/adr/0007-durable-store-integration.md) §1/§3,
//! workstream E step 4e).
//!
//! A [`ReplicatedSessionStore`](mqtt_storage::logged::ReplicatedSessionStore) runs
//! over a single [`ReplicatedLog`], but every *group* has its own
//! [`ClusterLog`](crate::cluster_log::ClusterLog) — a different epoch and replica
//! set. [`GroupRoutedLog`] bridges the two: it implements `ReplicatedLog` and routes
//! each key to its **group's** `ClusterLog`, building that log lazily the first time
//! the group is touched (acquiring the group's ownership lease then). Wrap it in a
//! `ReplicatedSessionStore` and the result is a durable, consensus-backed
//! `SessionStore` — the headline ADR 0001 guarantee, assembled.
//!
//! - **group routing**: a key `q/<client>` / `m/<client>` → `group_of(client)` →
//!   that group's `ClusterLog`. All of one client's keys (and all clients in a
//!   group) share one log, one lease, one replica set.
//! - **lazy lease acquisition**: on first touch of an owned group, the
//!   [`LeaseSource`] yields the group's epoch; the `ClusterLog` is built at that
//!   epoch over the group's replica set and cached. A key whose group this node does
//!   **not** own returns [`ReplError::NotOwner`] — the session should have been
//!   relocated to the owner ([ADR 0005](0005-session-affinity.md)).
//! - **the lease is abstracted** ([`LeaseSource`]) so this layer is exercised
//!   without standing up the consensus group; the openraft-backed source is wired in
//!   at step 4f.

mod agreed;
mod carry;
mod carry_task;
mod grant;
mod takeover;
pub use agreed::{first_unread, Said};
#[cfg(test)]
pub(crate) use carry::{carried_key, encode_carried};
pub use carry::{read_carried, read_filled, seals_for, Carried, Carry, CopyReport, Report};
pub use carry_task::run_carry;
pub use grant::{chain_after, grant_from_view, AgreedGrant, ChainSet, LeaseGrant};

use crate::cluster_log::{
    merge_replica_logs_tagged, ClusterLog, EpochEntry, Quorum, Refused, ReplicaState,
    ReplicaTransport,
};
use crate::lease::{Epoch, OwnershipLease};
use crate::lease_raft::{GroupId, RaftNodeId, ReplicationRecord};
use crate::lease_store::LeaseStore;
use crate::placement::{group_of_key, Placement, NUM_GROUPS};
use crate::NodeId;
use async_trait::async_trait;
use mqtt_storage::repl::{DurabilityTier, LogEntry, PendingAppend, ReplError, ReplicatedLog};
use mqtt_storage::Offset;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, RwLock};

/// Yields the current ownership-lease epoch for a group this node holds, and
/// [`ReplError::NotOwner`] for one it does not hold by the lease state.
///
/// A store asks it after placement has named this node the group's owner, so the
/// source establishes/refreshes the lease (via the consensus group, step 4f) and
/// returns its epoch. One exception: a store that reads agreed sets asks an
/// [armed](Self::armed) source first, for every group it touches, and then the
/// source is what says whose the group is. Abstracted so the store layer is
/// testable without the lease group.
#[async_trait]
pub trait LeaseSource: Send + Sync {
    /// The current lease epoch for `group`, which this node holds.
    ///
    /// # Errors
    /// [`ReplError`] if the lease cannot be acquired (no quorum / not owner).
    async fn epoch_for(&self, group: GroupId) -> Result<Epoch, ReplError>;

    /// [`epoch_for`](Self::epoch_for) together with the replication record read
    /// from the same lease state (ADR 0080 §4), so a log built at an epoch minted
    /// by a factor change always counts acks by that change's joint rule. `None`
    /// for the record means the source has none (test sources): the placement's
    /// adopted factor applies.
    ///
    /// # Errors
    /// As [`epoch_for`](Self::epoch_for).
    async fn lease_for(
        &self,
        group: GroupId,
    ) -> Result<(Epoch, Option<ReplicationRecord>), ReplError> {
        Ok((self.epoch_for(group).await?, None))
    }

    /// The group's lease as the store takes it: what [`lease_for`](Self::lease_for)
    /// gives, and with it the group's agreed replica set and chain when the lease
    /// state holds them (ADR 0094 D2 rule 1), all read from ONE lease state. The
    /// default is a source without agreed sets.
    ///
    /// # Errors
    /// As [`epoch_for`](Self::epoch_for).
    async fn grant_for(&self, group: GroupId) -> Result<LeaseGrant, ReplError> {
        let (epoch, replication) = self.lease_for(group).await?;
        Ok(LeaseGrant {
            epoch,
            replication,
            agreed: None,
        })
    }

    /// Whether the lease state this source reads holds agreed replica sets
    /// (ADR 0094). It then says who holds a group, and a store that reads agreed sets
    /// asks it before it asks placement, which follows gossip. The default is a
    /// source without agreed sets.
    fn armed(&self) -> bool {
        false
    }

    /// What the lease state this source reads says of this node in `group`
    /// ([`LeaseMap::naming`](crate::lease_raft::LeaseMap::naming)): what the custody
    /// rules judge the node's own copy by (ADR 0094 D4). A takeover whose own copy
    /// did not take the fence asks it, to say why. The default is a source that does
    /// not say.
    fn naming(&self, _group: GroupId) -> Option<crate::lease_raft::Naming> {
        None
    }

    /// This node's hold of `group` under agreed sets, as the source has it now and
    /// without waiting ([`LeaseMap::held`](crate::lease_raft::LeaseMap::held)): what
    /// the task that carries this node's groups picks them by, and what tells the
    /// catch-up sweep that a carry is pending. The default is a source that holds
    /// nothing under agreed sets: nothing is carried over it, and nothing pends.
    fn held(&self, _group: GroupId) -> Option<crate::lease_raft::Held> {
        None
    }
}

/// The production [`LeaseSource`]: reads the group's lease epoch from this node's
/// own replicated [`LeaseStore`].
///
/// Per ADR 0007, leases are **leader-driven**: the lease-group leader assigns each
/// group's lease to the group's placement owner (the lease state machine mints the
/// epoch). That assignment replicates to every node, so the owner reads its epoch
/// straight from its applied `LeaseStore` — no app-level forwarding of a write to
/// the leader. A group whose lease has not (yet) been assigned to this node returns
/// [`ReplError::NotOwner`] (the caller serves it ephemerally until the leader
/// assigns it — ADR 0005 degrade-don't-refuse).
#[derive(Debug, Clone)]
pub struct LocalLeaseSource {
    store: LeaseStore,
    local: RaftNodeId,
    /// The grants made of an agreed set, by group, each with the version of the lease
    /// state it was made from. Such a grant holds the group's set and chain by name,
    /// and is asked for at every durable operation: it is made once for a version.
    kept: Arc<Mutex<BTreeMap<GroupId, (crate::lease_raft::LeaseVersion, LeaseGrant)>>>,
    /// Whether the store over this source asks an armed state before it asks
    /// placement ([`asked_first`](Self::asked_first)).
    asked_first: bool,
}

impl LocalLeaseSource {
    /// A source reading `store` (this node's lease map) for leases held by `local`.
    #[must_use]
    pub fn new(store: LeaseStore, local: RaftNodeId) -> Self {
        Self {
            store,
            local,
            kept: Arc::default(),
            asked_first: false,
        }
    }

    /// Say that the store over this source reads agreed sets, and so asks an armed
    /// lease state for a group's holder before it asks placement. An armed state
    /// that names another node is then the ordinary answer for most groups, and is
    /// not logged as a split between the ring and the lease. A store that asks
    /// placement first keeps that line.
    #[must_use]
    pub fn asked_first(mut self, on: bool) -> Self {
        self.asked_first = on;
        self
    }
}

#[async_trait]
impl LeaseSource for LocalLeaseSource {
    async fn epoch_for(&self, group: GroupId) -> Result<Epoch, ReplError> {
        self.lease_for(group).await.map(|(epoch, _)| epoch)
    }

    async fn lease_for(
        &self,
        group: GroupId,
    ) -> Result<(Epoch, Option<ReplicationRecord>), ReplError> {
        // The lease, the record and whether the state is armed, from ONE applied state.
        let view = self.store.lease_view(group);
        match &view.lease {
            // The lease is ours, and its epoch counts over an agreed set (ADR 0094 D2).
            // A store forms its sets from gossip until it reads agreed ones: it must
            // not pair this epoch with such a set. `NoQuorum`, not `NotOwner`: a scan
            // takes the second for a key that another node will show it.
            Some(rec) if rec.holder == self.local && view.armed_at.is_some() => {
                tracing::debug!(
                    group,
                    local = self.local,
                    lease_epoch = rec.epoch,
                    "the group's lease counts over an agreed replica set, which this \
                     store does not read"
                );
                Err(ReplError::NoQuorum)
            }
            // The lease is assigned to us — return the epoch we hold it at.
            Some(rec) if rec.holder == self.local => Ok((rec.epoch, Some(view.replication))),
            // Assigned to another node, or not yet assigned: we cannot write durably.
            // This path is only reached AFTER `owns_group` passed (the placement ring
            // says this node owns the group), so a refusal here is the ring/lease split
            // (2026-07-20 post-mortem). Expected only transiently during convergence;
            // debug-logs who actually holds it (or that it is unassigned).
            current => {
                tracing::debug!(
                    group,
                    local = self.local,
                    lease_holder = ?current.as_ref().map(|r| r.holder),
                    lease_epoch = ?current.as_ref().map(|r| r.epoch),
                    "lease store refuses group epoch to its placement-ring owner"
                );
                Err(ReplError::NotOwner)
            }
        }
    }

    async fn grant_for(&self, group: GroupId) -> Result<LeaseGrant, ReplError> {
        // The grant made of this very version of the lease state, if one is kept.
        // Only a grant over an agreed set is: the others hold two numbers, and a
        // state that is not armed is read as it always was, under one lock.
        let mut kept_grant = None;
        // An armed state that gives the group to another node, or to none: answered
        // from the lease alone. A store that asks an armed state first asks for every
        // group it touches, and the group's set, chain and names are not copied to
        // tell it that the group is not this node's.
        // The closure is asked for an armed state only: an unarmed one comes back as
        // a view, and its "not this node's" is logged below as it always was.
        let mut others = None;
        let (version, view) = self.store.lease_view_unless(group, |version| {
            if version.0.is_none_or(|lease| lease.holder != self.local) {
                others = Some(version.0);
                return true;
            }
            let kept = lock_or_recover(&self.kept);
            let found = kept.get(&group).filter(|(at, _)| at == version);
            kept_grant = found.map(|(_, grant)| grant.clone());
            kept_grant.is_some()
        });
        // The same line `lease_for` logs: who the lease state names, when it is not
        // this node (the ring/lease split of the 2026-07-20 post-mortem).
        let split = |lease: Option<crate::lease_raft::LeaseRecord>| {
            tracing::debug!(
                group,
                local = self.local,
                lease_holder = ?lease.as_ref().map(|r| r.holder),
                lease_epoch = ?lease.as_ref().map(|r| r.epoch),
                "lease store refuses group epoch to its placement-ring owner"
            );
        };
        if let Some(lease) = others {
            lock_or_recover(&self.kept).remove(&group);
            // Asked before placement, that the state names another node is no split.
            if !self.asked_first {
                split(lease);
            }
            return Err(ReplError::NotOwner);
        }
        let Some(view) = view else {
            // No view comes back otherwise only where the closure found a kept grant.
            return kept_grant.ok_or(ReplError::NoQuorum);
        };
        let grant = grant_from_view(&view, self.local);
        if matches!(grant, Err(ReplError::NotOwner)) {
            split(view.lease);
        }
        if version.2.is_some() {
            let mut kept = lock_or_recover(&self.kept);
            match &grant {
                Ok(made) if made.agreed.is_some() => {
                    kept.insert(group, (version, made.clone()));
                }
                _ => {
                    kept.remove(&group);
                }
            }
        }
        grant
    }

    fn armed(&self) -> bool {
        self.store.is_armed()
    }

    fn naming(&self, group: GroupId) -> Option<crate::lease_raft::Naming> {
        Some(self.store.naming(group, self.local))
    }

    fn held(&self, group: GroupId) -> Option<crate::lease_raft::Held> {
        self.store.held(group, self.local)
    }
}

/// Why the store did not serve a key or a group: the error its caller gets, and the
/// name of the rule that refused. Inside the store the name travels with the error,
/// for a caller that has to say why it waits ([`GroupRoutedLog::carry_group`]). At the
/// store's edge it becomes the error alone, which says no more than it ever did.
#[derive(Debug)]
pub(crate) struct NotServed {
    /// What the store's caller is answered.
    pub(crate) error: ReplError,
    /// The rule that refused: a [`RecoveryRefusal`]'s name, or the error's own.
    pub(crate) why: &'static str,
}

impl From<NotServed> for ReplError {
    fn from(refused: NotServed) -> Self {
        refused.error
    }
}

impl From<ReplError> for NotServed {
    fn from(error: ReplError) -> Self {
        let why = match &error {
            ReplError::NotOwner => "not-owner",
            ReplError::NoQuorum => "no-quorum",
            ReplError::UnderReplicated { .. } => "under-replicated",
            ReplError::Backend(_) => "backend",
        };
        Self { error, why }
    }
}

/// What becomes of a record a log did not take. A log that was closed hands it back for
/// the group's present log. One whose key was removed under a chain that is not sealed
/// first puts the mark that removal left on a write quorum
/// ([`ClusterLog::count_start`]), and the record is handed in again.
///
/// # Errors
/// [`ReplError::NoQuorum`]: the mark could not be counted on a log that is still the
/// group's, and the key gets no offset. A log that was replaced while it counted is
/// not the one to count on, whatever made its count fall short: the record goes to
/// the present one, which read the mark when it read the key and judges anew.
async fn taken_back<T: ReplicaTransport + Clone + 'static>(
    log: &ClusterLog<T>,
    key: &str,
    refused: Refused,
) -> Result<Vec<u8>, ReplError> {
    match refused {
        Refused::Closed(record) => Ok(record),
        Refused::StartNotCounted(record) => match log.count_start(key).await {
            Err(_) if log.is_closed() => Ok(record),
            counted => counted.map(|()| record),
        },
    }
}

/// The members of the earlier sets in `grant`'s chain that its present set does not
/// name. None for a lease without an agreed set, and for a sealed chain.
fn earlier_members(grant: &LeaseGrant) -> Vec<NodeId> {
    let Some(agreed) = grant.agreed.as_deref() else {
        return Vec::new();
    };
    let earlier: BTreeSet<&NodeId> = (agreed.chain.iter())
        .flat_map(|entry| entry.set.iter().flatten())
        .filter(|node| !agreed.set.contains(node))
        .collect();
    earlier.into_iter().cloned().collect()
}

/// A group's cached `ClusterLog` together with the keys already recovered against
/// it. The recovery markers live **with** the log so that rebuilding the log on an
/// epoch change (below) atomically resets recovery for the whole group — every key
/// must re-recover against the new lease's replica set, not trust a marker set under
/// the old epoch.
struct GroupEntry<T: ReplicaTransport> {
    log: Arc<ClusterLog<T>>,
    recovered: Mutex<BTreeSet<String>>,
    /// The replica set the log was built over. A membership change that moves the
    /// group's replicas (ADR 0043 P1) rebuilds the entry so appends and re-commits
    /// fan out to the **current** set — a cached log pinned to the old set would
    /// never deliver to a joiner, leaving it hollow forever.
    replica_set: Vec<NodeId>,
    /// The joint prefix the log counts acks by while a replication-factor change
    /// is open (ADR 0080 §4); opening or closing a change rebuilds the entry.
    joint_prefix: Option<usize>,
    /// Whether the set is one the lease state agreed on (ADR 0094). A disarming keeps
    /// the epoch, and the set gossip then gives can be the very same nodes: the log
    /// is still another one, counted and recovered by the other rules.
    armed: bool,
    /// The fence round of this log, when it is over an agreed set (ADR 0094 D4).
    round: takeover::Round,
    /// The logs this one replaced that still had appends under way. Before a key is
    /// recovered here, each of them settles it ([`ClusterLog::settle`]); one with
    /// nothing under way any more is let go of.
    replaced: Mutex<Vec<Arc<ClusterLog<T>>>>,
    /// Every key the group's copies listed has been taken over by this log once
    /// ([`GroupRoutedLog::carry_group`]). A store that was lost never comes to vouch
    /// for the epoch it was filled at, so without this it would be filled again at
    /// every call. And a carry whose record could not be written would list the
    /// earlier sets again, whose members it no longer needs and may no longer reach.
    taken_over: std::sync::atomic::AtomicBool,
}

/// How long a key's recovery on a group's new log waits for the appends that the log
/// it replaced still has under way for that key. They resolve as soon as their
/// replicas answer or their links drop, so this is seldom waited out; an append whose
/// replica neither answers nor drops is refused after it.
const REPLACED_LOG_SETTLES: std::time::Duration = std::time::Duration::from_secs(2);

/// How many removals a store has on their way at once to one member of groups'
/// earlier sets (ADR 0094 D4). Each is sent from a task of its own and nobody reads
/// its answer; with the member gone it lives for the link's timeout. Counted by
/// member, so that one that is gone takes no place from another.
const EARLIER_REMOVALS_AT_ONCE: usize = 64;

/// Lock `m`, also after a thread panicked while holding it.
fn lock_or_recover<V>(m: &Mutex<V>) -> std::sync::MutexGuard<'_, V> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

type RecoveryGates = Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>;

/// A touch's exclusive turn at recovering one key. Dropping it releases the turn
/// and forgets the key's gate once no other touch is waiting on it.
struct RecoveryTurn<'a> {
    gates: &'a RecoveryGates,
    key: &'a str,
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl<'a> RecoveryTurn<'a> {
    async fn take(gates: &'a RecoveryGates, key: &'a str) -> Self {
        let gate = gates
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(key.to_string())
            .or_default()
            .clone();
        Self {
            gates,
            key,
            guard: Some(gate.lock_owned().await),
        }
    }
}

impl Drop for RecoveryTurn<'_> {
    fn drop(&mut self) {
        let mut gates = self
            .gates
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        drop(self.guard.take());
        // Every waiter holds a clone, so a lone reference is the map's own.
        if gates
            .get(self.key)
            .is_some_and(|g| Arc::strong_count(g) == 1)
        {
            gates.remove(self.key);
        }
    }
}

/// A [`ReplicatedLog`] that routes each key to its placement group's
/// [`ClusterLog`], building (and caching) that log lazily on first touch,
/// **recovering** each key from a quorum of replicas the first time it is served
/// after a takeover (workstream F), and **rebuilding** the cached log when the
/// group's lease epoch advances (ownership lost and regained — the stale log would
/// self-fence forever).
pub struct GroupRoutedLog<S: LeaseSource, T: ReplicaTransport + Clone + 'static> {
    local: NodeId,
    placement: Arc<RwLock<Placement>>,
    transport: T,
    leases: S,
    /// This node's own follower copy of the session logs (shared with the
    /// `DurablePlane`). On takeover this node was a replica, so its committed copy of
    /// a key lives here — it is one of the quorum reads recovery merges.
    local_replicas: Arc<Mutex<ReplicaState>>,
    /// Per-group cached log + recovery markers, built lazily and rebuilt when the
    /// lease epoch advances. Cached so a group's offset state is stable across calls.
    groups: Mutex<BTreeMap<GroupId, Arc<GroupEntry<T>>>>,
    /// One recovery at a time per key (see [`RecoveryTurn`]), across group-entry
    /// rebuilds too: a key appears here only while a touch is recovering it.
    recovering: RecoveryGates,
    /// The durable-write serializers (ADR 0071), one per store shard (ADR 0076
    /// T2). Each group's `ClusterLog` is handed the sender for ITS OWN shard, so
    /// owner local acks group-commit with each other (and with the follower's
    /// replica applies) on that shard instead of paying one fsync each — and
    /// different shards commit at the same time.
    owner_writer:
        Option<Arc<Vec<tokio::sync::mpsc::UnboundedSender<crate::cluster_log::DurableWrite>>>>,
    /// Whether each group's log re-commits with the top entry by itself first
    /// ([`ClusterLog::with_top_alone`]).
    top_alone: bool,
    /// Whether this store reads agreed replica sets (ADR 0094): builds a group's log
    /// over the set its lease grants. Without it a grant that carries a set is
    /// refused.
    agreed_sets: bool,
    /// The places for removals on their way to each member of an earlier set
    /// ([`EARLIER_REMOVALS_AT_ONCE`]).
    earlier_removals: Arc<Mutex<HashMap<NodeId, Arc<tokio::sync::Semaphore>>>>,
    /// How many removals were not sent to a member of an earlier set, because it had
    /// its share on their way; and when that was last warned about.
    removals_not_sent: std::sync::atomic::AtomicU64,
    removals_not_sent_warned: Mutex<Option<std::time::Instant>>,
    /// When each `(group, refusal)` was last warned about (issue #1049), so a key
    /// whose recovery keeps refusing is named at WARN once a minute, not on every
    /// retry.
    refusals_warned: Mutex<HashMap<(GroupId, RecoveryRefusal), std::time::Instant>>,
    /// What the last carry asked for of each group did or found
    /// ([`carry_group`](Self::carry_group)).
    carries: Mutex<BTreeMap<GroupId, carry::Kept>>,
    /// Whether the task that carries this store's groups runs
    /// ([`run_carry`]). Without it no carry is pending, and the catch-up sweep heals
    /// as it does without agreed sets.
    carry_task: std::sync::atomic::AtomicBool,
    /// Per group, whose turn it is to carry it: one carry of a group at a time.
    carry_turns: Vec<tokio::sync::Mutex<()>>,
    /// Per group, whose turn it is with the group's [floor](floor_key): to raise it, or
    /// to start a topic above it. Were the floor raised in between, a second write to
    /// the topic would start it again above the first and drop that one.
    floor_turns: Vec<tokio::sync::Mutex<()>>,
}

/// Why a key's recovery refused (issue #1049). Every one of these is answered
/// [`ReplError::NoQuorum`] — the error's meaning is unchanged: recovery is not safe
/// now, retry later. The distinction exists for the log only, so that a key that
/// stays unrecoverable says WHICH invariant refuses it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum RecoveryRefusal {
    /// Fewer replicas of the set answered than the quorum rule needs.
    BelowQuorum,
    /// Every copy that answered was hollow, and the durable roster to sweep instead
    /// is not known yet.
    RosterUnknown,
    /// Every copy was hollow, and the roster has members this node cannot observe.
    RosterUnobservable,
    /// Every copy was hollow, and the roster is from before this node joined.
    RosterStale,
    /// Every copy was hollow, and a roster member outside the set did not answer.
    RosterMemberSilent,
    /// Every copy was hollow, the full sweep answered, and the union has a gap.
    UnionGap,
    /// The recovered history could not be re-committed to a write quorum.
    RecommitShort,
    /// The lease counts over an agreed replica set (ADR 0094), and this store was not
    /// built to read one.
    AgreedSetsOff,
    /// The agreed set the lease grants is not one this node can lead a log over.
    SetUnusable,
    /// This node's own copy did not take the fence at the group's epoch (ADR 0094 D4):
    /// it has taken a later one, it could not store it, or it holds rows from before
    /// the node was named and is being emptied first.
    OwnCopyRefused,
    /// This node's own copy holds rows from before the node was named for the group,
    /// and the group's entry from before the arming is not sealed: the copy can be
    /// neither emptied nor written (ADR 0094 D4, choice 12). The group is refused
    /// whole until an earlier holder's record is sealed, or the lease goes to
    /// another holder.
    OwnCopyHeld,
    /// This node's own copy has not been given its fences from the lease state yet
    /// (ADR 0094 D5), and so cannot say what an earlier life of the node took.
    OwnCopyUnfilled,
    /// This node held the group at this epoch before, in an earlier life, and what it
    /// acknowledged then cannot be read: its own copy does not vouch, and not every
    /// other member of the set answered.
    OwnEpochUnread,
    /// An earlier epoch of the group that is not sealed could not be read from enough
    /// of its set (ADR 0094 D4).
    ChainUnread,
}

impl RecoveryRefusal {
    fn as_str(self) -> &'static str {
        match self {
            Self::BelowQuorum => "below-quorum",
            Self::RosterUnknown => "all-hollow-roster-unknown",
            Self::RosterUnobservable => "all-hollow-roster-unobservable",
            Self::RosterStale => "all-hollow-roster-stale",
            Self::RosterMemberSilent => "all-hollow-roster-member-silent",
            Self::UnionGap => "all-hollow-union-gap",
            Self::RecommitShort => "recommit-short",
            Self::AgreedSetsOff => "agreed-sets-off",
            Self::SetUnusable => "agreed-set-unusable",
            Self::OwnCopyRefused => "own-copy-refused-fence",
            Self::OwnCopyHeld => "own-copy-held",
            Self::OwnCopyUnfilled => "own-copy-not-filled",
            Self::OwnEpochUnread => "own-epoch-unread",
            Self::ChainUnread => "chain-unread",
        }
    }
}

/// The kind prefix of a [floor key](floor_key).
const FLOOR_PREFIX: &str = "f/";

/// The kind prefix of a retained topic's key (`mqtt_storage::retained_log`), whose
/// offsets are half of the token that orders the topic's values.
const RETAINED_PREFIX: &str = "r/";

/// Floors are raised in steps of this, so that letting go of many topics writes few of
/// them. Offsets are 64 bits wide: a topic cleared and let go of once a second uses up
/// its share in five hundred million years.
const FLOOR_STEP: Offset = 1024;

/// The key of `group`'s **floor**: the offset below which nothing in the group may start
/// (ADR 0037 §4). A [retired](ReplicatedLog::retire) key leaves no record of how far its
/// offsets got, so the group remembers one number for all of them, and a topic with no
/// record starts above it.
///
/// `f/` and the smallest decimal number that hashes into the group, so that it is a key
/// like any other of the group: recovered, handed over and replicated with the rest.
/// Part of the stored format.
///
/// 1.3.0 carries the key along and does not heed it. As the owner of a topic that starts
/// above a floor it can lose the topic's value: it lets go of a clear with one message
/// that a member can miss, starts the topic at offset 1 again, and a recovery that reads
/// the member's old copy drops what lies below the mark there. It has that problem
/// without floors too, until the topic has been written as often as before; with one,
/// that is a thousand times or more. So no floor is raised while a member is known to be
/// older ([`peer::PROTO_RETAINED_FLOORS`](crate::peer::PROTO_RETAINED_FLOORS)).
pub(crate) fn floor_key(group: GroupId) -> &'static str {
    static KEYS: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
    let keys = KEYS.get_or_init(|| {
        let mut keys = BTreeMap::new();
        let mut slots = (0u64..).map(|n| format!("{FLOOR_PREFIX}{n}"));
        while (keys.len() as u64) < NUM_GROUPS {
            if let Some(key) = slots.next() {
                keys.entry(group_of_key(&key)).or_insert(key);
            }
        }
        keys.into_values().collect()
    });
    &keys[usize::try_from(group % NUM_GROUPS).unwrap_or(0)]
}

/// How often one `(group, refusal)` is warned about.
const REFUSAL_WARN_EVERY: std::time::Duration = std::time::Duration::from_mins(1);

impl<S: LeaseSource, T: ReplicaTransport + Clone + 'static> std::fmt::Debug
    for GroupRoutedLog<S, T>
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GroupRoutedLog")
            .field("local", &self.local)
            .finish_non_exhaustive()
    }
}

impl<S: LeaseSource, T: ReplicaTransport + Clone + 'static> GroupRoutedLog<S, T> {
    /// Build a group-routed log for `local`, resolving ownership/replica-sets from
    /// `placement`, replicating over `transport`, acquiring leases from `leases`, and
    /// recovering from `local_replicas` + peer reads on takeover.
    #[must_use]
    pub fn new(
        local: NodeId,
        placement: Arc<RwLock<Placement>>,
        transport: T,
        leases: S,
        local_replicas: Arc<Mutex<ReplicaState>>,
    ) -> Self {
        Self {
            local,
            placement,
            transport,
            leases,
            local_replicas,
            groups: Mutex::new(BTreeMap::new()),
            recovering: Mutex::new(HashMap::new()),
            owner_writer: None,
            top_alone: false,
            agreed_sets: false,
            earlier_removals: Arc::default(),
            removals_not_sent: std::sync::atomic::AtomicU64::new(0),
            removals_not_sent_warned: Mutex::new(None),
            refusals_warned: Mutex::new(HashMap::new()),
            carries: Mutex::new(BTreeMap::new()),
            carry_task: std::sync::atomic::AtomicBool::new(false),
            carry_turns: (0..NUM_GROUPS)
                .map(|_| tokio::sync::Mutex::default())
                .collect(),
            floor_turns: (0..NUM_GROUPS)
                .map(|_| tokio::sync::Mutex::default())
                .collect(),
        }
    }

    fn floor_turn(&self, group: GroupId) -> &tokio::sync::Mutex<()> {
        &self.floor_turns[usize::try_from(group % NUM_GROUPS).unwrap_or(0)]
    }

    /// `group`'s floor, `0` if it never let go of anything. The record is the number,
    /// big-endian; anything a later release adds after it is not read.
    async fn floor(&self, group: GroupId) -> Result<Offset, ReplError> {
        let key = floor_key(group).to_string();
        let log = self.log_for_key(&key, false).await?;
        let Some(last) = log.read(&key, 0, usize::MAX).await?.pop() else {
            return Ok(0);
        };
        last.record
            .first_chunk()
            .map(|n| Offset::from_be_bytes(*n))
            .ok_or_else(|| ReplError::Backend(format!("{key} does not hold a floor")))
    }

    /// Make `group`'s floor at least `least`. A quorum has it when this returns.
    async fn raise_floor(&self, group: GroupId, least: Offset) -> Result<(), ReplError> {
        let _turn = self.floor_turn(group).lock().await;
        if self.floor(group).await? >= least {
            return Ok(());
        }
        let floor = least.div_ceil(FLOOR_STEP).saturating_mul(FLOOR_STEP);
        let key = floor_key(group).to_string();
        let log = self.log_for_key(&key, true).await?;
        let offset = log.append(&key, floor.to_be_bytes().to_vec()).await?;
        // The key holds its last value, as a retained topic's does.
        log.truncate(&key, offset - 1).await
    }

    /// Hand `record` to `key`'s log. Every append comes through here: a retained topic
    /// without a record starts above its group's floor, and a log that was replaced
    /// between being looked up and taking the record hands it back for the new one.
    async fn submit(
        &self,
        key: &String,
        mut record: Vec<u8>,
        tier: DurabilityTier,
    ) -> Result<PendingAppend, ReplError> {
        // `gate_write_floor = true`: the min-replicas write floor (issues #167, #239) is
        // applied inside `log_for_key`, against the replica set the returned log is built
        // over and under the same placement-lock acquisition — see the note there for why
        // a separate pre-check here was a race. It gates EVERY tier: `Local` weakens what
        // the ack waits for, not which replica sets may accept writes (ADR 0072; the
        // write floor is an operator safety rail, not a latency knob).
        loop {
            let log = self.log_for_key(key, true).await?;
            if key.starts_with(RETAINED_PREFIX) && log.live_range(key).await?.is_none() {
                break;
            }
            match log.submit_open(key, record, tier).await {
                Ok(pending) => return Ok(pending),
                Err(refused) => record = taken_back(&log, key, refused).await?,
            }
        }
        let group = group_of_key(key);
        let _turn = self.floor_turn(group).lock().await;
        let floor = self.floor(group).await?;
        // Each of these waits for other nodes, and the group's log is replaced when its
        // replica set or lease changes. The offset has to come from the one in use, or
        // the next write would be given the same one.
        loop {
            let log = self.log_for_key(key, true).await?;
            log.start_above(key, floor).await?;
            // The offset is given out when this returns; only the wait is left.
            match log.submit_open(key, record, tier).await {
                Ok(pending) => return Ok(pending),
                Err(refused) => record = taken_back(&log, key, refused).await?,
            }
        }
    }

    /// Refuse `key`'s recovery for `why` (issue #1049): `NoQuorum`, as always, and a
    /// log line that names the group and the invariant — at WARN at most once a
    /// minute per group and reason, at DEBUG otherwise. A transient refusal during
    /// churn therefore costs one WARN; one that never clears keeps saying why.
    fn refuse(&self, key: &str, why: RecoveryRefusal, detail: &str) -> NotServed {
        let group = group_of_key(key);
        let now = std::time::Instant::now();
        let warn = {
            let mut warned = self
                .refusals_warned
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match warned.get(&(group, why)) {
                Some(at) if now.duration_since(*at) < REFUSAL_WARN_EVERY => false,
                _ => {
                    warned.insert((group, why), now);
                    true
                }
            }
        };
        if warn {
            tracing::warn!(
                key,
                group,
                refusal = why.as_str(),
                detail,
                "durable key recovery refused (NoQuorum); it is retried on the next touch"
            );
        } else {
            tracing::debug!(
                key,
                group,
                refusal = why.as_str(),
                detail,
                "durable key recovery refused (NoQuorum)"
            );
        }
        NotServed {
            error: ReplError::NoQuorum,
            why: why.as_str(),
        }
    }

    /// Route every group's owner-side local acks through the node-wide
    /// durable-write serializer (ADR 0071) — see [`ClusterLog::with_owner_writer`].
    #[must_use]
    pub fn with_owner_writer(
        mut self,
        writers: Arc<Vec<tokio::sync::mpsc::UnboundedSender<crate::cluster_log::DurableWrite>>>,
    ) -> Self {
        self.owner_writer = Some(writers);
        self
    }

    /// Re-commit with the top entry by itself first ([`ClusterLog::with_top_alone`]):
    /// for a cluster whose copies follow ADR 0094 D5.
    #[must_use]
    pub fn with_top_alone(mut self, on: bool) -> Self {
        self.top_alone = on;
        self
    }

    /// Read agreed replica sets (ADR 0094 D2 rule 1): where the lease source grants a
    /// group with its set, build the group's log over that set and not over the one
    /// gossip gives this node. A store without this refuses such a grant.
    ///
    /// For a node whose copies are guarded (ADR 0094 D5), and only there. What a
    /// holder reads of its own epoch after a restart goes by whether its own copy was
    /// fenced at that epoch already, and a store that lost its rows shows a fence
    /// there only once D5's fill has given it one. The takeover checks it: a copy
    /// that has not been filled is refused. A log built over an agreed set counts a
    /// write only with this node's own copy
    /// ([`ClusterLog::with_holder_copy`](crate::cluster_log::ClusterLog::with_holder_copy)).
    #[must_use]
    pub fn with_agreed_sets(mut self, on: bool) -> Self {
        self.agreed_sets = on;
        self
    }

    /// The writer that owns `group`'s shard (ADR 0076 T2).
    fn writer_for(
        &self,
        group: GroupId,
    ) -> Option<tokio::sync::mpsc::UnboundedSender<crate::cluster_log::DurableWrite>> {
        let writers = self.owner_writer.as_ref()?;
        let shard = crate::cluster_log::shard_of_group(group, writers.len());
        writers.get(shard).or_else(|| writers.first()).cloned()
    }

    fn cache(&self) -> std::sync::MutexGuard<'_, BTreeMap<GroupId, Arc<GroupEntry<T>>>> {
        self.groups
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The entry of `key`'s `group` for a touch: the lease as its source grants it,
    /// the replica set the log is built over, and the group's entry at that epoch and
    /// set, built if it is not there. What [`log_for_key`](Self::log_for_key) does
    /// before it comes to the key itself.
    ///
    /// Who holds the group: a store that reads agreed sets asks an armed lease state
    /// first ([`armed_grant`](Self::armed_grant)), and placement not at all. In every
    /// other case placement is asked first and then the lease, as it always was.
    async fn entry_of(
        &self,
        key: &str,
        group: GroupId,
        gate_write_floor: bool,
    ) -> Result<(Arc<GroupEntry<T>>, LeaseGrant, Vec<NodeId>), NotServed> {
        let grant = if let Some(grant) = self.armed_grant(key, group).await? {
            grant
        } else {
            // Resolve ownership + replica set without holding a lock across an await.
            //
            // The owner is resolved ONCE and reused: it gates ownership here and names the
            // ring owner in the cold diagnostic below. It used to be resolved three times per
            // durable message (`owns_group`, again inside `group_replica_set`, and again as
            // the diagnostic's `ring_owner`), each able to fall back to an O(N) HRW pass.
            // `owner != *placement.local()` was `!placement.owns_group(group)`, minus the
            // redundant resolution; the owner asked here is the one gossip gives
            // (`gossip_owner`), which `owns_group` no longer is where placement holds
            // a copy of the agreed sets.
            //
            // The voter/member snapshots the diagnostic wants are NOT taken here: they are
            // two N-element `Vec<NodeId>` clones read only inside the rare `Err(e)` arm, so
            // on the success path they were ~2N `String` allocations per message, allocated
            // and immediately dropped. They are taken in that arm instead.
            let ring_owner = {
                let placement = self
                    .placement
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // By the rules from before agreed sets, also where placement holds a
                // copy of some: this is the path of a lease without one.
                let ring_owner = placement.gossip_owner(group);
                if ring_owner != *placement.local() {
                    return Err(ReplError::NotOwner.into());
                }
                ring_owner
            };

            // Read the group's current lease epoch on every call. A higher epoch than the
            // cached log's means ownership was lost and regained: the cached log writes at
            // the old epoch and would be fenced by followers forever, so it must be rebuilt
            // (and the group's keys re-recovered) against the new lease. The replication
            // record comes from the same lease state (ADR 0080 §4): the epochs a factor
            // change mints are only ever seen together with its joint rule.
            self.lease_of(key, group, &ring_owner).await?
        };
        // ADR 0094: the lease's epoch counts over the set the lease state names. This
        // store forms a group's set from gossip, so it serves no such lease.
        if grant.agreed.is_some() && !self.agreed_sets {
            return Err(self.refuse(
                key,
                RecoveryRefusal::AgreedSetsOff,
                "the lease counts over an agreed replica set, which this store does not read",
            ));
        }
        // A log is built over a set its holder leads, and this node is the holder.
        // The lease state holds no other; a source that hands one out is not counted
        // over, since a node named twice would be counted twice.
        if let Some(agreed) = grant.agreed.as_deref() {
            let distinct: BTreeSet<&NodeId> = agreed.set.iter().collect();
            if agreed.set.first() != Some(&self.local) || distinct.len() != agreed.set.len() {
                return Err(self.refuse(
                    key,
                    RecoveryRefusal::SetUnusable,
                    "the agreed set does not begin with this node, or names a node twice",
                ));
            }
        }
        let epoch = grant.epoch;
        let (replica_set, joint_prefix) = self.replica_set_for(group, &grant, gate_write_floor)?;

        // Get-or-(re)build the group entry at the current epoch **and replica set**.
        // A replica-set change rebuilds (and re-recovers, which re-commits to the
        // new set — ADR 0043 P1) even under an unchanged lease. Resolve to an owned
        // `Arc` and drop the guard before any await (the guard is not `Send`).
        let armed = grant.agreed.is_some();
        let entry = self.group_entry(group, epoch, &replica_set, joint_prefix, armed);
        Ok((entry, grant, replica_set))
    }

    /// The group's lease from an armed lease state, for a store that reads agreed
    /// sets (ADR 0094 D2): the state says who holds the group, and what gossip makes
    /// of it is not asked. A holder gossip has buried, or does not name yet, serves
    /// its group; a node gossip names and the lease state does not answers as for a
    /// group another node holds, which a scan takes for a clean skip.
    ///
    /// `None` when the source is not armed, or the store does not read agreed sets,
    /// or the grant carries no agreed set because a disarming fell in between: then
    /// the rules from before apply, placement first.
    async fn armed_grant(
        &self,
        key: &str,
        group: GroupId,
    ) -> Result<Option<LeaseGrant>, NotServed> {
        if !(self.agreed_sets && self.leases.armed()) {
            return Ok(None);
        }
        match self.leases.grant_for(group).await {
            Ok(grant) if grant.agreed.is_some() => Ok(Some(grant)),
            Ok(_) => Ok(None),
            // The lease state gives this node the group over a set the store cannot
            // use: a member it has no name for.
            Err(ReplError::NoQuorum) => Err(self.refuse(
                key,
                RecoveryRefusal::SetUnusable,
                "the lease state grants this node the group over a set the store cannot use",
            )),
            Err(e) => Err(e.into()),
        }
    }

    /// The `ClusterLog` for `key`'s group, built and recovered lazily. Errors with
    /// [`ReplError::NotOwner`] if this node does not own the group, or
    /// [`ReplError::NoQuorum`] if recovery cannot reach a quorum of replicas.
    ///
    /// `gate_write_floor` applies the min-replicas write floor (issues #167, #239) to the
    /// replica set this call resolves — set only by [`ReplicatedLog::append`], the one
    /// operation that makes a NEW durability promise. It lives here, rather than in
    /// `append`, so the floor is judged against the very set the returned `ClusterLog` is
    /// built over, read under a SINGLE placement-lock acquisition: checking the floor
    /// under one guard and rebuilding the set under another let a membership shrink land
    /// between them and commit the append over the smaller set anyway.
    async fn log_for_key(
        &self,
        key: &str,
        gate_write_floor: bool,
    ) -> Result<Arc<ClusterLog<T>>, ReplError> {
        let found = self.log_and_grant(key, gate_write_floor).await;
        Ok(found?.0)
    }

    /// [`log_for_key`](Self::log_for_key), with the lease the log was found under:
    /// for a caller that goes by the group's chain.
    async fn log_and_grant(
        &self,
        key: &str,
        gate_write_floor: bool,
    ) -> Result<(Arc<ClusterLog<T>>, LeaseGrant), NotServed> {
        // Keys carry a 2-byte kind prefix (`q/`/`m/`/`r/`) ahead of the placement key.
        let group = group_of_key(key);
        let (entry, grant, replica_set) = self.entry_of(key, group, gate_write_floor).await?;

        // Recover this key once per epoch: a new owner was a replica, so the committed
        // log lives in the replica set (its own copy + peers). Seeding it lets the
        // recovered queue replay (a fresh session simply recovers to empty). The marker
        // lives in the entry, so an epoch rebuild above resets it for the group.
        //
        // Two touches must never recover the same key at once. The re-commit retags
        // the owner's own copy entry by entry, and while it went from the lowest offset
        // up a second recovery reading it midway saw `[1@E.1, 2@old, ..]`, merged that
        // down to offset 1 (a tag regression reads as a stale tail), and whichever
        // touch seeded first won: a short seed let the next append overwrite acked
        // entries. It goes from the top down now (ADR 0094 D8) and a copy read midway
        // merges whole, but one recovery still must not read while another writes, and
        // a log this one replaced is settled once. So recovery takes the key's turn
        // and re-checks the marker under it.
        let recovered = |entry: &GroupEntry<T>| {
            entry
                .recovered
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains(key)
        };
        if recovered(&entry) {
            return Ok((entry.log.clone(), grant));
        }
        let _turn = RecoveryTurn::take(&self.recovering, key).await;
        if !recovered(&entry) {
            self.recover_into(key, group, &entry, &grant, &replica_set)
                .await?;
        }
        Ok((entry.log.clone(), grant))
    }

    /// Recover `key` into `entry`'s log, under the key's recovery turn: settle what the
    /// replaced logs have under way for it, read it from the copies, re-commit what
    /// was read at this epoch, seed the log and set the key's marker. An error leaves
    /// the marker unset, and the next touch tries again.
    async fn recover_into(
        &self,
        key: &str,
        group: GroupId,
        entry: &GroupEntry<T>,
        grant: &LeaseGrant,
        replica_set: &[NodeId],
    ) -> Result<(), NotServed> {
        // What the logs this one replaced still have under way for the key
        // resolves first, or is refused: this read has to find every append they
        // acknowledge (ADR 0094 D8).
        let replaced = lock_or_recover(&entry.replaced).clone();
        for old in &replaced {
            old.settle(key, REPLACED_LOG_SETTLES).await;
        }
        lock_or_recover(&entry.replaced).retain(|old| old.busy());
        // Under an agreed set the key is read from the sets the lease state names, each
        // fenced first (ADR 0094 D4). Else from the log's own set, as it always was.
        let (recovered, floor, reads_high) = match grant.agreed.as_deref() {
            Some(agreed) => self.take_over_key(key, group, entry, agreed).await?,
            None => {
                self.recover_key(key, replica_set, entry.log.quorum_rule())
                    .await?
            }
        };
        // Re-commit the recovered base to a write quorum at the new epoch
        // BEFORE serving or appending (ADR 0042 T6, exhibit ②): a merge can
        // adopt a single-replica orphan, and building on it un-replicated lets
        // the next takeover gap out the acked tail above it. A NoQuorum here
        // leaves the recovery marker unset, so the next touch retries. The
        // floor keeps the offset space above every merged copy's durable
        // truncation watermark (the exhibit's second face: an empty merge
        // must not restart a truncated queue's offsets at 1).
        //
        // The highest seq this epoch has already used for the key, in ANY read,
        // including a tail the merge dropped (#634). Under a new epoch that no copy
        // has seen there is none.
        let seq_floor = reads_high
            .filter(|(e, _)| *e == grant.epoch)
            .map_or(0, |(_, s)| s);
        // Under an agreed set the truncation mark is re-committed too: a holder may come
        // back by its own copy alone, and that copy has to hold the mark. And the
        // entries are numbered above that seq: an earlier try of this takeover may have
        // merged other copies, and its tags are on the copies it reached.
        let recommitted = if grant.agreed.is_some() {
            (entry.log)
                .recommit_with_floor(key, &recovered, floor, seq_floor)
                .await
        } else {
            entry.log.recommit_tagged(key, &recovered).await
        };
        let recovered = match recommitted {
            Ok(r) => r,
            Err(ReplError::NoQuorum) => {
                return Err(self.refuse(
                    key,
                    RecoveryRefusal::RecommitShort,
                    "the recovered history could not be re-committed to a write quorum",
                ));
            }
            Err(e) => return Err(e.into()),
        };
        // Continue above every seq this epoch has already used for the key. Under a
        // new epoch nothing qualifies and the counter continues from the re-commit
        // as before; under the same epoch (a replica-set rebuild) this is what
        // keeps the next append from being stamped below tags already on disk.
        entry.log.seed_key(key, recovered, floor, seq_floor).await;
        entry
            .recovered
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key.to_string());
        Ok(())
    }

    /// The replica set a log for `group` is built over under `grant`, with the joint
    /// prefix it counts by, read under one placement guard: the agreed set when the
    /// grant carries one (ADR 0094 D2 rule 1), else the set gossip gives this node at
    /// the width the grant's replication record says. With `gate_write_floor`, a set
    /// below the min-replicas floor is refused.
    fn replica_set_for(
        &self,
        group: GroupId,
        grant: &LeaseGrant,
        gate_write_floor: bool,
    ) -> Result<(Vec<NodeId>, Option<usize>), ReplError> {
        let replication = grant.replication;
        let placement = self
            .placement
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Ownership may have moved while the lease was read; the log is only
        // ever built over a set this node leads. Under an agreed set the lease state
        // has said that already, with the set, and gossip's owner is not asked.
        if grant.agreed.is_none() && placement.gossip_owner(group) != *placement.local() {
            return Err(ReplError::NotOwner);
        }
        let (replica_set, joint_prefix) = if let Some(agreed) = grant.agreed.as_deref() {
            // ADR 0094 D2 rule 1: the set is the one the lease state names for
            // this epoch, whatever gossip shows this node. No factor change is
            // ever open in a lease state that holds agreed sets.
            debug_assert!(
                replication.is_none_or(|record| record.change.is_none()),
                "a factor change is open in a lease state that holds agreed sets"
            );
            (agreed.set.clone(), None)
        } else {
            // The set's width and joint prefix follow the record read WITH the
            // epoch; a source without one (test harnesses) follows the placement's
            // factor.
            let (width, joint_prefix) = match replication {
                Some(record) => match record.change {
                    Some(change) => (
                        usize::from(change.joint_width()),
                        Some(usize::from(change.prefix_width())),
                    ),
                    None => (usize::from(record.effective()), None),
                },
                None => (placement.desired_replicas(), placement.joint_prefix()),
            };
            // Memoized inside `Placement` on its ring version (at the adopted
            // factor, which the record's width equals outside the tick a change
            // lands in), so the O(N log N) HRW pass this used to run on every
            // message is paid once per topology change. Still read under THIS
            // guard (see the doc above) so the floor below is judged against the
            // very set the returned `ClusterLog` is built over.
            let replica_set = placement.group_replica_set_of_width(group, width);
            let joint_prefix = joint_prefix.filter(|p| *p < replica_set.len());
            (replica_set, joint_prefix)
        };
        // The min-replicas write floor (issues #167, #239): replica sets truncate to
        // min(R, members), so a shrinking cluster silently commits new durability
        // promises on fewer copies than the operator configured — down to
        // quorum-of-1. Below the resolved floor, REFUSE instead: transient like
        // NoQuorum (capacity returning lifts it), and gating only NEW promises —
        // reads, acked-driven truncation and removal come through here with
        // `gate_write_floor = false`, so the node degrades to serving what it already
        // promised rather than dying. A resolved floor of 1 = no refusal: a lone node
        // stays healthy when alone.
        if gate_write_floor {
            let floor = placement.min_replicas();
            if floor > 1 && replica_set.len() < floor {
                return Err(ReplError::UnderReplicated {
                    actual: replica_set.len(),
                    floor,
                });
            }
        }
        Ok((replica_set, joint_prefix))
    }

    /// The group's cached entry at `epoch`, `replica_set` and `joint_prefix`, armed or
    /// not, rebuilt (with its recovery markers reset) when any of them moved.
    fn group_entry(
        &self,
        group: GroupId,
        epoch: Epoch,
        replica_set: &[NodeId],
        joint_prefix: Option<usize>,
        armed: bool,
    ) -> Arc<GroupEntry<T>> {
        let mut cache = self.cache();
        if let Some(entry) = cache.get(&group).filter(|entry| {
            entry.log.epoch() == epoch
                && entry.replica_set == replica_set
                && entry.joint_prefix == joint_prefix
                && entry.armed == armed
        }) {
            return entry.clone();
        }
        // The log this one replaces gives out no offset from here on (ADR 0094 D8),
        // and what it has under way for a key is settled before the new one recovers
        // that key. The new log's tags start above the old one's: a write of the old
        // log that is still on its way to a copy would otherwise replace, under an
        // equal tag, what the new one wrote at that offset.
        let (seq_base, replaced) = match cache.get(&group) {
            Some(old) => {
                let seq_base = old.log.close();
                let mut replaced = lock_or_recover(&old.replaced).clone();
                replaced.push(old.log.clone());
                replaced.retain(|log| log.busy());
                (seq_base, replaced)
            }
            None => (0, Vec::new()),
        };
        let lease = OwnershipLease {
            holder: self.local.clone(),
            epoch,
        };
        let mut log = ClusterLog::new(
            self.local.clone(),
            lease,
            replica_set,
            self.transport.clone(),
        )
        .with_seq_base(seq_base)
        .with_top_alone(self.top_alone)
        // A log over an agreed set counts a write only with this node's own copy,
        // and sends no follower a write that copy did not take (ADR 0094 D2): the
        // takeover reads the holder's copy alone on the strength of it.
        .with_holder_copy(armed);
        if let Some(prefix) = joint_prefix {
            log = log.with_joint_prefix(replica_set, prefix);
        }
        let entry = Arc::new(GroupEntry {
            log: Arc::new(
                log
                    // The owner's self-ack is durable (ADR 0042 T8): it
                    // counts toward quorum only once the op is applied to
                    // this node's own replica copy — the same copy its
                    // recovery reads consult after a restart. With a
                    // writer attached (ADR 0071) those applies
                    // group-commit through the shared serializer.
                    .with_local_store(self.local_replicas.clone())
                    .maybe_owner_writer(self.writer_for(group)),
            ),
            recovered: Mutex::new(BTreeSet::new()),
            taken_over: std::sync::atomic::AtomicBool::new(false),
            replica_set: replica_set.to_vec(),
            joint_prefix,
            armed,
            round: takeover::Round::default(),
            replaced: Mutex::new(replaced),
        });
        cache.insert(group, entry.clone());
        entry
    }

    /// How many removals were not sent to a member of an earlier set because that
    /// member already had its share on their way. Until the group is sealed, a later
    /// takeover can read such a key back from that member.
    #[must_use]
    pub fn removals_not_sent(&self) -> u64 {
        self.removals_not_sent
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Count a removal that `member` was not sent, and say so once a minute.
    fn note_removal_not_sent(&self, key: &str, member: &NodeId) {
        let so_far = self
            .removals_not_sent
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        let now = std::time::Instant::now();
        let warn = {
            let mut warned = lock_or_recover(&self.removals_not_sent_warned);
            let due = warned.is_none_or(|at| now.duration_since(at) >= REFUSAL_WARN_EVERY);
            if due {
                *warned = Some(now);
            }
            due
        };
        if warn {
            tracing::warn!(
                for_example = key,
                member = %member.0,
                so_far,
                "removals are not sent to a member of a group's earlier sets, which has too \
                 many on their way; until the group is sealed such a key can come back from it"
            );
        }
    }

    /// The named members of the group's earlier sets that are not in its present one,
    /// by the lease as it is granted now (ADR 0094 D1: the chain). None where the
    /// store does not read agreed sets, the lease is not over one, or it is not this
    /// node's.
    async fn chain_members(&self, group: GroupId) -> Vec<NodeId> {
        if !self.agreed_sets {
            return Vec::new();
        }
        let grant = match self.leases.grant_for(group).await {
            Ok(grant) => grant,
            Err(e) => {
                // The lease moved, or could not be read, since the caller got its
                // log: the members of earlier sets are not reached by this call.
                tracing::debug!(group, error = ?e, "no lease to name the group's earlier sets by");
                return Vec::new();
            }
        };
        earlier_members(&grant)
    }

    /// The group's lease as its source grants it (see [`LeaseSource::grant_for`]), with
    /// the ownership-split diagnostic on a refusal.
    async fn lease_of(
        &self,
        key: &str,
        group: GroupId,
        ring_owner: &NodeId,
    ) -> Result<LeaseGrant, NotServed> {
        match self.leases.grant_for(group).await {
            Ok(grant) => Ok(grant),
            // The lease state gives this node the group and the store cannot use what
            // it gives: an armed lease whose set has a member it cannot name. That is
            // a refusal with its reason, not a split between the ring and the lease.
            Err(ReplError::NoQuorum) => Err(self.refuse(
                key,
                RecoveryRefusal::SetUnusable,
                "the lease state grants this node the group over a set the store cannot use",
            )),
            // This node OWNS the group by the placement ring (it passed `owns_group`
            // above) yet the lease store refuses the epoch — the ring and the
            // lease-assigner disagree about who holds `group`. Steady-state this must not
            // happen; it is expected only transiently while a fresh node's gossip/lease
            // views converge. A persistent occurrence is the 2026-07-20 durable-ownership
            // split — kept as a debug signal for that class.
            Err(e) => {
                // The ownership snapshot for diagnostics (DIAG 0047-T5): the voter set and
                // the eligible members this node sees, so a split between the placement
                // ring (routing) and the lease store (commit) is visible. Read HERE — the
                // rare path — under a fresh read guard rather than on every durable
                // message; the log's content is unchanged. A membership change between the
                // two acquisitions can only make this snapshot fresher than the routing
                // decision above, which is all a diagnostic wants.
                let (diag_voters, diag_members) = {
                    let placement = self
                        .placement
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    (placement.voter_ids(), placement.members())
                };
                tracing::debug!(
                    key,
                    group,
                    local = %self.local.0,
                    ring_owner = %ring_owner.0,
                    voters = ?diag_voters.iter().map(|n| &n.0).collect::<Vec<_>>(),
                    members = ?diag_members.iter().map(|n| &n.0).collect::<Vec<_>>(),
                    error = ?e,
                    "durable ownership split: placement ring owns this group but the lease store refuses its epoch"
                );
                Err(e.into())
            }
        }
    }

    /// Recover `key`'s committed log by reading the replica set: this node's own
    /// follower copy plus the reachable peers'. The reads stop once the copies that
    /// vouch for the key's history form a quorum by themselves (ADR 0043 §1, issue
    /// #1218); a copy vouches when it is **complete**, gap-free and caught up for this
    /// set. Errors with [`ReplError::NoQuorum`] if fewer than a quorum of replicas
    /// answer (recovery is unsafe — a committed entry might live only on an unread
    /// replica). A quorum of answers in which no copy is complete (ADR 0043 P1) falls
    /// back to the roster sweep (#390): a quorum assembled entirely from hollow
    /// joiners — replicas that entered the set mid-history and hold entries above a
    /// hole — could silently truncate the history none of them received. When every
    /// replica has answered and the complete copies still fall short of a quorum, the
    /// merge rests on the complete copies there are. A replica whose link is up but
    /// which never answers has answered only when its read times out (the transport's
    /// RPC timeout, 5 s by default), so it holds such a read that long.
    async fn recover_key(
        &self,
        key: &str,
        replica_set: &[NodeId],
        quorum: &Quorum,
    ) -> Result<(Vec<EpochEntry>, Offset, Option<(Epoch, u64)>), NotServed> {
        // Reads are counted by position in the ordered set, so a joint rule (ADR
        // 0080 §4) can ask for a majority of the prefix as well as of the whole.
        let position = |node: &NodeId| replica_set.iter().position(|n| n == node);
        let mut read_from: Vec<usize> = Vec::new();
        // The positions whose copy vouches for the key's history: the only ones the
        // quorum counts (ADR 0043 §1). Counting every answer let a joiner that leads
        // the group make up the quorum with its own empty copy and ONE complete copy,
        // and a complete copy can still lack a committed write: a replica that missed
        // the write but applied the truncate after it is gap-free and empty. A resume
        // then answered session present 0 while another replica held the session
        // (issue #1218).
        let mut vouching: Vec<usize> = Vec::new();
        let enough = |vouching: &[usize]| quorum.met_by(vouching.iter().copied());
        let group = group_of_key(key);
        // Local copy first (sync; the guard is dropped before any await). Each read
        // carries the replica's truncation low-water so the merge cannot resurrect an
        // already-acked prefix from a stale replica (ADR 0018 §3b).
        read_from.extend(position(&self.local));
        let mut reads = vec![{
            let r = self
                .local_replicas
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            crate::cluster_log::ReplicaRead {
                watermark: r.watermark(key),
                // Our own copy anchors the merge only if it is gap-free AND we are
                // stamped current for the group's replica set (ADR 0043 P1): an
                // owner that is itself a fresh joiner must not treat its empty
                // copy as authority that the key has no history.
                complete: r.complete(key) && r.group_current(group, replica_set),
                entries: r.epoch_entries(key),
            }
        }];
        if reads[0].complete {
            vouching.extend(position(&self.local));
        }
        // Read peers **concurrently** (like the append fan-out) and stop as soon as
        // the copies that vouch form a quorum, so a slow or just-died replica's RPC
        // timeout does not serialize recovery when such a quorum is reachable from
        // faster replicas. A quorum of vouching copies is also a quorum of answers
        // with a complete copy among them, so the reads never stop before that
        // weaker rule would have stopped them.
        if !enough(&vouching) {
            let mut inflight = tokio::task::JoinSet::new();
            for (i, replica) in replica_set.iter().enumerate() {
                if *replica == self.local {
                    continue;
                }
                let transport = self.transport.clone();
                let replica = replica.clone();
                let key = key.to_string();
                inflight.spawn(async move { (i, transport.read_replica(&replica, &key).await) });
            }
            while !enough(&vouching) {
                match inflight.join_next().await {
                    Some(Ok((i, Some(read)))) => {
                        if read.complete {
                            vouching.push(i);
                        }
                        reads.push(read);
                        read_from.push(i);
                    }
                    // A replica that did not respond (or a join error): keep waiting.
                    Some(Ok((_, None)) | Err(_)) => {}
                    None => break, // every replica reported; not enough
                }
            }
        }
        if !quorum.met_by(read_from.iter().copied()) {
            let detail = format!(
                "{} of {} replicas answered: {:?}",
                read_from.len(),
                replica_set.len(),
                replica_set.iter().map(|n| &n.0).collect::<Vec<_>>()
            );
            return Err(self.refuse(key, RecoveryRefusal::BelowQuorum, &detail));
        }
        if !reads.iter().any(|r| r.complete) {
            // Issue #390 — the grow hand-off race: a quorum of the CURRENT set
            // responded but every copy is hollow (fresh joiners), because the
            // lease moved onto data-less newcomers before the old owner's eager
            // hand-off re-committed the history. The history still exists — on
            // roster members OUTSIDE the current set — and reads cannot violate
            // epoch fencing, so recover it by reading, not by letting a stale
            // owner write. The fallback is deliberately stricter than the fast
            // path: EVERY known roster member must answer (a full sweep — only
            // when nothing is left unread can no committed entry be silently
            // missing from the union), the roster must have no unobservable
            // members, and the merged UNION must be gap-free (a union gap after
            // a full sweep is genuine loss, which must refuse, never truncate).
            return self.recover_key_from_roster(key, replica_set, reads).await;
        }
        // The floor: the highest truncation low-water across the reads. The merge
        // applies it to the entries; the caller also needs it to keep the key's
        // offset space above it (ADR 0042 T6).
        let floor = reads.iter().map(|r| r.watermark).max().unwrap_or(0);
        Ok((
            merge_replica_logs_tagged(&reads),
            floor,
            highest_tag(&reads),
        ))
    }

    /// The issue #390 fallback of [`recover_key`](Self::recover_key): the full-roster
    /// sweep. See the call site for the safety argument; the invariants enforced here:
    ///
    /// 1. the durable roster is fully known (an unobservable member might hold
    ///    history — refuse) and current: it names this node. A node that has not
    ///    caught up the lease log yet holds the membership from before it joined,
    ///    empty on a fresh node; sweeping that reads nobody and would serve an
    ///    empty union as the key's whole history (#755) — refuse. A member of the
    ///    SET missing from the roster is no reason to refuse: set members are read
    ///    as the set, and a node the lease group dropped while it was dead is
    ///    re-admitted a moment after gossip sees it alive again, the window a
    ///    recovery of its groups falls in (#758);
    /// 2. EVERY roster member outside the current set answers the read (one silent
    ///    member could hold the only copy of a committed entry — refuse);
    /// 3. the merged union is gap-free: no read may hold an entry above what the
    ///    merge served (a swallowed tail after a full sweep is genuine loss — refuse,
    ///    fail closed, exactly like `NoQuorum` always has).
    async fn recover_key_from_roster(
        &self,
        key: &str,
        replica_set: &[NodeId],
        mut reads: Vec<crate::cluster_log::ReplicaRead>,
    ) -> Result<(Vec<EpochEntry>, Offset, Option<(Epoch, u64)>), NotServed> {
        let Some((known, unknown)) = self
            .placement
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .durable_roster()
            .cloned()
        else {
            // Roster not known yet: cannot sweep.
            return Err(self.refuse(
                key,
                RecoveryRefusal::RosterUnknown,
                "every copy of the replica set is hollow and the durable roster is not known",
            ));
        };
        if unknown > 0 {
            // An unobservable member might hold history.
            let detail = format!(
                "every copy of the replica set is hollow and {unknown} roster member(s) \
                 cannot be observed"
            );
            return Err(self.refuse(key, RecoveryRefusal::RosterUnobservable, &detail));
        }
        if !known.contains(&self.local) {
            // A roster from before we joined: stale.
            return Err(self.refuse(
                key,
                RecoveryRefusal::RosterStale,
                "every copy of the replica set is hollow and the durable roster does not \
                 name this node",
            ));
        }
        let extras: Vec<NodeId> = known
            .iter()
            .filter(|n| **n != self.local && !replica_set.contains(n))
            .cloned()
            .collect();
        let mut inflight = tokio::task::JoinSet::new();
        for member in &extras {
            let transport = self.transport.clone();
            let member = member.clone();
            let key = key.to_string();
            inflight.spawn(async move { transport.read_replica(&member, &key).await });
        }
        let mut answered = 0usize;
        while let Some(res) = inflight.join_next().await {
            // A member that did not answer breaks the full-sweep guarantee.
            if let Ok(Some(read)) = res {
                answered += 1;
                reads.push(read);
            }
        }
        if answered < extras.len() {
            let detail = format!(
                "every copy of the replica set is hollow and {} of {} roster member(s) \
                 outside it did not answer",
                extras.len() - answered,
                extras.len()
            );
            return Err(self.refuse(key, RecoveryRefusal::RosterMemberSilent, &detail));
        }
        let floor = reads.iter().map(|r| r.watermark).max().unwrap_or(0);
        let merged = merge_replica_logs_tagged(&reads);
        // Union gap check: the merge stops at a gap; anything any read holds above
        // the served prefix would then be silently truncated. After a full sweep
        // that is genuine loss — refuse.
        let served_high = floor + merged.len() as Offset;
        let holds_above = reads
            .iter()
            .flat_map(|r| r.entries.iter())
            .any(|e| e.offset > served_high);
        if holds_above {
            let detail = format!(
                "every copy of the replica set is hollow and the full roster sweep's union \
                 has a gap above offset {served_high}"
            );
            return Err(self.refuse(key, RecoveryRefusal::UnionGap, &detail));
        }
        tracing::info!(
            key,
            swept = extras.len(),
            recovered = merged.len(),
            "recovery fell back to a full roster sweep (issue #390): the current \
             replica set was all-hollow; history recovered read-only from former \
             holders and will re-commit at this owner's epoch"
        );
        let high = highest_tag(&reads);
        Ok((merged, floor, high))
    }
}

/// The highest `(epoch, seq)` held by ANY read entry, dropped tails included — the
/// floor a same-epoch recovery's next append must clear (issue #634).
fn highest_tag(reads: &[crate::cluster_log::ReplicaRead]) -> Option<(Epoch, u64)> {
    reads
        .iter()
        .flat_map(|r| r.entries.iter())
        .map(|e| (e.epoch, e.seq))
        .max()
}

#[async_trait]
impl<S: LeaseSource, T: ReplicaTransport + Clone + 'static> crate::durable_plane::CatchUpSource
    for GroupRoutedLog<S, T>
{
    async fn catch_up_key(&self, key: &str) {
        // Route to the key's group log — which recovers the key (quorum read +
        // re-commit) on first touch per epoch/replica-set as usual — then re-spread
        // its committed log to the CURRENT replica set (ADR 0043 P1). Idempotent:
        // same offsets, same bytes, fenced at this owner's epoch; a follower that
        // already holds an entry just re-applies it. Best-effort — the requesting
        // replica's sweep retries while its copy stays hollow.
        let log = match self.log_for_key(key, false).await {
            Ok(log) => log,
            Err(e) => {
                tracing::debug!(key, error = ?e, "catch-up: cannot route/recover key; requester will retry");
                return;
            }
        };
        // At each entry's existing tag (#634): a lower same-epoch re-tag would be
        // dropped as stale where the entry exists and would plant a dip where it
        // does not — the back-filled copy's own log would then cut at the dip.
        let entries = log.committed_entries_tagged(key).await;
        if let Err(e) = log.recommit_tagged(key, &entries).await {
            tracing::debug!(key, error = ?e, "catch-up: re-commit fell short of quorum; requester will retry");
            return;
        }
        // Fan the truncation low-water too (best-effort, like every truncate): a
        // back-filled copy whose entries start above offset 1 is gap-free only
        // once its own watermark records the acked-away prefix.
        let floor = log.committed_floor(key).await;
        if floor > 0 {
            let _ = log.truncate(&key.to_string(), floor).await;
        }
    }

    fn carry_pending(&self, group: GroupId) -> bool {
        GroupRoutedLog::carry_pending(self, group)
    }

    async fn catch_up_key_to(&self, key: &str, target: &NodeId) {
        // Route (recovering on first touch as usual), then hand the committed
        // log to the ONE requested node — the decommission drain's targeted
        // re-commit (ADR 0043 P3). Best-effort: the drain verifies and re-asks.
        let log = match self.log_for_key(key, false).await {
            Ok(log) => log,
            Err(e) => {
                tracing::debug!(key, error = ?e, "targeted catch-up: cannot route/recover key; drain will retry");
                return;
            }
        };
        // Over an agreed set (ADR 0094) a copy is handed only to a member of the set
        // this log leads. A node outside it would hold the key at this epoch with no
        // fence, stamp or seal of the group accounting for the copy; whoever asked
        // went by a set the lease state does not name.
        //
        // The entry is the one `log_for_key` just kept for this log: a log over an
        // agreed set has one, and without one the group is not armed here. It is read
        // and let go before the copy is sent, so a set that changes in between can
        // still see one key go to a member that has just left. The chain names that
        // member until the group's seal; after it the copy is one nothing names,
        // which is emptied once its fence is below the group's present epoch
        // (ADR 0094, choice 12; `custody::purge`).
        let outside = {
            let cache = self.cache();
            let entry = cache.get(&group_of_key(key));
            entry.is_some_and(|entry| entry.armed && !entry.replica_set.contains(target))
        };
        if outside {
            tracing::debug!(
                key,
                target = %target.0,
                "targeted catch-up: the target is no member of the group's agreed set"
            );
            return;
        }
        log.recommit_key_to(key, target).await;
    }
}

#[async_trait]
impl<S: LeaseSource, T: ReplicaTransport + Clone + 'static> ReplicatedLog for GroupRoutedLog<S, T> {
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
        self.submit(key, record, tier).await?.await
    }

    async fn submit_tiered(
        &self,
        key: &String,
        record: Vec<u8>,
        tier: DurabilityTier,
    ) -> PendingAppend {
        // Two-phase append (ADR 0075): routing and both floors are decided at submit
        // time; only the durability wait rides in the pending.
        match self.submit(key, record, tier).await {
            Ok(pending) => pending,
            Err(e) => PendingAppend::ready(Err(e)),
        }
    }

    async fn read(
        &self,
        key: &String,
        after: Offset,
        limit: usize,
    ) -> Result<Vec<LogEntry>, ReplError> {
        self.log_for_key(key, false)
            .await?
            .read(key, after, limit)
            .await
    }

    async fn live_range(&self, key: &String) -> Result<Option<(Offset, Offset)>, ReplError> {
        self.log_for_key(key, false).await?.live_range(key).await
    }

    async fn truncate_durable(&self, key: &String, up_to: Offset) -> Result<(), ReplError> {
        // Resolve ownership/epoch and recover before promising durable retirement.
        let log = self.log_for_key(key, false).await?;
        log.truncate_durable(key, up_to).await
    }

    async fn truncate(&self, key: &String, up_to: Offset) -> Result<(), ReplError> {
        self.log_for_key(key, false)
            .await?
            .truncate(key, up_to)
            .await
    }

    async fn remove(&self, key: &String) -> Result<(), ReplError> {
        // A log that was replaced while its removal went out removed the key from
        // copies that the new log may have read first, and then written back. The
        // removal is made again on the group's present log, whatever the replaced one
        // answered; it can be made twice.
        loop {
            let (log, grant) = self.log_and_grant(key, false).await?;
            // Under a chain that is not sealed the removal keeps a mark where the key
            // ended, and the key's next life is numbered above it (ADR 0094, task T8,
            // choice 7): a member of an earlier set that misses the removal below
            // keeps the old life's mark, and would hide a life that began at 1 again.
            // The chain is the one of the lease this log was found under. Sealed
            // since, the key is left a mark it did not need.
            let chain = grant.agreed.as_deref().map(|agreed| &agreed.chain);
            let removed = if chain.is_some_and(|chain| !chain.is_empty()) {
                log.let_go(key).await
            } else {
                log.remove(key).await
            };
            // The members of the group's earlier sets hold the key too, until the
            // group is carried and sealed, and a later takeover reads them (ADR 0094
            // D4). Their answers are not judged, as a follower's are not.
            // In a task of its own: a member that is gone would cost every removal of
            // the group its link's timeout, for an answer nobody reads.
            // No more than a few at once to one member: with the member gone each lives
            // for the link's timeout, and a clear of many topics would pile them up. A
            // removal that finds no place is not sent to that member, which leaves it
            // what a lost frame leaves it.
            // By the lease the log was found under, the one the mark was chosen by.
            // Read again, a lease that moved meanwhile can name as earlier a member
            // that was just sent the mark, and the removal would take the mark away.
            for member in earlier_members(&grant) {
                let places = {
                    let mut all = lock_or_recover(&self.earlier_removals);
                    let places = all.entry(member.clone()).or_insert_with(|| {
                        Arc::new(tokio::sync::Semaphore::new(EARLIER_REMOVALS_AT_ONCE))
                    });
                    places.clone()
                };
                let Ok(place) = places.try_acquire_owned() else {
                    self.note_removal_not_sent(key, &member);
                    continue;
                };
                let (log, key) = (log.clone(), key.clone());
                let all = self.earlier_removals.clone();
                tokio::spawn(async move {
                    log.remove_on(std::slice::from_ref(&member), &key).await;
                    drop(place);
                    // A member with nothing on its way needs no entry: the map holds
                    // the members removals are going to, not every one there ever
                    // was. Nobody else holds its places when the map alone does, and
                    // they are handed out under the map's lock.
                    let mut all = lock_or_recover(&all);
                    if all.get(&member).is_some_and(|p| Arc::strong_count(p) == 1) {
                        all.remove(&member);
                    }
                });
            }
            if !log.is_closed() {
                return removed;
            }
        }
    }

    async fn retire(&self, key: &String, last: Offset) -> Result<bool, ReplError> {
        let live = self.live_range(key).await?;
        if live.is_none_or(|(_, high)| high != last) {
            return Ok(false);
        }
        // Everyone the lease group counts: a crashed member leaves it only a while after
        // gossip has buried it (ADR 0037 §4). Under agreed sets one that a set or an
        // unsealed earlier set still names stays for as long as it is named (ADR
        // 0094, `keep_named`), and this waits for it.
        let members = {
            let placement = self
                .placement
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match placement.durable_roster() {
                Some((known, 0)) => known.clone(),
                _ => {
                    return Err(ReplError::Backend(
                        "the durable roster is not known, or has a member with no known name"
                            .into(),
                    ))
                }
            }
        };
        // And the members of the group's earlier sets, which hold the record until the
        // group is carried and sealed (ADR 0094 D4), in the roster or not. Asked anew
        // at every call: after a seal they are waited for no longer.
        let mut members = members;
        members.extend(self.chain_members(group_of_key(key)).await);
        // Above `last` itself, and above the one offset after it: a write that failed
        // can have left its record there, on a member that missed what followed.
        self.raise_floor(group_of_key(key), last.saturating_add(1))
            .await?;
        let log = self.log_for_key(key, false).await?;
        log.drop_before(&members, key, last).await?;
        // A member that came or went meanwhile replaced the group's log, and the new one
        // has the record too. The caller tries again.
        if !Arc::ptr_eq(&log, &self.log_for_key(key, false).await?) {
            return Err(ReplError::Backend(
                "the group's replica set or lease changed meanwhile".into(),
            ));
        }
        Ok(log.forget_on(&members, key, last).await)
    }

    async fn keys(&self) -> Result<Vec<String>, ReplError> {
        // The replicated copies this node holds (ADR 0009 §3): the session metadata a new
        // owner inherited at takeover, and (on a persistent backend) what reopened from
        // disk after a restart, live here — UNIONED with every reachable peer's key set
        // (ADR 0042 T9, exhibit ⑥): quorum appends mean any single replica may lack a
        // key, and a new owner that never held a copy of a group would otherwise never
        // discover its sessions. Values are still read per key via quorum recovery.
        let mut keys = self
            .local_replicas
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys();
        keys.append(&mut self.transport.list_remote_keys().await);
        keys.sort_unstable();
        keys.dedup();
        Ok(keys)
    }

    async fn epoch_for(&self, key: &String) -> Result<u64, ReplError> {
        // The routed log is rebuilt per lease epoch, so this is exactly the epoch an
        // `append` through the same route would stamp its ops with (ADR 0037 token).
        Ok(self.log_for_key(key, false).await?.epoch())
    }
}

#[cfg(test)]
mod tests {
    mod agreed;
    mod carried;
    mod partition;
    mod rebuild;
    mod restart;
    mod retire;
    mod schedules;
    mod unread;

    use super::{GroupRoutedLog, LeaseSource};
    use crate::cluster_log::{ReplOp, ReplicaState};
    use crate::lease::Epoch;
    use crate::lease_raft::GroupId;
    use crate::peer::PeerMessage;
    use crate::placement::{group_of, Placement, DEFAULT_REPLICAS, NUM_GROUPS};
    use crate::repl_net::PeerReplicaTransport;
    use crate::swim::MemberState;
    use crate::NodeId;
    use async_trait::async_trait;
    use mqtt_core::{ClientId, Message, QoS};
    use mqtt_storage::logged::ReplicatedSessionStore;
    use mqtt_storage::repl::ReplicatedLog;
    use mqtt_storage::retained_log::ReplicatedRetained;
    use mqtt_storage::SessionStore;
    use std::sync::{Arc, Mutex, RwLock};
    use tokio::sync::mpsc;

    fn nid(s: &str) -> NodeId {
        NodeId(s.to_string())
    }

    /// A fixed-epoch lease source (the real one talks to the consensus group, 4f).
    #[derive(Debug)]
    struct FixedLease(Epoch);

    #[async_trait]
    impl LeaseSource for FixedLease {
        async fn epoch_for(&self, _group: GroupId) -> Result<Epoch, mqtt_storage::repl::ReplError> {
            Ok(self.0)
        }
    }

    /// A lease source whose epoch can be bumped to simulate ownership lost + regained.
    #[derive(Clone)]
    struct BumpableLease(Arc<std::sync::atomic::AtomicU64>);

    #[async_trait]
    impl LeaseSource for BumpableLease {
        async fn epoch_for(&self, _group: GroupId) -> Result<Epoch, mqtt_storage::repl::ReplError> {
            Ok(self.0.load(std::sync::atomic::Ordering::Relaxed))
        }
    }

    /// A follower: read replication frames off its link channel, apply to its
    /// `ReplicaState`, and ack on the owner's transport (in-process stand-in for the
    /// peer link, which the wire tests already cover). Also answers recovery-reads
    /// (`ReplicaRead`) from its stored copy, as the real plane does.
    fn spawn_follower(
        transport: Arc<PeerReplicaTransport>,
        state: Arc<Mutex<ReplicaState>>,
        mut rx: mpsc::UnboundedReceiver<PeerMessage>,
    ) {
        tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                match msg {
                    PeerMessage::Replicate {
                        req_id, epoch, op, ..
                    } => {
                        let accepted = state.lock().unwrap().apply(epoch, &op);
                        transport.complete_ack(req_id, accepted);
                    }
                    // The recovery-read, with the completeness verdict
                    // (ADR 0043 P1) — what the plane serves on a real link.
                    PeerMessage::ReplicaRead { req_id, key } => {
                        let (watermark, complete, entries) = {
                            let s = state.lock().unwrap();
                            (
                                s.watermark(&key),
                                s.complete(&key),
                                s.epoch_entries(&key)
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
                        transport.complete_read(req_id, watermark, complete, entries);
                    }
                    // The read that carries what the copy is (ADR 0094 D4).
                    PeerMessage::ReplicaReadVouched {
                        req_id, key, after, ..
                    } => {
                        let page = vouched_page(&state.lock().unwrap(), &key, after);
                        transport.complete_read_vouched(req_id, page);
                    }
                    // A page of a group's keys, with what the copy is.
                    PeerMessage::ReplicaGroupKeys {
                        req_id,
                        group,
                        after,
                        max_bytes,
                    } => {
                        let mut copy = state.lock().unwrap();
                        let page = listing_page(&mut copy, group, &after, max_bytes);
                        transport.complete_group_keys(req_id, page);
                    }
                    _ => {}
                }
            }
        });
    }

    /// What a node answers a read that carries its copy's facts with
    /// (`DurablePlane::handle`): everything of `key` above `after`, in one page, and
    /// what the copy is.
    fn vouched_page(state: &ReplicaState, key: &str, after: u64) -> crate::repl_net::VouchedPage {
        let facts = state.facts(super::group_of_key(key));
        let watermark = state.watermark(key);
        crate::repl_net::VouchedPage {
            watermark,
            gap_free: state.complete(key),
            entries: (state.epoch_entries(key).into_iter())
                .filter(|e| e.offset > after.max(watermark))
                .map(|e| crate::peer::ReplicaEntryWire {
                    offset: e.offset,
                    epoch: e.epoch,
                    seq: e.seq,
                    record: e.record,
                })
                .collect(),
            more: false,
            filled: facts.filled,
            start: facts.start,
            stamp: facts.stamp.into_iter().map(|node| node.0).collect(),
        }
    }

    /// What a node answers a group listing with (`DurablePlane::handle`): the page
    /// after `after` within `max_bytes` of key text, and what the copy is, both under
    /// the caller's one lock of the copy.
    fn listing_page(
        state: &mut ReplicaState,
        group: GroupId,
        after: &str,
        max_bytes: u32,
    ) -> crate::repl_net::ListingPage {
        let budget = usize::try_from(max_bytes).unwrap_or(usize::MAX);
        let (page, facts) = state.listing_page(group, after, budget);
        crate::repl_net::ListingPage {
            keys: page.keys,
            next: page.next,
            filled: facts.filled,
            start: facts.start,
            stamp: facts.stamp.into_iter().map(|node| node.0).collect(),
        }
    }

    /// Stamp `replicas` caught-up for every group at its **current** replica set —
    /// the state a completed catch-up sweep leaves behind (ADR 0043 P1). Tests
    /// that model an established (non-joiner) node start from here, exactly as a
    /// real node does after its boot sweep.
    fn stamp_current(replicas: &Arc<Mutex<ReplicaState>>, placement: &Placement) {
        let stamps: Vec<_> = (0..NUM_GROUPS)
            .map(|g| (g, placement.group_replica_set(g)))
            .collect();
        replicas.lock().unwrap().mark_groups_current(&stamps);
    }

    /// Find a placement group `owner` owns, and a client id that hashes to it.
    fn owned_group_and_client(p: &Placement) -> (GroupId, ClientId) {
        let group = (0..NUM_GROUPS)
            .find(|g| p.owns_group(*g))
            .expect("owns some group");
        for i in 0..100_000 {
            let c = format!("client-{i}");
            if group_of(&c) == group {
                return (group, ClientId(c.into()));
            }
        }
        panic!("no client hashes to the owned group");
    }

    /// A client whose group `owner` does NOT own (for the not-owner path).
    fn foreign_client(p: &Placement) -> ClientId {
        for i in 0..100_000 {
            let c = format!("client-{i}");
            if !p.owns_group(group_of(&c)) {
                return ClientId(c.into());
            }
        }
        panic!("this node owns every group");
    }

    /// An enqueue through the durable store quorum-replicates to a follower — so the
    /// message survives the owner's loss (a replica has it). The headline durability
    /// claim, assembled end to end (store → group routing → `ClusterLog` → replication).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn enqueue_replicates_to_a_follower() {
        let owner = nid("owner");
        // A 3-node ring (R=3, quorum=2): owner + two followers.
        let mut p = Placement::new(owner.clone(), DEFAULT_REPLICAS);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let placement = Arc::new(RwLock::new(p));

        // Owner's transport, wired to two in-process followers.
        let transport = Arc::new(PeerReplicaTransport::new());
        let f1_state = Arc::new(Mutex::new(ReplicaState::new()));
        let f2_state = Arc::new(Mutex::new(ReplicaState::new()));
        for (node, state) in [(nid("f1"), &f1_state), (nid("f2"), &f2_state)] {
            let (tx, rx) = mpsc::unbounded_channel();
            transport.register(node, tx);
            spawn_follower(transport.clone(), state.clone(), rx);
        }

        let store = ReplicatedSessionStore::new(GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            transport.clone(),
            FixedLease(1),
            Arc::new(Mutex::new(ReplicaState::new())),
        ));

        let (group, client) = owned_group_and_client(&placement.read().unwrap());
        let msg = Message::new(
            "t".to_string(),
            bytes::Bytes::from_static(b"durable"),
            QoS::AtLeastOnce,
            false,
        );
        store.ensure_session(&client).await.unwrap();
        store.enqueue(&client, &msg).await.unwrap();

        // The message is durable: a follower's replicated copy holds the queue entry.
        let qkey = format!("q/{}", client.0);
        let on_f1 = f1_state.lock().unwrap().entries(&qkey).len();
        let on_f2 = f2_state.lock().unwrap().entries(&qkey).len();
        assert!(
            on_f1 + on_f2 >= 1,
            "the enqueue should have replicated to at least one follower (group {group})"
        );
        // The owner can read its own committed queue back.
        assert_eq!(store.pending(&client, 0, 100).await.unwrap().len(), 1);
    }

    /// Issue #167: replica sets truncate to `min(R, members)`, so a lone node with
    /// R=3 acks durable writes with ONE copy while the operator believes three —
    /// silently. With the min-replicas write floor set, a group below the floor
    /// REFUSES the append (transient, exactly like `NoQuorum`); reads stay served
    /// (the node degrades to serving what it already promised, not to dying); and
    /// the same append commits once capacity returns. The default floor of 1 keeps
    /// the standing lone-node-stays-healthy behaviour — which every other test in
    /// this module exercises implicitly.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn appends_below_the_min_replicas_floor_are_refused_until_capacity_returns() {
        use mqtt_storage::repl::ReplError;

        let owner = nid("owner");
        // Alone with R=3 and a floor of 2: every group's set is min(3, 1) = 1 < 2.
        let p = Placement::new(owner.clone(), DEFAULT_REPLICAS).with_min_replicas(2);
        let placement = Arc::new(RwLock::new(p));
        let transport = Arc::new(PeerReplicaTransport::new());
        let log = GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            transport.clone(),
            FixedLease(1),
            Arc::new(Mutex::new(ReplicaState::new())),
        );

        let key = "q/floor-client".to_string();
        let err = log.append(&key, vec![1]).await.unwrap_err();
        assert!(
            matches!(
                err,
                ReplError::UnderReplicated {
                    actual: 1,
                    floor: 2
                }
            ),
            "a lone node with floor 2 must refuse the durable append, got {err:?}"
        );

        // Capacity returns: one follower brings the set to the floor; the append
        // commits (and needs the follower's quorum ack — 2 of 2 — to do so).
        let f1_state = Arc::new(Mutex::new(ReplicaState::new()));
        let (tx, rx) = mpsc::unbounded_channel();
        transport.register(nid("f1"), tx);
        spawn_follower(transport.clone(), f1_state.clone(), rx);
        placement
            .write()
            .unwrap()
            .observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        log.append(&key, vec![1])
            .await
            .expect("at the floor, the append commits");
        assert_eq!(
            log.read(&key, 0, usize::MAX).await.unwrap().len(),
            1,
            "the committed entry reads back"
        );

        // The cluster shrinks again: NEW promises refuse. (Only `append` carries the
        // gate — reads, truncation and removal are structurally untouched, so the
        // node degrades to serving what it already promised, not to dying. Serving
        // reads across the shrink itself is the ADR 0043 P1 catch-up machinery's
        // job, driven by the reconcile loop this unit harness does not run.)
        placement
            .write()
            .unwrap()
            .observe(&nid("f1"), MemberState::Dead, "f1:7000", None);
        assert!(
            matches!(
                log.append(&key, vec![2]).await,
                Err(ReplError::UnderReplicated { .. })
            ),
            "below the floor again, the next append must refuse"
        );
    }

    /// The hot path's replica set is memoized inside `Placement` on its ring version, so
    /// this test is the end-to-end guard that the memo cannot pin a stale set: a joiner
    /// must start receiving replicas on the very next durable append, which only happens
    /// if the memo invalidated AND the cached `GroupEntry` was rebuilt over the new set.
    /// Without invalidation the joiner stays hollow forever (the ADR 0043 P1 hazard).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_joiner_enters_the_hot_paths_replica_set_on_the_next_append() {
        let owner = nid("owner");
        let placement = Arc::new(RwLock::new(Placement::new(owner.clone(), DEFAULT_REPLICAS)));
        let transport = Arc::new(PeerReplicaTransport::new());
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        let log = GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            transport.clone(),
            FixedLease(1),
            replicas.clone(),
        );
        // The boot sweep stamped this node's (self-only) sets (ADR 0043 P1).
        stamp_current(&replicas, &placement.read().unwrap());

        // A key whose group this node still owns AFTER the join, so the test observes the
        // replica-set change rather than an ownership move.
        let mut probe = Placement::new(owner.clone(), DEFAULT_REPLICAS);
        probe.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        let group = (0..NUM_GROUPS)
            .find(|g| probe.owns_group(*g))
            .expect("owns some group once f1 joins");
        let key = (0..100_000)
            .map(|i| format!("q/client-{i}"))
            .find(|k| crate::placement::group_of_key(k) == group)
            .expect("some key hashes to the group");

        // Alone: the append commits on this node's single copy, warming the memo for
        // the key's group over the lone-node replica set.
        log.append(&key, vec![1]).await.expect("alone, quorum is 1");

        // A follower joins.
        let f1_state = Arc::new(Mutex::new(ReplicaState::new()));
        let (tx, rx) = mpsc::unbounded_channel();
        transport.register(nid("f1"), tx);
        spawn_follower(transport.clone(), f1_state.clone(), rx);
        placement
            .write()
            .unwrap()
            .observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        // The converged post-join state (the reconcile loop's sweep, which this unit
        // harness does not run).
        stamp_current(&replicas, &placement.read().unwrap());

        log.append(&key, vec![2])
            .await
            .expect("the two-member quorum commits");
        assert!(
            !f1_state.lock().unwrap().entries(&key).is_empty(),
            "the joiner must be in the replica set the hot path resolved — a memo that \
             failed to invalidate would still be replicating to the lone-node set"
        );
    }

    /// The ownership gate now compares a SINGLY-resolved owner against the ring's own
    /// local id (instead of re-resolving through `owns_group`), so it must still refuse —
    /// and admit — in both directions the committed lease can move ownership: a group HRW
    /// hands us but the lease hands elsewhere, and a group HRW hands away but the lease
    /// hands to us.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_ownership_gate_follows_the_committed_lease_in_both_directions() {
        use mqtt_storage::repl::ReplError;
        use std::collections::BTreeMap;

        let owner = nid("owner");
        let mut p = Placement::new(owner.clone(), DEFAULT_REPLICAS);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let ours = (0..NUM_GROUPS).find(|g| p.hrw_owner(*g) == owner).unwrap();
        let theirs = (0..NUM_GROUPS).find(|g| p.hrw_owner(*g) != owner).unwrap();
        let placement = Arc::new(RwLock::new(p));

        let transport = Arc::new(PeerReplicaTransport::new());
        for peer in ["f1", "f2"] {
            let (tx, rx) = mpsc::unbounded_channel();
            transport.register(nid(peer), tx);
            spawn_follower(
                transport.clone(),
                Arc::new(Mutex::new(ReplicaState::new())),
                rx,
            );
        }
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        let log = GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            transport.clone(),
            FixedLease(1),
            replicas.clone(),
        );
        stamp_current(&replicas, &placement.read().unwrap());

        // A key in each group (the `q/` prefix is stripped before hashing).
        let key_for = |g: GroupId| {
            (0..100_000)
                .map(|i| format!("q/client-{i}"))
                .find(|k| crate::placement::group_of_key(k) == g)
                .expect("some key hashes to the group")
        };
        let ours_key = key_for(ours);
        let theirs_key = key_for(theirs);

        // Pure HRW: ours serves, theirs is NotOwner.
        log.read(&ours_key, 0, 1).await.expect("we own this group");
        assert!(
            matches!(log.read(&theirs_key, 0, 1).await, Err(ReplError::NotOwner)),
            "the HRW ring hands this group to a peer"
        );

        // The committed lease inverts both.
        let mut owners = BTreeMap::new();
        owners.insert(ours, nid("f1"));
        owners.insert(theirs, owner.clone());
        placement.write().unwrap().set_lease_owners(owners);
        stamp_current(&replicas, &placement.read().unwrap());
        assert!(
            matches!(log.read(&ours_key, 0, 1).await, Err(ReplError::NotOwner)),
            "the committed lease revoked our HRW group"
        );
        log.read(&theirs_key, 0, 1)
            .await
            .expect("the committed lease granted us the other group");
    }

    /// Issue #239, the defect itself: with the SHIPPED default posture (the derived
    /// majority floor), a node that knows it belongs to a three-member group and has
    /// buried both peers must REFUSE new durable promises instead of acking them on its
    /// own single copy while the operator believes R=3. Reads of what was already
    /// committed stay served — the node degrades to keeping its old promises, not to
    /// dying.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_lone_survivor_of_a_known_three_node_group_refuses_appends_by_default() {
        use crate::placement::WriteFloor;
        use mqtt_storage::repl::ReplError;
        use std::collections::BTreeSet;

        let owner = nid("owner");
        // The default posture: no explicit floor, `declared` at its default of 1 — every
        // bit of the arming comes from the membership the node actually knows.
        let mut p = Placement::new(owner.clone(), DEFAULT_REPLICAS)
            .with_write_floor(WriteFloor::Majority { declared: 1 });
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        // The quorum-committed roster of the three-member durable group (#229).
        p.set_durable_roster(
            [nid("owner"), nid("f1"), nid("f2")]
                .into_iter()
                .collect::<BTreeSet<_>>(),
            0,
        );
        assert_eq!(p.min_replicas(), 2, "three known members ⇒ a floor of 2");
        let placement = Arc::new(RwLock::new(p));

        let transport = Arc::new(PeerReplicaTransport::new());
        for node in [nid("f1"), nid("f2")] {
            let (tx, rx) = mpsc::unbounded_channel();
            transport.register(node, tx);
            spawn_follower(
                transport.clone(),
                Arc::new(Mutex::new(ReplicaState::new())),
                rx,
            );
        }
        // An established (non-joiner) node: its catch-up sweep completed long ago.
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        stamp_current(&replicas, &placement.read().unwrap());
        let log = GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            transport.clone(),
            FixedLease(1),
            replicas.clone(),
        );

        // Healthy: three members, floor 2, the append commits at quorum.
        let (_, client) = owned_group_and_client(&placement.read().unwrap());
        let key = format!("q/{}", client.0);
        log.append(&key, vec![7])
            .await
            .expect("a healthy three-member group commits under the default floor");
        assert_eq!(
            log.read(&key, 0, usize::MAX).await.unwrap().len(),
            1,
            "the committed entry reads back"
        );

        // Both peers die. The roster is unchanged (a CRASHED member stays on it), so the
        // node still knows it owes three copies — and refuses to promise on one.
        {
            let mut p = placement.write().unwrap();
            p.observe(&nid("f1"), MemberState::Dead, "f1:7000", None);
            p.observe(&nid("f2"), MemberState::Dead, "f2:7000", None);
        }
        // Model the CONVERGED post-shrink state, not the instant after it: re-stamp this
        // node's own replica copy as current for the shrunken sets, which is what the
        // reconcile driver's catch-up sweep does (ADR 0043 P1) and what this unit harness
        // does not run. That matters for what this test proves — without it, the append
        // below fails with `NoQuorum` (a one-member recovery quorum with no *complete*
        // read) whatever the floor says, and the assertion would pass on the old default
        // for the wrong reason. With it, the floor is the only thing standing between a
        // lone survivor and a single-copy `Ok` — which is exactly issue #239.
        stamp_current(&replicas, &placement.read().unwrap());
        let err = log.append(&key, vec![8]).await.unwrap_err();
        assert!(
            matches!(
                err,
                ReplError::UnderReplicated {
                    actual: 1,
                    floor: 2
                }
            ),
            "the lone survivor of a known 3-node group must refuse, got {err:?}"
        );

        // Only NEW promises are gated. The read path is structurally ungated by the
        // floor — whatever it reports across a shrink (serving reads through one is the
        // ADR 0043 P1 catch-up machinery's job, and this unit harness runs no reconcile
        // loop), it is never the floor's refusal. The node degrades to keeping the
        // promises it made, not to dying.
        assert!(
            !matches!(
                log.read(&key, 0, usize::MAX).await,
                Err(ReplError::UnderReplicated { .. })
            ),
            "the write floor must never gate a read"
        );
    }

    /// The standing requirement, pinned permanently: a node that has never known a
    /// cluster still acks durable writes under the SHIPPED default. Non-vacuous against
    /// the resolver, not against the old default — it fails the moment the derived floor
    /// forgets the degenerate case (resolving the majority over `R` instead of over the
    /// witness, or seeding the witness at `R`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_that_never_knew_a_cluster_acks_durable_writes_under_the_default_floor() {
        use crate::placement::WriteFloor;
        use std::collections::BTreeSet;

        let owner = nid("solo");
        let mut p = Placement::new(owner.clone(), DEFAULT_REPLICAS)
            .with_write_floor(WriteFloor::Majority { declared: 1 });
        // A single-node durable group: the roster names only this node.
        p.set_durable_roster([nid("solo")].into_iter().collect::<BTreeSet<_>>(), 0);
        assert_eq!(p.min_replicas(), 1, "alone ⇒ no floor");
        let placement = Arc::new(RwLock::new(p));

        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        stamp_current(&replicas, &placement.read().unwrap());
        let log = GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            Arc::new(PeerReplicaTransport::new()),
            FixedLease(1),
            replicas,
        );

        for key in ["q/solo-client", "r/solo/topic"] {
            let key = key.to_string();
            let first = log
                .append(&key, vec![1])
                .await
                .expect("a lone node must keep acking durable writes");
            let second = log
                .append(&key, vec![2])
                .await
                .expect("and keep acking the next one");
            assert!(second > first, "offsets stay monotone: {first} -> {second}");
        }
    }

    /// A lease state that holds agreed replica sets (ADR 0094), with this node (1)
    /// holding group 7 over [1, 2] and node 2 holding group 8.
    fn armed_lease_state() -> crate::lease_raft::LeaseMap {
        use crate::lease_raft::{LeaseMap, LeaseRequest, SetChange};
        let mut map = LeaseMap::new();
        map.apply(&LeaseRequest::Arm {
            at: 0,
            names: Vec::new(),
            sets: Vec::new(),
        });
        let change = |group, set: &[u64]| SetChange {
            group,
            expect: 0,
            set: set.to_vec(),
        };
        let placed = map.apply(&LeaseRequest::Place {
            names: vec![(1, "a".to_owned()), (2, "b".to_owned())],
            changes: vec![change(7, &[1, 2]), change(8, &[2, 1])],
        });
        assert_eq!(placed.map(|lease| lease.epoch), Some(2));
        map
    }

    /// ADR 0094: an armed lease's epoch counts its acknowledgements over the set the
    /// lease state names, and this store forms a group's set from gossip. Until it
    /// reads agreed sets, the lease source refuses an armed lease this node holds. It
    /// refuses with `NoQuorum` and not as another owner's: a scan takes `NotOwner` for
    /// a key another node will show it, and no node would.
    #[tokio::test]
    async fn the_lease_source_refuses_an_armed_lease_it_holds() {
        use crate::cluster_store::LocalLeaseSource;
        use crate::lease_store::LeaseStore;
        use mqtt_storage::repl::ReplError;
        let source = LocalLeaseSource::new(LeaseStore::holding(armed_lease_state()), 1);
        assert!(matches!(
            source.lease_for(7).await,
            Err(ReplError::NoQuorum)
        ));
        assert!(matches!(
            source.epoch_for(7).await,
            Err(ReplError::NoQuorum)
        ));
        // Another node's lease, and a group without one, are not this node's as before.
        assert!(matches!(
            source.lease_for(8).await,
            Err(ReplError::NotOwner)
        ));
        assert!(matches!(
            source.lease_for(9).await,
            Err(ReplError::NotOwner)
        ));
    }

    /// The lease source makes the grant of an agreed set once for a version of the
    /// lease state, and hands the same one out until the state moves for the group:
    /// at a set change and at a seal. What it hands out is always what a fresh reading
    /// of the state gives.
    #[tokio::test]
    async fn the_lease_source_keeps_a_grant_until_the_lease_state_moves() {
        use crate::cluster_store::{grant_from_view, LocalLeaseSource};
        use crate::lease_raft::{LeaseMap, LeaseRequest, SetChange};
        use crate::lease_store::LeaseStore;
        use crate::node_registry::raft_id;
        let id = |name: &str| raft_id(&nid(name));
        let names: Vec<_> = ["a", "b", "c"]
            .iter()
            .map(|n| (id(n), (*n).to_owned()))
            .collect();
        let place = |group, expect, set: &[&str]| LeaseRequest::Place {
            names: names.clone(),
            changes: vec![SetChange {
                group,
                expect,
                set: set.iter().map(|n| id(n)).collect(),
            }],
        };
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::Arm {
            at: 0,
            names: Vec::new(),
            sets: Vec::new(),
        });
        state.apply(&place(7, 0, &["a", "b"]));
        let store = LeaseStore::holding(state);
        let source = LocalLeaseSource::new(store.clone(), id("a"));
        let fresh = || grant_from_view(&store.lease_view(7), id("a")).ok();
        let same = |a: &super::LeaseGrant, b: &super::LeaseGrant| match (&a.agreed, &b.agreed) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            _ => false,
        };
        let mut last = source.grant_for(7).await.unwrap();
        assert!(
            same(&last, &source.grant_for(7).await.unwrap()),
            "made twice"
        );
        // Another group's change does not move this one's: the same grant.
        store.apply(&place(9, 0, &["b", "a"]));
        assert!(same(&last, &source.grant_for(7).await.unwrap()));

        let seal = LeaseRequest::Seal {
            seals: vec![(7, 4)],
        };
        let moves = [
            ("a set change", place(7, 1, &["a", "c"])),
            ("a second set change", place(7, 3, &["a", "b"])),
            ("a seal", seal),
        ];
        for (what, request) in moves {
            let before = store.lease_view(7);
            store.apply(&request);
            assert_ne!(store.lease_view(7), before, "{what} changed nothing");
            let grant = source.grant_for(7).await.unwrap();
            assert_eq!(Some(&grant), fresh().as_ref(), "{what}");
            assert!(
                !same(&grant, &last),
                "{what}: the grant from before was handed out"
            );
            assert!(
                same(&grant, &source.grant_for(7).await.unwrap()),
                "{what}: made twice"
            );
            last = grant;
        }
        // Given to another node: nothing is handed out, kept or not.
        store.apply(&place(7, 4, &["b", "a"]));
        assert!(matches!(
            source.grant_for(7).await,
            Err(mqtt_storage::repl::ReplError::NotOwner)
        ));
    }

    /// The production source says whether its lease state holds agreed sets, as the
    /// state stands when it is asked: a store asks it before every touch, to know
    /// whom to ask for a group's holder.
    #[test]
    fn the_lease_source_says_whether_its_state_is_armed() {
        use crate::cluster_store::LocalLeaseSource;
        use crate::lease_raft::{LeaseMap, LeaseRequest};
        use crate::lease_store::LeaseStore;
        let store = LeaseStore::holding(LeaseMap::new());
        let source = LocalLeaseSource::new(store.clone(), 1);
        assert!(!source.armed());
        store.apply(&LeaseRequest::Arm {
            at: 0,
            names: Vec::new(),
            sets: Vec::new(),
        });
        assert!(source.armed());
    }

    /// The production source says what its lease state names this node for a group,
    /// which is what the custody rules judge the node's own copy by: read from the
    /// state as it stands, for this node and no other.
    #[test]
    fn the_lease_source_says_what_its_state_names_this_node() {
        use crate::cluster_store::LocalLeaseSource;
        use crate::lease_raft::{LeaseMap, LeaseRequest};
        use crate::lease_store::LeaseStore;
        let store = LeaseStore::holding(LeaseMap::new());
        let (ours, theirs) = (
            LocalLeaseSource::new(store.clone(), 1),
            LocalLeaseSource::new(store.clone(), 2),
        );
        let naming = ours.naming(7).expect("the production source says");
        assert!(!naming.armed && naming.named_at.is_empty());
        store.apply(&LeaseRequest::Assign { group: 7, node: 1 });
        store.apply(&LeaseRequest::Arm {
            at: 1,
            names: vec![(1, "one".into()), (2, "two".into())],
            sets: vec![(7, vec![1])],
        });
        let naming = ours.naming(7).unwrap();
        assert!(naming.armed && naming.leased);
        assert_eq!(naming.named_at.last(), Some(&naming.present));
        assert!(
            theirs.naming(7).unwrap().named_at.is_empty(),
            "another node"
        );
    }

    /// A lease source that grants every group to this node at epoch 2, over an agreed
    /// set, as the lease state does once it is armed.
    struct ArmedLease(Vec<NodeId>);

    #[async_trait]
    impl LeaseSource for ArmedLease {
        async fn epoch_for(&self, _group: GroupId) -> Result<Epoch, mqtt_storage::repl::ReplError> {
            Ok(2)
        }

        async fn grant_for(
            &self,
            _group: GroupId,
        ) -> Result<super::LeaseGrant, mqtt_storage::repl::ReplError> {
            Ok(super::LeaseGrant {
                epoch: 2,
                replication: None,
                agreed: Some(Arc::new(super::AgreedGrant {
                    set: self.0.clone(),
                    chain: Vec::new(),
                })),
            })
        }
    }

    /// ADR 0094: a store that was not built to read agreed sets serves nothing under a
    /// lease that counts over one. It would count the lease's epoch over the set
    /// gossip gives it, which is the defect. Every operation answers `NoQuorum`, the
    /// log says why, and nothing is written or sent.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_store_not_built_for_agreed_sets_refuses_an_armed_grant() {
        use mqtt_storage::repl::ReplError;
        let owner = nid("owner");
        let mut p = Placement::new(owner.clone(), DEFAULT_REPLICAS);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let placement = Arc::new(RwLock::new(p));
        let (_group, client) = owned_group_and_client(&placement.read().unwrap());
        let qkey = format!("q/{}", client.0);

        let transport = Arc::new(PeerReplicaTransport::new());
        let mut links = Vec::new();
        for node in [nid("f1"), nid("f2")] {
            let (tx, rx) = mpsc::unbounded_channel();
            transport.register(node, tx);
            links.push(rx);
        }
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        let log = GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            transport,
            ArmedLease(vec![owner, nid("f1"), nid("f2")]),
            replicas.clone(),
        );

        assert!(matches!(
            log.append(&qkey, b"m".to_vec()).await,
            Err(ReplError::NoQuorum)
        ));
        assert!(matches!(
            log.read(&qkey, 0, 10).await,
            Err(ReplError::NoQuorum)
        ));
        assert!(matches!(log.remove(&qkey).await, Err(ReplError::NoQuorum)));
        assert!(matches!(
            log.epoch_for(&qkey).await,
            Err(ReplError::NoQuorum)
        ));
        assert_eq!(
            refusals(&log),
            vec![(
                super::group_of_key(&qkey),
                super::RecoveryRefusal::AgreedSetsOff
            )]
        );
        assert!(replicas.lock().unwrap().entries(&qkey).is_empty());
        for link in &mut links {
            assert!(link.try_recv().is_err(), "a frame went to a follower");
        }
    }

    /// A lease state that is not armed reads as it did: the epoch, with the
    /// replication record of the same state.
    #[tokio::test]
    async fn an_unarmed_lease_reads_as_before() {
        use crate::cluster_store::LocalLeaseSource;
        use crate::lease_raft::{LeaseMap, LeaseRequest};
        use crate::lease_store::LeaseStore;
        use mqtt_storage::repl::ReplError;
        let mut map = LeaseMap::new();
        map.apply(&LeaseRequest::SetReplicas { r: 2 });
        map.apply(&LeaseRequest::Assign { group: 7, node: 1 });
        map.apply(&LeaseRequest::Assign { group: 8, node: 2 });
        let record = map.replication();
        let source = LocalLeaseSource::new(LeaseStore::holding(map), 1);
        let (epoch, replication) = source.lease_for(7).await.unwrap();
        assert_eq!((epoch, replication), (1, Some(record)));
        assert!(matches!(
            source.lease_for(8).await,
            Err(ReplError::NotOwner)
        ));
        assert!(matches!(
            source.lease_for(9).await,
            Err(ReplError::NotOwner)
        ));
    }

    /// `LocalLeaseSource` reads a lease the (leader-driven) consensus group assigned
    /// to this node, and reports `NotOwner` for a group not assigned to it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn local_lease_source_reads_an_assigned_lease() {
        use crate::cluster_store::LocalLeaseSource;
        use crate::lease_group::config;
        use crate::lease_raft::LeaseRequest;
        use crate::lease_store::LeaseStore;
        use crate::node_registry::raft_id;
        use crate::raft_mesh::MeshRaftNetwork;
        use openraft::{BasicNode, Raft, ServerState};
        use std::collections::BTreeMap;
        use std::time::Duration;

        let local = raft_id(&nid("lease-node"));
        let store = LeaseStore::new();
        let source = LocalLeaseSource::new(store.clone(), local);
        let (ls, sm) = (store.clone(), store);
        let raft = Raft::new(local, config(), MeshRaftNetwork::new(), ls, sm)
            .await
            .unwrap();
        raft.initialize(BTreeMap::from([(local, BasicNode::default())]))
            .await
            .unwrap();
        raft.wait(Some(Duration::from_secs(10)))
            .state(ServerState::Leader, "leader")
            .await
            .unwrap();

        // No lease for group 7 yet → NotOwner.
        assert!(source.epoch_for(7).await.is_err());

        // Assign group 7 to this node; the owner reads its epoch locally.
        let resp = crate::lease_group::propose(
            &raft,
            LeaseRequest::Assign {
                group: 7,
                node: local,
            },
        )
        .await
        .unwrap();
        raft.wait(Some(Duration::from_secs(10)))
            .applied_index_at_least(Some(resp.log_id.index), "applied")
            .await
            .unwrap();
        assert_eq!(source.epoch_for(7).await.unwrap(), resp.data.unwrap().epoch);

        // A group assigned to another node is NotOwner to us.
        let resp = crate::lease_group::propose(
            &raft,
            LeaseRequest::Assign {
                group: 8,
                node: local.wrapping_add(1),
            },
        )
        .await
        .unwrap();
        raft.wait(Some(Duration::from_secs(10)))
            .applied_index_at_least(Some(resp.log_id.index), "applied")
            .await
            .unwrap();
        assert!(source.epoch_for(8).await.is_err());

        raft.shutdown().await.unwrap();
    }

    /// A session whose group this node does not own is refused (it belongs on the
    /// group owner — relocation, ADR 0005), surfaced as the transient `Unavailable`
    /// error (the lease may yet land here) rather than a terminal failure (ADR 0017).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn foreign_group_is_not_owned() {
        let owner = nid("owner");
        let mut p = Placement::new(owner.clone(), DEFAULT_REPLICAS);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let placement = Arc::new(RwLock::new(p));

        let store = ReplicatedSessionStore::new(GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            Arc::new(PeerReplicaTransport::new()),
            FixedLease(1),
            Arc::new(Mutex::new(ReplicaState::new())),
        ));

        let foreign = foreign_client(&placement.read().unwrap());
        let msg = Message::new(
            "t".to_string(),
            bytes::Bytes::from_static(b"x"),
            QoS::AtLeastOnce,
            false,
        );
        let err = store.enqueue(&foreign, &msg).await.unwrap_err();
        assert!(
            err.is_transient(),
            "a non-owned group must be refused as transient (lease may land here), got {err:?}"
        );
    }

    /// Takeover recovery: a new owner was a replica, so its committed copy of a key
    /// lives in the shared follower `ReplicaState`. On the key's first touch the
    /// store recovers it from a quorum of the replica set (here just this node's own
    /// copy), replays the recovered entries, and continues appending after the
    /// recovered watermark — the heart of workstream F.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn takeover_recovers_a_keys_log_from_the_shared_replica_state() {
        let owner = nid("owner");
        // A single-node group (quorum 1): recovery reads only this node's own copy.
        let placement = Arc::new(RwLock::new(Placement::new(owner.clone(), DEFAULT_REPLICAS)));
        let (_group, client) = owned_group_and_client(&placement.read().unwrap());
        let qkey = format!("q/{}", client.0);

        // This node was a replica: its follower copy already holds the committed
        // queue (offsets 1, 2), applied at some prior epoch.
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        {
            let mut r = replicas.lock().unwrap();
            for (offset, record) in [(1u64, b"m1".to_vec()), (2u64, b"m2".to_vec())] {
                r.apply(
                    3,
                    &ReplOp::Append {
                        key: qkey.clone(),
                        offset,
                        seq: offset,
                        record,
                    },
                );
            }
        }

        // This node completed its catch-up sweep long ago (it held the copy).
        stamp_current(&replicas, &placement.read().unwrap());
        let log = GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            Arc::new(PeerReplicaTransport::new()),
            FixedLease(7),
            replicas,
        );

        // First touch recovers the committed copy; the recovered entries replay.
        let got = log.read(&qkey, 0, 100).await.unwrap();
        assert_eq!(got.iter().map(|e| e.offset).collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(&got[1].record, b"m2");

        // Appends continue after the recovered watermark (no offset reuse).
        assert_eq!(log.append(&qkey, b"m3".to_vec()).await.unwrap(), 3);
        assert_eq!(log.read(&qkey, 0, 100).await.unwrap().len(), 3);
    }

    /// A follower like [`spawn_follower`] whose FIRST recovery-read waits for
    /// `reads`, and whose epoch-2 appends at offset 2 wait for `appends`: the
    /// interleaving of two concurrent first touches of one key. `held` counts the
    /// frames parked so far.
    fn spawn_gated_follower(
        transport: Arc<PeerReplicaTransport>,
        state: Arc<Mutex<ReplicaState>>,
        mut rx: mpsc::UnboundedReceiver<PeerMessage>,
        reads: tokio::sync::watch::Receiver<bool>,
        appends: tokio::sync::watch::Receiver<bool>,
        held: Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let (tx, inner) = mpsc::unbounded_channel();
        spawn_follower(transport, state, inner);
        tokio::spawn(async move {
            let mut first_read = true;
            while let Some(msg) = rx.recv().await {
                let gate = match &msg {
                    PeerMessage::ReplicaRead { .. } if first_read => {
                        first_read = false;
                        Some(reads.clone())
                    }
                    PeerMessage::Replicate {
                        epoch: 2,
                        op: ReplOp::Append { offset: 2, .. },
                        ..
                    } => Some(appends.clone()),
                    _ => None,
                };
                match gate.filter(|g| !*g.borrow()) {
                    Some(mut gate) => {
                        held.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let tx = tx.clone();
                        tokio::spawn(async move {
                            let _ = gate.wait_for(|open| *open).await;
                            let _ = tx.send(msg);
                        });
                    }
                    None => {
                        let _ = tx.send(msg);
                    }
                }
            }
        });
    }

    /// Two concurrent first touches of one key must not both recover it. In
    /// the ADR 0080 resize test (`cluster_stress::the_replication_factor_
    /// changes_live_both_ways_without_losing_an_acked_message`) touch B read
    /// the owner's copy while touch A's re-commit was halfway through retagging
    /// it, merged `[1@E.1, 2@old]` down to offset 1 (a tag regression reads as
    /// a stale tail), re-committed and seeded that, and A's full seed was then
    /// ignored: the next append reused offset 2 and overwrote an acked entry.
    /// The re-commit goes from the top down since (ADR 0094 D8) and a copy read
    /// midway merges whole, so the test asks for the turn itself: while B is at
    /// its peer reads, A sends nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_first_touches_recover_a_key_once() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        let owner = nid("owner");
        // A 3-node ring (R=3, quorum=2): owner + f1 + f2.
        let mut p = Placement::new(owner.clone(), DEFAULT_REPLICAS);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let placement = Arc::new(RwLock::new(p));
        let (_group, client) = owned_group_and_client(&placement.read().unwrap());
        let qkey = format!("q/{}", client.0);

        // Every replica holds the committed queue [m1, m2] from epoch 1.
        let seeded = || {
            let state = Arc::new(Mutex::new(ReplicaState::new()));
            for (offset, record) in [(1u64, b"m1"), (2, b"m2")] {
                assert!(state.lock().unwrap().apply(
                    1,
                    &ReplOp::Append {
                        key: qkey.clone(),
                        offset,
                        seq: offset,
                        record: record.to_vec(),
                    }
                ));
            }
            stamp_current(&state, &placement.read().unwrap());
            state
        };
        let (reads_tx, reads) = tokio::sync::watch::channel(false);
        let (appends_tx, appends) = tokio::sync::watch::channel(false);
        let held = Arc::new(AtomicUsize::new(0));
        let transport = Arc::new(PeerReplicaTransport::new());
        for node in [nid("f1"), nid("f2")] {
            let (tx, rx) = mpsc::unbounded_channel();
            transport.register(node, tx);
            spawn_gated_follower(
                transport.clone(),
                seeded(),
                rx,
                reads.clone(),
                appends.clone(),
                held.clone(),
            );
        }
        let log = Arc::new(GroupRoutedLog::new(
            owner,
            placement.clone(),
            transport,
            FixedLease(2),
            seeded(),
        ));
        // Whether `n` frames have parked within `within`.
        let parked = |n: usize, within: Duration| {
            let held = held.clone();
            async move {
                let deadline = tokio::time::Instant::now() + within;
                while held.load(Ordering::SeqCst) < n {
                    if tokio::time::Instant::now() >= deadline {
                        return false;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                true
            }
        };

        // Touch B reads the owner's copy (epoch-1 tags) and parks on its peer reads.
        let mut b = tokio::spawn({
            let (log, qkey) = (log.clone(), qkey.clone());
            async move { log.read(&qkey, 0, 100).await }
        });
        assert!(
            parked(2, Duration::from_secs(10)).await,
            "touch B never reached its peer reads"
        );
        // Without the turn, touch A recovers in full and starts re-committing at
        // epoch 2: its first frame to each follower, offset 2, parks. Serialized, A
        // waits for B instead and nothing more parks.
        let a = tokio::spawn({
            let (log, qkey) = (log.clone(), qkey.clone());
            async move { log.append(&qkey, b"m3".to_vec()).await }
        });
        assert!(
            !parked(4, Duration::from_secs(1)).await,
            "touch A re-committed while touch B was recovering the key"
        );
        // B's peer reads now see A's half-done re-commit; let B finish first if
        // it can, then release A.
        reads_tx.send(true).unwrap();
        let b_done = tokio::time::timeout(Duration::from_secs(1), &mut b).await;
        appends_tx.send(true).unwrap();
        match b_done {
            Ok(done) => drop(done.unwrap().unwrap()),
            Err(_) => drop(b.await.unwrap().unwrap()),
        }
        assert_eq!(a.await.unwrap().unwrap(), 3, "m3 appends after m1, m2");

        let records: Vec<Vec<u8>> = log
            .read(&qkey, 0, 100)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.record)
            .collect();
        assert_eq!(
            records,
            vec![b"m1".to_vec(), b"m2".to_vec(), b"m3".to_vec()],
            "the acked m2 survives two concurrent first touches"
        );
    }

    /// Exhibit ② regression (ADR 0042 T6): an entry the takeover merge ADOPTS
    /// from a single copy — here an orphan a crashed owner's partial fan-out left
    /// on this node's own follower copy — is **re-committed to a write quorum**
    /// before the key is served, at the new owner's epoch. Without the re-commit
    /// the new owner builds acked entries on top of a base only it can see, and
    /// the NEXT takeover (a read quorum missing this node) gaps out at the orphan
    /// and discards the acked tail above it. Found by the T2 simulation.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn takeover_recommits_an_adopted_orphan_to_a_write_quorum() {
        let owner = nid("owner");
        // A 3-node ring (R=3, quorum=2): owner + two live followers.
        let mut p = Placement::new(owner.clone(), DEFAULT_REPLICAS);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let placement = Arc::new(RwLock::new(p));
        let (_group, client) = owned_group_and_client(&placement.read().unwrap());
        let qkey = format!("q/{}", client.0);

        let transport = Arc::new(PeerReplicaTransport::new());
        let mut follower_states = Vec::new();
        for node in [nid("f1"), nid("f2")] {
            let state = Arc::new(Mutex::new(ReplicaState::new()));
            let (tx, rx) = mpsc::unbounded_channel();
            transport.register(node, tx);
            spawn_follower(transport.clone(), state.clone(), rx);
            follower_states.push(state);
        }

        // The old owner (epoch 1) crashed mid-fan-out: its orphan reached only
        // THIS node's follower copy. The recovery merge will adopt it (it is
        // contiguous — indistinguishable from a committed entry).
        let local = Arc::new(Mutex::new(ReplicaState::new()));
        assert!(local.lock().unwrap().apply(
            1,
            &ReplOp::Append {
                key: qkey.clone(),
                offset: 1,
                seq: 1,
                record: b"orphan".to_vec(),
            }
        ));

        let log = GroupRoutedLog::new(owner, placement, transport, FixedLease(2), local);

        // First touch after the takeover: the orphan is adopted AND re-committed.
        let served = log.read(&qkey, 0, 100).await.unwrap();
        assert_eq!(served.iter().map(|e| e.offset).collect::<Vec<_>>(), vec![1]);
        assert_eq!(&served[0].record, b"orphan");

        // The adopted base now lives on BOTH followers, at the new epoch's fence:
        // any future read quorum sees it — no gap, no discarded acked tail.
        for (i, follower) in follower_states.iter().enumerate() {
            let f = follower.lock().unwrap();
            let entries = f.entries(&qkey);
            assert_eq!(
                entries.iter().map(|e| e.offset).collect::<Vec<_>>(),
                vec![1],
                "follower {i} must hold the re-committed orphan"
            );
            assert_eq!(&entries[0].record, b"orphan");
            assert_eq!(
                f.fence_for_key(&qkey),
                2,
                "the re-commit advances follower {i}'s group fence to the new epoch"
            );
        }
    }

    /// Exhibit ④ regression (ADR 0042 T8): the owner's quorum self-ack is
    /// **durable** — an append acked via {owner, one follower} survives the
    /// owner's crash-and-restart even when that follower is down at recovery,
    /// because the owner's own durable replica copy (which its recovery read
    /// consults) received the entry before the self-ack counted. Before the fix
    /// the self-ack was the volatile `ClusterLog` cache: the same recovery read
    /// {restarted-owner(empty), other-follower(empty)} merged empty and the
    /// acked entry was gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_acked_append_survives_owner_restart_via_its_durable_self_copy() {
        use std::sync::atomic::{AtomicU64, Ordering};

        let owner = nid("owner");
        // A 3-node ring (R=3, quorum=2): owner + f1 (up) + f2 (down for now).
        let mut p = Placement::new(owner.clone(), DEFAULT_REPLICAS);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let placement = Arc::new(RwLock::new(p));
        let (_group, client) = owned_group_and_client(&placement.read().unwrap());
        let qkey = format!("q/{}", client.0);

        let transport = Arc::new(PeerReplicaTransport::new());
        let f1_state = Arc::new(Mutex::new(ReplicaState::new()));
        let (f1_tx, f1_rx) = mpsc::unbounded_channel();
        transport.register(nid("f1"), f1_tx);
        spawn_follower(transport.clone(), f1_state.clone(), f1_rx);

        // The node's own durable replica copy — it survives the "restart" below.
        let local = Arc::new(Mutex::new(ReplicaState::new()));

        let epoch = Arc::new(AtomicU64::new(2));
        let log = GroupRoutedLog::new(
            owner,
            placement,
            transport.clone(),
            BumpableLease(epoch.clone()),
            local.clone(),
        );

        // Acked with f2 down: quorum = the owner's DURABLE self-ack + f1.
        assert_eq!(log.append(&qkey, b"precious".to_vec()).await.unwrap(), 1);
        assert_eq!(
            local.lock().unwrap().entries(&qkey).len(),
            1,
            "the self-ack was durable: the entry is in the owner's own copy"
        );

        // Owner crashes and restarts; f1 is now down and f2 up — the recovery
        // read is {own durable copy, f2}, which before the fix held nothing.
        transport.fail_node(&nid("f1"));
        let f2_state = Arc::new(Mutex::new(ReplicaState::new()));
        let (f2_tx, f2_rx) = mpsc::unbounded_channel();
        transport.register(nid("f2"), f2_tx);
        spawn_follower(transport.clone(), f2_state.clone(), f2_rx);
        epoch.store(3, Ordering::Relaxed); // the restart won a fresh lease epoch

        let served = log.read(&qkey, 0, 100).await.unwrap();
        assert_eq!(
            served.iter().map(|e| e.offset).collect::<Vec<_>>(),
            vec![1],
            "the acked entry survived the restart via the owner's durable copy"
        );
        assert_eq!(&served[0].record, b"precious");
        // And the takeover re-commit (T6) spread it back to a quorum: f2 has it.
        assert_eq!(f2_state.lock().unwrap().entries(&qkey).len(), 1);
    }

    /// Exhibit ②'s second face (ADR 0042 T6, found when the T2 sim's waiver
    /// lifted): a fully-truncated queue legitimately merges **empty**, but the
    /// new owner must NOT restart its offset space at 1 — some replica's durable
    /// truncation watermark sits above it, and any later recovery reading that
    /// replica silently drops every new acked write at or below the watermark.
    /// The recovered offset space continues above the reads' truncation floor.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn recovery_of_a_truncated_key_continues_offsets_above_the_watermark() {
        let owner = nid("owner");
        // A single-node group (quorum 1): recovery reads only this node's copy.
        let placement = Arc::new(RwLock::new(Placement::new(owner.clone(), DEFAULT_REPLICAS)));
        let (_group, client) = owned_group_and_client(&placement.read().unwrap());
        let qkey = format!("q/{}", client.0);

        // The queue was fully drained under the old owner: entries 1..=2 acked by
        // the client and truncated away — the follower copy holds only the
        // truncation watermark.
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        {
            let mut r = replicas.lock().unwrap();
            for (offset, record) in [(1u64, b"m1".to_vec()), (2u64, b"m2".to_vec())] {
                r.apply(
                    3,
                    &ReplOp::Append {
                        key: qkey.clone(),
                        offset,
                        seq: offset,
                        record,
                    },
                );
            }
            r.apply(
                3,
                &ReplOp::Truncate {
                    key: qkey.clone(),
                    up_to: 2,
                },
            );
            assert_eq!(r.watermark(&qkey), 2);
            assert!(r.entries(&qkey).is_empty());
        }

        // An established node (its sweep completed while it held the copy).
        stamp_current(&replicas, &placement.read().unwrap());
        let log = GroupRoutedLog::new(
            owner,
            placement,
            Arc::new(PeerReplicaTransport::new()),
            FixedLease(7),
            replicas,
        );

        // The recovery merge is empty — correct — but the next append must land
        // ABOVE the watermark, not restart at 1 (which any later merge including
        // this replica would silently drop).
        assert_eq!(log.read(&qkey, 0, 100).await.unwrap().len(), 0);
        assert_eq!(log.append(&qkey, b"m3".to_vec()).await.unwrap(), 3);
        let served = log.read(&qkey, 0, 100).await.unwrap();
        assert_eq!(served.iter().map(|e| e.offset).collect::<Vec<_>>(), vec![3]);
    }

    /// Recovery **fails closed**: when a quorum of the replica set cannot be read, the new
    /// owner must NOT fabricate an empty (clean) log — it returns `NoQuorum` so the attach
    /// retries (the error is classified transient, so ADR 0017's `recover_until_ready` waits
    /// rather than downgrading). A committed entry could live only on an unreachable replica;
    /// serving an empty log would silently drop it and wipe a durable session. This guards
    /// the "merge a quorum or refuse" contract in [`recover_key`](super::GroupRoutedLog).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn recovery_below_quorum_fails_closed_with_noquorum() {
        let owner = nid("owner");
        // A 3-node ring (R=3, quorum=2): owner + two followers that are NOT reachable.
        let mut p = Placement::new(owner.clone(), DEFAULT_REPLICAS);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let placement = Arc::new(RwLock::new(p));
        let (_group, client) = owned_group_and_client(&placement.read().unwrap());
        let qkey = format!("q/{}", client.0);

        // This node's own committed copy DOES hold an entry — so recovery is not blocked by
        // missing local data; it is blocked purely by being unable to reach a quorum, which
        // is exactly the case where fabricating an empty log would be unsafe.
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        replicas.lock().unwrap().apply(
            3,
            &ReplOp::Append {
                key: qkey.clone(),
                offset: 1,
                seq: 1,
                record: b"m1".to_vec(),
            },
        );

        // A transport with NO followers registered: each peer recovery-read resolves to
        // `None` immediately ("replica not connected", repl_net.rs), so only this node's own
        // read is available — 1 of the required 2.
        let log = GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            Arc::new(PeerReplicaTransport::new()),
            FixedLease(7),
            replicas,
        );

        // First touch attempts recovery, cannot reach a quorum, and refuses to serve.
        let err = log.read(&qkey, 0, 100).await.unwrap_err();
        assert!(
            matches!(err, mqtt_storage::repl::ReplError::NoQuorum),
            "below quorum, recovery must fail closed with NoQuorum (never an empty log); got {err:?}"
        );
        // And the log says which invariant refused, for the key's group (issue #1049).
        assert_eq!(
            refusals(&log),
            vec![(
                super::group_of_key(&qkey),
                super::RecoveryRefusal::BelowQuorum
            )]
        );
    }

    /// The `(group, refusal)` pairs `log` has warned about (issue #1049), in order.
    fn refusals<S: LeaseSource, T: super::ReplicaTransport + Clone + 'static>(
        log: &GroupRoutedLog<S, T>,
    ) -> Vec<(GroupId, super::RecoveryRefusal)> {
        let mut seen: Vec<_> = log
            .refusals_warned
            .lock()
            .unwrap()
            .keys()
            .copied()
            .collect();
        seen.sort_by_key(|(g, r)| (*g, r.as_str()));
        seen
    }

    /// A lease source that also reports a replication record, as the lease
    /// store does (ADR 0080 §4).
    #[derive(Debug)]
    struct LeaseWithRecord(Epoch, crate::lease_raft::ReplicationRecord);

    #[async_trait]
    impl LeaseSource for LeaseWithRecord {
        async fn epoch_for(&self, _group: GroupId) -> Result<Epoch, mqtt_storage::repl::ReplError> {
            Ok(self.0)
        }

        async fn lease_for(
            &self,
            _group: GroupId,
        ) -> Result<
            (Epoch, Option<crate::lease_raft::ReplicationRecord>),
            mqtt_storage::repl::ReplError,
        > {
            Ok((self.0, Some(self.1)))
        }
    }

    /// ADR 0080 §4, end to end through the store: the log follows the record
    /// read WITH the lease epoch, not the factor placement last adopted. During a
    /// 3 → 2 shrink, the owner plus the member being dropped are a majority of the
    /// old set but not of the new one, so neither recovery nor an append may
    /// complete on them; with the kept member they do, and once the change
    /// commits the log is rebuilt over the two-member set.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_joint_epoch_needs_a_quorum_of_the_new_set_too() {
        use crate::lease_raft::{ReplicaChange, ReplicationRecord};
        let owner = nid("owner");
        // Placement still at 2: the record, not the adopted factor, decides.
        let mut p = Placement::new(owner.clone(), 2);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let (group, client) = owned_group_and_client(&p);
        let set = p.group_replica_set_of_width(group, 3);
        let (kept, dropped) = (set[1].clone(), set[2].clone());
        let placement = Arc::new(RwLock::new(p));
        let joint = ReplicationRecord {
            replicas: Some(3),
            change: Some(ReplicaChange {
                from: 3,
                to: 2,
                since: 4,
            }),
        };
        let qkey = format!("q/{}", client.0);
        let msg = Message::new(
            "t".to_string(),
            bytes::Bytes::from_static(b"durable"),
            QoS::AtLeastOnce,
            false,
        );

        // Wire only `reachable`; the owner's own copy is stamped current for the
        // joint set, so recovery has its complete anchor.
        let build = |reachable: &NodeId, record: ReplicationRecord| {
            let transport = Arc::new(PeerReplicaTransport::new());
            let (tx, rx) = mpsc::unbounded_channel();
            transport.register(reachable.clone(), tx);
            spawn_follower(
                transport.clone(),
                Arc::new(Mutex::new(ReplicaState::new())),
                rx,
            );
            let own = Arc::new(Mutex::new(ReplicaState::new()));
            own.lock()
                .unwrap()
                .mark_groups_current(&[(group, set.clone())]);
            GroupRoutedLog::new(
                owner.clone(),
                placement.clone(),
                transport,
                LeaseWithRecord(5, record),
                own,
            )
        };

        // Before the change, the owner and `dropped` are a quorum of three.
        let before = ReplicatedSessionStore::new(build(
            &dropped,
            ReplicationRecord {
                replicas: Some(3),
                change: None,
            },
        ));
        before.ensure_session(&client).await.unwrap();
        before.enqueue(&client, &msg).await.unwrap();

        let only_dropped = ReplicatedSessionStore::new(build(&dropped, joint));
        let _ = only_dropped.ensure_session(&client).await;
        assert!(
            only_dropped.enqueue(&client, &msg).await.is_err(),
            "the old set's majority alone must not serve a joint group"
        );

        let with_kept = build(&kept, joint);
        let log = with_kept.log_for_key(&qkey, true).await.unwrap();
        assert!(log.quorum_rule().is_joint());
        let with_kept = ReplicatedSessionStore::new(with_kept);
        with_kept.ensure_session(&client).await.unwrap();
        with_kept.enqueue(&client, &msg).await.unwrap();

        // Committed at 2: the set narrows to [owner, kept] and the rule is a
        // plain majority of it.
        let committed = build(
            &kept,
            ReplicationRecord {
                replicas: Some(2),
                change: None,
            },
        );
        let log = committed.log_for_key(&qkey, true).await.unwrap();
        assert!(!log.quorum_rule().is_joint());
        assert_eq!(log.quorum(), 2);
    }

    /// #755: the #390 roster fallback on a newcomer whose own view of the durable
    /// roster is still the empty one from before it joined. The group's set is two
    /// data-less newcomers, the key's only copy sits on an old member outside it,
    /// and "every roster member answered" is vacuously true of an empty roster:
    /// the fallback used to read nobody and serve an empty queue as the key's
    /// whole history. A roster that does not name this node must be refused; once
    /// it does, the sweep reads the old member and recovers the entry, even while
    /// a member of the set is not back on the roster yet (#758).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_roster_from_before_this_node_joined_cannot_certify_an_empty_history() {
        use std::collections::BTreeSet;
        let (new, mate, old) = (nid("new"), nid("mate"), nid("old"));
        let mut p = Placement::new(new.clone(), 2);
        p.observe(&mate, MemberState::Alive, "mate:7000", None);
        p.observe(&old, MemberState::Alive, "old:7000", None);
        let client = (0..100_000)
            .map(|i| format!("roster-{i}"))
            .find(|c| {
                let set = p.group_replica_set(group_of(c));
                set.first() == Some(&new) && set.contains(&mate)
            })
            .expect("a group `new` owns with `mate`");
        let qkey = format!("q/{client}");

        // `mate` is a newcomer too: hollow, never complete. `old` holds the entry.
        let transport = Arc::new(PeerReplicaTransport::new());
        let mate_state = Arc::new(Mutex::new(ReplicaState::new()));
        let old_state = Arc::new(Mutex::new(ReplicaState::new()));
        old_state.lock().unwrap().apply(
            2,
            &ReplOp::Append {
                key: qkey.clone(),
                offset: 1,
                seq: 1,
                record: b"acked".to_vec(),
            },
        );
        for (node, state, complete) in [(&mate, &mate_state, false), (&old, &old_state, true)] {
            let (tx, mut rx) = mpsc::unbounded_channel();
            transport.register(node.clone(), tx);
            let transport = transport.clone();
            let state = state.clone();
            tokio::spawn(async move {
                while let Some(msg) = rx.recv().await {
                    match msg {
                        PeerMessage::Replicate {
                            req_id, epoch, op, ..
                        } => {
                            let ok = state.lock().unwrap().apply(epoch, &op);
                            transport.complete_ack(req_id, ok);
                        }
                        PeerMessage::ReplicaRead { req_id, key } => {
                            let (watermark, entries) = {
                                let s = state.lock().unwrap();
                                let entries = s
                                    .epoch_entries(&key)
                                    .into_iter()
                                    .map(|e| crate::peer::ReplicaEntryWire {
                                        offset: e.offset,
                                        epoch: e.epoch,
                                        seq: e.seq,
                                        record: e.record,
                                    })
                                    .collect();
                                (s.watermark(&key), entries)
                            };
                            transport.complete_read(req_id, watermark, complete, entries);
                        }
                        _ => {}
                    }
                }
            });
        }
        let placement = Arc::new(RwLock::new(p));
        let log = GroupRoutedLog::new(
            new.clone(),
            placement.clone(),
            transport,
            FixedLease(7),
            Arc::new(Mutex::new(ReplicaState::new())),
        );

        // Not yet caught up the lease log: the roster is the empty one.
        placement
            .write()
            .unwrap()
            .set_durable_roster(BTreeSet::new(), 0);
        assert!(
            matches!(
                log.read(&qkey, 0, 10).await,
                Err(mqtt_storage::repl::ReplError::NoQuorum)
            ),
            "an empty roster must not certify an empty history"
        );

        // Caught up on this node's own admission, while `mate` (a member of the
        // set, just back from the dead) is not re-admitted yet: `old` is swept and
        // the entry is back. `mate` missing from the roster must not refuse.
        placement
            .write()
            .unwrap()
            .set_durable_roster([new, old].into_iter().collect(), 0);
        let recovered = log.read(&qkey, 0, 10).await.unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].record, b"acked");
    }

    /// ADR 0043 P1, the empty-joiner face of the hazard: an owner that has not
    /// completed its catch-up sweep (no durable caught-up stamp for the group)
    /// must not treat its own EMPTY copy as proof a key has no history — the
    /// history may live entirely on nodes it has not caught up from. Recovery
    /// fails closed until the boot sweep stamps the group; then the same read
    /// serves the (actually) fresh key.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unstamped_owner_cannot_fabricate_an_empty_log() {
        let owner = nid("owner");
        let placement = Arc::new(RwLock::new(Placement::new(owner.clone(), DEFAULT_REPLICAS)));
        let (_group, client) = owned_group_and_client(&placement.read().unwrap());
        let qkey = format!("q/{}", client.0);

        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        let log = GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            Arc::new(PeerReplicaTransport::new()),
            FixedLease(1),
            replicas.clone(),
        );

        // Before the sweep stamps: the empty copy is not an anchor. Fail closed.
        let err = log.read(&qkey, 0, 100).await.unwrap_err();
        assert!(
            matches!(err, mqtt_storage::repl::ReplError::NoQuorum),
            "an unstamped empty copy must not fabricate a clean log, got {err:?}"
        );

        // The boot sweep stamps the (self-only) sets; the fresh key now serves.
        stamp_current(&replicas, &placement.read().unwrap());
        assert_eq!(log.read(&qkey, 0, 100).await.unwrap().len(), 0);
        assert_eq!(log.append(&qkey, b"m1".to_vec()).await.unwrap(), 1);
    }

    /// ADR 0043 §1, issue #1218: a copy that has not caught up counts toward no quorum,
    /// recovery reads included. The lease has moved to a joiner, whose own copy is empty
    /// and was never stamped current. f1 is gap-free but missed the session record's
    /// last write: it applied the truncate that followed it, so it holds nothing above
    /// its low-water. f2 holds the record. A read that counts the joiner's own copy stops
    /// at the joiner and f1, takes f1's empty copy for the whole history, and the resume
    /// answers session present 0 while f2 still holds the session. Only f1 and f2 can
    /// vouch for the history, so the read has to wait for both. The clock is paused,
    /// so f2's delay is virtual and its answers always come after f1's.
    #[tokio::test(start_paused = true)]
    async fn a_joiners_own_copy_does_not_make_up_a_recovery_quorum() {
        use mqtt_storage::SessionClaim;
        let owner = nid("owner");
        // A 3-node ring (R=3, quorum=2): owner + two followers.
        let mut p = Placement::new(owner.clone(), DEFAULT_REPLICAS);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let placement = Arc::new(RwLock::new(p));
        let (_group, client) = owned_group_and_client(&placement.read().unwrap());
        let mkey = format!("m/{}", client.0);
        let subscription = mqtt_core::Subscription {
            filter: "plant/#".into(),
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            sub_id: None,
        };

        // Before the move, at epoch 3: the session is created (offset 1) and subscribes
        // (offset 2, truncating 1). Every copy applies every write.
        let f2_state = Arc::new(Mutex::new(ReplicaState::new()));
        {
            let transport = Arc::new(PeerReplicaTransport::new());
            for (node, state) in [
                (nid("f1"), Arc::new(Mutex::new(ReplicaState::new()))),
                (nid("f2"), f2_state.clone()),
            ] {
                let (tx, rx) = mpsc::unbounded_channel();
                transport.register(node, tx);
                spawn_follower(transport.clone(), state, rx);
            }
            let before = ReplicatedSessionStore::new(GroupRoutedLog::new(
                owner.clone(),
                placement.clone(),
                transport,
                FixedLease(3),
                Arc::new(Mutex::new(ReplicaState::new())),
            ));
            assert_eq!(
                before.claim_session(&client, "alice").await.unwrap(),
                SessionClaim::Granted { present: false }
            );
            before
                .set_subscriptions(&client, std::slice::from_ref(&subscription))
                .await
                .unwrap();
        }
        assert_eq!(
            f2_state.lock().unwrap().entries(&mkey).len(),
            1,
            "f2 holds the session record"
        );

        // After the move, at epoch 7. f1 missed the record's last write but applied the
        // truncate after it: its copy is empty above low-water 1, which passes for
        // complete. f2 answers after f1, as a busier replica does.
        let transport = Arc::new(PeerReplicaTransport::new());
        let mut f1 = ReplicaState::new();
        assert!(f1.apply(
            3,
            &ReplOp::Truncate {
                key: mkey.clone(),
                up_to: 1,
            }
        ));
        assert!(f1.complete(&mkey) && f1.entries(&mkey).is_empty());
        let (f1_tx, f1_rx) = mpsc::unbounded_channel();
        transport.register(nid("f1"), f1_tx);
        spawn_follower(transport.clone(), Arc::new(Mutex::new(f1)), f1_rx);
        let (f2_tx, mut f2_link) = mpsc::unbounded_channel();
        transport.register(nid("f2"), f2_tx);
        let (f2_in, f2_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(msg) = f2_link.recv().await {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                if f2_in.send(msg).is_err() {
                    break;
                }
            }
        });
        spawn_follower(transport.clone(), f2_state.clone(), f2_rx);
        // The new owner's own copy: empty and never stamped current, a joiner's.
        let after = ReplicatedSessionStore::new(GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            transport,
            FixedLease(7),
            Arc::new(Mutex::new(ReplicaState::new())),
        ));

        assert_eq!(
            after.claim_session(&client, "alice").await.unwrap(),
            SessionClaim::Granted { present: true },
            "the resume finds the session f2 holds"
        );
        assert_eq!(
            after.subscriptions(&client).await.unwrap().len(),
            1,
            "and its subscription"
        );
    }

    /// The fall-through of the read above: the lease has moved to a joiner, f1 holds the
    /// whole history, and f2 is wedged, its link up but never answering. The joiner's own
    /// copy vouches for nothing, so f1 alone is short of a quorum of vouching copies, and
    /// the read waits for f2 until the RPC timeout gives up on it. With every replica
    /// reported, the merge rests on f1, the one complete copy, and the resume finds the
    /// session. The wait is what not trusting the joiner's copy costs while a replica is
    /// wedged; the clock is paused, so the test does not pay it.
    #[tokio::test(start_paused = true)]
    async fn a_joiner_recovers_from_one_complete_copy_after_a_wedged_peer_times_out() {
        use mqtt_storage::SessionClaim;
        let owner = nid("owner");
        // A 3-node ring (R=3, quorum=2): owner + two followers.
        let mut p = Placement::new(owner.clone(), DEFAULT_REPLICAS);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let placement = Arc::new(RwLock::new(p));
        let (_group, client) = owned_group_and_client(&placement.read().unwrap());
        let mkey = format!("m/{}", client.0);
        let subscription = mqtt_core::Subscription {
            filter: "plant/#".into(),
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            sub_id: None,
        };

        // Before the move, at epoch 3: the session and its subscription reach every copy.
        let f1_state = Arc::new(Mutex::new(ReplicaState::new()));
        {
            let transport = Arc::new(PeerReplicaTransport::new());
            for (node, state) in [
                (nid("f1"), f1_state.clone()),
                (nid("f2"), Arc::new(Mutex::new(ReplicaState::new()))),
            ] {
                let (tx, rx) = mpsc::unbounded_channel();
                transport.register(node, tx);
                spawn_follower(transport.clone(), state, rx);
            }
            let before = ReplicatedSessionStore::new(GroupRoutedLog::new(
                owner.clone(),
                placement.clone(),
                transport,
                FixedLease(3),
                Arc::new(Mutex::new(ReplicaState::new())),
            ));
            assert_eq!(
                before.claim_session(&client, "alice").await.unwrap(),
                SessionClaim::Granted { present: false }
            );
            before
                .set_subscriptions(&client, std::slice::from_ref(&subscription))
                .await
                .unwrap();
        }
        {
            let f1 = f1_state.lock().unwrap();
            assert!(
                f1.complete(&mkey) && f1.entries(&mkey).len() == 1,
                "f1 holds the session record, gap-free"
            );
        }

        // After the move, at epoch 7. f1 answers. f2's link is registered and nothing
        // ever reads it, so every request to f2 waits for a reply that never comes.
        let transport = Arc::new(PeerReplicaTransport::new());
        let (f1_tx, f1_rx) = mpsc::unbounded_channel();
        transport.register(nid("f1"), f1_tx);
        spawn_follower(transport.clone(), f1_state, f1_rx);
        let (f2_tx, _f2_wedged) = mpsc::unbounded_channel();
        transport.register(nid("f2"), f2_tx);
        // The new owner's own copy: empty and never stamped current, a joiner's.
        let after = ReplicatedSessionStore::new(GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            transport,
            FixedLease(7),
            Arc::new(Mutex::new(ReplicaState::new())),
        ));

        let started = tokio::time::Instant::now();
        assert_eq!(
            after.claim_session(&client, "alice").await.unwrap(),
            SessionClaim::Granted { present: true },
            "the resume finds the session f1 holds"
        );
        assert!(
            started.elapsed() >= crate::repl_net::DEFAULT_RPC_TIMEOUT,
            "the read gave up on f2 only at the RPC timeout, after {:?}",
            started.elapsed()
        );
        assert_eq!(
            after.subscriptions(&client).await.unwrap().len(),
            1,
            "and its subscription"
        );
    }

    /// ADR 0043 P1: recovery refuses a quorum assembled entirely from HOLLOW copies.
    /// Every read reaching quorum here has a gap (entries above a hole none of them
    /// received); merging them would silently truncate the missing history, so the
    /// gate fails closed with `NoQuorum` — until a complete copy joins the reads,
    /// at which point the same recovery serves the full log.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn recovery_refuses_a_quorum_of_hollow_replicas() {
        let owner = nid("owner");
        // A 3-node ring (R=3, quorum=2): owner + two followers.
        let mut p = Placement::new(owner.clone(), DEFAULT_REPLICAS);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let placement = Arc::new(RwLock::new(p));
        let (_group, client) = owned_group_and_client(&placement.read().unwrap());
        let qkey = format!("q/{}", client.0);

        let hollow = |key: &str| {
            // Offset 2 above a hole at 1: a joiner that caught only the newest append.
            let mut s = ReplicaState::new();
            assert!(s.apply(
                3,
                &ReplOp::Append {
                    key: key.to_string(),
                    offset: 2,
                    seq: 2,
                    record: b"m2".to_vec(),
                }
            ));
            assert!(!s.complete(key));
            s
        };

        // This node's own copy is hollow, and so is the one reachable follower.
        let transport = Arc::new(PeerReplicaTransport::new());
        let f1_state = Arc::new(Mutex::new(hollow(&qkey)));
        let (f1_tx, f1_rx) = mpsc::unbounded_channel();
        transport.register(nid("f1"), f1_tx);
        spawn_follower(transport.clone(), f1_state.clone(), f1_rx);

        let log = GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            transport.clone(),
            FixedLease(7),
            Arc::new(Mutex::new(hollow(&qkey))),
        );

        // Quorum (2 of 3) is readable — but every read is hollow. Fail closed.
        let err = log.read(&qkey, 0, 100).await.unwrap_err();
        assert!(
            matches!(err, mqtt_storage::repl::ReplError::NoQuorum),
            "a merge with no complete read must refuse (ADR 0043 P1), got {err:?}"
        );
        // Every copy hollow, and no roster to sweep: said as such (issue #1049).
        assert_eq!(
            refusals(&log),
            vec![(
                super::group_of_key(&qkey),
                super::RecoveryRefusal::RosterUnknown
            )]
        );

        // A complete copy (f2, holding 1..=2) joins the reads: recovery now serves
        // the FULL history, including the offset every hollow copy lacked.
        let mut full = ReplicaState::new();
        for off in 1..=2u64 {
            assert!(full.apply(
                3,
                &ReplOp::Append {
                    key: qkey.clone(),
                    offset: off,
                    seq: off,
                    record: format!("m{off}").into_bytes(),
                }
            ));
        }
        let (f2_tx, f2_rx) = mpsc::unbounded_channel();
        transport.register(nid("f2"), f2_tx);
        spawn_follower(transport.clone(), Arc::new(Mutex::new(full)), f2_rx);

        let served = log.read(&qkey, 0, 100).await.unwrap();
        assert_eq!(
            served.iter().map(|e| e.offset).collect::<Vec<_>>(),
            vec![1, 2],
            "with a complete anchor the merge serves the whole history"
        );
    }

    /// ADR 0043 P1, the laptop→server sell at the store seam: a group written when
    /// the cluster was ONE node (replica set = the owner, quorum 1) re-replicates
    /// its history when the ring grows to three — the replica-set change rebuilds
    /// the cached group log, recovery re-commits to the NEW set, and the joiners'
    /// copies end up complete. This is the same path a `ReplicaCatchUp` request
    /// drives through [`CatchUpSource::catch_up_key`].
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn growing_a_one_node_group_back_fills_the_joiners() {
        use crate::durable_plane::CatchUpSource;

        let owner = nid("owner");
        // Pick a client whose group the founder still OWNS in the grown 3-node
        // ring (growth moves ~2/3 of the groups to the joiners — those move under
        // P2's eager migration; P1 is about the groups whose owner stays put but
        // whose replica set gains members).
        let (_group, client) = {
            let mut grown = Placement::new(owner.clone(), DEFAULT_REPLICAS);
            grown.observe(&nid("f1"), MemberState::Alive, "x:7000", None);
            grown.observe(&nid("f2"), MemberState::Alive, "x:7000", None);
            owned_group_and_client(&grown)
        };
        let qkey = format!("q/{}", client.0);
        // Lifetime as a laptop: single member, so every group's set is {owner}.
        let placement = Arc::new(RwLock::new(Placement::new(owner.clone(), DEFAULT_REPLICAS)));

        let transport = Arc::new(PeerReplicaTransport::new());
        let local = Arc::new(Mutex::new(ReplicaState::new()));
        // The laptop's boot sweep stamped its (self-only) sets long ago.
        stamp_current(&local, &placement.read().unwrap());
        let log = GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            transport.clone(),
            FixedLease(1),
            local.clone(),
        );

        // Two entries committed at quorum 1 — history only the laptop holds.
        assert_eq!(log.append(&qkey, b"m1".to_vec()).await.unwrap(), 1);
        assert_eq!(log.append(&qkey, b"m2".to_vec()).await.unwrap(), 2);

        // The cluster grows 1→3; the two joiners connect.
        let mut follower_states = Vec::new();
        for node in [nid("f1"), nid("f2")] {
            placement
                .write()
                .unwrap()
                .observe(&node, MemberState::Alive, "x:7000", None);
            let state = Arc::new(Mutex::new(ReplicaState::new()));
            let (tx, rx) = mpsc::unbounded_channel();
            transport.register(node, tx);
            spawn_follower(transport.clone(), state.clone(), rx);
            follower_states.push(state);
        }
        // The founder's sweep re-stamps against the grown set: its copies are
        // gap-free and the joiners answered discovery, so it stays the anchor
        // recovery needs while the joiners are still hollow.
        stamp_current(&local, &placement.read().unwrap());

        // A joiner's sweep asks the owner to catch the key up (the plane routes
        // `ReplicaCatchUp` here): the ring change rebuilds the cached log over the
        // new set and the committed history re-commits to it.
        log.catch_up_key(&qkey).await;

        for (i, state) in follower_states.iter().enumerate() {
            let s = state.lock().unwrap();
            assert_eq!(
                s.entries(&qkey)
                    .iter()
                    .map(|e| e.offset)
                    .collect::<Vec<_>>(),
                vec![1, 2],
                "joiner f{} must hold the laptop-era history",
                i + 1
            );
            assert!(s.complete(&qkey), "the back-filled copy is complete");
        }

        // And the grown group still serves + appends (now at quorum 2).
        assert_eq!(log.append(&qkey, b"m3".to_vec()).await.unwrap(), 3);
        assert_eq!(log.read(&qkey, 0, 100).await.unwrap().len(), 3);
    }

    /// When a group's lease epoch advances (ownership lost then regained), the cached
    /// `ClusterLog` — which writes at the stale epoch and would be fenced by followers
    /// forever — is rebuilt at the new epoch and the group's keys are re-recovered
    /// from the replica set. Without the rebuild the second read would return the
    /// stale recovered range, never seeing the entry committed under the new owner.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_higher_lease_epoch_rebuilds_and_re_recovers_the_log() {
        use std::sync::atomic::{AtomicU64, Ordering};

        let owner = nid("owner");
        // Single-node group (quorum 1): recovery reads only this node's own copy.
        let placement = Arc::new(RwLock::new(Placement::new(owner.clone(), DEFAULT_REPLICAS)));
        let (_group, client) = owned_group_and_client(&placement.read().unwrap());
        let qkey = format!("q/{}", client.0);

        // This node's follower copy holds the committed queue (offsets 1, 2).
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        {
            let mut r = replicas.lock().unwrap();
            for (offset, record) in [(1u64, b"m1".to_vec()), (2u64, b"m2".to_vec())] {
                r.apply(
                    3,
                    &ReplOp::Append {
                        key: qkey.clone(),
                        offset,
                        seq: offset,
                        record,
                    },
                );
            }
        }

        // An established node (its sweep completed while it held the copy).
        stamp_current(&replicas, &placement.read().unwrap());
        let epoch = Arc::new(AtomicU64::new(3));
        let log = GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            Arc::new(PeerReplicaTransport::new()),
            BumpableLease(epoch.clone()),
            replicas.clone(),
        );

        // At epoch 3 the log recovers [1, 2].
        let got = log.read(&qkey, 0, 100).await.unwrap();
        assert_eq!(got.iter().map(|e| e.offset).collect::<Vec<_>>(), vec![1, 2]);

        // Ownership was lost then regained at a higher epoch; meanwhile a committed
        // entry (offset 3) landed in this node's replica copy. Bumping the epoch must
        // rebuild the log and re-recover, picking up offset 3 the stale cached log
        // would never see.
        replicas.lock().unwrap().apply(
            7,
            &ReplOp::Append {
                key: qkey.clone(),
                offset: 3,
                seq: 3,
                record: b"m3".to_vec(),
            },
        );
        epoch.store(7, Ordering::Relaxed);

        let got = log.read(&qkey, 0, 100).await.unwrap();
        assert_eq!(
            got.iter().map(|e| e.offset).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(&got[2].record, b"m3");
    }

    // -----------------------------------------------------------------------
    // ADR 0037 P2: the retained keyspace (`r/<topic>`) over the group log.
    // Topics route by the same string hashing as client ids (the router recovers
    // the placement key from `key[2..]`), so the owned/foreign pickers above
    // double as topic pickers via the client string.
    // -----------------------------------------------------------------------

    /// A retained set commits through the topic's group: quorum-replicated to the
    /// followers, compacted to the last value (on the followers too — the truncate
    /// propagates), and reporting the `(epoch, offset)` convergence token of the
    /// lease it committed under.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_retained_set_commits_through_the_group_and_replicates() {
        let owner = nid("owner");
        // A 3-node ring (R=3, quorum=2): owner + two followers.
        let mut p = Placement::new(owner.clone(), DEFAULT_REPLICAS);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let placement = Arc::new(RwLock::new(p));

        let transport = Arc::new(PeerReplicaTransport::new());
        let f1_state = Arc::new(Mutex::new(ReplicaState::new()));
        let f2_state = Arc::new(Mutex::new(ReplicaState::new()));
        for (node, state) in [(nid("f1"), &f1_state), (nid("f2"), &f2_state)] {
            let (tx, rx) = mpsc::unbounded_channel();
            transport.register(node, tx);
            spawn_follower(transport.clone(), state.clone(), rx);
        }

        let log = Arc::new(GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            transport.clone(),
            FixedLease(1),
            Arc::new(Mutex::new(ReplicaState::new())),
        ));
        let retained = ReplicatedRetained::new(log.clone());
        let topic = owned_group_and_client(&placement.read().unwrap()).1 .0;

        assert_eq!(
            retained
                .set(
                    &topic,
                    b"v1",
                    1,
                    &mqtt_storage::app_props::AppProps::default(),
                    None,
                )
                .await
                .unwrap(),
            (1, 1),
            "the token is the committing lease epoch and the assigned offset"
        );
        assert_eq!(
            retained
                .set(
                    &topic,
                    b"v2",
                    1,
                    &mqtt_storage::app_props::AppProps::default(),
                    None,
                )
                .await
                .unwrap(),
            (1, 2)
        );

        // The owner serves exactly the compacted last value, under its token.
        let e = retained.get(&topic).await.unwrap().unwrap();
        assert_eq!(e.payload, b"v2");
        assert_eq!(e.token(), (1, 2));
        let rkey = format!("r/{topic}");
        assert_eq!(log.live_range(&rkey).await.unwrap(), Some((2, 2)));

        // Durable on the followers: the commit reached a quorum — the leader plus at
        // least ONE follower — so at least one follower holds the compacted record.
        // The other copy is best-effort spread: the fan-out abandons leftover
        // deliveries once quorum is met, so that follower's append frame may never
        // have been sent, and the (awaited, FIFO-ordered) truncate then leaves its
        // copy empty. What can never happen is a follower holding only the stale
        // superseded record: any append frame that WAS sent precedes the truncate on
        // its link, so the truncate always lands after it.
        let mut holders = 0;
        for (name, state) in [("f1", &f1_state), ("f2", &f2_state)] {
            let offsets: Vec<_> = state
                .lock()
                .unwrap()
                .entries(&rkey)
                .iter()
                .map(|e| e.offset)
                .collect();
            match offsets.as_slice() {
                [2] => holders += 1,
                [] => {} // missed the abandoned append; truncate emptied the copy
                other => panic!("{name} holds a stale/uncompacted copy: {other:?}"),
            }
        }
        assert!(
            holders >= 1,
            "the committed compacted record must be on at least one follower"
        );
    }

    /// The conflict-prevention invariant at the storage boundary: a retained write
    /// for a topic whose group this node does not own is refused as `NotOwner`
    /// (transient — route/queue per ADR 0037 §5), never applied locally where it
    /// could diverge from the owner's committed value.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_foreign_topics_retained_write_is_refused_not_diverged() {
        let owner = nid("owner");
        let mut p = Placement::new(owner.clone(), DEFAULT_REPLICAS);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let placement = Arc::new(RwLock::new(p));

        let retained = ReplicatedRetained::new(GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            Arc::new(PeerReplicaTransport::new()),
            FixedLease(1),
            Arc::new(Mutex::new(ReplicaState::new())),
        ));

        let topic = foreign_client(&placement.read().unwrap()).0;
        let err = retained
            .set(
                &topic,
                b"x",
                0,
                &mqtt_storage::app_props::AppProps::default(),
                None,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, mqtt_storage::StorageError::NotOwner),
            "a foreign topic must refuse as NotOwner, got {err:?}"
        );
    }

    /// Stale-epoch fencing: a superseded lease-holder — its followers have moved to
    /// a newer epoch — cannot commit a retained write. The set fails (`NoQuorum`,
    /// transient) instead of committing a value a fenced owner could never converge.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stale_epoch_retained_write_is_fenced_not_committed() {
        let owner = nid("owner");
        let mut p = Placement::new(owner.clone(), DEFAULT_REPLICAS);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let placement = Arc::new(RwLock::new(p));

        let topic = owned_group_and_client(&placement.read().unwrap()).1 .0;

        // Both followers already learned epoch 9 **for this topic's group** (a newer
        // owner wrote through them — fences are group-scoped), so this owner's
        // epoch-1 appends are fenced and cannot reach quorum. The marker key shares
        // the topic's placement key, hence its group.
        let transport = Arc::new(PeerReplicaTransport::new());
        for node in [nid("f1"), nid("f2")] {
            let state = Arc::new(Mutex::new(ReplicaState::new()));
            state.lock().unwrap().apply(
                9,
                &ReplOp::Append {
                    key: format!("q/{topic}"),
                    offset: 1,
                    seq: 1,
                    record: b"newer-owner".to_vec(),
                },
            );
            let (tx, rx) = mpsc::unbounded_channel();
            transport.register(node, tx);
            spawn_follower(transport.clone(), state, rx);
        }

        let retained = ReplicatedRetained::new(GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            transport,
            FixedLease(1),
            Arc::new(Mutex::new(ReplicaState::new())),
        ));
        let err = retained
            .set(
                &topic,
                b"stale",
                0,
                &mqtt_storage::app_props::AppProps::default(),
                None,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, mqtt_storage::StorageError::NoQuorum),
            "a fenced owner must fail the retained write with NoQuorum, got {err:?}"
        );
    }

    /// Owner takeover recovers the retained high-water: after the lease epoch
    /// advances (ownership lost and regained), the rebuilt log re-recovers the
    /// compacted retained value **with its original token** from the replica set,
    /// and the next write's token is strictly higher — no offset reuse, no token
    /// regression across the takeover.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_takeover_recovers_the_retained_value_and_its_token() {
        use std::sync::atomic::{AtomicU64, Ordering};

        let owner = nid("owner");
        // A 3-node ring (R=3, quorum=2): owner + two followers.
        let mut p = Placement::new(owner.clone(), DEFAULT_REPLICAS);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let placement = Arc::new(RwLock::new(p));

        let transport = Arc::new(PeerReplicaTransport::new());
        for node in [nid("f1"), nid("f2")] {
            let state = Arc::new(Mutex::new(ReplicaState::new()));
            let (tx, rx) = mpsc::unbounded_channel();
            transport.register(node, tx);
            spawn_follower(transport.clone(), state, rx);
        }

        let epoch = Arc::new(AtomicU64::new(2));
        let retained = ReplicatedRetained::new(GroupRoutedLog::new(
            owner.clone(),
            placement.clone(),
            transport,
            BumpableLease(epoch.clone()),
            Arc::new(Mutex::new(ReplicaState::new())),
        ));
        let topic = owned_group_and_client(&placement.read().unwrap()).1 .0;

        // Every token this owner's cache generation applies goes through the
        // ADR 0042 T1 catalog: strictly increasing per topic, or it's a violation.
        let mut tokens = crate::invariants::TokenLog::new();

        let t1 = retained
            .set(
                &topic,
                b"v1",
                1,
                &mqtt_storage::app_props::AppProps::default(),
                None,
            )
            .await
            .unwrap();
        tokens.observe_applied(&topic, t1);
        let t2 = retained
            .set(
                &topic,
                b"v2",
                1,
                &mqtt_storage::app_props::AppProps::default(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(t2, (2, 2));
        tokens.observe_applied(&topic, t2);

        // Ownership lost and regained at a higher epoch: the cached group log is
        // rebuilt and the key re-recovered from the followers' committed copies
        // (this node's own follower copy is empty — the old owner state is gone).
        epoch.store(5, Ordering::Relaxed);

        let e = retained.get(&topic).await.unwrap().unwrap();
        assert_eq!(
            e.payload, b"v2",
            "the committed value survives the takeover"
        );
        assert_eq!(
            e.token(),
            (2, 2),
            "with its original token, not a reissued one"
        );

        // The next write commits under the new epoch, after the recovered
        // high-water: strictly increasing tokens across the takeover.
        let tok = retained
            .set(
                &topic,
                b"v3",
                1,
                &mqtt_storage::app_props::AppProps::default(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(tok, (5, 3));
        assert!(tok > e.token());

        // The recovered token continues the pre-takeover cache's history: feeding
        // the post-takeover applications into the SAME log proves no token was
        // reissued or regressed across the takeover (ADR 0042 T1). The recovered
        // (2, 2) is a re-read of the held high-water, not a new application.
        tokens.observe_applied(&topic, tok);
        crate::invariants::assert_holds(&tokens.verify());
    }
}
