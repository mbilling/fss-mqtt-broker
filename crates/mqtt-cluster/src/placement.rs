//! Session placement over live membership (ADR 0001 §1, [ADR 0007](../../../docs/adr/0007-durable-store-integration.md)).
//!
//! Wraps the deterministic [`crate::hrw`] primitives with the *current* eligible
//! member set — this node plus every peer not believed `Dead` — and recomputes
//! as SWIM membership changes. It is pure and sans-I/O: feed it
//! [`observe`](Placement::observe) for each membership change and query
//! [`owner`](Placement::owner) / [`replica_set`](Placement::replica_set) /
//! [`owns`](Placement::owns). The replica set is bounded at `R` (default 3) —
//! the small group ADR 0001 scopes durability/consensus to, not the whole
//! cluster.
//!
//! ## Placement groups ([ADR 0007](../../../docs/adr/0007-durable-store-integration.md) §1)
//!
//! Ownership granularity is the **placement group** (shard), not the individual
//! client: `group(client) = stable_hash(client) % `[`NUM_GROUPS`]. A group's owner
//! and replica set are HRW over the *group* key, so every session in a group shares
//! one owner, one replica set, and (in the durable backend) one lease/epoch — which
//! bounds the number of leases and replica sets to `NUM_GROUPS` regardless of how
//! many sessions exist. The per-client queries below resolve through the client's
//! group, so a session is owned by — and relocated to — its **group** owner.
//!
//! `Suspect` members stay in the ring: a transiently-slow node should not
//! trigger ownership churn (and the reassignment it would reverse on
//! refutation). Only a confirmed `Dead` removes a node, which is exactly the
//! ADR 0001 takeover trigger.

use crate::lease_raft::GroupId;
use crate::swim::MemberState;
use crate::{hrw, NodeId};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::RwLock;

/// Default replication factor: each session's replica set spans R nodes
/// (ADR 0001 §1).
pub const DEFAULT_REPLICAS: usize = 3;

/// The number of placement groups (shards) the keyspace is partitioned into
/// (ADR 0007 §1). A cluster-wide constant: changing it reshuffles group ownership,
/// so every node must agree. Bounds the lease/replica-set count to this regardless
/// of session count.
pub const NUM_GROUPS: u64 = 256;

/// A snapshot of cluster-wide replication health (#167): the configured replication
/// factor and the smallest replica set any placement group currently has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicationHealth {
    /// The replication factor a group should hold now: the configured factor R, capped
    /// by the cluster size this node knows it belongs to (1 on a node that never knew a
    /// peer). Under agreed sets (ADR 0094) it is raised to the size of the widest set
    /// that has a member which is not alive.
    pub desired: usize,
    /// The smallest replica-set size across all groups right now — the worst-case
    /// durability. `min_actual < desired` means at least one group commits with fewer
    /// copies than configured. Under agreed sets (ADR 0094) a group's size is how many
    /// members of its agreed set gossip holds alive: such a group does not commit on
    /// fewer copies, it stops committing where its set no longer makes a quorum, and
    /// the number says how near that is. An agreed set that is whole and narrower
    /// than the factor reads as under-replicated too: it holds fewer copies than
    /// configured.
    pub min_actual: usize,
}

impl ReplicationHealth {
    /// Whether any group is under-replicated: committing on fewer copies than
    /// configured, or under agreed sets (ADR 0094) with fewer living copies than its
    /// set names.
    #[must_use]
    pub fn is_under_replicated(&self) -> bool {
        self.min_actual < self.desired
    }
}

/// The placement group a `client` belongs to — a deterministic, version-stable hash
/// of its id modulo [`NUM_GROUPS`], identical on every node.
#[must_use]
pub fn group_of(client: &str) -> GroupId {
    hrw::stable_id(client.as_bytes()) % NUM_GROUPS
}

/// The placement group a durable **log key** belongs to. Log keys carry a 2-byte
/// kind prefix ahead of the placement key: `q/` and `m/` for session keys, `r/` for
/// retained keys, `f/` and `c/` for a group's floor and its carry record. This strips
/// it and hashes what follows. The single derivation shared by the group router and
/// the replica fence, so they can never disagree about a key's group (a prefix-less
/// key hashes as itself).
#[must_use]
pub fn group_of_key(key: &str) -> GroupId {
    group_of(key.get(2..).unwrap_or(key))
}

/// The HRW key for a placement group (so groups hash independently of any client).
fn group_key(group: GroupId) -> String {
    format!("group/{group}")
}

/// The contents of the replica-set memo: the sets, and the ring version they were
/// computed at. A version mismatch invalidates the whole map at once (one comparison),
/// which is what keeps invalidation impossible to get subtly wrong per-group.
#[derive(Debug, Clone, Default)]
struct MemoState {
    /// The [`Placement::ring_version`] these sets were computed at. Anything else is
    /// stale and the map is discarded wholesale.
    version: u64,
    /// `group -> owner-led replica set` at `version`.
    sets: BTreeMap<GroupId, Vec<NodeId>>,
    /// How many full HRW passes the memo has had to run — its MISS count. Kept so the
    /// unit tests can prove a hit does not recompute (and so the cost is observable at
    /// all: a memo whose hit rate silently collapsed would look exactly like a working
    /// one from the outside).
    computes: u64,
}

/// A memo of each placement group's owner-led replica set, keyed on
/// [`Placement::ring_version`].
///
/// **Why this exists.** [`Placement::group_replica_set`] is the funnel every durable
/// append, read, ack, truncate and epoch resolution passes through
/// (`cluster_store::GroupRoutedLog::log_for_key`), and it was `O(N log N)` in cluster
/// size on *every message*: [`hrw::replica_set`] scores and sorts all N nodes, on top of
/// an `O(N)` clone of the eligible set. The set is a pure function of the ring's
/// topology, which moves on the order of once per membership event — so it is computed
/// once per `(group, topology)` and read back thereafter. Exactly the trick
/// [`Placement::ownership_epoch`] already establishes for the hub's ownership pass
/// (issue #284 round-2 finding 3), applied to the durable data path.
///
/// **Why it lives inside `Placement`** rather than in the caller: the memo then cannot
/// outlive the topology it was derived from — it is a field of the very struct whose
/// mutators bump the version — and *every* caller benefits, including
/// [`Placement::replication_health`]'s 256-group sweep and [`Placement::is_replica`].
///
/// **Why interior mutability**: the hot path holds only a `RwLock<Placement>` *read*
/// guard, so a `&mut self` rebuild is not available to it. An `RwLock` rather than a
/// `Mutex` so the steady state — all hits — stays parallel across concurrent durable
/// writers instead of introducing a new node-wide serialization point.
#[derive(Debug, Default)]
struct ReplicaSetMemo(RwLock<MemoState>);

impl Clone for ReplicaSetMemo {
    /// Clones the memoized sets along with the version they belong to, so a cloned
    /// `Placement` (whose `ring_version` is cloned too) starts warm and still correct.
    fn clone(&self) -> Self {
        Self(RwLock::new(
            self.0
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone(),
        ))
    }
}

/// One group's agreed replica sets as placement holds them: a copy of what the lease
/// state says of the group (ADR 0094 D1), every node by name. The durable driver
/// pushes it beside the lease owners ([`Placement::set_agreed`]).
///
/// It stands beside the set gossip forms and replaces none of it: the set accessors
/// ([`Placement::group_replica_set`]) give the gossip set, armed or not, which the
/// read frames from before agreed sets answer by. What reads the agreed sets asks for
/// them by name.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AgreedGroup {
    /// The group's present epoch.
    pub epoch: u64,
    /// The holder, when the lease state has a usable name for it.
    pub holder: Option<NodeId>,
    /// The members of the present set that have a usable name, holder first.
    pub set: Vec<NodeId>,
    /// How many members of the present set have none.
    pub unnamed: usize,
    /// The named members of the chain's sets that are not in `set`.
    pub earlier: BTreeSet<NodeId>,
    /// The named members of the set of the entry from before the arming, while that
    /// entry stands on the chain.
    pub legacy: Option<Vec<NodeId>>,
    /// How many members of that set have no usable name.
    pub legacy_unnamed: usize,
    /// How many members of the chain's other sets have no usable name. They are not
    /// in `earlier`, and nobody can say of such a member that it is not this node.
    pub earlier_unnamed: usize,
    /// How many entries the chain holds.
    pub chain: usize,
}

impl AgreedGroup {
    /// Every node the group's sets name: the present set and the earlier ones.
    #[must_use]
    pub fn named(&self) -> BTreeSet<NodeId> {
        self.set.iter().chain(&self.earlier).cloned().collect()
    }

    /// The set a copy of the group is stamped caught up for: the set of the entry
    /// from before the arming while it stands, whose copies vouch by a stamp that
    /// covers it, and the present set after. `None` when that set has a member
    /// without a usable name: a copy is not current for a set that cannot be named in
    /// full.
    #[must_use]
    pub fn target(&self) -> Option<&[NodeId]> {
        match &self.legacy {
            Some(legacy) => (self.legacy_unnamed == 0).then_some(legacy.as_slice()),
            None => (self.unnamed == 0).then_some(self.set.as_slice()),
        }
    }
}

/// The placement ring for one node: maps client ids to their owner and replica
/// set over the current eligible membership.
#[derive(Debug, Clone)]
pub struct Placement {
    local: NodeId,
    replicas: usize,
    /// While a live replication-factor change is open (ADR 0080 §4): the width of
    /// the smaller of the old and new sets, a prefix of every group's replica set
    /// (which `replicas` then sizes to the larger). `None` outside a change.
    joint_prefix: Option<usize>,
    /// Nodes eligible to own sessions: this node plus non-`Dead` peers. A
    /// `BTreeSet` keeps the derived node list deterministic across calls.
    eligible: BTreeSet<NodeId>,
    /// The current lease-consensus voter set (ADR 0049), pushed each reconcile
    /// tick by the durable driver. Durable *ownership* is restricted to these
    /// nodes — a learner cannot hold a servable lease, so a group owned by one
    /// refuses every persistent attach forever (the 2026-07-14 post-mortem).
    /// Empty means "not yet known" (bootstrap / non-durable), in which case
    /// ownership falls back to the full eligible set exactly as before. Data
    /// *replication* still spans the eligible set — only ownership is bounded
    /// (ADR 0021 keeps replication independent of the voter cap).
    voters: BTreeSet<NodeId>,
    /// The **committed** durable owner of each group — `group -> holder`, read from
    /// the replicated lease map and pushed each reconcile tick by the durable driver
    /// (2026-07-20 post-mortem). This is the *actual* ownership the data path must
    /// follow: the HRW ring below is only the *desired* topology the lease assigner
    /// drives toward. Routing durable writes by HRW instead of the committed lease is
    /// what let a transient membership skew split ownership from the lease into a
    /// permanent `NotOwner`. A group absent here (no lease assigned yet, or non-durable
    /// bootstrap) falls back to the HRW owner, so behaviour is unchanged until the
    /// driver has a committed lease to report.
    lease_owners: BTreeMap<GroupId, NodeId>,
    /// The agreed sets of every leased group, when the lease state is armed
    /// (ADR 0094): pushed with [`lease_owners`](Self::lease_owners). `None` is a
    /// lease state that is not armed, and then nothing here reads differently from
    /// before there were agreed sets.
    agreed: Option<BTreeMap<GroupId, AgreedGroup>>,
    /// Moves at every change of [`agreed`](Self::agreed), a set change under one
    /// holder too: what a reader of the agreed sets watches.
    agreed_version: u64,
    /// The epoch of each group's committed lease, pushed with
    /// [`lease_owners`](Self::lease_owners). A lease's epoch is minted only when the
    /// group is assigned, never on renewal, so an unchanged epoch means nobody else held
    /// the group in between. The hub reads it to decide whether its memory of a
    /// session's sends still holds (issue #1058).
    lease_epochs: BTreeMap<GroupId, u64>,
    /// Each peer's inter-node (peer-link) address, so the owner of a session can
    /// be reached for session relocation (ADR 0005).
    addrs: BTreeMap<NodeId, String>,
    /// This node's own failure-domain label (ADR 0016 T5), if configured. Kept here
    /// so [`domains`](Self::domains) reports it without waiting for gossip to round-trip.
    local_domain: Option<String>,
    /// Each peer's self-advertised failure-domain label, learned from gossip
    /// (ADR 0016 T5). Populated from membership observations so the lease-voter
    /// selection topology assembles itself instead of a static cluster-uniform map.
    domains: BTreeMap<NodeId, String>,
    /// The durable raft membership roster (issue #229): every node the lease
    /// consensus still counts — voters AND learners — as `(known ids, unmappable
    /// count)`. A CRASHED node stays on it only until the lease leader's reconcile
    /// drops it, a few ticks after the leader's gossip buries it; while the group
    /// has no leader it stays. A DECOMMISSIONED node leaves the same way. `None`
    /// until the reconcile driver first pushes it. The tombstone reap gates on
    /// this roster, never on live gossip membership. This comment used to say
    /// that a crashed node stays on the roster because it may return holding
    /// pre-clear retained state; `MembershipReconciler` drops it, so the reap is
    /// NOT safe against a crashed node that returns after it (ADR 0037 §4).
    durable_roster: Option<(BTreeSet<NodeId>, usize)>,
    /// The policy behind the smallest replica set a durable append may commit on
    /// (issue #167, defaulted ON in issue #239). Replica sets truncate to
    /// `min(R, members)`, so a shrinking cluster silently trades the configured
    /// durability for availability — down to quorum-of-1. Groups below the resolved
    /// floor REFUSE durable writes instead. `Fixed(1)` (this type's constructor
    /// default) keeps the pre-#167 behaviour: a lone node stays healthy when alone.
    floor: WriteFloor,
    /// High-water mark of `eligible.len()` — the largest membership this node has ever
    /// observed. The *fallback* witness for the derived floor, used only until the
    /// durable roster is first pushed. A high-water mark, not a live count, precisely
    /// because a liveness-following witness would disarm the floor during the very
    /// outage it exists to refuse.
    peak_members: usize,
    /// Bumped whenever something that can change a group's COMMITTED owner — or this
    /// node's ability to route a relocation to it — actually changes: the committed lease
    /// map, or the eligible/addr membership. A monotone version, so a poller can skip an
    /// `O(sessions)` ownership pass entirely while ownership has not moved (issue #284
    /// round-2 finding 3: that pass cost 8-11x the sweep dispatch's time, every second,
    /// forever). Deliberately NOT bumped for `set_voters`: voters steer the lease
    /// ASSIGNER's target (`hrw_owner`), never the committed map this version tracks — and
    /// where a lease IS committed, `group_owner` is that lease regardless of voters.
    ownership_epoch: u64,
    /// A monotone version of everything a group's **replica set** is derived from — the
    /// invalidation key for [`ReplicaSetMemo`]. Strictly broader than `ownership_epoch`:
    /// it takes every bump that one takes (eligible membership, addressing, the committed
    /// lease map) *plus* an actual change of the voter set, which `ownership_epoch`
    /// deliberately ignores but which DOES move a replica set — a group with no committed
    /// lease falls back to the voter-restricted `hrw_owner`, and that owner leads its
    /// set. It also takes a change of the replication factor (`replicas`, committed through
    /// the lease group since ADR 0080, see [`Placement::set_replicas`]); `local` is
    /// builder-only and cannot change. Private: this is an invalidation key, not an
    /// ownership signal —
    /// a caller wanting the latter wants [`Placement::ownership_epoch`].
    ring_version: u64,
    /// See [`ReplicaSetMemo`]. Valid only while `ring_version` is unchanged.
    replica_memo: ReplicaSetMemo,
}

/// A cheap, lock-free snapshot of COMMITTED group ownership and the owners this node can
/// route a relocation to (ADR 0005) — the input to the hub's rehome pass (issue #284).
///
/// Bounded by [`NUM_GROUPS`] (256) plus the member count, so cloning it is O(cluster),
/// never O(sessions). It exists so the pass over live sessions runs with **no placement
/// lock held**: the lock is shared with the cluster driver's per-tick lease/voter pushes,
/// and holding it across the whole pass stalled that writer once a second (round-2
/// finding 3).
#[derive(Debug, Clone)]
pub struct CommittedOwnership {
    epoch: u64,
    local: NodeId,
    committed: BTreeMap<GroupId, NodeId>,
    routable: BTreeSet<NodeId>,
}

impl CommittedOwnership {
    /// The [`Placement::ownership_epoch`] this snapshot was taken at.
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// The cluster-agreed owner of `client`'s session, or `None` when its group has no
    /// committed lease (or the holder is no longer eligible) — see
    /// [`Placement::committed_group_owner`]. Under agreed sets (ADR 0094) it is the
    /// holder the lease state names, also one gossip has buried: such an owner has
    /// no address here ([`is_relocatable`](Self::is_relocatable)), and a caller that
    /// moves a session to it asks that first.
    #[must_use]
    pub fn session_owner(&self, client: &str) -> Option<&NodeId> {
        self.committed.get(&group_of(client))
    }

    /// Whether a session owned by `node` could be relocated there by this node: `node` is
    /// not us and its peer-link address is known (else ADR 0005 §5 serves locally).
    #[must_use]
    pub fn is_relocatable(&self, node: &NodeId) -> bool {
        *node != self.local && self.routable.contains(node)
    }
}

/// The min-replicas write-floor policy (issues #167, #239) — what
/// [`Placement::min_replicas`] resolves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteFloor {
    /// #167's absolute floor: exactly this many copies, whatever the topology says.
    /// `1` means no refusal (single-copy acks accepted) — the documented opt-out.
    Fixed(usize),
    /// The derived default: a majority of the members this node *knows* about, capped at
    /// the replication factor. `declared` is the operator's `runtime.ready_min_members`,
    /// folded in as a floor on the witness so the policy is armed on a node's very first
    /// write — before any gossip observation or roster push.
    Majority { declared: usize },
    /// There is no durable plane at all (`durable.enabled = false`), so no write can be
    /// refused for want of replicas. Gates identically to `Fixed(1)`; it exists as its own
    /// variant so `/statusz` can say *why* the floor is 1 instead of mislabelling it as an
    /// operator-chosen floor (issue #239) — an operator running the default
    /// `min_replicas = "majority"` never "configured" a floor of 1.
    DurableOff,
}

impl Placement {
    /// Create a ring containing only this node. `replicas` is clamped to at
    /// least 1.
    #[must_use]
    pub fn new(local: NodeId, replicas: usize) -> Self {
        let mut eligible = BTreeSet::new();
        eligible.insert(local.clone());
        Self {
            local,
            replicas: replicas.max(1),
            joint_prefix: None,
            eligible,
            voters: BTreeSet::new(),
            lease_owners: BTreeMap::new(),
            agreed: None,
            agreed_version: 0,
            lease_epochs: BTreeMap::new(),
            addrs: BTreeMap::new(),
            local_domain: None,
            domains: BTreeMap::new(),
            // The constructor keeps the pre-#167 posture (no refusal); the operator's
            // policy is injected at assembly via `with_write_floor` /
            // `with_min_replicas`, so every direct constructor — every unit harness
            // included — keeps its existing meaning.
            floor: WriteFloor::Fixed(1),
            peak_members: 1,
            durable_roster: None,
            ownership_epoch: 0,
            ring_version: 0,
            replica_memo: ReplicaSetMemo::default(),
        }
    }

    /// Set this node's own failure-domain label (ADR 0016 T5), reported by
    /// [`domains`](Self::domains) alongside the gossip-learned peer labels. Builder-style
    /// so it can be chained onto [`new`](Self::new) at startup.
    #[must_use]
    pub fn with_local_domain(mut self, domain: Option<String>) -> Self {
        self.local_domain = domain;
        self
    }

    /// Set an ABSOLUTE min-replicas write floor (issue #167), clamped to at least 1.
    /// Builder-style, set once at startup from the operator's configuration.
    #[must_use]
    pub fn with_min_replicas(mut self, floor: usize) -> Self {
        self.floor = WriteFloor::Fixed(floor.max(1));
        self
    }

    /// Set the min-replicas write-floor POLICY (issue #239) — the general form of
    /// [`with_min_replicas`](Self::with_min_replicas), used at assembly to install the
    /// derived-majority default. Builder-style, set once at startup.
    #[must_use]
    pub fn with_write_floor(mut self, floor: WriteFloor) -> Self {
        self.floor = floor;
        self
    }

    /// The RESOLVED min-replicas write floor: the smallest replica set a durable append
    /// may commit on right now (1 = no refusal). The single resolution point the data
    /// path's gate reads.
    ///
    /// For [`WriteFloor::Majority`] the floor is `min(R, witness) / 2 + 1`, where the
    /// witness is, in order of authority:
    ///
    /// 1. the **durable raft roster** (issue #229), when it has been pushed *and is
    ///    non-empty*. This is the authority for a reason: it is *quorum-committed*, so it
    ///    cannot shrink while a majority is down — the floor therefore cannot self-disarm
    ///    during the very outage it guards — it survives restart via the on-disk lease
    ///    state (so a node that cold-boots alone out of a three-member group still
    ///    refuses), and it *does* shrink on a consented decommission, so a deliberate
    ///    resize needs no operator edit. An **empty** roster is not a membership signal at
    ///    all (a group cannot have zero members; the reconcile driver pushes one while the
    ///    raft group is still uninitialised), so it is ignored rather than allowed to
    ///    disarm the floor and discard the fallback witness below;
    /// 2. otherwise the high-water observed membership ([`peak_members`](Self::peak_members)
    ///    — pre-roster fallback only);
    ///
    /// with `declared` (`runtime.ready_min_members`) as a lower bound on either, closing
    /// the boot window before the first observation or roster push.
    ///
    /// Capping the witness at `R` is what makes the derived floor always satisfiable: a
    /// majority of R=3 is 2, and the write quorum is already `len/2 + 1`, so at 2 or 3
    /// live members this floor refuses nothing a one-at-a-time roll did not already
    /// require. A witness of 1 resolves to `1/2 + 1 = 1`: the lone, never-peered node
    /// keeps acking.
    ///
    /// What this returns is a bound on the replica-set **size** the append gate demands,
    /// not on the number of copies the commit itself waits for (`ClusterLog`'s write
    /// quorum is `replica_set.len() / 2 + 1`). For the derived floor the two coincide at
    /// every satisfiable size (a set of 2 or 3 needs 2 acks, and the floor is 2), which is
    /// why the default promise — "no group acks a durable write on a single copy once this
    /// node knows it has peers" — is exactly what the gate enforces.
    ///
    /// A pure function of the fields — both callers already hold the placement lock.
    #[must_use]
    pub fn min_replicas(&self) -> usize {
        match self.floor {
            WriteFloor::Fixed(n) => n,
            WriteFloor::Majority { declared } => {
                self.membership_witness().max(declared).min(self.replicas) / 2 + 1
            }
            // No durable plane: nothing can be refused for want of replicas.
            WriteFloor::DurableOff => 1,
        }
    }

    /// An explicitly configured absolute write floor (`durable.min_replicas = n`), or
    /// `None` for a derived or absent one. The derived floor is capped at the
    /// replication factor; an absolute one is not, so a factor adopted below it
    /// refuses every write (ADR 0080 warns on exactly that).
    #[must_use]
    pub fn min_replicas_configured(&self) -> Option<usize> {
        match self.floor {
            WriteFloor::Fixed(n) => Some(n),
            WriteFloor::Majority { .. } | WriteFloor::DurableOff => None,
        }
    }

    /// How the write floor in [`Self::min_replicas`] came to be, for `/statusz` (issue #239).
    ///
    /// Three-valued on purpose: a floor of `1` means something different in each case, and
    /// reporting `configured` for a node that never configured anything is the mislabel this
    /// replaced — `durable-off` says the floor is 1 because there is no durable plane, not
    /// because an operator asked for single-copy acks.
    #[must_use]
    pub fn write_floor_source(&self) -> &'static str {
        match self.floor {
            WriteFloor::Majority { .. } => "derived",
            WriteFloor::Fixed(_) => "configured",
            WriteFloor::DurableOff => "durable-off",
        }
    }

    /// Whether the resolved floor is DERIVED from known membership (the default) rather
    /// than an explicit operator integer. Reported on `/statusz` so a floor of 1 reads
    /// unambiguously: "this node is alone" versus "someone disabled the floor".
    #[must_use]
    pub fn write_floor_is_derived(&self) -> bool {
        matches!(self.floor, WriteFloor::Majority { .. })
    }

    /// Adopt the cluster's committed replication factor (ADR 0080 §1), clamped to
    /// at least 1. A real change invalidates every memoised replica set; ownership
    /// is untouched — which node leads a group does not depend on how many copies
    /// it keeps — so `ownership_epoch` does not move. Returns whether it changed.
    pub fn set_replicas(&mut self, replicas: usize) -> bool {
        let replicas = replicas.max(1);
        if replicas == self.replicas {
            return false;
        }
        self.replicas = replicas;
        self.ring_version += 1;
        true
    }

    /// Adopt the committed replication record (ADR 0080): `width` sizes every
    /// replica set — the larger factor while a change is open — and `prefix` is
    /// the smaller factor then, `None` otherwise. Returns whether either changed.
    pub fn set_replication(&mut self, width: usize, prefix: Option<usize>) -> bool {
        let widened = self.set_replicas(width);
        let prefix = prefix.map(|p| p.max(1)).filter(|p| *p < self.replicas);
        let reprefixed = prefix != self.joint_prefix;
        self.joint_prefix = prefix;
        widened || reprefixed
    }

    /// The joint prefix width while a replication-factor change is open.
    #[must_use]
    pub fn joint_prefix(&self) -> Option<usize> {
        self.joint_prefix
    }

    /// Push the durable raft membership roster (issue #229): `known` are the
    /// members the node registry could name; `unknown` counts raft members with no
    /// known `NodeId` yet (e.g. a node crashed before this process ever observed
    /// it) — anything the reap gate must treat as "may still return".
    pub fn set_durable_roster(&mut self, known: BTreeSet<NodeId>, unknown: usize) {
        self.durable_roster = Some((known, unknown));
    }

    /// The durable membership roster, or `None` until first pushed.
    #[must_use]
    pub fn durable_roster(&self) -> Option<&(BTreeSet<NodeId>, usize)> {
        self.durable_roster.as_ref()
    }

    /// Whether this node can name every member the lease group counts as of the
    /// membership this node has applied, itself included (issue #1218). A member
    /// admitted after that is not on the roster yet (ADR 0043 §1, not closed).
    ///
    /// Membership can reach a node piecemeal. A seed's join reply is a shortcut: it
    /// can be lost in part, it is cut off at its bound, and a seed on an older
    /// release names six members; gossip then fills the view over seconds. Until
    /// then "every member I know of" is not "every member", and what follows from the first
    /// (nobody holds a key I lack) does not follow for the second. The committed
    /// roster is the list a view is held against, and it cannot vouch for a view
    /// while it is
    ///
    /// - not pushed yet;
    /// - without this node: it predates this node's admission, so it says nothing
    ///   about who was a member when this node came in (#755);
    /// - counting a member this node has never observed: that member may hold
    ///   history nobody this node has heard from holds.
    ///
    /// A member that died after this process observed it stays named for as long as
    /// the process runs, so it does not hold this back. One this process never
    /// observed does, until it is seen alive or the lease leader's reconcile drops
    /// it from the group, which it does a few ticks after gossip buries a member.
    /// That needs a leader: in a lease group that has lost its majority, a process
    /// that starts cannot name the members that are gone, and this stays false
    /// until the majority returns or they are seen alive.
    #[must_use]
    pub fn observes_whole_roster(&self) -> bool {
        self.durable_roster
            .as_ref()
            .is_some_and(|(known, unknown)| *unknown == 0 && known.contains(&self.local))
    }

    /// Record a change that can move a group's COMMITTED owner (or this node's ability to
    /// route to it). The single bump site for both versions, so the broader
    /// `ring_version` — the replica-set memo's invalidation key —
    /// can never drift *behind* `ownership_epoch` as new mutators are added: anything
    /// that moves committed ownership moves the ring too.
    fn note_ownership_change(&mut self) {
        self.ownership_epoch += 1;
        self.ring_version += 1;
    }

    /// Apply an observed membership state. A non-`Dead` peer becomes eligible
    /// for placement (recording its peer-link `addr` for relocation); a `Dead`
    /// peer is removed. This node is always eligible and is never removed — it
    /// cannot hand off its own participation.
    pub fn observe(&mut self, id: &NodeId, state: MemberState, addr: &str, domain: Option<&str>) {
        if id == &self.local {
            return;
        }
        match state {
            MemberState::Dead => {
                // Eligibility gates the committed-lease liveness filter, and the addr is
                // what makes an owner relocatable — so a real change moves the ownership
                // version (a repeat observation of the same state does not).
                if self.eligible.remove(id) | self.addrs.remove(id).is_some() {
                    self.note_ownership_change();
                }
                self.domains.remove(id);
            }
            MemberState::Alive | MemberState::Suspect => {
                if self.eligible.insert(id.clone()) {
                    self.note_ownership_change();
                }
                if !addr.is_empty()
                    && self.addrs.insert(id.clone(), addr.to_string()).as_deref() != Some(addr)
                {
                    self.note_ownership_change();
                }
                // Learn the peer's failure-domain label; a membership event that never
                // carried one must not erase a label we already learned (ADR 0016 T5).
                if let Some(d) = domain {
                    if !d.is_empty() {
                        self.domains.insert(id.clone(), d.to_string());
                    }
                }
            }
        }
        // The high-water witness for the derived write floor (issue #239): once this node
        // has seen it belongs to an N-member cluster, burying those peers must not
        // un-know it. Only a quorum-committed roster shrink (or an explicit floor) does.
        self.peak_members = self.peak_members.max(self.eligible.len());
    }

    /// A snapshot of the placement-eligible membership for the `/statusz` body
    /// (ADR 0054): `(node id, peer-link addr if known, failure domain if known)`,
    /// deterministic order. This is the *placement view* (self plus non-dead
    /// peers) — per-member SWIM suspicion detail stays in the aggregate
    /// `members{state}` gauges.
    #[must_use]
    pub fn members_snapshot(&self) -> Vec<(NodeId, Option<String>, Option<String>)> {
        self.eligible
            .iter()
            .map(|id| {
                let addr = self.addrs.get(id).cloned();
                let domain = if *id == self.local {
                    self.local_domain.clone()
                } else {
                    self.domains.get(id).cloned()
                };
                (id.clone(), addr, domain)
            })
            .collect()
    }

    /// The current failure-domain topology (ADR 0016 T5): this node's own label plus
    /// every peer label learned from gossip. Feeds the lease-voter domain-balancing
    /// (ADR 0016 T4) with a *live*, self-assembling map — a node with no known label is
    /// simply absent (treated as its own singleton domain by the selector).
    #[must_use]
    pub fn domains(&self) -> BTreeMap<NodeId, String> {
        let mut out = self.domains.clone();
        if let Some(d) = &self.local_domain {
            out.insert(self.local.clone(), d.clone());
        }
        out
    }

    /// The eligible set as the `hrw` primitives want it: an owned slice source.
    ///
    /// Routed through [`members`](Self::members) so this type has ONE definition of
    /// the eligible set (issue #613 item 1.2b). This was a second *verbatim* copy
    /// of `members`'s old body, which is precisely the fork the single-definition
    /// invariant forbids: someone changing "which members count" would have had to
    /// remember two sites, with nothing to remind them.
    ///
    /// Deliberately still owned, and this is not an oversight: `hrw::replica_set`
    /// takes `&[NodeId]`, and the results are memoised by [`ReplicaSetMemo`], so
    /// this is a per-topology-change cost, not a per-message one.
    fn nodes(&self) -> Vec<NodeId> {
        self.members()
    }

    /// Replace the current lease voter set (ADR 0049). Called each reconcile tick
    /// by the durable driver with the committed voters (mapped back to `NodeId`).
    /// An empty set means "unknown" and ownership falls back to the eligible set.
    pub fn set_voters(&mut self, voters: BTreeSet<NodeId>) {
        // Voters do NOT move COMMITTED ownership, so `ownership_epoch` deliberately stays
        // put (see its doc). They DO move a replica set: a group with no committed lease
        // falls back to `hrw_owner`, which draws from voters ∩ eligible, and that owner
        // leads the set. So a real voter change must invalidate the replica-set memo —
        // compared first because this is pushed every reconcile tick and is identical
        // almost every time.
        if self.voters != voters {
            self.ring_version += 1;
        }
        self.voters = voters;
    }

    /// Replace the committed durable owner map — `group -> holder` from the replicated
    /// lease store, pushed each reconcile tick by the durable driver (2026-07-20
    /// post-mortem). This is the ACTUAL ownership the data path follows; a group absent
    /// from the map falls back to the desired HRW owner. Passing an empty map (e.g. a
    /// non-durable node) restores pure-HRW routing.
    pub fn set_lease_owners(&mut self, owners: BTreeMap<GroupId, NodeId>) {
        // Pushed every reconcile tick, and in the steady state IDENTICAL every time: only
        // a real move bumps the ownership version, so a poller gated on it does no work
        // while nothing has moved (issue #284 round-2 finding 3).
        if self.lease_owners != owners {
            self.note_ownership_change();
        }
        self.lease_owners = owners;
    }

    /// Replace the committed lease epochs, `group -> epoch`, pushed by the durable driver
    /// with [`set_lease_owners`](Self::set_lease_owners). They move no ownership, so the
    /// [`ownership_epoch`](Self::ownership_epoch) stays where the owner map put it.
    pub fn set_lease_epochs(&mut self, epochs: BTreeMap<GroupId, u64>) {
        self.lease_epochs = epochs;
    }

    /// The epoch of the committed lease on `client`'s group, if the group has one
    /// (issue #1058). It changes exactly when the group is assigned again, whichever
    /// node gets it.
    #[must_use]
    pub fn session_lease_epoch(&self, client: &str) -> Option<u64> {
        self.lease_epochs.get(&group_of(client)).copied()
    }

    /// A monotone version of COMMITTED group ownership: it changes only when a committed
    /// lease moves, or when membership changes in a way that can change a committed
    /// owner or its reachability. Cheap to read under a short lock, so an `O(sessions)`
    /// ownership pass can be skipped entirely while it is unchanged (issue #284 round-2
    /// finding 3).
    #[must_use]
    pub fn ownership_epoch(&self) -> u64 {
        self.ownership_epoch
    }

    /// This node's own id — the identity every ownership answer is compared against.
    /// Exposed so a caller that has already resolved [`group_owner`](Self::group_owner)
    /// can decide ownership from it instead of paying a second resolution through
    /// [`owns_group`](Self::owns_group).
    #[must_use]
    pub fn local(&self) -> &NodeId {
        &self.local
    }

    /// The memoized replica set of `group`, or `None` when the memo is cold or was
    /// computed at an older `ring_version` (see [`ReplicaSetMemo`]).
    fn memo_get(&self, group: GroupId) -> Option<Vec<NodeId>> {
        let memo = self
            .replica_memo
            .0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if memo.version != self.ring_version {
            return None;
        }
        memo.sets.get(&group).cloned()
    }

    /// Record a freshly computed replica set, discarding the whole map first if it
    /// belongs to a superseded `ring_version`.
    fn memo_put(&self, group: GroupId, set: &[NodeId]) {
        let mut memo = self
            .replica_memo
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if memo.version != self.ring_version {
            memo.version = self.ring_version;
            memo.sets.clear();
        }
        memo.computes += 1;
        memo.sets.insert(group, set.to_vec());
    }

    /// How many full HRW replica-set passes the memo has had to run — its MISS count.
    /// Test-only introspection: a memo whose hit rate collapsed would be indistinguishable
    /// from a working one by its answers alone.
    #[cfg(test)]
    pub(crate) fn replica_set_computations(&self) -> u64 {
        self.replica_memo
            .0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .computes
    }

    /// Snapshot COMMITTED ownership and relocatability for a lock-free pass — see
    /// [`CommittedOwnership`]. Bounded by [`NUM_GROUPS`] plus the member count.
    #[must_use]
    pub fn committed_ownership(&self) -> CommittedOwnership {
        let mut committed: BTreeMap<GroupId, NodeId> = self
            .lease_owners
            .iter()
            .filter(|(_, holder)| self.eligible.contains(*holder))
            .map(|(g, holder)| (*g, holder.clone()))
            .collect();
        // Armed, the lease state's holder is the owner whatever gossip makes of it
        // ([`group_owner`](Self::group_owner)). A holder it has no usable name for
        // is no owner this node can commit to: the group has none here.
        for (group, agreed) in self.agreed.iter().flatten() {
            match &agreed.holder {
                Some(holder) => committed.insert(*group, holder.clone()),
                None => committed.remove(group),
            };
        }
        CommittedOwnership {
            epoch: self.ownership_epoch,
            local: self.local.clone(),
            committed,
            routable: self.addrs.keys().cloned().collect(),
        }
    }

    /// Replace the agreed sets (ADR 0094), as the durable driver reads them from the
    /// lease state each tick; `None` for a state that is not armed.
    ///
    /// A real change moves the [agreed version](Self::agreed_version). The ownership
    /// version moves only where an owner can: when the sets appear or go, a group
    /// gains or loses its entry, or a group's holder changes. The ring version moves
    /// with it, as at every change of ownership, which empties the memo of the sets
    /// gossip forms and changes none of them: the set accessors do not read this. A
    /// set change under one holder moves no owner, and neither of the two.
    pub fn set_agreed(&mut self, agreed: Option<BTreeMap<GroupId, AgreedGroup>>) {
        if self.agreed == agreed {
            return;
        }
        let owners_moved = match (&self.agreed, &agreed) {
            (Some(old), Some(new)) => {
                !old.keys().eq(new.keys())
                    || old.iter().any(|(group, was)| {
                        new.get(group).map(|is| &is.holder) != Some(&was.holder)
                    })
            }
            _ => true,
        };
        self.agreed = agreed;
        self.agreed_version += 1;
        if owners_moved {
            self.note_ownership_change();
        }
    }

    /// Whether the lease state this placement was last told of holds agreed sets.
    #[must_use]
    pub fn is_armed(&self) -> bool {
        self.agreed.is_some()
    }

    /// The agreed sets of `group`, if the lease state is armed and the group leased.
    #[must_use]
    pub fn agreed(&self, group: GroupId) -> Option<&AgreedGroup> {
        self.agreed.as_ref()?.get(&group)
    }

    /// A number that moves at every change of the agreed sets.
    #[must_use]
    pub fn agreed_version(&self) -> u64 {
        self.agreed_version
    }

    /// Whether `group`'s holder by the lease state is no member gossip holds alive:
    /// one it has buried, or one it never showed this node. It is still the owner
    /// ([`group_owner`](Self::group_owner)), and may not be reachable.
    #[must_use]
    pub fn holder_buried(&self, group: GroupId) -> bool {
        (self.agreed(group).and_then(|agreed| agreed.holder.as_ref()))
            .is_some_and(|holder| !self.eligible.contains(holder))
    }

    /// The set this node's copy of `group` is stamped caught up for: the agreed
    /// set's [target](AgreedGroup::target) when the group has agreed sets, else the
    /// set gossip forms. `None` when the agreed set cannot be named in full.
    #[must_use]
    pub fn stamp_target(&self, group: GroupId) -> Option<Vec<NodeId>> {
        match self.agreed(group) {
            Some(agreed) => agreed.target().map(<[NodeId]>::to_vec),
            None => Some(self.group_replica_set(group)),
        }
    }

    /// A number that moves when a catch-up sweep can have something new to do for
    /// the agreed sets: over what a sweep reads of every group that is this node's,
    /// or that is in `stamped`. A group is this node's when its stamp target names
    /// the node, or when that target cannot be named and the group's sets name the
    /// node. What a sweep reads of a group: the target, the nodes its sets name, the
    /// holder it asks to re-commit a key, and whether the entry from before the
    /// arming stands, which decides whose key lists count. `None` when the lease
    /// state is not armed. A sweep that finds it unchanged has nothing new to do.
    #[must_use]
    pub fn stamp_digest(&self, stamped: &BTreeSet<GroupId>) -> Option<u64> {
        use std::hash::{Hash, Hasher};
        let agreed = self.agreed.as_ref()?;
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        for (group, entry) in agreed {
            let target = entry.target();
            let ours = match target {
                Some(set) => set.contains(&self.local),
                None => entry.set.contains(&self.local) || entry.earlier.contains(&self.local),
            };
            if ours || stamped.contains(group) {
                let read = (target, entry.named(), &entry.holder, entry.legacy.is_some());
                (group, read).hash(&mut hasher);
            }
        }
        Some(hasher.finish())
    }

    /// The committed durable owner of `group`, if a lease has been reported for it —
    /// exposed so ownership convergence can be observed (tests, diagnostics).
    #[must_use]
    pub fn committed_owner(&self, group: GroupId) -> Option<NodeId> {
        self.lease_owners.get(&group).cloned()
    }

    /// The current lease voter set as seen by this ring (ADR 0049) — empty until
    /// the durable driver has pushed it. Exposed so ownership convergence can be
    /// observed (tests, diagnostics).
    #[must_use]
    pub fn voter_ids(&self) -> Vec<NodeId> {
        self.voters.iter().cloned().collect()
    }

    /// The owner of `group` over a given candidate node list, restricted to the
    /// lease voter set (ADR 0049) when it is known. A learner cannot serve durable
    /// ownership, so owners are drawn from the voters ∩ `nodes`; if that
    /// intersection is empty (voters unknown, or momentarily none of them
    /// eligible) it falls back to `nodes` so the ring never has no owner.
    fn owner_over(&self, group: GroupId, nodes: &[NodeId]) -> NodeId {
        let voter_pool: Vec<NodeId> = if self.voters.is_empty() {
            Vec::new()
        } else {
            nodes
                .iter()
                .filter(|n| self.voters.contains(*n))
                .cloned()
                .collect()
        };
        let pool: &[NodeId] = if voter_pool.is_empty() {
            nodes
        } else {
            &voter_pool
        };
        hrw::owner(group_key(group).as_bytes(), pool)
            .cloned()
            .unwrap_or_else(|| self.local.clone())
    }

    /// The ordered replica set of `group` over a candidate node list: the
    /// voter-eligible owner (ADR 0049 §1) leads, followed by the HRW replica set
    /// over the full `nodes` — so ownership is bounded to voters while data
    /// replication still spans every eligible node (ADR 0021 §2). Owner-first,
    /// deduplicated, capped at `R`. The owner is always present, preserving the
    /// invariant that a group's owner holds its data.
    fn owner_led_replica_set(
        &self,
        group: GroupId,
        nodes: &[NodeId],
        owner: NodeId,
    ) -> Vec<NodeId> {
        Self::owner_led_set_of_width(group, nodes, owner, self.replicas)
    }

    /// [`owner_led_replica_set`](Self::owner_led_replica_set) at an explicit
    /// width. One fixed order truncated, so a narrower set is always a prefix of a
    /// wider one over the same nodes and owner (ADR 0080 §4 relies on it).
    fn owner_led_set_of_width(
        group: GroupId,
        nodes: &[NodeId],
        owner: NodeId,
        width: usize,
    ) -> Vec<NodeId> {
        let mut set = hrw::replica_set(group_key(group).as_bytes(), nodes, width);
        set.retain(|n| n != &owner);
        set.insert(0, owner);
        set.truncate(width.max(1));
        set
    }

    /// The **desired** HRW owner of a placement `group` (voter-restricted, ADR 0049) —
    /// the topology the lease assigner drives ownership toward. This is the assigner's
    /// input ONLY: the data path must resolve ownership through the committed lease
    /// ([`group_owner`](Self::group_owner)), or a transient HRW/lease disagreement
    /// splits routing from the commit gate into a permanent `NotOwner` (2026-07-20
    /// post-mortem).
    #[must_use]
    pub fn hrw_owner(&self, group: GroupId) -> NodeId {
        self.owner_over(group, &self.nodes())
    }

    /// The **actual** owner of a placement `group`: the holder of its committed lease,
    /// falling back to the desired HRW owner when no lease is assigned yet (bootstrap /
    /// non-durable). The data path routes and gates durable ownership here, so it always
    /// agrees with the lease the commit is fenced against. There is always an owner (this
    /// node is always eligible; the HRW fallback never has an empty ring).
    ///
    /// **Liveness rule:** the committed lease is honored only while its holder is still
    /// an eligible (non-`Dead`) member. A lease held by a corpse falls back to HRW at the
    /// same tick SWIM declares the death — the data path never routes to a dead node,
    /// and (crucially) the group's replica set settles together with membership,
    /// preserving the catch-up sweep's arming invariant (ADR 0043 P1: the sweep arms on
    /// membership change; without this filter the dead node's groups change replica set
    /// *again* when their leases migrate ticks later — after the sweep already ran —
    /// leaving them unstamped and their takeover recovery permanently `NoQuorum`). A
    /// holder *falsely* declared dead degrades to the transient fail-closed ring/lease
    /// split (`NotOwner`, retried) until the assigner reconciles; the permanent-split
    /// hazard this overlay fixes needs a *live* skewed holder, which the filter
    /// deliberately leaves lease-first.
    ///
    /// **Armed (ADR 0094):** the holder the lease state names is the owner, whatever
    /// gossip makes of it, when the state has a usable name for it. The liveness rule
    /// above is for sets gossip forms. Under agreed sets a group's set does not move
    /// with membership, and a node that took itself for the owner because gossip had
    /// buried the holder would serve a group it does not hold. A holder gossip has
    /// buried stays the owner until the lease leader moves the lease
    /// ([`holder_buried`](Self::holder_buried)). A holder the state has no usable name
    /// for cannot be given: the owner is then what gossip makes of the group, as for
    /// a group without a lease, and no committed owner
    /// ([`committed_group_owner`](Self::committed_group_owner)); the store of the
    /// node that gossip names refuses the group unless the lease is its own.
    #[must_use]
    pub fn group_owner(&self, group: GroupId) -> NodeId {
        match self.agreed_holder(group) {
            Some(holder) => holder.clone(),
            None => self.gossip_owner(group),
        }
    }

    /// The holder the armed lease state names for `group`, when it has a usable name.
    fn agreed_holder(&self, group: GroupId) -> Option<&NodeId> {
        self.agreed(group)?.holder.as_ref()
    }

    /// The owner of `group` by the rules from before agreed sets, armed or not: the
    /// committed lease's holder while gossip holds it alive, else the HRW owner. It
    /// leads the set gossip forms ([`group_replica_set`](Self::group_replica_set)),
    /// and is what a store asks that does not read agreed sets, or reads a lease
    /// without one.
    #[must_use]
    pub fn gossip_owner(&self, group: GroupId) -> NodeId {
        self.lease_owners
            .get(&group)
            .filter(|holder| self.eligible.contains(*holder))
            .cloned()
            .unwrap_or_else(|| self.hrw_owner(group))
    }

    /// The **cluster-agreed** owner of a placement `group`: the holder of its committed
    /// lease, liveness-filtered exactly as [`group_owner`](Self::group_owner) filters it —
    /// and `None` when no lease has been reported for the group.
    ///
    /// Deliberately WITHOUT `group_owner`'s HRW fallback. This is the accessor for a
    /// caller that may only act on ownership the cluster has actually committed and
    /// replicated: a bare HRW answer (no lease assigned yet), or a lease whose holder the
    /// ring has — possibly falsely — evicted, is the transient ring/lease split the
    /// 2026-07-20 post-mortem describes (see `cluster_store::log_for_key` and the
    /// liveness-rule note on `group_owner`). The data path is right to fail closed on it;
    /// a caller that DISRUPTS a live session on it would be kicking clients during
    /// ordinary convergence. Used by the hub's rehome-on-settle (issue #284).
    ///
    /// Armed, it is the holder the lease state names, without the liveness filter, as
    /// for [`group_owner`](Self::group_owner). When the state has no usable name for
    /// the holder it is `None`: what gossip makes of the group is no committed owner
    /// of a group the lease state gives to a node this one cannot name.
    #[must_use]
    pub fn committed_group_owner(&self, group: GroupId) -> Option<NodeId> {
        if let Some(agreed) = self.agreed(group) {
            return agreed.holder.clone();
        }
        self.lease_owners
            .get(&group)
            .filter(|holder| self.eligible.contains(*holder))
            .cloned()
    }

    /// The ordered replica set of a placement `group` — the **committed** owner leads
    /// (so the lease holder always holds the group's data), followed by the HRW replica
    /// set, capped at `R` and at the current member count.
    ///
    /// This is the set gossip forms, armed or not, led by
    /// [`gossip_owner`](Self::gossip_owner), and never empty. The agreed sets
    /// (ADR 0094) do not go into it: a node that reads by the rules from before asks
    /// for this set, and has to get what it always got.
    ///
    /// Memoized per `(group, ring_version)` — see [`ReplicaSetMemo`]. This is the funnel
    /// every durable message passes through, and the answer is a pure function of a
    /// topology that moves once per membership event, so the `O(N log N)` HRW pass is
    /// paid once per change rather than once per message.
    #[must_use]
    pub fn group_replica_set(&self, group: GroupId) -> Vec<NodeId> {
        if let Some(set) = self.memo_get(group) {
            return set;
        }
        // Miss: pay the HRW pass (and the `nodes()` clone it needs) once for this
        // `(group, topology)`. Computed exactly as it always was, so the memo can only
        // ever return what a direct computation would.
        let set = self.owner_led_replica_set(group, &self.nodes(), self.gossip_owner(group));
        self.memo_put(group, &set);
        set
    }

    /// The order in which the lease leader's planner takes nodes for `group`'s set
    /// (ADR 0094 D3): the ring's owner first, then every other member in the ring's
    /// order for the group. The set the ring wishes for at any width is a prefix of
    /// it. Every live member is in it, also one the planner may not use or may not
    /// name: a spare for a set is the next node after it that the planner may name,
    /// not the next one as it stands here.
    #[must_use]
    pub fn order_for_agreed_sets(&self, group: GroupId) -> Vec<NodeId> {
        let nodes = self.nodes();
        Self::owner_led_set_of_width(group, &nodes, self.owner_over(group, &nodes), nodes.len())
    }

    /// [`group_replica_set`](Self::group_replica_set) at an explicit `width` — the
    /// data path's form, which sizes a group's set by the replication record it
    /// read with the group's lease epoch rather than by the factor this placement
    /// last adopted (ADR 0080 §4). Memoised only at the adopted width.
    #[must_use]
    pub fn group_replica_set_of_width(&self, group: GroupId, width: usize) -> Vec<NodeId> {
        if width.max(1) == self.replicas {
            return self.group_replica_set(group);
        }
        Self::owner_led_set_of_width(group, &self.nodes(), self.gossip_owner(group), width)
    }

    /// Whether this node holds placement `group`'s committed lease (its actual owner).
    #[must_use]
    pub fn owns_group(&self, group: GroupId) -> bool {
        self.group_owner(group) == self.local
    }

    /// The cluster size this node knows it belongs to: the durable raft roster when one
    /// has been pushed (quorum-committed, so it cannot shrink while a majority is down;
    /// it shrinks on a consented decommission and when the lease leader drops a member
    /// its gossip has buried), else the high-water observed membership. It does not
    /// follow liveness down by itself: with a leader, a buried member leaves it a few
    /// ticks later; without one, nobody does. Shared by the derived write floor
    /// ([`min_replicas`](Self::min_replicas)) and the replication factor a group can be
    /// held to ([`replication_health`](Self::replication_health)).
    fn membership_witness(&self) -> usize {
        self.durable_roster
            .as_ref()
            .map(|(known, unknown)| known.len() + unknown)
            // An empty roster is an uninitialised raft group, not a one-member
            // cluster: fall through to the gossip high-water witness.
            .filter(|&members| members > 0)
            .unwrap_or(self.peak_members)
    }

    /// The configured replication factor R — the placement width, [`DEFAULT_REPLICAS`]
    /// at assembly. (Independent of the lease-voter cap: ADR 0021 keeps replication
    /// width and the voter set separate.)
    #[must_use]
    pub fn desired_replicas(&self) -> usize {
        self.replicas
    }

    /// Replication health across every placement group (#167): the configured R and the
    /// **smallest** replica set any group currently has. When a set truncates below R
    /// because too few nodes are alive, a durable append commits on that group with a
    /// smaller quorum than the operator configured — silently, before this. The smallest
    /// set is the worst-case durability right now; `min_actual < desired` is the signal an
    /// operator needs but was never given.
    ///
    /// Pure over the current membership snapshot, so it is unit-testable without a cluster
    /// and cheap enough to poll from the reconcile loop.
    ///
    /// A group the lease state holds an agreed set for (ADR 0094) is read by that set:
    /// the members gossip holds alive. A set does not shrink when a member dies, so
    /// its length says nothing; a member gossip has buried holds no copy that takes a
    /// write, and neither does one the lease state has no usable name for. A group
    /// without an agreed set, and every group of a state that is not armed, is read by
    /// the set gossip forms, as before.
    ///
    /// The factor a group is held to follows the roster down a few ticks after a
    /// member is buried, and gossip's sets close ranks with it. An agreed set does
    /// not. So an agreed set with a member that is not alive is held to its own size
    /// where that is above the factor: `desired` is then the size of the widest such
    /// set, and five members with two dead do not read as whole at three.
    #[must_use]
    pub fn replication_health(&self) -> ReplicationHealth {
        // The factor a group can be held to: R, capped by the cluster this node knows it
        // belongs to. A lone, never-peered node wants (and holds) one copy; a second node
        // raises it to two, and the catch-up sweep back-fills them. The witness never
        // follows liveness down, so a peer lost after it joined still reads as
        // under-replication.
        let desired = self.replicas.min(self.membership_witness()).max(1);
        // Shares the hot path's memo (see [`ReplicaSetMemo`]), so a poll over a settled
        // ring is 256 map lookups instead of 256 HRW passes. `nodes()` is still built
        // ONCE here and threaded into the misses, so a cold sweep costs no more than it
        // did before the memo existed.
        let nodes = self.nodes();
        // The widest agreed set that has a member which is not alive.
        let mut widest_short = 0;
        let min_actual = (0..NUM_GROUPS)
            .map(|g| {
                if let Some(agreed) = self.agreed(g) {
                    let alive = |member: &&NodeId| self.eligible.contains(*member);
                    let alive = agreed.set.iter().filter(alive).count();
                    let size = agreed.set.len() + agreed.unnamed;
                    if alive < size {
                        widest_short = widest_short.max(size);
                    }
                    return alive;
                }
                if let Some(set) = self.memo_get(g) {
                    return set.len();
                }
                let set = self.owner_led_replica_set(g, &nodes, self.gossip_owner(g));
                self.memo_put(g, &set);
                set.len()
            })
            .min()
            .unwrap_or(0);
        ReplicationHealth {
            desired: desired.max(widest_short),
            min_actual,
        }
    }

    /// The replica set `group` will have once `leaving` departs (ADR 0043 P3):
    /// the HRW selection over the current members minus that node. What the
    /// decommission drain hands each group's data to — computed BEFORE the leave,
    /// so the hand-off completes while the leaver still serves reads. HRW
    /// monotonicity means every current member of the set (other than the
    /// leaver) stays in it.
    #[must_use]
    pub fn group_replica_set_without(&self, group: GroupId, leaving: &NodeId) -> Vec<NodeId> {
        let nodes: Vec<NodeId> = self
            .eligible
            .iter()
            .filter(|n| *n != leaving)
            .cloned()
            .collect();
        // Owner-led by the DESIRED (HRW) post-leave owner (ADR 0049): the drain computes
        // where each group's data WILL go once `leaving` departs — the topology the
        // assigner then makes the committed lease — so it leads with the HRW owner over
        // the post-leave members, not a lease that still names the departing node.
        let owner = self.owner_over(group, &nodes);
        self.owner_led_replica_set(group, &nodes, owner)
    }

    /// The owner node for `client` — the owner of its placement group.
    #[must_use]
    pub fn owner(&self, client: &str) -> NodeId {
        self.group_owner(group_of(client))
    }

    /// The cluster-agreed owner of `client`'s session — see
    /// [`committed_group_owner`](Self::committed_group_owner) for why this is not
    /// [`owner`](Self::owner).
    #[must_use]
    pub fn committed_session_owner(&self, client: &str) -> Option<NodeId> {
        self.committed_group_owner(group_of(client))
    }

    /// The ordered replica set for `client` (owner first) — its group's replica set.
    #[must_use]
    pub fn replica_set(&self, client: &str) -> Vec<NodeId> {
        self.group_replica_set(group_of(client))
    }

    /// Whether this node owns `client` (i.e. owns its group).
    #[must_use]
    pub fn owns(&self, client: &str) -> bool {
        self.owner(client) == self.local
    }

    /// Where to relocate `client`'s session: `Some((owner, peer_addr))` when the
    /// owner is another node whose address is known, `None` when this node is the
    /// owner (no relocation) or the owner's address is not yet learned (serve
    /// locally — ADR 0005 degrade-don't-refuse).
    #[must_use]
    pub fn owner_route(&self, client: &str) -> Option<(NodeId, String)> {
        let owner = self.owner(client);
        if owner == self.local {
            return None;
        }
        self.addrs.get(&owner).map(|addr| (owner, addr.clone()))
    }

    /// Whether this node is in `client`'s replica set (owner or a failover
    /// replica).
    #[must_use]
    pub fn is_replica(&self, client: &str) -> bool {
        self.replica_set(client).iter().any(|n| n == &self.local)
    }

    /// The number of nodes currently eligible for placement (always ≥ 1).
    #[must_use]
    pub fn member_count(&self) -> usize {
        self.eligible.len()
    }

    /// The current eligible member set (this node plus non-`Dead` peers), in
    /// deterministic order — e.g. for the lease group to track desired voters.
    ///
    /// Stays a `Vec`: three callers need the owned ids to outlive the read guard
    /// (`durable_node.rs`'s committed-lease push, `cluster_store.rs`, and the
    /// hub's sweep, which builds a `BTreeSet` from them). Callers that only VISIT
    /// each member should use [`for_each_member`](Self::for_each_member) or
    /// [`all_members`](Self::all_members), which clone nothing (issue #613 item
    /// 1.2).
    /// Written in terms of [`for_each_member`](Self::for_each_member) on purpose:
    /// `eligible` is traversed in exactly ONE place in this type, so a future
    /// change to *which members count* (decommissioning, learners, suspect
    /// handling) lands on the owned and the borrowed view at once and they cannot
    /// drift. That single-definition property is the invariant item 1.2 is
    /// allowed to touch nothing else about.
    #[must_use]
    pub fn members(&self) -> Vec<NodeId> {
        #[cfg(test)]
        members_probe::record();
        let mut out = Vec::with_capacity(self.eligible.len());
        self.for_each_member(|id| out.push(id.clone()));
        out
    }

    /// Visit every eligible member, borrowing each id — no clone, no `Vec`.
    ///
    /// Iteration order is [`members`](Self::members)'s, so a caller converted
    /// from one to the other sees the same sequence (issue #613 item 1.2).
    pub fn for_each_member(&self, mut f: impl FnMut(&NodeId)) {
        for m in &self.eligible {
            f(m);
        }
    }

    /// Whether `pred` holds for EVERY eligible member, short-circuiting on the
    /// first `false`. Borrows each id: no clone, no `Vec` (issue #613 item 1.2).
    ///
    /// Iteration order is [`members`](Self::members)'s. Vacuously `true` for an
    /// empty set, which cannot occur — the local node is always eligible.
    ///
    /// **Lock discipline.** `pred` runs while the caller's read guard on this
    /// `Placement` is held (that is the point: nothing is copied out first). A
    /// predicate that takes the same lock again — anything reaching back into
    /// `Placement` through the same `RwLock` — DEADLOCKS. Keep predicates to data
    /// the caller already owns.
    #[must_use]
    pub fn all_members(&self, mut pred: impl FnMut(&NodeId) -> bool) -> bool {
        self.eligible.iter().all(&mut pred)
    }
}

/// Test-only call counter for [`Placement::members`] — the proof instrument for
/// issue #613 item 1.2.
///
/// Item 1.2's claim is that a caller that only *visits* the eligible set stops
/// paying `members`'s `Vec` plus one `String` clone per member. The honest way to
/// prove that without a counting global allocator (the workspace sets
/// `unsafe_code = "forbid"`, and `impl GlobalAlloc` needs `unsafe impl`) is to
/// count the CALLS to the allocating entry point: a correct
/// [`for_each_member`](Placement::for_each_member) records nothing, while an
/// implementation quietly written as `for id in self.members()` — which compiles
/// and is behaviourally identical, and is the exact regression this exists to
/// catch — records one.
///
/// `thread_local`, not a global `AtomicUsize`: libtest runs `#[test]`s in
/// parallel threads, and a shared counter would make every assertion here depend
/// on which other test happened to be running. Per-thread, the count is
/// deterministic.
///
/// **Scope, stated plainly.** `#[cfg(test)]` is active only while *this crate's*
/// own test target is built, so only `mqtt-cluster`'s unit tests can read this.
/// A `mqttd` hub test cannot: it links the ordinary, probe-free build. Proving
/// that the hub's converted call sites no longer reach `members` needs a probe on
/// the hub side (`mqttd`'s `hub/probe.rs`), not this one.
#[cfg(test)]
pub(crate) mod members_probe {
    use std::cell::Cell;

    thread_local! {
        static CALLS: Cell<usize> = const { Cell::new(0) };
    }

    /// Record one call to [`super::Placement::members`].
    pub(crate) fn record() {
        CALLS.with(|c| c.set(c.get() + 1));
    }

    /// Calls recorded on this thread since the last [`reset`].
    pub(crate) fn calls() -> usize {
        CALLS.with(Cell::get)
    }

    /// Zero the counter. Call at the top of any test that asserts on [`calls`] —
    /// the fixture helpers allocate rings of their own.
    pub(crate) fn reset() {
        CALLS.with(|c| c.set(0));
    }
}

#[cfg(test)]
mod tests {
    use super::{Placement, DEFAULT_REPLICAS};
    use crate::swim::MemberState;
    use crate::NodeId;

    fn node(s: &str) -> NodeId {
        NodeId(s.to_string())
    }

    /// Build a ring for `local` that has observed each of `peers` as Alive
    /// (each with a synthetic `<peer>:7000` peer-link address).
    fn ring(local: &str, peers: &[&str]) -> Placement {
        let mut p = Placement::new(node(local), DEFAULT_REPLICAS);
        for peer in peers {
            p.observe(
                &node(peer),
                MemberState::Alive,
                &format!("{peer}:7000"),
                None,
            );
        }
        p
    }

    // --- 2026-07-20 post-mortem: the data path follows the committed lease ---

    /// The committed lease (pushed via `set_lease_owners`) is the ACTUAL owner the data
    /// path resolves — it overrides the desired HRW ring in both directions (granting and
    /// revoking local ownership), and the committed owner leads its replica set so the
    /// lease holder always holds the group's data. The assigner's `hrw_owner` view is
    /// untouched, so reconcile keeps driving the lease toward HRW instead of freezing on
    /// the value it just read back.
    #[test]
    fn the_committed_lease_overrides_the_hrw_ring_on_the_data_path() {
        use super::NUM_GROUPS;
        use std::collections::BTreeMap;
        let mut p = ring("a", &["b", "c"]);
        // A group the HRW ring assigns to a PEER, and one it assigns to us.
        let g_peer = (0..NUM_GROUPS)
            .find(|g| p.hrw_owner(*g) == node("b"))
            .unwrap();
        let g_self = (0..NUM_GROUPS)
            .find(|g| p.hrw_owner(*g) == node("a"))
            .unwrap();

        // The committed lease says the OPPOSITE of HRW for each.
        let mut leases = BTreeMap::new();
        leases.insert(g_peer, node("a"));
        leases.insert(g_self, node("c"));
        p.set_lease_owners(leases);

        // Data path follows the committed lease — grant and revoke.
        assert_eq!(p.group_owner(g_peer), node("a"));
        assert!(
            p.owns_group(g_peer),
            "the committed lease grants us the group"
        );
        assert_eq!(p.group_owner(g_self), node("c"));
        assert!(
            !p.owns_group(g_self),
            "the committed lease moved our HRW group to c"
        );
        // The committed owner leads its replica set (holder holds the data).
        assert_eq!(p.group_replica_set(g_peer)[0], node("a"));
        assert_eq!(p.group_replica_set(g_self)[0], node("c"));

        // The assigner's desired-state view is unchanged (still HRW).
        assert_eq!(p.hrw_owner(g_peer), node("b"));
        assert_eq!(p.hrw_owner(g_self), node("a"));

        // A group with no committed lease still falls back to HRW.
        let g_unassigned = (0..NUM_GROUPS)
            .find(|g| *g != g_peer && *g != g_self)
            .unwrap();
        assert_eq!(p.group_owner(g_unassigned), p.hrw_owner(g_unassigned));
        assert_eq!(p.committed_owner(g_unassigned), None);
    }

    /// Issue #284: `committed_group_owner` answers only for CLUSTER-AGREED ownership —
    /// the same liveness filter as `group_owner`, but `None` instead of `group_owner`'s
    /// HRW fallback. That is what lets a caller DISRUPT a live session on the answer:
    /// an unsettled group (no lease pushed yet) and a corpse's lease are both the
    /// transient ring/lease split, and both must read as "no committed owner" rather
    /// than as an ownership move.
    #[test]
    fn the_committed_group_owner_never_falls_back_to_the_hrw_ring() {
        use super::NUM_GROUPS;
        use std::collections::BTreeMap;
        let mut p = ring("a", &["b", "c"]);
        // A group the HRW ring hands to b, with NO lease pushed for it.
        let g = (0..NUM_GROUPS)
            .find(|g| p.hrw_owner(*g) == node("b"))
            .unwrap();
        assert_eq!(
            p.group_owner(g),
            node("b"),
            "the data path falls back to HRW"
        );
        assert_eq!(
            p.committed_group_owner(g),
            None,
            "an unsettled group has no committed owner, however loudly HRW answers"
        );

        // Once the lease is committed, it answers — and agrees with the data path.
        let mut leases = BTreeMap::new();
        leases.insert(g, node("c"));
        p.set_lease_owners(leases);
        assert_eq!(p.committed_group_owner(g), Some(node("c")));
        assert_eq!(p.group_owner(g), node("c"));

        // A corpse's lease is not cluster-agreed ownership either: `group_owner`
        // degrades to HRW, and this accessor goes quiet rather than naming a mover.
        p.observe(&node("c"), MemberState::Dead, "", None);
        assert_eq!(p.committed_group_owner(g), None);
        assert_eq!(p.group_owner(g), p.hrw_owner(g));

        // The client-keyed form is the same answer over `group_of`.
        let mut p = ring("a", &["b", "c"]);
        let mut leases = BTreeMap::new();
        leases.insert(super::group_of("some-client"), node("b"));
        p.set_lease_owners(leases);
        assert_eq!(
            p.committed_session_owner("some-client"),
            Some(node("b")),
            "client-keyed accessor resolves through group_of"
        );
        assert_eq!(p.committed_session_owner("another-client-entirely"), None);
    }

    /// Issue #284 round-2 finding 3: the ownership VERSION moves only on a change that can
    /// actually move a committed owner (or its reachability). The durable driver re-pushes
    /// the same lease map every reconcile tick and SWIM re-observes the same members
    /// constantly, so a version that moved on every push would gate nothing and the hub's
    /// `O(online sessions)` rehome pass would still run every second, forever.
    #[test]
    fn the_ownership_version_moves_only_on_a_real_committed_change() {
        use std::collections::BTreeMap;
        let mut p = ring("a", &["b"]);
        let base = p.ownership_epoch();

        // Re-observing a member with the SAME state and address changes nothing.
        p.observe(&node("b"), MemberState::Alive, "b:7000", None);
        assert_eq!(
            p.ownership_epoch(),
            base,
            "a repeat observation is not a change"
        );

        // Pushing the same (empty) lease map changes nothing either.
        p.set_lease_owners(BTreeMap::new());
        assert_eq!(
            p.ownership_epoch(),
            base,
            "an unchanged lease push is not a change"
        );

        // A real committed move does.
        let mut leases = BTreeMap::new();
        leases.insert(super::group_of("cl"), node("b"));
        p.set_lease_owners(leases.clone());
        let moved = p.ownership_epoch();
        assert!(moved > base, "a committed lease move must move the version");
        p.set_lease_owners(leases);
        assert_eq!(p.ownership_epoch(), moved, "...and then settle again");

        // So does a new member, a learned address, and a death — each of which can change
        // who a committed owner is, or whether it can be relocated to.
        p.observe(&node("c"), MemberState::Alive, "", None);
        let with_c = p.ownership_epoch();
        assert!(with_c > moved);
        p.observe(&node("c"), MemberState::Alive, "c:7000", None);
        let with_addr = p.ownership_epoch();
        assert!(with_addr > with_c, "learning an address is a change");
        p.observe(&node("c"), MemberState::Dead, "", None);
        assert!(p.ownership_epoch() > with_addr);
    }

    /// Issue #284 round-2 finding 3: the snapshot the hub scans is lock-free and answers
    /// exactly the two questions the rehome pass asks — who cluster-agreed-owns this
    /// session (with `committed_group_owner`'s liveness filter applied), and can this node
    /// route a relocation there at all.
    #[test]
    fn the_committed_ownership_snapshot_filters_a_corpse_and_reports_routability() {
        use std::collections::BTreeMap;
        let mut p = ring("a", &["b"]);
        // c is eligible but its peer address was never learned.
        p.observe(&node("c"), MemberState::Alive, "", None);
        let mut leases = BTreeMap::new();
        leases.insert(super::group_of("to-b"), node("b"));
        leases.insert(super::group_of("to-c"), node("c"));
        p.set_lease_owners(leases);

        let own = p.committed_ownership();
        assert_eq!(own.epoch(), p.ownership_epoch());
        assert_eq!(own.session_owner("to-b"), Some(&node("b")));
        assert!(
            own.is_relocatable(&node("b")),
            "b's peer address is known, so a rehome can send the client there"
        );
        assert_eq!(own.session_owner("to-c"), Some(&node("c")));
        assert!(
            !own.is_relocatable(&node("c")),
            "an owner with no known address is NOT relocatable (ADR 0005 §5)"
        );
        assert!(
            !own.is_relocatable(&node("a")),
            "this node is never a relocation target"
        );
        assert_eq!(own.session_owner("no-lease-for-this-one"), None);

        // A corpse's lease is filtered out of the snapshot exactly as
        // `committed_group_owner` filters it, so it can never trigger a rehome.
        p.observe(&node("b"), MemberState::Dead, "", None);
        assert_eq!(p.committed_ownership().session_owner("to-b"), None);
    }

    /// The liveness rule: a committed lease held by a node SWIM has declared **Dead** is
    /// not honored — the group falls back to HRW (over the survivors) at the same tick
    /// the death lands in placement, so the data path never routes to a corpse and the
    /// replica set settles together with membership (the catch-up sweep's arming
    /// invariant, ADR 0043 P1 — without this, a dead owner's groups change replica set
    /// again when their leases migrate ticks later, after the sweep already ran, leaving
    /// takeover recovery permanently `NoQuorum`). A merely-Suspect holder stays
    /// lease-first: the overlay's whole point is a *live* holder the gossip view has
    /// momentarily skewed away from.
    #[test]
    fn a_dead_holders_lease_falls_back_to_hrw_a_suspect_holders_does_not() {
        use super::NUM_GROUPS;
        use std::collections::BTreeMap;
        let mut p = ring("a", &["b", "c"]);
        // A group HRW-owned by us, lease-held by b.
        let g = (0..NUM_GROUPS)
            .find(|g| p.hrw_owner(*g) == node("a"))
            .unwrap();
        let mut leases = BTreeMap::new();
        leases.insert(g, node("b"));
        p.set_lease_owners(leases);
        assert_eq!(p.group_owner(g), node("b"), "live holder: lease-first");

        // Suspect is NOT dead — the lease still rules.
        p.observe(&node("b"), MemberState::Suspect, "b:7000", None);
        assert_eq!(p.group_owner(g), node("b"), "suspect holder: lease-first");

        // Dead: the lease is a corpse's — fall back to HRW over the survivors, and the
        // replica set is led by the fallback owner (no dead node in it).
        p.observe(&node("b"), MemberState::Dead, "", None);
        assert_eq!(
            p.group_owner(g),
            p.hrw_owner(g),
            "dead holder: HRW fallback"
        );
        assert_ne!(p.group_owner(g), node("b"));
        assert!(
            !p.group_replica_set(g).contains(&node("b")),
            "a dead holder must not appear in the replica set"
        );
        // The raw committed record is still observable (diagnostics), just not honored.
        assert_eq!(p.committed_owner(g), Some(node("b")));

        // The holder rejoining (Alive) restores lease-first ownership.
        p.observe(&node("b"), MemberState::Alive, "b:7000", None);
        assert_eq!(p.group_owner(g), node("b"), "rejoined holder: lease-first");
    }

    /// The agreed sets of one group: `holder` leading `set`, at `epoch`.
    fn agreed_of(epoch: u64, set: &[&str]) -> super::AgreedGroup {
        super::AgreedGroup {
            epoch,
            holder: set.first().map(|name| node(name)),
            set: set.iter().map(|name| node(name)).collect(),
            ..super::AgreedGroup::default()
        }
    }

    /// The agreed sets of an armed state with one group in it.
    fn view(group: super::GroupId, agreed: super::AgreedGroup) -> BTreeMapOf {
        BTreeMapOf::from([(group, agreed)])
    }

    type BTreeMapOf = std::collections::BTreeMap<super::GroupId, super::AgreedGroup>;

    /// A set change under one holder moves the agreed version, which readers of the
    /// agreed sets watch, and neither the ring nor the ownership version: no owner
    /// moved, and the sets gossip forms do not read the agreed ones.
    #[test]
    fn a_set_change_moves_the_agreed_version_and_neither_the_ring_nor_the_ownership_version() {
        let mut p = ring("a", &["b", "c", "d"]);
        p.set_agreed(Some(view(7, agreed_of(4, &["a", "b"]))));
        let before = (p.agreed_version(), p.ring_version, p.ownership_epoch());
        p.set_agreed(Some(view(7, agreed_of(5, &["a", "c"]))));
        assert_eq!(p.agreed_version(), before.0 + 1);
        assert_eq!((p.ring_version, p.ownership_epoch()), (before.1, before.2));
        // The same view again moves nothing.
        p.set_agreed(Some(view(7, agreed_of(5, &["a", "c"]))));
        assert_eq!(p.agreed_version(), before.0 + 1);
    }

    /// The ownership version moves where an owner can: when the sets appear, when a
    /// group gains or loses its entry, when a holder changes, and when the sets go
    /// again at a disarming.
    #[test]
    fn the_ownership_version_moves_at_the_arming_and_not_at_a_set_change() {
        let mut p = ring("a", &["b", "c"]);
        let mut last = p.ownership_epoch();
        let mut moved = |p: &Placement| {
            let now = p.ownership_epoch();
            let moved = now != last;
            last = now;
            moved
        };
        let ring = p.ring_version;
        p.set_agreed(Some(BTreeMapOf::new()));
        assert!(moved(&p), "the arming");
        assert_eq!(
            p.ring_version,
            ring + 1,
            "the ring moves with the ownership"
        );
        p.set_agreed(Some(view(7, agreed_of(4, &["a", "b"]))));
        assert!(moved(&p), "a group gains its entry");
        p.set_agreed(Some(view(7, agreed_of(5, &["a", "c"]))));
        assert!(!moved(&p), "a set change under one holder");
        p.set_agreed(Some(view(7, agreed_of(6, &["c", "a"]))));
        assert!(moved(&p), "another holder");
        p.set_agreed(Some(BTreeMapOf::new()));
        assert!(moved(&p), "a group loses its entry");
        p.set_agreed(None);
        assert!(moved(&p), "the disarming");
        assert!(!p.is_armed());
    }

    /// The set accessors give the set gossip forms, with a view of the agreed sets or
    /// without one: for every group, whatever the agreed set is, also one that differs
    /// from gossip's in its holder, and one with a member that has no name.
    #[test]
    fn the_set_accessors_give_the_gossip_set_with_a_view_or_without() {
        use super::NUM_GROUPS;
        let mut p = ring("a", &["b", "c", "d"]);
        // The set at the placement's own width, and at every other width up to the
        // number of nodes: the form the data path asks for goes another way there.
        let sets = |p: &Placement| -> Vec<(Vec<NodeId>, Vec<Vec<NodeId>>)> {
            let widths = |g| {
                (1..=4)
                    .map(|w| p.group_replica_set_of_width(g, w))
                    .collect()
            };
            (0..NUM_GROUPS)
                .map(|g| (p.group_replica_set(g), widths(g)))
                .collect()
        };
        let before = sets(&p);
        let health = p.replication_health();
        let mut agreed = BTreeMapOf::new();
        for g in 0..NUM_GROUPS {
            // Led by a node gossip's set does not lead with, where there is one.
            let other = ["a", "b", "c", "d"]
                .into_iter()
                .find(|name| node(name) != before[usize::try_from(g).unwrap()].0[0])
                .unwrap();
            let mut entry = agreed_of(9, &[other, "a"]);
            entry.unnamed = usize::from(g % 2 == 1);
            agreed.insert(g, entry);
        }
        // The arming moved the ring, so the memo is cold: the accessors compute
        // every set anew, under the view.
        p.set_agreed(Some(agreed.clone()));
        assert_eq!(sets(&p), before);
        // And cold again, with the health poll asked first. It shares the sets'
        // memo, and must not leave a set led by an agreed holder behind for the
        // accessors to find.
        p.set_agreed(None);
        p.set_agreed(Some(agreed));
        // Armed, the health goes by the agreed sets: two living members each here.
        let armed = p.replication_health();
        assert_eq!((armed.desired, armed.min_actual), (health.desired, 2));
        assert_eq!(sets(&p), before);
        for (set, _) in sets(&p) {
            assert!(!set.is_empty());
        }
        p.set_agreed(None);
        assert_eq!(sets(&p), before);
    }

    /// Under agreed sets the health is read from them: a group's size is how many
    /// members of its agreed set gossip holds alive. A member that died still stands
    /// in the set, and reads as a copy that is missing; so does a member the lease
    /// state has no usable name for. A group without an agreed set is read by the
    /// set gossip forms, and so is every group once the state is disarmed.
    #[test]
    fn an_agreed_set_with_a_dead_member_reads_as_under_replicated() {
        let mut p = ring("a", &["b", "c", "d"]);
        let unarmed = p.replication_health();
        assert_eq!((unarmed.desired, unarmed.min_actual), (3, 3));
        // One group has an agreed set of three; the others have none.
        p.set_agreed(Some(view(7, agreed_of(9, &["a", "b", "c"]))));
        let whole = p.replication_health();
        assert_eq!((whole.desired, whole.min_actual), (3, 3));
        assert!(!whole.is_under_replicated());

        // A member of the set dies. Gossip's own sets close ranks over the fourth
        // node; the agreed set still names the dead one.
        p.observe(&node("b"), MemberState::Dead, "", None);
        let short = p.replication_health();
        assert_eq!((short.desired, short.min_actual), (3, 2));
        assert!(short.is_under_replicated());
        p.set_agreed(None);
        assert_eq!(p.replication_health().min_actual, 3, "gossip's sets");

        // A member without a usable name is no copy either.
        let mut unnamed = agreed_of(9, &["a", "c"]);
        unnamed.unnamed = 1;
        p.set_agreed(Some(view(7, unnamed)));
        assert_eq!(p.replication_health().min_actual, 2);
    }

    /// The planner's order for a group begins with the ring's owner and holds every
    /// live member once. The ring's set at any width is its beginning, and a dead
    /// member is not in it.
    #[test]
    fn the_order_begins_with_the_ring_owner_and_holds_every_live_member() {
        use super::NUM_GROUPS;
        use std::collections::BTreeSet;
        let mut p = Placement::new(node("a"), 3);
        for peer in ["b", "c", "d", "e"] {
            p.observe(&node(peer), MemberState::Alive, "", None);
        }
        for group in 0..NUM_GROUPS {
            let order = p.order_for_agreed_sets(group);
            assert_eq!(order[0], p.hrw_owner(group), "group {group}");
            let once: BTreeSet<&NodeId> = order.iter().collect();
            assert_eq!((order.len(), once.len()), (5, 5), "group {group}");
            for width in 1..=5 {
                let set = p.group_replica_set_of_width(group, width);
                assert_eq!(set[..], order[..width], "group {group} at width {width}");
            }
        }
        p.observe(&node("c"), MemberState::Dead, "", None);
        let order = p.order_for_agreed_sets(7);
        assert!(order.len() == 4 && !order.contains(&node("c")), "{order:?}");
        assert_eq!(order[0], p.hrw_owner(7));
    }

    /// The factor a group is held to follows the roster down once the lease leader
    /// has dropped a buried member, and gossip's sets close ranks with it. An agreed
    /// set does not: five members with two dead still needs three of five, and one
    /// more death stops it. So a set that is short is held to its own size, and the
    /// health does not read as recovered while it is. A member without a usable name
    /// makes a set short the same way.
    #[test]
    fn an_agreed_set_stays_short_when_the_roster_has_dropped_its_dead() {
        let mut p = Placement::new(node("a"), 5);
        for peer in ["b", "c", "d", "e"] {
            p.observe(&node(peer), MemberState::Alive, "", None);
        }
        p.set_agreed(Some(view(7, agreed_of(9, &["a", "b", "c", "d", "e"]))));
        let whole = p.replication_health();
        assert_eq!((whole.desired, whole.min_actual), (5, 5));
        for dead in ["b", "c"] {
            p.observe(&node(dead), MemberState::Dead, "", None);
        }
        p.set_durable_roster(["a", "d", "e"].into_iter().map(node).collect(), 0);
        let short = p.replication_health();
        assert_eq!((short.desired, short.min_actual), (5, 3));
        assert!(short.is_under_replicated());
        // Three living named members and one without a name: short of four.
        let mut unnamed = agreed_of(9, &["a", "d", "e"]);
        unnamed.unnamed = 1;
        p.set_agreed(Some(view(7, unnamed)));
        let short = p.replication_health();
        assert_eq!((short.desired, short.min_actual), (4, 3));
        // A whole set of three is what the roster wants, and so are gossip's sets.
        p.set_agreed(Some(view(7, agreed_of(9, &["a", "d", "e"]))));
        assert!(!p.replication_health().is_under_replicated());
        p.set_agreed(None);
        assert!(!p.replication_health().is_under_replicated());
    }

    /// With a view, the owner is the holder the lease state names: not the HRW owner,
    /// and not the lease owner that was pushed beside it, where the two differ.
    #[test]
    fn with_a_view_the_holder_is_the_lease_states() {
        use super::NUM_GROUPS;
        let mut p = ring("a", &["b", "c"]);
        let g = (0..NUM_GROUPS)
            .find(|g| p.hrw_owner(*g) == node("a"))
            .unwrap();
        // A lease owner was pushed beside the view, alive, and it is another node:
        // the driver reads the two at two moments, and a move can fall between.
        p.set_lease_owners(std::collections::BTreeMap::from([(g, node("b"))]));
        p.set_agreed(Some(view(g, agreed_of(4, &["c", "b"]))));
        assert_eq!(p.group_owner(g), node("c"));
        assert_eq!(p.committed_group_owner(g), Some(node("c")));
        assert_eq!(p.committed_ownership().committed.get(&g), Some(&node("c")));
        assert!(!p.owns_group(g));
        assert_eq!(
            p.gossip_owner(g),
            node("b"),
            "the gossip owner is as it was"
        );
        p.set_lease_owners(std::collections::BTreeMap::new());
        assert_eq!(p.gossip_owner(g), node("a"));
        // A group without an entry: as before.
        let other = (0..NUM_GROUPS).find(|o| *o != g).unwrap();
        assert_eq!(p.group_owner(other), p.gossip_owner(other));
        // A holder the lease state has no usable name for: the owner is what gossip
        // makes of the group, and no committed owner, also where gossip names a live
        // lease owner. A guess is not acted on by what moves sessions.
        let mut unnamed = agreed_of(4, &["c", "b"]);
        unnamed.holder = None;
        p.set_agreed(Some(view(g, unnamed)));
        assert_eq!(p.group_owner(g), node("a"));
        assert_eq!(p.committed_group_owner(g), None);
        p.set_lease_owners(std::collections::BTreeMap::from([(g, node("b"))]));
        assert_eq!(p.group_owner(g), node("b"));
        assert_eq!(p.committed_group_owner(g), None);
        assert_eq!(p.committed_ownership().committed.get(&g), None);
        // Disarmed, the live lease owner is the committed owner again.
        p.set_agreed(None);
        assert_eq!(p.committed_group_owner(g), Some(node("b")));
    }

    /// Armed, a holder gossip has buried is still the owner: no node takes itself for
    /// it by the fallback, which is for sets that move with membership. The unarmed
    /// rule is the test above this group of tests.
    #[test]
    fn a_buried_holder_is_still_the_owner_when_armed() {
        use super::NUM_GROUPS;
        let mut p = ring("a", &["b", "c"]);
        let g = (0..NUM_GROUPS)
            .find(|g| p.hrw_owner(*g) == node("a"))
            .unwrap();
        p.set_lease_owners(std::collections::BTreeMap::from([(g, node("b"))]));
        p.set_agreed(Some(view(g, agreed_of(4, &["b", "c"]))));
        assert!(!p.holder_buried(g));
        p.observe(&node("b"), MemberState::Dead, "", None);
        assert_eq!(p.group_owner(g), node("b"));
        assert!(p.holder_buried(g));
        assert!(!p.owns_group(g), "this node took itself for the owner");
        // The set gossip forms has moved on without the buried node, as before.
        assert_eq!(p.gossip_owner(g), p.hrw_owner(g));
        assert!(!p.group_replica_set(g).contains(&node("b")));
        // Disarmed, the rule from before is back.
        p.set_agreed(None);
        assert_eq!(p.group_owner(g), p.hrw_owner(g));
        assert!(!p.holder_buried(g));
    }

    /// The three owner accessors agree when armed: the owner, the committed owner,
    /// and the snapshot of committed ownership, for a holder that is alive and for one
    /// gossip has buried.
    #[test]
    fn the_three_owner_accessors_agree_when_armed() {
        use super::NUM_GROUPS;
        let mut p = ring("a", &["b", "c"]);
        let client = (0..10_000)
            .map(|i| format!("client-{i}"))
            .find(|c| p.hrw_owner(super::group_of(c)) == node("a"))
            .unwrap();
        let g = super::group_of(&client);
        assert!(g < NUM_GROUPS);
        p.set_agreed(Some(view(g, agreed_of(4, &["b", "c"]))));
        for buried in [false, true] {
            if buried {
                p.observe(&node("b"), MemberState::Dead, "", None);
            }
            assert_eq!(p.group_owner(g), node("b"), "buried {buried}");
            assert_eq!(
                p.committed_group_owner(g),
                Some(node("b")),
                "buried {buried}"
            );
            let snapshot = p.committed_ownership();
            assert_eq!(
                snapshot.committed.get(&g),
                Some(&node("b")),
                "buried {buried}"
            );
            assert_eq!(p.committed_session_owner(&client), Some(node("b")));
        }
    }

    /// A set with a member that has no usable name has no stamp target: no copy is
    /// current for it. While the entry from before the arming stands, the target is
    /// that entry's set; a group without agreed sets has the gossip set.
    #[test]
    fn a_set_with_an_unnamed_member_has_no_stamp_target() {
        let mut p = ring("a", &["b", "c"]);
        assert_eq!(p.stamp_target(7), Some(p.group_replica_set(7)));
        p.set_agreed(Some(view(7, agreed_of(4, &["a", "b"]))));
        assert_eq!(p.stamp_target(7), Some(vec![node("a"), node("b")]));
        assert_eq!(p.stamp_target(8), Some(p.group_replica_set(8)));
        let mut unnamed = agreed_of(4, &["a", "b"]);
        unnamed.unnamed = 1;
        p.set_agreed(Some(view(7, unnamed.clone())));
        assert_eq!(p.stamp_target(7), None);
        // The entry from before the arming decides while it stands.
        unnamed.legacy = Some(vec![node("b"), node("c")]);
        p.set_agreed(Some(view(7, unnamed.clone())));
        assert_eq!(p.stamp_target(7), Some(vec![node("b"), node("c")]));
        unnamed.legacy_unnamed = 1;
        p.set_agreed(Some(view(7, unnamed)));
        assert_eq!(p.stamp_target(7), None);
        let entry = agreed_of(4, &["a", "b"]);
        let earlier = std::collections::BTreeSet::from([node("c")]);
        let entry = super::AgreedGroup { earlier, ..entry };
        assert_eq!(entry.named().len(), 3);
    }

    /// No agreed sets is the state from before: telling a placement that has none
    /// that there are none changes nothing of it.
    #[test]
    fn no_agreed_sets_is_the_state_before() {
        let mut p = ring("a", &["b", "c"]);
        p.set_lease_owners(std::collections::BTreeMap::from([(7, node("b"))]));
        let before = format!("{p:?}");
        p.set_agreed(None);
        assert_eq!(format!("{p:?}"), before);
        assert!(!p.is_armed() && p.agreed(7).is_none());
        assert_eq!(p.stamp_digest(&std::collections::BTreeSet::new()), None);
    }

    /// The stamp digest moves with the targets and names of the groups this node is
    /// in, and of the groups it holds a stamp for, and with no other group's.
    #[test]
    fn the_stamp_digest_moves_only_with_this_nodes_targets() {
        let mut p = ring("a", &["b", "c", "d"]);
        let stamped = std::collections::BTreeSet::from([9]);
        let mut both =
            |ours: super::AgreedGroup, held: super::AgreedGroup, other: super::AgreedGroup| {
                p.set_agreed(Some(BTreeMapOf::from([(7, ours), (9, held), (11, other)])));
                p.stamp_digest(&stamped).unwrap()
            };
        let ours = agreed_of(4, &["a", "b"]);
        let held = agreed_of(4, &["c", "d"]);
        let other = agreed_of(4, &["b", "c"]);
        let first = both(ours.clone(), held.clone(), other.clone());
        // A group this node is not in and holds no stamp for: nothing.
        assert_eq!(
            both(ours.clone(), held.clone(), agreed_of(5, &["c", "d"])),
            first
        );
        // Its own group's set, the set of a group it holds a stamp for, and an
        // earlier member of its own group: each moves it.
        assert_ne!(
            both(agreed_of(5, &["a", "c"]), held.clone(), other.clone()),
            first
        );
        assert_ne!(
            both(ours.clone(), agreed_of(5, &["c", "b"]), other.clone()),
            first
        );
        let earlier = std::collections::BTreeSet::from([node("d")]);
        let with_earlier = super::AgreedGroup {
            earlier,
            ..ours.clone()
        };
        assert_ne!(both(with_earlier, held.clone(), other.clone()), first);
        // The holder a sweep asks, among the same members: the target of the entry
        // from before the arming does not move with it.
        let before = |holder: &str| super::AgreedGroup {
            holder: Some(node(holder)),
            legacy: Some(vec![node("a"), node("b")]),
            chain: 1,
            ..ours.clone()
        };
        let led_by_a = both(before("a"), held.clone(), other.clone());
        assert_ne!(led_by_a, first, "the entry from before the arming stands");
        assert_ne!(both(before("b"), held.clone(), other.clone()), led_by_a);
        // A set that cannot be named, of a group whose sets name this node: it is
        // this node's to wait for.
        let unnamed = |set: &[&str]| super::AgreedGroup {
            unnamed: 1,
            ..agreed_of(4, set)
        };
        let waits = both(ours.clone(), held.clone(), unnamed(&["b", "a"]));
        assert_ne!(waits, first);
        assert_eq!(both(ours.clone(), held.clone(), unnamed(&["b"])), first);
        // An epoch alone, with the same sets, does not.
        assert_eq!(both(agreed_of(8, &["a", "b"]), held, other), first);
    }

    /// The seal of a group whose set did not change since the arming takes the
    /// entry from before the arming away and leaves target and names as they were.
    /// The number moves all the same: from then on only the key lists of the nodes
    /// the group's sets name count, and a copy that a stale key kept hollow can be
    /// stamped.
    #[test]
    fn the_stamp_digest_moves_when_the_entry_from_before_the_arming_goes() {
        let mut p = ring("a", &["b", "c"]);
        let nothing = std::collections::BTreeSet::new();
        let sealed = agreed_of(4, &["a", "b"]);
        let standing = super::AgreedGroup {
            legacy: Some(sealed.set.clone()),
            chain: 1,
            ..sealed.clone()
        };
        assert_eq!(standing.target(), sealed.target());
        assert_eq!(standing.named(), sealed.named());
        p.set_agreed(Some(view(7, standing)));
        let before = p.stamp_digest(&nothing);
        p.set_agreed(Some(view(7, sealed)));
        assert_ne!(p.stamp_digest(&nothing), before);
    }

    /// Until the durable driver reports a committed lease, the data path is exactly the
    /// HRW ring — so every existing (non-durable / pre-lease) behaviour is preserved.
    #[test]
    fn an_empty_lease_map_leaves_the_hrw_ring_unchanged() {
        use super::NUM_GROUPS;
        let p = ring("a", &["b", "c"]);
        for g in 0..NUM_GROUPS {
            assert_eq!(p.group_owner(g), p.hrw_owner(g));
            assert_eq!(p.owns_group(g), p.hrw_owner(g) == node("a"));
            assert_eq!(p.committed_owner(g), None);
        }
    }

    // --- ADR 0049: durable ownership restricted to lease voters ---

    /// Every group's owner is a voter, and no session id maps to a learner owner —
    /// the invariant that closes the placement × voter-cap availability bug.
    #[test]
    fn voter_restricted_owner_is_always_a_voter() {
        use super::NUM_GROUPS;
        use std::collections::BTreeSet;
        // 7-node cluster, voter_cap 5: b..f are voters, g/h are permanent learners.
        let mut p = ring("a", &["b", "c", "d", "e", "f", "g"]);
        p.observe(&node("h"), MemberState::Alive, "h:7000", None);
        assert_eq!(p.member_count(), 8);
        let voters: BTreeSet<NodeId> = ["a", "b", "c", "d", "e"].iter().map(|s| node(s)).collect();
        p.set_voters(voters.clone());

        for g in 0..NUM_GROUPS {
            let owner = p.group_owner(g);
            assert!(
                voters.contains(&owner),
                "group {g} owner {owner:?} is not a voter"
            );
            // The owner always holds the group's data (owner ∈ replica set).
            assert!(
                p.group_replica_set(g).contains(&owner),
                "group {g} replica set missing its owner"
            );
        }
    }

    /// ADR 0080 §4 rests on this: for every group, the replica set at a smaller
    /// factor is a prefix of the set at a larger one, including a committed owner
    /// that HRW would not rank first and a set truncated by the member count.
    #[test]
    fn a_narrower_replica_set_is_a_prefix_of_a_wider_one() {
        use super::NUM_GROUPS;
        let p = ring("a", &["b", "c", "d", "e"]);
        let mut leased = p.clone();
        leased.set_lease_owners((0..NUM_GROUPS).map(|g| (g, node("e"))).collect());
        for p in [&p, &leased] {
            for group in 0..NUM_GROUPS {
                for narrow in 1..=6 {
                    for wide in narrow..=7 {
                        let small = p.group_replica_set_of_width(group, narrow);
                        let large = p.group_replica_set_of_width(group, wide);
                        assert_eq!(small[..], large[..small.len()], "group {group}");
                    }
                }
            }
        }
    }

    /// The joint prefix is adopted beside the width and dropped once the change
    /// closes; a prefix no narrower than the set is no joint phase.
    #[test]
    fn the_joint_prefix_follows_the_replication_record() {
        let mut p = ring("a", &["b", "c"]);
        assert!(p.set_replication(3, Some(2)));
        assert_eq!((p.desired_replicas(), p.joint_prefix()), (3, Some(2)));
        assert!(!p.set_replication(3, Some(2)), "no change");
        assert!(p.set_replication(2, None));
        assert_eq!((p.desired_replicas(), p.joint_prefix()), (2, None));
        assert!(!p.set_replication(2, Some(2)));
        assert_eq!(p.joint_prefix(), None);
    }

    /// Ownership is voter-bounded, but data replication still spans learners —
    /// ADR 0021 §2's decoupling of replication from the voter cap is preserved.
    #[test]
    fn replicas_still_span_learners() {
        use super::NUM_GROUPS;
        use std::collections::BTreeSet;
        let mut p = ring("a", &["b", "c", "d", "e", "f", "g"]);
        let voters: BTreeSet<NodeId> = ["a", "b", "c"].iter().map(|s| node(s)).collect();
        p.set_voters(voters);
        let learners = [node("d"), node("e"), node("f"), node("g")];
        // At least one group replicates onto a learner (data domain > voter set).
        let hits_learner =
            (0..NUM_GROUPS).any(|g| p.group_replica_set(g).iter().any(|n| learners.contains(n)));
        assert!(
            hits_learner,
            "no group replicates to a learner — spread collapsed to voters"
        );
    }

    /// With no voter set known (bootstrap / non-durable), ownership falls back to
    /// the full eligible set — identical to pre-ADR-0049 behaviour.
    #[test]
    fn empty_voters_falls_back_to_eligible() {
        use super::NUM_GROUPS;
        let p = ring("a", &["b", "c", "d"]);
        // No set_voters call → voters empty → owner over all eligible.
        for g in 0..NUM_GROUPS {
            let owner = p.group_owner(g);
            assert!(p.members().contains(&owner));
            assert!(p.group_replica_set(g).contains(&owner));
        }
    }

    #[test]
    fn alone_this_node_owns_everything() {
        let p = Placement::new(node("a"), DEFAULT_REPLICAS);
        assert_eq!(p.member_count(), 1);
        for c in ["x", "y", "session-42"] {
            assert_eq!(p.owner(c), node("a"));
            assert!(p.owns(c));
            assert_eq!(p.replica_set(c), vec![node("a")]);
        }
    }

    #[test]
    fn alive_and_suspect_are_eligible_dead_is_removed() {
        let mut p = ring("a", &["b", "c"]);
        assert_eq!(p.member_count(), 3);

        // Suspect keeps the node in the ring (no churn on a transient blip).
        p.observe(&node("b"), MemberState::Suspect, "b:7000", None);
        assert_eq!(p.member_count(), 3);

        // Dead removes it.
        p.observe(&node("c"), MemberState::Dead, "", None);
        assert_eq!(p.member_count(), 2);

        // A node first seen as Suspect is still a member.
        p.observe(&node("d"), MemberState::Suspect, "d:7000", None);
        assert_eq!(p.member_count(), 3);
    }

    #[test]
    fn this_node_is_never_removed() {
        let mut p = ring("a", &["b"]);
        // Even a (spurious) Dead about ourselves must not drop us.
        p.observe(&node("a"), MemberState::Dead, "", None);
        assert_eq!(p.member_count(), 2);
        // We can still own keys.
        assert!(["x", "y", "z", "w"].iter().any(|c| p.owns(c)));
    }

    #[test]
    fn owner_route_points_at_a_remote_owner_and_is_none_when_local() {
        let p = ring("a", &["b", "c", "d", "e"]);
        let mut remote = 0;
        for i in 0..200 {
            let c = format!("client-{i}");
            match p.owner_route(&c) {
                None => {
                    // No route iff this node is the owner.
                    assert!(p.owns(&c), "no route for {c} but it is not local-owned");
                }
                Some((owner, addr)) => {
                    assert_ne!(owner, node("a"));
                    assert_eq!(owner, p.owner(&c));
                    assert_eq!(addr, format!("{}:7000", owner.0));
                    remote += 1;
                }
            }
        }
        assert!(remote > 0, "some sessions should route to a remote owner");
    }

    #[test]
    fn owner_route_is_none_until_the_owner_address_is_known() {
        // A peer eligible for placement but with no address yet cannot be a relay
        // target — serve locally rather than guess.
        let mut p = Placement::new(node("a"), DEFAULT_REPLICAS);
        p.observe(&node("b"), MemberState::Alive, "", None); // eligible, address unknown
        for i in 0..200 {
            let c = format!("client-{i}");
            if p.owner(&c) == node("b") {
                assert_eq!(
                    p.owner_route(&c),
                    None,
                    "no address → no route → serve local"
                );
            }
        }
    }

    #[test]
    fn replica_set_shrinks_gracefully_below_r() {
        let p = ring("a", &["b"]); // 2 members, R = 3
        let rs = p.replica_set("session-x");
        assert_eq!(rs.len(), 2, "replica set capped at the member count");
        assert_eq!(rs[0], p.owner("session-x"), "owner leads the replica set");
        // R is honored once enough members exist.
        let p = ring("a", &["b", "c", "d", "e"]); // 5 members
        assert_eq!(p.replica_set("session-x").len(), 3);
    }

    #[test]
    fn owns_and_is_replica_agree_with_the_ring() {
        let p = ring("a", &["b", "c", "d", "e"]);
        for i in 0..200 {
            let c = format!("client-{i}");
            let rs = p.replica_set(&c);
            assert_eq!(p.owns(&c), rs.first() == Some(&node("a")));
            assert_eq!(p.is_replica(&c), rs.contains(&node("a")));
            // The owner is always the head of the replica set.
            assert_eq!(p.owner(&c), rs[0]);
        }
    }

    #[test]
    fn a_dead_node_only_moves_the_keys_it_owned() {
        let before = ring("a", &["b", "c", "d"]); // 4 members
        let mut after = before.clone();
        after.observe(&node("d"), MemberState::Dead, "", None); // 3 members

        let mut moved = 0;
        let mut moved_were_ds = 0;
        let total = 2_000;
        for i in 0..total {
            let c = format!("client-{i}");
            let o0 = before.owner(&c);
            let o1 = after.owner(&c);
            if o0 != o1 {
                moved += 1;
                // The only keys that may move are those d owned.
                assert_eq!(o0, node("d"), "a non-owned key was reassigned");
                if o0 == node("d") {
                    moved_were_ds += 1;
                }
            }
        }
        assert_eq!(moved, moved_were_ds);
        assert!(moved > 0, "removing a node should move its keys");
        // d held ~1/4 of keys; nothing else should have moved.
        assert!(
            moved < total / 2,
            "far too many keys moved: {moved}/{total}"
        );
    }

    #[test]
    fn a_joining_node_moves_only_a_minority() {
        let before = ring("a", &["b", "c", "d"]);
        let mut after = before.clone();
        after.observe(&node("e"), MemberState::Alive, "e:7000", None);

        let total = 2_000;
        let moved = (0..total)
            .filter(|i| {
                let c = format!("client-{i}");
                before.owner(&c) != after.owner(&c)
            })
            .count();
        // Ideal is ~1/5 (the new node's share); assert well under half — the
        // rendezvous property the durability design relies on.
        assert!(
            moved < total / 3,
            "too many keys moved on join: {moved}/{total}"
        );
    }

    /// `group_of` is a deterministic hash into `[0, NUM_GROUPS)`.
    #[test]
    fn group_of_is_deterministic_and_in_range() {
        use super::{group_of, NUM_GROUPS};
        for i in 0..1_000 {
            let c = format!("client-{i}");
            let g = group_of(&c);
            assert!(g < NUM_GROUPS);
            assert_eq!(g, group_of(&c), "deterministic");
        }
        // The hash spreads across many groups (not all clients in one).
        let groups: std::collections::BTreeSet<u64> =
            (0..1_000).map(|i| group_of(&format!("c{i}"))).collect();
        assert!(groups.len() > 100, "clients spread across groups");
    }

    /// Every client in a group shares that group's owner and replica set — the
    /// locality the durable backend relies on (one lease/replica-set per group).
    #[test]
    fn clients_in_a_group_share_owner_and_replica_set() {
        use super::group_of;
        let p = ring("a", &["b", "c", "d", "e"]);
        // Bucket clients by group, then check each bucket agrees internally.
        let mut by_group: std::collections::BTreeMap<u64, Vec<String>> =
            std::collections::BTreeMap::new();
        for i in 0..2_000 {
            let c = format!("client-{i}");
            by_group.entry(group_of(&c)).or_default().push(c);
        }
        for (group, clients) in by_group.iter().filter(|(_, c)| c.len() >= 2) {
            let owner = p.group_owner(*group);
            let rs = p.group_replica_set(*group);
            for c in clients {
                assert_eq!(p.owner(c), owner, "client owner == its group owner");
                assert_eq!(p.replica_set(c), rs, "client replica set == its group's");
            }
        }
    }

    /// `owns_group` / `group_owner` / `group_replica_set` are mutually consistent,
    /// and a client's owner is the head of its group's replica set.
    #[test]
    fn group_queries_are_consistent() {
        use super::{group_of, NUM_GROUPS};
        let p = ring("a", &["b", "c", "d", "e"]);
        for group in 0..NUM_GROUPS {
            let rs = p.group_replica_set(group);
            assert_eq!(p.group_owner(group), rs[0], "owner leads the replica set");
            assert_eq!(p.owns_group(group), rs[0] == node("a"));
        }
        // A client routes through its group.
        let c = "client-123";
        assert_eq!(p.owner(c), p.group_owner(group_of(c)));
        assert_eq!(p.owns(c), p.owns_group(group_of(c)));
    }

    #[test]
    fn domains_reports_local_and_gossip_learned_labels() {
        let mut p =
            Placement::new(node("a"), DEFAULT_REPLICAS).with_local_domain(Some("z1".into()));
        p.observe(&node("b"), MemberState::Alive, "b:7000", Some("z2"));
        p.observe(&node("c"), MemberState::Suspect, "c:7000", Some("z2"));
        let d = p.domains();
        assert_eq!(d.get(&node("a")).map(String::as_str), Some("z1")); // own label
        assert_eq!(d.get(&node("b")).map(String::as_str), Some("z2"));
        assert_eq!(d.get(&node("c")).map(String::as_str), Some("z2")); // Suspect still counts
    }

    #[test]
    fn a_dead_peer_drops_its_domain() {
        let mut p = Placement::new(node("a"), DEFAULT_REPLICAS);
        p.observe(&node("b"), MemberState::Alive, "b:7000", Some("z2"));
        assert_eq!(p.domains().get(&node("b")).map(String::as_str), Some("z2"));
        p.observe(&node("b"), MemberState::Dead, "", None);
        assert!(!p.domains().contains_key(&node("b")));
    }

    #[test]
    fn an_unlabelled_observation_does_not_erase_a_known_domain() {
        let mut p = Placement::new(node("a"), DEFAULT_REPLICAS);
        p.observe(&node("b"), MemberState::Alive, "b:7000", Some("z2"));
        // A later membership event with no label (e.g. a relay that never learned it)
        // must not blank the label we already hold.
        p.observe(&node("b"), MemberState::Alive, "b:7000", None);
        assert_eq!(p.domains().get(&node("b")).map(String::as_str), Some("z2"));
    }

    #[test]
    fn an_unlabelled_node_is_absent_from_the_domain_map() {
        // No own label, no peer labels: the map is empty (each node its own singleton
        // domain, reproducing the pre-T5 id-ordered selection).
        let mut p = Placement::new(node("a"), DEFAULT_REPLICAS);
        p.observe(&node("b"), MemberState::Alive, "b:7000", None);
        assert!(p.domains().is_empty());
    }

    /// #167 — replication health reflects when too few nodes are alive to hold R copies.
    #[test]
    fn replication_health_reports_under_replication_below_r() {
        // Two of three nodes left alive with R=3: every group holds 2 copies of the 3 the
        // node knows the cluster can hold.
        let mut p = Placement::new(node("a"), 3);
        p.observe(&node("b"), MemberState::Alive, "b:7000", None);
        p.observe(&node("c"), MemberState::Alive, "c:7000", None);
        p.observe(&node("c"), MemberState::Dead, "", None);
        let h = p.replication_health();
        assert_eq!(h.desired, 3);
        assert_eq!(h.min_actual, 2, "two live nodes hold two copies per group");
        assert!(
            h.is_under_replicated(),
            "2 of 3 configured copies is under-replicated"
        );

        // Three alive nodes: every group can hold the full R, so not under-replicated.
        let mut full = Placement::new(node("a"), 3);
        full.observe(&node("b"), MemberState::Alive, "b:7000", None);
        full.observe(&node("c"), MemberState::Alive, "c:7000", None);
        let h = full.replication_health();
        assert_eq!(h.min_actual, 3, "three nodes fill an R=3 set");
        assert!(!h.is_under_replicated());
    }

    /// A lone node that never knew a peer wants one copy, not the configured factor: it
    /// holds every copy there is to hold, so it is not under-replicated (a fresh single
    /// node used to report itself under-replicated forever). The factor it wants grows
    /// with the membership it has seen, and never follows liveness down: a peer that
    /// joined and then died leaves the node wanting two copies with one, which is the
    /// under-replication the signal exists for.
    #[test]
    fn a_lone_node_wants_one_copy_and_the_factor_grows_with_the_cluster() {
        let mut p = Placement::new(node("a"), 2);
        let h = p.replication_health();
        assert_eq!((h.desired, h.min_actual), (1, 1));
        assert!(
            !h.is_under_replicated(),
            "a never-peered node holds all it can"
        );

        p.observe(&node("b"), MemberState::Alive, "b:7000", None);
        let h = p.replication_health();
        assert_eq!(
            (h.desired, h.min_actual),
            (2, 2),
            "a second node: two copies"
        );
        assert!(!h.is_under_replicated());

        p.observe(&node("b"), MemberState::Dead, "", None);
        let h = p.replication_health();
        assert_eq!(
            (h.desired, h.min_actual),
            (2, 1),
            "the witness does not follow liveness down"
        );
        assert!(h.is_under_replicated(), "a lost peer is under-replication");

        // Never above the configured factor, however large the cluster grows.
        let mut big = Placement::new(node("a"), 2);
        for n in ["b", "c", "d", "e"] {
            big.observe(&node(n), MemberState::Alive, &format!("{n}:7000"), None);
        }
        assert_eq!(big.replication_health().desired, 2);
    }

    // --- Issue #239: the DERIVED write floor (the shipped default) ---

    /// The default posture: 1 while this node has never known a peer (a fresh single
    /// node stays fully operational — the standing requirement), 2 the moment it knows
    /// it is part of a cluster of two or more. It never exceeds the majority of R, and
    /// the witness never follows liveness *down*: a node that saw two peers and then
    /// buried them still knows it belongs to a three-member cluster, which is exactly
    /// the state the floor exists to refuse.
    #[test]
    fn the_derived_write_floor_is_one_alone_and_two_once_the_cluster_is_known() {
        let mut p = Placement::new(node("a"), DEFAULT_REPLICAS)
            .with_write_floor(super::WriteFloor::Majority { declared: 1 });
        assert_eq!(p.min_replicas(), 1, "alone and never peered: no floor");
        assert!(p.write_floor_is_derived());

        p.observe(&node("b"), MemberState::Alive, "b:7000", None);
        assert_eq!(p.min_replicas(), 2, "a two-member cluster needs two copies");

        p.observe(&node("b"), MemberState::Dead, "b:7000", None);
        assert_eq!(
            p.min_replicas(),
            2,
            "the witness must not self-disarm when the peer it witnessed dies"
        );

        let mut three = Placement::new(node("a"), DEFAULT_REPLICAS)
            .with_write_floor(super::WriteFloor::Majority { declared: 1 });
        three.observe(&node("b"), MemberState::Alive, "b:7000", None);
        three.observe(&node("c"), MemberState::Alive, "c:7000", None);
        assert_eq!(
            three.min_replicas(),
            2,
            "majority of R=3 is 2 — the floor is never the full R"
        );
    }

    /// The quorum-committed durable roster (#229) is the authority: it arms the floor
    /// even on a node that boots alone and has observed nobody (the cold-restart hole a
    /// gossip-only latch leaves open), and — because shrinking it needs a lease quorum —
    /// a consented decommission down to one member disarms it with no operator edit.
    #[test]
    fn the_durable_roster_is_the_authority_for_the_derived_floor() {
        use std::collections::BTreeSet;
        let roster = |ids: &[&str]| ids.iter().map(|i| node(i)).collect::<BTreeSet<_>>();

        // Booted alone, gossip shows only self — but the roster says three.
        let mut p = Placement::new(node("a"), DEFAULT_REPLICAS)
            .with_write_floor(super::WriteFloor::Majority { declared: 1 });
        p.set_durable_roster(roster(&["a", "b", "c"]), 0);
        assert_eq!(
            p.min_replicas(),
            2,
            "the roster arms the restart-alone case"
        );

        // A deliberate shrink to one member: the roster is committed, so it overrides
        // the (higher) observed high-water mark.
        let mut shrunk = Placement::new(node("a"), DEFAULT_REPLICAS)
            .with_write_floor(super::WriteFloor::Majority { declared: 1 });
        shrunk.observe(&node("b"), MemberState::Alive, "b:7000", None);
        shrunk.observe(&node("c"), MemberState::Alive, "c:7000", None);
        assert_eq!(shrunk.min_replicas(), 2);
        shrunk.set_durable_roster(roster(&["a"]), 0);
        assert_eq!(
            shrunk.min_replicas(),
            1,
            "a quorum-committed shrink to one member disarms the floor by itself"
        );

        // An unmappable roster member still counts as a member.
        let mut unknown = Placement::new(node("a"), DEFAULT_REPLICAS)
            .with_write_floor(super::WriteFloor::Majority { declared: 1 });
        unknown.set_durable_roster(roster(&["a"]), 1);
        assert_eq!(unknown.min_replicas(), 2);
    }

    /// The operator-declared readiness member count is folded in as a `max()`, so the
    /// floor is armed on a bare-metal node's very first write — before any gossip
    /// observation or roster push. It is still capped at the majority of R.
    #[test]
    fn a_declared_member_count_arms_the_write_floor_before_gossip_or_the_roster() {
        let p = Placement::new(node("a"), DEFAULT_REPLICAS)
            .with_write_floor(super::WriteFloor::Majority { declared: 2 });
        assert_eq!(
            p.min_replicas(),
            2,
            "a node that declares it expects two members must not ack on one copy"
        );

        let wide = Placement::new(node("a"), DEFAULT_REPLICAS)
            .with_write_floor(super::WriteFloor::Majority { declared: 4 });
        assert_eq!(
            wide.min_replicas(),
            2,
            "the witness is capped at R, so the floor is never unsatisfiable"
        );
    }

    /// An explicit integer keeps #167's absolute meaning in BOTH directions: `1` is the
    /// documented opt-out even with a three-member roster, and `3` is a hard floor even
    /// on a lone node. The derived path must never shadow an explicit choice.
    #[test]
    fn an_explicit_floor_overrides_the_derived_one_in_both_directions() {
        use std::collections::BTreeSet;
        let mut off = Placement::new(node("a"), DEFAULT_REPLICAS).with_min_replicas(1);
        off.set_durable_roster(
            ["a", "b", "c"]
                .iter()
                .map(|i| node(i))
                .collect::<BTreeSet<_>>(),
            0,
        );
        off.observe(&node("b"), MemberState::Alive, "b:7000", None);
        assert_eq!(
            off.min_replicas(),
            1,
            "the opt-out survives a known cluster"
        );
        assert!(!off.write_floor_is_derived());

        let hard = Placement::new(node("a"), DEFAULT_REPLICAS).with_min_replicas(3);
        assert_eq!(hard.min_replicas(), 3, "an absolute floor stays absolute");
        assert!(!hard.write_floor_is_derived());
    }

    /// #1218: a view can stand for the membership only when the committed roster
    /// has been pushed, names this node, and counts nobody this node cannot name.
    #[test]
    fn a_view_covers_the_roster_only_when_it_names_every_member_and_this_node() {
        use std::collections::BTreeSet;
        let roster = |ids: &[&str]| ids.iter().map(|i| node(i)).collect::<BTreeSet<_>>();
        let mut p = Placement::new(node("a"), 2);
        assert!(!p.observes_whole_roster(), "no roster pushed yet");
        // The uninitialised lease group's roster: nobody, this node included.
        p.set_durable_roster(BTreeSet::new(), 0);
        assert!(!p.observes_whole_roster());
        // A roster from before this node was admitted.
        p.set_durable_roster(roster(&["b", "c"]), 0);
        assert!(!p.observes_whole_roster());
        // Admitted, with one member this node has not observed.
        p.set_durable_roster(roster(&["a", "b"]), 1);
        assert!(!p.observes_whole_roster());
        // Every member named.
        p.set_durable_roster(roster(&["a", "b", "c"]), 0);
        assert!(p.observes_whole_roster());
        // A founder alone is its own whole roster.
        p.set_durable_roster(roster(&["a"]), 0);
        assert!(p.observes_whole_roster());
    }

    /// An EMPTY durable roster is not a membership signal — a raft group cannot have zero
    /// members, and the reconcile driver pushes exactly that while the group is still
    /// uninitialised or this node is unadmitted. It must neither disarm the floor nor
    /// throw away the gossip high-water witness the latch exists to preserve. Non-vacuous
    /// against the `.filter(|&members| members > 0)` in `min_replicas`: without it the
    /// witness collapses to `declared` (1) and both assertions below read 1.
    #[test]
    fn an_empty_durable_roster_is_not_a_membership_witness() {
        use std::collections::BTreeSet;

        // Two peers observed, then an uninitialised-group roster push.
        let mut p = Placement::new(node("a"), DEFAULT_REPLICAS)
            .with_write_floor(super::WriteFloor::Majority { declared: 1 });
        p.observe(&node("b"), MemberState::Alive, "b:7000", None);
        p.observe(&node("c"), MemberState::Alive, "c:7000", None);
        assert_eq!(p.min_replicas(), 2);
        p.set_durable_roster(BTreeSet::new(), 0);
        assert_eq!(
            p.min_replicas(),
            2,
            "an empty roster must not disarm the floor or discard the peak witness"
        );

        // And with nothing else to fall back on it is simply inert: the never-peered
        // node still resolves to 1 (the standing lone-node requirement), from
        // `peak_members`, not from a roster that claims a zero-member cluster.
        let mut alone = Placement::new(node("a"), DEFAULT_REPLICAS)
            .with_write_floor(super::WriteFloor::Majority { declared: 1 });
        alone.set_durable_roster(BTreeSet::new(), 0);
        assert_eq!(alone.min_replicas(), 1);
    }

    // --- the replica-set memo (hot-path scaling): `group_replica_set` is the funnel
    // every durable append/read/ack/truncate passes through, and used to run a full
    // O(N log N) HRW pass per message. It is now memoized on `ring_version`. ---

    /// The reference answer, computed straight from `hrw` with the memo out of the
    /// picture — deliberately a transcription of `owner_led_replica_set` rather than a
    /// call to it, so the test cannot be satisfied by a memo that returns a *consistent*
    /// wrong set.
    fn direct_replica_set(p: &Placement, group: u64) -> Vec<NodeId> {
        let nodes = p.members();
        let owner = p.group_owner(group);
        let r = p.desired_replicas();
        let mut set = crate::hrw::replica_set(super::group_key(group).as_bytes(), &nodes, r);
        set.retain(|n| n != &owner);
        set.insert(0, owner);
        set.truncate(r.max(1));
        set
    }

    /// Assert the memo agrees with a direct HRW computation for EVERY group.
    fn assert_memo_matches_hrw(p: &Placement, shape: &str) {
        for g in 0..super::NUM_GROUPS {
            assert_eq!(
                p.group_replica_set(g),
                direct_replica_set(p, g),
                "memoized replica set diverged from HRW for group {g} ({shape})"
            );
        }
    }

    /// The memo must be a pure accelerator: for every group, over several membership
    /// shapes and both ownership regimes (lease-less HRW fallback and a committed lease),
    /// it returns exactly what HRW computes today. This governs data placement, so a
    /// divergence here is a durability bug, not a perf regression.
    #[test]
    fn the_memoized_replica_set_equals_the_direct_hrw_computation() {
        use std::collections::{BTreeMap, BTreeSet};

        // A lone node, a quorum, and a cluster wider than R.
        assert_memo_matches_hrw(&ring("a", &[]), "alone");
        assert_memo_matches_hrw(&ring("a", &["b", "c"]), "three");
        let wide = ring("a", &["b", "c", "d", "e", "f", "g"]);
        assert_memo_matches_hrw(&wide, "seven");

        // With a voter restriction (ownership is drawn from voters ∩ eligible).
        let mut voted = ring("a", &["b", "c", "d", "e", "f", "g"]);
        voted.set_voters(
            ["a", "b", "c"]
                .iter()
                .map(|i| node(i))
                .collect::<BTreeSet<_>>(),
        );
        assert_memo_matches_hrw(&voted, "seven, three voters");

        // With committed leases that CONTRADICT HRW for a slice of the groups — the
        // committed owner must lead the memoized set exactly as it leads a fresh one.
        let mut leased = ring("a", &["b", "c", "d", "e", "f", "g"]);
        let holders = ["a", "b", "c", "d", "e", "f", "g"];
        let mut owners = BTreeMap::new();
        for g in (0..super::NUM_GROUPS).step_by(3) {
            owners.insert(
                g,
                node(holders[usize::try_from(g).unwrap() % holders.len()]),
            );
        }
        leased.set_lease_owners(owners);
        assert_memo_matches_hrw(&leased, "seven, partially leased");

        // Fewer members than R: sets truncate to the member count.
        let mut pair = ring("a", &["b"]);
        pair.set_voters(BTreeSet::new());
        assert_memo_matches_hrw(&pair, "two");
    }

    /// A HIT must not recompute. Non-vacuous in both directions: the miss count moves by
    /// exactly one for a cold group, then not at all across many repeats — and
    /// `ownership_epoch` is unmoved throughout, which is precisely the condition under
    /// which the memo is allowed to answer from cache.
    #[test]
    fn a_memo_hit_does_not_recompute_the_hrw_pass() {
        let p = ring("a", &["b", "c", "d", "e"]);
        let g = 7;

        let before = p.replica_set_computations();
        let first = p.group_replica_set(g);
        assert_eq!(
            p.replica_set_computations(),
            before + 1,
            "the cold group must pay exactly one HRW pass"
        );

        let settled = p.ownership_epoch();
        let hot = p.replica_set_computations();
        for _ in 0..200 {
            assert_eq!(
                p.group_replica_set(g),
                first,
                "a hit must answer identically"
            );
        }
        assert_eq!(
            p.replica_set_computations(),
            hot,
            "200 hits recomputed the HRW pass"
        );
        assert_eq!(
            p.ownership_epoch(),
            settled,
            "nothing moved, so nothing could legitimately have invalidated"
        );

        // A second group is its own miss; it does not evict the first.
        let _ = p.group_replica_set(g + 1);
        assert_eq!(p.replica_set_computations(), hot + 1);
        let hot = p.replica_set_computations();
        assert_eq!(p.group_replica_set(g), first);
        assert_eq!(p.replica_set_computations(), hot);
    }

    /// The memo must invalidate on ANY change that can move a set. Each leg below is
    /// non-vacuous: the assertion after the mutation would fail against the value cached
    /// before it.
    #[test]
    fn the_memo_invalidates_on_every_input_that_moves_a_replica_set() {
        use std::collections::{BTreeMap, BTreeSet};

        // --- 1. a peer joins: the sets widen and re-order ---
        let mut p = ring("a", &["b"]);
        let g = 11;
        let two = p.group_replica_set(g);
        assert_eq!(two.len(), 2, "two members, R=3");
        p.observe(&node("c"), MemberState::Alive, "c:7000", None);
        let three = p.group_replica_set(g);
        assert_eq!(three.len(), 3, "the joiner must appear in the set");
        assert_ne!(three, two);
        assert_memo_matches_hrw(&p, "after a join");

        // --- 2. a member dies: it must leave every set ---
        p.observe(&node("c"), MemberState::Dead, "", None);
        let back = p.group_replica_set(g);
        assert!(
            !back.contains(&node("c")),
            "a dead node must not survive in a memoized set"
        );
        assert_eq!(back, two);
        assert_memo_matches_hrw(&p, "after a death");

        // --- 3. a committed lease moves: the new holder must LEAD its set ---
        let mut p = ring("a", &["b", "c"]);
        let g_peer = (0..super::NUM_GROUPS)
            .find(|g| p.hrw_owner(*g) == node("b"))
            .unwrap();
        assert_eq!(p.group_replica_set(g_peer)[0], node("b"));
        let mut owners = BTreeMap::new();
        owners.insert(g_peer, node("c"));
        p.set_lease_owners(owners);
        assert_eq!(
            p.group_replica_set(g_peer)[0],
            node("c"),
            "the committed lease holder must lead the set the memo returns"
        );
        assert_memo_matches_hrw(&p, "after a lease move");

        // --- 4. the VOTER set changes: `ownership_epoch` deliberately does not move,
        // so this is exactly the case a memo keyed on `ownership_epoch` would get
        // wrong. A lease-less group falls back to the voter-restricted HRW owner. ---
        let mut p = ring("a", &["b", "c"]);
        let g_b = (0..super::NUM_GROUPS)
            .find(|g| p.hrw_owner(*g) == node("b"))
            .unwrap();
        assert_eq!(p.group_replica_set(g_b)[0], node("b"));
        let epoch_before = p.ownership_epoch();
        p.set_voters(std::iter::once(node("a")).collect::<BTreeSet<_>>());
        assert_eq!(
            p.ownership_epoch(),
            epoch_before,
            "voters must not move the COMMITTED-ownership version (its documented contract)"
        );
        assert_eq!(
            p.group_replica_set(g_b)[0],
            node("a"),
            "restricting ownership to voter `a` must re-lead the set, memo or not"
        );
        assert_memo_matches_hrw(&p, "after a voter change");

        // A no-op voter push (the steady state, every reconcile tick) must not thrash
        // the memo.
        let hot = p.replica_set_computations();
        p.set_voters(std::iter::once(node("a")).collect::<BTreeSet<_>>());
        let _ = p.group_replica_set(g_b);
        assert_eq!(
            p.replica_set_computations(),
            hot,
            "an identical voter push must not invalidate the memo"
        );
    }

    /// `replication_health` shares the hot path's memo, so its answer must be unchanged —
    /// including the under-replication verdict the write floor is reported against.
    #[test]
    fn replication_health_is_unchanged_by_the_memo() {
        let alone = ring("a", &[]);
        let h = alone.replication_health();
        assert_eq!(
            (h.desired, h.min_actual),
            (1, 1),
            "a never-peered node wants one copy"
        );
        assert!(!h.is_under_replicated());
        // Warm the memo, then ask again: the same verdict, from cache.
        let _ = alone.group_replica_set(0);
        assert_eq!(alone.replication_health(), h);

        let full = ring("a", &["b", "c"]);
        let h = full.replication_health();
        assert_eq!((h.desired, h.min_actual), (DEFAULT_REPLICAS, 3));
        assert!(!h.is_under_replicated());
        assert_eq!(
            full.replication_health(),
            h,
            "a warm sweep answers the same"
        );
        for g in 0..super::NUM_GROUPS {
            assert_eq!(full.group_replica_set(g), direct_replica_set(&full, g));
        }
    }

    /// A cloned ring carries its memo AND the version that memo belongs to, so the clone
    /// cannot answer from sets its own topology never produced.
    #[test]
    fn a_cloned_ring_keeps_a_correct_memo() {
        let mut p = ring("a", &["b", "c"]);
        let _ = p.group_replica_set(3);
        let mut clone = p.clone();
        assert_eq!(clone.group_replica_set(3), p.group_replica_set(3));
        // The clone diverges: its own membership change must invalidate only its memo.
        clone.observe(&node("d"), MemberState::Alive, "d:7000", None);
        assert_memo_matches_hrw(&clone, "clone after a join");
        assert_memo_matches_hrw(&p, "original after the clone diverged");
        p.observe(&node("e"), MemberState::Alive, "e:7000", None);
        assert_memo_matches_hrw(&p, "original after its own join");
    }

    // --- issue #613 item 1.2: one definition of the eligible set ---

    /// The borrowed views answer EXACTLY what the owned one does, across churn.
    ///
    /// `members` is written in terms of `for_each_member`, so this cannot fail
    /// today — that is the point. It is the standing proof that the three views
    /// stayed one traversal: an "optimisation" that gives `for_each_member` its
    /// own walk of `eligible` breaks this the moment the two walks disagree about
    /// which members count, which is the failure the single-definition invariant
    /// exists to make impossible.
    #[test]
    fn for_each_member_is_the_same_set_as_members() {
        let mut p = ring("a", &["b", "c", "d"]);

        let check = |p: &Placement, step: &str| {
            let owned = p.members();
            let mut visited = Vec::new();
            p.for_each_member(|id| visited.push(id.clone()));
            assert_eq!(visited, owned, "for_each_member disagreed at {step}");

            // `all_members` short-circuits; it must still answer what the full
            // walk answers. The predicate is false on the THIRD member, so a
            // broken short-circuit that stops early answers `true` and is caught.
            let third = owned.get(2).cloned();
            let pred = |id: &NodeId| Some(id) != third.as_ref();
            assert_eq!(
                p.all_members(pred),
                owned.iter().all(pred),
                "all_members disagreed at {step}"
            );
            assert!(
                p.all_members(|_| true),
                "every member satisfies a true predicate at {step}"
            );
            assert_eq!(owned.len(), p.member_count(), "member_count at {step}");
        };

        check(&p, "initial");
        p.observe(&node("e"), MemberState::Alive, "e:7000", None);
        check(&p, "after a join");
        // Suspect is still eligible; Dead is not.
        p.observe(&node("c"), MemberState::Suspect, "c:7000", None);
        check(&p, "after a suspicion");
        p.observe(&node("c"), MemberState::Dead, "c:7000", None);
        check(&p, "after a death");
        p.observe(&node("c"), MemberState::Alive, "c:7000", None);
        check(&p, "after a re-join");
    }

    /// Issue #613 item 1.2's actual claim, proved the only way this crate can
    /// prove it: `for_each_member` and `all_members` never reach the ALLOCATING
    /// entry point, while `members` does.
    ///
    /// This is the guard against the wrong implementation, not against a wrong
    /// answer — `for_each_member` written as `for id in self.members()` compiles,
    /// passes every behavioural test above, and buys nothing. Only the call count
    /// tells the two apart. See [`super::members_probe`] for why this is a call
    /// counter rather than an allocation counter, and for what it cannot see.
    #[test]
    fn visiting_the_member_set_never_calls_the_allocating_one() {
        use super::members_probe;
        let p = ring("a", &["b", "c", "d"]);

        members_probe::reset();
        let mut visited = 0_usize;
        p.for_each_member(|id| {
            std::hint::black_box(id);
            visited += 1;
        });
        assert_eq!(visited, 4, "self plus three peers");
        assert_eq!(
            members_probe::calls(),
            0,
            "for_each_member must borrow the set, not build an owned copy of it"
        );

        members_probe::reset();
        assert!(p.all_members(|id| !id.0.is_empty()));
        assert_eq!(
            members_probe::calls(),
            0,
            "all_members must borrow the set, not build an owned copy of it"
        );

        // The probe is not vacuous: the owning call is still counted, so a
        // counter that had simply stopped recording would fail here.
        members_probe::reset();
        std::hint::black_box(p.members());
        assert_eq!(members_probe::calls(), 1);
    }

    /// ADR 0080: adopting a committed replication factor reshapes every group's
    /// replica set at once (the memo is invalidated) and moves no owner.
    #[test]
    fn a_new_replication_factor_reshapes_sets_and_keeps_owners() {
        use super::NUM_GROUPS;
        use crate::swim::MemberState;
        let local = NodeId("rf-a".into());
        let mut p = Placement::new(local.clone(), 3);
        for n in ["rf-b", "rf-c", "rf-d"] {
            p.observe(&NodeId(n.into()), MemberState::Alive, "x:7000", None);
        }
        let owners: Vec<NodeId> = (0..NUM_GROUPS)
            .map(|g| p.group_replica_set(g)[0].clone())
            .collect();
        assert!((0..NUM_GROUPS).all(|g| p.group_replica_set(g).len() == 3));
        let epoch = p.ownership_epoch();
        assert!(p.set_replicas(2));
        assert!(!p.set_replicas(2), "an unchanged factor is not a change");
        for (g, owner) in (0..NUM_GROUPS).zip(&owners) {
            let set = p.group_replica_set(g);
            assert_eq!(set.len(), 2, "group {g}");
            assert_eq!(&set[0], owner, "group {g}'s owner stays");
        }
        assert_eq!(p.ownership_epoch(), epoch);
        assert_eq!(p.desired_replicas(), 2);
    }
}
