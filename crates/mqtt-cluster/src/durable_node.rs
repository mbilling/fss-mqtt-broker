//! Assembling a node's durable cluster session store
//! ([ADR 0007](../../../docs/adr/0007-durable-store-integration.md), workstream E
//! step 4f).
//!
//! [`build_durable_node`] ties the workstream-E components into one node's durable
//! stack and a background driver:
//!
//! - the **lease consensus group** — a [`MeshRaftNetwork`] + [`LeaseStore`] +
//!   openraft [`Raft`], bundled with a replication transport + follower state into a
//!   [`DurablePlane`] (the endpoint the broker routes peer frames to);
//! - the **durable store** — a [`ReplicatedSessionStore`] over a [`GroupRoutedLog`]
//!   that routes each session to its group's `ClusterLog`, the epoch read from the
//!   local lease map ([`LocalLeaseSource`]);
//! - the **driver** — a task that, on a tick over the live [`Placement`] membership,
//!   reconciles the lease group's voters ([`MembershipReconciler`]) and assigns each
//!   group's lease to its placement owner ([`LeaseAssigner`]) when this node leads.
//!
//! The replication transport is **shared** between the plane (which the broker
//! registers peers on) and the store (which replicates over it), so a session-log
//! append fans out to the same peer links the consensus RPCs use. The group-routed
//! log is shared too: the **durable retained keyspace** (ADR 0037) commits through
//! the same leases and replica links as the session keys. Returns the store and the
//! retained handle (to hand the hub) and the plane (to attach to the hub).

use crate::cluster_log::ReplicaState;
use crate::cluster_store::{run_carry, GroupRoutedLog, LocalLeaseSource};
use crate::durable_plane::DurablePlane;
use crate::lease_assign::LeaseAssigner;
use crate::lease_group::{config as lease_config, propose, LeaseRaft};
use crate::lease_membership::{
    apply_step, raft_view, step as membership_step, FailureDomain, MembershipReconciler, StartOver,
};
use crate::lease_raft::{GroupId, LeaseRequest, RaftNodeId, ReplicaChange, ReplicationRecord};
use crate::lease_store::LeaseStore;
use crate::node_registry::raft_id;
use crate::placement::{group_of_key, Placement, NUM_GROUPS};
use crate::raft_mesh::MeshRaftNetwork;
use crate::repl_net::PeerReplicaTransport;
use crate::replica_change::{
    collect_round, decide_proposal, ChangeVerifier, ProposalAction, ReplicaChangeControl,
    RoundOutcome,
};
use crate::NodeId;
use mqtt_storage::logged::ReplicatedSessionStore;
use mqtt_storage::retained_log::{DurableRetained, ReplicatedRetained};
use mqtt_storage::SessionStore;
use openraft::async_runtime::WatchReceiver;
use openraft::Raft;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tracing::{debug, warn};

/// How often the driver reconciles membership + lease assignment against the live
/// placement ring. The work is a no-op in steady state (a membership read), so the tick
/// only needs to be brisk enough to react to a membership change within a second or so.
/// It is kept at ~1s rather than sub-second on purpose (ADR 0026 §2): on a persistent
/// store every reconfiguration fsyncs, and a fast tick that re-fires the same
/// membership/lease change before the previous one commits amplifies durable-store churn.
const DRIVER_TICK: Duration = Duration::from_secs(1);

/// Consecutive ticks the lease voter set must hold steady before durable ownership
/// is restricted to it (ADR 0049). Bridges the founder-bootstrap growth window
/// (sole voter → `voter_cap`) so ownership is never concentrated on the founder and
/// then thrashed out by mass migration; until then, ownership falls back to the
/// eligible members.
const VOTER_STABLE_TICKS: u32 = 3;

/// Driver ticks between catch-up sweeps while one is armed (ADR 0043 P1): brisk
/// enough that a joiner back-fills within seconds of entering a replica set, slow
/// enough that the owner is not asked to re-commit the same key more often than a
/// round of re-commits can complete.
const CATCH_UP_SWEEP_EVERY: u32 = 5;

/// Sweeps to attempt per arming before standing down, when all that is left is copies
/// to heal. A copy that stays hollow this long (~2 minutes) is not going to heal by
/// asking again — the next membership event re-arms the sweep anyway. Bounds
/// steady-state chatter from a key whose only remaining copies are stale leftovers
/// the owner has superseded. The sweeps of an arming that wait for a member's answer
/// are counted apart, up to the same number, before they slow down.
const CATCH_UP_SWEEP_BUDGET: u32 = 24;

/// Driver ticks between catch-up sweeps once an arming has spent
/// [`CATCH_UP_SWEEP_BUDGET`] of them waiting for a member's answer (#1218). About a
/// minute. A member can be linked and too loaded to answer in time, and its recovery
/// changes nothing the sweep is armed on, so asking again is what finds it. Such a
/// sweep costs one round of key discovery and re-commits nothing for the groups that
/// wait, so it goes on for as long as the wait does. That is for good where a member's
/// key list does not fit a peer frame: it is never sent.
const CATCH_UP_SWEEP_HELD_EVERY: u32 = 60;

/// Build a node's durable session store, durable retained keyspace, lease-group
/// endpoint, and background driver. Returns the store and retained handle (for the
/// hub) and the [`DurablePlane`] (to attach to the hub so it routes peer
/// consensus/replication frames).
///
/// `can_bootstrap` marks this node a **founder** (started with no SWIM seeds): only
/// a founder creates the lease group; joiners wait to be added by the founder's
/// leader. Exactly one founder per cluster (see [`MembershipReconciler::new`]).
///
/// `voter_cap` bounds the lease-group voter set (ADR 0021): at most that many members
/// vote, every other member joins as a learner that still receives the lease log.
///
/// # Panics
/// Panics if the lease `Raft` fails to start (a programming/config error at boot).
#[allow(clippy::too_many_arguments)]
pub async fn build_durable_node(
    node_id: NodeId,
    placement: Arc<RwLock<Placement>>,
    can_bootstrap: bool,
    voter_cap: usize,
    failure_domains: &BTreeMap<NodeId, FailureDomain>,
    data_dir: Option<&std::path::Path>,
    commit_delay: Option<Arc<std::sync::atomic::AtomicU64>>,
    allow_relaxed_publish: bool,
    ownership_domain_all: Arc<std::sync::atomic::AtomicBool>,
    store_shards: Option<usize>,
) -> (
    Arc<dyn SessionStore>,
    Arc<dyn DurableRetained>,
    DurablePlane,
    tokio::task::JoinHandle<()>,
) {
    build_durable_node_on(
        node_id,
        placement,
        can_bootstrap,
        voter_cap,
        failure_domains,
        data_dir,
        commit_delay,
        allow_relaxed_publish,
        ownership_domain_all,
        store_shards,
        crate::cluster_log::StoreBackend::Redb,
    )
    .await
}

/// [`build_durable_node`] with the replica store's engine chosen explicitly
/// (ADR 0078, `MQTTD_REPLICA_STORE`). Everything else is identical.
///
/// # Panics
/// As [`build_durable_node`], and if the replica store cannot be opened on
/// `replica_store` (a log-format data dir under `redb`, a failed import).
#[allow(clippy::too_many_arguments)]
pub async fn build_durable_node_on(
    node_id: NodeId,
    placement: Arc<RwLock<Placement>>,
    can_bootstrap: bool,
    voter_cap: usize,
    failure_domains: &BTreeMap<NodeId, FailureDomain>,
    data_dir: Option<&std::path::Path>,
    commit_delay: Option<Arc<std::sync::atomic::AtomicU64>>,
    allow_relaxed_publish: bool,
    ownership_domain_all: Arc<std::sync::atomic::AtomicBool>,
    store_shards: Option<usize>,
    replica_store: crate::cluster_log::StoreBackend,
) -> (
    Arc<dyn SessionStore>,
    Arc<dyn DurableRetained>,
    DurablePlane,
    tokio::task::JoinHandle<()>,
) {
    build_durable_node_with(
        node_id,
        placement,
        can_bootstrap,
        voter_cap,
        failure_domains,
        data_dir,
        commit_delay,
        allow_relaxed_publish,
        ownership_domain_all,
        store_shards,
        replica_store,
        None,
        false,
    )
    .await
}

/// [`build_durable_node_on`] that also founds a fresh cluster's replication
/// factor (ADR 0080 §2): with `founding`, the lease leader of a cluster that has
/// never assigned a lease commits the configured factor first. `None` founds
/// nothing, so the cluster runs at the legacy 3.
///
/// `guard_copies` turns on what ADR 0094 D5 asks of this node's copies
/// ([`DurablePlane::guard_replica_writes`]). The broker passes `false` until that
/// record's gate is built.
///
/// # Panics
/// As [`build_durable_node_on`].
#[allow(clippy::too_many_arguments)]
pub async fn build_durable_node_with(
    node_id: NodeId,
    placement: Arc<RwLock<Placement>>,
    can_bootstrap: bool,
    voter_cap: usize,
    failure_domains: &BTreeMap<NodeId, FailureDomain>,
    data_dir: Option<&std::path::Path>,
    commit_delay: Option<Arc<std::sync::atomic::AtomicU64>>,
    allow_relaxed_publish: bool,
    ownership_domain_all: Arc<std::sync::atomic::AtomicBool>,
    store_shards: Option<usize>,
    replica_store: crate::cluster_log::StoreBackend,
    founding: Option<crate::lease_assign::Founding>,
    guard_copies: bool,
) -> (
    Arc<dyn SessionStore>,
    Arc<dyn DurableRetained>,
    DurablePlane,
    tokio::task::JoinHandle<()>,
) {
    let parts = build_node(
        node_id,
        placement,
        can_bootstrap,
        voter_cap,
        failure_domains,
        data_dir,
        commit_delay,
        allow_relaxed_publish,
        ownership_domain_all,
        store_shards,
        replica_store,
        founding,
        guard_copies,
    )
    .await;
    (parts.store, parts.retained, parts.plane, parts.driver)
}

/// The group-routed store of a durable node.
type NodeLog = GroupRoutedLog<LocalLeaseSource, Arc<PeerReplicaTransport>>;

/// What a durable node is made of. [`build_durable_node_with`] hands on the first
/// four; the tests on the real driver also reach what lies under them.
struct NodeParts {
    store: Arc<dyn SessionStore>,
    retained: Arc<dyn DurableRetained>,
    plane: DurablePlane,
    driver: tokio::task::JoinHandle<()>,
    /// The store all of the above write through.
    #[cfg(test)]
    group_log: Arc<NodeLog>,
    /// The node's lease state.
    #[cfg(test)]
    lease_store: LeaseStore,
    /// The node's own copies.
    #[cfg(test)]
    replicas: Arc<Mutex<ReplicaState>>,
    /// What the planner's task shows of itself.
    #[cfg(test)]
    planner: Arc<crate::planner::run::Board>,
    /// The nodes this node's planner takes for leaving. A test writes them.
    #[cfg(test)]
    leaving: Arc<RwLock<BTreeSet<NodeId>>>,
}

/// The task that carries the groups this node holds (ADR 0094 D4), where its copies
/// are guarded; no task otherwise, and the store then says of no group that a carry
/// is pending.
fn carry_task(guard_copies: bool, log: &Arc<NodeLog>) -> Option<OwnedTask> {
    let log = log.clone();
    guard_copies.then(|| -> OwnedTask { Box::pin(run_carry(log)) })
}

/// The task that plans the set changes of an armed lease state where this node
/// leads the lease group (ADR 0094 D3), where its copies are guarded; no task
/// otherwise. On a state that is not armed the task does nothing, and nothing arms
/// one yet.
fn planner_task(
    guard_copies: bool,
    parts: crate::planner::run::Parts<Arc<PeerReplicaTransport>>,
) -> Option<OwnedTask> {
    guard_copies.then(|| -> OwnedTask { Box::pin(crate::planner::run::run_planner(parts)) })
}

/// A task the driver owns for as long as it runs.
type OwnedTask = futures_util::future::BoxFuture<'static, ()>;

/// The tasks the driver owns, each with its name: they stop when the driver does,
/// and one that ends while the driver runs is said by its name.
#[derive(Default)]
struct Owned {
    tasks: tokio::task::JoinSet<()>,
    known: Vec<(tokio::task::Id, &'static str)>,
}

impl Owned {
    fn own(&mut self, name: &'static str, task: OwnedTask) {
        let id = self.tasks.spawn(task).id();
        self.known.push((id, name));
    }

    /// A task that has ended, by its name, with the fault where it did not return:
    /// each runs without end, so one that ended has mostly panicked.
    fn ended(&mut self) -> Option<(&'static str, Option<tokio::task::JoinError>)> {
        let (id, how) = match self.tasks.try_join_next_with_id()? {
            Ok((id, ())) => (id, None),
            Err(fault) => (fault.id(), Some(fault)),
        };
        let name = self.known.iter().find(|(of, _)| *of == id);
        Some((name.map_or("a task", |(_, name)| *name), how))
    }
}

// One straight assembly of a node's parts in the order they depend on each other,
// long by the number of parts and not by branching, like the driver it starts.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn build_node(
    node_id: NodeId,
    placement: Arc<RwLock<Placement>>,
    can_bootstrap: bool,
    voter_cap: usize,
    failure_domains: &BTreeMap<NodeId, FailureDomain>,
    data_dir: Option<&std::path::Path>,
    commit_delay: Option<Arc<std::sync::atomic::AtomicU64>>,
    allow_relaxed_publish: bool,
    ownership_domain_all: Arc<std::sync::atomic::AtomicBool>,
    store_shards: Option<usize>,
    replica_store: crate::cluster_log::StoreBackend,
    founding: Option<crate::lease_assign::Founding>,
    guard_copies: bool,
) -> NodeParts {
    let local = raft_id(&node_id);

    // --- lease consensus group + durable-plane endpoint ---
    let network = MeshRaftNetwork::new();
    // On-disk persistence when a data dir is given (ADR 0018): the lease store (phase 2 —
    // restoring Raft safety via the persisted vote) and the follower replica copy (phase
    // 3 — clustered sessions survive a full-cluster restart); otherwise both in-memory.
    // Fast-restart lock contention is retried inside the open itself
    // (`mqtt_storage::open::create_with_lock_retry`); a store still unusable
    // after that window cannot be worked around — fail startup loudly.
    let lease_store = match data_dir {
        Some(dir) => LeaseStore::open(dir.join("lease.redb"))
            .unwrap_or_else(|e| panic!("open the lease store: {e}")),
        None => LeaseStore::new(),
    }
    .with_commit_delay(commit_delay);
    // One store is both halves of openraft's storage: the log and the state machine.
    let raft: LeaseRaft = Raft::new(
        local,
        lease_config(),
        network.clone(),
        lease_store.clone(),
        lease_store.clone(),
    )
    .await
    .expect("lease raft starts");
    let transport = Arc::new(PeerReplicaTransport::new());
    // One follower-copy `ReplicaState`, shared: the plane applies inbound Replicates
    // into it, and the store reads it back for takeover recovery (workstream F).
    // Persistent (ADR 0018 phase 3) when a data dir is given, so the committed copy
    // survives a restart.
    // ADR 0076 T2: the replica store may span K files, one per shard. The layout
    // on disk decides K — a store that already exists keeps the layout it was
    // created with, and only a FRESH store takes `store_shards` (the caller's
    // calibration) as its committed K.
    let replicas = Arc::new(Mutex::new(match data_dir {
        Some(dir) => ReplicaState::open_store(dir, store_shards.unwrap_or(1), replica_store)
            .unwrap_or_else(|e| panic!("open the replica store: {e}")),
        None => ReplicaState::new(),
    }));
    let plane = DurablePlane::new(
        raft.clone(),
        network.clone(),
        transport.clone(),
        replicas.clone(),
        placement.clone(),
    )
    .with_ownership_domain_all(ownership_domain_all.clone())
    .with_lease_store(lease_store.clone());
    // ADR 0094 D5, with `guard_copies`: here, before the driver exists and before the
    // node has a link. The driver's fence raise must find the barrier already up.
    if guard_copies {
        plane.guard_replica_writes();
    }

    // --- durable store over the shared transport ---
    // ADR 0094 D2: where the store reads agreed sets it asks an armed lease state for
    // a group's holder before it asks placement.
    let lease_source = LocalLeaseSource::new(lease_store.clone(), local).asked_first(guard_copies);
    // One group-routed log, shared: the session store replicates queue/meta keys
    // through it, and the retained keyspace (ADR 0037) commits `r/<topic>` keys through
    // the same leases, epochs, and replica links — one durable plane, two keyspaces.
    let group_log = Arc::new(
        GroupRoutedLog::new(
            node_id.clone(),
            placement.clone(),
            transport.clone(),
            lease_source,
            replicas.clone(),
        )
        // ADR 0071: owner-side local acks group-commit through the plane's
        // durable-write serializer — one fsync per concurrent batch across all
        // groups (and shared with the follower's replica applies).
        .with_owner_writer(plane.owner_writer())
        // ADR 0094 D5: where copies are guarded, one can refuse and then take.
        .with_top_alone(guard_copies)
        // ADR 0094 D2: and there the store reads the sets the lease state agreed on.
        .with_agreed_sets(guard_copies),
    );
    // The plane serves inbound catch-up requests (ADR 0043 P1) through the store's
    // group routing: a hollow replica asks, the owner re-commits the key's log.
    plane.set_catch_up_source(group_log.clone());
    let store: Arc<dyn SessionStore> = Arc::new(
        // ADR 0072: per-message durability tiers, only under the operator's
        // explicit opt-in (`MQTTD_ALLOW_RELAXED_PUBLISH`).
        ReplicatedSessionStore::new(group_log.clone()).with_tier_selection(allow_relaxed_publish),
    );
    let retained: Arc<dyn DurableRetained> = Arc::new(ReplicatedRetained::new(group_log.clone()));

    // --- driver: membership + lease assignment over the live placement ---
    // The handle is returned so the caller can stop the driver on shutdown (otherwise
    // the loop outlives `raft`, spinning against a shut-down consensus handle) and so a
    // restart can release the on-disk lease/replica locks (ADR 0018 phase 5).
    // Re-key the operator-supplied failure-domain topology by raft id (ADR 0016 T4). This is
    // the static *seed*: `run_driver` overlays it each tick with the labels nodes advertise
    // over gossip (ADR 0016 T5), so the map self-assembles and a static cluster-uniform table
    // is no longer required. A node absent from both is its own singleton domain (no spread
    // constraint).
    let domains: BTreeMap<RaftNodeId, FailureDomain> = failure_domains
        .iter()
        .map(|(node, dom)| (raft_id(node), dom.clone()))
        .collect();
    let verifier = Arc::new(ChangeVerifier {
        node: node_id.clone(),
        placement: placement.clone(),
        transport: transport.clone(),
        replicas: replicas.clone(),
        source: group_log.clone(),
    });
    let armed = armed_probe(&lease_store);
    let carry = carry_task(guard_copies, &group_log);
    let board = Arc::new(crate::planner::run::Board::default());
    // No broker knows of a node that is leaving yet: the operations task of ADR
    // 0094 (T10) brings that. A test names them itself.
    #[cfg(not(test))]
    let leaving: crate::planner::run::Leaving = Arc::new(BTreeSet::new);
    #[cfg(test)]
    let leaving_set: Arc<RwLock<BTreeSet<NodeId>>> = Arc::default();
    #[cfg(test)]
    let leaving: crate::planner::run::Leaving = {
        let set = leaving_set.clone();
        Arc::new(move || {
            let set = set.read();
            set.unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        })
    };
    let planner = planner_task(
        guard_copies,
        crate::planner::run::Parts {
            raft: raft.clone(),
            leases: lease_store.clone(),
            placement: placement.clone(),
            transport: transport.clone(),
            own: replicas.clone(),
            local: node_id.clone(),
            founding: founding.is_some(),
            leaving,
            board: board.clone(),
        },
    );
    #[cfg(test)]
    let under = (
        group_log.clone(),
        lease_store.clone(),
        replicas.clone(),
        board,
    );
    let driver = tokio::spawn(run_driver(
        raft,
        network,
        local,
        lease_store,
        placement.clone(),
        MembershipReconciler::new(local, can_bootstrap, voter_cap),
        match founding {
            Some(f) => LeaseAssigner::new(placement).with_founding(f),
            None => LeaseAssigner::new(placement),
        },
        domains,
        ownership_domain_all,
        CatchUp {
            node: node_id,
            transport,
            replicas,
            source: group_log,
        },
        ChangeDriver::new(
            plane.replica_change(),
            verifier,
            plane.admission().clone(),
            armed,
        ),
        carry,
        planner,
    ));

    NodeParts {
        store,
        retained,
        plane,
        driver,
        #[cfg(test)]
        group_log: under.0,
        #[cfg(test)]
        lease_store: under.1,
        #[cfg(test)]
        replicas: under.2,
        #[cfg(test)]
        planner: under.3,
        #[cfg(test)]
        leaving: leaving_set,
    }
}

/// The desired lease-group voter set: placement `members`, with a member **admitted** only
/// once its raft link is up (ADR 0028).
///
/// Admitting a voter the leader cannot reach loses the quorum lease and churns the group
/// through elections until the mesh converges — the multi-minute formation churn that made
/// durable unusable on every startup. The gate is **admission-only**: a node already a voter
/// stays one across a transient link blip (it must drop its link *and* be evicted from
/// `members` by SWIM to be removed), so this never amplifies a flap. `local` is always
/// reachable to itself. A member removed from `members` (SWIM declared it dead) drops out
/// even if it was a voter.
fn admit_desired(
    members: &[RaftNodeId],
    local: RaftNodeId,
    voters: &BTreeSet<RaftNodeId>,
    is_connected: impl Fn(RaftNodeId) -> bool,
) -> BTreeSet<RaftNodeId> {
    members
        .iter()
        .copied()
        .filter(|id| *id == local || voters.contains(id) || is_connected(*id))
        .collect()
}

/// What the catch-up sweep does with one group's caught-up stamp (ADR 0043 P1,
/// ADR 0080). A pure function of this node, the group's replica set and the
/// stored stamp, so the rule is testable on its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StampDecision {
    /// Not a replica, and nothing to forget.
    NotOurs,
    /// Not a replica any more, but still stamped: CLEAR the stamp. From here
    /// the group's writes stop reaching this node, so the stamp would outlive
    /// the custody it certifies — and a later re-entry into the set (exact
    /// equality) or a pure shrink from it would claim a history this node never
    /// received. With R below the member count (R=2 on 3 nodes, R=3 on 5) nodes
    /// leave and re-enter sets all the time; at R=3 on 3 nodes they never did.
    Clear,
    /// The stamp already matches the set.
    Current,
    /// A pure shrink of the cohort we were current with, and we never left it.
    Shrink,
    /// New members entered: full catch-up before stamping.
    CatchUp,
}

fn stamp_decision(
    node: &NodeId,
    set: &[NodeId],
    stored: Option<&BTreeSet<NodeId>>,
) -> StampDecision {
    let stamped = stored.filter(|s| !s.is_empty());
    if !set.contains(node) {
        return if stamped.is_some() {
            StampDecision::Clear
        } else {
            StampDecision::NotOurs
        };
    }
    match stamped {
        Some(s) if s.len() == set.len() && set.iter().all(|n| s.contains(n)) => {
            StampDecision::Current
        }
        // A pure shrink keeps custody — we were current with a cohort that
        // contained every remaining member and, the stamp being cleared the moment
        // we leave a set, have been in it ever since.
        Some(s) if set.iter().all(|n| s.contains(n)) => StampDecision::Shrink,
        _ => StampDecision::CatchUp,
    }
}

/// What one round of key discovery lets a full catch-up conclude.
///
/// A full catch-up ends in the verdict "nothing of this group is missing from my
/// copy", and that verdict is only as good as the list of members that were asked.
#[derive(Debug)]
struct Coverage {
    /// The other live members this node knows of that did not answer; a full
    /// catch-up needs it empty. Not just the group's own set: after a grow onto
    /// data-less nodes the new set can be all newcomers, and the only copies of the
    /// group's history then sit on members outside it (#390). A newcomer that
    /// stamped from its set's answers alone would certify an empty copy, and a
    /// recovery would trust it (#755).
    silent_live: Vec<NodeId>,
    /// This node can name every member the lease group counts
    /// ([`Placement::observes_whole_roster`]). "Every live member" is only as good
    /// as this node's list of them, and that list comes from gossip: a seed's join
    /// reply can be lost in part or cut off at its bound (it is a shortcut), the
    /// rest then arrives over the next seconds, and a node that sorts before a
    /// member it has not heard of cannot even be dialled by it. A newcomer to a
    /// large cluster can therefore start with a view in which
    /// everyone it knows has answered and both holders of a group's history are
    /// missing. Stamping from that view certified an empty copy; the newcomer,
    /// holding the group's lease, then trusted it in its recovery read, and a
    /// resume was answered session present 0 (#1218). So the view is first held
    /// against the lease group's committed membership.
    whole_roster: bool,
    /// How many committed members this node has never observed, and so cannot name.
    unnamed: usize,
    /// The committed members, other than this node, that did not answer. Naming a
    /// member is not hearing it: one this node observed and has since buried (its
    /// own probes timing out under load, a partition) is still on the roster,
    /// still named, no longer among "every live member", and not asked. It may be
    /// alive and hold the history. A node taking its FIRST stamp for a group has
    /// no custody of its own to stand on, so it waits for these: until each
    /// answers, or the lease leader drops it from the group (#1218).
    silent_roster: Vec<NodeId>,
}

impl Coverage {
    /// What holds the stamps of a round that left groups waiting for it: the view,
    /// or the members that did not answer key discovery together with `unanswered`,
    /// those that did not say what they hold of a key or that a group's own sets
    /// name; or, when no member is waited for, the groups in `unnamed_sets`.
    fn hold(&self, unanswered: BTreeSet<NodeId>, unnamed_sets: Vec<GroupId>) -> ViewHold {
        if !self.whole_roster {
            return ViewHold::RosterNotWhole {
                unnamed: self.unnamed,
            };
        }
        let silent = self.silent_live.iter().chain(&self.silent_roster);
        let silent: BTreeSet<NodeId> = silent.cloned().chain(unanswered).collect();
        if silent.is_empty() && !unnamed_sets.is_empty() {
            return ViewHold::SetsUnnamed(unnamed_sets);
        }
        ViewHold::Silent(silent)
    }
}

/// What a sweep reads of one group in placement, under one lock.
struct GroupView {
    /// The set this node's copy of the group is stamped for
    /// ([`Placement::stamp_target`]): the set gossip forms, or under agreed sets the
    /// one the lease state names. `None` when that one cannot be named in full.
    target: Option<Vec<NodeId>>,
    /// The node asked to re-commit a hollow key ([`Placement::group_owner`]): under
    /// agreed sets the lease state's holder when it has a usable name for it,
    /// whatever gossip makes of the group.
    owner: NodeId,
    /// Under agreed sets, every node the group's own sets name
    /// ([`AgreedGroup::named`](crate::placement::AgreedGroup::named)).
    named: Option<BTreeSet<NodeId>>,
    /// Whether the entry from before the arming stands on the group's chain.
    legacy: bool,
    /// Whether a re-commit by the owner reaches `node`: always before agreed sets,
    /// and under them when the group's present set names it. The target can be the
    /// set of the entry from before the arming, which the present set has moved on
    /// from; a re-commit goes to the present set.
    reached: bool,
}

impl GroupView {
    fn read(placement: &Arc<RwLock<Placement>>, group: GroupId, node: &NodeId) -> Self {
        let p = placement
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let agreed = p.agreed(group);
        Self {
            target: p.stamp_target(group),
            owner: p.group_owner(group),
            named: agreed.map(crate::placement::AgreedGroup::named),
            legacy: agreed.is_some_and(|agreed| agreed.legacy.is_some()),
            reached: agreed.is_none_or(|agreed| agreed.set.contains(node)),
        }
    }

    /// The nodes whose key lists count for the group, when not every node's does.
    ///
    /// Before agreed sets, and while the entry from before the arming stands, the
    /// group's history may sit on any member: after a grow the set can be all
    /// newcomers (#390). After it, every acknowledged write is on a majority of a set
    /// the chain names, and a set leaves the chain only once its entries were carried
    /// to the present one (ADR 0094 D4). A node nothing names then holds nothing the
    /// group needs. What it still lists is rows it kept from an epoch that is sealed,
    /// a key removed since among them, which no re-commit would ever bring: counted,
    /// such a key keeps this copy hollow, and its group unstamped, for good.
    fn heard_of(&self) -> Option<&BTreeSet<NodeId>> {
        self.named.as_ref().filter(|_| !self.legacy)
    }
}

/// What one sweep has found so far.
#[derive(Default)]
struct Tally {
    pending: usize,
    /// Of those, the ones that wait for the view or for an answer.
    held: usize,
    /// And the ones this node holds and whose first carry at their lease version has
    /// not answered yet: it heals them after that.
    carrying: usize,
    /// The stamps to write; an empty set clears one.
    stamps: Vec<(GroupId, Vec<NodeId>)>,
    /// For each group this sweep read: how often the copy had been emptied of it
    /// then ([`ReplicaState::purges_of`]). A stamp is laid only where that still
    /// holds when it is written.
    purges_seen: BTreeMap<GroupId, u64>,
    /// The members that did not say what they hold above a mark in this sweep.
    unanswered: BTreeSet<NodeId>,
    /// The nodes a group's own sets name that did not answer key discovery.
    silent_named: BTreeSet<NodeId>,
    /// The keys this copy holds only a mark of, below a member's entries.
    marks_below: usize,
    /// The groups whose set the lease state cannot name in full.
    unnamed_sets: Vec<GroupId>,
    /// Hollow groups whose present set does not name this node: nothing is asked
    /// for, and they are not among `pending`.
    outside: usize,
}

impl Tally {
    /// One more group that waits: for the view, for an answer, or for a name.
    fn hold(&mut self) {
        self.pending += 1;
        self.held += 1;
    }
}

/// What one group's discovered keys come to in a sweep ([`CatchUp::hollow_keys`]).
struct Hollow {
    /// The keys this node's copy is hollow for: to be healed.
    heal: Vec<String>,
    /// Of those, the ones the copy holds a truncation mark of and no entry, below
    /// what a member holds.
    below_a_member: usize,
    /// Whether a key's verdict is out: a member that listed it did not say what it
    /// holds above this copy's mark.
    unsure: bool,
}

/// What one catch-up sweep left behind.
#[derive(Debug)]
struct Swept {
    /// Groups that are not done (0 = swept clean): still unstamped, or under agreed
    /// sets waiting with whatever stamp they hold for a set that cannot be named.
    pending: usize,
    /// Of those, the ones that wait for this node's view of the membership, for a
    /// member's answer, or for a name. One that also has a copy to heal is among
    /// them.
    held: usize,
    /// What they wait for; `None` when there are none.
    waits_for: Option<ViewHold>,
    /// Groups this node holds whose hollow keys it has not healed, because the
    /// group's first carry at its lease version has not answered yet (ADR 0094 D4).
    /// They are among `pending`, and not among `held` unless they wait for an answer
    /// as well.
    carrying: usize,
    /// The groups among `held` whose set the lease state cannot name in full.
    unnamed_sets: Vec<GroupId>,
}

/// The handles the **catch-up sweep** (ADR 0043 P1) runs over: this node's
/// identity, the shared replication transport (to discover keys and ask owners to
/// re-commit), its own follower copy (to judge hollowness and stamp the durable
/// caught-up watermark), and the local catch-up source (to heal keys of groups
/// this node itself owns).
struct CatchUp {
    node: NodeId,
    transport: Arc<PeerReplicaTransport>,
    replicas: Arc<Mutex<ReplicaState>>,
    source: Arc<dyn crate::durable_plane::CatchUpSource>,
}

/// How many keys of a group the catch-up sweep asks the members about at a time
/// ([`CatchUp::hollow_keys`]). Each question is a round trip, and the sweep runs on
/// the driver's loop. The answer to one carries an entry at the most where the link
/// reads in pages, and the key's whole log on a link from before that.
const ASK_AT_ONCE: usize = 64;

impl CatchUp {
    /// One round of key discovery: each registered peer's keys, attributed per
    /// peer (a group is only stamped once every OTHER member of its replica set has
    /// been heard: an unheard member may hold keys we would otherwise never learn
    /// we are missing), and the keys per group, unioned across our copy and every
    /// heard peer's.
    async fn discover(
        &self,
    ) -> (
        BTreeMap<NodeId, Vec<String>>,
        BTreeMap<GroupId, BTreeSet<String>>,
    ) {
        // Asked all at once: the driver waits for the round, and members that do not
        // answer then cost it one RPC timeout between them, not one each.
        let mut asked = tokio::task::JoinSet::new();
        for peer in self.transport.connected() {
            let transport = self.transport.clone();
            asked.spawn(async move { (transport.keys_of(&peer).await, peer) });
        }
        let mut responses: BTreeMap<NodeId, Vec<String>> = BTreeMap::new();
        while let Some(answer) = asked.join_next().await {
            if let Ok((Some(mut keys), peer)) = answer {
                // In order: the sweep looks single keys up in them.
                keys.sort_unstable();
                responses.insert(peer, keys);
            }
        }
        let mut group_keys: BTreeMap<GroupId, BTreeSet<String>> = BTreeMap::new();
        for key in self
            .lock_replicas()
            .keys()
            .into_iter()
            .chain(responses.values().flatten().cloned())
        {
            group_keys
                .entry(group_of_key(&key))
                .or_default()
                .insert(key);
        }
        (responses, group_keys)
    }

    /// The keys of one group this node's copy is hollow for: a discovered key we
    /// hold nothing of (no entries, no truncation watermark), a gappy copy, or a
    /// copy that holds a truncation mark and no entry while a member that listed the
    /// key holds an entry above the mark.
    ///
    /// The last is a copy that took a truncation before it took the entries. A node
    /// that is back with an empty store, or new to a set, is sent what the owner
    /// writes from then on, and a subscriber's acknowledgement is among it: the copy
    /// then holds the mark and none of the messages behind it. It has no gap and is
    /// not empty, and stamped as it is it would vouch for a queue it does not hold.
    ///
    /// A member lists the keys it holds entries of, not how far they go, so each one
    /// that listed such a key is asked for one entry above the mark. Entries at or
    /// below the mark are what a member has not dropped yet, and hold nothing back.
    /// Up to [`ASK_AT_ONCE`] keys of the group are asked about at a time: this runs
    /// on the driver's loop, and one question after another held that loop for a
    /// round trip a key.
    /// A member that does not answer leaves the key's verdict out: the group is not
    /// stamped, and nothing is asked of the owner for the key either, since one slow
    /// answer would then have every such key re-committed. The member is not asked
    /// again in this sweep (`unanswered`): its answer is out for every key, and each
    /// wait is as long as the first. The questions that are with it at that time wait
    /// together, so a member that answers nothing costs one wait. One that answers
    /// some questions and not others can cost almost two: a question sent to it just
    /// before it was taken for silent waits its own time out.
    ///
    /// With `heard_of`, only those nodes' lists count ([`GroupView::heard_of`]): a
    /// key that this copy holds no entry of and none of them listed is not the
    /// group's, and a node outside them is not asked what it holds of a key. A key
    /// this copy holds an entry of is judged as ever, a gap in it included: the skip
    /// is for a key of which the copy holds a mark at most, and a mark alone is no
    /// history that a re-commit of nothing could complete.
    async fn hollow_keys(
        &self,
        keys: Option<&BTreeSet<String>>,
        responses: &BTreeMap<NodeId, Vec<String>>,
        heard_of: Option<&BTreeSet<NodeId>>,
        unanswered: &mut BTreeSet<NodeId>,
    ) -> Hollow {
        use futures_util::StreamExt as _;
        // The members whose list counts and that listed `key`.
        let listed = |key: &str| -> Vec<&NodeId> {
            (responses.iter())
                .filter(|(peer, _)| heard_of.is_none_or(|nodes| nodes.contains(*peer)))
                .filter(|(_, keys)| keys.binary_search_by(|k| k.as_str().cmp(key)).is_ok())
                .map(|(peer, _)| peer)
                .collect()
        };
        let (mut heal, marked) = {
            let r = self.lock_replicas();
            let (mut hollow, mut marked) = (Vec::new(), Vec::new());
            for key in keys.into_iter().flatten() {
                let (held, mark) = (!r.entries(key).is_empty(), r.watermark(key));
                if !held && heard_of.is_some() && listed(key).is_empty() {
                    continue;
                }
                if !r.complete(key) || (!held && mark == 0) {
                    hollow.push(key.clone());
                } else if !held {
                    marked.push((key.clone(), mark));
                }
            }
            (hollow, marked)
        };
        let silent = Mutex::new(std::mem::take(unanswered));
        let is_silent = |peer: &NodeId| {
            let silent = silent.lock();
            let silent = silent.unwrap_or_else(std::sync::PoisonError::into_inner);
            silent.contains(peer)
        };
        // Whether a member holds an entry of `key` above `mark`; `None` while one
        // that listed the key has not said and none has said yes.
        let ask = |key: String, mark: u64| {
            let peers: Vec<NodeId> = listed(&key).into_iter().cloned().collect();
            let (silent, is_silent) = (&silent, &is_silent);
            async move {
                let mut above = Some(false);
                for peer in &peers {
                    let answer = if is_silent(peer) {
                        None
                    } else {
                        self.transport.holds_above(peer, &key, mark).await
                    };
                    match answer {
                        Some(true) => {
                            above = Some(true);
                            break;
                        }
                        Some(false) => {}
                        None => {
                            let silent = silent.lock();
                            let mut silent =
                                silent.unwrap_or_else(std::sync::PoisonError::into_inner);
                            silent.insert(peer.clone());
                            above = None;
                        }
                    }
                }
                (key, above)
            }
        };
        let asked = marked.into_iter().map(|(key, mark)| ask(key, mark));
        let answers: Vec<(String, Option<bool>)> = futures_util::stream::iter(asked)
            .buffered(ASK_AT_ONCE)
            .collect()
            .await;
        *unanswered = silent
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (mut below_a_member, mut unsure) = (0, false);
        for (key, above) in answers {
            match above {
                Some(true) => {
                    below_a_member += 1;
                    heal.push(key);
                }
                Some(false) => {}
                None => unsure = true,
            }
        }
        Hollow {
            heal,
            below_a_member,
            unsure,
        }
    }

    /// What a full catch-up may conclude from one round of key discovery; see
    /// [`Coverage`].
    fn discovery_coverage(
        &self,
        placement: &Arc<RwLock<Placement>>,
        responses: &BTreeMap<NodeId, Vec<String>>,
    ) -> Coverage {
        let p = placement
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let silent_live = p
            .members()
            .iter()
            .filter(|n| **n != self.node && !responses.contains_key(*n))
            .cloned()
            .collect();
        let silent_roster = p
            .durable_roster()
            .into_iter()
            .flat_map(|(known, _)| known)
            .filter(|n| **n != self.node && !responses.contains_key(*n))
            .cloned()
            .collect();
        Coverage {
            silent_live,
            whole_roster: p.observes_whole_roster(),
            unnamed: p.durable_roster().map_or(0, |(_, unknown)| *unknown),
            silent_roster,
        }
    }

    /// Ask the group's owner to re-commit `keys`, which this node's copy is hollow
    /// for; when this node is the owner, do it here.
    async fn heal(&self, owner: &NodeId, keys: Vec<String>) {
        for key in keys {
            if *owner == self.node {
                // We own the group: recover + re-commit locally (the same
                // path an inbound ReplicaCatchUp drives).
                self.source.catch_up_key(&key).await;
            } else {
                self.transport.request_catch_up(owner, &key);
            }
        }
    }

    /// One sweep over every group this node replicates, driving each toward its
    /// durable **caught-up stamp** (the watermark recovery reads trust). The set a
    /// copy is stamped for is the one gossip forms, or under agreed sets the one the
    /// lease state names for the group ([`Placement::stamp_target`], ADR 0094):
    ///
    /// - stamp matches that set → current, nothing to do;
    /// - stamped for a **superset** of it (a pure shrink — every current member was
    ///   in the cohort this node was already current with) → re-stamp immediately,
    ///   no data moved;
    /// - otherwise (never stamped, or new cohort members) → full catch-up: this
    ///   node must be able to name every member the lease group counts (its own
    ///   view of the membership fills in over seconds after a join, issue #1218),
    ///   every other live member must answer key discovery (not only the set's:
    ///   the history may sit only on members outside it), every discovered key
    ///   of the group must be locally gap-free (hollow keys are healed by asking
    ///   the owner to re-commit — or re-committing ourselves when we own the
    ///   group), and only then is the group stamped.
    ///
    /// Under agreed sets a set that cannot be named in full is held as it is, a first
    /// stamp also waits for the nodes the group's own sets name, a key that only a
    /// node outside them lists does not count once the entry from before the arming
    /// is gone, and no re-commit is asked for by a node the present set does not
    /// name, or of a holder that has the group's entries to carry first
    /// ([`CatchUp::hollow_of`], ADR 0094).
    ///
    /// Returns how many groups are still pending, and what they wait for.
    async fn sweep(&self, placement: &Arc<RwLock<Placement>>) -> Swept {
        let (responses, group_keys) = self.discover().await;
        let coverage = self.discovery_coverage(placement, &responses);
        let mut tally = Tally::default();
        for group in 0..NUM_GROUPS {
            let view = GroupView::read(placement, group, &self.node);
            let Some(hollow) = self
                .hollow_of(group, &view, &coverage, &responses, &group_keys, &mut tally)
                .await
            else {
                continue;
            };
            if !view.reached && !hollow.heal.is_empty() {
                // The owner re-commits to the group's present set, which does not
                // name this node: asked at every sweep, it would re-commit every such
                // key for nobody. A copy with a key to heal is stamped by no sweep:
                // the group is not one that is pending, or the sweep would use its
                // budget up on it. One whose only trouble is a member's answer that
                // is out is pending as ever, below: the answer decides the stamp, and
                // the wait is what any group's wait for a silent member is, slowed to
                // once a minute after its budget and warned of once.
                tally.outside += 1;
                continue;
            }
            tally.pending += 1;
            tally.marks_below += hollow.below_a_member;
            if hollow.unsure {
                // The group waits for a member's answer, whatever else it waits for.
                tally.held += 1;
            }
            // Under agreed sets the holder first carries the group's entries from
            // the sets before to the present one, and a re-commit of a key before
            // that would read them as a takeover does, once per hollow key. The
            // carry brings them. Once the group's first carry at its lease version
            // has answered, carried or refused, the keys still hollow are healed
            // here.
            let carries = view.named.is_some()
                && view.owner == self.node
                && !hollow.heal.is_empty()
                && self.source.carry_pending(group);
            if carries {
                tally.carrying += 1;
                continue;
            }
            self.heal(&view.owner, hollow.heal).await;
        }
        self.conclude(tally, &coverage).await
    }

    /// One group of a sweep: its stamp decided and noted in `tally`, or what a full
    /// catch-up found of its keys when the copy is not whole yet.
    async fn hollow_of(
        &self,
        group: GroupId,
        view: &GroupView,
        coverage: &Coverage,
        responses: &BTreeMap<NodeId, Vec<String>>,
        group_keys: &BTreeMap<GroupId, BTreeSet<String>>,
        tally: &mut Tally,
    ) -> Option<Hollow> {
        let stored = {
            let copy = self.lock_replicas();
            tally.purges_seen.insert(group, copy.purges_of(group));
            copy.caught_up_set(group).cloned()
        };
        let first_stamp = stored.as_ref().is_none_or(BTreeSet::is_empty);
        let Some(set) = &view.target else {
            // The lease state names a member of the set by an id it holds no name
            // for. A copy is not current for a set that cannot be named in full, and
            // this node cannot tell that it left it either: a stamp is neither laid
            // nor cleared, since clearing would throw a good one away. It waits where
            // it holds a stamp or is named; a node the group has nothing to do with
            // has nothing to wait for.
            let named = (view.named.as_ref()).is_some_and(|named| named.contains(&self.node));
            if named || !first_stamp {
                tally.hold();
                tally.unnamed_sets.push(group);
            }
            return None;
        };
        match stamp_decision(&self.node, set, stored.as_ref()) {
            StampDecision::NotOurs | StampDecision::Current => return None,
            StampDecision::Clear => {
                // Custody lapsed: the group's writes no longer reach us.
                tally.stamps.push((group, Vec::new()));
                return None;
            }
            StampDecision::Shrink => {
                tally.stamps.push((group, set.clone()));
                return None;
            }
            StampDecision::CatchUp => {}
        }
        // Full catch-up: this node's view must cover the committed roster, and
        // every other live member must have answered discovery.
        if !coverage.whole_roster || !coverage.silent_live.is_empty() {
            tally.hold();
            return None;
        }
        // A first stamp also needs every committed member's answer. A node
        // that already holds a stamp for the group was current with a cohort
        // and has been in the set since (the stamp is cleared on leaving), so
        // its own copy carries the history and the live members' answers are
        // enough, as before.
        if first_stamp && !coverage.silent_roster.is_empty() {
            tally.hold();
            return None;
        }
        // Under agreed sets it needs the answer of every node the group's own
        // sets name as well. The lease leader can have dropped a dead member from
        // the lease group while the group's chain still names it, and what that
        // member holds is then history only the chain remembers.
        let silent_named: Vec<NodeId> = (view.named.iter().flatten())
            .filter(|node| first_stamp && **node != self.node && !responses.contains_key(*node))
            .cloned()
            .collect();
        if !silent_named.is_empty() {
            tally.hold();
            tally.silent_named.extend(silent_named);
            return None;
        }
        // Heal every hollow key of the group; stamp only when none is left and
        // no key's verdict is out.
        let hollow = self
            .hollow_keys(
                group_keys.get(&group),
                responses,
                view.heard_of(),
                &mut tally.unanswered,
            )
            .await;
        if hollow.heal.is_empty() && !hollow.unsure {
            tally.stamps.push((group, set.clone()));
            return None;
        }
        Some(hollow)
    }

    /// The end of a sweep: what it held is said, its stamps are written.
    async fn conclude(&self, tally: Tally, coverage: &Coverage) -> Swept {
        let Tally {
            pending,
            held,
            carrying,
            stamps,
            purges_seen,
            mut unanswered,
            silent_named,
            marks_below,
            unnamed_sets,
            outside,
        } = tally;
        if marks_below > 0 {
            debug!(
                keys = marks_below,
                "catch-up sweep: this node's copy holds a truncation mark and no entry for \
                 keys of which a member holds entries above the mark; their groups stay \
                 unstamped until the owner's re-commit brings them"
            );
        }
        if carrying > 0 {
            debug!(
                groups = carrying,
                "catch-up sweep: this node holds groups with hollow keys and has their \
                 entries from the sets before to carry first (ADR 0094 D4)"
            );
        }
        unanswered.extend(silent_named);
        let waits_for = (held > 0).then(|| coverage.hold(unanswered, unnamed_sets.clone()));
        match &waits_for {
            Some(waits_for) if unnamed_sets.is_empty() => debug!(
                held,
                ?waits_for,
                "catch-up sweep is holding stamps: the members this node cannot name, or that \
                 have not answered key discovery or said what they hold of a key above this \
                 node's truncation mark, may hold the groups' history (issue #1218)"
            ),
            Some(waits_for) => debug!(
                held,
                ?waits_for,
                sets_unnamed = ?unnamed_sets,
                "catch-up sweep is holding stamps: the lease state names a member of the sets \
                 of the groups in sets_unnamed by an id it has no usable name for (ADR 0094); \
                 and the members this node cannot name, or that have not answered key \
                 discovery or said what they hold of a key above this node's truncation \
                 mark, may hold the other groups' history (issue #1218)"
            ),
            None => {}
        }
        if !stamps.is_empty() {
            debug!(
                stamped = stamps.len(),
                pending, "catch-up sweep stamped groups current (ADR 0043 P1)"
            );
            // The stamp is one fsync'd batch; run it off the async worker.
            //
            // A stamp says what this sweep found of the copy, and the sweep waited on
            // its peers since. A copy that was emptied of the group meanwhile (ADR
            // 0094 D4) is not what it found: its stamp is not laid, and the next sweep
            // looks again. A stamp that is cleared is cleared whatever happened.
            let replicas = self.replicas.clone();
            let _ = tokio::task::spawn_blocking(move || {
                let mut copy = replicas
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let as_found = |(group, set): &(GroupId, Vec<NodeId>)| {
                    set.is_empty() || purges_seen.get(group) == Some(&copy.purges_of(*group))
                };
                let stamps: Vec<_> = stamps.into_iter().filter(as_found).collect();
                copy.mark_groups_current(&stamps);
            })
            .await;
        }
        if outside > 0 {
            debug!(
                groups = outside,
                "catch-up sweep: this node's copy is hollow for keys of groups whose present \
                 set does not name it; no re-commit is asked for, since one goes to the \
                 present set (ADR 0094)"
            );
        }
        Swept {
            pending,
            held,
            waits_for,
            carrying,
            unnamed_sets,
        }
    }

    fn lock_replicas(&self) -> std::sync::MutexGuard<'_, ReplicaState> {
        self.replicas
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// What holds catch-up stamps back: this node's view of the membership (#1218), or
/// under agreed sets a set the lease state cannot name (ADR 0094).
#[derive(Debug, PartialEq, Eq)]
enum ViewHold {
    /// The committed roster has not been pushed, does not name this node, or
    /// counts `unnamed` members this process has never observed.
    RosterNotWhole { unnamed: usize },
    /// These members did not answer key discovery, or did not say what they hold of
    /// a key above this copy's truncation mark, for want of a link or in time.
    Silent(BTreeSet<NodeId>),
    /// Under agreed sets, and with no member waited for: the lease state names a
    /// member of these groups' sets by an id it holds no usable name for (ADR 0094).
    SetsUnnamed(Vec<GroupId>),
}

/// What a catch-up sweep's verdicts rest on. A change to any of it can turn a
/// group that could only wait into one that can be stamped, so each arms the sweep.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SweepBasis {
    /// The placement members: gossip's view, which the replica sets are computed
    /// from.
    members: BTreeSet<RaftNodeId>,
    /// The replication factor PLACEMENT uses, not the lease store's: the reconcile
    /// can commit a new one mid-tick, after the tick pushed the old one, and arming
    /// on the store's value would sweep sets still at the old factor and then never
    /// re-arm. An adopted factor reshapes every set with no membership event
    /// (ADR 0080).
    replicas: u8,
    /// The lease group's committed membership as this node names it: the members
    /// it can name and how many it cannot. The sweep stamps nothing until this is
    /// whole and takes no first stamp while a named member is silent (#1218), and
    /// what ends either wait can be the lease log alone: an admission, or the
    /// leader dropping a member gossip buried long ago.
    roster: (BTreeSet<NodeId>, usize),
    /// Whether this node's copies take no write yet (ADR 0094 D5). A sweep's heal
    /// requests come to nothing while they do not, and use up its budget; the lift
    /// arms it afresh.
    barred: bool,
}

/// When the catch-up sweep runs (ADR 0043 P1): armed on boot and whenever its
/// [`SweepBasis`] changes, then every [`CATCH_UP_SWEEP_EVERY`] ticks until one leaves
/// nothing pending, or [`CATCH_UP_SWEEP_BUDGET`] of them have found only copies to
/// heal. Sweeps held by the view or by a member's silence do not count toward that:
/// after as many of them the held ones slow to every [`CATCH_UP_SWEEP_HELD_EVERY`]
/// ticks, and go on. A sweep that left groups waiting is armed again when a peer's
/// link comes up. Under agreed sets (ADR 0094) it is armed as well when the sets this
/// node's copies are stamped for change, at the usual spacing and no sooner.
#[derive(Debug, Default)]
struct SweepSchedule {
    /// The basis the sweep was last armed on. `None` before the first tick, so
    /// the first tick always arms.
    basis: Option<SweepBasis>,
    /// The peers this node had a replication link to on the last tick.
    linked: BTreeSet<NodeId>,
    /// Whether the last sweep left groups unstamped.
    left_pending: bool,
    /// Sweeps left that find only copies to heal; at 0 the sweep stands down.
    heals_left: u32,
    /// Held sweeps left at the usual spacing. Counted apart from the ones above: one
    /// budget for both was spent by a long wait before the first copy could be asked
    /// for, and one renewed when a wait ends never runs out where a member misses an
    /// answer now and then.
    waits_left: u32,
    /// Whether another sweep is to come.
    armed: bool,
    ticks_to_sweep: u32,
    /// What this node's copies are stamped for under agreed sets, as one number
    /// ([`Placement::stamp_digest`]), on the last tick. `None` while the lease state
    /// is not armed.
    targets: Option<u64>,
    /// Whether this arming has said that its wait used up its sweeps.
    said: bool,
}

impl SweepSchedule {
    /// One driver tick: whether a sweep is due on it. `linked` is the peers this
    /// node has a replication link to, the ones key discovery can ask. `targets` is
    /// what this node's copies are stamped for under agreed sets, as one number, and
    /// `None` while the lease state is not armed.
    fn due(&mut self, basis: SweepBasis, linked: BTreeSet<NodeId>, targets: Option<u64>) -> bool {
        let gained_link = !linked.is_subset(&self.linked);
        self.linked = linked;
        // Kept at every tick, also one whose basis changed: the tick after would
        // else take the same change for a new one.
        let targets_moved = self.targets != targets;
        self.targets = targets;
        if self.basis.as_ref() != Some(&basis) {
            self.basis = Some(basis);
            self.arm(0);
            return self.tick();
        }
        if targets_moved {
            self.rearm_spaced();
        }
        if gained_link && self.left_pending {
            // A sweep waits for every member's answer, and a peer that could not
            // be asked now can. Armed at the usual spacing and no sooner: that is
            // what keeps an owner from being asked to re-commit a key faster than it
            // can, and a flapping link must not shorten it. A lost link ends no
            // wait, and with nothing pending a new link has nothing to answer for;
            // neither arms.
            self.arm(CATCH_UP_SWEEP_EVERY);
        }
        self.tick()
    }

    /// Count the tick down: whether the sweep is due on it.
    fn tick(&mut self) -> bool {
        if !self.armed {
            return false;
        }
        if self.ticks_to_sweep == 0 {
            return true;
        }
        self.ticks_to_sweep -= 1;
        false
    }

    /// The sets this node's copies are stamped for have changed (ADR 0094): another
    /// sweep, within the usual spacing and no sooner. The lease leader can move many
    /// groups tick after tick, and a sweep at each change would ask the holders to
    /// re-commit faster than they can; ten changes in ten ticks give one sweep. One
    /// already waiting for its tick is not put off. The budget of sweeps that find
    /// copies to heal is whole again, since there are new copies to earn. The budget
    /// of held sweeps is not, while a sweep is to come: what a held sweep waits for
    /// is the view or a member's answer, and a set change answers for neither.
    ///
    /// A schedule that stood down has no wait under way, since a held sweep never
    /// stands down. For it this is a whole arming: a wait the new sets begin is asked
    /// about at the usual spacing first, and is warned of.
    fn rearm_spaced(&mut self) {
        if !self.armed {
            self.arm(CATCH_UP_SWEEP_EVERY);
            return;
        }
        self.heals_left = CATCH_UP_SWEEP_BUDGET;
        self.ticks_to_sweep = self.ticks_to_sweep.min(CATCH_UP_SWEEP_EVERY);
    }

    /// Give the sweep whole budgets, the next one due within `ticks`.
    fn arm(&mut self, ticks: u32) {
        self.heals_left = CATCH_UP_SWEEP_BUDGET;
        self.waits_left = CATCH_UP_SWEEP_BUDGET;
        self.said = false;
        // A sweep already waiting for its tick is not put off.
        self.ticks_to_sweep = if self.armed {
            self.ticks_to_sweep.min(ticks)
        } else {
            ticks
        };
        self.armed = true;
    }

    /// Record the sweep that was due, which left `pending` groups, some of them
    /// waiting for the view or for an answer when `held`. Returns whether the wait has
    /// now used up its sweeps, which is said once per arming.
    fn swept(&mut self, pending: usize, held: bool) -> bool {
        if held {
            return self.waited(pending, true);
        }
        self.left_pending = pending > 0;
        self.ticks_to_sweep = CATCH_UP_SWEEP_EVERY;
        self.heals_left = self.heals_left.saturating_sub(1);
        self.armed = self.left_pending && self.heals_left > 0;
        false
    }

    /// Record a sweep that left `pending` groups waiting: it does not stand down,
    /// and slows once the budget for waits is spent. With `say`, returns whether to
    /// say that it is, which is said once per arming.
    fn waited(&mut self, pending: usize, say: bool) -> bool {
        self.left_pending = pending > 0;
        self.ticks_to_sweep = CATCH_UP_SWEEP_EVERY;
        self.waits_left = self.waits_left.saturating_sub(1);
        if self.waits_left == 0 {
            self.ticks_to_sweep = CATCH_UP_SWEEP_HELD_EVERY;
        }
        let report = say && self.waits_left == 0 && !self.said;
        self.said |= report;
        report
    }

    /// Record the sweep that was due by what it left behind. Returns whether to
    /// warn that its wait has used up its sweeps.
    ///
    /// A sweep whose groups wait only for this node's own carry (ADR 0094 D4) is
    /// one that waits: asking again brings nothing before the carry is through, so
    /// it does not stand down and slows as a held one does. There is nothing to warn
    /// of in it, and it leaves the arming's one warning for a wait there is.
    fn record(&mut self, swept: &Swept) -> bool {
        if swept.held == 0 && swept.carrying > 0 {
            return self.waited(swept.pending, false);
        }
        self.swept(swept.pending, swept.held > 0)
    }
}

/// Edge-triggered under-replication reporting (#167). Warns when a group first drops
/// below the configured replication factor and info-logs when it recovers — never every
/// tick. `last` carries the previously-reported state across reconcile iterations.
fn report_replication_health(placement: &Arc<RwLock<Placement>>, last: &mut Option<bool>) {
    let health = placement
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .replication_health();
    let under = health.is_under_replicated();
    if *last == Some(under) {
        return;
    }
    if under {
        tracing::warn!(
            desired = health.desired,
            min_actual = health.min_actual,
            "UNDER-REPLICATED: at least one placement group holds fewer living copies \
             than it should — durable appends there commit on a smaller quorum, or \
             under agreed replica sets stop once the set no longer makes one. Usually \
             too few nodes are alive; restore capacity to return to the configured \
             factor."
        );
    } else if last.is_some() {
        tracing::info!(
            desired = health.desired,
            min_actual = health.min_actual,
            "replication recovered: every group holds the configured factor"
        );
    }
    *last = Some(under);
}

/// The lease-group control loop: on each tick, reconcile the voter set toward the
/// live membership and (as leader) keep each group's lease on its placement owner.
/// A membership change (and boot) also arms the replica catch-up sweep (ADR 0043
/// P1), which back-fills this node's copies of the groups it newly replicates.
#[allow(clippy::too_many_arguments)]
// One linear reconcile pass per tick — membership, voters, roster, leases, sweep —
// long by the number of pushed facts, not by branching.
#[allow(clippy::too_many_lines)]
async fn run_driver(
    raft: LeaseRaft,
    network: MeshRaftNetwork,
    local: RaftNodeId,
    lease_store: LeaseStore,
    placement: Arc<RwLock<Placement>>,
    reconciler: MembershipReconciler,
    assigner: LeaseAssigner,
    domains: BTreeMap<RaftNodeId, FailureDomain>,
    ownership_domain_all: Arc<std::sync::atomic::AtomicBool>,
    catch_up: CatchUp,
    mut change: ChangeDriver,
    carry: Option<OwnedTask>,
    planner: Option<OwnedTask>,
) {
    // The carry of this node's groups (ADR 0094 D4) runs beside this loop and not in
    // it: a carry that waits for a member holds no lease, no placement push and no
    // sweep. It is kept in a set this function owns, so that it stops when the
    // driver is stopped; a handle that is let go of would leave it running, with the
    // store's files open.
    let mut tasks = Owned::default();
    if let Some(carry) = carry {
        tasks.own("the carry of this node's groups", carry);
    }
    // The planner of an armed lease state (ADR 0094 D3), owned in the same way: it
    // waits for the lease group and for reads of other nodes' copies.
    if let Some(planner) = planner {
        tasks.own("the planner of set changes", planner);
    }
    // Whose lease log this driver has let start over (ADR 0094, a named node that
    // lost its lease log).
    let mut start_over = StartOver::default();
    // A one-tick debounce: only act once the desired set is stable across a tick, so
    // a flapping member does not churn the voter set.
    let mut prev_desired: BTreeSet<RaftNodeId> = BTreeSet::new();
    // ADR 0080: say once, at startup, when this node's durable.replicas is not what
    // the cluster it runs in committed (it joined, or restarted, into an existing
    // cluster).
    let mut replicas_mismatch_logged = false;
    // Catch-up sweep state: armed (with a budget) on boot, on every change to
    // what its verdicts rest on, and under agreed sets on a change of the sets this
    // node's copies are stamped for; run every few ticks until nothing is hollow or
    // the budget is spent.
    let mut sweep_schedule = SweepSchedule::default();
    // The pass for the copies this node's lease state no longer wants (ADR 0094 D4).
    let mut unwanted = UnwantedPass::default();
    let mut index_check = IndexCheck::default();
    // Static-seed overrides already warned about, so the mismatch is loud once per
    // (node, label) rather than per tick (ADR 0016 T6 loudness rule).
    let mut warned_overrides: BTreeSet<(RaftNodeId, FailureDomain)> = BTreeSet::new();
    // Voter-set stability tracking (ADR 0049): durable ownership is restricted to the
    // voters, but ONLY once the set has settled. During founder bootstrap the voter set
    // grows (sole voter → voter_cap); restricting mid-growth would concentrate every
    // group's ownership on the founder and then thrash it back out via mass migration.
    // While the set is still moving we push an empty set (Placement falls back to the
    // eligible members — the pre-ADR-0049 behaviour), so no concentration ever happens.
    // By the time it settles in a small all-voter cluster, voters == eligible, so the
    // restriction is a no-op there; a bounded cluster gets the restriction once stable.
    let mut prev_voter_rids: BTreeSet<RaftNodeId> = BTreeSet::new();
    let mut voter_stable_ticks: u32 = 0;
    // A raft-id → NodeId map, accumulated across ticks and NEVER forgotten, used to
    // resolve committed lease holders back to node ids for the data-path owner map
    // (2026-07-20 post-mortem). Keeping departed nodes mapped means a lease still held
    // by a momentarily-ungossiped voter — the exact skew that split ownership — remains
    // resolvable until the assigner moves it.
    let mut id_map: BTreeMap<RaftNodeId, NodeId> = BTreeMap::new();
    // The ids the lease state holds a name for that is not theirs: each warned of once.
    let mut misnamed: BTreeSet<RaftNodeId> = BTreeSet::new();
    // #167: the last-reported under-replication state, so the warning is EDGE-triggered —
    // logged when a group first drops below the configured replication factor and again
    // (at info) when it recovers, never every tick. Silence here was the defect: durable
    // appends were committing on fewer copies than configured with no signal to the
    // operator.
    let mut last_repl_under: Option<bool> = None;
    loop {
        tokio::time::sleep(DRIVER_TICK).await;
        report_replication_health(&placement, &mut last_repl_under);

        let view = raft_view(&raft);

        // Push the current lease voter set into Placement so durable ownership is
        // restricted to lease-eligible nodes (ADR 0049 P1): a learner cannot serve
        // a durable group, so it must never be selected as an owner. The voter set
        // is committed raft membership (identical across nodes), keeping owner
        // selection deterministic. Empty until the group forms → eligible fallback.
        {
            // Read the voter ids from the membership in force, as the readiness
            // signal does (`DurablePlane::voter_count`), not from a base membership
            // that under a bounded voter set (ADR 0021) does not reflect the effective
            // voters. During a change of voters the two differ on purpose: this is
            // every node that votes in either set, since any of them may be a
            // durable owner, and the readiness signal counts the smaller set, since
            // the group cannot yet lose a member of it.
            let voter_rids: BTreeSet<RaftNodeId> = raft
                .metrics()
                .borrow_watched()
                .membership_config
                .voter_ids()
                .collect();
            if voter_rids == prev_voter_rids {
                voter_stable_ticks = voter_stable_ticks.saturating_add(1);
            } else {
                voter_stable_ticks = 0;
                prev_voter_rids.clone_from(&voter_rids);
            }
            // Restrict only once the voter set has held steady for a couple of ticks;
            // otherwise fall back to eligible (empty set) to avoid bootstrap churn.
            // ADR 0073: under the cluster-wide scale-out capability no restriction is
            // pushed at all — ownership spans every admitted member (the empty set is
            // Placement's fall-back-to-eligible), and the committed lease map remains
            // the serving truth either way. The flag dropping (a rolled-back binary
            // joining) restores ADR 0049's restriction after the usual settle ticks.
            let voter_nodes: BTreeSet<NodeId> =
                if ownership_domain_all.load(std::sync::atomic::Ordering::Relaxed) {
                    BTreeSet::new()
                } else if voter_stable_ticks >= VOTER_STABLE_TICKS {
                    let p = placement
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    p.members()
                        .into_iter()
                        .filter(|n| voter_rids.contains(&raft_id(n)))
                        .collect()
                } else {
                    BTreeSet::new()
                };
            placement
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .set_voters(voter_nodes);
        }

        // The replication factor the lease group committed (ADR 0080 §1): every
        // node's replica sets follow the one agreed value, never a local constant.
        // A cluster that never recorded one runs at the legacy 3. Pushed BEFORE the
        // lease owners: a node acts as a group's owner only once its placement holds
        // that lease, and a founded factor is committed before any lease is minted,
        // so every lease placement shows comes with a factor at least that recent.
        let record = lease_store.replication();
        let replicas = record.effective();
        // Checked once, on the first tick that sees a formed cluster: later a live
        // change moves the factor away from the startup setting on purpose.
        if !replicas_mismatch_logged && lease_store.high_epoch() > 0 {
            replicas_mismatch_logged = true;
            if let Some(configured) = assigner.founding_replicas().filter(|c| *c != replicas) {
                tracing::warn!(
                    configured,
                    cluster = replicas,
                    "durable.replicas is not applied at startup: this cluster runs at the \
                     replication factor it committed ({replicas}); change it live by editing \
                     durable.replicas and reloading (ADR 0080)"
                );
            }
        }
        let adopted = {
            let mut p = placement
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // While a change is open (ADR 0080 §4) every set is the larger one and
            // the smaller one is its prefix.
            let (width, prefix) = match record.change {
                Some(change) => (
                    usize::from(change.joint_width()),
                    Some(usize::from(change.prefix_width())),
                ),
                None => (usize::from(replicas), None),
            };
            p.set_replication(width, prefix)
                .then(|| p.min_replicas_configured())
        };
        if let Some(floor) = adopted {
            if let Some(change) = record.change {
                tracing::info!(
                    from = change.from,
                    to = change.to,
                    "replication factor change open: writes need a quorum of both sets \
                     until it commits (ADR 0080)"
                );
            } else {
                tracing::info!(
                    replicas,
                    "replication factor adopted from the lease group (ADR 0080)"
                );
            }
            if let Some(floor) = floor.filter(|f| *f > usize::from(replicas)) {
                tracing::warn!(
                    floor,
                    replicas,
                    "durable.min_replicas exceeds the cluster's replication factor: every \
                     durable write will be refused until one of them changes (ADR 0080)"
                );
            }
        }

        push_committed_lease_owners(&placement, &lease_store, &mut id_map, &mut misnamed);

        // A live factor change (ADR 0080 §4): the reload's proposal, the leader's
        // verification and commit, and collecting the copies a shrink dropped.
        let leader = raft.metrics().borrow_watched().current_leader == Some(local);
        change
            .tick(
                &raft,
                &placement,
                &catch_up,
                record,
                leader,
                assigner.replication_capable(),
            )
            .await;

        // The durable membership ROSTER (issue #229): every raft member — voters
        // and learners — named where the accumulated id map can, counted where it
        // cannot (a member this process has never observed still blocks the
        // tombstone reap). A crashed member stays here for as long as the lease
        // group has no leader to drop it: with one, the membership reconcile below
        // drops a member a few ticks after gossip buries it (`admit_desired` leaves
        // it out of the desired set, and `MembershipReconciler` drops what is not
        // desired). The catch-up sweep relies on that drop to end its wait for a
        // member that is gone (#1218). Under agreed sets a member that a set or an
        // unsealed earlier set still names is not dropped (ADR 0094, `keep_named`):
        // it stays in the roster for as long as it is named, and what waits for
        // the roster waits for it.
        let roster = name_roster(&view.nodes, &id_map);
        placement
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .set_durable_roster(roster.0.clone(), roster.1);

        let (members, live_domains): (Vec<RaftNodeId>, BTreeMap<RaftNodeId, FailureDomain>) = {
            let p = placement
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let members = p.members().iter().map(raft_id).collect();
            // Gossip-propagated labels (ADR 0016 T5), re-keyed by raft id.
            let live = p
                .domains()
                .into_iter()
                .map(|(node, dom)| (raft_id(&node), dom))
                .collect();
            (members, live)
        };
        let desired = admit_desired(&members, local, &view.voters, |id| network.is_connected(id));

        if desired == prev_desired {
            // Effective topology = the static seed (ADR 0016 T4, cluster-uniform config)
            // overlaid with self-advertised labels learned from gossip (T5), which win.
            // A live label that contradicts the static seed is loud (once per label):
            // one of the two configs is stale, and silent divergence would let an
            // operator trust a map that is not the one being enforced.
            for (id, live) in &live_domains {
                if let Some(seed) = domains.get(id) {
                    if seed != live && warned_overrides.insert((*id, live.clone())) {
                        warn!(
                            node = *id,
                            static_label = %seed,
                            gossiped_label = %live,
                            "gossiped failure domain overrides the static MQTTD_FAILURE_DOMAINS entry"
                        );
                    }
                }
            }
            let mut effective = domains.clone();
            effective.extend(live_domains);
            // Under agreed sets a node that a set still names stays in the group
            // though it has left the cluster (ADR 0094, the choices of task T9, 3).
            // A state that is not armed names nobody.
            let step = membership_step(&reconciler, &view, &desired, &effective, &lease_store);
            // Such a node, back with its lease log lost, is fed from the start. A
            // node that may still hold that leave is not made a voter in this tick.
            if let Err(e) = apply_step(&raft, &mut start_over, &step).await {
                warn!(error = %e, "lease-group membership reconcile failed");
            }
            // A change of the group's voters that has not settled waits for a
            // majority of the new voters, and a lease write behind it waits for
            // the same nodes. The lease group takes that write while this
            // leader's own lease lasts and then holds it with no bound, and the
            // rest of the tick with it. So no lease is proposed in such a tick:
            // none could commit.
            if raft_view(&raft).changing {
                debug!("lease assignments wait: a change of the lease group's voters is in flight");
            } else {
                match assigner.reconcile(&raft, &lease_store).await {
                    Ok(n) if n > 0 => debug!(assigned = n, "lease assignments reconciled"),
                    Ok(_) => {}
                    Err(e) => warn!(error = %e, "lease assignment reconcile failed"),
                }
            }
        }
        prev_desired = desired;

        // --- replica catch-up (ADR 0043 P1) ---
        let basis = SweepBasis {
            members: members.iter().copied().collect(),
            replicas: u8::try_from(
                placement
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .desired_replicas(),
            )
            .unwrap_or(u8::MAX),
            roster,
            barred: change.admission.barred(),
        };
        sweep_tick(&mut sweep_schedule, basis, &placement, &catch_up).await;
        let armed = lease_store.is_armed();
        unwanted
            .tick(armed, &change.admission, &catch_up.replicas)
            .await;
        let guarded = change.admission.custody().is_some();
        index_check.tick(guarded, &catch_up.replicas);
        if let Some((task, how)) = tasks.ended() {
            // Each runs for as long as the driver does. The carry, ended, has taken
            // its word back, and the sweep heals as it does without one; without
            // the planner an armed state's sets stay as they are.
            tracing::error!(task, ?how, "a task the lease driver owns has ended");
        }
    }
}

/// The lease group's committed members as this process can name them: the ones
/// whose raft id the accumulated `id_map` resolves, and a count of the ones it
/// does not. The map learns a member when gossip first shows it alive and never
/// forgets, so a member observed and since buried stays named; one this process
/// has never observed is only counted. The names an armed lease state holds do not
/// go into the map ([`push_committed_lease_owners`]): a member is named here once
/// this process has observed it, armed or not.
fn name_roster(
    nodes: &BTreeSet<RaftNodeId>,
    id_map: &BTreeMap<RaftNodeId, NodeId>,
) -> (BTreeSet<NodeId>, usize) {
    let mut known = BTreeSet::new();
    let mut unknown = 0usize;
    for rid in nodes {
        match id_map.get(rid) {
            Some(n) => {
                known.insert(n.clone());
            }
            None => unknown += 1,
        }
    }
    (known, unknown)
}

/// Pause between a factor change opening and the leader's first verification
/// round (ADR 0080 §4): long enough for an append a pre-change log had already
/// fanned out to resolve. Such an append is counted by the old rule at an epoch
/// at or below `since`, so the round must see it rather than race it.
const CHANGE_GRACE: Duration = Duration::from_secs(5);

/// Ticks between verification rounds, and between collection passes: time for
/// the owners' re-commits and hand-offs a round asked for to land.
const CHANGE_ROUND_EVERY: u32 = 2;

/// The driver's share of a live replication-factor change (ADR 0080 §4); see
/// [`crate::replica_change`].
struct ChangeDriver {
    control: Arc<ReplicaChangeControl>,
    verifier: Arc<ChangeVerifier>,
    /// The open change as last seen, and when it was first seen.
    seen: Option<(ReplicaChange, tokio::time::Instant)>,
    /// The `since` this node's replica fences were last raised above.
    fenced: Option<u64>,
    /// What this node's copies ask before a write (ADR 0094 D5). While its barrier is
    /// up the fences are not raised: the fill at the lift gives a fence only to a group
    /// that has none, and should find none.
    admission: Arc<crate::durable_plane::Admission>,
    /// The leader's verification round in flight.
    round: Option<tokio::task::JoinHandle<RoundOutcome>>,
    ticks_to_round: u32,
    /// Groups a committed shrink took this node out of, still holding copies.
    collect: BTreeSet<GroupId>,
    /// The collection pass in flight, handing the groups left back.
    collecting: Option<tokio::task::JoinHandle<(usize, BTreeSet<GroupId>)>>,
    ticks_to_collect: u32,
    /// Whether the lease state holds agreed sets (ADR 0094), read from the lease
    /// store when asked. The sets are then the lease state's and do not move with
    /// the factor: this driver verifies nothing and collects nothing.
    armed: crate::replica_change::Armed,
}

impl ChangeDriver {
    fn new(
        control: Arc<ReplicaChangeControl>,
        verifier: Arc<ChangeVerifier>,
        admission: Arc<crate::durable_plane::Admission>,
        armed: crate::replica_change::Armed,
    ) -> Self {
        Self {
            control,
            verifier,
            admission,
            seen: None,
            fenced: None,
            round: None,
            ticks_to_round: 0,
            collect: BTreeSet::new(),
            collecting: None,
            ticks_to_collect: 0,
            armed,
        }
    }

    async fn tick(
        &mut self,
        raft: &LeaseRaft,
        placement: &Arc<RwLock<Placement>>,
        catch_up: &CatchUp,
        record: ReplicationRecord,
        leader: bool,
        capable: bool,
    ) {
        let closed = self
            .seen
            .map(|(c, _)| c)
            .filter(|_| record.change.is_none());
        self.control.set_record(record);
        // Fence every pre-change log out of this node's copies (see
        // `ReplicaState::raise_fences`): an owner that has not applied the change
        // yet cannot commit on the old quorum through this node.
        //
        // Not while the store is behind its barrier (ADR 0094 D5). It takes nothing
        // then, so nothing has to be fenced out; and the fill at the lift gives a fence
        // only to a group that has none, at its lease's epoch, which is above this
        // floor. The tick after the lift raises.
        let barred = self.admission.barred();
        if let Some(c) = record
            .change
            .filter(|c| !barred && self.fenced != Some(c.since))
        {
            let replicas = catch_up.replicas.clone();
            let raised = tokio::task::spawn_blocking(move || {
                ReplicaState::raise_fences_on(&replicas, c.since + 1)
            })
            .await
            .unwrap_or(false);
            if raised {
                self.fenced = Some(c.since);
            }
        }
        // Under agreed sets a factor change is not this driver's to carry out: the
        // lease state takes none, and its sets are not the ones a round would verify
        // or a collection would judge a copy by. A proposed factor is held and not
        // sent, no round is started, and one in flight is stopped, as on a node that
        // is not the leader.
        let armed = (self.armed)();
        if armed {
            self.hold_while_armed();
        } else {
            self.propose(raft, placement, record, leader, capable).await;
        }
        self.verify(raft, record, leader && !armed).await;
        if armed {
            self.drop_collection();
            return;
        }
        if let Some(c) = closed {
            if record.replicas == Some(c.to) && c.to < c.from {
                let p = placement
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                for group in 0..NUM_GROUPS {
                    let node = &catch_up.node;
                    if p.group_replica_set_of_width(group, usize::from(c.from))
                        .contains(node)
                        && !p.group_replica_set(group).contains(node)
                    {
                        self.collect.insert(group);
                    }
                }
                tracing::info!(
                    groups = self.collect.len(),
                    "replication factor change committed: collecting the copies this node no \
                     longer holds for (ADR 0080)"
                );
            }
        }
        self.collect(placement, catch_up).await;
    }

    async fn propose(
        &self,
        raft: &LeaseRaft,
        placement: &Arc<RwLock<Placement>>,
        record: ReplicationRecord,
        leader: bool,
        capable: bool,
    ) {
        let proposed = self.control.proposed();
        let eligible = placement
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .member_count();
        match decide_proposal(proposed, record, eligible, capable, leader) {
            ProposalAction::Done => {
                if proposed.is_some() {
                    self.control.clear(None);
                }
            }
            ProposalAction::Begin { from, to } => {
                match propose(raft, LeaseRequest::BeginReplicaChange { from, to }).await {
                    Ok(_) => {
                        tracing::info!(
                            from,
                            to,
                            "replication factor change proposed: every lease is re-minted and \
                             writes need a quorum of both sets until it commits (ADR 0080)"
                        );
                        self.control.clear(None);
                    }
                    Err(e) => {
                        warn!(error = %e, from, to, "proposing the replication factor change failed; retrying");
                    }
                }
            }
            ProposalAction::Refuse(why) => {
                warn!(proposed = ?proposed, reason = %why, "replication factor change refused (ADR 0080)");
                self.control.clear(Some(why));
            }
            ProposalAction::Hold(why) => {
                if self.control.hold(why) {
                    tracing::info!(proposed = ?proposed, reason = why, "replication factor change held (ADR 0080)");
                }
            }
        }
    }

    async fn verify(&mut self, raft: &LeaseRaft, record: ReplicationRecord, leader: bool) {
        let Some(open) = record.change else {
            self.seen = None;
            if let Some(task) = self.round.take() {
                task.abort();
            }
            return;
        };
        if self.seen.is_none_or(|(c, _)| c != open) {
            self.seen = Some((open, tokio::time::Instant::now()));
        }
        if !leader {
            if let Some(task) = self.round.take() {
                task.abort();
            }
            return;
        }
        if self
            .round
            .as_ref()
            .is_some_and(tokio::task::JoinHandle::is_finished)
        {
            let outcome = match self.round.take() {
                Some(task) => task.await.unwrap_or(RoundOutcome {
                    verified_groups: 0,
                    pending: 1,
                }),
                None => return,
            };
            self.control.record_round(outcome);
            if outcome.pending == 0 {
                match propose(raft, LeaseRequest::CommitReplicaChange { to: open.to }).await {
                    Ok(_) => tracing::info!(
                        from = open.from,
                        to = open.to,
                        "replication factor change committed: every entry written before it \
                         is held by a quorum of the new replica sets (ADR 0080)"
                    ),
                    Err(e) => {
                        warn!(error = %e, "committing the replication factor change failed; retrying");
                    }
                }
                return;
            }
            debug!(
                verified = outcome.verified_groups,
                pending = outcome.pending,
                "replication factor change: round found keys short; owners asked to re-commit"
            );
            self.ticks_to_round = CHANGE_ROUND_EVERY;
        }
        if self.round.is_some() {
            return;
        }
        let since_seen = self.seen.map_or(Duration::ZERO, |(_, at)| at.elapsed());
        if since_seen < CHANGE_GRACE {
            return;
        }
        if self.ticks_to_round > 0 {
            self.ticks_to_round -= 1;
            return;
        }
        let verifier = self.verifier.clone();
        self.round = Some(tokio::spawn(async move { verifier.round(open).await }));
    }

    /// The lease state holds agreed sets: a proposed factor waits. Sent, the armed
    /// state would take the request for nothing, and this driver would log a change
    /// as begun and forget the proposal. Held, it is still there after a disarming,
    /// and `/statusz` says why it waits.
    fn hold_while_armed(&self) {
        const WHY: &str = "the lease state holds agreed replica sets, which do not move with \
                           the replication factor (ADR 0094)";
        let proposed = self.control.proposed();
        if proposed.is_some() && self.control.hold(WHY) {
            tracing::info!(
                ?proposed,
                reason = WHY,
                "replication factor change held (ADR 0080)"
            );
        }
    }

    /// The lease state holds agreed sets: the copies a committed shrink took this
    /// node out of are not this driver's to delete any more. Which copies count is
    /// what the lease state says, and gossip's set at the new factor says nothing of
    /// that. The list is dropped and a pass in flight is stopped; a deletion it had
    /// queued already asks the lease store itself before it deletes
    /// ([`collect_round`]).
    fn drop_collection(&mut self) {
        let stopped = self.collecting.take().map(|task| task.abort());
        if stopped.is_none() && self.collect.is_empty() {
            return;
        }
        tracing::info!(
            groups = self.collect.len(),
            pass_stopped = stopped.is_some(),
            "the lease state holds agreed replica sets: the copies a replication factor \
             change took this node out of are left where they are (ADR 0094)"
        );
        self.collect.clear();
        self.control.set_collect_pending(0);
    }

    async fn collect(&mut self, placement: &Arc<RwLock<Placement>>, catch_up: &CatchUp) {
        if self
            .collecting
            .as_ref()
            .is_some_and(tokio::task::JoinHandle::is_finished)
        {
            if let Some(task) = self.collecting.take() {
                if let Ok((left, groups)) = task.await {
                    self.collect.extend(groups);
                    self.control.set_collect_pending(left);
                    if left == 0 && self.collect.is_empty() {
                        tracing::info!("dropped copies collected (ADR 0080)");
                    }
                }
            }
            self.ticks_to_collect = CHANGE_ROUND_EVERY;
        }
        if self.collecting.is_some() || self.collect.is_empty() {
            return;
        }
        if self.ticks_to_collect > 0 {
            self.ticks_to_collect -= 1;
            return;
        }
        let mut groups = std::mem::take(&mut self.collect);
        let node = catch_up.node.clone();
        let placement = placement.clone();
        let transport = catch_up.transport.clone();
        let replicas = catch_up.replicas.clone();
        let armed = self.armed.clone();
        self.collecting = Some(tokio::spawn(async move {
            let left = collect_round(
                &node,
                &placement,
                &transport,
                &replicas,
                &mut groups,
                &armed,
            )
            .await;
            (left, groups)
        }));
    }
}

/// Driver ticks between two passes over this node's copies for the ones its lease
/// state no longer wants (ADR 0094 D4).
const UNWANTED_PASS_EVERY: u32 = 5;

/// The driver's pass for the copies this node's lease state no longer wants
/// ([`crate::custody::sweep_unwanted`]): every [`UNWANTED_PASS_EVERY`] ticks while
/// the state is armed and the copies are guarded, on a blocking thread, one at a
/// time. What it finds is asked of the plane's task, which empties a group at a time
/// ([`crate::durable_plane::Admission::request_purge`]).
///
/// The writer's gate refuses the first write onto a copy that has to be emptied and
/// asks for the purge itself (`ReplicaState::apply_batch_gated`); the pass finds the
/// copies nothing writes to.
#[derive(Default)]
struct UnwantedPass {
    /// The pass under way.
    running: Option<tokio::task::JoinHandle<Vec<GroupId>>>,
    ticks_to_pass: u32,
}

impl UnwantedPass {
    async fn tick(
        &mut self,
        armed: bool,
        admission: &Arc<crate::durable_plane::Admission>,
        replicas: &Arc<Mutex<ReplicaState>>,
    ) {
        let done = (self.running.as_ref()).is_some_and(tokio::task::JoinHandle::is_finished);
        if let Some(pass) = self.running.take_if(|_| done) {
            for group in pass.await.unwrap_or_default() {
                admission.request_purge(group);
            }
        }
        let Some(custody) = admission.custody() else {
            return;
        };
        if self.running.is_some() || !armed {
            return;
        }
        if self.ticks_to_pass > 0 {
            self.ticks_to_pass -= 1;
            return;
        }
        self.ticks_to_pass = UNWANTED_PASS_EVERY - 1;
        let copy = replicas.clone();
        self.running = Some(tokio::task::spawn_blocking(move || {
            crate::custody::sweep_unwanted(&copy, &*custody)
        }));
    }
}

/// How many driver ticks lie between two checks of the copy's key index.
const INDEX_CHECK_EVERY: u32 = 60;

/// The driver's check of the index a copy answers group listings from
/// ([`ReplicaState::drop_group_index_if_unused`]): every [`INDEX_CHECK_EVERY`] ticks
/// where the copies are guarded, on a blocking thread, one at a time. The index
/// holds every key's text a second time and costs every write a lookup; a listing, a
/// carry and a purge build it, and it goes when none of them used it between two
/// checks.
///
/// Letting it go frees that text under the copy's lock, which is why it is not done
/// on the driver's own thread.
#[derive(Default)]
struct IndexCheck {
    /// The check under way.
    running: Option<tokio::task::JoinHandle<bool>>,
    ticks_to_check: u32,
}

impl IndexCheck {
    fn tick(&mut self, guarded: bool, replicas: &Arc<Mutex<ReplicaState>>) {
        let done = (self.running.as_ref()).is_some_and(tokio::task::JoinHandle::is_finished);
        self.running.take_if(|_| done);
        if self.running.is_some() || !guarded {
            return;
        }
        if self.ticks_to_check > 0 {
            self.ticks_to_check -= 1;
            return;
        }
        self.ticks_to_check = INDEX_CHECK_EVERY - 1;
        let copy = replicas.clone();
        self.running = Some(tokio::task::spawn_blocking(move || {
            let mut copy = copy
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            copy.drop_group_index_if_unused()
        }));
    }
}

/// Whether the lease state holds agreed replica sets, asked of `leases` at each
/// call: the applied state, not placement's copy of it, which is a tick behind. The
/// two can disagree for that tick: the factor change stands down by this one while
/// the sweep still goes by gossip's sets, and the other way round at a disarming.
/// Neither order deletes anything the other would not; a stamp laid or shrunk by
/// gossip's set in that tick is put right by the sweep the arming brings.
fn armed_probe(leases: &LeaseStore) -> crate::replica_change::Armed {
    let leases = leases.clone();
    Arc::new(move || leases.is_armed())
}

/// One driver tick of the catch-up sweep (ADR 0043 P1): ask the schedule, and run
/// the sweep that is due.
async fn sweep_tick(
    schedule: &mut SweepSchedule,
    basis: SweepBasis,
    placement: &Arc<RwLock<Placement>>,
    catch_up: &CatchUp,
) {
    let barred = basis.barred;
    let linked = catch_up.transport.connected().into_iter().collect();
    let due = schedule.due(basis, linked, stamp_targets(placement, catch_up));
    if !due {
        return;
    }
    if barred {
        // Behind the barrier every re-commit a sweep asks for is refused (ADR 0094
        // D5). It asks for none and counts as one that waits; the lift arms the
        // sweep afresh.
        let _ = schedule.swept(1, true);
        return;
    }
    // Inline on the driver: one RPC timeout at most for key discovery, against
    // *registered* (live-link) peers only. A linked member that never answers
    // makes each sweep take that long, and what else is on this loop, a lease
    // move included, is late by as much: at the usual spacing for the first
    // [`CATCH_UP_SWEEP_BUDGET`] sweeps, then about once a minute. Members that
    // answer are asked what they hold above a mark of this copy, for up to
    // [`ASK_AT_ONCE`] keys of a group at a time: a round trip at the least for each
    // group that has such a key, and as many more as the group has such keys by
    // sixty-fours, with no limit by the clock. The questions are counted and not
    // weighed: answers of very large entries can outrun the wait for them.
    let swept = catch_up.sweep(placement).await;
    // A copy that will not heal by asking again ends the sweep quietly, as it
    // always has. A wait is not that: these copies vouch for nothing until it
    // ends. Said once per arming.
    let report = schedule.record(&swept);
    let Swept {
        pending,
        held,
        waits_for,
        carrying: _,
        unnamed_sets,
    } = swept;
    let (true, Some(waits_for)) = (report, waits_for) else {
        return;
    };
    if unnamed_sets.is_empty() {
        warn!(
            held,
            pending,
            ?waits_for,
            rounds = CATCH_UP_SWEEP_BUDGET,
            "catch-up sweep still holds groups unstamped: this node cannot name every \
             member of the lease group, or is not in it yet, or the members named here \
             do not answer key discovery, or do not say what they hold of a key above \
             this node's truncation mark. Its copies of those groups vouch for nothing \
             until that changes, and durable operations on a group are refused where no \
             other member's copy vouches for it. It goes on asking about once a minute \
             (issue #1218)"
        );
    } else {
        warn!(
            held,
            pending,
            ?waits_for,
            sets_unnamed = ?unnamed_sets,
            rounds = CATCH_UP_SWEEP_BUDGET,
            "catch-up sweep still holds groups: the lease state names a member of the sets \
             of the groups in sets_unnamed by an id it holds no usable name for. This \
             node's copies of those groups keep the stamp they hold and earn no new one \
             until the name is there, which does not come by itself (ADR 0094). Any other \
             group held is unstamped: this node cannot name every member of the lease \
             group, or is not in it yet, or the members named here do not answer key \
             discovery, or do not say what they hold of a key above this node's \
             truncation mark; its copy vouches for nothing until that changes. It goes \
             on asking about once a minute (issue #1218)"
        );
    }
}

/// What this node's copies are stamped for under agreed sets, as one number that
/// moves when a sweep could have something new to do ([`Placement::stamp_digest`]):
/// over the groups whose stamp target names this node and the groups it holds a stamp
/// for. `None` while the lease state is not armed, and then the copy is not read.
///
/// It also moves each time the copy is emptied of a group
/// ([`ReplicaState::purges`]).
///
/// A sweep that clears a stamp takes the group out of the number, so one more sweep
/// follows it, at the usual spacing, and finds nothing to do. Taking the number
/// again after a sweep would hide a change of the sets that fell inside it.
fn stamp_targets(placement: &Arc<RwLock<Placement>>, catch_up: &CatchUp) -> Option<u64> {
    let armed = placement
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .is_armed();
    if !armed {
        return None;
    }
    // The copy's lock and placement's are never held together.
    let (stamped, purges): (BTreeSet<GroupId>, u64) = {
        let copy = catch_up.lock_replicas();
        let has = |group: &GroupId| {
            copy.caught_up_set(*group)
                .is_some_and(|set| !set.is_empty())
        };
        ((0..NUM_GROUPS).filter(has).collect(), copy.purges())
    };
    let sets = placement
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .stamp_digest(&stamped)?;
    // And how often the copy was emptied of a group: one that a set names anew is
    // emptied first, stamp included, and has to be swept to be filled again. No
    // change of the sets says when that has happened.
    let mut number = std::collections::hash_map::DefaultHasher::new();
    std::hash::Hash::hash(&(sets, purges), &mut number);
    Some(std::hash::Hasher::finish(&number))
}

/// Push the COMMITTED durable owner map (group → holder) into [`Placement`] so the data
/// path routes and gates durable ownership by the replicated lease — the single agreed
/// truth — rather than recomputing it from the gossip-derived HRW ring, which a transient
/// membership skew can split from the lease into a permanent `NotOwner` (2026-07-20
/// post-mortem). Unlike the voter push this is NOT gated on stability: the committed
/// lease is authoritative whenever it exists; a group with no lease yet simply falls back
/// to the HRW owner in `Placement`. The lease map is identical on every node
/// (replicated), so ownership stays deterministic across the cluster. `id_map`
/// accumulates every member's `raft_id → NodeId` across ticks and never forgets, so a
/// lease held by a momentarily-ungossiped node stays resolvable.
///
/// Armed (ADR 0094), the lease state holds the names of the nodes its sets mention,
/// and its sets go to placement with the owners ([`Placement::set_agreed`]). A name
/// is checked against its id before it is used. One that passes names a group's
/// holder where gossip has not, so a holder this process never saw alive is the owner
/// by name. One that does not is warned of once (`misnamed`) and used for nothing.
/// The members of the agreed sets are named from the lease state alone, as the store
/// names them: a member the state has no usable name for is unnamed in the agreed
/// sets, whatever gossip knows of the node.
///
/// The names from the lease state do not go into `id_map`. That map says which
/// members this process has observed, and the roster built from it holds a node's
/// catch-up back until gossip has shown every member ([`name_roster`]): a name read
/// from the lease state is no observation. An unarmed state has no names and pushes
/// no sets.
fn push_committed_lease_owners(
    placement: &Arc<RwLock<Placement>>,
    lease_store: &LeaseStore,
    id_map: &mut BTreeMap<RaftNodeId, NodeId>,
    misnamed: &mut BTreeSet<RaftNodeId>,
) {
    let mut by_lease: BTreeMap<RaftNodeId, NodeId> = BTreeMap::new();
    for (id, name) in lease_store.node_names() {
        if let Some(node) = crate::node_registry::named(id, &name) {
            by_lease.insert(id, node);
        } else if misnamed.insert(id) {
            tracing::warn!(
                id,
                name = %name,
                "the lease state holds a name for a node id that is not that name's: \
                 the name is used for nothing, and the node is unnamed in the agreed \
                 sets it is in"
            );
        }
    }
    let members = placement
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .members();
    for n in &members {
        id_map.entry(raft_id(n)).or_insert_with(|| n.clone());
    }
    let mut owners: BTreeMap<GroupId, NodeId> = BTreeMap::new();
    let mut epochs: BTreeMap<GroupId, u64> = BTreeMap::new();
    for group in 0..NUM_GROUPS {
        // The number a session's group is known by is the epoch its holder's tenure
        // began at. Without agreed sets that is the lease's epoch. With them a change
        // of the holder's set mints an epoch and keeps the holder, and the number has
        // to stay: it says the group was given out again (issue #1058).
        if let Some((rec, tenure)) = lease_store.lease_and_tenure(group) {
            epochs.insert(group, tenure);
            if let Some(nid) = by_lease
                .get(&rec.holder)
                .or_else(|| id_map.get(&rec.holder))
            {
                owners.insert(group, nid.clone());
            }
        }
    }
    let agreed = lease_store.agreed_groups().map(|groups| {
        (groups.iter())
            .map(|(group, lease, agreed)| (*group, agreed_group(lease, agreed)))
            .collect()
    });
    let mut placement = placement
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    placement.set_lease_owners(owners);
    placement.set_lease_epochs(epochs);
    placement.set_agreed(agreed);
}

/// A group's agreed sets as placement holds them, from what the lease state says of
/// the group. Every node is named by the name the state holds for it, checked against
/// its id, and one without a usable name is not named. Such members are counted: for
/// the present set and for the set of the entry from before the arming, the two a
/// stamp target is made of, and for the chain's other sets together, so that whoever
/// asks whether a set may still name a node can tell.
fn agreed_group(
    lease: &crate::lease_raft::LeaseRecord,
    agreed: &crate::lease_raft::AgreedLease,
) -> crate::placement::AgreedGroup {
    let named = |id: &RaftNodeId| crate::node_registry::named(*id, agreed.names.get(id)?);
    let set: Vec<NodeId> = agreed.set.iter().filter_map(named).collect();
    let mut group = crate::placement::AgreedGroup {
        epoch: lease.epoch,
        holder: named(&lease.holder),
        unnamed: agreed.set.len() - set.len(),
        chain: agreed.chain.len(),
        ..crate::placement::AgreedGroup::default()
    };
    for link in &agreed.chain {
        let members: Vec<NodeId> = link.set.iter().filter_map(named).collect();
        if link.counted == crate::lease_raft::Counted::Legacy {
            debug_assert!(group.legacy.is_none(), "two entries from before the arming");
            group.legacy_unnamed = link.set.len() - members.len();
            group.legacy = Some(members.clone());
        } else {
            group.earlier_unnamed += link.set.len() - members.len();
        }
        (group.earlier).extend(members.into_iter().filter(|node| !set.contains(node)));
    }
    group.set = set;
    group
}

#[cfg(test)]
mod cut;

#[cfg(test)]
mod tests {
    use super::{
        admit_desired, build_durable_node, build_durable_node_with, stamp_decision, StampDecision,
    };

    /// What the hub knows a session's group by moves when the group is given to
    /// another holder, and stays when the same holder's set changes or the lease
    /// state is armed, although each of those mints an epoch. Without agreed sets it
    /// is the lease's epoch, as it was.
    #[test]
    fn the_pushed_epoch_moves_with_the_holder_and_not_with_its_set() {
        use crate::lease_raft::{LeaseMap, LeaseRequest, SetChange};
        use crate::lease_store::LeaseStore;
        use crate::node_registry::raft_id;
        use std::collections::BTreeMap;
        let node = |name: &str| NodeId(name.into());
        let id = |name: &str| raft_id(&node(name));
        let mut p = Placement::new(node("a"), DEFAULT_REPLICAS);
        for other in ["b", "c"] {
            p.observe(&node(other), crate::swim::MemberState::Alive, "x:1", None);
        }
        let placement = Arc::new(RwLock::new(p));
        let client = "client-0";
        let group = crate::placement::group_of(client);
        let mut id_map = BTreeMap::new();
        let mut pushed = |state: &LeaseMap| {
            let store = LeaseStore::holding(state.clone());
            let mut misnamed = std::collections::BTreeSet::new();
            super::push_committed_lease_owners(&placement, &store, &mut id_map, &mut misnamed);
            let placement = placement.read().unwrap();
            (
                placement.session_lease_epoch(client),
                placement.group_owner(group),
            )
        };
        let names: Vec<_> = ["a", "b", "c"]
            .iter()
            .map(|n| (id(n), (*n).to_owned()))
            .collect();
        let place = |expect, set: [&str; 2]| LeaseRequest::Place {
            names: names.clone(),
            changes: vec![SetChange {
                group,
                expect,
                set: set.iter().map(|n| id(n)).collect(),
            }],
        };
        let mut state = LeaseMap::new();
        let assign = LeaseRequest::Assign {
            group,
            node: id("a"),
        };
        state.apply(&assign);
        assert_eq!(pushed(&state), (Some(1), node("a")));
        // Not armed, the group given out again is another epoch, also to the same node.
        state.apply(&assign);
        assert_eq!(pushed(&state), (Some(2), node("a")));

        // An arming mints an epoch for the group, and so does a set change that keeps
        // the holder. The number stays.
        state.apply(&LeaseRequest::Arm {
            at: 2,
            names: names.clone(),
            sets: vec![(group, vec![id("a"), id("b")])],
        });
        assert_eq!(state.get(group).map(|lease| lease.epoch), Some(3));
        assert_eq!(pushed(&state), (Some(2), node("a")));
        state.apply(&place(3, ["a", "c"]));
        assert_eq!(state.get(group).map(|lease| lease.epoch), Some(4));
        assert_eq!(pushed(&state), (Some(2), node("a")));

        // Another holder: the number moves to the epoch its tenure begins at.
        state.apply(&place(4, ["b", "c"]));
        assert_eq!(pushed(&state), (Some(5), node("b")));
    }

    /// A placement for node `a` that has seen `peers` alive, and a lease state armed
    /// at once, with the names of `a` to `d`.
    fn armed_for_a(peers: &[&str]) -> (Arc<RwLock<Placement>>, crate::lease_raft::LeaseMap) {
        use crate::lease_raft::{LeaseMap, LeaseRequest};
        let mut p = Placement::new(NodeId("a".into()), DEFAULT_REPLICAS);
        for other in peers {
            let peer = NodeId((*other).into());
            p.observe(&peer, crate::swim::MemberState::Alive, "x:1", None);
        }
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::Arm {
            at: 0,
            names: Vec::new(),
            sets: Vec::new(),
        });
        (Arc::new(RwLock::new(p)), state)
    }

    /// One set change of `group` to `set`, with the names of `a` to `d`.
    fn place_named(group: u64, expect: u64, set: &[&str]) -> crate::lease_raft::LeaseRequest {
        use crate::node_registry::raft_id;
        let id = |name: &str| raft_id(&NodeId(name.into()));
        crate::lease_raft::LeaseRequest::Place {
            names: ["a", "b", "c", "d"]
                .iter()
                .map(|n| (id(n), (*n).to_owned()))
                .collect(),
            changes: vec![crate::lease_raft::SetChange {
                group,
                expect,
                set: set.iter().map(|n| id(n)).collect(),
            }],
        }
    }

    /// The driver pushes the sets the lease state names: the present set with its
    /// holder first, the earlier sets' members, and the chain's length, and they
    /// follow the state from tick to tick.
    #[test]
    fn the_driver_pushes_the_sets_the_lease_state_names() {
        use crate::lease_store::LeaseStore;
        let node = |name: &str| NodeId(name.into());
        let (placement, mut state) = armed_for_a(&["b", "c", "d"]);
        let (mut id_map, mut misnamed) = (BTreeMap::new(), BTreeSet::new());
        let mut push = |state: &crate::lease_raft::LeaseMap| {
            let store = LeaseStore::holding(state.clone());
            super::push_committed_lease_owners(&placement, &store, &mut id_map, &mut misnamed);
            placement.read().unwrap().agreed(7).cloned()
        };
        assert_eq!(push(&state), None, "armed, and the group has no lease");
        assert!(placement.read().unwrap().is_armed());

        state.apply(&place_named(7, 0, &["b", "a"]));
        let first = push(&state).expect("the group's sets");
        assert_eq!(first.holder, Some(node("b")));
        assert_eq!(first.set, [node("b"), node("a")]);
        assert_eq!(
            (first.unnamed, first.chain, first.legacy.clone()),
            (0, 0, None)
        );
        assert!(first.earlier.is_empty());
        assert_eq!(placement.read().unwrap().group_owner(7), node("b"));

        state.apply(&place_named(7, first.epoch, &["c", "d"]));
        let second = push(&state).expect("the group's sets");
        assert_eq!(second.set, [node("c"), node("d")]);
        assert_eq!(second.chain, 1);
        assert_eq!(second.earlier, BTreeSet::from([node("a"), node("b")]));
        assert_eq!(second.named().len(), 4);
        assert!(second.epoch > first.epoch);
        assert_eq!(
            placement.read().unwrap().stamp_target(7),
            Some(second.set.clone())
        );

        // A node of an earlier set that is in the present one again is no earlier
        // member: `a` is back, and `c` stayed.
        state.apply(&place_named(7, second.epoch, &["c", "a"]));
        let third = push(&state).expect("the group's sets");
        assert_eq!(third.set, [node("c"), node("a")]);
        assert_eq!(third.chain, 2);
        assert_eq!(third.earlier, BTreeSet::from([node("b"), node("d")]));
    }

    /// A holder this process never saw alive is named from the lease state: its name
    /// is there, and is the name its id stands for. Gossip alone would leave the
    /// group without an owner this node can name.
    #[test]
    fn a_holder_this_process_never_saw_alive_is_named_from_the_lease_state() {
        use crate::lease_store::LeaseStore;
        let node = |name: &str| NodeId(name.into());
        // This node has seen nobody.
        let (placement, mut state) = armed_for_a(&[]);
        state.apply(&place_named(7, 0, &["d", "c"]));
        let (mut id_map, mut misnamed) = (BTreeMap::new(), BTreeSet::new());
        let store = LeaseStore::holding(state);
        super::push_committed_lease_owners(&placement, &store, &mut id_map, &mut misnamed);
        let placement = placement.read().unwrap();
        assert_eq!(placement.group_owner(7), node("d"));
        assert_eq!(placement.committed_owner(7), Some(node("d")));
        assert!(
            placement.holder_buried(7),
            "a holder gossip does not know of"
        );
        assert!(misnamed.is_empty());
    }

    /// A name that does not hash to its id is used for nothing: in the agreed sets
    /// the member is unnamed and counted, and the group has no stamp target. Only the
    /// present set's and the pre-arming entry's unnamed members are counted; an
    /// earlier agreed set is shorter by them.
    #[test]
    fn a_name_that_does_not_hash_to_its_id_names_nobody() {
        use crate::lease_raft::{AgreedLease, ChainLink, Counted, LeaseRecord};
        use crate::node_registry::raft_id;
        let node = |name: &str| NodeId(name.into());
        let id = |name: &str| raft_id(&node(name));
        let names = BTreeMap::from([
            (id("a"), "a".to_owned()),
            (id("b"), "not-b".to_owned()),
            (id("c"), "c".to_owned()),
        ]);
        let lease = LeaseRecord {
            holder: id("a"),
            epoch: 5,
        };
        let link = |epoch, set: &[&str], counted| ChainLink {
            epoch,
            set: set.iter().map(|name| id(name)).collect(),
            counted,
        };
        let agreed = AgreedLease {
            set: vec![id("a"), id("b")],
            tenure: 5,
            chain: vec![link(2, &["b", "c", "d"], Counted::Legacy)],
            names: names.clone(),
        };
        let group = super::agreed_group(&lease, &agreed);
        assert_eq!(group.holder, Some(node("a")));
        assert_eq!((group.set.clone(), group.unnamed), (vec![node("a")], 1));
        // The entry from before the arming: one member named, two not.
        assert_eq!(group.legacy, Some(vec![node("c")]));
        assert_eq!(group.legacy_unnamed, 2);
        assert_eq!(group.earlier, BTreeSet::from([node("c")]));
        assert_eq!(group.target(), None);
        // An earlier agreed set with a member that has no usable name is shorter by
        // it, and the member is counted: the stamp target is the present set.
        let later = AgreedLease {
            set: vec![id("a"), id("c")],
            chain: vec![link(3, &["a", "b"], Counted::Agreed)],
            ..agreed.clone()
        };
        let group = super::agreed_group(&lease, &later);
        assert_eq!(
            (group.unnamed, group.legacy_unnamed, group.chain),
            (0, 0, 1)
        );
        assert!(group.earlier.is_empty() && group.legacy.is_none());
        assert_eq!(group.earlier_unnamed, 1);
        assert_eq!(group.target(), Some(&[node("a"), node("c")][..]));
        // The holder's own name wrong: no holder.
        let wrong = AgreedLease {
            names: BTreeMap::from([(id("a"), "b".to_owned())]),
            ..agreed
        };
        assert_eq!(super::agreed_group(&lease, &wrong).holder, None);
    }

    /// The same through the driver. The lease state holds a name for the holder that
    /// is not its id's. It is warned of once, however often the driver ticks, and
    /// names nobody in the agreed sets: no holder there, one member unnamed, no stamp
    /// target. Who the owner is then goes by gossip, as for a lease without agreed
    /// sets: the node of that id when gossip has shown it, and nobody this node can
    /// name when it has not. The store reads the same pair the same way and refuses
    /// the group on the node that holds it.
    #[test]
    fn a_misnamed_holder_is_warned_of_once_and_owns_by_gossip_alone() {
        use crate::lease_raft::{LeaseRequest, SetChange};
        use crate::lease_store::LeaseStore;
        use crate::node_registry::raft_id;
        let node = |name: &str| NodeId(name.into());
        let id = |name: &str| raft_id(&node(name));
        for seen in [true, false] {
            let (placement, mut state) = armed_for_a(if seen { &["b"] } else { &[] });
            state.apply(&LeaseRequest::Place {
                names: vec![(id("a"), "a".into()), (id("b"), "not-b".into())],
                changes: vec![SetChange {
                    group: 7,
                    expect: 0,
                    set: vec![id("b"), id("a")],
                }],
            });
            assert!(state.get(7).is_some(), "the lease state refused the pair");
            let store = LeaseStore::holding(state);
            let (mut id_map, mut misnamed) = (BTreeMap::new(), BTreeSet::new());
            for _ in 0..2 {
                super::push_committed_lease_owners(&placement, &store, &mut id_map, &mut misnamed);
                assert_eq!(misnamed, BTreeSet::from([id("b")]), "seen {seen}");
            }
            let placement = placement.read().unwrap();
            let agreed = placement.agreed(7).expect("the group's sets");
            assert_eq!(agreed.holder, None, "seen {seen}");
            assert_eq!((agreed.set.clone(), agreed.unnamed), (vec![node("a")], 1));
            assert_eq!(placement.stamp_target(7), None);
            let by_gossip = seen.then(|| node("b"));
            assert_eq!(placement.committed_owner(7), by_gossip, "seen {seen}");
            assert_eq!(placement.committed_group_owner(7), None, "seen {seen}");
            if seen {
                assert_eq!(placement.group_owner(7), node("b"));
            }
        }
    }

    /// The roster is the lease group's members this process has observed, armed or
    /// not. A name the lease state holds is no observation: a member gossip never
    /// showed stays unnamed on the roster though an agreed set names it, and the hold
    /// on this node's catch-up that the roster stands for is kept. The same member is
    /// the owner by that name all the same.
    #[test]
    fn the_roster_is_the_lease_groups_members_armed_or_not() {
        use crate::lease_store::LeaseStore;
        use crate::node_registry::raft_id;
        let node = |name: &str| NodeId(name.into());
        let id = |name: &str| raft_id(&node(name));
        let members: BTreeSet<_> = [id("a"), id("b"), id("c")].into();
        let roster = |armed: bool| {
            let (placement, mut state) = armed_for_a(&["b"]);
            if armed {
                // `c` is a member gossip never showed, and holds a group by name.
                state.apply(&place_named(7, 0, &["c", "d"]));
                assert!(state.is_armed() && state.get(7).is_some());
            } else {
                state = crate::lease_raft::LeaseMap::new();
            }
            let (mut id_map, mut misnamed) = (BTreeMap::new(), BTreeSet::new());
            let store = LeaseStore::holding(state);
            super::push_committed_lease_owners(&placement, &store, &mut id_map, &mut misnamed);
            let owner = placement.read().unwrap().committed_owner(7);
            (super::name_roster(&members, &id_map), owner)
        };
        // Not armed: a and b by gossip, c never seen.
        let by_gossip = (BTreeSet::from([node("a"), node("b")]), 1);
        assert_eq!(roster(false), (by_gossip.clone(), None));
        // Armed: c owns the group by its name, and is still not observed.
        assert_eq!(roster(true), (by_gossip, Some(node("c"))));
    }

    /// An unarmed state pushes nothing new: no names beyond gossip's, and no agreed
    /// sets, so placement is what it was before there were any.
    #[test]
    fn an_unarmed_state_pushes_nothing_new() {
        use crate::lease_raft::{LeaseMap, LeaseRequest};
        use crate::lease_store::LeaseStore;
        use crate::node_registry::raft_id;
        let node = |name: &str| NodeId(name.into());
        let mut p = Placement::new(node("a"), DEFAULT_REPLICAS);
        p.observe(&node("b"), crate::swim::MemberState::Alive, "x:1", None);
        let placement = Arc::new(RwLock::new(p));
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::Assign {
            group: 7,
            node: raft_id(&node("b")),
        });
        let (mut id_map, mut misnamed) = (BTreeMap::new(), BTreeSet::new());
        let store = LeaseStore::holding(state);
        super::push_committed_lease_owners(&placement, &store, &mut id_map, &mut misnamed);
        let placement = placement.read().unwrap();
        assert!(!placement.is_armed());
        assert_eq!(placement.agreed_version(), 0);
        assert_eq!(placement.group_owner(7), node("b"));
        assert_eq!(id_map.len(), 2, "only the nodes gossip showed");
    }
    use crate::lease_raft::RaftNodeId;
    use crate::placement::{Placement, DEFAULT_REPLICAS};
    use crate::NodeId;
    use mqtt_core::{ClientId, Message, QoS};
    use mqtt_storage::SessionStore;
    use std::collections::BTreeMap;
    use std::collections::BTreeSet;
    use std::sync::{Arc, RwLock};
    use std::time::{Duration, Instant};

    fn set(ids: &[RaftNodeId]) -> BTreeSet<RaftNodeId> {
        ids.iter().copied().collect()
    }

    /// ADR 0028 admission gate. The local node and any **reachable** member are admitted;
    /// a member that is neither reachable nor already a voter is held out (the formation-churn
    /// fix — never admit a voter the leader cannot reach).
    #[test]
    fn admit_desired_admits_local_and_reachable_members_only() {
        let members = [1, 2, 3];
        let voters = set(&[1]); // only the founder is a voter so far
                                // Only node 2's link is up; node 3's is not.
        let connected = |id: RaftNodeId| id == 2;
        // local (1) always; 2 is reachable → admitted; 3 is unreachable + not a voter → held out.
        assert_eq!(admit_desired(&members, 1, &voters, connected), set(&[1, 2]));
    }

    /// The gate is admission-only: a node already a voter is **not** dropped when its link
    /// blips (it must also leave `members` — SWIM eviction — to be removed), so a transient
    /// blip never churns the voter set.
    #[test]
    fn admit_desired_keeps_a_current_voter_through_a_link_blip() {
        let members = [1, 2, 3];
        let voters = set(&[1, 2, 3]); // all three are voters
        let connected = |_id: RaftNodeId| false; // every link is momentarily down
                                                 // All stay, because they are current voters still present in `members`.
        assert_eq!(
            admit_desired(&members, 1, &voters, connected),
            set(&[1, 2, 3])
        );
    }

    /// A member SWIM evicted from `members` (declared dead) drops out even if it was a voter.
    #[test]
    fn admit_desired_drops_a_member_evicted_from_placement() {
        let members = [1, 2]; // node 3 was evicted (dead)
        let voters = set(&[1, 2, 3]); // 3 was a voter
        let connected = |_id: RaftNodeId| true;
        // 3 is gone from `members`, so it is not in the desired set regardless of voter status.
        assert_eq!(admit_desired(&members, 1, &voters, connected), set(&[1, 2]));
    }

    /// A single node's durable stack bootstraps itself (the driver elects the lease
    /// group and assigns leases), after which an enqueue commits and replays — the
    /// whole assembly wired together end to end on one node. The shared group log
    /// serves the retained keyspace too (ADR 0037 P3): a retained commit through the
    /// returned handle lands under the real, consensus-minted lease epoch.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn single_node_durable_store_bootstraps_and_serves() {
        let node = NodeId("durable-solo".to_string());
        let placement = Arc::new(RwLock::new(Placement::new(node.clone(), DEFAULT_REPLICAS)));
        let (store, retained, _plane, _driver) = build_durable_node(
            node,
            placement,
            true,
            5,
            &BTreeMap::new(),
            None,
            None,
            false,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            None,
        )
        .await;

        let client = ClientId("c".into());
        let msg = Message::new(
            "t".to_string(),
            bytes::Bytes::from_static(b"durable"),
            QoS::AtLeastOnce,
            false,
        );

        // Poll until the driver has bootstrapped the lease group and assigned this
        // node its groups' leases, at which point the enqueue commits.
        wait_writable(&store, &client, &msg).await;

        // The committed message replays.
        let pending = store.pending(&client, 0, 100).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(&pending[0].message.payload[..], b"durable");

        // The retained keyspace commits through the same plane: the token's epoch is
        // the group's real lease epoch (consensus-minted, ≥ 1 — never the 0 of an
        // un-leased backend), and the committed value reads back.
        let (epoch, offset) = retained
            .set(
                "dev/1/state",
                b"open",
                1,
                &mqtt_storage::app_props::AppProps::default(),
                None,
            )
            .await
            .unwrap();
        assert!(
            epoch >= 1,
            "the epoch is minted by the lease plane, got {epoch}"
        );
        assert_eq!(offset, 1, "first write to the topic's retained key");
        let e = retained.get("dev/1/state").await.unwrap().unwrap();
        assert_eq!(e.payload, b"open");
        assert_eq!(e.token(), (epoch, offset));
    }

    /// The driver pushes each group's committed lease epoch with its owner (issue
    /// #1058): the hub compares it at each attach to tell whether a session's group was
    /// assigned again while the session was away. Once the store is writable the lease is
    /// assigned, and the next reconcile tick puts its epoch, minted by the lease plane and
    /// so at least 1, into the placement.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_driver_pushes_each_groups_lease_epoch_with_its_owner() {
        let node = NodeId("durable-epochs".to_string());
        let placement = Arc::new(RwLock::new(Placement::new(node.clone(), DEFAULT_REPLICAS)));
        let (store, _retained, _plane, _driver) = build_durable_node(
            node.clone(),
            placement.clone(),
            true,
            5,
            &BTreeMap::new(),
            None,
            None,
            false,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            None,
        )
        .await;
        let client = ClientId("c".into());
        let msg = Message::new(
            "t".to_string(),
            bytes::Bytes::from_static(b"leased"),
            QoS::AtLeastOnce,
            false,
        );
        wait_writable(&store, &client, &msg).await;
        let deadline = Instant::now() + Duration::from_secs(15);
        let epoch = loop {
            let (owner, epoch) = {
                let p = placement.read().unwrap();
                (p.committed_session_owner("c"), p.session_lease_epoch("c"))
            };
            if let (Some(owner), Some(epoch)) = (owner, epoch) {
                assert_eq!(owner, node, "the solo node holds the lease");
                break epoch;
            }
            assert!(
                Instant::now() < deadline,
                "the driver never pushed the lease's owner and epoch together"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        assert!(epoch >= 1, "an epoch the lease plane minted, got {epoch}");
    }

    /// Poll an enqueue until the durable store is writable (lease bootstrapped and
    /// assigned to this node), or fail after a generous deadline.
    async fn wait_writable(store: &Arc<dyn SessionStore>, client: &ClientId, msg: &Message) {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if store.enqueue(client, msg).await.is_ok() {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "durable store never became writable (lease not assigned)"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// ADR 0018 phase 5 (cluster-path node-level restart). A persistent durable node
    /// bootstraps its lease group on disk, is **fully torn down** (driver aborted, raft
    /// shut down, store + plane dropped — which releases the `lease.redb`/`replicas.redb`
    /// file locks), and is then **rebuilt from the same data directory**: it reopens its
    /// persisted lease state without a double-init, re-leads, and becomes writable again.
    ///
    /// This is the assembly-level proof that graceful shutdown (ADR 0019) makes the
    /// durable plane cleanly restartable. It deliberately does **not** assert the
    /// pre-restart message survives: a *single* durable node holds committed session
    /// entries in the leader's in-memory log until a follower has them, so session
    /// restart-durability needs R≥2 (proven at the store level in `cluster_log`); here
    /// the persistent state that must survive is the **lease vote/membership**.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_persistent_durable_node_restarts_from_its_data_dir() {
        let dir = tempfile::tempdir().unwrap();
        let node = NodeId("durable-restart".to_string());
        let client = ClientId("c".into());
        let msg = Message::new(
            "t".to_string(),
            bytes::Bytes::from_static(b"durable"),
            QoS::AtLeastOnce,
            false,
        );

        // --- lifetime #1: bootstrap on disk, become writable ---
        let placement = Arc::new(RwLock::new(Placement::new(node.clone(), DEFAULT_REPLICAS)));
        let (store, retained, plane, driver) = build_durable_node(
            node.clone(),
            placement,
            true,
            5,
            &BTreeMap::new(),
            Some(dir.path()),
            None,
            false,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            // ADR 0076 T2: run this restart test on a SHARDED store — every
            // shard's writer must release its file, or lifetime #2 cannot
            // reopen the dir. K writers make that K chances to leak one.
            Some(4),
        )
        .await;
        wait_writable(&store, &client, &msg).await;

        // --- teardown: release the on-disk locks (the part ADR 0019 unblocks) ---
        driver.abort();
        let _ = driver.await;
        plane.raft().shutdown().await.unwrap();
        drop(store);
        // The retained handle shares the group log (and with it the lease/replica
        // database handles), so it must drop too before the files can reopen.
        drop(retained);
        drop(plane);
        // No grace for the file locks: every store open in this crate goes through
        // `mqtt_storage::open::create_with_lock_retry`, which retries for ~3 s (30 x 100 ms)
        // precisely because a fast reopen over a just-released data dir is the production case
        // (a rolling restart). A 100 ms sleep here was 30x shorter than the retry it duplicated,
        // so it could only turn a real lock-release lag into a spurious failure — and it hid
        // whether the retry works at all.

        // --- lifetime #2: a fresh node over the SAME directory recovers and re-leads ---
        let placement = Arc::new(RwLock::new(Placement::new(node.clone(), DEFAULT_REPLICAS)));
        let (store, _retained, plane, driver) = build_durable_node(
            node,
            placement,
            true,
            5,
            &BTreeMap::new(),
            Some(dir.path()),
            None,
            false,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            // ADR 0076 T2: run this restart test on a SHARDED store — every
            // shard's writer must release its file, or lifetime #2 cannot
            // reopen the dir. K writers make that K chances to leak one.
            Some(4),
        )
        .await;
        // Becoming writable again proves the persisted lease store reopened (no
        // "Database already open" lock, no double-init panic) and the node re-led.
        wait_writable(&store, &client, &msg).await;

        driver.abort();
        let _ = driver.await;
        plane.raft().shutdown().await.unwrap();
    }

    /// ADR 0094 D5 on a single node, over a restart. Its store is new, so it starts
    /// behind the barrier; it is its own lease leader and lifts it on its own first
    /// commit, and writes. The store then holds a fence for every group, so the next
    /// start over the same directory is not barred at all.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_guarded_node_opens_by_itself_and_is_not_barred_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let node = NodeId("guarded-restart".to_string());
        let client = ClientId("c".into());
        let msg = Message::new(
            "t".to_string(),
            bytes::Bytes::from_static(b"durable"),
            QoS::AtLeastOnce,
            false,
        );
        let domains = BTreeMap::new();
        let build = || {
            let placement = Arc::new(RwLock::new(Placement::new(node.clone(), DEFAULT_REPLICAS)));
            build_durable_node_with(
                node.clone(),
                placement,
                true,
                5,
                &domains,
                Some(dir.path()),
                None,
                false,
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
                Some(4),
                crate::cluster_log::StoreBackend::Redb,
                None,
                true,
            )
        };

        let (store, retained, plane, driver) = build().await;
        assert!(plane.admission().barred(), "a new store starts barred");
        wait_writable(&store, &client, &msg).await;
        assert!(!plane.admission().barred());
        driver.abort();
        let _ = driver.await;
        plane.raft().shutdown().await.unwrap();
        drop((store, retained, plane));

        let (store, _retained, plane, driver) = build().await;
        assert!(
            !plane.admission().barred(),
            "a store that holds its fences was barred"
        );
        wait_writable(&store, &client, &msg).await;
        driver.abort();
        let _ = driver.await;
        plane.raft().shutdown().await.unwrap();
    }

    /// One solo node that would found its own cluster, in memory or over `dir`, with
    /// its copies guarded or not, and everything it is made of.
    async fn solo(node: &NodeId, dir: Option<&std::path::Path>, guard: bool) -> super::NodeParts {
        let placement = Arc::new(RwLock::new(Placement::new(node.clone(), DEFAULT_REPLICAS)));
        super::build_node(
            node.clone(),
            placement,
            true,
            5,
            &BTreeMap::new(),
            dir,
            None,
            false,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            Some(4),
            crate::cluster_log::StoreBackend::Redb,
            None,
            guard,
        )
        .await
    }

    /// Poll until `done` says so, or fail with `what` after `secs`.
    async fn wait_until(what: &str, secs: u64, mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(secs);
        while !done() {
            assert!(Instant::now() < deadline, "{what}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Stop a node: its driver, with what the driver owns, and its lease group.
    async fn stop(parts: &super::NodeParts) {
        parts.driver.abort();
        parts.plane.raft().shutdown().await.unwrap();
    }

    /// A guarded solo node that leads itself, holds every group, has its copies
    /// stamped by its sweep and then arms its lease state: each group's set is this
    /// node alone, named, in group order, from one applied state. A lease that lands
    /// between the read and the arming makes the arming do nothing, and it is
    /// proposed again.
    async fn armed_solo(node: &NodeId, dir: Option<&std::path::Path>) -> super::NodeParts {
        let parts = solo(node, dir, true).await;
        // The tests that seal by hand would race the planner: it is off until a
        // test says otherwise.
        parts.planner.set_mode(crate::planner::rule::Mode::Off);
        let client = ClientId("c".into());
        let msg = Message::new(
            "t".to_string(),
            bytes::Bytes::from_static(b"durable"),
            QoS::AtLeastOnce,
            false,
        );
        wait_writable(&parts.store, &client, &msg).await;
        // The entry from before the arming is read by this copy's stamp: the sweep
        // has to have laid it before the arming.
        let stamped = |copy: &super::ReplicaState| {
            let all = 0..crate::placement::NUM_GROUPS;
            all.into_iter()
                .all(|g| copy.caught_up_set(g).is_some_and(|set| set.contains(node)))
        };
        wait_until("the sweep never stamped the node's copies", 20, || {
            parts.plane.with_copies(stamped)
        })
        .await;
        let deadline = Instant::now() + Duration::from_secs(20);
        while !parts.lease_store.is_armed() {
            assert!(Instant::now() < deadline, "the lease state was never armed");
            let state = parts.lease_store.state();
            let sets: Vec<_> = state.leases().map(|(g, l)| (g, vec![l.holder])).collect();
            if sets.len() == usize::try_from(crate::placement::NUM_GROUPS).unwrap() {
                let arm = super::LeaseRequest::Arm {
                    at: state.high_epoch(),
                    names: vec![(super::raft_id(node), node.0.clone())],
                    sets,
                };
                let _ = crate::lease_group::propose(parts.plane.raft(), arm).await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        parts
    }

    /// The record of `group`'s carry on the node's own copy names `epoch`.
    fn recorded(
        parts: &super::NodeParts,
        group: super::GroupId,
        epoch: crate::lease::Epoch,
    ) -> bool {
        use crate::cluster_store::{carried_key, encode_carried};
        let last = |copy: &super::ReplicaState| copy.epoch_entries(carried_key(group)).pop();
        let last = parts.plane.with_copies(last);
        last.is_some_and(|entry| entry.record == encode_carried(epoch))
    }

    /// The task that carries runs only where the copies are guarded. Elsewhere the
    /// driver starts none, the store says of no group that a carry is pending, and
    /// the catch-up sweep is as it was.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn without_guarded_copies_no_carry_task_runs() {
        let client = ClientId("c".into());
        let msg = Message::new(
            "t".to_string(),
            bytes::Bytes::from_static(b"durable"),
            QoS::AtLeastOnce,
            false,
        );
        let plain = solo(&NodeId("plain-solo".into()), None, false).await;
        // Writable: the driver has ticked, and would have started a task by now.
        wait_writable(&plain.store, &client, &msg).await;
        assert!(!plain.group_log.carry_task_runs());
        assert!(!plain.group_log.carry_pending(7));
        stop(&plain).await;

        let guarded = solo(&NodeId("guarded-solo".into()), None, true).await;
        wait_until("no carry task on a guarded node", 15, || {
            guarded.group_log.carry_task_runs()
        })
        .await;
        stop(&guarded).await;
    }

    /// The whole of it on one real node. It founds its cluster and arms its lease
    /// state; each group then has the entry from before the arming on its chain. The
    /// task carries the group and leaves its record at the group's epoch. Read as the
    /// lease leader reads it, the record allows the seal, which empties the chain.
    /// After that there is nothing to carry and nothing pending.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_armed_single_node_carries_and_leaves_its_record() {
        use crate::cluster_store::{read_carried, seals_for, Carry};
        let node = NodeId("armed-solo".into());
        let parts = armed_solo(&node, None).await;
        let group: super::GroupId = 7;
        let state = parts.lease_store.state();
        let epoch = state.get(group).expect("a lease").epoch;
        assert_eq!(
            state.chain_len(group),
            1,
            "the entry from before the arming"
        );

        wait_until("the group was never carried", 20, || {
            recorded(&parts, group, epoch)
        })
        .await;
        let (links, copy) = (parts.plane.transport(), &parts.replicas);
        let read = read_carried(links, copy, &node, &state, &[group]).await;
        let seals = seals_for(&state, &read.reports);
        assert_eq!(seals, [(group, epoch)]);
        let seal = super::LeaseRequest::Seal { seals };
        crate::lease_group::propose(parts.plane.raft(), seal)
            .await
            .unwrap();
        wait_until("the seal never emptied the chain", 15, || {
            parts.lease_store.state().chain_len(group) == 0
        })
        .await;
        assert_eq!(parts.group_log.carry_group(group).await, Carry::Nothing);
        assert!(!parts.group_log.carry_pending(group));
        stop(&parts).await;
    }

    /// The planner's task runs only where the copies are guarded: elsewhere the
    /// driver starts none, and nobody but the node itself holds the board the task
    /// would show itself on. On a guarded node whose lease state is not armed the
    /// task runs, as the count of its looks shows, and does nothing: it plans
    /// nothing, reads nothing and proposes nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_planner_runs_only_on_guarded_copies_and_plans_only_an_armed_state() {
        let client = ClientId("c".into());
        let msg = Message::new(
            "t".to_string(),
            bytes::Bytes::from_static(b"durable"),
            QoS::AtLeastOnce,
            false,
        );
        let plain = solo(&NodeId("plain-planner".into()), None, false).await;
        wait_writable(&plain.store, &client, &msg).await;
        assert_eq!(Arc::strong_count(&plain.planner), 1);
        stop(&plain).await;

        let guarded = solo(&NodeId("guarded-planner".into()), None, true).await;
        wait_writable(&guarded.store, &client, &msg).await;
        assert_eq!(Arc::strong_count(&guarded.planner), 2);
        wait_until("the planner's task never looked three times", 20, || {
            guarded.planner.shown().looks >= 3
        })
        .await;
        assert!(!guarded.lease_store.is_armed());
        let shown = guarded.planner.shown();
        let nothing = crate::planner::run::Shown {
            looks: shown.looks,
            ..Default::default()
        };
        assert_eq!(shown, nothing);
        stop(&guarded).await;
    }

    /// An armed single node, with nothing done by hand after the arming. Each
    /// group has the set from before the arming on its chain. The carry leaves its
    /// records, the planner reads them and seals: every chain ends empty. Then the
    /// node is at rest: every group is where the ring wishes it, nothing is held,
    /// and the lease log gets no entry more.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_armed_single_node_seals_every_group_by_itself_and_then_rests() {
        use openraft::async_runtime::WatchReceiver;
        let node = NodeId("planned-solo".into());
        let parts = armed_solo(&node, None).await;
        assert!(!parts.lease_store.state().chains_empty());
        parts.planner.set_mode(crate::planner::rule::Mode::Moving);
        wait_until("the planner never sealed every group", 60, || {
            parts.lease_store.state().chains_empty()
        })
        .await;
        // The count of requests rises when a request's answer is back at the task, a
        // moment after the state shows what it did: the count is taken once it has
        // stood for one of the task's ticks with nothing held.
        let mut stood = (0, Instant::now());
        wait_until(
            "the planner of a settled node never came to rest",
            30,
            || {
                let shown = parts.planner.shown();
                if shown.proposed != stood.0 {
                    stood = (shown.proposed, Instant::now());
                }
                let rests = stood.1.elapsed() >= crate::planner::run::PLAN_TICK;
                shown.proposed >= 1 && shown.holds.is_empty() && rests
            },
        )
        .await;
        let shown = parts.planner.shown();
        assert!(shown.plans && shown.reads >= 1, "{shown:?}");
        let last = || parts.plane.raft().metrics().borrow_watched().last_log_index;
        let (before, proposed) = (last(), shown.proposed);
        // SETTLE(planner-rests-settled): the claim is a negative, that a settled
        // node's planner proposes nothing. Five of its ticks pass.
        tokio::time::sleep(crate::planner::run::PLAN_TICK * 5).await;
        assert_eq!(last(), before, "the lease log grew on a settled node");
        assert_eq!(parts.planner.shown().proposed, proposed);
        assert_eq!(parts.planner.shown().holds, BTreeMap::new());
        stop(&parts).await;
    }

    /// Stopping the driver stops the planner: the task is the driver's, and goes
    /// with it, and with the task goes its hold on the node's store and its board.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stopping_the_driver_stops_the_planner() {
        let node = NodeId("planner-stop".into());
        let parts = armed_solo(&node, None).await;
        parts.planner.set_mode(crate::planner::rule::Mode::Moving);
        wait_until("the planner never planned", 15, || {
            parts.planner.shown().plans
        })
        .await;
        assert_eq!(Arc::strong_count(&parts.planner), 2);
        stop(&parts).await;
        let board = parts.planner.clone();
        let _ = (&mut { parts.driver }).await;
        wait_until("the planner outlived its driver", 15, || {
            Arc::strong_count(&board) == 2
        })
        .await;
        // The board does not go on showing a node that plans.
        assert!(!board.shown().plans);
    }

    /// A task of the driver's that ends is said by its name, with the fault where
    /// it did not return: the tasks run without end, so one that ended has panicked.
    #[tokio::test]
    async fn a_task_of_the_drivers_that_ends_is_said_by_its_name() {
        let mut owned = super::Owned::default();
        owned.own("the one that runs", Box::pin(std::future::pending()));
        owned.own("the one that falls", Box::pin(async { panic!("down") }));
        owned.own("the one that returns", Box::pin(async {}));
        let mut ended = BTreeMap::new();
        let both = async {
            while ended.len() < 2 {
                if let Some((name, how)) = owned.ended() {
                    ended.insert(name, how.is_some_and(|fault| fault.is_panic()));
                }
                tokio::task::yield_now().await;
            }
        };
        let bound = Duration::from_secs(10);
        assert!(
            tokio::time::timeout(bound, both).await.is_ok(),
            "no task ended"
        );
        let wanted = [
            ("the one that falls", true),
            ("the one that returns", false),
        ];
        assert_eq!(ended, BTreeMap::from(wanted));
        assert!(owned.ended().is_none());
    }

    /// Stopping the driver stops the carry: the task is the driver's, and goes with
    /// it. A task left running would keep the store open, and the node could not be
    /// started again over its data directory.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stopping_the_driver_stops_the_carry() {
        let dir = tempfile::tempdir().unwrap();
        let node = NodeId("carry-stop".into());
        let parts = armed_solo(&node, Some(dir.path())).await;
        // Until a carry has left its first record: the task is at work.
        let groups = 0..crate::placement::NUM_GROUPS;
        let epochs: Vec<_> = (groups.clone())
            .map(|g| parts.lease_store.current_lease(g).expect("a lease").epoch)
            .collect();
        wait_until("no group was carried", 20, || {
            (groups.clone().zip(&epochs)).any(|(g, epoch)| recorded(&parts, g, *epoch))
        })
        .await;
        assert!(parts.group_log.carry_task_runs());

        stop(&parts).await;
        let _ = (&mut { parts.driver }).await;
        let log = parts.group_log;
        wait_until("the carry outlived its driver", 15, || {
            !log.carry_task_runs()
        })
        .await;
        drop((log, parts.store, parts.retained, parts.plane));
        drop((parts.lease_store, parts.replicas));

        // The directory opens again, and the node is the armed holder it was.
        let again = solo(&node, Some(dir.path()), true).await;
        assert!(again.lease_store.is_armed());
        wait_until("no carry task after the restart", 15, || {
            again.group_log.carry_task_runs()
        })
        .await;
        stop(&again).await;
    }

    /// The fence raise for an open factor change waits for the barrier (ADR 0094 D5).
    /// Behind it nothing has to be fenced out, and the fill at the lift gives a fence
    /// only to a group that has none: raised first, every group would keep the raise's
    /// floor instead of its lease's epoch. The tick after the lift raises.
    #[tokio::test]
    async fn a_factor_changes_fence_raise_waits_for_the_barrier() {
        use super::{
            lease_config, raft_id, CatchUp, ChangeDriver, ChangeVerifier, LeaseRaft,
            MeshRaftNetwork, Mutex, PeerReplicaTransport, Raft, ReplicaChangeControl, ReplicaState,
            ReplicationRecord,
        };
        let node = NodeId("n".into());
        let leases = crate::lease_store::LeaseStore::new();
        let raft: LeaseRaft = Raft::new(
            raft_id(&node),
            lease_config(),
            MeshRaftNetwork::new(),
            leases.clone(),
            leases,
        )
        .await
        .unwrap();
        let placement = Arc::new(RwLock::new(Placement::new(node.clone(), DEFAULT_REPLICAS)));
        let transport = Arc::new(PeerReplicaTransport::new());
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        let catch_up = CatchUp {
            node: node.clone(),
            transport: transport.clone(),
            replicas: replicas.clone(),
            source: Arc::new(NoSource),
        };
        let verifier = Arc::new(ChangeVerifier {
            node,
            placement: placement.clone(),
            transport,
            replicas: replicas.clone(),
            source: Arc::new(NoSource),
        });
        let admission = Arc::new(crate::durable_plane::Admission::default());
        admission.arm(|_| 0, true);
        let control = Arc::new(ReplicaChangeControl::new());
        let mut driver =
            ChangeDriver::new(control, verifier, admission.clone(), Arc::new(|| false));
        let open = ReplicationRecord {
            replicas: Some(3),
            change: Some(crate::lease_raft::ReplicaChange {
                from: 3,
                to: 2,
                since: 8,
            }),
        };
        let fence = || replicas.lock().unwrap().fence_for_key("q/any");

        driver
            .tick(&raft, &placement, &catch_up, open, false, false)
            .await;
        assert_eq!(fence(), 0, "the fences were raised behind the barrier");
        admission.lift();
        driver
            .tick(&raft, &placement, &catch_up, open, false, false)
            .await;
        assert_eq!(fence(), 9, "the raise never came after the lift");
        raft.shutdown().await.unwrap();
    }

    /// Sets a flag when it is dropped: a task that owns it was stopped, or ended.
    struct Stopped(Arc<std::sync::atomic::AtomicBool>);

    impl Drop for Stopped {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// A factor-change driver that asks `armed`, on one node of three at a factor of
    /// two: a shrink from three took the node out of some groups.
    async fn change_driver_asking(
        armed: Arc<std::sync::atomic::AtomicBool>,
    ) -> (
        super::ChangeDriver,
        super::LeaseRaft,
        Arc<RwLock<Placement>>,
        super::CatchUp,
        Arc<super::ReplicaChangeControl>,
    ) {
        use super::{
            lease_config, raft_id, CatchUp, ChangeDriver, ChangeVerifier, LeaseRaft,
            MeshRaftNetwork, Mutex, PeerReplicaTransport, Raft, ReplicaChangeControl, ReplicaState,
        };
        let node = NodeId("n".into());
        let leases = crate::lease_store::LeaseStore::new();
        let raft: LeaseRaft = Raft::new(
            raft_id(&node),
            lease_config(),
            MeshRaftNetwork::new(),
            leases.clone(),
            leases,
        )
        .await
        .unwrap();
        let mut p = Placement::new(node.clone(), 2);
        for peer in ids(&["p1", "p2"]) {
            let addr = format!("{}:7000", peer.0);
            p.observe(&peer, crate::swim::MemberState::Alive, &addr, None);
        }
        p.set_replication(2, None);
        let placement = Arc::new(RwLock::new(p));
        let transport = Arc::new(PeerReplicaTransport::new());
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        let catch_up = CatchUp {
            node: node.clone(),
            transport: transport.clone(),
            replicas: replicas.clone(),
            source: Arc::new(NoSource),
        };
        let verifier = Arc::new(ChangeVerifier {
            node,
            placement: placement.clone(),
            transport,
            replicas,
            source: Arc::new(NoSource),
        });
        let admission = Arc::new(crate::durable_plane::Admission::default());
        let control = Arc::new(ReplicaChangeControl::new());
        let asked = move || armed.load(std::sync::atomic::Ordering::SeqCst);
        let driver = ChangeDriver::new(control.clone(), verifier, admission, Arc::new(asked));
        (driver, raft, placement, catch_up, control)
    }

    /// Under agreed sets the lease state's sets do not move with the factor, and a
    /// factor change is not this driver's to carry out: the leader starts no
    /// verification round and stops one in flight, and the copies a committed shrink
    /// took this node out of are no longer its to delete. Gossip's set at the new
    /// factor says nothing of which copies the lease state counts.
    #[tokio::test(start_paused = true)]
    async fn an_armed_driver_starts_no_round_and_drops_its_collection() {
        use super::{ReplicationRecord, CHANGE_GRACE, CHANGE_ROUND_EVERY};
        use std::sync::atomic::{AtomicBool, Ordering};
        let armed = Arc::new(AtomicBool::new(false));
        let (mut driver, raft, placement, catch_up, control) =
            change_driver_asking(armed.clone()).await;
        let open = ReplicationRecord {
            replicas: Some(3),
            change: Some(crate::lease_raft::ReplicaChange {
                from: 3,
                to: 2,
                since: 8,
            }),
        };

        // Leading an open change with no agreed sets: a round after the grace.
        driver
            .tick(&raft, &placement, &catch_up, open, true, false)
            .await;
        tokio::time::advance(CHANGE_GRACE).await;
        driver
            .tick(&raft, &placement, &catch_up, open, true, false)
            .await;
        assert!(driver.round.is_some(), "no round was started");
        // A committed shrink left this node groups to collect, and a pass is on.
        let stopped = Arc::new(AtomicBool::new(false));
        let on = Stopped(stopped.clone());
        driver.collect.insert(7);
        driver.collecting = Some(tokio::spawn(async move {
            let _on = on;
            std::future::pending().await
        }));
        control.set_collect_pending(3);
        assert!(control
            .statusz_fragment()
            .contains("\"collect_pending_keys\":3"));

        armed.store(true, Ordering::SeqCst);
        driver
            .tick(&raft, &placement, &catch_up, open, true, false)
            .await;
        assert!(driver.round.is_none(), "the round was left to run");
        assert!(driver.collecting.is_none(), "the pass was left to run");
        assert!(driver.collect.is_empty());
        for _ in 0..100 {
            if stopped.load(Ordering::SeqCst) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(stopped.load(Ordering::SeqCst), "the pass was not stopped");
        assert!(control
            .statusz_fragment()
            .contains("\"collect_pending_keys\":0"));
        // A factor proposed while the state is armed is held, and says why.
        control.propose(4);
        driver
            .tick(&raft, &placement, &catch_up, open, true, false)
            .await;
        assert_eq!(control.proposed(), Some(4));
        let status = control.statusz_fragment();
        assert!(status.contains("agreed replica sets"), "{status}");
        // Nor is a round started later, however long the change stays open.
        tokio::time::advance(2 * CHANGE_GRACE).await;
        for _ in 0..=CHANGE_ROUND_EVERY {
            driver
                .tick(&raft, &placement, &catch_up, open, true, false)
                .await;
            assert!(driver.round.is_none());
        }

        // The shrink commits while the state is armed: nothing is put up for
        // collection.
        let closed = ReplicationRecord {
            replicas: Some(2),
            change: None,
        };
        driver
            .tick(&raft, &placement, &catch_up, closed, true, false)
            .await;
        assert!(driver.collect.is_empty() && driver.collecting.is_none());

        // Disarmed, it leads the change again, and collects when it commits.
        armed.store(false, Ordering::SeqCst);
        driver
            .tick(&raft, &placement, &catch_up, open, true, false)
            .await;
        tokio::time::advance(CHANGE_GRACE).await;
        for _ in 0..=CHANGE_ROUND_EVERY {
            driver
                .tick(&raft, &placement, &catch_up, open, true, false)
                .await;
        }
        assert!(driver.round.is_some());
        driver
            .tick(&raft, &placement, &catch_up, closed, true, false)
            .await;
        assert!(!driver.collect.is_empty() || driver.collecting.is_some());
        raft.shutdown().await.unwrap();
    }

    /// Build one persistent solo node over `dir` that would found a cluster at
    /// `replicas`, with the replication capability already raised (a lone founder
    /// is trivially capable; in mqttd the hub's sweep raises it).
    async fn founding_node(
        node: &NodeId,
        dir: &std::path::Path,
        replicas: u8,
    ) -> (
        Arc<dyn SessionStore>,
        Arc<RwLock<Placement>>,
        crate::durable_plane::DurablePlane,
        tokio::task::JoinHandle<()>,
    ) {
        let placement = Arc::new(RwLock::new(Placement::new(node.clone(), DEFAULT_REPLICAS)));
        let capable = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let (store, _retained, plane, driver) = build_durable_node_with(
            node.clone(),
            placement.clone(),
            true,
            5,
            &BTreeMap::new(),
            Some(dir),
            None,
            false,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            None,
            crate::cluster_log::StoreBackend::Redb,
            Some(crate::lease_assign::Founding::new(replicas, capable)),
            false,
        )
        .await;
        (store, placement, plane, driver)
    }

    /// Wait until `placement` follows replication factor `want`.
    async fn wait_replicas(placement: &Arc<RwLock<Placement>>, want: usize) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while placement.read().unwrap().desired_replicas() != want {
            assert!(
                Instant::now() < deadline,
                "placement never adopted replication factor {want}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// ADR 0080 §2 on the real assembly: a fresh node founds its cluster at the
    /// configured factor and adopts it; restarted over the same data dir with a
    /// DIFFERENT setting, it keeps the founded one — the factor is cluster state,
    /// and a node's own setting founds only a new cluster.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_founded_factor_is_adopted_and_outlives_a_different_setting() {
        let dir = tempfile::tempdir().unwrap();
        let node = NodeId("durable-founder".to_string());
        let client = ClientId("c".into());
        let msg = Message::new(
            "t".to_string(),
            bytes::Bytes::from_static(b"durable"),
            QoS::AtLeastOnce,
            false,
        );

        let (store, placement, plane, driver) = founding_node(&node, dir.path(), 2).await;
        wait_writable(&store, &client, &msg).await;
        wait_replicas(&placement, 2).await;
        driver.abort();
        let _ = driver.await;
        plane.raft().shutdown().await.unwrap();
        drop(store);
        drop(plane);

        // Restart configured for 3: the cluster was founded at 2 and stays there.
        let (store, placement, plane, driver) = founding_node(&node, dir.path(), 3).await;
        wait_writable(&store, &client, &msg).await;
        wait_replicas(&placement, 2).await;
        // Hold the observation across several driver ticks: a restart's setting
        // that overrode the committed factor would surface on one of them.
        for _ in 0..15 {
            assert_eq!(
                placement.read().unwrap().desired_replicas(),
                2,
                "the founded factor must not be overridden by a restart's setting"
            );
            // SETTLE(founded-factor-holds): the claim is a negative — the restart's
            // setting never replaces the committed factor — and no observable marks a
            // driver tick, so it can only be held across ~1.5 s of ticks.
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        driver.abort();
        let _ = driver.await;
        plane.raft().shutdown().await.unwrap();
    }

    fn ids(names: &[&str]) -> Vec<NodeId> {
        names.iter().map(|n| NodeId((*n).to_string())).collect()
    }

    /// A catch-up source that heals nothing: the sweep tests below are about what
    /// the sweep stamps, not about how a hollow key is back-filled.
    struct NoSource;
    #[async_trait::async_trait]
    impl crate::durable_plane::CatchUpSource for NoSource {
        async fn catch_up_key(&self, _key: &str) {}
        async fn catch_up_key_to(&self, _key: &str, _target: &NodeId) {}
    }

    /// A peer's durable plane as a newcomer's sweep and recovery read see it: it
    /// applies what is replicated to it, lists its keys, and answers a recovery read
    /// with its copy and the verdict a real plane gives (`DurablePlane::handle`):
    /// gap-free, and stamped current for the set the peer computes from its own
    /// `view`.
    fn serve_replica(
        transport: Arc<crate::repl_net::PeerReplicaTransport>,
        state: Arc<std::sync::Mutex<crate::cluster_log::ReplicaState>>,
        mut rx: tokio::sync::mpsc::UnboundedReceiver<crate::peer::PeerMessage>,
        view: Arc<RwLock<Placement>>,
    ) {
        use crate::peer::{PeerMessage, ReplicaEntryWire};
        use crate::placement::group_of_key;
        tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                match msg {
                    PeerMessage::Replicate {
                        req_id, epoch, op, ..
                    } => {
                        let accepted = state.lock().unwrap().apply(epoch, &op);
                        transport.complete_ack(req_id, accepted);
                    }
                    PeerMessage::ReplicaKeys { req_id } => {
                        let keys = state.lock().unwrap().keys();
                        transport.complete_keys(req_id, keys);
                    }
                    PeerMessage::ReplicaRead { req_id, key } => {
                        let group = group_of_key(&key);
                        let set = view.read().unwrap().group_replica_set(group);
                        let (watermark, complete, entries) = {
                            let s = state.lock().unwrap();
                            let entries = s
                                .epoch_entries(&key)
                                .into_iter()
                                .map(|e| ReplicaEntryWire {
                                    offset: e.offset,
                                    epoch: e.epoch,
                                    seq: e.seq,
                                    record: e.record,
                                })
                                .collect();
                            let complete = s.complete(&key) && s.group_current(group, &set);
                            (s.watermark(&key), complete, entries)
                        };
                        transport.complete_read(req_id, watermark, complete, entries);
                    }
                    _ => {}
                }
            }
        });
    }

    /// Stand in for a peer's durable plane: answer every key-discovery request on
    /// `rx` with the keys `state` holds.
    fn answer_keys(
        transport: Arc<crate::repl_net::PeerReplicaTransport>,
        state: Arc<std::sync::Mutex<crate::cluster_log::ReplicaState>>,
        mut rx: tokio::sync::mpsc::UnboundedReceiver<crate::peer::PeerMessage>,
    ) {
        tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                if let crate::peer::PeerMessage::ReplicaKeys { req_id } = msg {
                    let keys = state.lock().unwrap().keys();
                    transport.complete_keys(req_id, keys);
                }
            }
        });
    }

    /// #755: after a grow onto data-less nodes, a group's history may sit only on a
    /// member OUTSIDE its new set. A newcomer whose set-mate answered key discovery
    /// but whose link to that old holder is not up yet must not stamp the group
    /// caught-up, or it certifies an empty copy that a recovery then trusts. Once
    /// the old holder answers, the key is found hollow and the group stays pending.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_catch_up_stamp_waits_for_every_member_not_only_the_set() {
        use super::CatchUp;
        use crate::cluster_log::{ReplOp, ReplicaState};
        use crate::placement::group_of_key;
        use crate::repl_net::PeerReplicaTransport;
        use crate::swim::MemberState;
        use std::sync::Mutex;
        use tokio::sync::mpsc;

        let newcomer = NodeId("new".into());
        let (mate, old) = (NodeId("mate".into()), NodeId("old".into()));
        let mut p = Placement::new(newcomer.clone(), 2);
        for peer in [&mate, &old] {
            p.observe(peer, MemberState::Alive, &format!("{}:7000", peer.0), None);
        }
        // A key whose two-member set is {newcomer, mate}: `old` holds its only copy.
        let key = (0..100_000)
            .map(|i| format!("q/sweep-{i}"))
            .find(|k| {
                let set = p.group_replica_set(group_of_key(k));
                set.contains(&newcomer) && set.contains(&mate)
            })
            .expect("a group led into {newcomer, mate}");
        let group = group_of_key(&key);
        // A second group this node replicates and was current for with an earlier
        // cohort. It is not a first stamp, so the rule of #1218 that a first stamp
        // waits for every committed member does not hold it: only this test's rule
        // does, that every live member must have answered.
        let held_group = (0..crate::placement::NUM_GROUPS)
            .find(|g| *g != group && p.group_replica_set(*g).contains(&newcomer))
            .expect("a second group the newcomer replicates");
        let held_set: BTreeSet<NodeId> = p.group_replica_set(held_group).into_iter().collect();
        let earlier: BTreeSet<NodeId> = ids(&["new", "earlier"]).into_iter().collect();
        // The committed roster names all three and this node can name each (#1218):
        // what holds the stamps back below is only that `old` has not answered.
        p.set_durable_roster([&newcomer, &mate, &old].into_iter().cloned().collect(), 0);
        let placement = Arc::new(RwLock::new(p));

        let transport = Arc::new(PeerReplicaTransport::new());
        let (tx, rx) = mpsc::unbounded_channel();
        transport.register(mate.clone(), tx);
        answer_keys(
            transport.clone(),
            Arc::new(Mutex::new(ReplicaState::new())),
            rx,
        );
        let old_state = Arc::new(Mutex::new(ReplicaState::new()));
        assert!(old_state.lock().unwrap().apply(
            3,
            &ReplOp::Append {
                key: key.clone(),
                offset: 1,
                seq: 1,
                record: b"acked".to_vec(),
            }
        ));
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        replicas
            .lock()
            .unwrap()
            .mark_groups_current(&[(held_group, earlier.iter().cloned().collect())]);
        let sweep = CatchUp {
            node: newcomer.clone(),
            transport: transport.clone(),
            replicas: replicas.clone(),
            source: Arc::new(NoSource),
        };
        let stamped = |group| replicas.lock().unwrap().caught_up_set(group).cloned();

        // `old` has no link yet: nothing is known to be missing, but that proves
        // nothing, so the group must not be stamped. Nor is the group this node
        // held re-stamped for its new set: a live member has not answered.
        assert!(sweep.sweep(&placement).await.pending > 0);
        assert_eq!(stamped(group), None);
        assert_eq!(stamped(held_group), Some(earlier));

        // Its link comes up: the key is discovered, our copy is hollow, still
        // pending. The held group, which nobody holds a key of, is re-stamped.
        let (tx, rx) = mpsc::unbounded_channel();
        transport.register(old.clone(), tx);
        answer_keys(transport.clone(), old_state, rx);
        assert!(sweep.sweep(&placement).await.pending > 0);
        assert_eq!(stamped(group), None);
        assert_eq!(stamped(held_group), Some(held_set));
    }

    /// #1218: the members a newcomer has heard of are not the members there are. A
    /// seed's join reply named a handful of them when the rig lost its sessions, and
    /// can still be lost in part or cut off at its bound; gossip brings the rest
    /// over the next seconds. So "every member answered" judged over the newcomer's
    /// own view can leave out both holders of a group's history. A stamp earned that way
    /// certifies an empty copy; the newcomer, once it holds the group's lease, trusts
    /// it in its recovery read, and a resume is answered session present 0. The view
    /// is held against the lease group's committed membership instead: while that
    /// roster is unknown, predates this node, or counts a member this node cannot
    /// name, no full catch-up stamp is taken. Once the view is whole the earlier
    /// rules decide.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_catch_up_stamp_waits_for_a_view_of_every_committed_member() {
        use super::CatchUp;
        use crate::cluster_log::{ReplOp, ReplicaState};
        use crate::placement::{group_of_key, NUM_GROUPS};
        use crate::repl_net::PeerReplicaTransport;
        use crate::swim::MemberState;
        use std::sync::Mutex;
        use tokio::sync::mpsc;

        let newcomer = NodeId("new".into());
        let (mate, old) = (NodeId("mate".into()), NodeId("old".into()));
        let roster =
            |names: &[&NodeId]| names.iter().map(|n| (*n).clone()).collect::<BTreeSet<_>>();
        // The whole cluster, to pick the groups from: one whose set still holds the
        // newcomer once `old` is known and whose history sits on `old`, and one that
        // nobody holds anything of.
        let mut whole = Placement::new(newcomer.clone(), 2);
        for peer in [&mate, &old] {
            whole.observe(peer, MemberState::Alive, &format!("{}:7000", peer.0), None);
        }
        let key = (0..100_000)
            .map(|i| format!("m/joined-{i}"))
            .find(|k| whole.group_replica_set(group_of_key(k)).contains(&newcomer))
            .expect("a group the newcomer replicates");
        let group = group_of_key(&key);
        let empty_group = (0..NUM_GROUPS)
            .find(|g| *g != group && whole.group_replica_set(*g).contains(&newcomer))
            .expect("a second group the newcomer replicates");

        // The newcomer's view is partial, as after a join reply that lost a
        // datagram: `mate`, and not `old`.
        let mut p = Placement::new(newcomer.clone(), 2);
        p.observe(&mate, MemberState::Alive, "mate:7000", None);
        let placement = Arc::new(RwLock::new(p));

        let transport = Arc::new(PeerReplicaTransport::new());
        let (tx, rx) = mpsc::unbounded_channel();
        transport.register(mate.clone(), tx);
        answer_keys(
            transport.clone(),
            Arc::new(Mutex::new(ReplicaState::new())),
            rx,
        );
        let old_state = Arc::new(Mutex::new(ReplicaState::new()));
        assert!(old_state.lock().unwrap().apply(
            3,
            &ReplOp::Append {
                key: key.clone(),
                offset: 1,
                seq: 1,
                record: b"session".to_vec(),
            }
        ));
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        let sweep = CatchUp {
            node: newcomer.clone(),
            transport: transport.clone(),
            replicas: replicas.clone(),
            source: Arc::new(NoSource),
        };
        let stamped = |group| replicas.lock().unwrap().caught_up_set(group).cloned();

        // Every member the newcomer knows of has answered, and none holds a key of
        // the group. With no roster to hold that view against, it proves nothing.
        assert!(sweep.sweep(&placement).await.pending > 0);
        assert_eq!(stamped(group), None, "no roster has been pushed yet");

        // A roster from before the lease group admitted this node is no better: it
        // says nothing about who was a member when this node came in.
        placement
            .write()
            .unwrap()
            .set_durable_roster(roster(&[&mate]), 0);
        assert!(sweep.sweep(&placement).await.pending > 0);
        assert_eq!(stamped(group), None, "the roster does not name this node");

        // The lease group has admitted the newcomer and counts three members; the
        // newcomer can name two. The third is `old`, which holds the history.
        placement
            .write()
            .unwrap()
            .set_durable_roster(roster(&[&newcomer, &mate]), 1);
        let swept = sweep.sweep(&placement).await;
        assert!(swept.pending > 0);
        assert_eq!(
            swept.waits_for,
            Some(super::ViewHold::RosterNotWhole { unnamed: 1 })
        );
        assert_eq!(
            stamped(group),
            None,
            "a committed member this node cannot name may hold the group's history"
        );
        assert_eq!(stamped(empty_group), None);

        // Gossip names `old`. Its link is not up yet, so it has not answered (#755).
        {
            let mut p = placement.write().unwrap();
            p.observe(&old, MemberState::Alive, "old:7000", None);
            p.set_durable_roster(roster(&[&newcomer, &mate, &old]), 0);
        }
        assert!(sweep.sweep(&placement).await.pending > 0);
        assert_eq!(stamped(group), None);

        // The link comes up and `old` answers: the session's key is discovered and
        // this node's copy of it is hollow, so its group stays pending. A group
        // nobody holds a key of is now stamped: the view is whole and was heard.
        let (tx, rx) = mpsc::unbounded_channel();
        transport.register(old.clone(), tx);
        answer_keys(transport.clone(), old_state, rx);
        let swept = sweep.sweep(&placement).await;
        assert!(swept.pending > 0);
        assert_eq!(
            swept.waits_for, None,
            "what is left is a copy to heal, not an answer to wait for"
        );
        assert_eq!(stamped(group), None);
        let want: BTreeSet<NodeId> = placement
            .read()
            .unwrap()
            .group_replica_set(empty_group)
            .into_iter()
            .collect();
        assert_eq!(stamped(empty_group), Some(want));
    }

    /// #1218: naming a member is not hearing it. A member this node observed and
    /// has since buried (its own probes timing out under load, a partition) is still
    /// counted by the lease group, still named, no longer among "every live
    /// member", and not asked. It may be alive and hold a group's history. A node
    /// taking its first stamp for a group has no custody of its own to stand on, so
    /// it waits for every committed member's answer: until the buried one answers,
    /// or the lease leader drops it from the group. A node that already holds a
    /// stamp for a group was current with a cohort and never left the set, so the
    /// live members' answers are enough for it, as they were.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_first_stamp_waits_for_every_committed_member_not_only_the_live_ones() {
        use super::{CatchUp, ViewHold};
        use crate::cluster_log::ReplicaState;
        use crate::repl_net::PeerReplicaTransport;
        use crate::swim::MemberState;
        use std::sync::Mutex;
        use tokio::sync::mpsc;

        let newcomer = NodeId("new".into());
        let (mate, old) = (NodeId("mate".into()), NodeId("old".into()));
        let roster =
            |names: &[&NodeId]| names.iter().map(|n| (*n).clone()).collect::<BTreeSet<_>>();
        // The newcomer saw `old` alive once and has buried it since. With two live
        // members and R=2 every group's set is {new, mate}.
        let mut p = Placement::new(newcomer.clone(), 2);
        p.observe(&mate, MemberState::Alive, "mate:7000", None);
        p.observe(&old, MemberState::Alive, "old:7000", None);
        p.observe(&old, MemberState::Dead, "old:7000", None);
        p.set_durable_roster(roster(&[&newcomer, &mate, &old]), 0);
        assert!(p.observes_whole_roster(), "every committed member is named");
        assert_eq!(p.members().len(), 2, "and `old` is not among the live ones");
        let (fresh_group, held_group, left_group) = (0, 1, 2);
        let want: BTreeSet<NodeId> = roster(&[&newcomer, &mate]);
        for group in [fresh_group, held_group, left_group] {
            let set: BTreeSet<NodeId> = p.group_replica_set(group).into_iter().collect();
            assert_eq!(set, want);
        }
        let placement = Arc::new(RwLock::new(p));

        // `mate` answers and holds nothing. `old` has no link: it is not asked.
        let transport = Arc::new(PeerReplicaTransport::new());
        let (tx, rx) = mpsc::unbounded_channel();
        transport.register(mate.clone(), tx);
        answer_keys(
            transport.clone(),
            Arc::new(Mutex::new(ReplicaState::new())),
            rx,
        );
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        // This node was current for `held_group` with an earlier cohort. It left
        // the set of `left_group` once, which cleared that stamp: the writes of its
        // absence never reached it, so re-entering is a first stamp again.
        replicas.lock().unwrap().mark_groups_current(&[
            (held_group, ids(&["new", "earlier"])),
            (left_group, Vec::new()),
        ]);
        let sweep = CatchUp {
            node: newcomer.clone(),
            transport: transport.clone(),
            replicas: replicas.clone(),
            source: Arc::new(NoSource),
        };
        let stamped = |group| replicas.lock().unwrap().caught_up_set(group).cloned();

        // Every live member answered and nothing is hollow. The first stamp still
        // waits: `old` is a committed member and was not heard. The group this node
        // already held is re-stamped on the live members' answers.
        let swept = sweep.sweep(&placement).await;
        assert!(swept.pending > 0);
        assert_eq!(
            swept.waits_for,
            Some(ViewHold::Silent([old.clone()].into())),
            "and it says whom it waits for"
        );
        assert_eq!(
            stamped(fresh_group),
            None,
            "a committed member that has not answered may hold the group's history"
        );
        assert_eq!(stamped(held_group), Some(want.clone()));
        assert_eq!(
            stamped(left_group),
            Some(BTreeSet::new()),
            "a cleared stamp is no custody: re-entering waits like a first stamp"
        );

        // The lease leader drops `old` from the group: the cluster no longer counts
        // it, and nothing is left to wait for.
        placement
            .write()
            .unwrap()
            .set_durable_roster(roster(&[&newcomer, &mate]), 0);
        let swept = sweep.sweep(&placement).await;
        assert_eq!((swept.pending, swept.waits_for), (0, None));
        assert_eq!(stamped(fresh_group), Some(want.clone()));
        assert_eq!(stamped(left_group), Some(want));
    }

    /// A member can be linked and still not answer: overloaded, or wedged. The
    /// sweep waits for it as for one with no link, and has to say so, because that
    /// is what the driver warns with and what keeps it asking. It was read from the
    /// registered links once, and a linked member that did not answer was then
    /// neither named nor waited for: the sweep stood down without a word. Here both
    /// `mute` members are linked and silent, one of them live and one buried by this
    /// node. Both are named, the round costs the driver one timeout and not two, and
    /// the groups are stamped once they answer.
    #[tokio::test(start_paused = true)]
    async fn linked_members_that_do_not_answer_are_what_the_sweep_waits_for() {
        use super::{CatchUp, ViewHold};
        use crate::cluster_log::ReplicaState;
        use crate::repl_net::PeerReplicaTransport;
        use crate::swim::MemberState;
        use std::sync::Mutex;
        use std::time::Duration;
        use tokio::sync::mpsc;

        let node = |name: &str| NodeId(name.into());
        let (newcomer, mate) = (node("new"), node("mate"));
        let (live, buried) = (node("mute-live"), node("mute-buried"));
        let mut p = Placement::new(newcomer.clone(), 2);
        for peer in [&mate, &live, &buried] {
            p.observe(peer, MemberState::Alive, &format!("{}:7000", peer.0), None);
        }
        p.observe(&buried, MemberState::Dead, "mute-buried:7000", None);
        let roster = [&newcomer, &mate, &live, &buried];
        p.set_durable_roster(roster.into_iter().cloned().collect(), 0);
        let placement = Arc::new(RwLock::new(p));

        let empty = || Arc::new(Mutex::new(ReplicaState::new()));
        let timeout = Duration::from_secs(5);
        let transport = Arc::new(PeerReplicaTransport::with_timeout(timeout));
        let link = |peer: &NodeId| {
            let (tx, rx) = mpsc::unbounded_channel();
            transport.register(peer.clone(), tx);
            rx
        };
        answer_keys(transport.clone(), empty(), link(&mate));
        let (from_live, from_buried) = (link(&live), link(&buried));
        let sweep = CatchUp {
            node: newcomer.clone(),
            transport: transport.clone(),
            replicas: empty(),
            source: Arc::new(NoSource),
        };

        let started = tokio::time::Instant::now();
        let swept = sweep.sweep(&placement).await;
        assert_eq!(started.elapsed(), timeout, "asked together, not in turn");
        assert!(swept.pending > 0);
        assert_eq!(
            swept.waits_for,
            Some(ViewHold::Silent([live.clone(), buried.clone()].into()))
        );

        // The live one answers. A first stamp still waits for the buried one.
        answer_keys(transport.clone(), empty(), from_live);
        let swept = sweep.sweep(&placement).await;
        assert!(swept.pending > 0);
        assert_eq!(
            swept.waits_for,
            Some(ViewHold::Silent([buried.clone()].into()))
        );

        answer_keys(transport.clone(), empty(), from_buried);
        let swept = sweep.sweep(&placement).await;
        assert_eq!((swept.pending, swept.waits_for), (0, None));
    }

    /// What the hold of #1218 must not touch. Only a full catch-up waits for the
    /// view: a node outside a group's set still clears its stamp, and a pure shrink
    /// of a cohort it was current with is still re-stamped at once, while the
    /// roster counts a member this node cannot name. A stamp kept past leaving the
    /// set would certify, on re-entry by exact equality, a copy that missed the
    /// writes of the absence (the near-miss of ADR 0080 T3).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_view_that_is_not_whole_holds_full_catch_ups_and_nothing_else() {
        use super::{CatchUp, ViewHold};
        use crate::cluster_log::ReplicaState;
        use crate::placement::NUM_GROUPS;
        use crate::repl_net::PeerReplicaTransport;
        use crate::swim::MemberState;
        use std::sync::Mutex;
        use tokio::sync::mpsc;

        let node = NodeId("new".into());
        let (mate, other) = (NodeId("mate".into()), NodeId("other".into()));
        let mut p = Placement::new(node.clone(), 2);
        for peer in [&mate, &other] {
            p.observe(peer, MemberState::Alive, &format!("{}:7000", peer.0), None);
        }
        // The lease group counts a fourth member this node has never observed.
        p.set_durable_roster([&node, &mate, &other].into_iter().cloned().collect(), 1);
        assert!(!p.observes_whole_roster());
        let ours = |g: &crate::lease_raft::GroupId| p.group_replica_set(*g).contains(&node);
        let left_group = (0..NUM_GROUPS)
            .find(|g| !ours(g))
            .expect("a group not ours");
        let mut held = (0..NUM_GROUPS).filter(ours);
        let (shrunk_group, fresh_group) = (held.next().unwrap(), held.next().unwrap());
        let shrunk_set: BTreeSet<NodeId> = p.group_replica_set(shrunk_group).into_iter().collect();
        let placement = Arc::new(RwLock::new(p));

        let transport = Arc::new(PeerReplicaTransport::new());
        for peer in [&mate, &other] {
            let (tx, rx) = mpsc::unbounded_channel();
            transport.register(peer.clone(), tx);
            answer_keys(
                transport.clone(),
                Arc::new(Mutex::new(ReplicaState::new())),
                rx,
            );
        }
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        // Stamped for a set this node has since left; stamped for a cohort that has
        // since lost a member; never stamped.
        let mut wider = shrunk_set.clone();
        wider.insert(NodeId("gone".into()));
        replicas.lock().unwrap().mark_groups_current(&[
            (left_group, ids(&["new", "gone"])),
            (shrunk_group, wider.into_iter().collect()),
        ]);
        let sweep = CatchUp {
            node: node.clone(),
            transport: transport.clone(),
            replicas: replicas.clone(),
            source: Arc::new(NoSource),
        };
        let stamped = |group| replicas.lock().unwrap().caught_up_set(group).cloned();

        let swept = sweep.sweep(&placement).await;
        assert!(swept.pending > 0);
        assert_eq!(
            swept.waits_for,
            Some(ViewHold::RosterNotWhole { unnamed: 1 })
        );
        assert_eq!(
            stamped(left_group),
            Some(BTreeSet::new()),
            "custody lapsed on leaving the set: the stamp is cleared whatever the view"
        );
        assert_eq!(
            stamped(shrunk_group),
            Some(shrunk_set),
            "a pure shrink is re-stamped at once: it rests on a stamp earned earlier"
        );
        assert_eq!(
            stamped(fresh_group),
            None,
            "a full catch-up waits for the view"
        );
    }

    /// The roster the driver pushes names a committed member only when this
    /// process has observed it: a member the lease group counts and gossip has
    /// never shown is counted, not named, and that count is what keeps
    /// `observes_whole_roster` false (#1218).
    #[test]
    fn a_committed_member_this_process_never_observed_is_counted_not_named() {
        use super::{name_roster, raft_id};
        let seen = ids(&["a", "b"]);
        let id_map: BTreeMap<_, _> = seen.iter().map(|n| (raft_id(n), n.clone())).collect();
        let unseen = NodeId("c".into());
        let nodes: BTreeSet<_> = seen.iter().chain([&unseen]).map(raft_id).collect();
        assert_eq!(
            name_roster(&nodes, &id_map),
            (seen.iter().cloned().collect(), 1)
        );
        // A member the map knows and the lease group has dropped is not on it.
        let nodes: BTreeSet<_> = [raft_id(&seen[0])].into_iter().collect();
        assert_eq!(
            name_roster(&nodes, &id_map),
            ([seen[0].clone()].into_iter().collect(), 0)
        );
    }

    /// The other way that wait ends: the buried member answers. What it holds is
    /// then discovered, and a group it holds history of stays pending as hollow
    /// instead of being stamped empty.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_first_stamp_finds_the_history_once_the_buried_member_answers() {
        use super::CatchUp;
        use crate::cluster_log::{ReplOp, ReplicaState};
        use crate::placement::group_of_key;
        use crate::repl_net::PeerReplicaTransport;
        use crate::swim::MemberState;
        use std::sync::Mutex;
        use tokio::sync::mpsc;

        let newcomer = NodeId("new".into());
        let (mate, old) = (NodeId("mate".into()), NodeId("old".into()));
        let mut p = Placement::new(newcomer.clone(), 2);
        p.observe(&mate, MemberState::Alive, "mate:7000", None);
        p.observe(&old, MemberState::Alive, "old:7000", None);
        p.observe(&old, MemberState::Dead, "old:7000", None);
        p.set_durable_roster([&newcomer, &mate, &old].into_iter().cloned().collect(), 0);
        let placement = Arc::new(RwLock::new(p));
        let key = "m/held-by-the-buried-member".to_string();
        let group = group_of_key(&key);

        let transport = Arc::new(PeerReplicaTransport::new());
        let (tx, rx) = mpsc::unbounded_channel();
        transport.register(mate.clone(), tx);
        answer_keys(
            transport.clone(),
            Arc::new(Mutex::new(ReplicaState::new())),
            rx,
        );
        let old_state = Arc::new(Mutex::new(ReplicaState::new()));
        assert!(old_state.lock().unwrap().apply(
            3,
            &ReplOp::Append {
                key: key.clone(),
                offset: 1,
                seq: 1,
                record: b"session".to_vec(),
            }
        ));
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        let sweep = CatchUp {
            node: newcomer.clone(),
            transport: transport.clone(),
            replicas: replicas.clone(),
            source: Arc::new(NoSource),
        };
        let stamped = |group| replicas.lock().unwrap().caught_up_set(group).cloned();

        assert!(sweep.sweep(&placement).await.pending > 0);
        assert_eq!(stamped(group), None, "`old` has not answered");

        // `old` was alive all along. Its link comes up and it answers: the key is
        // discovered, this node's copy of it is hollow, and the group stays
        // unstamped until the copy is healed.
        let (tx, rx) = mpsc::unbounded_channel();
        transport.register(old.clone(), tx);
        answer_keys(transport.clone(), old_state, rx);
        assert!(sweep.sweep(&placement).await.pending > 0);
        assert_eq!(stamped(group), None, "the discovered key is hollow here");
        let other_group = (0..crate::placement::NUM_GROUPS)
            .find(|g| *g != group)
            .expect("a second group");
        assert!(
            stamped(other_group).is_some(),
            "a group nobody holds a key of is stamped once every member was heard"
        );
    }

    /// A node back with an empty store, its set-mate, and two queues of one group: of each the
    /// mate holds `held` at offsets 1.. and has dropped them up to `mate_mark`, and
    /// this node's copy holds a truncation mark of `own_mark` and no entry.
    struct MarkOnly {
        sweep: super::CatchUp,
        placement: Arc<RwLock<Placement>>,
        replicas: Arc<std::sync::Mutex<crate::cluster_log::ReplicaState>>,
        /// The mate's copy.
        mate: Arc<std::sync::Mutex<crate::cluster_log::ReplicaState>>,
        keys: [String; 2],
        /// The frames the mate was sent.
        asked: Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl MarkOnly {
        fn start(held: u64, mate_mark: u64, own_mark: u64, answers_reads: bool) -> Self {
            Self::start_with(held, mate_mark, own_mark, answers_reads, false)
        }

        fn two_keys_of_one_group() -> [String; 2] {
            let first = "q/read-in-part".to_string();
            let group = crate::placement::group_of_key(&first);
            let second = (0..100_000)
                .map(|i| format!("q/another-{i}"))
                .find(|key| crate::placement::group_of_key(key) == group)
                .expect("a second key of the group");
            [first, second]
        }

        /// As [`start`](Self::start); with `third`, a third member "also" that holds
        /// what the mate holds, lists it, and never says what it holds of a key. A
        /// member that does not answer is waited for 200 ms.
        fn start_with(
            held: u64,
            mate_mark: u64,
            own_mark: u64,
            answers_reads: bool,
            third: bool,
        ) -> Self {
            let short = std::time::Duration::from_millis(200);
            Self::start_timed(held, mate_mark, own_mark, answers_reads, third, short)
        }

        /// As [`start_with`](Self::start_with), a member that does not answer waited
        /// for `timeout`.
        fn start_timed(
            held: u64,
            mate_mark: u64,
            own_mark: u64,
            answers_reads: bool,
            third: bool,
            timeout: std::time::Duration,
        ) -> Self {
            use crate::cluster_log::{ReplOp, ReplicaState};
            use crate::peer::PeerMessage;
            use crate::repl_net::PeerReplicaTransport;
            use crate::swim::MemberState;
            use std::sync::Mutex;
            use tokio::sync::mpsc;

            let (back, mate) = (NodeId("back".into()), NodeId("mate".into()));
            let also = NodeId("also".into());
            let mut p = Placement::new(back.clone(), if third { 3 } else { 2 });
            p.observe(&mate, MemberState::Alive, "mate:7000", None);
            let mut roster: BTreeSet<NodeId> = [&back, &mate].into_iter().cloned().collect();
            if third {
                p.observe(&also, MemberState::Alive, "also:7000", None);
                roster.insert(also.clone());
            }
            p.set_durable_roster(roster, 0);
            let placement = Arc::new(RwLock::new(p));
            let keys = Self::two_keys_of_one_group();
            let mate_state = Arc::new(Mutex::new(ReplicaState::new()));
            let replicas = Arc::new(Mutex::new(ReplicaState::new()));
            for key in &keys {
                let truncate = |up_to| ReplOp::Truncate {
                    key: key.clone(),
                    up_to,
                };
                for offset in 1..=held {
                    let append = ReplOp::Append {
                        key: key.clone(),
                        offset,
                        seq: offset,
                        record: b"message".to_vec(),
                    };
                    assert!(mate_state.lock().unwrap().apply(3, &append));
                }
                if mate_mark > 0 {
                    assert!(mate_state.lock().unwrap().apply(3, &truncate(mate_mark)));
                }
                assert!(replicas.lock().unwrap().apply(3, &truncate(own_mark)));
            }

            let transport = Arc::new(PeerReplicaTransport::with_timeout(timeout));
            let (tx, mut rx) = mpsc::unbounded_channel();
            let (served_tx, served_rx) = mpsc::unbounded_channel();
            transport.register(mate, tx);
            serve_replica(
                transport.clone(),
                mate_state.clone(),
                served_rx,
                placement.clone(),
            );
            if third {
                // It answers key discovery with what the mate holds, and nothing else.
                let (tx, rx) = mpsc::unbounded_channel();
                transport.register(also, tx);
                answer_keys(transport.clone(), mate_state.clone(), rx);
            }
            let asked = Arc::new(Mutex::new(Vec::new()));
            let mate_copy = mate_state.clone();
            let (frames, links) = (asked.clone(), transport.clone());
            tokio::spawn(async move {
                while let Some(msg) = rx.recv().await {
                    let line = match &msg {
                        PeerMessage::ReplicaKeys { .. } => "keys".to_owned(),
                        PeerMessage::ReplicaRead { key, .. } => format!("read {key}"),
                        PeerMessage::ReplicaCatchUp { key } => format!("catch up {key}"),
                        _ => "other".to_owned(),
                    };
                    frames.lock().unwrap().push(line);
                    match msg {
                        // The keys in no order: nothing says a member sorts them.
                        PeerMessage::ReplicaKeys { req_id } => {
                            let mut keys = mate_state.lock().unwrap().keys();
                            keys.reverse();
                            links.complete_keys(req_id, keys);
                        }
                        PeerMessage::ReplicaRead { .. } if !answers_reads => {}
                        msg => {
                            let _ = served_tx.send(msg);
                        }
                    }
                }
            });
            let sweep = super::CatchUp {
                node: back,
                transport,
                replicas: replicas.clone(),
                source: Arc::new(NoSource),
            };
            Self {
                sweep,
                placement,
                replicas,
                mate: mate_copy,
                keys,
                asked,
            }
        }

        /// Whether the group of each of the two keys is stamped.
        fn stamped(&self) -> [bool; 2] {
            let copy = self.replicas.lock().unwrap();
            self.keys.each_ref().map(|key| {
                let group = crate::placement::group_of_key(key);
                copy.caught_up_set(group).is_some_and(|set| !set.is_empty())
            })
        }

        /// How often the mate was sent `what` for each of the two keys.
        fn asked(&self, what: &str) -> [usize; 2] {
            let asked = self.asked.lock().unwrap();
            self.keys.each_ref().map(|key| {
                let line = format!("{what} {key}");
                asked.iter().filter(|a| **a == line).count()
            })
        }
    }

    /// This node "a" with peers, under a lease state the test arms: each peer alive
    /// in gossip, on the roster, linked, and answering from its copy; what each was
    /// asked to re-commit is kept.
    struct ArmedSweep {
        sweep: super::CatchUp,
        placement: Arc<RwLock<Placement>>,
        replicas: Arc<std::sync::Mutex<crate::cluster_log::ReplicaState>>,
        copies: BTreeMap<NodeId, Arc<std::sync::Mutex<crate::cluster_log::ReplicaState>>>,
        asked: Arc<std::sync::Mutex<Vec<(NodeId, String)>>>,
        /// Run once, before a peer answers the next read of a key.
        before_read: Arc<std::sync::Mutex<Option<Once>>>,
    }

    /// Something a test has a peer do once.
    type Once = Box<dyn FnOnce() + Send>;

    impl ArmedSweep {
        fn start(width: usize, peers: &[&str]) -> Self {
            use crate::cluster_log::ReplicaState;
            use crate::peer::PeerMessage;
            use crate::repl_net::PeerReplicaTransport;
            use crate::swim::MemberState;
            use std::sync::Mutex;
            use tokio::sync::mpsc;

            let node = NodeId("a".into());
            let mut p = Placement::new(node.clone(), width);
            for peer in ids(peers) {
                p.observe(&peer, MemberState::Alive, &format!("{}:7000", peer.0), None);
            }
            p.set_durable_roster(ids(peers).into_iter().chain([node.clone()]).collect(), 0);
            let placement = Arc::new(RwLock::new(p));
            // The default deadline: every peer here answers, and none is waited out.
            let transport = Arc::new(PeerReplicaTransport::new());
            let asked = Arc::new(Mutex::new(Vec::new()));
            let before_read: Arc<Mutex<Option<Once>>> = Arc::default();
            let mut copies = BTreeMap::new();
            for peer in ids(peers) {
                let copy = Arc::new(Mutex::new(ReplicaState::new()));
                let (tx, mut rx) = mpsc::unbounded_channel();
                let (served_tx, served_rx) = mpsc::unbounded_channel();
                transport.register(peer.clone(), tx);
                serve_replica(
                    transport.clone(),
                    copy.clone(),
                    served_rx,
                    placement.clone(),
                );
                let (asked, name, hook) = (asked.clone(), peer.clone(), before_read.clone());
                tokio::spawn(async move {
                    while let Some(msg) = rx.recv().await {
                        if let PeerMessage::ReplicaCatchUp { key } = &msg {
                            asked.lock().unwrap().push((name.clone(), key.clone()));
                        }
                        if matches!(msg, PeerMessage::ReplicaRead { .. }) {
                            let first = hook.lock().unwrap().take();
                            if let Some(run) = first {
                                run();
                            }
                        }
                        let _ = served_tx.send(msg);
                    }
                });
                copies.insert(peer, copy);
            }
            let replicas = Arc::new(Mutex::new(ReplicaState::new()));
            let sweep = super::CatchUp {
                node,
                transport,
                replicas: replicas.clone(),
                source: Arc::new(NoSource),
            };
            Self {
                sweep,
                placement,
                replicas,
                copies,
                asked,
                before_read,
            }
        }

        /// The lease state's sets, as the driver pushes them.
        fn agree(&self, groups: Vec<(u64, crate::placement::AgreedGroup)>) {
            let mut p = self.placement.write().unwrap();
            p.set_agreed(Some(groups.into_iter().collect()));
        }

        async fn swept(&self) -> super::Swept {
            self.sweep.sweep(&self.placement).await
        }

        fn stamp(&self, group: u64, set: &[&str]) {
            let mut copy = self.replicas.lock().unwrap();
            copy.mark_groups_current(&[(group, ids(set))]);
        }

        /// The set this node's copy of `group` is stamped for: `None` before any
        /// stamp, an empty set once it was cleared.
        fn stamped(&self, group: u64) -> Option<Vec<String>> {
            let copy = self.replicas.lock().unwrap();
            let names = |set: &BTreeSet<NodeId>| set.iter().map(|n| n.0.clone()).collect();
            copy.caught_up_set(group).map(names)
        }

        /// `count` messages of `key` on a peer's copy, from offset 1.
        fn holds(&self, peer: &str, key: &str, count: u64) {
            let mut copy = self.copies[&NodeId(peer.into())].lock().unwrap();
            for offset in 1..=count {
                let append = crate::cluster_log::ReplOp::Append {
                    key: key.to_owned(),
                    offset,
                    seq: offset,
                    record: b"message".to_vec(),
                };
                assert!(copy.apply(3, &append));
            }
        }

        /// Groups by what gossip makes of them: whether its set names this node.
        fn groups(&self, ours: bool) -> impl Iterator<Item = u64> + '_ {
            let node = self.sweep.node.clone();
            (0..crate::placement::NUM_GROUPS).filter(move |group| {
                let p = self.placement.read().unwrap();
                p.group_replica_set(*group).contains(&node) == ours
            })
        }

        /// The keys `peer` was asked to re-commit so far. A request is a frame on
        /// the link, which the peer's task reads in its own time: one more is sent
        /// behind them and waited for.
        async fn asked(&self, peer: &str) -> Vec<String> {
            let mark = format!("mark/{}", self.asked.lock().unwrap().len());
            let transport = &self.sweep.transport;
            transport.request_catch_up(&NodeId(peer.into()), &mark);
            for _ in 0..5_000 {
                let asked = self.asked.lock().unwrap().clone();
                let of_peer = asked.into_iter().filter(|(node, _)| node.0 == peer);
                let keys: Vec<String> = of_peer.map(|(_, key)| key).collect();
                if keys.contains(&mark) {
                    return (keys.into_iter())
                        .filter(|key| !key.starts_with("mark/"))
                        .collect();
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            panic!("{peer} never read the frames on its link");
        }
    }

    /// A group's sets by the lease state: the present set, its holder first.
    fn agreed_set(set: &[&str]) -> crate::placement::AgreedGroup {
        crate::placement::AgreedGroup {
            epoch: 4,
            holder: ids(set).into_iter().next(),
            set: ids(set),
            ..Default::default()
        }
    }

    /// The same while the entry from before the arming stands: its set, and the
    /// members of it that the present set does not hold.
    fn agreed_from_before(set: &[&str], before: &[&str]) -> crate::placement::AgreedGroup {
        let earlier = ids(before)
            .into_iter()
            .filter(|node| !ids(set).contains(node));
        crate::placement::AgreedGroup {
            earlier: earlier.collect(),
            legacy: Some(ids(before)),
            chain: 1,
            ..agreed_set(set)
        }
    }

    fn names(set: &[&str]) -> Vec<String> {
        set.iter().map(|name| (*name).to_owned()).collect()
    }

    /// Under agreed sets a copy is stamped for the set the lease state names for
    /// its group, whatever set gossip forms: the set of the entry from before the
    /// arming while that entry stands, the present set after. The copies of a set
    /// are what a takeover reads, and a stamp for gossip's set says nothing of them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_armed_sweep_earns_the_stamp_for_the_set_the_chain_names() {
        let t = ArmedSweep::start(2, &["b", "c"]);
        let (by_gossip, mut not_by_gossip) = (t.groups(true).next().unwrap(), t.groups(false));
        let (wider, before) = (not_by_gossip.next().unwrap(), not_by_gossip.next().unwrap());
        drop(not_by_gossip);
        t.agree(vec![
            // Gossip names this node, the lease state does not.
            (by_gossip, agreed_set(&["b", "c"])),
            // The lease state names it, gossip does not; and a wider set than gossip's.
            (wider, agreed_set(&["b", "a", "c"])),
            // It is in the set from before the arming and not in the present one.
            (before, agreed_from_before(&["b", "c"], &["c", "a"])),
        ]);
        let swept = t.swept().await;
        assert_eq!((swept.pending, swept.held), (0, 0), "{swept:?}");
        assert_eq!(t.stamped(by_gossip), None, "gossip's set earns nothing");
        assert_eq!(t.stamped(wider), Some(names(&["a", "b", "c"])));
        assert_eq!(
            t.stamped(before),
            Some(names(&["a", "c"])),
            "the set of the entry from before the arming, while it stands"
        );

        // That entry is sealed: the present set is the target, and it does not name
        // this node.
        t.agree(vec![(before, agreed_set(&["b", "c"]))]);
        t.swept().await;
        assert_eq!(t.stamped(before), Some(names(&[])), "custody lapsed");
        // And a group the lease state has no entry for goes by gossip, as before.
        let gossips = t.stamped(by_gossip).expect("stamped by gossip's set");
        assert!(gossips.contains(&"a".to_owned()), "{gossips:?}");
    }

    /// A first stamp waits for every node its own group's sets name, on the
    /// roster or not: the lease leader can have dropped a dead member from the lease
    /// group while the group's chain still names it, and what it holds is history
    /// only the chain remembers. It waits for no other group's nodes, and a copy
    /// that holds a stamp already does not wait at all.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_first_stamp_waits_for_the_nodes_its_own_group_names_and_for_no_other_groups() {
        use crate::placement::AgreedGroup;
        let t = ArmedSweep::start(2, &["b"]);
        // "d" is dead and gone from the lease group: no link, not in gossip, not on
        // the roster. One group's chain still names it.
        let names_dead = || AgreedGroup {
            earlier: ids(&["d"]).into_iter().collect(),
            chain: 1,
            ..agreed_set(&["b", "a"])
        };
        let (waits, free, stamped) = (3, 5, 8);
        t.stamp(stamped, &["a", "d"]);
        t.agree(vec![
            (waits, names_dead()),
            (free, agreed_set(&["b", "a"])),
            (stamped, names_dead()),
        ]);
        let swept = t.swept().await;
        assert_eq!((swept.pending, swept.held), (1, 1), "{swept:?}");
        assert_eq!(
            swept.waits_for,
            Some(super::ViewHold::Silent(ids(&["d"]).into_iter().collect()))
        );
        assert_eq!(t.stamped(waits), None);
        assert_eq!(t.stamped(free), Some(names(&["a", "b"])));
        assert_eq!(
            t.stamped(stamped),
            Some(names(&["a", "b"])),
            "a copy that held a stamp carries the history itself"
        );
    }

    /// The set from before the arming is one of the group's sets: a first stamp
    /// for it waits for its dead member, until the entry is sealed and the chain
    /// names that member no more.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_armed_first_stamp_waits_for_a_dead_member_of_the_set_from_before() {
        let t = ArmedSweep::start(2, &["b"]);
        let group = 3;
        t.agree(vec![(
            group,
            agreed_from_before(&["b", "a"], &["b", "a", "d"]),
        )]);
        let swept = t.swept().await;
        assert_eq!((swept.pending, swept.held), (1, 1), "{swept:?}");
        assert_eq!(
            swept.waits_for,
            Some(super::ViewHold::Silent(ids(&["d"]).into_iter().collect()))
        );
        assert_eq!(t.stamped(group), None);

        t.agree(vec![(group, agreed_set(&["b", "a"]))]);
        let swept = t.swept().await;
        assert_eq!((swept.pending, swept.waits_for), (0, None));
        assert_eq!(t.stamped(group), Some(names(&["a", "b"])));
    }

    /// The stamp a copy holds for the set from before the arming is what lets it
    /// vouch for that entry in a takeover's read. Gossip burying a member of the set
    /// does not shrink it, as it shrinks the stamp of a group without agreed sets:
    /// shrunk, no copy would cover the set, and the entry could be read from all
    /// members only.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stamp_for_the_set_from_before_is_not_shrunk_when_gossip_buries_a_member() {
        use crate::swim::MemberState;
        let t = ArmedSweep::start(3, &["b", "c"]);
        let (agreed, by_gossip) = (3, 5);
        for group in [agreed, by_gossip] {
            t.stamp(group, &["a", "b", "c"]);
        }
        t.agree(vec![(
            agreed,
            agreed_from_before(&["b", "a", "c"], &["b", "a", "c"]),
        )]);
        let c = NodeId("c".into());
        (t.placement.write().unwrap()).observe(&c, MemberState::Dead, "c:7000", None);

        t.swept().await;
        assert_eq!(
            t.stamped(by_gossip),
            Some(names(&["a", "b"])),
            "gossip's set shrank"
        );
        assert_eq!(t.stamped(agreed), Some(names(&["a", "b", "c"])));
    }

    /// A set the lease state cannot name in full is no set a copy can be current
    /// for, and no set this node can tell it has left: its stamp is neither laid nor
    /// cleared. A node that holds a stamp for the group, or that the group's sets
    /// name, waits and says for which groups; one the group has nothing to do with
    /// does not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_group_whose_set_cannot_be_named_is_held_and_keeps_its_stamp() {
        use crate::placement::AgreedGroup;
        let t = ArmedSweep::start(2, &["b"]);
        let unnamed = |set: &[&str]| AgreedGroup {
            unnamed: 1,
            ..agreed_set(set)
        };
        let before_unnamed = AgreedGroup {
            legacy_unnamed: 1,
            ..agreed_from_before(&["b", "a"], &["b", "a"])
        };
        let (stamped, named, before, other) = (3, 5, 8, 13);
        t.stamp(stamped, &["a", "b"]);
        t.agree(vec![
            // Stamped, and not among the members that can be named.
            (stamped, unnamed(&["b"])),
            (named, unnamed(&["b", "a"])),
            (before, before_unnamed),
            (other, unnamed(&["b"])),
        ]);
        let swept = t.swept().await;
        assert_eq!((swept.pending, swept.held), (3, 3), "{swept:?}");
        assert_eq!(
            swept.waits_for,
            Some(super::ViewHold::SetsUnnamed(vec![stamped, named, before]))
        );
        assert_eq!(swept.unnamed_sets, vec![stamped, named, before]);
        assert_eq!(
            t.stamped(stamped),
            Some(names(&["a", "b"])),
            "a good stamp is kept"
        );
        for group in [named, before, other] {
            assert_eq!(t.stamped(group), None, "group {group}");
        }

        // A member that is silent as well is what the hold names; the groups are
        // in the sweep's own line.
        t.agree(vec![
            (stamped, unnamed(&["b"])),
            (
                named,
                AgreedGroup {
                    earlier: ids(&["d"]).into_iter().collect(),
                    ..agreed_set(&["b", "a"])
                },
            ),
        ]);
        let swept = t.swept().await;
        assert_eq!((swept.pending, swept.held), (2, 2), "{swept:?}");
        assert_eq!(
            swept.waits_for,
            Some(super::ViewHold::Silent(ids(&["d"]).into_iter().collect()))
        );
        assert_eq!(swept.unnamed_sets, vec![stamped], "for the warning to name");
    }

    /// A node the lease state's set for a group does not name has left it: the
    /// stamp is cleared, although gossip's set still names the node.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_no_target_names_clears_its_stamp() {
        let t = ArmedSweep::start(2, &["b", "c"]);
        let group = t.groups(true).next().unwrap();
        t.stamp(group, &["a", "b"]);
        t.agree(vec![(group, agreed_set(&["b", "c"]))]);
        let swept = t.swept().await;
        assert_eq!(swept.pending, 0, "{swept:?}");
        assert_eq!(t.stamped(group), Some(names(&[])));
    }

    /// Once the entry from before the arming is gone, a node the group's sets do
    /// not name holds nothing the group needs. What it still lists is rows of an
    /// epoch that is sealed: a key removed since is among them, and no re-commit
    /// brings it. Counted, such a key kept this copy hollow and its group unstamped
    /// for good, with a re-commit asked of the holder at every sweep. While that
    /// entry stands every node's list counts, as before agreed sets.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_key_only_a_node_nothing_names_lists_holds_no_stamp_back() {
        use crate::cluster_log::ReplOp;
        use crate::placement::group_of_key;
        let t = ArmedSweep::start(2, &["b", "x"]);
        let [gone, marked] = MarkOnly::two_keys_of_one_group();
        let group = group_of_key(&gone);
        // "x" left the group's sets and kept its rows. This copy holds nothing of
        // the one key, and a truncation mark below x's rows of the other.
        t.holds("x", &gone, 2);
        t.holds("x", &marked, 5);
        let truncate = ReplOp::Truncate {
            key: marked.clone(),
            up_to: 3,
        };
        assert!(t.replicas.lock().unwrap().apply(3, &truncate));

        // While the entry from before the arming stands, x's rows hold the stamp.
        t.agree(vec![(group, agreed_from_before(&["b", "a"], &["b", "a"]))]);
        let swept = t.swept().await;
        assert_eq!((swept.pending, swept.held), (1, 0), "{swept:?}");
        assert_eq!(t.stamped(group), None);
        let mut asked = t.asked("b").await;
        asked.sort();
        let mut both = vec![gone.clone(), marked.clone()];
        both.sort();
        assert_eq!(asked, both, "the holder is asked for both");

        t.agree(vec![(group, agreed_set(&["b", "a"]))]);
        let swept = t.swept().await;
        assert_eq!((swept.pending, swept.held), (0, 0), "{swept:?}");
        assert_eq!(t.stamped(group), Some(names(&["a", "b"])));
        assert_eq!(t.asked("b").await.len(), 2, "and is asked for nothing more");

        // A key a named member lists counts as ever.
        t.holds("b", &gone, 2);
        t.stamp(group, &[]);
        let swept = t.swept().await;
        assert_eq!((swept.pending, swept.held), (1, 0), "{swept:?}");
        let asked = t.asked("b").await;
        assert_eq!((asked.len(), asked.last()), (3, Some(&gone)));
    }

    /// A node the present set dropped can still be in the set of the entry from
    /// before the arming, which is what its copy is stamped for while that entry
    /// stands. The owner re-commits a key to the present set, so a re-commit asked
    /// by that node reaches everyone but itself: it asks for none. Its copy is
    /// stamped as it stands or not at all.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_member_the_present_set_dropped_asks_for_no_re_commit() {
        use crate::placement::group_of_key;
        let t = ArmedSweep::start(2, &["b", "c"]);
        let [key, _] = MarkOnly::two_keys_of_one_group();
        let group = group_of_key(&key);
        t.holds("b", &key, 2);
        t.agree(vec![(group, agreed_from_before(&["b", "c"], &["b", "a"]))]);
        let swept = t.swept().await;
        // Nor is the group one that is pending: no sweep would change it, and the
        // sweep is not to go on for it.
        assert_eq!((swept.pending, swept.held), (0, 0), "{swept:?}");
        assert_eq!(t.stamped(group), None);
        assert_eq!(t.asked("b").await, Vec::<String>::new());

        // Named by the present set again, it asks.
        t.agree(vec![(group, agreed_from_before(&["b", "a"], &["b", "a"]))]);
        let swept = t.swept().await;
        assert_eq!((swept.pending, swept.held), (1, 0), "{swept:?}");
        assert_eq!(t.asked("b").await, vec![key]);
    }

    /// A node the present set dropped whose copy has no key to heal and one whose
    /// verdict is out, because a member has not said what it holds above this copy's
    /// mark: the answer alone decides the stamp for the set from before the arming,
    /// so the group is pending and held as ever, and asked about again. With the
    /// answer the copy is whole, and stamped.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_member_the_present_set_dropped_still_waits_for_an_answer_that_decides_its_stamp() {
        for answers in [false, true] {
            // The mate holds entries up to this copy's mark and no further.
            let t = MarkOnly::start(3, 0, 3, answers);
            let group = crate::placement::group_of_key(&t.keys[0]);
            let before = agreed_from_before(&["mate"], &["mate", "back"]);
            (t.placement.write().unwrap()).set_agreed(Some(BTreeMap::from([(group, before)])));
            let swept = t.sweep.sweep(&t.placement).await;
            if answers {
                assert_eq!((swept.pending, swept.held), (0, 0), "{swept:?}");
                assert_eq!(t.stamped(), [true; 2]);
            } else {
                assert_eq!((swept.pending, swept.held), (1, 1), "{swept:?}");
                let mate = [NodeId("mate".into())].into();
                assert_eq!(swept.waits_for, Some(super::ViewHold::Silent(mate)));
                assert_eq!(t.stamped(), [false; 2]);
            }
        }
    }

    /// The sweep and the pass for unwanted copies settle on a group without keys
    /// whose set names this node anew: the sweep lays the stamp, the pass leaves it,
    /// and the number that arms the sweep stays where it is. Before, the pass took
    /// the stamp and so armed the sweep, which laid it again, every few seconds for
    /// as long as nothing was written to the group.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_sweep_and_the_pass_settle_on_an_empty_group_that_names_the_node_anew() {
        use super::stamp_targets;
        use crate::custody::{purge, sweep_unwanted, Custody};
        let t = ArmedSweep::start(2, &["b"]);
        assert!(t.replicas.lock().unwrap().fill_fences(|_| 0));
        t.replicas.lock().unwrap().count_rows();
        t.agree(vec![(3, agreed_set(&["b", "a"]))]);
        // The node's lease state: named at 3 and nowhere before, its fence at 0.
        let custody = |group: u64| Custody {
            armed: true,
            high: 3,
            leased: group == 3,
            present: 3,
            legacy: None,
            named_at: if group == 3 { vec![3] } else { Vec::new() },
        };
        for round in 0..3 {
            let swept = t.swept().await;
            assert_eq!(swept.pending, 0, "round {round}: {swept:?}");
            assert_eq!(t.stamped(3), Some(names(&["a", "b"])), "round {round}");
            let number = stamp_targets(&t.placement, &t.sweep);
            assert_eq!(sweep_unwanted(&t.replicas, &custody), Vec::<u64>::new());
            assert_eq!(purge(&t.replicas, &custody, 3, &|| true), 0);
            assert_eq!(t.stamped(3), Some(names(&["a", "b"])), "round {round}");
            assert_eq!(
                stamp_targets(&t.placement, &t.sweep),
                number,
                "round {round}"
            );
        }
    }

    /// The driver's tick of the sweep, under agreed sets and with gossip's view
    /// unchanged throughout. A change of the sets the lease state names brings a
    /// sweep, which earns the stamp for a group gossip does not give this node. And a
    /// holder whose carry is pending is swept for as long as it is, past the sweeps
    /// there are for a copy that does not heal.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_drivers_tick_sweeps_on_a_change_of_the_agreed_sets_and_while_a_carry_is_pending() {
        use super::{
            sweep_tick, SweepSchedule, CATCH_UP_SWEEP_BUDGET, CATCH_UP_SWEEP_EVERY,
            CATCH_UP_SWEEP_HELD_EVERY,
        };
        use crate::placement::group_of_key;
        use std::sync::atomic::Ordering;
        let mut t = ArmedSweep::start(2, &["b", "c"]);
        let source = Carrying::saying(true);
        t.sweep.source = source.clone();
        // Two groups gossip does not give this node, so that no sweep by gossip's
        // sets stamps them, and a key of one of them.
        let theirs: Vec<u64> = t.groups(false).collect();
        let key = (0..100_000)
            .map(|i| format!("q/carried-{i}"))
            .find(|key| theirs.contains(&group_of_key(key)))
            .expect("a key of a group that is not this node's");
        let held = group_of_key(&key);
        let named = (theirs.iter().copied().find(|group| *group != held)).expect("a second");
        let same = basis(&[1, 2, 3], 2, &["a", "b", "c"], 0);
        let mut schedule = SweepSchedule::default();

        // Armed, every group by gossip: the first tick sweeps, and it stands down.
        t.agree(Vec::new());
        for _ in 0..=CATCH_UP_SWEEP_HELD_EVERY {
            sweep_tick(&mut schedule, same.clone(), &t.placement, &t.sweep).await;
        }
        assert_eq!(t.stamped(named), None);

        // The lease state names this node in a group gossip does not.
        t.agree(vec![(named, agreed_set(&["b", "a"]))]);
        for _ in 0..=CATCH_UP_SWEEP_EVERY {
            sweep_tick(&mut schedule, same.clone(), &t.placement, &t.sweep).await;
        }
        assert_eq!(t.stamped(named), Some(names(&["a", "b"])));

        // It holds a group with a hollow key, and its carry is pending.
        t.holds("b", &key, 2);
        t.agree(vec![
            (named, agreed_set(&["b", "a"])),
            (held, agreed_set(&["a", "b"])),
        ]);
        let before = source.polled.load(Ordering::SeqCst);
        for _ in 0..CATCH_UP_SWEEP_BUDGET * CATCH_UP_SWEEP_EVERY + 3 * CATCH_UP_SWEEP_HELD_EVERY {
            sweep_tick(&mut schedule, same.clone(), &t.placement, &t.sweep).await;
        }
        let sweeps = source.polled.load(Ordering::SeqCst) - before;
        assert!(
            sweeps > CATCH_UP_SWEEP_BUDGET as usize + 1,
            "{sweeps} sweeps: it stood down"
        );
        assert_eq!(t.stamped(held), None);
    }

    /// The factor-change driver asks the lease store itself whether the state is
    /// armed, at each call: placement's copy of the sets is a tick behind.
    #[test]
    fn the_drivers_probe_reads_the_lease_store() {
        use crate::lease_raft::LeaseRequest;
        let leases = crate::lease_store::LeaseStore::new();
        let armed = super::armed_probe(&leases);
        assert!(!armed());
        leases.apply(&LeaseRequest::Arm {
            at: 0,
            names: Vec::new(),
            sets: Vec::new(),
        });
        assert!(armed());
    }

    /// A sweep decides on a stamp by what it finds of the copy and writes it at its
    /// end, after it has waited on its peers. A copy that was emptied of the group in
    /// between is not what the sweep found: the stamp is not laid, or an emptied copy
    /// would carry a stamp for its set, and no later sweep would look at it again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stamp_decided_before_a_purge_is_not_laid_after_it() {
        use crate::cluster_log::ReplOp;
        use crate::placement::group_of_key;
        for purged in [true, false] {
            let t = ArmedSweep::start(2, &["b"]);
            // A group the sweep reaches late, with a key whose verdict needs a
            // member's answer: this copy holds a mark of it, the member entries.
            let key = (0..100_000)
                .map(|i| format!("q/late-{i}"))
                .find(|key| group_of_key(key) > 0)
                .expect("a key of a group above 0");
            t.holds("b", &key, 2);
            let mark = ReplOp::Truncate {
                key: key.clone(),
                up_to: 2,
            };
            assert!(t.replicas.lock().unwrap().fill_fences(|_| 0));
            assert!(t.replicas.lock().unwrap().apply(3, &mark));
            t.agree(vec![(0, agreed_set(&["b", "a"]))]);
            if purged {
                // While the member is asked, group 0, which the sweep has decided
                // to stamp, is emptied.
                let copy = t.replicas.clone();
                *t.before_read.lock().unwrap() = Some(Box::new(move || {
                    let _ = copy.lock().unwrap().purge_group(0, 10);
                }));
            }
            let swept = t.swept().await;
            assert_eq!(swept.pending, 0, "{swept:?}");
            assert!(
                t.before_read.lock().unwrap().is_none() || !purged,
                "no read was asked"
            );
            let stamp = if purged {
                None
            } else {
                Some(names(&["a", "b"]))
            };
            assert_eq!(t.stamped(0), stamp, "purged {purged}");
            // The next sweep looks again, and stamps the copy as it is then.
            t.swept().await;
            assert_eq!(t.stamped(0), Some(names(&["a", "b"])));
        }
    }

    /// The number that arms the sweep moves when the copy is emptied of a group: a
    /// node a set names anew is emptied first, stamp and all, and has to be swept to
    /// be filled again, and no change of the sets says when that has happened.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_drivers_number_moves_when_a_copy_is_emptied() {
        use super::stamp_targets;
        let t = ArmedSweep::start(2, &["b"]);
        assert!(t.replicas.lock().unwrap().fill_fences(|_| 0));
        let key = (0..100_000)
            .map(|i| format!("q/k{i}"))
            .find(|key| crate::placement::group_of_key(key) == 3)
            .unwrap();
        let wrote = crate::cluster_log::ReplOp::Append {
            key,
            offset: 1,
            seq: 1,
            record: b"m".to_vec(),
        };
        assert!(t.replicas.lock().unwrap().apply(1, &wrote));
        t.agree(vec![(3, agreed_set(&["b", "a"]))]);
        let before = stamp_targets(&t.placement, &t.sweep);
        assert_eq!(
            stamp_targets(&t.placement, &t.sweep),
            before,
            "it is steady"
        );
        assert_eq!(t.replicas.lock().unwrap().purge_group(3, 10), (1, false));
        let after = stamp_targets(&t.placement, &t.sweep);
        assert!(before.is_some() && after.is_some());
        assert_ne!(after, before);
        // A purge that found nothing to write moves nothing: there is nothing new
        // for a sweep to do.
        assert_eq!(t.replicas.lock().unwrap().purge_group(3, 10), (0, false));
        assert_eq!(stamp_targets(&t.placement, &t.sweep), after);
        // Unarmed there is no number, emptied or not.
        t.placement.write().unwrap().set_agreed(None);
        assert_eq!(stamp_targets(&t.placement, &t.sweep), None);
    }

    /// One tick of the driver's pass for unwanted copies, and the pass it began run
    /// to its end.
    async fn pass_tick(
        pass: &mut super::UnwantedPass,
        armed: bool,
        admission: &Arc<crate::durable_plane::Admission>,
        copy: &Arc<super::Mutex<super::ReplicaState>>,
    ) {
        let ended = |pass: &super::UnwantedPass| {
            (pass.running.as_ref()).is_none_or(tokio::task::JoinHandle::is_finished)
        };
        pass.tick(armed, admission, copy).await;
        for _ in 0..5_000 {
            if ended(pass) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(ended(pass), "the pass did not end");
    }

    /// The driver's check of the copy's key index: none where the copies are not
    /// guarded; where they are, every sixty ticks, and the index goes at the second
    /// check after its last use.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_drivers_check_lets_an_unused_key_index_go() {
        use super::{IndexCheck, Mutex, ReplicaState, INDEX_CHECK_EVERY};
        let key = (0..100_000)
            .map(|i| format!("q/k{i}"))
            .find(|key| crate::placement::group_of_key(key) == 7)
            .unwrap();
        let mut copy = ReplicaState::new();
        let wrote = crate::cluster_log::ReplOp::Append {
            key: key.clone(),
            offset: 1,
            seq: 1,
            record: b"m".to_vec(),
        };
        assert!(copy.apply(1, &wrote));
        assert_eq!(copy.keys_of_group(7), [key]);
        let copy = Arc::new(Mutex::new(copy));
        let stands = || copy.lock().unwrap().has_group_index();
        let mut check = IndexCheck::default();
        // One round of ticks, and the check it began run to its end.
        let round = async |check: &mut IndexCheck, guarded: bool| {
            for _ in 0..INDEX_CHECK_EVERY {
                check.tick(guarded, &copy);
                if let Some(running) = check.running.take() {
                    running.await.unwrap();
                }
            }
        };
        round(&mut check, false).await;
        round(&mut check, false).await;
        assert!(stands(), "the copies are not guarded: nothing checks");
        round(&mut check, true).await;
        assert!(stands(), "the first check clears the mark of the last use");
        round(&mut check, true).await;
        assert!(!stands(), "the second lets the index go");
    }

    /// The driver's pass for the copies this node's lease state no longer wants:
    /// every few ticks while the state is armed and the copies are guarded, and what
    /// it finds is asked of the plane's task. Nothing is read while the state is not
    /// armed, or before the custody is given.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_drivers_pass_asks_for_the_copies_its_lease_state_no_longer_wants() {
        use super::{Mutex, ReplicaState, UnwantedPass, UNWANTED_PASS_EVERY};
        use crate::custody::Custody;
        use crate::durable_plane::Admission;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let key = (0..100_000)
            .map(|i| format!("q/k{i}"))
            .find(|key| crate::placement::group_of_key(key) == 7)
            .unwrap();
        let mut copy = ReplicaState::new();
        assert!(copy.fill_fences(|_| 0));
        copy.count_rows();
        let wrote = crate::cluster_log::ReplOp::Append {
            key,
            offset: 1,
            seq: 1,
            record: b"m".to_vec(),
        };
        assert!(copy.apply(1, &wrote));
        let copy = Arc::new(Mutex::new(copy));
        let admission = Arc::new(Admission::default());
        let mut pass = UnwantedPass::default();
        // No custody yet: nothing runs.
        pass_tick(&mut pass, true, &admission, &copy).await;
        assert!(pass.running.is_none());
        // The node's lease state: group 7 is past epoch 1 and names the node nowhere.
        let asked = Arc::new(AtomicUsize::new(0));
        let count = asked.clone();
        admission.arm_custody(move |group| {
            count.fetch_add(1, Ordering::SeqCst);
            Custody {
                armed: true,
                high: 5,
                leased: group == 7,
                present: 5,
                legacy: None,
                named_at: Vec::new(),
            }
        });
        let passes = || asked.load(Ordering::SeqCst) / 256;
        for _ in 0..2 * UNWANTED_PASS_EVERY {
            pass_tick(&mut pass, false, &admission, &copy).await;
        }
        assert_eq!(passes(), 0, "the state is not armed");

        pass_tick(&mut pass, true, &admission, &copy).await;
        assert_eq!(passes(), 1);
        assert!(admission.purges_waiting().is_empty(), "not looked at yet");
        pass_tick(&mut pass, true, &admission, &copy).await;
        assert_eq!(admission.purges_waiting(), vec![7]);
        // And again every few ticks, no sooner.
        for _ in 2..UNWANTED_PASS_EVERY {
            pass_tick(&mut pass, true, &admission, &copy).await;
        }
        assert_eq!(passes(), 1);
        pass_tick(&mut pass, true, &admission, &copy).await;
        assert_eq!(passes(), 2);
    }

    /// What a holder's own store says of its carry, and what the sweep asked of it.
    struct Carrying {
        pending: bool,
        asked: std::sync::Mutex<Vec<String>>,
        /// How often the sweep asked whether a carry is pending.
        polled: std::sync::atomic::AtomicUsize,
    }

    impl Carrying {
        fn saying(pending: bool) -> Arc<Self> {
            Arc::new(Self {
                pending,
                asked: std::sync::Mutex::new(Vec::new()),
                polled: std::sync::atomic::AtomicUsize::new(0),
            })
        }
    }

    #[async_trait::async_trait]
    impl crate::durable_plane::CatchUpSource for Carrying {
        async fn catch_up_key(&self, key: &str) {
            assert!(!self.pending, "a re-commit of {key} before the carry");
            self.asked.lock().unwrap().push(key.to_owned());
        }
        async fn catch_up_key_to(&self, _key: &str, _target: &NodeId) {}
        fn carry_pending(&self, _group: u64) -> bool {
            self.polled
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.pending
        }
    }

    impl MarkOnly {
        /// Wait until the mate has read every frame sent to it so far: one more is
        /// sent behind them and waited for.
        async fn settled(&self) {
            let mark = format!("mark/{}", self.asked.lock().unwrap().len());
            let transport = &self.sweep.transport;
            transport.request_catch_up(&NodeId("mate".into()), &mark);
            let line = format!("catch up {mark}");
            for _ in 0..5_000 {
                if self.asked.lock().unwrap().contains(&line) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            panic!("the mate never read the frames on its link");
        }

        /// The lease state names `holder` for the two keys' group, over this node
        /// and its mate, and this node's store says `pending` of its carry.
        fn armed(holder: &str, pending: bool) -> (Self, Arc<Carrying>) {
            // Every member answers here: none is waited out, and a deadline of
            // 200 ms would only fail a sweep on a loaded machine.
            let patient = std::time::Duration::from_secs(5);
            let mut t = Self::start_timed(5, 3, 3, true, false, patient);
            let source = Carrying::saying(pending);
            t.sweep.source = source.clone();
            let group = crate::placement::group_of_key(&t.keys[0]);
            let other = if holder == "back" { "mate" } else { "back" };
            let mut p = t.placement.write().unwrap();
            // Gossip takes this node for the owner; the lease state says who is.
            p.set_lease_owners(BTreeMap::from([(group, NodeId("back".into()))]));
            assert_eq!(p.gossip_owner(group), NodeId("back".into()));
            p.set_agreed(Some(BTreeMap::from([(
                group,
                agreed_set(&[holder, other]),
            )])));
            drop(p);
            (t, source)
        }
    }

    /// Without agreed sets there is no carry, and the store is not asked about one:
    /// the owner by gossip heals its hollow keys as it always has.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn without_agreed_sets_no_carry_is_asked_about() {
        struct NoCarry(std::sync::Mutex<Vec<String>>);
        #[async_trait::async_trait]
        impl crate::durable_plane::CatchUpSource for NoCarry {
            async fn catch_up_key(&self, key: &str) {
                self.0.lock().unwrap().push(key.to_owned());
            }
            async fn catch_up_key_to(&self, _key: &str, _target: &NodeId) {}
            fn carry_pending(&self, group: u64) -> bool {
                panic!("asked about a carry of group {group} without agreed sets");
            }
        }
        let mut t = MarkOnly::start(5, 3, 3, true);
        let source = Arc::new(NoCarry(std::sync::Mutex::new(Vec::new())));
        t.sweep.source = source.clone();
        let group = crate::placement::group_of_key(&t.keys[0]);
        let back = NodeId("back".into());
        (t.placement.write().unwrap()).set_lease_owners(BTreeMap::from([(group, back)]));
        let swept = t.sweep.sweep(&t.placement).await;
        assert_eq!((swept.pending, swept.carrying), (1, 0));
        assert_eq!(source.0.lock().unwrap().len(), 2);
    }

    /// What arms the sweep under agreed sets is a number over this node's targets
    /// and over the groups its copy holds a stamp for: a stamp for a set that does
    /// not name the node any more is one the sweep has to clear. A cleared stamp is
    /// no stamp, and without agreed sets there is no number and the copy is not read.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_drivers_number_takes_in_the_groups_this_copy_holds_a_stamp_for() {
        use super::stamp_targets;
        let t = ArmedSweep::start(2, &["b", "c"]);
        t.stamp(5, &["a", "b"]);
        assert_eq!(stamp_targets(&t.placement, &t.sweep), None);

        t.agree(vec![
            (3, agreed_set(&["b", "a"])),
            (5, agreed_set(&["b", "c"])),
        ]);
        let stamped = stamp_targets(&t.placement, &t.sweep);
        assert!(stamped.is_some());
        t.stamp(5, &[]);
        let cleared = stamp_targets(&t.placement, &t.sweep);
        assert!(cleared.is_some());
        assert_ne!(cleared, stamped, "a stamp to clear is something to do");
        // A stamp for a group that is a target already changes nothing.
        t.stamp(3, &["a", "b"]);
        assert_eq!(stamp_targets(&t.placement, &t.sweep), cleared);
    }

    /// The node asked to re-commit a hollow key is the lease state's holder. What
    /// gossip takes for the owner may hold no lease, and its store refuses.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_armed_sweep_asks_the_lease_holder() {
        // The source fails the test if this node is asked.
        let (t, source) = MarkOnly::armed("mate", true);
        let swept = t.sweep.sweep(&t.placement).await;
        assert_eq!((swept.pending, swept.held, swept.carrying), (1, 0, 0));
        t.settled().await;
        assert_eq!(t.asked("catch up"), [1, 1]);
        assert!(source.asked.lock().unwrap().is_empty());
    }

    /// A holder that still has the group's entries to carry asks its store for no
    /// re-commit of the group's hollow keys: the carry brings them. The group is
    /// pending, and the sweep goes on for as long as the carry is: it is not a copy
    /// that will not heal by asking again, so it does not stand down after the
    /// sweeps there are for those. Nor is it a wait to warn of.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_holder_with_hollow_keys_waits_while_its_carry_is_pending_and_does_not_stand_down() {
        use super::{SweepSchedule, CATCH_UP_SWEEP_BUDGET, CATCH_UP_SWEEP_HELD_EVERY};
        let (t, _source) = MarkOnly::armed("back", true);
        let same = basis(&[1, 2], 2, &["back", "mate"], 0);
        let mut schedule = SweepSchedule::default();
        let (mut sweeps, mut warned) = (0, false);
        let ticks = CATCH_UP_SWEEP_BUDGET * CATCH_UP_SWEEP_HELD_EVERY;
        for _ in 0..ticks {
            if !schedule.due(same.clone(), BTreeSet::new(), Some(1)) {
                continue;
            }
            let swept = t.sweep.sweep(&t.placement).await;
            assert_eq!((swept.pending, swept.held, swept.carrying), (1, 0, 1));
            assert_eq!(swept.waits_for, None);
            warned |= schedule.record(&swept);
            sweeps += 1;
        }
        assert!(
            sweeps > CATCH_UP_SWEEP_BUDGET + 1,
            "{sweeps} sweeps: it stood down"
        );
        assert!(!warned);
        t.settled().await;
        assert_eq!(t.asked("catch up"), [0, 0]);
        assert_eq!(t.stamped(), [false; 2]);
    }

    /// Once the carry is through, the keys still hollow are healed as before: the
    /// holder's own store re-commits them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_holder_whose_carry_is_done_heals_as_before() {
        let (t, source) = MarkOnly::armed("back", false);
        let swept = t.sweep.sweep(&t.placement).await;
        assert_eq!((swept.pending, swept.held, swept.carrying), (1, 0, 0));
        let mut asked = source.asked.lock().unwrap().clone();
        asked.sort();
        let mut keys = t.keys.to_vec();
        keys.sort();
        assert_eq!(asked, keys);
        t.settled().await;
        assert_eq!(t.asked("catch up"), [0, 0]);
    }

    /// A copy that holds only a truncation mark for a queue is hollow while a member
    /// holds an entry above the mark. A node that comes back with an empty store is
    /// sent what the owner writes from then on, and a subscriber's acknowledgement is
    /// among it: the copy then holds the mark and none of the messages behind it.
    /// Stamped as it is, it would vouch for the queue, and a recovery that reads it
    /// would serve the queue without them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_copy_with_only_a_mark_is_hollow_while_a_member_holds_entries_above_it() {
        use crate::cluster_log::ReplOp;
        // The mate holds 4 and 5 above its mark of 3; this copy holds the mark.
        let t = MarkOnly::start(5, 3, 3, true);
        assert!(t.sweep.sweep(&t.placement).await.pending > 0);
        assert_eq!(
            t.stamped(),
            [false; 2],
            "the copy holds none of the messages"
        );
        t.settled().await;
        assert_eq!(t.asked("catch up"), [1, 1]);
        let groups = t
            .keys
            .each_ref()
            .map(|key| crate::placement::group_of_key(key));
        let other = (0..crate::placement::NUM_GROUPS)
            .find(|g| !groups.contains(g))
            .expect("a third group");
        let elsewhere = t.replicas.lock().unwrap().caught_up_set(other).cloned();
        assert!(elsewhere.is_some(), "a group with no such key is stamped");

        // The owner's re-commit arrives: the copy holds what the mate holds.
        for key in &t.keys {
            for offset in 4..=5 {
                let append = ReplOp::Append {
                    key: key.clone(),
                    offset,
                    seq: offset,
                    record: b"message".to_vec(),
                };
                assert!(t.replicas.lock().unwrap().apply(3, &append));
            }
        }
        assert_eq!(t.sweep.sweep(&t.placement).await.pending, 0);
        assert_eq!(t.stamped(), [true; 2]);
        // A key the copy holds entries of is not asked about.
        assert_eq!(t.asked("read"), [1, 1]);
    }

    /// What a member still holds at or below this copy's mark is what the member has
    /// not dropped yet, and holds no stamp back: a truncation is sent once, and a
    /// member that missed it lists the key until the next one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_members_entries_below_this_copys_mark_hold_no_stamp_back() {
        // The mate holds 1..3 and has dropped nothing; this copy's mark is 3.
        let t = MarkOnly::start(3, 0, 3, true);
        assert_eq!(t.sweep.sweep(&t.placement).await.pending, 0);
        assert_eq!(t.stamped(), [true; 2]);
        assert_eq!(t.asked("read"), [1, 1], "the member is asked once a key");
        t.settled().await;
        assert_eq!(t.asked("catch up"), [0, 0]);
    }

    /// A member that listed the key and does not say what it holds above the mark
    /// leaves the key's verdict out: the copy is not stamped on a guess, and the owner
    /// is not asked to re-commit on one either. The sweep waits for the member, as it
    /// waits for one that does not answer key discovery, and says which. The member is
    /// asked about the keys that are asked about together and no more in that sweep,
    /// since its answer is out for every key and each wait is as long as the first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_member_that_does_not_say_what_it_holds_above_the_mark_holds_the_stamp() {
        let t = MarkOnly::start(3, 0, 3, false);
        let swept = t.sweep.sweep(&t.placement).await;
        let groups: BTreeSet<_> = t
            .keys
            .iter()
            .map(|key| crate::placement::group_of_key(key))
            .collect();
        assert_eq!((swept.pending, swept.held), (groups.len(), groups.len()));
        let mate = [NodeId("mate".into())].into_iter().collect();
        assert_eq!(swept.waits_for, Some(super::ViewHold::Silent(mate)));
        assert_eq!(t.stamped(), [false; 2]);
        // Both keys are asked about together, and neither again.
        assert_eq!(t.asked("read"), [1, 1]);
        t.settled().await;
        assert_eq!(t.asked("catch up"), [0, 0]);
    }

    /// One member's "nothing above the mark" does not end another's silence: the
    /// member that has not said may be the one that holds the entries. Here the member
    /// asked first does not say, and the one asked after it holds nothing above.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_member_that_holds_nothing_above_does_not_answer_for_one_that_did_not_say() {
        let t = MarkOnly::start_with(3, 0, 3, true, true);
        let swept = t.sweep.sweep(&t.placement).await;
        assert!(
            swept.pending > 0 && swept.held == swept.pending,
            "{swept:?}"
        );
        let also = [NodeId("also".into())].into_iter().collect();
        assert_eq!(swept.waits_for, Some(super::ViewHold::Silent(also)));
        assert_eq!(t.stamped(), [false; 2]);
        // The mate was asked, about each key, and said it holds nothing above.
        assert_eq!(t.asked("read"), [1, 1]);
        t.settled().await;
        assert_eq!(t.asked("catch up"), [0, 0]);
    }

    /// A group with a key to heal and a key whose verdict is out waits for both. It
    /// counts as waiting for a member's answer, so the sweep names the member and does
    /// not spend a healing round on it; and the key that is known hollow is healed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_group_with_a_key_to_heal_and_a_verdict_that_is_out_waits_for_the_member() {
        use crate::cluster_log::ReplOp;
        // The third member says nothing of either key. Of the first, the mate holds
        // an entry above the mark; of the second, nothing above.
        let t = MarkOnly::start_with(3, 0, 3, true, true);
        let above = ReplOp::Append {
            key: t.keys[0].clone(),
            offset: 4,
            seq: 4,
            record: b"message".to_vec(),
        };
        assert!(t.mate.lock().unwrap().apply(3, &above));
        let swept = t.sweep.sweep(&t.placement).await;
        assert_eq!((swept.pending, swept.held), (1, 1), "{swept:?}");
        let also = [NodeId("also".into())].into_iter().collect();
        assert_eq!(swept.waits_for, Some(super::ViewHold::Silent(also)));
        t.settled().await;
        assert_eq!(t.asked("catch up"), [1, 0]);
        assert_eq!(t.stamped(), [false; 2]);
    }

    /// One sweep of a node that holds a mark and no entry for each of a hundred
    /// queues of one group, while its mate holds entries of each, none above the
    /// mark. With `answers`, the mate answers no question until as many are with it
    /// as the sweep asks at a time, then those, and every later one at once, and is
    /// waited for thirty seconds if it were not to. Without, it answers none, and is
    /// waited for half a second. Gives what the sweep came
    /// to, how many questions the mate was sent, and whether the group is stamped.
    async fn a_hundred_marked_keys(answers: bool) -> (super::Swept, usize, bool) {
        use crate::cluster_log::{ReplOp, ReplicaState};
        use crate::peer::PeerMessage;
        use crate::repl_net::PeerReplicaTransport;
        use crate::swim::MemberState;
        use std::sync::Mutex;
        use tokio::sync::mpsc;

        let (back, mate) = (NodeId("back".into()), NodeId("mate".into()));
        let mut p = Placement::new(back.clone(), 2);
        p.observe(&mate, MemberState::Alive, "mate:7000", None);
        p.set_durable_roster([&back, &mate].into_iter().cloned().collect(), 0);
        let placement = Arc::new(RwLock::new(p));
        let group = crate::placement::group_of_key("q/drained-0");
        let keys: Vec<String> = (0..1_000_000)
            .map(|i| format!("q/drained-{i}"))
            .filter(|key| crate::placement::group_of_key(key) == group)
            .take(100)
            .collect();
        assert_eq!(keys.len(), 100, "a hundred keys of one group");
        let mate_state = Arc::new(Mutex::new(ReplicaState::new()));
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        for key in &keys {
            // The mate holds 1..3 and has dropped nothing; this copy's mark is 3.
            for offset in 1..=3 {
                let append = ReplOp::Append {
                    key: key.clone(),
                    offset,
                    seq: offset,
                    record: b"message".to_vec(),
                };
                assert!(mate_state.lock().unwrap().apply(3, &append));
            }
            let truncate = ReplOp::Truncate {
                key: key.clone(),
                up_to: 3,
            };
            assert!(replicas.lock().unwrap().apply(3, &truncate));
        }

        // A mate that answers is not waited out: a short wait would only fail the
        // sweep on a loaded machine.
        let timeout = std::time::Duration::from_millis(if answers { 30_000 } else { 500 });
        let transport = Arc::new(PeerReplicaTransport::with_timeout(timeout));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (served_tx, served_rx) = mpsc::unbounded_channel();
        transport.register(mate, tx);
        serve_replica(
            transport.clone(),
            mate_state.clone(),
            served_rx,
            placement.clone(),
        );
        let asked = Arc::new(Mutex::new(0_usize));
        let (links, questions) = (transport.clone(), asked.clone());
        tokio::spawn(async move {
            let (mut held, mut answering) = (Vec::new(), false);
            while let Some(msg) = rx.recv().await {
                match msg {
                    PeerMessage::ReplicaKeys { req_id } => {
                        links.complete_keys(req_id, mate_state.lock().unwrap().keys());
                    }
                    read @ PeerMessage::ReplicaRead { .. } if !answering => {
                        *questions.lock().unwrap() += 1;
                        held.push(read);
                        if answers && held.len() == super::ASK_AT_ONCE {
                            answering = true;
                            for read in held.drain(..) {
                                let _ = served_tx.send(read);
                            }
                        }
                    }
                    msg => {
                        if matches!(msg, PeerMessage::ReplicaRead { .. }) {
                            *questions.lock().unwrap() += 1;
                        }
                        let _ = served_tx.send(msg);
                    }
                }
            }
        });
        let sweep = super::CatchUp {
            node: back,
            transport,
            replicas: replicas.clone(),
            source: Arc::new(NoSource),
        };
        let swept = sweep.sweep(&placement).await;
        let copy = replicas.lock().unwrap();
        let stamped = copy.caught_up_set(group).is_some_and(|set| !set.is_empty());
        let asked = *asked.lock().unwrap();
        (swept, asked, stamped)
    }

    /// The sweep asks a member about many keys at a time. The mate answers no
    /// question until as many are with it as the sweep asks at a time. Asked one
    /// after another, the first question would wait out its time, the mate would
    /// count as a member that does not answer, and the group would not be stamped.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_sweep_asks_a_member_about_many_keys_at_a_time() {
        let (swept, asked, stamped) = a_hundred_marked_keys(true).await;
        assert_eq!((swept.pending, swept.held), (0, 0), "{swept:?}");
        assert_eq!(asked, 100, "once a key");
        assert!(stamped, "the group was not stamped");
    }

    /// A member that does not say what it holds above a mark is asked about the
    /// keys that are with it at that time, and about no key after them: its answer
    /// is out for every key, and the questions asked together wait together. So a
    /// member that answers nothing costs a sweep one wait, however many keys there
    /// are.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_member_that_does_not_answer_is_asked_about_no_key_after_the_first_ones() {
        let began = std::time::Instant::now();
        let (swept, asked, stamped) = a_hundred_marked_keys(false).await;
        assert_eq!((swept.pending, swept.held), (1, 1), "{swept:?}");
        let mate = [NodeId("mate".into())].into_iter().collect();
        assert_eq!(swept.waits_for, Some(super::ViewHold::Silent(mate)));
        assert_eq!(asked, super::ASK_AT_ONCE, "the keys asked about together");
        assert!(!stamped, "stamped on a guess");
        // One wait of half a second for the questions asked together, and none
        // after: a wait for each key would be fifty seconds.
        let took = began.elapsed();
        assert!(took < std::time::Duration::from_secs(10), "{took:?}");
    }

    fn basis(members: &[u64], replicas: u8, named: &[&str], unnamed: usize) -> super::SweepBasis {
        super::SweepBasis {
            members: members.iter().copied().collect(),
            replicas,
            roster: (ids(named).into_iter().collect(), unnamed),
            barred: false,
        }
    }

    /// The sweep is armed on the first tick and by every change to what its
    /// verdicts rest on: gossip's members, the replication factor, and the lease
    /// group's committed membership as this node can name it. The last matters
    /// because the sweep holds its stamps on the roster (#1218), and what ends
    /// that wait can be the lease log alone, on a tick where no member came or
    /// went in this node's own view.
    #[test]
    fn the_sweep_is_armed_by_every_change_to_what_its_verdicts_rest_on() {
        let mut schedule = super::SweepSchedule::default();
        let linked = BTreeSet::new;
        let first = basis(&[1, 2], 2, &["a"], 1);
        assert!(
            schedule.due(first.clone(), linked(), None),
            "the first tick arms"
        );
        assert!(
            !schedule.swept(0, false),
            "a clean sweep ends the arming quietly"
        );
        assert!(
            !schedule.due(first.clone(), linked(), None),
            "nothing changed, nothing to do"
        );

        let changes = [
            (
                "a member joined gossip's view",
                basis(&[1, 2, 3], 2, &["a"], 1),
            ),
            (
                "the replication factor changed",
                basis(&[1, 2, 3], 3, &["a"], 1),
            ),
            (
                "the roster names a member it could not",
                basis(&[1, 2, 3], 3, &["a", "b"], 0),
            ),
            (
                "the lease group admitted a member",
                basis(&[1, 2, 3], 3, &["a", "b", "c"], 0),
            ),
            (
                "the lease leader dropped a member",
                basis(&[1, 2, 3], 3, &["a", "c"], 0),
            ),
            (
                "the store came up behind its barrier",
                super::SweepBasis {
                    barred: true,
                    ..basis(&[1, 2, 3], 3, &["a", "c"], 0)
                },
            ),
            (
                // What the sweeps asked for while it was up came to nothing.
                "the barrier lifted",
                basis(&[1, 2, 3], 3, &["a", "c"], 0),
            ),
        ];
        for (what, next) in changes {
            assert!(
                schedule.due(next.clone(), linked(), None),
                "{what}: the sweep runs on that tick"
            );
            assert!(!schedule.swept(0, false));
            assert!(
                !schedule.due(next, linked(), None),
                "{what}: and once is enough when it is clean"
            );
        }
    }

    /// A sweep waits for every member's answer, and a member can only answer over
    /// a link. A budget spent waiting for one used to be spent for good: the link
    /// coming up changes nothing the sweep is armed on, so the groups stayed
    /// unstamped (and durable operations on them refused) until the next membership
    /// event. A sweep that left groups waiting now gets a new budget when a link
    /// comes up, at the cadence already running. A link going down ends no wait,
    /// and a clean sweep has nothing a new link could answer for: neither arms.
    #[test]
    fn a_link_coming_up_rearms_a_sweep_that_left_groups_waiting() {
        use super::{SweepSchedule, CATCH_UP_SWEEP_BUDGET, CATCH_UP_SWEEP_EVERY};
        let same = basis(&[1, 2, 3], 2, &["a", "b", "c"], 0);
        let links = |names: &[&str]| ids(names).into_iter().collect::<BTreeSet<_>>();
        let every = CATCH_UP_SWEEP_EVERY as usize;

        // Spend the budget on a copy that does not heal, with `c` unlinked.
        let mut schedule = SweepSchedule::default();
        assert!(schedule.due(same.clone(), links(&["b"]), None));
        for _ in 1..CATCH_UP_SWEEP_BUDGET {
            assert!(!schedule.swept(1, false));
            let next = (0..=every).position(|_| schedule.due(same.clone(), links(&["b"]), None));
            assert_eq!(next, Some(every));
        }
        assert!(!schedule.swept(1, false));
        for _ in 0..3 * every {
            assert!(
                !schedule.due(same.clone(), links(&["b"]), None),
                "stood down"
            );
        }

        // `b`'s link drops: nothing a sweep could learn from.
        for _ in 0..3 * every {
            assert!(
                !schedule.due(same.clone(), links(&[]), None),
                "a lost link arms nothing"
            );
        }
        // `c`'s link comes up: the next sweep runs within the usual spacing, and
        // the budget is whole again.
        let next = (0..=every).position(|_| schedule.due(same.clone(), links(&["c"]), None));
        assert_eq!(
            next,
            Some(every),
            "armed, and the spacing between sweeps kept"
        );
        for _ in 1..CATCH_UP_SWEEP_BUDGET {
            assert!(!schedule.swept(1, false));
            let next = (0..=every).position(|_| schedule.due(same.clone(), links(&["c"]), None));
            assert_eq!(next, Some(every));
        }
        assert!(!schedule.swept(1, false));
        for _ in 0..3 * every {
            let due = schedule.due(same.clone(), links(&["c"]), None);
            assert!(!due, "a whole budget, spent again");
        }

        // Clean: `c` answered and nothing is left waiting. A link that comes up
        // after that has nothing to answer for.
        let mut schedule = SweepSchedule::default();
        assert!(schedule.due(same.clone(), links(&["b"]), None));
        assert!(!schedule.swept(0, false));
        for _ in 0..3 * every {
            assert!(
                !schedule.due(same.clone(), links(&["b", "c"]), None),
                "nothing pending: a new link arms nothing"
            );
        }
    }

    /// An armed sweep that leaves groups pending runs again every
    /// `CATCH_UP_SWEEP_EVERY` ticks, `CATCH_UP_SWEEP_BUDGET` times in all when what is
    /// left is copies to heal. It then stands down, quietly, until its basis changes,
    /// and a change gives it a whole budget again.
    #[test]
    fn an_armed_sweep_repeats_until_clean_or_out_of_budget() {
        use super::{SweepSchedule, CATCH_UP_SWEEP_BUDGET, CATCH_UP_SWEEP_EVERY};
        let mut schedule = SweepSchedule::default();
        let same = basis(&[1, 2], 2, &["a", "b"], 0);

        assert!(schedule.due(same.clone(), BTreeSet::new(), None));
        for sweep in 1..CATCH_UP_SWEEP_BUDGET {
            assert!(!schedule.swept(1, false), "sweep {sweep} leaves budget");
            for tick in 0..CATCH_UP_SWEEP_EVERY {
                assert!(
                    !schedule.due(same.clone(), BTreeSet::new(), None),
                    "sweep {sweep}, tick {tick}: waiting"
                );
            }
            assert!(
                schedule.due(same.clone(), BTreeSet::new(), None),
                "the next sweep is due"
            );
        }
        assert!(
            !schedule.swept(1, false),
            "the last sweep, and no wait to report"
        );
        for _ in 0..3 * CATCH_UP_SWEEP_EVERY {
            assert!(
                !schedule.due(same.clone(), BTreeSet::new(), None),
                "stood down"
            );
        }

        // A change re-arms it with a whole budget; a clean sweep ends that early.
        let changed = basis(&[1, 2], 2, &["a"], 0);
        assert!(schedule.due(changed.clone(), BTreeSet::new(), None));
        assert!(!schedule.swept(1, false));
        for _ in 0..CATCH_UP_SWEEP_EVERY {
            assert!(!schedule.due(changed.clone(), BTreeSet::new(), None));
        }
        assert!(schedule.due(changed.clone(), BTreeSet::new(), None));
        assert!(!schedule.swept(0, false));
        for _ in 0..3 * CATCH_UP_SWEEP_EVERY {
            assert!(
                !schedule.due(changed.clone(), BTreeSet::new(), None),
                "clean: nothing left to sweep"
            );
        }
    }

    /// A sweep whose groups wait for a member's answer does not stand down: the member
    /// can be linked and answer again without a change in anything the sweep is armed
    /// on, and the groups stayed unstamped until some unrelated membership event.
    /// After a budget of sweeps it says so, once, and goes on at the slow cadence for
    /// as long as the wait lasts. The wait has not used up what is there for copies to
    /// heal: when it ends that starts whole, at the usual cadence, and then does stand
    /// down.
    #[test]
    fn a_held_sweep_goes_on_past_its_budget_and_says_so_once() {
        use super::{
            SweepSchedule, CATCH_UP_SWEEP_BUDGET, CATCH_UP_SWEEP_EVERY, CATCH_UP_SWEEP_HELD_EVERY,
        };
        let same = basis(&[1, 2], 2, &["a", "b"], 0);
        let (every, slow) = (
            CATCH_UP_SWEEP_EVERY as usize,
            CATCH_UP_SWEEP_HELD_EVERY as usize,
        );
        let next = |schedule: &mut SweepSchedule| {
            (0..=2 * slow).position(|_| schedule.due(same.clone(), BTreeSet::new(), None))
        };

        let mut schedule = SweepSchedule::default();
        assert_eq!(next(&mut schedule), Some(0));
        for _ in 1..CATCH_UP_SWEEP_BUDGET {
            assert!(!schedule.swept(1, true));
            assert_eq!(next(&mut schedule), Some(every));
        }
        assert!(schedule.swept(1, true), "the budget is spent: it says so");
        for _ in 0..3 * CATCH_UP_SWEEP_BUDGET {
            assert_eq!(next(&mut schedule), Some(slow), "and goes on asking");
            assert!(!schedule.swept(1, true), "once is enough");
        }

        // The member answered, and copies are left to heal.
        assert_eq!(next(&mut schedule), Some(slow));
        for _ in 1..CATCH_UP_SWEEP_BUDGET {
            assert!(!schedule.swept(1, false));
            assert_eq!(next(&mut schedule), Some(every));
        }
        assert!(!schedule.swept(1, false));
        assert_eq!(next(&mut schedule), None, "nothing to wait for: stood down");
    }

    /// A sweep that stood down with nothing pending, and its basis.
    fn stood_down(same: &super::SweepBasis, targets: Option<u64>) -> super::SweepSchedule {
        let mut schedule = super::SweepSchedule::default();
        assert!(schedule.due(same.clone(), BTreeSet::new(), targets));
        assert!(!schedule.swept(0, false));
        let slow = super::CATCH_UP_SWEEP_HELD_EVERY;
        assert!(!(0..=slow).any(|_| schedule.due(same.clone(), BTreeSet::new(), targets)));
        schedule
    }

    /// Under agreed sets the sweep is armed by a change of what this node's copies
    /// are stamped for, and by no other change of the sets: one in a group that does
    /// not name this node, and that it holds no stamp for, leaves the digest as it
    /// was, and arms nothing. The arming itself, which gives the state a digest, does.
    #[test]
    fn a_change_in_a_group_that_does_not_name_this_node_arms_nothing() {
        use crate::placement::AgreedGroup;
        let node = |name: &str| NodeId(name.into());
        let group = |set: &[&str]| AgreedGroup {
            epoch: 4,
            holder: set.first().map(|name| node(name)),
            set: set.iter().map(|name| node(name)).collect(),
            ..AgreedGroup::default()
        };
        let mut p = Placement::new(node("a"), DEFAULT_REPLICAS);
        let stamped = BTreeSet::new();
        let mut digest = |ours: &[&str], other: &[&str]| {
            p.set_agreed(Some(BTreeMap::from([(7, group(ours)), (9, group(other))])));
            p.stamp_digest(&stamped)
        };
        let same = basis(&[1, 2], 2, &["a", "b"], 0);
        let every = super::CATCH_UP_SWEEP_EVERY as usize;
        let first = digest(&["a", "b"], &["c", "d"]);
        assert!(first.is_some());

        // Armed at this digest already, and stood down.
        let mut schedule = stood_down(&same, first);
        let elsewhere = digest(&["a", "b"], &["d", "e"]);
        assert_eq!(
            elsewhere, first,
            "another group's set moved this node's digest"
        );
        let due = |schedule: &mut super::SweepSchedule, targets| {
            (0..=2 * every).position(|_| schedule.due(same.clone(), BTreeSet::new(), targets))
        };
        assert_eq!(due(&mut schedule, elsewhere), None);
        // This node's own group: a sweep, at the usual spacing.
        let ours = digest(&["a", "c"], &["d", "e"]);
        assert_ne!(ours, first);
        assert_eq!(due(&mut schedule, ours), Some(every));

        // The arming gives a state that had none a digest: a sweep.
        let mut schedule = stood_down(&same, None);
        assert_eq!(due(&mut schedule, first), Some(every));
        // And the disarming takes it away again: one more.
        assert!(!schedule.swept(0, false));
        assert_eq!(due(&mut schedule, None), Some(every));
    }

    /// Changes of the targets are spaced: ten of them in ten ticks give one sweep,
    /// at the usual spacing after the first, and not one each. The lease leader moves
    /// many groups in a row, and a sweep makes every member list its keys.
    #[test]
    fn ten_changes_in_ten_ticks_give_one_sweep() {
        let same = basis(&[1, 2], 2, &["a", "b"], 0);
        let every = u64::from(super::CATCH_UP_SWEEP_EVERY);
        let mut schedule = stood_down(&same, Some(0));
        let mut sweeps = Vec::new();
        for tick in 1..=10u64 {
            if schedule.due(same.clone(), BTreeSet::new(), Some(tick)) {
                sweeps.push(tick);
                assert!(!schedule.swept(1, false));
            }
        }
        // The first change at tick 1 brings a sweep `every` ticks later; the changes
        // after it, the one of that tick included, bring the next no sooner than
        // `every` ticks after that.
        assert_eq!(sweeps, [1 + every]);
        let next = (11..=30u64).find(|_| schedule.due(same.clone(), BTreeSet::new(), Some(10)));
        assert_eq!(
            next,
            Some(sweeps[0] + every + 1),
            "the spacing after a sweep"
        );
    }

    /// A change of the targets renews the sweeps there are for copies to heal, and
    /// not the ones for a wait. A sweep that has waited out its budget and gone to
    /// the slow cadence is brought forward once by the change, says nothing a second
    /// time, and is slow again while the wait lasts.
    #[test]
    fn a_change_of_targets_does_not_renew_the_wait_budget() {
        use super::{CATCH_UP_SWEEP_BUDGET, CATCH_UP_SWEEP_EVERY, CATCH_UP_SWEEP_HELD_EVERY};
        let same = basis(&[1, 2], 2, &["a", "b"], 0);
        let (every, slow) = (
            CATCH_UP_SWEEP_EVERY as usize,
            CATCH_UP_SWEEP_HELD_EVERY as usize,
        );
        let next = |schedule: &mut super::SweepSchedule, targets: u64| {
            (0..=2 * slow).position(|_| schedule.due(same.clone(), BTreeSet::new(), Some(targets)))
        };
        let mut schedule = super::SweepSchedule::default();
        assert_eq!(next(&mut schedule, 1), Some(0));
        for _ in 1..CATCH_UP_SWEEP_BUDGET {
            assert!(!schedule.swept(1, true));
            assert_eq!(next(&mut schedule, 1), Some(every));
        }
        assert!(
            schedule.swept(1, true),
            "the wait's budget is spent: it says so"
        );
        assert_eq!(next(&mut schedule, 1), Some(slow));
        assert!(!schedule.swept(1, true));

        // The targets change: the next sweep comes within the usual spacing.
        assert_eq!(next(&mut schedule, 2), Some(every));
        assert!(!schedule.swept(1, true), "it said so once already");
        assert_eq!(
            next(&mut schedule, 2),
            Some(slow),
            "and the wait is slow again"
        );

        // What it renewed is the budget for copies to heal: spent to one before,
        // whole after.
        let mut schedule = super::SweepSchedule::default();
        assert_eq!(next(&mut schedule, 1), Some(0));
        for _ in 2..CATCH_UP_SWEEP_BUDGET {
            assert!(!schedule.swept(1, false));
            assert_eq!(next(&mut schedule, 1), Some(every));
        }
        assert!(!schedule.swept(1, false));
        assert_eq!(next(&mut schedule, 2), Some(every));
        for _ in 1..CATCH_UP_SWEEP_BUDGET {
            assert!(!schedule.swept(1, false));
            assert_eq!(
                next(&mut schedule, 2),
                Some(every),
                "the budget was not renewed"
            );
        }
        assert!(!schedule.swept(1, false));
        assert_eq!(next(&mut schedule, 2), None, "stood down");
    }

    /// A schedule that stood down has no wait under way. A change of the targets
    /// then begins a whole arming: the wait the new sets bring is asked about at the
    /// usual spacing and warned of, although the arming before had used its waits up
    /// and said so.
    #[test]
    fn a_change_of_targets_after_the_sweep_stood_down_is_a_whole_arming() {
        use super::{CATCH_UP_SWEEP_BUDGET, CATCH_UP_SWEEP_EVERY, CATCH_UP_SWEEP_HELD_EVERY};
        let same = basis(&[1, 2], 2, &["a", "b"], 0);
        let (every, slow) = (
            CATCH_UP_SWEEP_EVERY as usize,
            CATCH_UP_SWEEP_HELD_EVERY as usize,
        );
        let next = |schedule: &mut super::SweepSchedule, targets: u64| {
            (0..=2 * slow).position(|_| schedule.due(same.clone(), BTreeSet::new(), Some(targets)))
        };
        let mut schedule = super::SweepSchedule::default();
        assert_eq!(next(&mut schedule, 1), Some(0));
        for _ in 1..CATCH_UP_SWEEP_BUDGET {
            assert!(!schedule.swept(1, true));
            assert_eq!(next(&mut schedule, 1), Some(every));
        }
        assert!(schedule.swept(1, true), "the first arming's wait: said");
        // The member answers: a clean sweep, and the schedule stands down.
        assert_eq!(next(&mut schedule, 1), Some(slow));
        assert!(!schedule.swept(0, false));
        assert_eq!(next(&mut schedule, 1), None);

        // New sets, which bring a wait of their own.
        assert_eq!(next(&mut schedule, 2), Some(every));
        for _ in 1..CATCH_UP_SWEEP_BUDGET {
            assert!(!schedule.swept(1, true));
            assert_eq!(next(&mut schedule, 2), Some(every), "at the usual spacing");
        }
        assert!(schedule.swept(1, true), "and warned of");
        assert_eq!(next(&mut schedule, 2), Some(slow));
    }

    /// A sweep whose groups wait only for this node's own carry slows as a held one
    /// does, and says nothing. The one warning of the arming is left for a wait there
    /// is: a member that goes silent afterwards is warned of at the first sweep that
    /// waits for it, and once.
    #[test]
    fn waiting_for_the_carry_leaves_the_one_warning_for_a_wait_there_is() {
        use super::{
            Swept, CATCH_UP_SWEEP_BUDGET, CATCH_UP_SWEEP_EVERY, CATCH_UP_SWEEP_HELD_EVERY,
        };
        let same = basis(&[1, 2], 2, &["a", "b"], 0);
        let (every, slow) = (
            CATCH_UP_SWEEP_EVERY as usize,
            CATCH_UP_SWEEP_HELD_EVERY as usize,
        );
        let next = |schedule: &mut super::SweepSchedule| {
            (0..=2 * slow).position(|_| schedule.due(same.clone(), BTreeSet::new(), Some(1)))
        };
        let carrying = Swept {
            pending: 1,
            held: 0,
            waits_for: None,
            carrying: 1,
            unnamed_sets: Vec::new(),
        };
        let held = Swept {
            pending: 1,
            held: 1,
            waits_for: Some(super::ViewHold::Silent(BTreeSet::new())),
            carrying: 1,
            unnamed_sets: Vec::new(),
        };
        let mut schedule = super::SweepSchedule::default();
        assert_eq!(next(&mut schedule), Some(0));
        for _ in 1..CATCH_UP_SWEEP_BUDGET {
            assert!(!schedule.record(&carrying));
            assert_eq!(next(&mut schedule), Some(every));
        }
        for _ in 0..3 {
            assert!(!schedule.record(&carrying), "nothing to warn of");
            assert_eq!(next(&mut schedule), Some(slow), "slow, and it goes on");
        }
        assert!(schedule.record(&held), "a member is waited for: said");
        assert_eq!(next(&mut schedule), Some(slow));
        assert!(!schedule.record(&held), "once");

        // A carry that is through while copies are left to heal: the sweeps there
        // are for those, at the usual spacing, and then it stands down.
        let healing = Swept {
            carrying: 0,
            ..carrying
        };
        assert_eq!(next(&mut schedule), Some(slow));
        for _ in 1..CATCH_UP_SWEEP_BUDGET {
            assert!(!schedule.record(&healing));
            assert_eq!(next(&mut schedule), Some(every));
        }
        assert!(!schedule.record(&healing));
        assert_eq!(next(&mut schedule), None);
    }

    /// A member that misses an answer now and then must not keep a sweep going for a
    /// copy that never heals: every sweep makes every member list its keys, and asks
    /// the owner again. The two counts are apart so that neither renews the other, and
    /// the sweep stands down after a budget of each at most. Nor is a wait reported
    /// that was only a missed answer among many that came.
    #[test]
    fn a_member_that_misses_an_answer_now_and_then_does_not_keep_the_sweep_going() {
        use super::{SweepSchedule, CATCH_UP_SWEEP_BUDGET, CATCH_UP_SWEEP_HELD_EVERY};
        let same = basis(&[1, 2], 2, &["a", "b"], 0);
        for one_miss_in in [2, 3, CATCH_UP_SWEEP_BUDGET - 1, CATCH_UP_SWEEP_BUDGET] {
            let mut schedule = SweepSchedule::default();
            let (mut sweeps, mut reported) = (0, 0);
            while (0..=CATCH_UP_SWEEP_HELD_EVERY)
                .any(|_| schedule.due(same.clone(), BTreeSet::new(), None))
            {
                sweeps += 1;
                assert!(sweeps < 2 * CATCH_UP_SWEEP_BUDGET, "1 in {one_miss_in}");
                reported += u32::from(schedule.swept(1, sweeps % one_miss_in == 0));
            }
            assert!(sweeps >= CATCH_UP_SWEEP_BUDGET);
            assert_eq!(reported, 0, "1 in {one_miss_in}");
        }
    }

    /// A slow sweep is not a deaf one. A link that comes up brings the next sweep
    /// back to the usual spacing, no sooner, and a change to the basis runs one on
    /// that tick; either is a new arming, which says so again if it is spent. A
    /// sweep that ends clean stops.
    #[test]
    fn a_slow_sweep_is_brought_forward_by_a_link_or_a_changed_basis() {
        use super::{
            SweepSchedule, CATCH_UP_SWEEP_BUDGET, CATCH_UP_SWEEP_EVERY, CATCH_UP_SWEEP_HELD_EVERY,
        };
        let same = basis(&[1, 2, 3], 2, &["a", "b", "c"], 0);
        let changed = basis(&[1, 2], 2, &["a", "b"], 0);
        let every = CATCH_UP_SWEEP_EVERY as usize;
        let slow = CATCH_UP_SWEEP_HELD_EVERY as usize;
        let link = || ids(&["b"]).into_iter().collect::<BTreeSet<_>>();
        // Spend a budget held, on `with` and `linked`; the sweep is due on entry.
        let spend = |schedule: &mut SweepSchedule,
                     with: &super::SweepBasis,
                     linked: BTreeSet<NodeId>| {
            for _ in 1..CATCH_UP_SWEEP_BUDGET {
                assert!(!schedule.swept(1, true));
                let at = (0..=slow).position(|_| schedule.due(with.clone(), linked.clone(), None));
                assert_eq!(at, Some(every));
            }
            assert!(schedule.swept(1, true), "a new arming says so again");
        };

        let mut schedule = SweepSchedule::default();
        assert!(schedule.due(same.clone(), BTreeSet::new(), None));
        spend(&mut schedule, &same, BTreeSet::new());

        let at = (0..=slow).position(|_| schedule.due(same.clone(), link(), None));
        assert_eq!(at, Some(every), "a link came up");
        spend(&mut schedule, &same, link());

        assert!(
            schedule.due(changed.clone(), link(), None),
            "the basis changed"
        );
        spend(&mut schedule, &changed, link());

        // A link that comes up just before the next sweep does not put it off.
        for _ in 0..slow - 1 {
            assert!(!schedule.due(changed.clone(), BTreeSet::new(), None));
        }
        assert!(!schedule.due(changed.clone(), link(), None));
        assert!(schedule.due(changed.clone(), link(), None));

        assert!(!schedule.swept(0, false));
        let at = (0..=2 * slow).position(|_| schedule.due(changed.clone(), link(), None));
        assert_eq!(at, None, "clean: nothing left to ask for");
    }

    /// #1218 at the store, as a resume drives it. A session's record sits on the two
    /// members that held its group before a node joined. The newcomer now leads the
    /// group, and gossip has not named either holder to it yet: the member it does
    /// know holds nothing of the group. Its sweep, its recovery read and
    /// `claim_session` run as they do behind a CONNECT. The claim must be refused
    /// (the hub retries a refusal and at worst answers Server unavailable), never
    /// granted as a fresh session: the fresh record written over the old one is the
    /// session present 0 the rig counted. It stays refused while gossip has named
    /// the holders and the roster the driver pushed has not caught up: no copy
    /// vouches for the group's new set (the holders are stamped for the old one, as
    /// a real plane computes it), so the read rests on the roster. Once the roster
    /// names every member, the same claim finds the session and its subscription.
    // One scenario told in order (the holders' history, the newcomer's partial
    // view, the refusal, the whole view, the resume): split, the second half would
    // lose the state the first half built.
    #[allow(clippy::too_many_lines)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_newcomer_with_a_partial_view_refuses_a_resume_it_cannot_vouch_for() {
        use super::CatchUp;
        use crate::cluster_log::ReplicaState;
        use crate::cluster_store::{GroupRoutedLog, LeaseSource};
        use crate::lease::Epoch;
        use crate::lease_raft::GroupId;
        use crate::placement::group_of;
        use crate::repl_net::PeerReplicaTransport;
        use crate::swim::MemberState;
        use mqtt_storage::logged::ReplicatedSessionStore;
        use mqtt_storage::repl::ReplError;
        use mqtt_storage::SessionClaim;
        use std::sync::Mutex;
        use tokio::sync::mpsc;

        /// The lease this node holds for every group it is asked about.
        struct Lease(Epoch);
        #[async_trait::async_trait]
        impl LeaseSource for Lease {
            async fn epoch_for(&self, _group: GroupId) -> Result<Epoch, ReplError> {
                Ok(self.0)
            }
        }
        let observed = |local: &NodeId, peers: &[&NodeId]| {
            let mut p = Placement::new(local.clone(), 2);
            for peer in peers {
                p.observe(peer, MemberState::Alive, &format!("{}:7000", peer.0), None);
            }
            p
        };

        let newcomer = NodeId("new".into());
        let (mate, old1, old2) = (
            NodeId("mate".into()),
            NodeId("old1".into()),
            NodeId("old2".into()),
        );
        // A client whose group the two old members held before the join, and which
        // the newcomer leads after it.
        let before = observed(&old1, &[&mate, &old2]);
        let whole = observed(&newcomer, &[&mate, &old1, &old2]);
        let client = (0..100_000)
            .map(|i| ClientId(format!("plant-{i}").into()))
            .find(|c| {
                let group = group_of(&c.0);
                let held = before.group_replica_set(group);
                !held.contains(&mate) && whole.group_replica_set(group).first() == Some(&newcomer)
            })
            .expect("a group the old pair held and the newcomer now leads");
        let group = group_of(&client.0);
        let held = before.group_replica_set(group);
        let (owner_before, follower_before) = (held[0].clone(), held[1].clone());
        let subscription = mqtt_core::Subscription {
            filter: "plant/#".into(),
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            sub_id: None,
        };

        // Before the join, at epoch 3: the session is created and subscribes. Both
        // holders apply every write.
        let owner_state = Arc::new(Mutex::new(ReplicaState::new()));
        let follower_state = Arc::new(Mutex::new(ReplicaState::new()));
        {
            let placement = observed(&owner_before, &[&mate, &follower_before]);
            for state in [&owner_state, &follower_state] {
                state
                    .lock()
                    .unwrap()
                    .mark_groups_current(&[(group, placement.group_replica_set(group))]);
            }
            let transport = Arc::new(PeerReplicaTransport::new());
            let (tx, rx) = mpsc::unbounded_channel();
            transport.register(follower_before.clone(), tx);
            let view = observed(&follower_before, &[&mate, &owner_before]);
            serve_replica(
                transport.clone(),
                follower_state.clone(),
                rx,
                Arc::new(RwLock::new(view)),
            );
            let store = ReplicatedSessionStore::new(GroupRoutedLog::new(
                owner_before.clone(),
                Arc::new(RwLock::new(placement)),
                transport,
                Lease(3),
                owner_state.clone(),
            ));
            assert_eq!(
                store.claim_session(&client, "alice").await.unwrap(),
                SessionClaim::Granted { present: false }
            );
            store
                .set_subscriptions(&client, std::slice::from_ref(&subscription))
                .await
                .unwrap();
        }
        let mkey = format!("m/{}", client.0);
        for state in [&owner_state, &follower_state] {
            assert_eq!(state.lock().unwrap().entries(&mkey).len(), 1);
        }

        // The newcomer, at epoch 7. Its view is partial, as after a join reply that
        // lost a datagram: `mate` only. The
        // lease group has admitted it and counts four members; it can name two.
        let mut p = observed(&newcomer, &[&mate]);
        p.set_durable_roster([&newcomer, &mate].into_iter().cloned().collect(), 2);
        let placement = Arc::new(RwLock::new(p));
        let transport = Arc::new(PeerReplicaTransport::new());
        let (tx, rx) = mpsc::unbounded_channel();
        transport.register(mate.clone(), tx);
        // Every member already in the cluster knows every member. `mate` held
        // nothing of the group and has no stamp for it: its copy vouches for nothing.
        let view_of = |node: &NodeId| {
            let peers: Vec<&NodeId> = [&newcomer, &mate, &old1, &old2]
                .into_iter()
                .filter(|peer| *peer != node)
                .collect();
            Arc::new(RwLock::new(observed(node, &peers)))
        };
        serve_replica(
            transport.clone(),
            Arc::new(Mutex::new(ReplicaState::new())),
            rx,
            view_of(&mate),
        );
        let replicas = Arc::new(Mutex::new(ReplicaState::new()));
        let sweep = CatchUp {
            node: newcomer.clone(),
            transport: transport.clone(),
            replicas: replicas.clone(),
            source: Arc::new(NoSource),
        };
        let store = ReplicatedSessionStore::new(GroupRoutedLog::new(
            newcomer.clone(),
            placement.clone(),
            transport.clone(),
            Lease(7),
            replicas.clone(),
        ));
        let refused = |claim: &Result<SessionClaim, mqtt_storage::StorageError>| {
            matches!(claim, Err(mqtt_storage::StorageError::NoQuorum))
        };

        // The driver's sweep runs first, as it does on every membership change;
        // what it leaves behind is what the claim below reads.
        sweep.sweep(&placement).await;
        let claim = store.claim_session(&client, "alice").await;
        assert!(
            refused(&claim),
            "nobody the newcomer has heard from can vouch that the session does not exist: \
             the resume must be refused for a retry, got {claim:?}"
        );

        // Gossip names the old pair and their links come up. Both hold the whole
        // history, stamped for the pair they were; neither has swept since the join,
        // so neither vouches for the group's new set. The roster the driver pushed on
        // its last tick still counts two members this node could not name then.
        {
            let mut p = placement.write().unwrap();
            for peer in [&old1, &old2] {
                p.observe(peer, MemberState::Alive, &format!("{}:7000", peer.0), None);
            }
        }
        for (node, state) in [
            (&owner_before, &owner_state),
            (&follower_before, &follower_state),
        ] {
            let (tx, rx) = mpsc::unbounded_channel();
            transport.register(node.clone(), tx);
            serve_replica(transport.clone(), state.clone(), rx, view_of(node));
        }
        assert!(sweep.sweep(&placement).await.pending > 0);
        let claim = store.claim_session(&client, "alice").await;
        assert!(
            refused(&claim),
            "no copy vouches and the roster is not whole yet: still refused, got {claim:?}"
        );

        // The next tick's roster names all four. The sweep finds the session's key
        // on the old pair: this node's copy is hollow, so the group stays unstamped
        // and still no copy vouches. The read falls back to the roster, every member
        // of it answers, and the merge of their copies holds the session.
        placement.write().unwrap().set_durable_roster(
            [&newcomer, &mate, &old1, &old2]
                .into_iter()
                .cloned()
                .collect(),
            0,
        );
        assert!(sweep.sweep(&placement).await.pending > 0);
        assert_eq!(replicas.lock().unwrap().caught_up_set(group), None);
        assert_eq!(
            store.claim_session(&client, "alice").await.unwrap(),
            SessionClaim::Granted { present: true },
            "the resume finds the session the old holders kept"
        );
        assert_eq!(store.subscriptions(&client).await.unwrap().len(), 1);
    }

    /// The rule behind the R=2 near-miss (ADR 0080 T3): a stamp must not outlive
    /// the node's membership of the group's set. A node outside the set with a
    /// stamp clears it; once cleared, re-entering needs a real catch-up — neither
    /// exact equality nor a pure shrink can revive it.
    #[test]
    fn a_stamp_is_cleared_on_leaving_the_set_and_never_revived_by_reentry() {
        let a = NodeId("a".into());
        let formation: BTreeSet<NodeId> = ids(&["a", "b", "c"]).into_iter().collect();
        // Formation at R=3, then R=2 puts `a` outside {c, b}: clear.
        assert_eq!(
            stamp_decision(&a, &ids(&["c", "b"]), Some(&formation)),
            StampDecision::Clear
        );
        let cleared = BTreeSet::new();
        // Re-entering {b, a} after c's death: the cleared stamp is no cohort to
        // shrink from — a full catch-up, never a false "complete".
        assert_eq!(
            stamp_decision(&a, &ids(&["b", "a"]), Some(&cleared)),
            StampDecision::CatchUp
        );
        // Nothing stamped and not ours: nothing to do.
        assert_eq!(
            stamp_decision(&a, &ids(&["c", "b"]), Some(&cleared)),
            StampDecision::NotOurs
        );
        assert_eq!(
            stamp_decision(&a, &ids(&["c", "b"]), None),
            StampDecision::NotOurs
        );
    }

    /// The pre-existing rules are unchanged while custody holds.
    #[test]
    fn current_and_pure_shrink_still_apply_while_the_node_stays_in_the_set() {
        let a = NodeId("a".into());
        let abc: BTreeSet<NodeId> = ids(&["a", "b", "c"]).into_iter().collect();
        assert_eq!(
            stamp_decision(&a, &ids(&["c", "a", "b"]), Some(&abc)),
            StampDecision::Current
        );
        assert_eq!(
            stamp_decision(&a, &ids(&["a", "b"]), Some(&abc)),
            StampDecision::Shrink
        );
        let ab: BTreeSet<NodeId> = ids(&["a", "b"]).into_iter().collect();
        assert_eq!(
            stamp_decision(&a, &ids(&["a", "c"]), Some(&ab)),
            StampDecision::CatchUp,
            "a new member entered"
        );
        assert_eq!(
            stamp_decision(&a, &ids(&["a", "b"]), None),
            StampDecision::CatchUp
        );
    }
}
