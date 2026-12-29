//! Leader-driven lease assignment
//! ([ADR 0007](../../../docs/adr/0007-durable-store-integration.md) §3, workstream
//! E step 4f).
//!
//! A group's owner is chosen by HRW [`Placement`], which is generally **not** the
//! lease-group raft leader — and openraft's `client_write` does not forward from a
//! follower. So leases are assigned by the **leader**: a reconcile keeps every
//! group's committed lease pointed at the group's current placement owner, issuing
//! `Assign { group, owner }` when they differ (the lease state machine mints a fresh
//! monotonic epoch). The assignment replicates to every node, and each owner reads
//! its epoch from its own [`LeaseStore`](crate::lease_store::LeaseStore)
//! ([`LocalLeaseSource`](crate::cluster_store::LocalLeaseSource)) — no write to
//! forward.
//!
//! [`pending`](LeaseAssigner::pending) is the pure decision (which groups differ);
//! [`reconcile`](LeaseAssigner::reconcile) applies them, but only when this node is
//! the leader. The live driver (the node assembly, next) calls `reconcile` on a tick
//! and on membership/leadership change.

use crate::lease_group::{propose, LeaseRaft};
use crate::lease_membership::{raft_view, RaftView};
use crate::lease_raft::{GroupId, LeaseRequest, RaftNodeId};
use crate::lease_store::LeaseStore;
use crate::node_registry::raft_id;
use crate::placement::{Placement, NUM_GROUPS};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

/// How long a fresh cluster's leader holds its first lease assignment waiting for
/// the replication-factor capability (ADR 0080 §2) before founding without one.
/// The capability is recomputed on the hub's one-second sweep, so on a founder it
/// arrives within a tick or two; the bound only matters when a member really
/// cannot apply the command.
pub const FOUNDING_WAIT: Duration = Duration::from_secs(10);

/// Founding a cluster's replication factor (ADR 0080 §2): the configured value,
/// and the flag saying every member can apply the command that records it.
#[derive(Debug, Clone)]
pub struct Founding {
    replicas: u8,
    capable: Arc<AtomicBool>,
    wait: Duration,
    held_since: Arc<Mutex<Option<Instant>>>,
    /// Whether it was said that a state with agreed sets waits for its factor.
    said_waiting: Arc<AtomicBool>,
}

impl Founding {
    /// Found new clusters at `replicas`, once `capable` is set.
    #[must_use]
    pub fn new(replicas: u8, capable: Arc<AtomicBool>) -> Self {
        Self::with_wait(replicas, capable, FOUNDING_WAIT)
    }

    /// [`new`](Self::new) with an explicit hold bound (tests).
    #[must_use]
    pub fn with_wait(replicas: u8, capable: Arc<AtomicBool>, wait: Duration) -> Self {
        Self {
            replicas,
            capable,
            wait,
            held_since: Arc::new(Mutex::new(None)),
            said_waiting: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Whether the first assignment has been held for the whole bound.
    fn waited_out(&self) -> bool {
        let mut since = self
            .held_since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        since.get_or_insert_with(Instant::now).elapsed() >= self.wait
    }
}

/// Errors from applying lease assignments.
#[derive(Debug, thiserror::Error)]
pub enum AssignError {
    /// A `client_write(Assign)` to the lease group failed.
    #[error("lease assignment failed: {0}")]
    Raft(String),
}

/// Keeps each group's lease assigned to its current placement owner (leader-driven).
#[derive(Debug, Clone)]
pub struct LeaseAssigner {
    placement: Arc<RwLock<Placement>>,
    founding: Option<Founding>,
    /// How many leases the last pass held back, to say so when it changes.
    held: Arc<AtomicUsize>,
}

impl LeaseAssigner {
    /// An assigner resolving group owners from `placement`.
    #[must_use]
    pub fn new(placement: Arc<RwLock<Placement>>) -> Self {
        Self {
            placement,
            founding: None,
            held: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Found a fresh cluster's replication factor before its first assignment
    /// (ADR 0080 §2). Without it a fresh cluster runs at the legacy 3.
    #[must_use]
    pub fn with_founding(mut self, founding: Founding) -> Self {
        self.founding = Some(founding);
        self
    }

    /// The replication factor this node would found a cluster at, if founding.
    #[must_use]
    pub fn founding_replicas(&self) -> Option<u8> {
        self.founding.as_ref().map(|f| f.replicas)
    }

    /// Whether every member speaks the replication-factor protocol, so a factor
    /// change may be proposed (ADR 0080 §4). False without a founding setting.
    #[must_use]
    pub fn replication_capable(&self) -> bool {
        self.founding
            .as_ref()
            .is_some_and(|f| f.capable.load(std::sync::atomic::Ordering::Acquire))
    }

    /// On a FRESH cluster — no lease ever minted, no factor recorded — commit the
    /// configured factor before anything is assigned, so no durable write is ever
    /// made under another one. Returns `false` while the first assignment must
    /// still wait for the capability.
    async fn found(&self, raft: &LeaseRaft, store: &LeaseStore) -> Result<bool, AssignError> {
        let Some(founding) = &self.founding else {
            return Ok(true);
        };
        if !store.replication().is_unset() || store.high_epoch() > 0 {
            return Ok(true); // founded, or a pre-0080 cluster that keeps 3
        }
        if founding.capable.load(Ordering::Relaxed) {
            propose(
                raft,
                LeaseRequest::SetReplicas {
                    r: founding.replicas,
                },
            )
            .await
            .map_err(|e| AssignError::Raft(e.to_string()))?;
            tracing::info!(
                replicas = founding.replicas,
                "founded the cluster's replication factor (ADR 0080)"
            );
            return Ok(true);
        }
        if !founding.waited_out() {
            return Ok(false);
        }
        // A state that holds agreed sets takes a factor only while it has no lease
        // (ADR 0094), so it cannot be founded without one and given one later: it
        // goes on waiting for the capability. It says so once, since nothing is
        // assigned on it and the log would otherwise show nothing.
        if store.is_armed() {
            if !founding.said_waiting.swap(true, Ordering::AcqRel) {
                tracing::warn!(
                    wanted = founding.replicas,
                    "a lease state with agreed sets has no replication factor and waits \
                     for one: a member cannot apply the command (an older build?). No \
                     lease is assigned until every member can (ADR 0094)"
                );
            }
            return Ok(false);
        }
        tracing::warn!(
            wanted = founding.replicas,
            "founding WITHOUT a replication factor: a member cannot apply the command \
             (an older build?). This cluster runs at the legacy 3 (ADR 0080)"
        );
        Ok(true)
    }

    /// The `(group, desired-holder)` pairs whose committed lease holder differs from
    /// the group's current placement owner — the assignments the leader should make.
    ///
    /// Pure given the placement ring and the lease map: in steady state (every lease
    /// already on its owner) this is empty, so `reconcile` is idempotent.
    #[must_use]
    pub fn pending(&self, store: &LeaseStore) -> Vec<(GroupId, RaftNodeId)> {
        let placement = self
            .placement
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (0..NUM_GROUPS)
            .filter_map(|group| {
                // Drive the lease toward the DESIRED HRW owner — never the committed
                // lease the data path now reads back via `group_owner`, or reconcile
                // would see desired == current forever and freeze (2026-07-20 post-mortem).
                let desired = raft_id(&placement.hrw_owner(group));
                let current = store.current_lease(group).map(|rec| rec.holder);
                (current != Some(desired)).then_some((group, desired))
            })
            .collect()
    }

    /// The pending assignments this leader may make, and how many it holds back.
    ///
    /// A group is given only to a node that follows this leader's log
    /// ([`RaftView::fed`]). One that has acknowledged nothing does not learn of the
    /// lease: it would refuse the group as not its own while every other node routed
    /// to it. Such a group stays where it is and is assigned by a later pass, once
    /// the node follows. It asks less than a seat among the voters does
    /// ([`RaftView::caught_up`]): a learner that has not yet acknowledged the newest
    /// membership is given leases.
    #[must_use]
    pub fn assignable(
        &self,
        store: &LeaseStore,
        view: &RaftView,
    ) -> (Vec<(GroupId, RaftNodeId)>, usize) {
        let mut assignments = self.pending(store);
        let wanted = assignments.len();
        assignments.retain(|(_, node)| view.fed.contains(node));
        let held = wanted - assignments.len();
        (assignments, held)
    }

    /// As the lease-group leader, assign every pending group to its placement owner
    /// in a **single** batched consensus write. Returns how many were assigned. A
    /// **no-op on a follower** (only the leader can `client_write`), when nothing
    /// is pending (so reconcile stays idempotent — no empty entries appended), and
    /// on a lease state that holds agreed sets, after its factor is founded. A group
    /// whose placement owner does not follow the leader's log
    /// ([`assignable`](Self::assignable)) is left with its holder until it does.
    ///
    /// Batching matters at scale: a fresh leader sees every group unassigned, and a
    /// membership change moves many groups at once. One `AssignMany` entry replaces
    /// hundreds of single `Assign`s, so the lease log does not burst.
    ///
    /// # Errors
    /// [`AssignError::Raft`] if the assignment write fails.
    pub async fn reconcile(
        &self,
        raft: &LeaseRaft,
        store: &LeaseStore,
    ) -> Result<usize, AssignError> {
        let view = raft_view(raft);
        if !view.is_leader {
            return Ok(0);
        }
        if !self.found(raft, store).await? {
            return Ok(0);
        }
        // Under agreed sets (ADR 0094) a group moves by a set change, which only the
        // leader's planner proposes. An assignment is refused by an armed state: one
        // proposed here would be an entry in the lease log every tick, and change
        // nothing.
        if store.is_armed() {
            return Ok(0);
        }
        let (assignments, held) = self.assignable(store, &view);
        if self.held.swap(held, Ordering::AcqRel) != held {
            tracing::info!(
                held,
                "leases held back for placement owners that do not follow the lease log \
                 (a node that answers nothing on the lease group); their groups stay \
                 with their holders"
            );
        }
        if assignments.is_empty() {
            return Ok(0);
        }
        let count = assignments.len();
        propose(raft, LeaseRequest::AssignMany { assignments })
            .await
            .map_err(|e| AssignError::Raft(e.to_string()))?;
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::LeaseAssigner;
    use crate::lease_group::{config, LeaseRaft};
    use crate::lease_store::LeaseStore;
    use crate::node_registry::raft_id;
    use crate::placement::{Placement, DEFAULT_REPLICAS, NUM_GROUPS};
    use crate::raft_mesh::MeshRaftNetwork;
    use crate::NodeId;
    use openraft::{BasicNode, Raft, ServerState};
    use std::collections::BTreeMap;
    use std::sync::{Arc, RwLock};
    use std::time::Duration;

    fn nid(s: &str) -> NodeId {
        NodeId(s.to_string())
    }

    /// `pending` targets the DESIRED HRW owner, never the committed lease the data path
    /// now reads back via `group_owner` — otherwise, once the data path follows the
    /// committed lease, the assigner would see desired == current for every group and
    /// freeze, never reconciling a membership change (2026-07-20 post-mortem).
    #[test]
    fn pending_targets_the_hrw_owner_not_the_committed_lease() {
        use crate::swim::MemberState;
        let local = nid("assign-node");
        let placement = Arc::new(RwLock::new(Placement::new(local.clone(), DEFAULT_REPLICAS)));
        {
            let mut p = placement.write().unwrap();
            p.observe(&nid("peer"), MemberState::Alive, "peer:7000", None);
            // Force EVERY group's committed owner to "peer" via the data-path overlay.
            let mut leases = BTreeMap::new();
            for g in 0..NUM_GROUPS {
                leases.insert(g, nid("peer"));
            }
            p.set_lease_owners(leases);
        }
        // An empty store → every group is pending; the desired holder must be the HRW
        // owner, not the overlaid "peer".
        let store = LeaseStore::new();
        let assigner = LeaseAssigner::new(placement.clone());
        let pending = assigner.pending(&store);
        assert_eq!(pending.len(), usize::try_from(NUM_GROUPS).unwrap());
        let p = placement.read().unwrap();
        for (g, desired) in &pending {
            assert_eq!(*desired, raft_id(&p.hrw_owner(*g)));
        }
        // Some groups HRW-hash to us, which the "everything is peer" overlay could never
        // produce — proof `pending` ignored the committed lease.
        assert!(
            pending.iter().any(|(_, d)| *d == raft_id(&local)),
            "the assigner must still target our HRW-owned groups, not the committed lease"
        );
    }

    /// On a single-node cluster the leader assigns every group's lease to itself
    /// (the sole owner); reconcile is then idempotent.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn leader_assigns_every_group_to_its_owner() {
        let local_node = nid("assign-node");
        let local = raft_id(&local_node);
        let placement = Arc::new(RwLock::new(Placement::new(
            local_node.clone(),
            DEFAULT_REPLICAS,
        )));
        let store = LeaseStore::new();
        let (ls, sm) = (store.clone(), store.clone());
        let raft: LeaseRaft = Raft::new(local, config(), MeshRaftNetwork::new(), ls, sm)
            .await
            .unwrap();

        let assigner = LeaseAssigner::new(placement.clone());

        // Before initialization this node is not the leader → reconcile is a no-op.
        assert_eq!(assigner.reconcile(&raft, &store).await.unwrap(), 0);

        raft.initialize(BTreeMap::from([(local, BasicNode::default())]))
            .await
            .unwrap();
        raft.wait(Some(Duration::from_secs(10)))
            .state(ServerState::Leader, "leader")
            .await
            .unwrap();

        let total = usize::try_from(NUM_GROUPS).unwrap();
        // Every group is unassigned → all pending.
        assert_eq!(assigner.pending(&store).len(), total);

        // The leader assigns them all to itself (the sole owner).
        let made = assigner.reconcile(&raft, &store).await.unwrap();
        assert_eq!(made, total);

        // Idempotent: nothing left to assign.
        assert!(assigner.pending(&store).is_empty());
        assert_eq!(assigner.reconcile(&raft, &store).await.unwrap(), 0);

        // A sampling of groups is now held by this node.
        for group in [0, 1, NUM_GROUPS / 2, NUM_GROUPS - 1] {
            assert_eq!(store.current_lease(group).unwrap().holder, local);
        }

        raft.shutdown().await.unwrap();
    }

    /// A single-node lease group, initialised and leading.
    async fn leading(name: &str) -> (LeaseRaft, LeaseStore, Arc<RwLock<Placement>>) {
        let node = nid(name);
        let local = raft_id(&node);
        let placement = Arc::new(RwLock::new(Placement::new(node, DEFAULT_REPLICAS)));
        let store = LeaseStore::new();
        let (ls, sm) = (store.clone(), store.clone());
        let raft: LeaseRaft = Raft::new(local, config(), MeshRaftNetwork::new(), ls, sm)
            .await
            .unwrap();
        raft.initialize(BTreeMap::from([(local, BasicNode::default())]))
            .await
            .unwrap();
        raft.wait(Some(Duration::from_secs(10)))
            .state(ServerState::Leader, "leader")
            .await
            .unwrap();
        (raft, store, placement)
    }

    /// ADR 0080 §2: a fresh cluster's leader records the configured factor BEFORE
    /// its first assignment, so no lease — and so no durable write — exists under
    /// another one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fresh_cluster_is_founded_at_the_configured_factor_before_any_lease() {
        use super::Founding;
        use std::sync::atomic::AtomicBool;
        let (raft, store, placement) = leading("found-node").await;
        let capable = Arc::new(AtomicBool::new(true));
        let assigner = LeaseAssigner::new(placement).with_founding(Founding::new(2, capable));
        assert!(store.replication().is_unset());
        let made = assigner.reconcile(&raft, &store).await.unwrap();
        assert_eq!(made, usize::try_from(NUM_GROUPS).unwrap());
        assert_eq!(store.replication().replicas, Some(2));
        // The factor's entry precedes every lease: the first minted epoch is 1.
        assert_eq!(store.high_epoch(), NUM_GROUPS);
        raft.shutdown().await.unwrap();
    }

    /// Without the capability the first assignment is HELD for the bound, then the
    /// cluster is founded without a factor (the legacy 3) rather than never serving.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_incapable_fresh_cluster_holds_then_founds_at_the_legacy_factor() {
        use super::Founding;
        use std::sync::atomic::AtomicBool;
        let (raft, store, placement) = leading("hold-node").await;
        let capable = Arc::new(AtomicBool::new(false));
        let assigner = LeaseAssigner::new(placement).with_founding(Founding::with_wait(
            2,
            capable,
            Duration::from_millis(300),
        ));
        assert_eq!(assigner.reconcile(&raft, &store).await.unwrap(), 0, "held");
        assert_eq!(store.high_epoch(), 0);
        // Poll the observable — the first assignment is no longer held — until the
        // 300 ms bound expires, as the driver's reconcile tick would.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let made = loop {
            let made = assigner.reconcile(&raft, &store).await.unwrap();
            if made > 0 {
                break made;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the hold never expired: an incapable fresh cluster would never serve"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert_eq!(made, usize::try_from(NUM_GROUPS).unwrap(), "no longer held");
        assert!(store.replication().is_unset(), "runs at the legacy 3");
        assert_eq!(store.replication().effective(), 3);
        raft.shutdown().await.unwrap();
    }

    /// The index of the last entry in the node's lease log.
    fn last_entry(raft: &LeaseRaft) -> Option<u64> {
        use openraft::async_runtime::WatchReceiver;
        raft.metrics().borrow_watched().last_log_index
    }

    /// Arm the lease state as it stands: every leased group over its holder alone.
    async fn arm(raft: &LeaseRaft, store: &LeaseStore, name: &str) {
        let state = store.state();
        let arm = crate::lease_raft::LeaseRequest::Arm {
            at: state.high_epoch(),
            names: vec![(raft_id(&nid(name)), name.to_owned())],
            sets: state.leases().map(|(g, l)| (g, vec![l.holder])).collect(),
        };
        crate::lease_group::propose(raft, arm).await.unwrap();
        assert!(store.is_armed(), "the arming was refused");
    }

    /// A lease asks less than a seat among the voters: a learner that follows the log
    /// and has not acknowledged the newest membership yet, as right after a change of
    /// voters, is given its groups. Held to the voters' rule, the groups of a failed
    /// node would wait a tick for their new holders. A node that follows nothing is
    /// given none, and its groups are counted as held.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_that_follows_the_log_is_given_leases_before_it_has_caught_up() {
        use crate::lease_membership::raft_view;
        use crate::swim::MemberState;
        let (raft, store, placement) = leading("leading-node").await;
        let (learner, silent) = (nid("learner-node"), nid("silent-node"));
        for node in [&learner, &silent] {
            (placement.write().unwrap()).observe(node, MemberState::Alive, "x:7000", None);
        }
        let assigner = LeaseAssigner::new(placement);
        let of = |node: &NodeId, pairs: &[(u64, u64)]| {
            (pairs.iter().filter(|(_, to)| *to == raft_id(node))).count()
        };
        let pending = assigner.pending(&store);
        let (learners, silents) = (of(&learner, &pending), of(&silent, &pending));
        assert!(
            learners > 0 && silents > 0,
            "{learners} and {silents} groups"
        );

        // The leader's replication has reached itself alone; the learner follows.
        let mut view = raft_view(&raft);
        assert!(view.is_leader && view.caught_up.len() == 1);
        view.fed.insert(raft_id(&learner));
        let (assignments, held) = assigner.assignable(&store, &view);
        assert_eq!(of(&learner, &assignments), learners);
        assert_eq!(of(&silent, &assignments), 0);
        assert_eq!(held, silents);
        assert_eq!(assignments.len() + held, pending.len());
        raft.shutdown().await.unwrap();
    }

    /// A node the lease log has not reached is given no lease, though the ring names
    /// it the owner of some groups: it could not know of them, and would refuse them
    /// as not its own while every other node routed to it. Its groups stay where they
    /// are, here with nobody on a fresh cluster, and the others are assigned.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_the_lease_log_has_not_reached_gets_no_lease() {
        use crate::swim::MemberState;
        let (raft, store, placement) = leading("reached-node").await;
        let joined = nid("unreached-node");
        (placement.write().unwrap()).observe(&joined, MemberState::Alive, "u:7000", None);
        let assigner = LeaseAssigner::new(placement);
        let all = usize::try_from(NUM_GROUPS).unwrap();
        let its: Vec<_> = (assigner.pending(&store).into_iter())
            .filter(|(_, node)| *node == raft_id(&joined))
            .map(|(group, _)| group)
            .collect();
        assert!(!its.is_empty() && its.len() < all, "{} groups", its.len());

        let made = assigner.reconcile(&raft, &store).await.unwrap();
        assert_eq!(made, all - its.len());
        let me = raft_id(&nid("reached-node"));
        for group in 0..NUM_GROUPS {
            let holder = store.current_lease(group).map(|lease| lease.holder);
            let wanted = (!its.contains(&group)).then_some(me);
            assert_eq!(holder, wanted, "group {group}");
        }
        // They stay pending, and a later pass proposes nothing for them either.
        let before = last_entry(&raft);
        assert_eq!(assigner.reconcile(&raft, &store).await.unwrap(), 0);
        assert_eq!(last_entry(&raft), before);
        assert_eq!(assigner.pending(&store).len(), its.len());
        raft.shutdown().await.unwrap();
    }

    /// On a lease state that holds agreed sets the assigner proposes nothing, though
    /// the ring names another owner for half the groups: a group moves by a set
    /// change there, and an assignment is refused. Proposed all the same, it would
    /// be an entry in the lease log at every tick. The same ring on a state that is
    /// not armed is assigned as ever. (The node that joins the ring here is not in the
    /// lease group, so the rule that a node the log has not reached gets no lease
    /// holds these groups as well. The two tests of an armed empty state are the ones
    /// that fail without the guard for agreed sets.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_armed_store_gets_no_assignment_though_a_holder_is_not_the_ring_owner() {
        use crate::swim::MemberState;
        let (raft, store, placement) = leading("armed-node").await;
        let assigner = LeaseAssigner::new(placement.clone());
        let all = usize::try_from(NUM_GROUPS).unwrap();
        assert_eq!(assigner.reconcile(&raft, &store).await.unwrap(), all);
        // A second node joins the ring: it is the ring's owner of some groups.
        let joined = nid("joined-node");
        (placement.write().unwrap()).observe(&joined, MemberState::Alive, "j:7000", None);
        let moved = assigner.pending(&store).len();
        assert!(moved > 0 && moved < all, "{moved} groups would move");

        arm(&raft, &store, "armed-node").await;
        let before = (last_entry(&raft), store.state());
        for _ in 0..10 {
            assert_eq!(assigner.reconcile(&raft, &store).await.unwrap(), 0);
        }
        assert_eq!((last_entry(&raft), store.state()), before);
        assert_eq!(
            assigner.pending(&store).len(),
            moved,
            "the ring still differs"
        );
        raft.shutdown().await.unwrap();
    }

    /// A state armed before it holds a lease is founded first: the factor is
    /// recorded, which such a state takes only while it has no lease, and no
    /// assignment follows it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_armed_empty_store_is_founded_before_anything_is_placed() {
        use super::Founding;
        use std::sync::atomic::AtomicBool;
        let (raft, store, placement) = leading("armed-empty").await;
        arm(&raft, &store, "armed-empty").await;
        let capable = Arc::new(AtomicBool::new(true));
        let assigner = LeaseAssigner::new(placement).with_founding(Founding::new(2, capable));
        assert_eq!(assigner.reconcile(&raft, &store).await.unwrap(), 0);
        assert_eq!(store.replication().replicas, Some(2));
        assert_eq!(store.high_epoch(), 0, "no lease was assigned");
        // Founded, it proposes nothing more.
        let before = last_entry(&raft);
        assert_eq!(assigner.reconcile(&raft, &store).await.unwrap(), 0);
        assert_eq!(last_entry(&raft), before);
        raft.shutdown().await.unwrap();
    }

    /// An armed empty state whose members cannot record the factor yet gets nothing,
    /// past the bound after which a state that is not armed is founded without one
    /// and assigned: it takes a factor only while it has no lease, so it waits, and
    /// is founded once every member can record it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_armed_empty_store_waits_for_its_factor_and_gets_no_lease_meanwhile() {
        use super::Founding;
        use std::sync::atomic::AtomicBool;
        let (raft, store, placement) = leading("armed-waits").await;
        arm(&raft, &store, "armed-waits").await;
        let capable = Arc::new(AtomicBool::new(false));
        let founding = Founding::with_wait(2, capable.clone(), Duration::ZERO);
        let assigner = LeaseAssigner::new(placement).with_founding(founding);
        let before = last_entry(&raft);
        for _ in 0..5 {
            assert_eq!(assigner.reconcile(&raft, &store).await.unwrap(), 0);
        }
        assert!(store.replication().is_unset(), "no factor yet");
        assert_eq!(last_entry(&raft), before, "and nothing was proposed");
        // Once every member can record it, it is founded.
        capable.store(true, std::sync::atomic::Ordering::Release);
        assert_eq!(assigner.reconcile(&raft, &store).await.unwrap(), 0);
        assert_eq!(store.replication().replicas, Some(2));
        raft.shutdown().await.unwrap();
    }

    /// An assignment that reaches a state after its arming is refused by the state
    /// and is no error: an arming that commits between the assigner's look and its
    /// proposal costs one entry that changes nothing, and the tick reports nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_assignment_an_armed_state_refuses_is_no_error() {
        let (raft, store, placement) = leading("crossed-node").await;
        let assigner = LeaseAssigner::new(placement);
        assigner.reconcile(&raft, &store).await.unwrap();
        arm(&raft, &store, "crossed-node").await;
        let before = store.state();
        let late = crate::lease_raft::LeaseRequest::AssignMany {
            assignments: vec![(0, raft_id(&nid("another-node")))],
        };
        crate::lease_group::propose(&raft, late)
            .await
            .expect("a refused assignment is an entry, not an error");
        assert_eq!(store.state(), before, "and it changed nothing");
        raft.shutdown().await.unwrap();
    }

    /// A cluster that already minted leases before ADR 0080 is never founded
    /// behind its back: it keeps 3 until an operator changes it live.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_existing_cluster_is_not_founded() {
        use super::Founding;
        use std::sync::atomic::AtomicBool;
        let (raft, store, placement) = leading("old-node").await;
        // An upgraded cluster: its leases predate founding.
        LeaseAssigner::new(placement.clone())
            .reconcile(&raft, &store)
            .await
            .unwrap();
        assert!(store.high_epoch() > 0);
        let capable = Arc::new(AtomicBool::new(true));
        let assigner = LeaseAssigner::new(placement).with_founding(Founding::new(2, capable));
        assigner.reconcile(&raft, &store).await.unwrap();
        assert!(
            store.replication().is_unset(),
            "no founding on an existing cluster"
        );
        raft.shutdown().await.unwrap();
    }
}
