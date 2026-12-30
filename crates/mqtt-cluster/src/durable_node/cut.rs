//! Several real nodes over one lease group, joined by links that can be cut (ADR
//! 0094, task T9).
//!
//! Real: the lease group, each node's lease store, driver, planner, carry, sweep and
//! purge, the group log, the copies, the transport, and the encoding of every frame.
//! Stood in: gossip, which the harness writes into each node's ring by hand; the hub,
//! in whose place the tests append on the store; and the disk.

use super::{build_node, NodeParts};
use crate::cluster_log::ReplicaState;
use crate::cluster_log::StoreBackend;
use crate::lease_assign::Founding;
use crate::lease_group::propose;
use crate::lease_membership::raft_view;
use crate::lease_raft::GroupId;
use crate::node_registry::raft_id;
use crate::peer::PROTO_AGREED_SETS;
use crate::placement::{Placement, WriteFloor, NUM_GROUPS};
use crate::planner::arm::arm_request;
use crate::swim::MemberState;
use crate::testlink::{join, Link};
use crate::NodeId;
use mqtt_storage::repl::ReplicatedLog;
use openraft::async_runtime::WatchReceiver;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

/// One node of a [`Cluster`].
pub(super) struct Node {
    pub(super) name: NodeId,
    pub(super) parts: NodeParts,
    pub(super) placement: Arc<RwLock<Placement>>,
}

/// Nodes over one lease group, every pair joined by a link.
pub(super) struct Cluster {
    pub(super) nodes: Vec<Node>,
    links: BTreeMap<(usize, usize), Link>,
}

/// A key of `group`.
pub(super) fn key_in(group: GroupId) -> String {
    let keys = (0..1_000_000).map(|i| format!("q/k{i}"));
    let mut of_group = keys.filter(|key| crate::placement::group_of_key(key) == group);
    of_group.next().expect("a key of the group")
}

/// Poll until `done` says so, or fail with `what` after `secs` on the tokio clock.
pub(super) async fn until(what: &str, secs: u64, mut done: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(secs);
    while !done() {
        assert!(tokio::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

impl Cluster {
    /// `n` nodes at replication factor `factor`, of which the first founds the
    /// lease group. Every node guards its copies and sees every other alive.
    pub(super) async fn start(n: usize, factor: u8) -> Cluster {
        let capable = Arc::new(AtomicBool::new(true));
        let mut nodes = Vec::new();
        for i in 0..n {
            let name = NodeId(format!("cut-{i}"));
            let ring = Placement::new(name.clone(), usize::from(factor))
                .with_write_floor(WriteFloor::Majority { declared: 1 });
            let placement = Arc::new(RwLock::new(ring));
            let parts = build_node(
                name.clone(),
                placement.clone(),
                i == 0,
                5,
                &BTreeMap::new(),
                None,
                None,
                false,
                Arc::new(AtomicBool::new(false)),
                Some(4),
                StoreBackend::Redb,
                Some(Founding::new(factor, capable.clone())),
                true,
            )
            .await;
            nodes.push(Node {
                name,
                parts,
                placement,
            });
        }
        let mut links = BTreeMap::new();
        for i in 0..n {
            for j in i + 1..n {
                let (a, b) = (&nodes[i], &nodes[j]);
                let link = join(
                    (&a.name, &a.parts.plane),
                    (&b.name, &b.parts.plane),
                    PROTO_AGREED_SETS,
                );
                links.insert((i, j), link);
            }
        }
        // Gossip, by hand: every node sees every other alive.
        for at in &nodes {
            let mut ring = at.placement.write().unwrap_or_else(PoisonError::into_inner);
            for of in nodes.iter().filter(|of| of.name != at.name) {
                ring.observe(&of.name, MemberState::Alive, "", None);
            }
        }
        Cluster { nodes, links }
    }

    /// Wait until the lease group has `wanted` voters and every node has applied a
    /// lease for every group.
    pub(super) async fn formed(&self, wanted: usize) {
        let all = usize::try_from(NUM_GROUPS).expect("a count of groups");
        until("the lease group never formed", 120, || {
            let leased = |node: &Node| node.parts.lease_store.state().leases().count() == all;
            let votes = |node: &Node| raft_view(node.parts.plane.raft()).voters.len() == wanted;
            self.nodes.iter().all(|node| leased(node) && votes(node))
        })
        .await;
    }

    /// The node of this name.
    pub(super) fn node(&self, name: &NodeId) -> &Node {
        let found = self.nodes.iter().find(|node| node.name == *name);
        found.unwrap_or_else(|| panic!("no node {name:?}"))
    }

    /// The node that leads the lease group, if one says that it does.
    pub(super) fn leader(&self) -> Option<&Node> {
        let leads = |node: &&Node| raft_view(node.parts.plane.raft()).is_leader;
        self.nodes.iter().find(leads)
    }

    /// The index of the last entry in the lease log of the node that has most.
    pub(super) fn last_log(&self) -> u64 {
        let last = |node: &Node| {
            let metrics = node.parts.plane.raft().metrics();
            let last = metrics.borrow_watched().last_log_index;
            last.unwrap_or(0)
        };
        self.nodes.iter().map(last).max().unwrap_or(0)
    }

    /// The set each group's holder counts over by the unarmed rules, holder first:
    /// the ring's, as the first node has it.
    fn ring_sets(&self) -> BTreeMap<GroupId, Vec<NodeId>> {
        let ring = self.nodes[0].placement.read();
        let ring = ring.unwrap_or_else(PoisonError::into_inner);
        (0..NUM_GROUPS)
            .map(|group| (group, ring.group_replica_set(group)))
            .collect()
    }

    /// Wait until every group is held by the first node of its ring set, on every
    /// node's applied state, and give the ring's sets.
    pub(super) async fn owned(&self) -> BTreeMap<GroupId, Vec<NodeId>> {
        let sets = self.ring_sets();
        until("the leases never came to the ring's owners", 120, || {
            self.nodes.iter().all(|node| {
                let state = node.parts.lease_store.state();
                let held = |(group, set): (&GroupId, &Vec<NodeId>)| {
                    let holder = state.get(*group).map(|lease| lease.holder);
                    holder == set.first().map(raft_id)
                };
                sets.iter().all(held)
            })
        })
        .await;
        sets
    }

    /// The links between the nodes of `a` and those of `b` drop: their tasks end,
    /// and each node fails the other on both planes.
    pub(super) fn cut(&mut self, a: &[usize], b: &[usize]) {
        for (i, j) in a.iter().flat_map(|i| b.iter().map(move |j| (*i, *j))) {
            let pair = (i.min(j), i.max(j));
            if let Some(link) = self.links.remove(&pair) {
                link.cut();
            }
        }
    }

    /// Gossip, by hand: each node of `at` sees each node of `gone` dead.
    pub(super) fn bury(&self, at: &[usize], gone: &[usize]) {
        for at in at {
            let ring = self.nodes[*at].placement.write();
            let mut ring = ring.unwrap_or_else(PoisonError::into_inner);
            for gone in gone {
                ring.observe(&self.nodes[*gone].name, MemberState::Dead, "", None);
            }
        }
    }

    /// Where the node of this name stands among the nodes.
    pub(super) fn index_of(&self, name: &NodeId) -> usize {
        let found = self.nodes.iter().position(|node| node.name == *name);
        found.unwrap_or_else(|| panic!("no node {name:?}"))
    }

    /// The node that holds `group` by the lease state `at` has applied.
    pub(super) fn holder(&self, at: usize, group: GroupId) -> Option<usize> {
        let lease = self.nodes[at].parts.lease_store.state().get(group)?;
        (self.nodes.iter()).position(|node| raft_id(&node.name) == lease.holder)
    }

    /// Append `record` to `key` on node `at`, as the hub would.
    pub(super) async fn append(&self, at: usize, key: &str, record: &[u8]) -> Result<u64, String> {
        let log = &self.nodes[at].parts.group_log;
        let done = log.append(&key.to_owned(), record.to_vec()).await;
        done.map_err(|refused| format!("{refused:?}"))
    }

    /// [`append`](Self::append), asked again until it is acknowledged: a node's
    /// store takes no write until its lease state is current and its copies have
    /// their fences, and a holder that has only just got a group reads it first.
    pub(super) async fn append_when_ready(&self, at: usize, key: &str, record: &[u8]) -> u64 {
        let deadline = tokio::time::Instant::now() + Duration::from_mins(2);
        loop {
            match self.append(at, key, record).await {
                Ok(offset) => return offset,
                Err(refused) => {
                    let late = tokio::time::Instant::now() >= deadline;
                    assert!(!late, "node {at} never acknowledged {key}: {refused}");
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// How many entries of `key` the copy of node `at` holds.
    pub(super) fn held(&self, at: usize, key: &str) -> usize {
        let plane = &self.nodes[at].parts.plane;
        plane.with_copies(|copy| copy.entries(key).len())
    }

    /// Arm the lease state: every group gets the set its holder counts over.
    ///
    /// Before that every group is held by the first of its ring set, and every
    /// member's sweep has stamped its copy: the entry from before the arming is
    /// read by the stamps. A lease that lands between the look at the state and the
    /// arming makes the arming do nothing, and it is proposed again.
    pub(super) async fn arm(&self) {
        let sets = self.owned().await;
        until("a member's copy was never stamped", 120, || {
            sets.iter().all(|(group, set)| {
                set.iter().all(|member| {
                    let stamped = |copy: &ReplicaState| {
                        let stamp = copy.caught_up_set(*group);
                        stamp.is_some_and(|stamp| stamp.contains(member))
                    };
                    self.node(member).parts.plane.with_copies(stamped)
                })
            })
        })
        .await;
        let deadline = tokio::time::Instant::now() + Duration::from_mins(1);
        while !self
            .nodes
            .iter()
            .all(|node| node.parts.lease_store.is_armed())
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the state was never armed"
            );
            if let Some(leader) = self
                .leader()
                .filter(|leader| !leader.parts.lease_store.is_armed())
            {
                let raft = leader.parts.plane.raft();
                let state = leader.parts.lease_store.state();
                if let Ok(request) = arm_request(&state, &sets, &raft_view(raft).fed) {
                    let _ = propose(raft, request).await;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Wait until every chain is empty on every node and the lease log has stood for
    /// five seconds.
    pub(super) async fn settle(&self) {
        let sealed = || {
            let empty = |node: &Node| node.parts.lease_store.state().chains_empty();
            self.nodes.iter().all(empty)
        };
        until("a chain was never sealed", 300, sealed).await;
        let mut last = (self.last_log(), tokio::time::Instant::now());
        until("the lease log never came to rest", 300, || {
            let now = self.last_log();
            if now != last.0 {
                last = (now, tokio::time::Instant::now());
            }
            sealed() && last.1.elapsed() >= Duration::from_secs(5)
        })
        .await;
    }

    /// Stop every node: its driver, with what the driver owns, and its lease group.
    pub(super) async fn stop(self) {
        for (_, link) in self.links {
            link.cut();
        }
        for node in &self.nodes {
            node.parts.driver.abort();
            let _ = node.parts.plane.raft().shutdown().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{key_in, until, Cluster};
    use crate::lease_raft::GroupId;
    use crate::planner::run::PLAN_TICK;
    use crate::NodeId;

    /// A lease group of real nodes forms under a paused clock, with three nodes and
    /// with five: the founder takes the others in, they become voters, and every
    /// group gets a lease that every node applies. The clock of every case here is
    /// paused, so a case takes as long as its work and not as long as its waits.
    #[tokio::test(start_paused = true)]
    async fn a_lease_group_forms_under_a_paused_clock() {
        for n in [3, 5] {
            let cluster = Cluster::start(n, 3).await;
            cluster.formed(n).await;
            cluster.stop().await;
        }
    }

    /// The limit this record is about, on a lease state that is not armed: a group's
    /// holder is cut off with one of its two followers, and both sides acknowledge.
    /// The cut-off holder still has its write quorum. The larger side buries it,
    /// gives the group to one of its own nodes, and that node acknowledges too,
    /// though it could read only one of the three copies. One side's write is lost
    /// when the cut heals. This test holds what is so until the state is armed; the
    /// armed case, where the larger side has to wait, is the next one's.
    #[tokio::test(start_paused = true)]
    async fn an_unarmed_cluster_still_acknowledges_on_both_sides_of_a_cut() {
        let mut cluster = Cluster::start(5, 3).await;
        cluster.formed(5).await;
        let sets = cluster.owned().await;
        let (small, large) = ([3, 4], [0, 1, 2]);
        // A group whose holder and first follower are on the small side.
        let sides = |set: &Vec<NodeId>| -> Vec<usize> {
            set.iter().map(|name| cluster.index_of(name)).collect()
        };
        let on_small = |(_, set): &(&GroupId, &Vec<NodeId>)| {
            let at = sides(set);
            small.contains(&at[0]) && small.contains(&at[1]) && large.contains(&at[2])
        };
        let (group, set) = sets.iter().find(on_small).expect("such a group");
        let (holder, key) = (sides(set)[0], key_in(*group));
        assert_eq!(cluster.append_when_ready(holder, &key, b"before").await, 1);
        until("a member never took the first record", 60, || {
            sides(set).iter().all(|at| cluster.held(*at, &key) == 1)
        })
        .await;

        cluster.cut(&small, &large);
        cluster.bury(&small, &large);
        cluster.bury(&large, &small);
        // The cut-off holder has its write quorum, and acknowledges: at once or, where
        // the append meets the change of its set, when it is asked again.
        let cut_off = cluster
            .append_when_ready(holder, &key, b"cut-off side")
            .await;
        assert_eq!(cut_off, 2, "the cut-off holder");
        // The larger side gives the group to one of its own, which acknowledges too.
        let mut taker = None;
        until("the larger side never took the group over", 120, || {
            taker = cluster
                .holder(large[0], *group)
                .filter(|at| large.contains(at));
            taker.is_some()
        })
        .await;
        let taker = taker.expect("a new holder");
        assert_eq!(
            cluster.append_when_ready(taker, &key, b"larger side").await,
            2,
            "the side that took over"
        );
        cluster.stop().await;
    }

    /// Five nodes at factor 3, armed, with nothing done by hand after the arming:
    /// each holder carries its groups, the leader's planner seals every one, and
    /// then the cluster is at rest. Every group is where the ring wishes it, the
    /// planner holds none, and the lease log gets no entry more over ten ticks.
    #[tokio::test(start_paused = true)]
    async fn five_armed_nodes_settle_and_append_nothing_more() {
        let cluster = Cluster::start(5, 3).await;
        cluster.formed(5).await;
        cluster.arm().await;
        cluster.settle().await;
        let leader = cluster.leader().expect("a leader");
        let shown = leader.parts.planner.shown();
        assert!(shown.plans && shown.holds.is_empty(), "{shown:?}");
        // Only the leader plans; every other node's task looks and rests.
        let planning = |node: &&super::Node| node.parts.planner.shown().plans;
        assert_eq!(cluster.nodes.iter().filter(planning).count(), 1);
        let looked = |node: &super::Node| node.parts.planner.shown().looks > 0;
        assert!(cluster.nodes.iter().all(looked));
        let state = leader.parts.lease_store.state();
        for (group, set) in cluster.ring_sets() {
            let agreed = state.view(group).agreed.expect("an agreed set");
            assert_eq!(agreed.set.len(), set.len(), "group {group}");
        }
        let last = cluster.last_log();
        // SETTLE(cut-settled-rests): the claim is a negative, that a settled
        // cluster's lease log gets no entry more. Ten of the planner's ticks pass.
        tokio::time::sleep(PLAN_TICK * 10).await;
        assert_eq!(cluster.last_log(), last, "the lease log grew at rest");
        cluster.stop().await;
    }
}
