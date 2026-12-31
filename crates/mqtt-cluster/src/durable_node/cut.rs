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
use crate::lease::Epoch;
use crate::lease_assign::Founding;
use crate::lease_group::{propose, LeaseRaft, LEASE_WAIT};
use crate::lease_membership::raft_view;
use crate::lease_raft::{GroupId, LeaseConfig, LeaseRequest, RaftNodeId, SetChange};
use crate::lease_store::LeaseStore;
use crate::node_registry::raft_id;
use crate::peer::PROTO_AGREED_SETS;
use crate::placement::{Placement, WriteFloor, NUM_GROUPS};
use crate::planner::arm::{arm_request, disarm_request, DisarmFault};
use crate::planner::rule::Mode;
use crate::planner::run::Board;
use crate::swim::MemberState;
use crate::testlink::{join, Link, Plane, Switch};
use crate::NodeId;
use mqtt_storage::repl::ReplicatedLog;
use openraft::async_runtime::WatchReceiver;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

/// One node of a [`Cluster`].
pub(super) struct Node {
    pub(super) name: NodeId,
    pub(super) parts: NodeParts,
    pub(super) placement: Arc<RwLock<Placement>>,
    /// For how many milliseconds each write of the node's lease store waits before
    /// it is done: its vote, its log, and what it applies. None, unless a case
    /// says so ([`Cluster::slow_lease_store`]).
    delay: Arc<AtomicU64>,
}

impl Node {
    /// Build the node that stands at `at`, with new stores in memory and a ring that
    /// knows only itself. The node that `founds` begins the lease group.
    async fn build(at: usize, factor: u8, founds: bool) -> Node {
        let name = NodeId(format!("cut-{at}"));
        let ring = Placement::new(name.clone(), usize::from(factor))
            .with_write_floor(WriteFloor::Majority { declared: 1 });
        let placement = Arc::new(RwLock::new(ring));
        let capable = Arc::new(AtomicBool::new(true));
        let delay = Arc::new(AtomicU64::new(0));
        let parts = build_node(
            name.clone(),
            placement.clone(),
            founds,
            5,
            &BTreeMap::new(),
            None,
            Some(delay.clone()),
            false,
            // Any member may hold a group, one that does not vote in the lease
            // group too: as in a cluster whose every node has that capability,
            // which a cluster that arms is taken to be. Without it the ring wishes
            // no group under a non-voter, and one that holds some loses them.
            Arc::new(AtomicBool::new(true)),
            Some(4),
            StoreBackend::Redb,
            Some(Founding::new(factor, capable)),
            true,
        )
        .await;
        Node {
            name,
            parts,
            placement,
            delay,
        }
    }
}

/// Nodes over one lease group, every pair joined by a link.
pub(super) struct Cluster {
    pub(super) nodes: Vec<Node>,
    links: BTreeMap<(usize, usize), Link>,
    /// The nodes that were stopped for good.
    stopped: BTreeSet<usize>,
    /// The replication factor the cluster was founded with.
    factor: u8,
}

/// A key of `group`.
pub(super) fn key_in(group: GroupId) -> String {
    keys_in(group, 1).remove(0)
}

/// `n` keys of `group`.
pub(super) fn keys_in(group: GroupId, n: usize) -> Vec<String> {
    let keys = (0..10_000_000).map(|i| format!("q/k{i}"));
    let of_group = keys.filter(|key| crate::placement::group_of_key(key) == group);
    let found: Vec<String> = of_group.take(n).collect();
    assert_eq!(found.len(), n, "keys of group {group}");
    found
}

/// What a [`Watch`] saw of the lease leader's planner while a case ran.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct Seen {
    /// The most groups that one set change moved for a dead holder: the largest
    /// such count on the board of a node that runs at the end. A board counts the
    /// requests its own planner saw commit, since the node started and not since
    /// the watch began; a node that was stopped is left out with what it counted.
    pub(super) for_dead_holder: usize,
    /// The most groups that had an unsealed earlier set at one of the watch's
    /// looks. A look can miss the moment with the most: this is a floor of it.
    pub(super) open: usize,
}

/// What a watch looks at on one node.
type Watched = (Arc<Board>, LeaseStore, LeaseRaft);

/// Whether the node's lease group member runs: one that was stopped does not.
fn runs((_, _, raft): &Watched) -> bool {
    raft.metrics().borrow_watched().running_state.is_ok()
}

/// A task that looks at the lease state of every node that plans, every ten
/// milliseconds, beside whatever the case itself does and waits for. A node that
/// was stopped is left out.
pub(super) struct Watch {
    open: Arc<AtomicUsize>,
    nodes: Arc<Vec<Watched>>,
    task: tokio::task::JoinHandle<()>,
}

impl Watch {
    /// End the watch, and give what it saw.
    pub(super) fn end(self) -> Seen {
        let counted = |(board, _, _): &Watched| board.shown().most_for_dead_holder;
        let nodes = self.nodes.iter().filter(|node| runs(node));
        Seen {
            for_dead_holder: nodes.map(counted).max().unwrap_or(0),
            open: self.open.load(Ordering::Relaxed),
        }
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.task.abort();
    }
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
        let mut nodes = Vec::new();
        for i in 0..n {
            nodes.push(Node::build(i, factor, i == 0).await);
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
        Cluster {
            nodes,
            links,
            stopped: BTreeSet::new(),
            factor,
        }
    }

    /// The nodes that run.
    pub(super) fn running(&self) -> Vec<usize> {
        let all = 0..self.nodes.len();
        all.filter(|at| !self.stopped.contains(at)).collect()
    }

    /// Watch the planner of whichever node plans. The open chains are looked at
    /// from now until the watch is ended; the count of a set change for a dead
    /// holder is the boards' own ([`Seen`]).
    pub(super) fn watch(&self) -> Watch {
        let watched = |node: &Node| -> Watched {
            let parts = &node.parts;
            let raft = parts.plane.raft().clone();
            (parts.planner.clone(), parts.lease_store.clone(), raft)
        };
        let nodes: Arc<Vec<Watched>> = Arc::new(self.nodes.iter().map(watched).collect());
        let open = Arc::new(AtomicUsize::new(0));
        let (looked, most) = (nodes.clone(), open.clone());
        let task = tokio::spawn(async move {
            loop {
                for node in looked.iter().filter(|node| runs(node)) {
                    let (board, leases, _) = node;
                    if !board.shown().plans {
                        continue;
                    }
                    let state = leases.state();
                    let chained = |group: &GroupId| state.chain_len(*group) > 0;
                    let open = (0..NUM_GROUPS).filter(chained).count();
                    most.fetch_max(open, Ordering::Relaxed);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
        Watch { open, nodes, task }
    }

    /// Node `at` loses everything it had on disk and starts again under its name:
    /// its links drop, its driver and its lease group member end, and a new node is
    /// built in its place, with an empty lease store and empty copies. The new node
    /// sees the others alive. Its links are joined by [`heal`](Self::heal).
    pub(super) async fn rebuild(&mut self, at: usize, factor: u8) {
        let others: Vec<usize> = (self.running().into_iter())
            .filter(|other| *other != at)
            .collect();
        self.cut(&[at], &others);
        self.nodes[at].parts.driver.abort();
        let _ = self.nodes[at].parts.plane.raft().shutdown().await;
        self.nodes[at] = Node::build(at, factor, false).await;
        let ring = self.nodes[at].placement.write();
        let mut ring = ring.unwrap_or_else(PoisonError::into_inner);
        for other in others {
            ring.observe(&self.nodes[other].name, MemberState::Alive, "", None);
        }
    }

    /// Node `at` stops for good: its links drop, its driver and its lease group
    /// member end, and every other node sees it dead. What the driver owned goes
    /// with it, the planner and the carry too. The node's stores stay as they are,
    /// and a case can still read them, as one would read a dead node's disk.
    pub(super) async fn kill(&mut self, at: usize) {
        self.stopped.insert(at);
        let others = self.running();
        self.cut(&[at], &others);
        self.nodes[at].parts.driver.abort();
        let _ = self.nodes[at].parts.plane.raft().shutdown().await;
        self.bury(&others, &[at]);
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
        self.leader_among(&self.running())
    }

    /// The index of the last entry in the lease log of the node that has most.
    pub(super) fn last_log(&self) -> u64 {
        let last = |at: &usize| {
            let metrics = self.nodes[*at].parts.plane.raft().metrics();
            let last = metrics.borrow_watched().last_log_index;
            last.unwrap_or(0)
        };
        self.running().iter().map(last).max().unwrap_or(0)
    }

    /// The set each group's holder counts over by the unarmed rules, holder first:
    /// the ring's, as the first node that runs has it. A cluster with every node
    /// stopped has no ring to ask, and no case asks one.
    fn ring_sets(&self) -> BTreeMap<GroupId, Vec<NodeId>> {
        let ring = self.nodes[self.running()[0]].placement.read();
        let ring = ring.unwrap_or_else(PoisonError::into_inner);
        (0..NUM_GROUPS)
            .map(|group| (group, ring.group_replica_set(group)))
            .collect()
    }

    /// Wait until every group is held by the first node of its ring set, on every
    /// node's applied state, and give the ring's sets. A ring set begins with
    /// whoever holds the group as the first node has it, so this says that every
    /// node has applied the same leases. It does not say that a group is where the
    /// ring wishes it: [`wished_sets`](Self::wished_sets) is for that.
    pub(super) async fn owned(&self) -> BTreeMap<GroupId, Vec<NodeId>> {
        let sets = self.ring_sets();
        until("the nodes never came to the same leases", 120, || {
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

    /// The cut between the nodes of `a` and those of `b` heals: new links join them,
    /// and each side sees the other alive.
    pub(super) fn heal(&mut self, a: &[usize], b: &[usize]) {
        for (i, j) in a.iter().flat_map(|i| b.iter().map(move |j| (*i, *j))) {
            let (low, high) = (&self.nodes[i.min(j)], &self.nodes[i.max(j)]);
            let link = join(
                (&low.name, &low.parts.plane),
                (&high.name, &high.parts.plane),
                PROTO_AGREED_SETS,
            );
            self.links.insert((i.min(j), i.max(j)), link);
        }
        for (at, back) in [(a, b), (b, a)] {
            for at in at {
                let ring = self.nodes[*at].placement.write();
                let mut ring = ring.unwrap_or_else(PoisonError::into_inner);
                for back in back {
                    ring.observe(&self.nodes[*back].name, MemberState::Alive, "", None);
                }
            }
        }
    }

    /// A node joins that was not there at the start: built with new stores, linked
    /// to every node that runs, seen alive by each of them and seeing them. Gives
    /// where it stands among the nodes. Nothing has run on its links when this
    /// returns: a case that cuts or silences it at once has a node that was
    /// absent from its first moment.
    pub(super) async fn join(&mut self, factor: u8) -> usize {
        let at = self.nodes.len();
        let others = self.running();
        self.nodes.push(Node::build(at, factor, false).await);
        self.heal(&[at], &others);
        at
    }

    /// Ask the lease group, through the node that leads it, to give `group` the
    /// set `set`, holder first, in place of the one it has at this moment: the
    /// case's own set change, where the planner would make none.
    pub(super) async fn place(&self, group: GroupId, set: &[usize]) {
        let leader = self.leader().expect("a leader");
        let expect = leader.parts.lease_store.state().get(group);
        let names = set.iter().map(|at| &self.nodes[*at].name);
        let request = LeaseRequest::Place {
            names: names.map(|name| (raft_id(name), name.0.clone())).collect(),
            changes: vec![SetChange {
                group,
                expect: expect.map_or(0, |lease| lease.epoch),
                set: set
                    .iter()
                    .map(|at| raft_id(&self.nodes[*at].name))
                    .collect(),
            }],
        };
        // The request is answered when the leader has applied it, so its state can
        // be asked at once. And it commits also when the lease state refuses the
        // change in it.
        let asked = propose(leader.parts.plane.raft(), request).await;
        asked.expect("the lease group took the request");
        let (at, took) = (
            self.index_of(&leader.name),
            self.set_of(self.index_of(&leader.name), group),
        );
        assert_eq!(took, set, "the lease state did not take the set change");
        assert!(self.epoch(at, group) > expect.map(|lease| lease.epoch));
    }

    /// The set of `group` as node `at`'s placement holds it, holder first, with
    /// the epoch: what its driver last pushed there from the lease state.
    pub(super) fn pushed(&self, at: usize, group: GroupId) -> Option<(Epoch, Vec<usize>)> {
        let ring = self.nodes[at].placement.read();
        let ring = ring.unwrap_or_else(PoisonError::into_inner);
        let agreed = ring.agreed(group)?;
        let set = agreed.set.iter().map(|name| self.index_of(name)).collect();
        Some((agreed.epoch, set))
    }

    /// The links between node `at` and each of `others` are up and carry nothing,
    /// on either plane and in either direction: a node that has stopped answering
    /// and has not timed out. Nobody is told that it is gone.
    pub(super) fn silence(&self, at: usize, others: &[usize]) {
        for other in others {
            self.links[&(at.min(*other), at.max(*other))].silence();
        }
    }

    /// The links between node `at` and each of `others` carry everything again.
    /// What was lost meanwhile stays lost.
    pub(super) fn speak(&self, at: usize, others: &[usize]) {
        for other in others {
            self.links[&(at.min(*other), at.max(*other))].open();
        }
    }

    /// What node `from` sends in the lease group, requests and answers, arrives at
    /// none of `at` from now on: each of them keeps it, in order, until it is let
    /// go ([`let_go`](Self::let_go)). What they send to `from` arrives.
    pub(super) fn keep_leases(&self, from: usize, at: &[usize]) {
        for to in at {
            let link = &self.links[&(from.min(*to), from.max(*to))];
            link.set(&self.nodes[*to].name, Plane::Leases, Switch::Kept);
        }
    }

    /// Node `at` is leaving the cluster: the planner of every node that runs is
    /// told so, as the operations task will tell a broker's. The node goes on as
    /// it was, and every node sees it alive. A node that is built later is not
    /// told, and would plan the leaver back in: no case builds one after a leave.
    pub(super) fn leave(&self, at: usize) {
        for told in self.running() {
            let leaving = self.nodes[told].parts.leaving.write();
            let mut leaving = leaving.unwrap_or_else(PoisonError::into_inner);
            leaving.insert(self.nodes[at].name.clone());
        }
    }

    /// What node `from` sends in the lease group arrives at none of `at` from now
    /// on, and is gone: a member the lease log does not reach, on a link that is
    /// up. What they send to `from` arrives. [`let_go`](Self::let_go) ends it.
    pub(super) fn lose_leases(&self, from: usize, at: &[usize]) {
        for to in at {
            let link = &self.links[&(from.min(*to), from.max(*to))];
            link.set(&self.nodes[*to].name, Plane::Leases, Switch::Lost);
        }
    }

    /// The nodes of `at` handle what they kept of node `from`, in order, and what
    /// it sends from now on. Gives how many frames were kept.
    pub(super) fn let_go(&self, from: usize, at: &[usize]) -> usize {
        let mut kept = 0;
        for to in at {
            let link = &self.links[&(from.min(*to), from.max(*to))];
            kept += link.kept(&self.nodes[*to].name);
            link.set(&self.nodes[*to].name, Plane::Leases, Switch::Open);
        }
        kept
    }

    /// What node `from` sends on the copies' plane, writes, reads and answers,
    /// arrives at none of `at` from now on: each keeps it, in order, until it is
    /// let go ([`let_copies_go`](Self::let_copies_go)). What they send to `from`
    /// arrives. `from` waits its five seconds for an answer and goes on without.
    /// A node of `at` that asks `from` something is handled there and hears
    /// nothing, since the answer is kept: it waits its five seconds as well.
    pub(super) fn keep_copies(&self, from: usize, at: &[usize]) {
        for to in at {
            let link = &self.links[&(from.min(*to), from.max(*to))];
            link.set(&self.nodes[*to].name, Plane::Copies, Switch::Kept);
        }
    }

    /// The nodes of `at` handle what they kept of node `from` on the copies'
    /// plane, in order, and what it sends from now on. Gives how many frames
    /// were kept.
    pub(super) fn let_copies_go(&self, from: usize, at: &[usize]) -> usize {
        let mut kept = 0;
        for to in at {
            let link = &self.links[&(from.min(*to), from.max(*to))];
            kept += link.kept(&self.nodes[*to].name);
            link.set(&self.nodes[*to].name, Plane::Copies, Switch::Open);
        }
        kept
    }

    /// How many requests about agreed sets the lease log of node `at` holds: the
    /// arming, every set change and every seal, committed or not. The whole log, as
    /// long as nothing of it was let go behind a snapshot. No case writes enough
    /// entries for one, and the one case that takes a snapshot by hand and lets the
    /// log go, of a node that is far behind, does not ask this.
    pub(super) fn set_requests(&self, at: usize) -> usize {
        let store = &self.nodes[at].parts.lease_store;
        store.older_release_blockers().entries
    }

    /// Wait until the lease log has stood for five seconds, whatever the chains
    /// are: nothing is asked of the lease group any more.
    pub(super) async fn log_stands(&self) {
        let mut last = (self.last_log(), tokio::time::Instant::now());
        until("the lease log never came to rest", 600, || {
            let now = self.last_log();
            if now != last.0 {
                last = (now, tokio::time::Instant::now());
            }
            last.1.elapsed() >= Duration::from_secs(5)
        })
        .await;
    }

    /// Each write of node `at`'s lease store waits for `wait` before it is done,
    /// from now on: a slow disk under its vote, its log and what it applies.
    pub(super) fn slow_lease_store(&self, at: usize, wait: Duration) {
        let millis = u64::try_from(wait.as_millis()).expect("a wait in milliseconds");
        self.nodes[at].delay.store(millis, Ordering::Relaxed);
    }

    /// Whether the last entry node `at` has applied is one of the leader it
    /// follows, with that leader's vote committed: on a leader, an entry of its own
    /// term.
    pub(super) fn applied_own_term(&self, at: usize) -> bool {
        let metrics = self.nodes[at].parts.plane.raft().metrics();
        let metrics = metrics.borrow_watched();
        let own = |applied: &openraft::type_config::alias::LogIdOf<LeaseConfig>| {
            metrics.vote.is_committed() && applied.committed_leader_id() == metrics.vote.leader_id()
        };
        metrics.last_applied.as_ref().is_some_and(own)
    }

    /// The set of `group`, holder first, by the lease state node `at` has applied.
    pub(super) fn set_of(&self, at: usize, group: GroupId) -> Vec<usize> {
        let agreed = self.nodes[at].parts.lease_store.state().view(group).agreed;
        let set = agreed.map(|agreed| agreed.set).unwrap_or_default();
        let at_of = |id: &_| (self.nodes.iter()).position(|node| raft_id(&node.name) == *id);
        set.iter().map(|id| at_of(id).expect("a node")).collect()
    }

    /// Gossip, by hand: each node of `at` sees each node of `gone` dead. The address
    /// a member is seen at is left empty here and in [`heal`](Self::heal): nothing in
    /// the harness routes by it, the links are joined by hand.
    pub(super) fn bury(&self, at: &[usize], gone: &[usize]) {
        for at in at {
            let ring = self.nodes[*at].placement.write();
            let mut ring = ring.unwrap_or_else(PoisonError::into_inner);
            for gone in gone {
                ring.observe(&self.nodes[*gone].name, MemberState::Dead, "", None);
            }
        }
    }

    /// Gossip, by hand: each node of `at` sees each node of `back` alive again.
    pub(super) fn unbury(&self, at: &[usize], back: &[usize]) {
        for at in at {
            let ring = self.nodes[*at].placement.write();
            let mut ring = ring.unwrap_or_else(PoisonError::into_inner);
            for back in back {
                ring.observe(&self.nodes[*back].name, MemberState::Alive, "", None);
            }
        }
    }

    /// Where the node of this name stands among the nodes.
    pub(super) fn index_of(&self, name: &NodeId) -> usize {
        let found = self.nodes.iter().position(|node| node.name == *name);
        found.unwrap_or_else(|| panic!("no node {name:?}"))
    }

    /// The node that holds `group` by the lease state `at` has applied. What a case
    /// reads of one node is as old as that node's applied state: a case that needs
    /// more waits for it.
    pub(super) fn holder(&self, at: usize, group: GroupId) -> Option<usize> {
        let lease = self.nodes[at].parts.lease_store.state().get(group)?;
        (self.nodes.iter()).position(|node| raft_id(&node.name) == lease.holder)
    }

    /// The epoch of `group` by the lease state `at` has applied.
    pub(super) fn epoch(&self, at: usize, group: GroupId) -> Option<Epoch> {
        let lease = self.nodes[at].parts.lease_store.state().get(group);
        lease.map(|lease| lease.epoch)
    }

    /// The node among `side` that leads the lease group: it says so, and a quorum
    /// has acknowledged it within a lease's time. A node that was cut off goes on
    /// saying that it leads, and is taken for the leader here for a lease's time
    /// more and no longer. A group of one voter has no such acknowledgement: no
    /// case asks this of one.
    pub(super) fn leader_among(&self, side: &[usize]) -> Option<&Node> {
        use openraft::Instant;
        let leads = |at: &&usize| {
            let raft = self.nodes[**at].parts.plane.raft();
            let acked = raft.metrics().borrow_watched().last_quorum_acked;
            raft_view(raft).is_leader && acked.is_some_and(|at| at.elapsed() < LEASE_WAIT)
        };
        side.iter().find(leads).map(|at| &self.nodes[*at])
    }

    /// The nodes of `side` stand in no election of the lease group: a case that
    /// needs the leader on the other side keeps it there. A node that leads already
    /// goes on leading, so a case says this before the group has formed.
    pub(super) fn never_lead(&self, side: &[usize]) {
        for at in side {
            let raft = self.nodes[*at].parts.plane.raft();
            raft.runtime_config().elect(false);
        }
    }

    /// The log of `key` as node `at` serves it.
    pub(super) async fn read(&self, at: usize, key: &str) -> Result<Vec<(u64, Vec<u8>)>, String> {
        let log = &self.nodes[at].parts.group_log;
        let read = log.read(&key.to_owned(), 0, 100_000).await;
        let entries = read.map_err(|refused| format!("{refused:?}"))?;
        Ok((entries.into_iter())
            .map(|entry| (entry.offset, entry.record))
            .collect())
    }

    /// The set the lease leader's planner wishes for each group, holder first: the
    /// first nodes of the group's order, as many as the factor, by the ring of the
    /// first node that runs. Not [`ring_sets`](Self::ring_sets), which begins with
    /// whoever holds the group now and so says nothing of the holder.
    fn wished_sets(&self) -> BTreeMap<GroupId, Vec<NodeId>> {
        let ring = self.nodes[self.running()[0]].placement.read();
        let ring = ring.unwrap_or_else(PoisonError::into_inner);
        let wished = |group| {
            let mut order = ring.order_for_agreed_sets(group);
            order.truncate(usize::from(self.factor));
            (group, order)
        };
        (0..NUM_GROUPS).map(wished).collect()
    }

    /// The groups that are not at the set the planner wishes for them, by the lease
    /// state node `at` has applied: the wished holder, and the wished members in any
    /// order, which is as far as the planner's rule compares.
    pub(super) fn off_wish(&self, at: usize) -> Vec<GroupId> {
        let state = self.nodes[at].parts.lease_store.state();
        let wished = self.wished_sets();
        let differs = |(group, set): (&GroupId, &Vec<NodeId>)| {
            let ids: Vec<_> = set.iter().map(raft_id).collect();
            let agreed = state.view(*group).agreed;
            !agreed.is_some_and(|agreed| {
                let members = |set: &[_]| set.iter().copied().collect::<BTreeSet<_>>();
                agreed.set.first() == ids.first() && members(&agreed.set) == members(&ids)
            })
        };
        let off = wished.iter().filter(|(group, set)| differs((group, set)));
        off.map(|(group, _)| *group).collect()
    }

    /// Wait until every group is at the set the planner wishes for it
    /// ([`wished_sets`](Self::wished_sets)), with every chain sealed, on every
    /// node, and the lease log has stood for five seconds.
    pub(super) async fn at_rest(&self) {
        let deadline = tokio::time::Instant::now() + Duration::from_mins(10);
        while !self
            .running()
            .iter()
            .all(|at| self.off_wish(*at).is_empty())
        {
            if tokio::time::Instant::now() >= deadline {
                let leader = self
                    .leader()
                    .map(|node| (&node.name, node.parts.planner.shown()));
                let off: Vec<_> = (self.running().iter())
                    .map(|at| self.off_wish(*at))
                    .collect();
                panic!("the sets never came to the planner's wish: {off:?}; {leader:?}");
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        self.settle().await;
    }

    /// Append `record` to `key` on node `at`, as the hub would.
    pub(super) async fn append(&self, at: usize, key: &str, record: &[u8]) -> Result<u64, String> {
        let log = &self.nodes[at].parts.group_log;
        let done = log.append(&key.to_owned(), record.to_vec()).await;
        done.map_err(|refused| format!("{refused:?}"))
    }

    /// [`read`](Self::read), asked again until the node serves the key: a holder
    /// that has only just got a group reads it first.
    pub(super) async fn read_when_ready(&self, at: usize, key: &str) -> Vec<(u64, Vec<u8>)> {
        let deadline = tokio::time::Instant::now() + Duration::from_mins(1);
        loop {
            match self.read(at, key).await {
                Ok(served) => return served,
                Err(refused) => {
                    let late = tokio::time::Instant::now() >= deadline;
                    assert!(!late, "node {at} never served {key}: {refused}");
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Wait until node `gone` is dropped from the lease group, as the leader among
    /// `side` has it, and hold the leader to this at every look: for as long as a
    /// set or an unsealed earlier set names the node, it is a member.
    pub(super) async fn dropped_once_unnamed(&self, side: &[usize], gone: usize) {
        let id = raft_id(&self.nodes[gone].name);
        let deadline = tokio::time::Instant::now() + Duration::from_mins(10);
        loop {
            let late = tokio::time::Instant::now() >= deadline;
            assert!(!late, "node {gone} was never dropped from the lease group");
            if let Some(leader) = self.leader_among(side) {
                let state = leader.parts.lease_store.state();
                let named = state.names().any(|(named, _)| named == id);
                let member = raft_view(leader.parts.plane.raft()).nodes.contains(&id);
                assert!(
                    member || !named,
                    "node {gone} was dropped while a set names it"
                );
                if !member && !named {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Drop the records of `key` up to and with the offset `up_to`, on node `at`.
    pub(super) async fn truncate(&self, at: usize, key: &str, up_to: u64) -> Result<(), String> {
        let log = &self.nodes[at].parts.group_log;
        let done = log.truncate(&key.to_owned(), up_to).await;
        done.map_err(|refused| format!("{refused:?}"))
    }

    /// Drop the records of `key` up to and with the offset `up_to`, on node `at`,
    /// and be answered when a write quorum holds the mark: the truncation whose
    /// answer is a promise. [`truncate`](Self::truncate) answers at once and
    /// promises nothing.
    pub(super) async fn truncate_counted(
        &self,
        at: usize,
        key: &str,
        up_to: u64,
    ) -> Result<(), String> {
        let log = &self.nodes[at].parts.group_log;
        let done = log.truncate_durable(&key.to_owned(), up_to).await;
        done.map_err(|refused| format!("{refused:?}"))
    }

    /// Remove `key` altogether, on node `at`.
    pub(super) async fn remove(&self, at: usize, key: &str) -> Result<(), String> {
        let log = &self.nodes[at].parts.group_log;
        let done = log.remove(&key.to_owned()).await;
        done.map_err(|refused| format!("{refused:?}"))
    }

    /// Say what the planner of each node of `at` may do, from its next round on.
    pub(super) fn set_mode(&self, at: &[usize], mode: Mode) {
        for at in at {
            self.nodes[*at].parts.planner.set_mode(mode);
        }
    }

    /// [`append`](Self::append), asked again until it is acknowledged, as a client
    /// asks again: a node's store takes no write until its lease state is current
    /// and its copies have their fences, a holder that has only just got a group
    /// reads it first, and an append that meets a change of its group's set is
    /// refused once. Those refusals say "not the owner", "no quorum" or "too few
    /// copies". Any other refusal fails the test where it comes. While the group's
    /// set and lease stay as they are, a refused append leaves no record that the
    /// next one would follow: the offset is used again. Across a change of either,
    /// the holder may adopt the record it had refused, and the next try then
    /// follows it: a case that asks again there cannot expect a fixed offset.
    pub(super) async fn append_when_ready(&self, at: usize, key: &str, record: &[u8]) -> u64 {
        let deadline = tokio::time::Instant::now() + Duration::from_mins(2);
        loop {
            match self.append(at, key, record).await {
                Ok(offset) => return offset,
                Err(refused) => {
                    let waits = ["NotOwner", "NoQuorum", "UnderReplicated"];
                    let waits = waits.iter().any(|kind| refused.starts_with(kind));
                    assert!(waits, "node {at} refused {key} for good: {refused}");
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
        let sets = self.stamped().await;
        let all: Vec<usize> = (0..self.nodes.len()).collect();
        self.arm_on(&sets, &all).await;
    }

    /// The first half of [`arm`](Self::arm): wait until every group is held by
    /// the first of its ring set and every member's sweep has stamped its copy,
    /// and give the ring's sets, which an arming gives the groups.
    pub(super) async fn stamped(&self) -> BTreeMap<GroupId, Vec<NodeId>> {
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
        sets
    }

    /// The second half of [`arm`](Self::arm): the arming with `sets` is proposed
    /// until every node of `at` has applied it. A case that keeps a node behind
    /// on the lease log leaves that node out.
    pub(super) async fn arm_on(&self, sets: &BTreeMap<GroupId, Vec<NodeId>>, at: &[usize]) {
        let deadline = tokio::time::Instant::now() + Duration::from_mins(1);
        let armed = |at: &usize| self.nodes[*at].parts.lease_store.is_armed();
        let mut fault = None;
        while !at.iter().all(armed) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the state was never armed: {fault:?}"
            );
            if let Some(leader) = self
                .leader()
                .filter(|leader| !leader.parts.lease_store.is_armed())
            {
                let raft = leader.parts.plane.raft();
                let state = leader.parts.lease_store.state();
                match arm_request(&state, sets, &raft_view(raft).fed) {
                    Ok(request) => drop(propose(raft, request).await),
                    Err(why) => fault = Some(why),
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Whether the leader's lease state could be disarmed now, and if not, why:
    /// every chain is sealed and every group stands as the ring wishes it, under
    /// the ring's owner. The sets it is compared with are the planner's wishes,
    /// and not the ring's sets as a holder counts them, which begin with whoever
    /// holds the group and would say nothing of the holder.
    pub(super) fn may_disarm(&self) -> Result<(), DisarmFault> {
        let wished = self.wished_ids();
        let formed = |group: GroupId| wished[&group].clone();
        let leader = self.leader().expect("a leader");
        disarm_request(&leader.parts.lease_store.state(), &formed).map(|_| ())
    }

    /// [`wished_sets`](Self::wished_sets) by the nodes' ids in the lease group.
    fn wished_ids(&self) -> BTreeMap<GroupId, Vec<RaftNodeId>> {
        let ids = |(group, set): (GroupId, Vec<NodeId>)| (group, set.iter().map(raft_id).collect());
        self.wished_sets().into_iter().map(ids).collect()
    }

    /// Disarm the lease state: the request is proposed until no node of `at` is
    /// armed. A case that keeps a node behind on the lease log leaves that node
    /// out. An entry that mints between the look at the state and the disarming
    /// makes the disarming do nothing, and it is proposed again. Fail where the
    /// state cannot be disarmed ([`may_disarm`](Self::may_disarm)).
    pub(super) async fn disarm_on(&self, at: &[usize]) {
        let wished = self.wished_ids();
        let formed = |group: GroupId| wished[&group].clone();
        let deadline = tokio::time::Instant::now() + Duration::from_mins(1);
        let armed = |at: &usize| self.nodes[*at].parts.lease_store.is_armed();
        while at.iter().any(armed) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the state was never disarmed"
            );
            if let Some(leader) = self
                .leader()
                .filter(|leader| leader.parts.lease_store.is_armed())
            {
                let state = leader.parts.lease_store.state();
                let request = disarm_request(&state, &formed);
                let request = request.unwrap_or_else(|fault| panic!("no disarming: {fault:?}"));
                let _ = propose(leader.parts.plane.raft(), request).await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// The lease of `group` is given again to the node that holds it: a new epoch
    /// under the same holder. For a state that is not armed. The unarmed assigner
    /// makes no request like it, since it leaves a group that is at its owner
    /// alone; a case uses it for an epoch that a node behind has not heard of.
    pub(super) async fn mint(&self, group: GroupId) {
        let leader = self.leader().expect("a leader");
        let at = self.index_of(&leader.name);
        let lease = leader.parts.lease_store.state().get(group);
        let lease = lease.expect("a lease");
        let request = LeaseRequest::Assign {
            group,
            node: lease.holder,
        };
        let asked = propose(leader.parts.plane.raft(), request).await;
        asked.expect("the lease group took the request");
        assert!(self.epoch(at, group) > Some(lease.epoch), "no new epoch");
        assert_eq!(self.holder(at, group), self.holder_at(lease.holder));
    }

    /// Where the node with this id in the lease group stands among the nodes.
    fn holder_at(&self, id: RaftNodeId) -> Option<usize> {
        (self.nodes.iter()).position(|node| raft_id(&node.name) == id)
    }

    /// Wait until every chain is empty on every node and the lease log has stood for
    /// five seconds.
    pub(super) async fn settle(&self) {
        let sealed = || {
            let empty = |at: &usize| self.nodes[*at].parts.lease_store.state().chains_empty();
            self.running().iter().all(empty)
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
    use super::{key_in, keys_in, until, Cluster};
    use crate::cluster_log::ReplicaState;
    use crate::lease::Epoch;
    use crate::lease_membership::raft_view;
    use crate::lease_raft::{GroupId, Refusal};
    use crate::node_registry::raft_id;
    use crate::placement::NUM_GROUPS;
    use crate::planner::arm::DisarmFault;
    use crate::planner::rule::{Hold, Mode, OPEN_REPAIRS_MAX};
    use crate::planner::run::PLAN_TICK;
    use crate::NodeId;
    use openraft::async_runtime::WatchReceiver;
    use std::cell::Cell;
    use std::collections::BTreeMap;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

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
    /// gives the group to one of its own nodes, and that node acknowledges too, at
    /// the same offset: two records at one offset, of which a heal can keep one.
    /// The test shows the two acknowledgements and does not heal the cut. It holds
    /// what is so until the state is armed; the armed cases, where the larger side
    /// has to wait and every acknowledged record is served after the heal, follow.
    #[tokio::test(start_paused = true)]
    async fn an_unarmed_cluster_still_acknowledges_on_both_sides_of_a_cut() {
        let mut cluster = Cluster::start(5, 3).await;
        cluster.formed(5).await;
        let sets = cluster.owned().await;
        let (small, large) = ([3, 4], [0, 1, 2]);
        // A group whose holder and first follower are on the small side. That there is
        // one depends on the ring, which goes by the nodes' names; with other names
        // the search below says so.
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

    /// The two sides of the cut, as places among the nodes. The founder is on the
    /// large side, and the nodes of the small side stand in no election.
    const SMALL: [usize; 2] = [3, 4];
    const LARGE: [usize; 3] = [0, 1, 2];

    /// One row of the record's table "What each side of a cut can do".
    struct Row {
        /// The set in the table's letters, holder first.
        set: &'static str,
        /// Where each member stands, holder first: `true` on the small side.
        small: &'static [bool],
        /// Whether the small side acknowledges while the cut stands; if not, the
        /// large side does.
        small_serves: bool,
    }

    impl Row {
        /// Whether the side that serves does so without a change of the set: the
        /// holder stands on it, with enough of the members for a write.
        fn serves_at_once(&self) -> bool {
            let on_side = self
                .small
                .iter()
                .filter(|small| **small == self.small_serves);
            self.small[0] == self.small_serves && on_side.count() > self.small.len() / 2
        }
    }

    /// What a client was acknowledged: the offset and the record.
    type Acked = Vec<(u64, Vec<u8>)>;

    /// Clients ask every node to append to every one of `keys`, once a tick for
    /// `ticks` ticks, so that a side that must refuse is seen to refuse for the whole
    /// time. What each side was acknowledged, key by key: the small side's, then the
    /// large side's.
    async fn clients(cluster: &Cluster, keys: &[&str], ticks: u32) -> Vec<[Acked; 2]> {
        let mut acked: Vec<[Acked; 2]> = keys.iter().map(|_| [Vec::new(), Vec::new()]).collect();
        for tick in 0..ticks {
            for (row, key) in keys.iter().enumerate() {
                for at in 0..cluster.nodes.len() {
                    let record = format!("{at} at {tick}").into_bytes();
                    if let Ok(offset) = cluster.append(at, key, &record).await {
                        acked[row][usize::from(LARGE.contains(&at))].push((offset, record));
                    }
                }
            }
            // SETTLE(cut-clients): the clients ask once a tick, for as many ticks as
            // the case says, whatever they are answered.
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        acked
    }

    /// The present holder of `group` serves the record from before the cut at the
    /// first offset, and every record of `acked` at the offset it was acknowledged
    /// at; and no offset was acknowledged twice.
    async fn served_by_the_holder(
        cluster: &Cluster,
        row: &str,
        group: GroupId,
        key: &str,
        acked: &Acked,
    ) {
        let holder = cluster.holder(LARGE[0], group).expect("a holder");
        let served = cluster.read_when_ready(holder, key).await;
        assert_eq!(served.first(), Some(&(1, b"before".to_vec())), "{row}");
        for entry in acked {
            assert!(served.contains(entry), "{row}: {entry:?} is not served");
        }
        let mut offsets: Vec<u64> = acked.iter().map(|(offset, _)| *offset).collect();
        offsets.sort_unstable();
        offsets.dedup();
        assert_eq!(offsets.len(), acked.len(), "{row}: an offset twice");
    }

    /// The table, row by row, on five armed nodes cut into two and three. While the
    /// cut stands, clients ask every node in sixty rounds a second apart, and only
    /// the side the table names is acknowledged: the other side not once. The named
    /// side is acknowledged in nearly every round where its holder and that
    /// holder's write quorum stand on it, and in at least half of them where it has
    /// to take the group over or find a second copy first. Where the table holds a
    /// group for the larger side, its epoch does not move and the leader's board
    /// says that an earlier set cannot be read. After the heal every group comes
    /// back to the ring's wish, and its present holder serves the record from
    /// before the cut and every record that was acknowledged, each at the offset it
    /// was acknowledged at.
    async fn each_side_of_a_cut(factor: u8, rows: &[Row]) {
        let mut cluster = Cluster::start(5, factor).await;
        cluster.never_lead(&SMALL);
        cluster.formed(5).await;
        cluster.arm().await;
        cluster.settle().await;
        let sets = cluster.ring_sets();
        let mut cases = Vec::new();
        for row in rows {
            let fits = |(_, set): &(&GroupId, &Vec<NodeId>)| {
                let at = set.iter().map(|name| cluster.index_of(name));
                at.map(|at| SMALL.contains(&at))
                    .eq(row.small.iter().copied())
            };
            let found = sets.iter().find(fits);
            let (group, set) = found.unwrap_or_else(|| panic!("no group stands as {}", row.set));
            let members: Vec<usize> = set.iter().map(|name| cluster.index_of(name)).collect();
            cases.push((*group, key_in(*group), members));
        }
        for (_, key, members) in &cases {
            assert_eq!(
                cluster.append_when_ready(members[0], key, b"before").await,
                1
            );
            until("a member never took the first record", 60, || {
                members.iter().all(|at| cluster.held(*at, key) == 1)
            })
            .await;
        }
        let epochs: Vec<_> = (cases.iter())
            .map(|(group, ..)| cluster.epoch(LARGE[0], *group))
            .collect();

        // The table is written for a lease leader on the larger side. The founder is
        // there and the small side stands in no election; it is checked all the same.
        until("the lease leader is not on the larger side", 30, || {
            cluster.leader_among(&LARGE).is_some() && cluster.leader_among(&SMALL).is_none()
        })
        .await;
        cluster.cut(&SMALL, &LARGE);
        cluster.bury(&SMALL, &LARGE);
        cluster.bury(&LARGE, &SMALL);
        let keys: Vec<&str> = cases.iter().map(|(_, key, _)| key.as_str()).collect();
        let acked = clients(&cluster, &keys, 60).await;
        for (i, row) in rows.iter().enumerate() {
            let (group, ..) = cases[i];
            let served = [!acked[i][0].is_empty(), !acked[i][1].is_empty()];
            let wanted = [row.small_serves, !row.small_serves];
            assert_eq!(
                served, wanted,
                "{}: the small side, the large side",
                row.set
            );
            // The side that serves does so through the cut, not once or twice: from
            // the first rounds on where nothing has to move, and for at least half
            // of them where the group is taken over or given a second copy first.
            let often = acked[i][usize::from(!row.small_serves)].len();
            let floor = if row.serves_at_once() { 55 } else { 30 };
            assert!(
                often >= floor,
                "{}: {often} acknowledged in sixty rounds, {floor} asked",
                row.set
            );
            if row.small_serves {
                // The larger side holds the group: it cannot read the set before.
                assert_eq!(cluster.epoch(LARGE[0], group), epochs[i], "{}", row.set);
                let leader = cluster.leader_among(&LARGE).expect("a leader");
                let hold = leader.parts.planner.shown().holds.get(&group).copied();
                assert!(
                    matches!(hold, Some(Hold::Unread(_))),
                    "{}: {hold:?}",
                    row.set
                );
            }
        }

        cluster.heal(&SMALL, &LARGE);
        cluster.at_rest().await;
        for (i, row) in rows.iter().enumerate() {
            let (group, key, _) = &cases[i];
            let side = usize::from(!row.small_serves);
            served_by_the_holder(&cluster, row.set, *group, key, &acked[i][side]).await;
        }
        cluster.stop().await;
    }

    /// The table's rows at factor 3.
    #[tokio::test(start_paused = true)]
    async fn two_sides_of_a_cut_never_both_acknowledge_at_factor_3() {
        let rows = [
            Row {
                set: "X A C",
                small: &[true, true, false],
                small_serves: true,
            },
            Row {
                set: "X C D",
                small: &[true, false, false],
                small_serves: false,
            },
            Row {
                set: "C X A",
                small: &[false, true, true],
                small_serves: false,
            },
            Row {
                set: "C D X",
                small: &[false, false, true],
                small_serves: false,
            },
            Row {
                set: "C D E",
                small: &[false, false, false],
                small_serves: false,
            },
        ];
        each_side_of_a_cut(3, &rows).await;
    }

    /// The table's rows at factor 2.
    #[tokio::test(start_paused = true)]
    async fn two_sides_of_a_cut_never_both_acknowledge_at_factor_2() {
        let rows = [
            Row {
                set: "X A",
                small: &[true, true],
                small_serves: true,
            },
            Row {
                set: "X C",
                small: &[true, false],
                small_serves: false,
            },
            Row {
                set: "C X",
                small: &[false, true],
                small_serves: false,
            },
            Row {
                set: "C D",
                small: &[false, false],
                small_serves: false,
            },
        ];
        each_side_of_a_cut(2, &rows).await;
    }

    /// For how many ticks a dead holder's groups may be without their next holder,
    /// by the lease state, from the moment the others saw it dead. A tick is the
    /// planner's, a second ([`PLAN_TICK`]). The planner moves them at its second
    /// tick after that: a node has to have been gone for one tick before a change
    /// leans on it.
    const TAKEOVER_TICKS: u32 = 3;

    /// Wait until each group of `held` is held by the node beside it, by the first
    /// node's lease state, and fail when that takes more than [`TAKEOVER_TICKS`]
    /// from `since`, the moment their holder stopped.
    async fn taken_over(cluster: &Cluster, held: &[(GroupId, usize)], since: tokio::time::Instant) {
        let moved = || (held.iter()).all(|(group, heir)| cluster.holder(0, *group) == Some(*heir));
        while !moved() {
            let waits = since.elapsed() <= TAKEOVER_TICKS * PLAN_TICK;
            assert!(waits, "a dead holder's group was not taken over");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// A holder's node stops for good, on five armed nodes at `factor`. Within
    /// three ticks every group it held is held by the first of its other members, and
    /// that node serves what the dead holder had acknowledged. The test proposes
    /// nothing: the leader's planner moves each group, the new holders carry, the
    /// planner reads their records and seals. The dead holder's groups are moved by
    /// one set change, however many they are, and at factor 2 so are the groups it
    /// followed in, which cannot write without a second copy. At factor 3 the places
    /// the dead node had as a follower can wait, and are given to others while
    /// fewer than thirty-two groups are open; there the planner makes a request in
    /// the round
    /// after a seal, in the same tick. At the end every group is at the ring's wish
    /// without the dead node, every chain is sealed, and nothing more is written.
    async fn a_dead_holder(factor: u8) {
        let mut cluster = Cluster::start(5, factor).await;
        cluster.never_lead(&[4]);
        cluster.formed(5).await;
        cluster.arm().await;
        cluster.settle().await;
        let before = cluster.ring_sets();
        let held: Vec<(GroupId, usize)> = (before.iter())
            .filter(|(_, set)| cluster.index_of(&set[0]) == 4)
            .map(|(group, set)| (*group, cluster.index_of(&set[1])))
            .collect();
        assert!(held.len() > 20, "{} groups", held.len());
        // Records the dead holder will have acknowledged, on three of its groups.
        let keys: Vec<(GroupId, String, usize)> = (held.iter().take(3))
            .map(|(group, heir)| (*group, key_in(*group), *heir))
            .collect();
        for (_, key, _) in &keys {
            assert_eq!(cluster.append_when_ready(4, key, b"before").await, 1);
            assert_eq!(cluster.append_when_ready(4, key, b"and again").await, 2);
        }
        // The node that stops is not the lease leader: the case is about a holder,
        // and a leader that stopped would add an election to it.
        let others = [0, 1, 2, 3];
        until("the lease leader is the node that is to stop", 30, || {
            cluster.leader_among(&others).is_some()
        })
        .await;
        let after_seal = |cluster: &Cluster| -> u64 {
            let made = |at: &usize| cluster.nodes[*at].parts.planner.shown().after_seal;
            others.iter().map(made).sum()
        };
        let made_before = after_seal(&cluster);

        let watch = cluster.watch();
        cluster.kill(4).await;
        // The first live member has each group, and serves what was acknowledged.
        taken_over(&cluster, &held, tokio::time::Instant::now()).await;
        for (_, key, heir) in &keys {
            assert_eq!(cluster.append_when_ready(*heir, key, b"after").await, 3);
            let served = cluster.read(*heir, key).await.expect("a read");
            let records: Vec<&[u8]> = served.iter().map(|(_, record)| record.as_slice()).collect();
            assert_eq!(records, [&b"before"[..], b"and again", b"after"]);
        }
        cluster.at_rest().await;
        let seen = watch.end();
        // One set change moved every group the dead node held.
        assert_eq!(seen.for_dead_holder, held.len(), "{seen:?}");
        // What is looked at is the most that were open at one of the watch's looks,
        // against the most that the rule allows. A pair that lost its follower
        // cannot write, so at factor 2 the rule opens every group that named the
        // dead node, at once. At factor 3 it opens those the node held, and gives
        // out a place it had as a follower, a repair, only while fewer than
        // thirty-two groups are open.
        let named = |set: &&Vec<NodeId>| set.iter().any(|name| cluster.index_of(name) == 4);
        let most = match factor {
            2 => before.values().filter(named).count(),
            _ => held.len().max(OPEN_REPAIRS_MAX),
        };
        assert!(
            seen.open > 0 && seen.open <= most,
            "{seen:?}, at most {most}"
        );
        // At factor 3 a place the dead node had as a follower is given out in the
        // round after the seal that made room for it. At factor 2 nothing waits for
        // a seal, and no request is made in such a round.
        let made = after_seal(&cluster) - made_before;
        assert_eq!(
            made > 0,
            factor == 3,
            "{made} requests in a round after a seal"
        );
        // Nobody is where the dead node was, and nothing more is written.
        let state = cluster.nodes[0].parts.lease_store.state();
        let dead = raft_id(&cluster.nodes[4].name);
        let names_dead = |group: GroupId| {
            let agreed = state.view(group).agreed;
            agreed.is_some_and(|agreed| agreed.set.contains(&dead))
        };
        assert!(!(0..NUM_GROUPS).any(names_dead));
        let last = cluster.last_log();
        // SETTLE(cut-dead-holder-rests): the claim is a negative, that nothing more
        // is written once every group is moved and sealed. Ten ticks pass.
        tokio::time::sleep(PLAN_TICK * 10).await;
        assert_eq!(cluster.last_log(), last, "the lease log grew at rest");
        for (_, key, heir) in &keys {
            assert_eq!(cluster.held(*heir, key), 3);
        }
        cluster.stop().await;
    }

    /// A carry, its seal and an emptied copy, across a cut. A group's holder is cut
    /// off alone. The larger side gives the group to the first of its other
    /// members; while the earlier set is still unsealed there, a record is appended
    /// to one key, another key is truncated and a third is removed. Then the planner
    /// seals. All that time the cut-off node's rows stay as they were and its own
    /// state still calls it the holder; and on the larger side it stays in the lease
    /// group for as long as a set or an unsealed earlier set names it, and is
    /// dropped once none does. After the heal it applies what it missed, its rows of
    /// the group are emptied before it is given the group again, and the group
    /// comes back to it as the ring wishes. Its present holder then serves the
    /// appended record, the truncated key as it was truncated, and nothing of the
    /// removed key: what the cut-off node still held of it did not come back.
    #[tokio::test(start_paused = true)]
    async fn a_carry_its_seal_and_an_emptied_copy_across_a_cut() {
        let mut cluster = Cluster::start(5, 3).await;
        cluster.never_lead(&[4]);
        cluster.formed(5).await;
        cluster.arm().await;
        cluster.settle().await;
        let others = [0, 1, 2, 3];
        let sets = cluster.ring_sets();
        let held = |(_, set): &(&GroupId, &Vec<NodeId>)| cluster.index_of(&set[0]) == 4;
        let (group, set) = sets.iter().find(held).expect("a group the node holds");
        let (group, heir) = (*group, cluster.index_of(&set[1]));
        let members: Vec<usize> = set.iter().map(|name| cluster.index_of(name)).collect();
        let keys = keys_in(group, 3);
        for key in &keys {
            for (n, record) in [b"1", b"2", b"3"].into_iter().enumerate() {
                let offset = cluster.append_when_ready(4, key, record).await;
                assert_eq!(usize::try_from(offset), Ok(n + 1), "{key}");
            }
            until("a member never took the three records", 60, || {
                members.iter().all(|at| cluster.held(*at, key) == 3)
            })
            .await;
        }
        until("the lease leader is the node that is cut off", 30, || {
            cluster.leader_among(&others).is_some()
        })
        .await;

        cluster.cut(&[4], &others);
        cluster.bury(&[4], &others);
        cluster.bury(&others, &[4]);
        until("the larger side never took the group over", 30, || {
            cluster.holder(0, group) == Some(heir)
        })
        .await;
        // The planner stands off, so that the earlier set stays unsealed while the
        // new holder is written to.
        cluster.set_mode(&others, Mode::Off);
        // SETTLE(cut-planner-stands-off): the mode holds from a planner's next round
        // on, and a request that was on its way commits at once in a lease group
        // that works. Two ticks pass; the chain is looked at before the writes and
        // after them, so a seal that came late all the same is seen.
        tokio::time::sleep(2 * PLAN_TICK).await;
        let chain = |cluster: &Cluster| {
            let leader = cluster.leader_among(&others).expect("a leader");
            leader.parts.lease_store.state().chain_len(group)
        };
        // The case's setup, and not its rule: the set change has to be unsealed when
        // the planner stands off. A seal needs a read of the carry's record, which
        // the planner asks for in a later tick than the one of the set change.
        assert!(chain(&cluster) > 0, "sealed before the planner stood off");
        assert_eq!(cluster.append_when_ready(heir, &keys[0], b"4").await, 4);
        cluster
            .truncate(heir, &keys[1], 2)
            .await
            .expect("a truncation");
        cluster.remove(heir, &keys[2]).await.expect("a removal");
        assert!(chain(&cluster) > 0, "sealed while the planner stood off");
        // The cut-off node: its rows are as they were, and it calls itself the holder.
        for key in &keys {
            assert_eq!(cluster.held(4, key), 3, "{key}");
        }
        assert_eq!(cluster.holder(4, group), Some(4));

        // The planner goes on: it seals, and gives the dead node's other places to
        // others. For as long as a set or an unsealed earlier set names the dead
        // node it stays in the lease group, and when none does it is dropped.
        cluster.set_mode(&others, Mode::Moving);
        cluster.dropped_once_unnamed(&others, 4).await;
        assert_eq!(
            cluster.nodes[0].parts.lease_store.state().chain_len(group),
            0
        );
        for key in &keys {
            assert_eq!(cluster.held(4, key), 3, "{key}");
        }

        // The heal. The node's rows of the group are emptied before the group is
        // its own again, and then the group comes back to it.
        cluster.heal(&[4], &others);
        until(
            "the node's rows of a group it left were never emptied",
            120,
            || keys.iter().all(|key| cluster.held(4, key) == 0),
        )
        .await;
        // Emptied, and at that moment the group is not yet its own again.
        assert_ne!(cluster.holder(0, group), Some(4), "its own before emptied");
        cluster.at_rest().await;
        let holder = cluster.holder(0, group).expect("a holder");
        assert_eq!(holder, 4, "the ring wishes the group back");
        let record = |offset: u64, record: &[u8]| (offset, record.to_vec());
        let first = cluster.read_when_ready(holder, &keys[0]).await;
        let wanted = [b"1", b"2", b"3", b"4"].map(|text| text.to_vec());
        assert_eq!(first, (1..).zip(wanted).collect::<Vec<_>>());
        assert_eq!(
            cluster.read_when_ready(holder, &keys[1]).await,
            [record(3, b"3")]
        );
        assert_eq!(cluster.read_when_ready(holder, &keys[2]).await, []);
        cluster.stop().await;
    }

    /// A node that every set names is cut off, with no spare to take its places:
    /// three nodes at factor 3. It stays in the lease group as a non-voter. Then it
    /// loses everything it had on disk, lease log and copies, and comes back under
    /// its name. The same leader feeds it the lease log from the first entry: its
    /// driver had given the lease group leave for that node's log to start over,
    /// which without the leave the lease group takes for a fault. No election
    /// stands in for that: the term is the same at the end, the leader has let go
    /// of no entry, and the node holds no snapshot. The node gets its fences and its
    /// copies are filled again. The group that is looked at gets one new epoch
    /// under the holder it has, and no second one, and the cluster comes to rest at
    /// the ring's wish. What was acknowledged before the node left and while it was
    /// away is on its copy again.
    #[tokio::test(start_paused = true)]
    async fn a_named_node_that_lost_its_disk_is_fed_again_and_filled() {
        let mut cluster = Cluster::start(3, 3).await;
        cluster.never_lead(&[2]);
        cluster.formed(3).await;
        cluster.arm().await;
        cluster.settle().await;
        let others = [0, 1];
        let sets = cluster.ring_sets();
        let follows = |(_, set): &(&GroupId, &Vec<NodeId>)| cluster.index_of(&set[0]) == 0;
        let (group, _) = sets
            .iter()
            .find(follows)
            .expect("a group the first node holds");
        let key = key_in(*group);
        assert_eq!(cluster.append_when_ready(0, &key, b"before").await, 1);
        until("a member never took the first record", 60, || {
            (0..3).all(|at| cluster.held(at, &key) == 1)
        })
        .await;
        until("the lease leader is the node that is cut off", 30, || {
            cluster.leader_among(&others).is_some()
        })
        .await;
        let leader = cluster
            .leader_among(&others)
            .expect("a leader")
            .name
            .clone();
        let term = |cluster: &Cluster| {
            let raft = cluster.node(&leader).parts.plane.raft();
            raft.metrics().borrow_watched().current_term
        };
        let (term_before, epoch_before) = (term(&cluster), cluster.epoch(0, *group));

        cluster.cut(&[2], &others);
        cluster.bury(&[2], &others);
        cluster.bury(&others, &[2]);
        // It is no voter any more, and it is still a member: every set names it.
        let away = raft_id(&cluster.nodes[2].name);
        let kept = |cluster: &Cluster| {
            let view = raft_view(cluster.node(&leader).parts.plane.raft());
            view.nodes.contains(&away) && !view.voters.contains(&away)
        };
        until("the node was not made a non-voter", 60, || kept(&cluster)).await;
        assert_eq!(cluster.append_when_ready(0, &key, b"while away").await, 2);
        // SETTLE(cut-kept-while-named): the claim is a negative, that a node every
        // set names is not dropped. Ten of the driver's ticks pass.
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(kept(&cluster), "a named node was dropped");

        cluster.rebuild(2, 3).await;
        cluster.never_lead(&[2]);
        assert!(!cluster.nodes[2].parts.lease_store.is_armed());
        cluster.heal(&[2], &others);
        until(
            "the node that lost its lease log was not fed again",
            120,
            || cluster.nodes[2].parts.lease_store.is_armed(),
        )
        .await;
        // The group of a copy that was lost gets a new epoch, once the copy is
        // filled, under the holder it has. It comes with the planner's next read
        // of the copies, some ticks after the lease log has reached the node.
        until("the group of a lost copy got no new epoch", 300, || {
            cluster.epoch(0, *group) > epoch_before
        })
        .await;
        // One new epoch, and not a second: the epoch is taken here, before the
        // cluster comes to rest, and compared at the end. Two cannot lie between
        // two of these looks: a change for a lost copy is made only with no chain
        // open, so a second one needs the seal of the first, and a seal needs a
        // read of the carry's record at a later tick.
        let epoch = cluster.epoch(0, *group);
        assert_eq!(cluster.holder(0, *group), Some(0), "the holder changed");
        cluster.at_rest().await;
        // SETTLE(cut-one-new-epoch): the claim is a negative, that no second epoch
        // follows. More ticks pass than lie between two reads of the copies.
        tokio::time::sleep(70 * PLAN_TICK).await;
        assert_eq!(cluster.epoch(0, *group), epoch, "a second new epoch");
        // The same node led throughout, in the same term: no election stood in for
        // the leave.
        let leads = cluster.leader_among(&others).expect("a leader");
        assert_eq!(leads.name, leader);
        assert_eq!(term(&cluster), term_before, "an election in between");
        // It was fed the log itself, from the first entry: the leader has let go
        // of no entry, and the node holds no snapshot. Neither node writes enough
        // entries here for a snapshot of its own; a snapshot policy that fires
        // sooner would fail these two lines, and not the rule.
        let of = |at: usize| cluster.nodes[at].parts.plane.raft().metrics();
        let leaders = of(cluster.index_of(&leader)).borrow_watched().clone();
        assert_eq!(leaders.purged, None, "the leader had let entries go");
        assert_eq!(of(2).borrow_watched().snapshot, None, "fed by a snapshot");
        // Its store has its fences.
        let filled = |copies: &ReplicaState| copies.filled();
        let filled = cluster.nodes[2].parts.plane.with_copies(filled);
        assert!(filled, "the node's store was never given its fences");
        let holder = cluster.holder(0, *group).expect("a holder");
        let served = cluster.read_when_ready(holder, &key).await;
        let wanted = [(1, b"before".to_vec()), (2, b"while away".to_vec())];
        assert_eq!(served, wanted);
        assert_eq!(cluster.held(2, &key), 2, "the node's copy was not filled");
        cluster.stop().await;
    }

    /// The term node `at` is in.
    fn term_of(cluster: &Cluster, at: usize) -> u64 {
        let raft = cluster.nodes[at].parts.plane.raft();
        raft.metrics().borrow_watched().current_term
    }

    /// Wait until node `at` leads and has applied an entry of its own term, and
    /// fail if its planner plans before that. Its lease store is made slow from the
    /// look that sees it in a term after `before`: each write of the store that
    /// begins from then on waits eight seconds, and the applying of its first entry
    /// is among them.
    ///
    /// Gives how many of these looks saw it lead, with a quorum that answers it,
    /// before that entry was applied, and how many times its planner looked
    /// between two such looks. A look that saw it lead with no quorum answering,
    /// as while its slow store holds the lease group up, counts for neither.
    async fn led_before_its_terms_entry(cluster: &Cluster, at: usize, before: u64) -> (u32, u64) {
        let slow = Duration::from_secs(8);
        let board = cluster.nodes[at].parts.planner.clone();
        let leads = || raft_view(cluster.nodes[at].parts.plane.raft()).is_leader;
        let (mut waited, mut looks, mut slowed) = (0, 0, false);
        let mut answered: Option<u64> = None;
        // The election, and then a handful of slow writes: the vote, the first
        // entry, what is applied, and an entry of the driver's between them.
        let deadline = tokio::time::Instant::now() + 10 * slow;
        while !(leads() && cluster.applied_own_term(at)) {
            if term_of(cluster, at) > before && !slowed {
                cluster.slow_lease_store(at, slow);
                slowed = true;
            }
            let waits = tokio::time::Instant::now() < deadline;
            assert!(waits, "no entry of its term");
            let shown = board.shown();
            assert!(!shown.plans, "it plans before an entry of its own term");
            let leads_heard = cluster.leader_among(&[at]).is_some();
            if leads_heard {
                waited += 1;
                looks += answered.map_or(0, |before| shown.looks - before);
            }
            answered = leads_heard.then_some(shown.looks);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        (waited, looks)
    }

    /// Wait until each of `placed`, a group with the epoch and the set a change
    /// gave it, has its chain sealed by node `at`'s state, and fail if it is not as
    /// the change left it at the look that first sees it sealed. The caller keeps
    /// the planner from every set change meanwhile: it stands still, and seals.
    async fn sealed_as_placed(
        cluster: &Cluster,
        at: usize,
        mut placed: Vec<&(GroupId, Option<Epoch>, Vec<usize>)>,
    ) {
        let deadline = tokio::time::Instant::now() + Duration::from_mins(2);
        while !placed.is_empty() {
            let waits = tokio::time::Instant::now() < deadline;
            assert!(waits, "{} groups were never sealed", placed.len());
            let state = cluster.nodes[at].parts.lease_store.state();
            placed.retain(|(group, epoch, set)| {
                let open = state.chain_len(*group) > 0;
                if !open {
                    let now = (cluster.epoch(at, *group), cluster.set_of(at, *group));
                    assert_eq!(now, (*epoch, set.clone()), "group {group} moved again");
                }
                open
            });
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// The lease leader dies between a set change and its seal, and the node that
    /// leads next plans nothing before it has applied an entry of its own term.
    ///
    /// A holder is stopped, and the leader's planner moves its groups by one set
    /// change. At the look that sees that change the leader is stopped too, before
    /// any seal: a seal needs a record of the carry, which the planner reads in a
    /// later tick. One node is left that can be elected, and its lease store is made
    /// slow, so that it leads, with a quorum that answers it, for seconds before
    /// the first entry of its own term is applied. In those seconds its planner
    /// looks at every tick and plans at none. Then the store is fast again, and the
    /// new leader plans: seals only at first, as the case tells it to stand still.
    ///
    /// Two nodes of five are gone then, at factor 3. A group that the first set
    /// change moved to nodes that all still run is sealed by the new leader as that
    /// change left it, at the same epoch over the same set: it was moved once. Then
    /// the planner moves. What the dead holder had acknowledged in a group that the
    /// dead leader was no member of is served. And when the lease log has come to
    /// rest, the groups that are held are held as unread, each of them named both
    /// dead nodes, one as its holder, so that one copy of three is left and nobody
    /// can read it, and no chain is open but a held group's.
    #[tokio::test(start_paused = true)]
    async fn a_leader_that_dies_between_a_set_change_and_its_seal() {
        let mut cluster = Cluster::start(5, 3).await;
        // Node 0 founds the group and leads it; of the others only node 1 stands
        // in an election.
        cluster.never_lead(&[2, 3, 4]);
        cluster.formed(5).await;
        cluster.arm().await;
        cluster.settle().await;
        let before = cluster.ring_sets();
        let held: Vec<(GroupId, usize)> = (before.iter())
            .filter(|(_, set)| cluster.index_of(&set[0]) == 4)
            .map(|(group, set)| (*group, cluster.index_of(&set[1])))
            .collect();
        assert!(held.len() > 20, "{} groups", held.len());
        // Records in groups the leader is no member of: two of their three copies
        // are left at the end.
        let sets: BTreeMap<GroupId, Vec<usize>> = (before.iter())
            .map(|(group, set)| {
                (
                    *group,
                    set.iter().map(|name| cluster.index_of(name)).collect(),
                )
            })
            .collect();
        let names = |group: &GroupId, node: usize| sets[group].contains(&node);
        let keys: Vec<(GroupId, String)> = (held.iter())
            .filter(|(group, _)| !names(group, 0))
            .take(3)
            .map(|(group, _)| (*group, key_in(*group)))
            .collect();
        assert_eq!(keys.len(), 3, "groups of the holder without the leader");
        for (_, key) in &keys {
            assert_eq!(cluster.append_when_ready(4, key, b"before").await, 1);
        }
        until("the founder does not lead the lease group", 30, || {
            cluster.leader_among(&[0]).is_some()
        })
        .await;

        cluster.kill(4).await;
        let (first, heir) = held[0];
        until(
            "the leader never moved the dead holder's groups",
            30,
            || cluster.holder(0, first) == Some(heir),
        )
        .await;
        // The set change is in, and no seal: the leader stops here.
        let placed: Vec<(GroupId, Option<Epoch>, Vec<usize>)> = (held.iter())
            .map(|(group, _)| (*group, cluster.epoch(0, *group), cluster.set_of(0, *group)))
            .collect();
        let state = cluster.nodes[0].parts.lease_store.state();
        let open = held.iter().filter(|(group, _)| state.chain_len(*group) > 0);
        assert_eq!(open.count(), held.len(), "a seal before the leader stopped");
        // Node 1's lease store is slow from here. A little at first: the vote it
        // gives itself has to be written within the time an election lasts.
        let term_before = term_of(&cluster, 1);
        cluster.slow_lease_store(1, Duration::from_millis(300));
        // When it plans, it seals and changes no set, until the case has looked at
        // the seals.
        cluster.set_mode(&[1], Mode::Still);
        cluster.kill(0).await;
        // Node 1 leads, and a quorum answers it, before it has applied an entry of
        // its own term. Its planner looks, and plans nothing. The case shows
        // nothing unless the planner looked twice while that stood.
        let (waited, looks) = led_before_its_terms_entry(&cluster, 1, term_before).await;
        assert!(
            waited >= 40 && looks >= 2,
            "{waited} looks of the case, {looks}"
        );

        cluster.slow_lease_store(1, Duration::ZERO);
        let board = cluster.nodes[1].parts.planner.clone();
        until("the new leader never planned", 60, || board.shown().plans).await;
        // Moved once: a group whose new members all run is sealed as the first set
        // change left it.
        let runs = |set: &Vec<usize>| set.iter().all(|at| cluster.running().contains(at));
        let once: Vec<_> = placed.iter().filter(|(_, _, set)| runs(set)).collect();
        assert!(once.len() > 5, "{} groups to tell by", once.len());
        sealed_as_placed(&cluster, 1, once).await;
        cluster.set_mode(&[1], Mode::Moving);
        for (group, key) in &keys {
            until("a group of the dead holder was never sealed", 120, || {
                let state = cluster.nodes[1].parts.lease_store.state();
                state.chain_len(*group) == 0
            })
            .await;
            let holder = cluster.holder(1, *group).expect("a holder");
            let served = cluster.read_when_ready(holder, key).await;
            assert_eq!(served, [(1, b"before".to_vec())], "{key}");
        }
        // When nothing more is asked of the lease group: one copy left of three is
        // held, and named so, and nothing else is held, and no chain is open but a
        // held group's. Not every group with one copy left is held: one whose new
        // holder had carried in the moment before the leader stopped is read by
        // the record of that carry.
        cluster.log_stands().await;
        let lost_two = |group: &GroupId| {
            let holder = sets[group][0];
            names(group, 0) && names(group, 4) && (holder == 0 || holder == 4)
        };
        let (holds, state) = (
            board.shown().holds,
            cluster.nodes[1].parts.lease_store.state(),
        );
        assert!(!holds.is_empty(), "no group is held");
        for (group, hold) in &holds {
            let unread = matches!(hold, Hold::Unread(_)) && lost_two(group);
            assert!(unread, "group {group} is held as {hold:?}");
        }
        let open = (0..NUM_GROUPS).filter(|group| state.chain_len(*group) > 0);
        let loose: Vec<GroupId> = open.filter(|group| !holds.contains_key(group)).collect();
        assert_eq!(loose, [], "a chain is open and its group is not held");
        cluster.stop().await;
    }

    /// A leader that is cut off from the lease group with a set change on its way
    /// loses the lead, its board comes to rest, and what it had on its way changes
    /// nothing when it arrives late.
    ///
    /// What the leader sends in the lease group is kept at the others, and what
    /// they send reaches it. A holder is stopped: the leader's planner asks for the
    /// set change, a request in its lease log that no other log has. The one other
    /// node that can be elected is, and the old leader follows it, in its term.
    /// Its planner's board is at rest then, and none of its requests was answered
    /// as committed since the cut. The new leader moves the dead holder's groups.
    /// Its planner is told to stand off, and the frames that were kept are let go:
    /// the old leader's entries of its term, the set change among them. No group's
    /// lease, set or chain is other than before on the three other nodes, and the
    /// new leader leads on in its term. Two things stand behind that, the lease
    /// group's refusal of an entry of an earlier term and the epoch each change
    /// names, and the case sees the outcome, not which of the two. Then the
    /// planner goes on, the cluster comes to rest, and the old leader has applied
    /// the same state and holds as many requests in its log: its own is gone.
    #[tokio::test(start_paused = true)]
    async fn a_leader_that_lost_the_lead_rests_and_its_late_request_changes_nothing() {
        let mut cluster = Cluster::start(5, 3).await;
        cluster.never_lead(&[2, 3, 4]);
        cluster.formed(5).await;
        cluster.arm().await;
        cluster.settle().await;
        let before = cluster.ring_sets();
        let held: Vec<(GroupId, usize)> = (before.iter())
            .filter(|(_, set)| cluster.index_of(&set[0]) == 4)
            .map(|(group, set)| (*group, cluster.index_of(&set[1])))
            .collect();
        // A group whose second member is not the leader: the new leader gets no
        // answer of the old one while its frames are kept, and passes it over as an
        // heir.
        let (first, heir) = *(held.iter())
            .find(|(_, second)| *second != 0)
            .expect("a group of the holder that the leader is not second in");
        let key = key_in(first);
        assert_eq!(cluster.append_when_ready(4, &key, b"before").await, 1);
        until("the founder does not lead the lease group", 30, || {
            cluster.leader_among(&[0]).is_some()
        })
        .await;
        let old = cluster.nodes[0].parts.planner.clone();
        until("the leader does not plan", 30, || old.shown().plans).await;
        // Nothing of the leader's is on its way when the cut comes: the lease log
        // has stood, and no wait lies between this look and the cut.
        cluster.log_stands().await;
        let proposed = old.shown().proposed;

        cluster.keep_leases(0, &[1, 2, 3]);
        cluster.kill(4).await;
        // Its planner asks for the set change: a request that no other log has.
        until("the cut-off leader asked for no set change", 10, || {
            cluster.set_requests(0) == cluster.set_requests(1) + 1
        })
        .await;
        until("the node that can be elected was not", 60, || {
            cluster.leader_among(&[1]).is_some()
        })
        .await;
        let follows = |cluster: &Cluster| {
            let metrics = cluster.nodes[0].parts.plane.raft().metrics();
            let leader = metrics.borrow_watched().current_leader;
            let new = raft_id(&cluster.nodes[1].name);
            leader == Some(new) && term_of(cluster, 0) == term_of(cluster, 1)
        };
        until("the old leader never followed the new one", 60, || {
            follows(&cluster)
        })
        .await;
        // The lead is lost: the board rests, and nothing it asked for was answered
        // as committed.
        until("the old leader's board never came to rest", 30, || {
            !old.shown().plans
        })
        .await;
        let shown = old.shown();
        assert!(shown.holds.is_empty(), "{:?}", shown.holds);
        assert_eq!(shown.proposed, proposed, "a request of its own committed");

        until(
            "the new leader never moved the dead holder's groups",
            60,
            || cluster.holder(1, first) == Some(heir),
        )
        .await;
        cluster.set_mode(&[1], Mode::Off);
        // SETTLE(cut-new-leader-stands-off): the mode holds from the planner's next
        // round on. Two ticks pass, so that what follows is not the planner's doing.
        tokio::time::sleep(2 * PLAN_TICK).await;
        let versions = |cluster: &Cluster, at: usize| {
            let state = cluster.nodes[at].parts.lease_store.state();
            let of = |group| (state.version(group), state.chain_len(group));
            (0..NUM_GROUPS).map(of).collect::<Vec<_>>()
        };
        let others = [1, 2, 3];
        let stood = others.map(|at| versions(&cluster, at));
        let term = term_of(&cluster, 1);
        let kept = cluster.let_go(0, &others);
        assert!(kept > 0, "nothing of the old leader was kept");
        // SETTLE(cut-late-request): the claim is a negative, that what the old
        // leader had on its way changes nothing. Five ticks pass.
        tokio::time::sleep(5 * PLAN_TICK).await;
        let stand = others.map(|at| versions(&cluster, at));
        assert!(stand == stood, "the late request changed a group");
        let leads = cluster.leader_among(&[1]).is_some();
        assert!(leads && term_of(&cluster, 1) == term, "the lead changed");
        assert_eq!(
            old.shown().proposed,
            proposed,
            "a late answer to its request"
        );

        cluster.set_mode(&[1], Mode::Moving);
        cluster.at_rest().await;
        until(
            "the old leader never applied the new leader's state",
            60,
            || versions(&cluster, 0) == versions(&cluster, 1),
        )
        .await;
        // Its log is the new leader's: the last entry each has applied is the
        // same one, and it holds as many requests. Its own is gone.
        let applied = |cluster: &Cluster, at: usize| {
            let raft = cluster.nodes[at].parts.plane.raft();
            raft.metrics().borrow_watched().last_applied
        };
        until("the old leader's log is not the new leader's", 60, || {
            let same = applied(&cluster, 0) == applied(&cluster, 1);
            same && cluster.set_requests(0) == cluster.set_requests(1)
        })
        .await;
        let holder = cluster.holder(1, first).expect("a holder");
        let served = cluster.read_when_ready(holder, &key).await;
        assert_eq!(served, [(1, b"before".to_vec())]);
        cluster.stop().await;
    }

    /// One read of the planner at a time: while one is under way no other begins,
    /// however many come due meanwhile.
    ///
    /// The others see a holder dead that still runs, and the leader's planner
    /// moves its groups. At the look that sees the change the planner is told to
    /// stand off, so that no seal follows and the groups' records are asked for
    /// every two ticks from then on. Then one node falls silent: its links are up
    /// and carry nothing, and every read that asks one of its copies waits five
    /// seconds for each answer that does not come. With every member answering, a
    /// read begins about every second tick, eight and more in twenty. With the one
    /// silent, over sixty ticks, the planner begins no more reads than one every
    /// five seconds, where one every two ticks came due; and it does begin some.
    /// Then the node speaks again, the holder is seen alive, the planner goes on,
    /// and the cluster comes to rest with the holder's group back at it.
    #[tokio::test(start_paused = true)]
    async fn the_planner_reads_one_read_at_a_time() {
        let cluster = Cluster::start(5, 3).await;
        cluster.never_lead(&[1, 2, 3, 4]);
        cluster.formed(5).await;
        cluster.arm().await;
        cluster.settle().await;
        let before = cluster.ring_sets();
        let held: Vec<GroupId> = (before.iter())
            .filter(|(_, set)| cluster.index_of(&set[0]) == 4)
            .map(|(group, _)| *group)
            .collect();
        // Groups the node holds that node 3 is a member of: their copies on node 3
        // are what a read will wait for.
        let with_silent = |group: &&GroupId| {
            before[*group]
                .iter()
                .any(|name| cluster.index_of(name) == 3)
        };
        assert!(held.iter().filter(with_silent).count() > 5);
        let (first, heir) = (held[0], cluster.index_of(&before[&held[0]][1]));
        let others = [0, 1, 2, 3];
        cluster.bury(&others, &[4]);
        until(
            "the leader never moved the groups of the node seen dead",
            30,
            || cluster.holder(0, first) == Some(heir),
        )
        .await;
        cluster.set_mode(&[0], Mode::Off);
        // SETTLE(cut-reads-begin): the carries end, and the planner's reads of
        // their records are under way, before the node falls silent. Five ticks.
        tokio::time::sleep(5 * PLAN_TICK).await;
        let state = cluster.nodes[0].parts.lease_store.state();
        let open = held.iter().filter(|group| state.chain_len(**group) > 0);
        assert_eq!(
            open.count(),
            held.len(),
            "a seal though the planner stands off"
        );

        // With every member answering, a read begins about every second tick: the
        // wait that follows comes with the silence, and of nothing else.
        let board = cluster.nodes[0].parts.planner.clone();
        let began = board.shown().reads;
        // SETTLE(cut-reads-answered): a count over a stretch of time. Twenty ticks.
        tokio::time::sleep(20 * PLAN_TICK).await;
        let answered = board.shown().reads - began;
        assert!(answered >= 6, "{answered} reads begun in twenty ticks");

        cluster.silence(3, &[0, 1, 2, 4]);
        let began = board.shown().reads;
        // SETTLE(cut-one-read): the claim is a count over a stretch of time. Sixty
        // ticks pass, in which a read came due thirty times. A read that waits five
        // seconds and more leaves room for twelve, and thirteen with one that was
        // under way at the start.
        tokio::time::sleep(60 * PLAN_TICK).await;
        let reads = board.shown().reads - began;
        assert!(
            (2..=13).contains(&reads),
            "{reads} reads begun in sixty ticks"
        );

        cluster.speak(3, &[0, 1, 2, 4]);
        cluster.unbury(&others, &[4]);
        cluster.set_mode(&[0], Mode::Moving);
        cluster.at_rest().await;
        // The holder is seen alive again: the ring wishes its group back to it. The
        // planner goes by the ring's wish, not by who holds a group now.
        assert_eq!(
            cluster.holder(0, first),
            Some(4),
            "the group did not come back"
        );
        cluster.stop().await;
    }

    /// Every group's lease, set, tenure and chain, by the lease state node `at` has
    /// applied.
    fn leases_of(cluster: &Cluster, at: usize) -> Vec<crate::lease_raft::LeaseView> {
        let state = cluster.nodes[at].parts.lease_store.state();
        (0..NUM_GROUPS).map(|group| state.view(group)).collect()
    }

    /// Without a quorum of the lease group nothing is planned and no set changes.
    ///
    /// Three of five nodes are stopped, none of them the leader. The leader goes
    /// on saying that it leads, and sees three holders dead. While its lease
    /// still lasts its planner asks for one set change, which goes into its log
    /// and commits nowhere. No quorum answers it: once the lease's time has passed
    /// since the last answer, and the planner has given up on the request it had
    /// out, ten seconds, its board is at rest. From then, at every one of sixty
    /// ticks, the node still says that it leads, no quorum answers it, the board
    /// is at rest and the planner has looked. At the end the lease log is as long
    /// as when the board came to rest, no request of the planner's was taken as
    /// committed, and no group's lease, set, tenure or chain is other than before
    /// the nodes were stopped, on either of the two that are left.
    #[tokio::test(start_paused = true)]
    async fn without_a_quorum_of_the_lease_group_no_set_changes() {
        let mut cluster = Cluster::start(5, 3).await;
        cluster.never_lead(&[1, 2, 3, 4]);
        cluster.formed(5).await;
        cluster.arm().await;
        cluster.settle().await;
        until("the founder does not lead the lease group", 30, || {
            cluster.leader_among(&[0]).is_some()
        })
        .await;
        let board = cluster.nodes[0].parts.planner.clone();
        until("the leader does not plan", 30, || board.shown().plans).await;
        cluster.log_stands().await;
        let (asked_before, proposed) = (cluster.set_requests(0), board.shown().proposed);
        let stood = [0, 1].map(|at| leases_of(&cluster, at));

        // No time passes between the three: nothing commits with two of them gone
        // and the third still there.
        for at in [2, 3, 4] {
            cluster.kill(at).await;
        }
        until(
            "a leader that no quorum answers went on planning",
            30,
            || !board.shown().plans,
        )
        .await;
        // A request about sets, asked while the lease still lasted: one, as the
        // timings stand, the planner's second tick after the three stopped. The
        // driver may have written a change of voters beside it, which commits as
        // little.
        assert!(
            cluster.set_requests(0) > asked_before,
            "it asked for nothing"
        );
        let (log, looks) = (cluster.last_log(), board.shown().looks);
        let leads_unheard = |cluster: &Cluster| {
            let leads = raft_view(cluster.nodes[0].parts.plane.raft()).is_leader;
            leads && cluster.leader_among(&[0]).is_none()
        };
        for tick in 0..60 {
            assert!(
                leads_unheard(&cluster),
                "tick {tick}: it does not lead unheard"
            );
            assert!(!board.shown().plans, "tick {tick}: it plans with no quorum");
            // SETTLE(cut-no-quorum): the claim is a negative, that nothing is planned
            // for as long as no quorum answers. It is looked at once a tick.
            tokio::time::sleep(PLAN_TICK).await;
        }
        let shown = board.shown();
        assert!(
            shown.looks - looks >= 55,
            "the planner looked {} times",
            shown.looks - looks
        );
        assert_eq!(shown.proposed, proposed, "a request was taken as committed");
        assert_eq!(cluster.last_log(), log, "the lease log grew with no quorum");
        let stand = [0, 1].map(|at| leases_of(&cluster, at));
        assert!(stand == stood, "a group changed with no quorum");
        cluster.stop().await;
    }

    /// Wait until the placement of each of `nodes` has `group` at the epoch and the
    /// set that the first node's lease state has for it at that look, and fail when
    /// that takes more than `ticks` from `since`, the moment the lease state changed.
    /// A group without a lease follows nothing: a placement that has none either is
    /// no answer.
    async fn placement_follows(
        cluster: &Cluster,
        nodes: &[usize],
        group: GroupId,
        since: tokio::time::Instant,
        ticks: u32,
    ) {
        let follows = || {
            let leased = cluster
                .epoch(0, group)
                .map(|epoch| (epoch, cluster.set_of(0, group)));
            leased.is_some() && nodes.iter().all(|at| cluster.pushed(*at, group) == leased)
        };
        while !follows() {
            let waits = since.elapsed() <= ticks * PLAN_TICK;
            assert!(
                waits,
                "the placement did not follow the lease state in {ticks} ticks"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Wait until the leader's planner has sealed `group`'s set change, by the first
    /// node's lease state.
    async fn sealed(cluster: &Cluster, group: GroupId) {
        until("the set change was never sealed", 60, || {
            cluster.nodes[0].parts.lease_store.state().chain_len(group) == 0
        })
        .await;
    }

    /// A set change that names a member that is not there stops nothing else.
    ///
    /// Four armed nodes at factor 3. A fifth joins and is absent from its first
    /// moment: `loud`, its links are cut, or else they are up and carry nothing.
    /// The others see it alive. The case gives a group a set with the absent node
    /// in the third place. The holder and its one other member acknowledge an
    /// append. The placement of both has the new set within two ticks where the
    /// node is cut off and within eight where it is silent, so no driver was
    /// stopped at the node it cannot reach, and the planner seals the change. Then
    /// a holder that is there is stopped: the planner moves its groups, and the
    /// placement of the nodes that are left has the new set of one of them within
    /// the same time of the lease state.
    ///
    /// The eight ticks are what a silent member costs a driver's loop today: the
    /// catch-up sweep waits five seconds for its answer inside the loop, on every
    /// node, and the leader two more for a member it has just added. The planner
    /// has a task of its own, and neither of those waits holds its rounds; its
    /// reads wait five seconds for the silent node themselves, and its seals with
    /// them. The case gives the drivers ten ticks with the absent node before its
    /// set change, so that both looks at the placement come after they have met
    /// it.
    async fn an_absent_member(loud: bool) {
        let mut cluster = Cluster::start(4, 3).await;
        cluster.never_lead(&[1, 2, 3]);
        cluster.formed(4).await;
        cluster.arm().await;
        cluster.settle().await;
        until("the founder does not lead the lease group", 30, || {
            cluster.leader_among(&[0]).is_some()
        })
        .await;
        let before = cluster.ring_sets();
        let sets: BTreeMap<GroupId, Vec<usize>> = (before.iter())
            .map(|(group, set)| {
                (
                    *group,
                    set.iter().map(|name| cluster.index_of(name)).collect(),
                )
            })
            .collect();
        // A group with node 3 in the third place, and a group node 3 holds.
        let third = |(_, set): &(&GroupId, &Vec<usize>)| set[2] == 3;
        let (group, set) = sets.iter().find(third).expect("a group with node 3 third");
        let (group, holder, second) = (*group, set[0], set[1]);
        let holds = |(_, set): &(&GroupId, &Vec<usize>)| set[0] == 3;
        let (moved, heir) = sets
            .iter()
            .find(holds)
            .map(|(group, set)| (*group, set[1]))
            .expect("a group node 3 holds");

        let absent = cluster.join(3).await;
        let others = [0, 1, 2, 3];
        if loud {
            cluster.cut(&[absent], &others);
        } else {
            cluster.silence(absent, &others);
        }
        cluster.never_lead(&[absent]);
        // SETTLE(cut-absent-met): every driver has met the absent node before the
        // set change comes: the leader has tried to add it, and a sweep has asked
        // it. Ten ticks pass.
        tokio::time::sleep(10 * PLAN_TICK).await;

        // A driver pushes the lease state's sets to its placement once in a round
        // of its loop, a second long with nothing to wait for. A node whose links
        // are cut fails every request at once. A silent one costs each driver's
        // round the catch-up sweep's wait for an answer, five seconds, when the
        // sweep asks it, and the leader's the two seconds it gives a member it has
        // just added to answer.
        let within = if loud { 2 } else { 8 };
        let wanted = vec![holder, second, absent];
        cluster.place(group, &wanted).await;
        let asked = tokio::time::Instant::now();
        let epoch = cluster.epoch(0, group).expect("a lease");
        placement_follows(&cluster, &[holder, second], group, asked, within).await;
        let pushed = cluster.pushed(holder, group);
        assert_eq!(
            pushed,
            Some((epoch, wanted.clone())),
            "the set that names it"
        );
        // The append is one under the new set: both members have applied it.
        until("a member never applied the set change", 30, || {
            [holder, second]
                .iter()
                .all(|at| cluster.epoch(*at, group) == Some(epoch))
        })
        .await;
        let key = key_in(group);
        assert_eq!(
            cluster
                .append_when_ready(holder, &key, b"with one away")
                .await,
            1
        );
        until("a member never took the record", 30, || {
            cluster.held(holder, &key) == 1 && cluster.held(second, &key) == 1
        })
        .await;
        sealed(&cluster, group).await;
        assert_eq!(cluster.set_of(0, group), wanted, "the set did not stay");

        cluster.kill(3).await;
        until(
            "the planner never moved a group of the node that stopped",
            30,
            || cluster.holder(0, moved) == Some(heir),
        )
        .await;
        // From the look that saw the lease state change. The placement is held
        // against the lease state as it is at each look, so a second change of the
        // group would be followed and not waited out.
        let flipped = tokio::time::Instant::now();
        placement_follows(&cluster, &[0, 1, 2], moved, flipped, within).await;
        sealed(&cluster, moved).await;
        cluster.stop().await;
    }

    /// A set change that names a node whose links are cut stops nothing else.
    #[tokio::test(start_paused = true)]
    async fn a_set_change_that_names_a_node_that_is_cut_off_stops_nothing_else() {
        an_absent_member(true).await;
    }

    /// A set change that names a node that is silent stops nothing else.
    #[tokio::test(start_paused = true)]
    async fn a_set_change_that_names_a_node_that_is_silent_stops_nothing_else() {
        an_absent_member(false).await;
    }

    /// Append three records to each of `keys` through `holder`, and wait until every
    /// node of `set` holds them.
    async fn three_records(cluster: &Cluster, holder: usize, set: &[usize], keys: &[String]) {
        for key in keys {
            for (n, record) in [b"1", b"2", b"3"].into_iter().enumerate() {
                let offset = cluster.append_when_ready(holder, key, record).await;
                assert_eq!(usize::try_from(offset), Ok(n + 1), "{key}");
            }
            until("a member never took the three records", 60, || {
                set.iter().all(|at| cluster.held(*at, key) == 3)
            })
            .await;
        }
    }

    /// Wait until the count that `read` gives has stood for three seconds, and give
    /// it.
    async fn come_to_rest(read: impl Fn() -> u64) -> u64 {
        let mut stood = (read(), tokio::time::Instant::now());
        until("a count never came to rest", 60, || {
            let now = read();
            if now != stood.0 {
                stood = (now, tokio::time::Instant::now());
            }
            stood.1.elapsed() >= Duration::from_secs(3)
        })
        .await;
        stood.0
    }

    /// Wait until node `at` holds `wanted` entries of each of the three `keys`. The
    /// last key was removed while the node held three old records of it: fail if a
    /// look on the way sees another count of it than those three or nothing. The
    /// second was cut back meanwhile: fail if a look sees another count of it than
    /// its three old records, nothing, or what is wanted.
    async fn refilled(cluster: &Cluster, at: usize, keys: &[String], wanted: [usize; 3]) {
        let holds = || [0, 1, 2].map(|key| cluster.held(at, &keys[key]));
        let deadline = tokio::time::Instant::now() + Duration::from_mins(2);
        while holds() != wanted {
            let waits = tokio::time::Instant::now() < deadline;
            assert!(waits, "it holds {:?}, not {wanted:?}", holds());
            let (cut, removed) = (cluster.held(at, &keys[1]), cluster.held(at, &keys[2]));
            assert!(
                removed == 0 || removed == 3,
                "{removed} rows of the removed key"
            );
            let cut_ok = cut == 3 || cut == 0 || cut == wanted[1];
            assert!(cut_ok, "{cut} rows of the key that was cut back");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// A node that is behind on the lease log is named again: it takes no append
    /// of an epoch its lease state has not seen, and when it has caught up it is
    /// emptied of what it held from before, and filled anew.
    ///
    /// A group over three nodes holds three records in each of three keys. From
    /// here the third node hears nothing of the lease group: what the others send
    /// it there is kept, and everything else passes. The case gives the group
    /// another third member, and the planner, which is told to change no set,
    /// seals that. One key gets a record more, one is cut back, one is removed; the
    /// node that is behind still holds three records of each. Then the case gives
    /// the group its first set again; the holder carries the group there and the
    /// planner seals, and what the carry sent the node that is behind is refused.
    /// The holder and the second member acknowledge an append under the set. The
    /// node that is behind refuses it: its store counts one more write that is
    /// ahead of its lease state, and its rows are as they were. Then the lease
    /// group's frames are let go. The node applies both changes, a sixth record is
    /// appended at once, and its copy comes to hold what the holder's holds, record
    /// for record: six records, the one that is left of the key cut back, and
    /// nothing of the key that was removed. At no look in between does it hold
    /// another count of that key than its three old records or none. At the end
    /// the group is given to the node itself, and it serves what was acknowledged.
    /// That last read alone would not show an old row on its copy, a takeover reads
    /// past one; the comparison of the two copies before it does.
    ///
    /// The sixth record is what meets the copy while it still holds its old rows,
    /// which the store's write gate answers by having it emptied first. Nothing in
    /// the case makes the append come before the pass that empties the copy on its
    /// own; it did in every run. Where the pass comes first, the case passes all
    /// the same and does not exercise that rule of the gate.
    #[tokio::test(start_paused = true)]
    async fn a_node_behind_on_the_lease_log_that_is_named_again() {
        let cluster = Cluster::start(5, 3).await;
        cluster.never_lead(&[1, 2, 3, 4]);
        cluster.formed(5).await;
        cluster.arm().await;
        cluster.settle().await;
        until("the founder does not lead the lease group", 30, || {
            cluster.leader_among(&[0]).is_some()
        })
        .await;
        // A group with node 4 in the third place, and a node that is not in it.
        let before = cluster.ring_sets();
        let third = |set: &&Vec<NodeId>| cluster.index_of(&set[2]) == 4;
        let (group, set) = before.iter().find(|(_, set)| third(set)).expect("a group");
        let set: Vec<usize> = set.iter().map(|name| cluster.index_of(name)).collect();
        let (group, holder, second, behind) = (*group, set[0], set[1], 4);
        let other = (0..4)
            .find(|at| !set.contains(at))
            .expect("a node not in the set");
        let keys = keys_in(group, 3);
        three_records(&cluster, holder, &set, &keys).await;
        let chain = |cluster: &Cluster| cluster.nodes[0].parts.lease_store.state().chain_len(group);

        // The planner seals, and changes no set: the sets are the case's.
        cluster.set_mode(&[0], Mode::Still);
        let others = [0, 1, 2, 3];
        for from in others {
            cluster.keep_leases(from, &[behind]);
        }
        cluster.place(group, &[holder, second, other]).await;
        until("the change away from the node was never sealed", 60, || {
            chain(&cluster) == 0
        })
        .await;
        assert_eq!(cluster.append_when_ready(holder, &keys[0], b"4").await, 4);
        cluster
            .truncate(holder, &keys[1], 2)
            .await
            .expect("a truncation");
        cluster.remove(holder, &keys[2]).await.expect("a removal");
        until("the new member never took the fourth record", 60, || {
            cluster.held(other, &keys[0]) == 4
        })
        .await;
        for key in &keys {
            assert_eq!(cluster.held(behind, key), 3, "{key}");
        }

        // Named again, while it is behind. The holder carries the group to the new
        // epoch and the planner seals; neither needs the node that is behind.
        let ahead = |cluster: &Cluster| {
            let admission = cluster.nodes[behind].parts.plane.admission();
            admission.refused_by_gate()[0]
        };
        cluster.place(group, &[holder, second, behind]).await;
        let epoch = cluster.epoch(0, group).expect("a lease");
        until("the change back to the node was never sealed", 60, || {
            chain(&cluster) == 0
        })
        .await;
        assert!(
            cluster.epoch(behind, group) < Some(epoch),
            "it is not behind"
        );
        // What the carry sent it is refused and counted. The count is taken when it
        // has stood for three seconds, so that what it grows by next is the append
        // that follows, as far as a count can say.
        let refused = come_to_rest(|| ahead(&cluster)).await;
        assert_eq!(cluster.append_when_ready(holder, &keys[0], b"5").await, 5);
        until("a member never took the fifth record", 30, || {
            cluster.held(holder, &keys[0]) == 5 && cluster.held(second, &keys[0]) == 5
        })
        .await;
        until(
            "the node behind never refused the append ahead of its lease state",
            30,
            || ahead(&cluster) > refused,
        )
        .await;
        for key in &keys {
            assert_eq!(cluster.held(behind, key), 3, "{key}: its rows changed");
        }

        // It catches up: emptied of what it held, and filled with what the holder
        // holds, record for record.
        for from in others {
            cluster.let_go(from, &[behind]);
        }
        until("the node behind never applied the set change", 30, || {
            cluster.epoch(behind, group) == Some(epoch)
        })
        .await;
        // An append at once, which as a rule meets its copy before the pass that
        // empties it has come round: the copy is named again with rows of before,
        // and takes no write until it is emptied.
        assert_eq!(cluster.append_when_ready(holder, &keys[0], b"6").await, 6);
        let wanted = [6, cluster.held(holder, &keys[1]), 0];
        refilled(&cluster, behind, &keys, wanted).await;
        let rows = |at: usize, key: &String| {
            let plane = &cluster.nodes[at].parts.plane;
            plane.with_copies(|copy| copy.entries(key))
        };
        for key in &keys {
            assert_eq!(rows(behind, key), rows(holder, key), "{key}");
        }

        // The group can be its own: it serves what was acknowledged.
        cluster.place(group, &[behind, holder, second]).await;
        let record = |offset: u64, record: &[u8]| (offset, record.to_vec());
        let served = cluster.read_when_ready(behind, &keys[0]).await;
        let all = [b"1", b"2", b"3", b"4", b"5", b"6"].map(|text| text.to_vec());
        assert_eq!(served, (1..).zip(all).collect::<Vec<_>>());
        let cut_back = cluster.read_when_ready(behind, &keys[1]).await;
        assert_eq!(cut_back, [record(3, b"3")]);
        assert_eq!(cluster.read_when_ready(behind, &keys[2]).await, []);
        cluster.set_mode(&[0], Mode::Moving);
        cluster.at_rest().await;
        cluster.stop().await;
    }

    /// Which node does not vote in the lease group, by the first node's view of it.
    fn non_voter(cluster: &Cluster) -> usize {
        let voters = raft_view(cluster.nodes[0].parts.plane.raft()).voters;
        let is_one = |at: &usize| voters.contains(&raft_id(&cluster.nodes[*at].name));
        let found = (0..cluster.nodes.len()).find(|at| !is_one(at));
        found.expect("a node that does not vote")
    }

    /// The epoch of each of `groups`, by the first node's lease state.
    fn epochs_of(cluster: &Cluster, groups: &[GroupId]) -> Vec<Option<Epoch>> {
        groups
            .iter()
            .map(|group| cluster.epoch(0, *group))
            .collect()
    }

    /// Watch `groups` until each has had `wanted` new epochs, its chain is sealed
    /// and the lease log has stood for five seconds. Fail if a look sees one of
    /// them under another holder than `sets` gives it, no tenure changes, or with
    /// more new epochs than that. Two new epochs of one group cannot lie between
    /// two looks: a second change waits for the seal of the first, and a seal for
    /// a read at a later tick.
    async fn epochs_under_the_same_holder(
        cluster: &Cluster,
        groups: &[GroupId],
        sets: &BTreeMap<GroupId, Vec<usize>>,
        wanted: usize,
    ) {
        let mut seen: Vec<Vec<Option<Epoch>>> = (epochs_of(cluster, groups).into_iter())
            .map(|epoch| vec![epoch])
            .collect();
        let mut log = (cluster.last_log(), tokio::time::Instant::now());
        let deadline = tokio::time::Instant::now() + Duration::from_mins(20);
        loop {
            for (n, group) in groups.iter().enumerate() {
                let holder = cluster.holder(0, *group);
                assert_eq!(
                    holder,
                    Some(sets[group][0]),
                    "group {group}: another holder"
                );
                let epoch = cluster.epoch(0, *group);
                if seen[n].last() != Some(&epoch) {
                    seen[n].push(epoch);
                }
            }
            let last = cluster.last_log();
            if last != log.0 {
                log = (last, tokio::time::Instant::now());
            }
            let counted: Vec<usize> = seen.iter().map(|epochs| epochs.len() - 1).collect();
            assert!(counted.iter().all(|new| *new <= wanted), "{counted:?}");
            let state = cluster.nodes[0].parts.lease_store.state();
            let sealed = groups.iter().all(|group| state.chain_len(*group) == 0);
            let stands = log.1.elapsed() >= Duration::from_secs(5);
            if stands && sealed && counted.iter().all(|new| *new == wanted) {
                break;
            }
            let waits = tokio::time::Instant::now() < deadline;
            assert!(
                waits,
                "new epochs of the groups: {counted:?}, wanted {wanted}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Wait until the store of node `lost` has its fences. Fail if a look before
    /// that sees one of the groups `named`, which name the node, at another epoch
    /// than it `stood` at, or if at no look the leader's planner held every group
    /// of `holds`, which the node holds, for a store without fences.
    async fn nothing_changes_until_fenced(
        cluster: &Cluster,
        lost: usize,
        (named, stood): (&[GroupId], &[Option<Epoch>]),
        holds: &[GroupId],
    ) {
        let board = cluster.nodes[0].parts.planner.clone();
        let waits_for_fences = || {
            let held = board.shown().holds;
            let waits = |group: &GroupId| held.get(group) == Some(&Hold::NotFilled);
            holds.iter().all(waits)
        };
        let fenced = || {
            cluster.nodes[lost]
                .parts
                .plane
                .with_copies(ReplicaState::filled)
        };
        let mut held = false;
        let deadline = tokio::time::Instant::now() + Duration::from_mins(2);
        while !fenced() {
            let waits = tokio::time::Instant::now() < deadline;
            assert!(waits, "its store never got its fences");
            let stands = epochs_of(cluster, named) == stood;
            assert!(stands, "a set change before its store had its fences");
            held |= waits_for_fences();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            held,
            "the planner never held its groups for a store without fences"
        );
    }

    /// Each group's set as the first node's lease state has it, holder first, by
    /// where each node stands among the cluster's nodes.
    fn sets_by_index(cluster: &Cluster) -> BTreeMap<GroupId, Vec<usize>> {
        let agreed = |group| (group, cluster.set_of(0, group));
        (0..NUM_GROUPS).map(agreed).collect()
    }

    /// A member that lost its stores and is back at once, with nobody having seen
    /// it gone.
    ///
    /// Six armed nodes, of which five vote in the lease group. The sixth loses its
    /// lease log and its copies and comes back under its name in the same moment:
    /// no node sees it dead. As a named non-voter it is fed the lease log again,
    /// slowly, by a lease store the case slows for that time. Until its store has
    /// its fences, no group that names it gets a new epoch, and the planner holds
    /// every group it holds for a store without fences.
    /// Then every group it follows in does, under the holder it had, at every look.
    /// At factor 3 that is one new epoch each, with the followers turned round. At
    /// factor 2 it is two: the lost follower is swapped for a spare, and the ring
    /// brings it back when its copy can be named again. No further one follows in
    /// seventy ticks. Never are more groups open than the node held, or
    /// thirty-two. The cluster comes to rest at the planner's wish: the groups the
    /// node held were handed over and are its own again. The node holds again a
    /// record that was acknowledged before. Then the holder of that record's group
    /// is stopped: the group is taken over and the record is served, for which the
    /// copy that was lost has to vouch, at factor 2 as the only one that is left.
    async fn a_member_that_lost_its_stores(factor: u8) {
        let mut cluster = Cluster::start(6, factor).await;
        cluster.never_lead(&[1, 2, 3, 4, 5]);
        cluster.formed(5).await;
        cluster.arm().await;
        cluster.settle().await;
        until("the founder does not lead the lease group", 30, || {
            cluster.leader_among(&[0]).is_some()
        })
        .await;
        let lost = non_voter(&cluster);
        let sets = sets_by_index(&cluster);
        let groups = |named: fn(&[usize], usize) -> bool| -> Vec<GroupId> {
            let named = sets.iter().filter(|(_, set)| named(set, lost));
            named.map(|(group, _)| *group).collect()
        };
        let follows = groups(|set, lost| set[1..].contains(&lost));
        let holds = groups(|set, lost| set[0] == lost);
        assert!(
            follows.len() > 20 && holds.len() > 20,
            "{} and {}",
            follows.len(),
            holds.len()
        );
        // A record in a group it follows in, whose holder is not the lease leader.
        let group = *follows
            .iter()
            .find(|group| sets[*group][0] != 0)
            .expect("a group");
        let (holder, key) = (sets[&group][0], key_in(group));
        assert_eq!(cluster.append_when_ready(holder, &key, b"before").await, 1);
        until("a member never took the record", 60, || {
            sets[&group].iter().all(|at| cluster.held(*at, &key) == 1)
        })
        .await;
        let named: Vec<GroupId> = follows.iter().chain(&holds).copied().collect();
        let stood = epochs_of(&cluster, &named);
        let watch = cluster.watch();

        let others: Vec<usize> = (0..6).filter(|at| *at != lost).collect();
        cluster.rebuild(lost, factor).await;
        cluster.never_lead(&[lost]);
        cluster.heal(&[lost], &others);
        // Its lease store is slow while it catches up, so that its copies are
        // without their fences for some ticks and the planner sees them so: the
        // groups it holds are held for that, and not handed over.
        cluster.slow_lease_store(lost, Duration::from_secs(2));
        nothing_changes_until_fenced(&cluster, lost, (&named, &stood), &holds).await;
        cluster.slow_lease_store(lost, Duration::ZERO);
        let wanted = if factor == 2 { 2 } else { 1 };
        epochs_under_the_same_holder(&cluster, &follows, &sets, wanted).await;
        cluster.at_rest().await;
        // The groups it held were handed over while its copy was lost, and are its
        // own again: the ring wishes them there, and the cluster is at rest.
        let handed: Vec<_> = holds.iter().map(|group| cluster.epoch(0, *group)).collect();
        let was = &stood[follows.len()..];
        assert!(
            handed.iter().zip(was).all(|(now, was)| now > was),
            "a group it held kept its epoch"
        );
        assert!(holds
            .iter()
            .all(|group| cluster.holder(0, *group) == Some(lost)));
        // No further epoch for the groups it follows in, also when the copies have
        // been read once more.
        let counted = epochs_of(&cluster, &follows);
        // SETTLE(cut-lost-stores-no-more): the claim is a negative. More ticks pass
        // than lie between two reads of the copies.
        tokio::time::sleep(70 * PLAN_TICK).await;
        assert!(
            epochs_of(&cluster, &follows) == counted,
            "a further new epoch"
        );
        let open = watch.end().open;
        assert!(
            open <= holds.len().max(OPEN_REPAIRS_MAX),
            "{open} groups open"
        );
        until("the node's copy was never filled again", 60, || {
            cluster.held(lost, &key) == 1
        })
        .await;

        cluster.kill(holder).await;
        until(
            "the group of the stopped holder was never taken over",
            60,
            || cluster.holder(0, group).is_some_and(|now| now != holder),
        )
        .await;
        let heir = cluster.holder(0, group).expect("a holder");
        assert!(factor != 2 || heir == lost, "node {heir} took it over");
        let served = cluster.read_when_ready(heir, &key).await;
        assert_eq!(served, [(1, b"before".to_vec())]);
        cluster.stop().await;
    }

    /// A member that lost its stores gets its groups a new epoch, at factor 3.
    #[tokio::test(start_paused = true)]
    async fn a_member_that_lost_its_stores_gets_its_groups_a_new_epoch_at_factor_3() {
        a_member_that_lost_its_stores(3).await;
    }

    /// The same at factor 2, where the lost follower is swapped out and comes back.
    #[tokio::test(start_paused = true)]
    async fn a_member_that_lost_its_stores_gets_its_groups_a_new_epoch_at_factor_2() {
        a_member_that_lost_its_stores(2).await;
    }

    /// What a leader's replication holds of a member.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Book {
        /// It keeps no book of the node: it does not lead, or the node is no member.
        Missing,
        /// The node has acknowledged no entry of the lease log.
        Nothing,
        /// The node has acknowledged the log up to this entry.
        UpTo(u64),
    }

    impl Book {
        /// Whether this book holds less of the node than `before` did. A book
        /// that is not there holds neither less nor more.
        fn less_than(self, before: Book) -> bool {
            match (self, before) {
                (Book::Nothing, Book::UpTo(_)) => true,
                (Book::UpTo(now), Book::UpTo(then)) => now < then,
                _ => false,
            }
        }
    }

    /// What the leader, node 0, holds of node `at` in its replication.
    fn acknowledged(cluster: &Cluster, at: usize) -> Book {
        let id = raft_id(&cluster.nodes[at].name);
        let metrics = cluster.nodes[0].parts.plane.raft().metrics();
        let metrics = metrics.borrow_watched();
        let of = (metrics.replication.as_ref()).and_then(|books| books.get(&id));
        match of {
            None => Book::Missing,
            Some(None) => Book::Nothing,
            Some(Some(entry)) => Book::UpTo(entry.index),
        }
    }

    /// The groups node `holder` holds, by `sets`: those that name node `lost`, and
    /// those that do not, each with its next member.
    fn with_and_without(
        sets: &BTreeMap<GroupId, Vec<usize>>,
        holder: usize,
        lost: usize,
    ) -> (Vec<GroupId>, Vec<(GroupId, usize)>) {
        let its = sets.iter().filter(|(_, set)| set[0] == holder);
        let (with, without): (Vec<_>, Vec<_>) = its.partition(|(_, set)| set.contains(&lost));
        let with = with.into_iter().map(|(group, _)| *group).collect();
        let next = |(group, set): (&GroupId, &Vec<usize>)| (*group, set[1]);
        (with, without.into_iter().map(next).collect())
    }

    /// Fail unless each of `groups` was handed to its next member by `sets`, the
    /// sets from before, and is not served there. Each has a newer epoch than it
    /// `stood` at, under that member. The leader's board holds it as one whose
    /// earlier epoch no holder could read. Its holder refuses an append for want
    /// of a quorum: it has the lease, and its takeover cannot read the epoch
    /// before. Every other node of its set that runs refuses as one that does not
    /// hold it.
    async fn handed_on_and_unread(
        cluster: &Cluster,
        groups: &[GroupId],
        sets: &BTreeMap<GroupId, Vec<usize>>,
        stood: &[Option<Epoch>],
    ) {
        let shown = cluster.nodes[0].parts.planner.shown();
        let running = cluster.running();
        for (group, stood) in groups.iter().zip(stood) {
            let (next, epoch) = (sets[group][1], cluster.epoch(0, *group));
            assert_eq!(cluster.holder(0, *group), Some(next), "group {group}");
            assert!(epoch > *stood, "group {group}: {epoch:?}, was {stood:?}");
            let hold = shown.holds.get(group);
            let unread = stood.map(Hold::Unread);
            assert_eq!(hold, unread.as_ref(), "group {group}");
            let set = cluster.set_of(0, *group);
            for at in set.iter().filter(|at| running.contains(at)) {
                let refused = cluster.append(*at, &key_in(*group), b"unread").await;
                let refused = refused.expect_err("an append to a group that is not read");
                let wanted = if *at == next { "NoQuorum" } else { "NotOwner" };
                assert!(
                    refused.starts_with(wanted),
                    "node {at}, group {group}: {refused}"
                );
            }
        }
    }

    /// A holder that stops while another member's copy is lost, before the groups
    /// that name that member have a new epoch.
    ///
    /// Six armed nodes at `factor`, of which five vote. The node that does not vote
    /// loses its stores and is back at once, as in the case above. When the leader
    /// has heard that the node's lease log is gone, while the node's store is
    /// still without its fences and no group that names it has a new epoch, a
    /// holder is stopped: one that is not the leader and has groups the lost node
    /// follows in.
    ///
    /// The stopped holder's groups that do not name the lost node are under their
    /// next member within three ticks, and one of them acknowledges an append.
    /// Those that name it are handed on as well, and are not served. Seventy ticks
    /// after the lost node's store has its fences each of them has a new epoch
    /// under its next member, which is the lost node itself where it stood second,
    /// and at factor 2 always. The leader's board holds each as one whose earlier
    /// epoch no holder could read. Its new holder refuses an append for want of a
    /// quorum, and every other node of its set that runs as one that does not hold
    /// it. A record the stopped holder had acknowledged is on its disk, the copy
    /// that was lost holds nothing of it, and no node that runs serves the key.
    ///
    /// So the lease state can name a node holder whose copy is empty: the planner
    /// hands a dead holder's group to its next member when nothing is known of
    /// that member's copy, and nothing is known for a tick after a store got its
    /// fences. It is the store that keeps such a holder from serving: its takeover
    /// reads the epoch before from copies that vouch for it, and a copy that
    /// stands from a later epoch does not. At factor 3 the follower that holds
    /// the record does not serve it either, holder or not: the read needs both
    /// other members, since an append that only the old holder and the lost copy
    /// took would be gone and nothing would say so.
    ///
    /// The holder is stopped only after the leader has heard of the lost log.
    /// Until then the leader holds the node's acknowledgement from before, takes
    /// it for a member that has caught up, and would make it a voter in the
    /// stopped voter's place with its leave to start over taken back: the limit
    /// the ADR names, which the first draft of this case met.
    async fn a_holder_that_stops_before_the_new_epoch(factor: u8) {
        let mut cluster = Cluster::start(6, factor).await;
        cluster.never_lead(&[1, 2, 3, 4, 5]);
        cluster.formed(5).await;
        cluster.arm().await;
        cluster.settle().await;
        until("the founder does not lead the lease group", 30, || {
            cluster.leader_among(&[0]).is_some()
        })
        .await;
        let lost = non_voter(&cluster);
        let sets = sets_by_index(&cluster);
        let follows = |(_, set): &(&GroupId, &Vec<usize>)| set[0] != 0 && set[1..].contains(&lost);
        let (_, set) = sets.iter().find(follows).expect("a group it follows in");
        let holder = set[0];
        let (with, without) = with_and_without(&sets, holder, lost);
        assert!(
            with.len() > 5 && without.len() > 5,
            "holder {holder}, lost {lost}: {} and {}",
            with.len(),
            without.len()
        );
        let (group, key) = (with[0], key_in(with[0]));
        assert_eq!(cluster.append_when_ready(holder, &key, b"before").await, 1);
        until("a member never took the record", 60, || {
            sets[&group].iter().all(|at| cluster.held(*at, &key) == 1)
        })
        .await;
        let stood = epochs_of(&cluster, &with);

        let others: Vec<usize> = (0..6).filter(|at| *at != lost).collect();
        let had = acknowledged(&cluster, lost);
        assert!(matches!(had, Book::UpTo(_)), "no acknowledgement: {had:?}");
        cluster.rebuild(lost, factor).await;
        cluster.never_lead(&[lost]);
        cluster.heal(&[lost], &others);
        // Its lease store is slow, so that its store is without its fences for
        // some ticks after the leader has heard that its lease log is gone. The
        // leader has heard of it when its book of the node, which it still keeps,
        // holds less than before. With the node's leave standing the library
        // takes the acknowledgement back to nothing. A book that is not there
        // says nothing of the node, and is waited out: it is not there while
        // node 0 does not lead, and a wait that never ends can mean that.
        cluster.slow_lease_store(lost, Duration::from_secs(2));
        let mut heard = had;
        until(
            "the leader's book of the node never held less: it never heard that the \
             node's lease log is gone, or node 0 keeps no book because it does not lead",
            60,
            || {
                heard = acknowledged(&cluster, lost);
                heard.less_than(had)
            },
        )
        .await;
        assert_eq!(
            heard,
            Book::Nothing,
            "the acknowledgement was not taken back"
        );
        let fenced = |cluster: &Cluster| {
            let plane = &cluster.nodes[lost].parts.plane;
            plane.with_copies(ReplicaState::filled)
        };
        assert!(!fenced(&cluster), "its store has its fences already");
        assert!(epochs_of(&cluster, &with) == stood, "a new epoch already");
        cluster.kill(holder).await;
        taken_over(&cluster, &without, tokio::time::Instant::now()).await;
        let (served, heir) = without[0];
        assert_eq!(
            cluster
                .append_when_ready(heir, &key_in(served), b"after")
                .await,
            1
        );
        cluster.slow_lease_store(lost, Duration::ZERO);
        until("its store never got its fences", 120, || fenced(&cluster)).await;
        // SETTLE(cut-holder-stops-unread): the claim is a negative, that the groups
        // are not served. More ticks pass than lie between two reads of the copies,
        // and than the planner waits for a store or a carry.
        tokio::time::sleep(70 * PLAN_TICK).await;
        handed_on_and_unread(&cluster, &with, &sets, &stood).await;
        assert_eq!(cluster.held(holder, &key), 1, "the stopped holder's disk");
        for at in cluster.running() {
            let read = cluster.read(at, &key).await;
            assert!(read.is_err(), "node {at} serves the key: {read:?}");
            let has = usize::from(sets[&group].contains(&at) && at != lost);
            assert_eq!(cluster.held(at, &key), has, "node {at}");
        }
        cluster.stop().await;
    }

    /// A holder that stops before the new epoch leaves its groups unserved, at
    /// factor 3.
    #[tokio::test(start_paused = true)]
    async fn a_holder_that_stops_before_the_new_epoch_leaves_them_unserved_at_factor_3() {
        a_holder_that_stops_before_the_new_epoch(3).await;
    }

    /// The same at factor 2, where the lost copy is the only other member.
    #[tokio::test(start_paused = true)]
    async fn a_holder_that_stops_before_the_new_epoch_leaves_them_unserved_at_factor_2() {
        a_holder_that_stops_before_the_new_epoch(2).await;
    }

    /// What a client and a watch saw while a node's drain ran ([`drained`]).
    struct Drained {
        /// Whether the drain ended.
        ended: bool,
        /// What the client was acknowledged, key by key: each record with its offset,
        /// the one from before the drain first.
        acked: Vec<Vec<(u64, Vec<u8>)>>,
        /// The longest time between two acknowledgements of one key.
        gap: Duration,
        /// How many new epochs each watched group got.
        changes: Vec<usize>,
    }

    /// How far apart two acknowledgements of one key may be while a node drains. No
    /// rule promises it: the first append after a handover waits for the new
    /// holder's takeover, in which one member's refusal is asked again after half a
    /// second.
    const SERVED_WITHIN: Duration = PLAN_TICK;

    /// A client of one key: it appends a record of its own, ten times a tick, at
    /// whichever node the first node's lease state has as the holder of the key's
    /// group, until `stop` says so. The key holds one record already. Gives what it
    /// was acknowledged, each record with its offset, and the longest time between
    /// two acknowledgements. Fail if the acknowledged offsets do not rise.
    ///
    /// A try that is refused is left: across a change of holder the next holder
    /// may take a refused record up, so the offsets rise and need not be next to
    /// each other.
    async fn client_of(
        cluster: &Cluster,
        key: &str,
        stop: &std::cell::Cell<bool>,
    ) -> (Vec<(u64, Vec<u8>)>, Duration) {
        let group = crate::placement::group_of_key(key);
        let mut acked = vec![(1, b"before".to_vec())];
        let (mut last, mut gap) = (tokio::time::Instant::now(), Duration::ZERO);
        for tries in 0_u32.. {
            if stop.get() {
                break;
            }
            let holder = cluster.holder(0, group).expect("a holder");
            let record = format!("try {tries}").into_bytes();
            if let Ok(offset) = cluster.append(holder, key, &record).await {
                let top = acked.last().map(|(offset, _)| *offset);
                assert!(Some(offset) > top, "{key}: {offset} after {top:?}");
                acked.push((offset, record));
                gap = gap.max(last.elapsed());
                last = tokio::time::Instant::now();
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        (acked, gap.max(last.elapsed()))
    }

    /// Node `leaver` is told to leave and runs its drain, for `ticks` at the most.
    /// Meanwhile each of `keys` has a client of its own ([`client_of`]), and the
    /// epochs of `groups` are watched, ten times a tick and once more when the
    /// drain has ended. Fail if the drain ends while a set or an unsealed earlier
    /// set names the node, by the first node's lease state or by the node's own.
    async fn drained(
        cluster: &Cluster,
        leaver: usize,
        (groups, keys): (&[GroupId], &[String]),
        ticks: u32,
    ) -> Drained {
        let name = cluster.nodes[leaver].name.clone();
        let names = |at: usize| {
            let state = cluster.nodes[at].parts.lease_store.state();
            let named = state.names().any(|(_, named)| *named == name.0);
            named
        };
        cluster.leave(leaver);
        let drain = cluster.nodes[leaver]
            .parts
            .plane
            .decommission_drain(name.clone());
        let status = drain.status();
        // Before the drain is begun, on whatever runtime: an epoch it moved before
        // the first look would not be counted.
        let mut seen: Vec<Vec<Option<Epoch>>> = (epochs_of(cluster, groups).into_iter())
            .map(|epoch| vec![epoch])
            .collect();
        let task = tokio::spawn(async move { drain.run().await });
        let stop = std::cell::Cell::new(false);
        let watch = async {
            let began = tokio::time::Instant::now();
            let ended = loop {
                let ended = status.complete.load(Ordering::Acquire);
                for (seen, now) in seen.iter_mut().zip(epochs_of(cluster, groups)) {
                    if seen.last() != Some(&now) {
                        seen.push(now);
                    }
                }
                if ended {
                    let still = names(0) || names(leaver);
                    assert!(!still, "the drain ended while it is named");
                }
                if ended || began.elapsed() >= ticks * PLAN_TICK {
                    break ended;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            };
            stop.set(true);
            let changes: Vec<usize> = seen.iter().map(|epochs| epochs.len() - 1).collect();
            (ended, changes)
        };
        let clients = keys.iter().map(|key| client_of(cluster, key, &stop));
        let clients = futures_util::future::join_all(clients);
        let ((ended, changes), clients) = tokio::join!(watch, clients);
        task.abort();
        let gap = clients.iter().map(|(_, gap)| *gap).max();
        Drained {
            ended,
            acked: clients.into_iter().map(|(acked, _)| acked).collect(),
            gap: gap.unwrap_or_default(),
            changes,
        }
    }

    /// Fail unless the present holder of each key's group serves every record the
    /// client was acknowledged, at its offset, and nothing else but tries of the
    /// client's that were refused.
    async fn served_as_acknowledged(
        cluster: &Cluster,
        keys: &[String],
        acked: &[Vec<(u64, Vec<u8>)>],
    ) {
        for (key, acked) in keys.iter().zip(acked) {
            let group = crate::placement::group_of_key(key);
            let holder = cluster.holder(0, group).expect("a holder");
            let served = cluster.read_when_ready(holder, key).await;
            let missing = acked.iter().find(|pair| !served.contains(pair));
            assert_eq!(missing, None, "{key}: acknowledged and not served");
            let others = served.iter().filter(|pair| !acked.contains(pair));
            let other = others
                .clone()
                .find(|(_, record)| !record.starts_with(b"try "));
            assert_eq!(other, None, "{key}: served and never written");
        }
    }

    /// `n` armed nodes at `factor` at rest at the planner's wish, with the first
    /// leading. With them the groups the last node holds, and three keys with one
    /// record each: of the first and of the last of those groups, which the planner
    /// moves first and last, and of a group the last node follows in.
    async fn before_a_leave(n: usize, factor: u8) -> (Cluster, Vec<GroupId>, Vec<String>) {
        let cluster = Cluster::start(n, factor).await;
        let rest: Vec<usize> = (1..n).collect();
        cluster.never_lead(&rest);
        cluster.formed(n.min(5)).await;
        cluster.arm().await;
        cluster.at_rest().await;
        until("the founder does not lead the lease group", 30, || {
            cluster.leader_among(&[0]).is_some()
        })
        .await;
        let sets = sets_by_index(&cluster);
        let its = sets.iter().filter(|(_, set)| set[0] == n - 1);
        let held: Vec<GroupId> = its.map(|(group, _)| *group).collect();
        // By the ring over the harness's node names, which are fixed: the same
        // count in every run. A guard that the case is about many groups, should
        // the names or the ring ever change.
        assert!(held.len() > 20, "{} groups", held.len());
        let follows = sets.iter().find(|(_, set)| set[1..].contains(&(n - 1)));
        let (follows, _) = follows.expect("a group it follows in");
        let written = [held[0], held[held.len() - 1], *follows];
        let keys: Vec<String> = written.iter().map(|group| key_in(*group)).collect();
        for (key, group) in keys.iter().zip(written) {
            let holder = sets[&group][0];
            assert_eq!(cluster.append_when_ready(holder, key, b"before").await, 1);
        }
        (cluster, held, keys)
    }

    /// A leaving node's sets move off it and its drain ends.
    ///
    /// `n` armed nodes at factor 3, every group at the planner's wish. The last
    /// node is told to leave: every node's planner is told so, and the node runs
    /// its drain. A client appends to three keys, ten times a tick: of the first
    /// and of the last group the node holds, and of one it follows in.
    ///
    /// The drain ends, and when it does no set and no unsealed earlier set names
    /// the node, by the leader's lease state and by its own. Each group the node
    /// held got exactly one new epoch: the holder hands over and leaves the set in
    /// one change. For none of the three keys are two acknowledgements more than a
    /// tick apart, a key's offsets rise, and the present holder of each serves
    /// every record that was acknowledged, at its offset. Every set has `width`
    /// members: the factor where enough nodes are left, and two where the cluster
    /// had three, since no node is there to take the third place. The planner
    /// holds no group, and the lease log gets no entry more over ten ticks. Then
    /// the node stops for good: the cluster is at rest at the planner's wish, and
    /// no group has another epoch than before the node stopped, so its going moved
    /// nothing.
    async fn a_leaving_node_drains(n: usize, width: usize) {
        let (mut cluster, held, keys) = before_a_leave(n, 3).await;
        let leaver = n - 1;
        let seen = drained(&cluster, leaver, (&held, &keys), 600).await;
        assert!(seen.ended, "the drain did not end");
        assert!(
            seen.changes.iter().all(|new| *new == 1),
            "{:?}",
            seen.changes
        );
        assert!(
            seen.gap <= SERVED_WITHIN,
            "{:?} without an acknowledgement",
            seen.gap
        );
        served_as_acknowledged(&cluster, &keys, &seen.acked).await;
        let widths = (0..NUM_GROUPS).map(|group| cluster.set_of(0, group).len());
        assert!(
            widths.clone().all(|members| members == width),
            "{:?}",
            widths.max()
        );
        let shown = cluster.nodes[0].parts.planner.shown();
        assert!(shown.holds.is_empty(), "{:?}", shown.holds);
        let log = cluster.last_log();
        // SETTLE(cut-leaver-drained-rests): the claim is a negative, that nothing is
        // asked of the lease group once the node is out of every set. Ten ticks pass.
        tokio::time::sleep(10 * PLAN_TICK).await;
        assert_eq!(cluster.last_log(), log, "the lease log grew");
        let all: Vec<GroupId> = (0..NUM_GROUPS).collect();
        let stood = epochs_of(&cluster, &all);
        cluster.kill(leaver).await;
        cluster.at_rest().await;
        assert!(
            epochs_of(&cluster, &all) == stood,
            "a group moved when the node stopped"
        );
        let wrong = (0..NUM_GROUPS).find(|group| {
            let set = cluster.set_of(0, *group);
            set.len() != width || set.contains(&leaver)
        });
        assert_eq!(
            wrong, None,
            "a group's set is not as wide, or names the node"
        );
        cluster.stop().await;
    }

    /// A leaving node's sets move off it and its drain ends, with five nodes.
    #[tokio::test(start_paused = true)]
    async fn a_leaving_nodes_sets_move_off_it_and_its_drain_ends() {
        a_leaving_node_drains(5, 3).await;
    }

    /// The same with three nodes, where the sets end at two members.
    #[tokio::test(start_paused = true)]
    async fn a_leaving_nodes_sets_end_at_two_members_where_no_node_is_left() {
        a_leaving_node_drains(3, 2).await;
    }

    /// A node that cannot leave: two nodes at factor 2.
    ///
    /// A set is not brought below two members, so the leaving node stays in every
    /// one. Over a hundred and twenty ticks its drain does not end and counts all
    /// groups as naming it. The groups it held are handed over, in one change
    /// each, and it stays their follower. The leader's board holds every group as
    /// one that has no spare. The three groups the client writes to serve all the
    /// while: of none are two acknowledgements more than a tick apart, and what
    /// was acknowledged is served. At the end every group acknowledges an append.
    #[tokio::test(start_paused = true)]
    async fn a_leaving_node_of_two_stays_and_its_drain_does_not_end() {
        let (cluster, held, keys) = before_a_leave(2, 2).await;
        let seen = drained(&cluster, 1, (&held, &keys), 120).await;
        assert!(!seen.ended, "the drain ended");
        assert!(
            seen.changes.iter().all(|new| *new == 1),
            "{:?}",
            seen.changes
        );
        assert!(
            seen.gap <= SERVED_WITHIN,
            "{:?} without an acknowledgement",
            seen.gap
        );
        served_as_acknowledged(&cluster, &keys, &seen.acked).await;
        let groups = usize::try_from(NUM_GROUPS).expect("a count of groups");
        let name = cluster.nodes[1].name.clone();
        let drain = cluster.nodes[1].parts.plane.decommission_drain(name);
        assert_eq!(drain.round().await, groups, "the groups that name it");
        let shown = cluster.nodes[0].parts.planner.shown();
        let spare = shown.holds.values().filter(|hold| **hold == Hold::NoSpare);
        assert_eq!(spare.count(), groups, "{:?}", shown.holds);
        for group in 0..NUM_GROUPS {
            assert_eq!(cluster.set_of(0, group), [0, 1], "group {group}");
            let wrote = cluster.append(0, &key_in(group), b"at the end").await;
            assert!(wrote.is_ok(), "group {group} does not serve: {wrote:?}");
        }
        cluster.stop().await;
    }

    /// The leader, node 0, takes a snapshot of the lease state it has applied and
    /// lets go of its log up to there: a node that has less can be given the
    /// snapshot and no entry. Gives the index the snapshot ends at.
    async fn snapshot_and_let_the_log_go(cluster: &Cluster) -> u64 {
        let raft = cluster.nodes[0].parts.plane.raft();
        let at =
            |pick: fn(&openraft::RaftMetrics<crate::lease_raft::LeaseConfig>) -> Option<u64>| {
                pick(&raft.metrics().borrow_watched())
            };
        let applied = at(|metrics| metrics.last_applied.as_ref().map(|id| id.index));
        let applied = applied.expect("an applied entry");
        raft.trigger().snapshot().await.expect("a lease group");
        until("the leader never took its snapshot", 60, || {
            at(|metrics| metrics.snapshot.as_ref().map(|id| id.index)) >= Some(applied)
        })
        .await;
        let ends = at(|metrics| metrics.snapshot.as_ref().map(|id| id.index));
        let ends = ends.expect("a snapshot");
        raft.trigger().purge_log(ends).await.expect("a lease group");
        until("the leader never let go of its log", 60, || {
            at(|metrics| metrics.purged.as_ref().map(|id| id.index)) == Some(ends)
        })
        .await;
        ends
    }

    /// Watch node `late` from the moment the lease group reaches it again until a
    /// set names it. Fail if a look sees a set name it while its store has not got
    /// its fences. And fail if the planner did not look twice, over looks of this
    /// watch in a row, while the node followed the lease log, by the leader's
    /// replication, with its store still without them: a case in which the two
    /// come together, or closer than the planner's rounds, could not tell which of
    /// them the planner waits for.
    async fn named_once_filled(cluster: &Cluster, late: usize) {
        let id = raft_id(&cluster.nodes[late].name);
        let looks = || cluster.nodes[0].parts.planner.shown().looks;
        // The looks in a row at which the node was fed and its store not filled:
        // the planner's count at the first of them, and the most it rose by.
        let (mut since, mut rounds) = (None, 0);
        let deadline = tokio::time::Instant::now() + Duration::from_mins(5);
        loop {
            let plane = &cluster.nodes[late].parts.plane;
            let filled = plane.with_copies(ReplicaState::filled);
            let view = raft_view(cluster.nodes[0].parts.plane.raft());
            since = (view.fed.contains(&id) && !filled).then(|| since.unwrap_or_else(looks));
            rounds = since.map_or(rounds, |since| rounds.max(looks() - since));
            if named(cluster, late) {
                assert!(filled, "named before its store had its fences");
                break;
            }
            let waits = tokio::time::Instant::now() < deadline;
            assert!(
                waits,
                "the node was never named: its store filled, {filled}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            rounds >= 2,
            "{rounds} rounds with the node fed and not filled"
        );
    }

    /// Where node `at` stands in the lease group as the leader, node 0, has it: a
    /// member, and a voter.
    fn member_and_voter(cluster: &Cluster, at: usize) -> (bool, bool) {
        let id = raft_id(&cluster.nodes[at].name);
        let view = raft_view(cluster.nodes[0].parts.plane.raft());
        (view.nodes.contains(&id), view.voters.contains(&id))
    }

    /// In how many groups' sets node `at` is, and how many groups it holds, by the
    /// leader's lease state.
    fn in_sets_and_holder(cluster: &Cluster, at: usize) -> (usize, usize) {
        let state = cluster.nodes[0].parts.lease_store.state();
        let id = raft_id(&cluster.nodes[at].name);
        let names = |group: &GroupId| {
            let agreed = state.view(*group).agreed;
            agreed.is_some_and(|agreed| agreed.set.contains(&id))
        };
        let holds = |group: &GroupId| cluster.holder(0, *group) == Some(at);
        (
            (0..NUM_GROUPS).filter(names).count(),
            (0..NUM_GROUPS).filter(holds).count(),
        )
    }

    /// Whether a set or an unsealed earlier set names node `at`, by the leader's
    /// lease state.
    fn named(cluster: &Cluster, at: usize) -> bool {
        let id = raft_id(&cluster.nodes[at].name);
        let state = cluster.nodes[0].parts.lease_store.state();
        let named = state.names().any(|(named, _)| named == id);
        named
    }

    /// A node that is far behind on the lease log catches up while groups move.
    ///
    /// Five armed nodes at factor 3. A sixth joins, and nothing the leader sends it
    /// in the lease group arrives. The others see it alive. The leader takes it
    /// into the group as a member that does not vote, and at that moment, while
    /// the leader's driver waits for the new member, a holder is stopped. Every
    /// group it held is under its next member within three ticks, the bound the
    /// case of a dead holder with no such node is held to. The placement of each
    /// of the four nodes the lease log reaches has a group the leader took over
    /// within three ticks more, the leader's own too: its driver is held at the
    /// new member for two seconds at the most. The next members serve what was
    /// acknowledged and acknowledge more. While the node is behind it has no lease
    /// state, no set names it, and it is a member that does not vote.
    ///
    /// The leader then takes a snapshot of its lease state and lets go of its log
    /// up to there: what the node lacks up to that entry can be sent as a snapshot
    /// and no longer as entries. A set change and its seal follow, which the node
    /// gets as entries. The lease group reaches the node again, through a lease
    /// store the case slows, so that the node has the snapshot and follows the
    /// log before it has applied those entries and its store has its fences; the
    /// case fails unless the planner looked twice in that time. At no look does a
    /// set name the node while its store is without its fences. The snapshot it has
    /// is the leader's. In the end it votes, the cluster is at rest at the
    /// planner's wish, the node's lease state is the leader's, it is in more than
    /// twenty sets and holds more than twenty groups, and it serves a record that
    /// was acknowledged while it was behind, in a group it holds now, and
    /// acknowledges another.
    ///
    /// The snapshot is taken by hand: a broker's leader takes one every 5,000
    /// entries, and the lease log of this case has a few dozen. What the leader
    /// sends is lost and not kept, so that nothing old arrives when the link
    /// opens: the node gets what the leader sends after it let its log go.
    #[tokio::test(start_paused = true)]
    async fn a_far_behind_node_catches_up_while_groups_move() {
        let mut cluster = Cluster::start(5, 3).await;
        cluster.never_lead(&[1, 2, 3, 4]);
        cluster.formed(5).await;
        cluster.arm().await;
        cluster.settle().await;
        until("the founder does not lead the lease group", 30, || {
            cluster.leader_among(&[0]).is_some()
        })
        .await;
        let sets = sets_by_index(&cluster);
        let held: Vec<(GroupId, usize)> = (sets.iter())
            .filter(|(_, set)| set[0] == 4)
            .map(|(group, set)| (*group, set[1]))
            .collect();
        assert!(held.len() > 20, "{} groups", held.len());
        // A record the holder that is to stop has acknowledged, in a group whose
        // next member is the lease leader and in one whose next member is not.
        let pick = |leads: bool| {
            let found = held.iter().find(|(_, heir)| (*heir == 0) == leads);
            let (group, heir) = found.expect("a group");
            (key_in(*group), *heir)
        };
        let keys = [pick(true), pick(false)];
        for (key, _) in &keys {
            assert_eq!(cluster.append_when_ready(4, key, b"before").await, 1);
        }

        let late = cluster.join(3).await;
        cluster.lose_leases(0, &[late]);
        cluster.never_lead(&[late]);
        until(
            "the leader never took the node into the lease group",
            30,
            || member_and_voter(&cluster, late) == (true, false),
        )
        .await;
        // The leader's driver has just added the member and waits for it. A holder
        // stops now.
        let watch = cluster.watch();
        cluster.kill(4).await;
        taken_over(&cluster, &held, tokio::time::Instant::now()).await;
        let flipped = tokio::time::Instant::now();
        let all = [0, 1, 2, 3];
        let mine = held.iter().find(|(_, heir)| *heir == 0).expect("a group").0;
        // The leader's driver is held at the new member for two seconds at the
        // most: its placement has the group it took over within three ticks too.
        placement_follows(&cluster, &all, mine, flipped, 3).await;
        for (key, heir) in &keys {
            assert_eq!(cluster.append_when_ready(*heir, key, b"after").await, 2);
            let served = cluster.read(*heir, key).await.expect("a read");
            assert_eq!(served, [(1, b"before".to_vec()), (2, b"after".to_vec())]);
        }
        // A record in a group the node is to hold once it is there, and that the
        // stopped node did not hold: its key is no key written above.
        let wished = cluster.wished_sets();
        let its = |(group, set): &(&GroupId, &Vec<NodeId>)| {
            set[0] == cluster.nodes[late].name && !held.iter().any(|(held, _)| held == *group)
        };
        let (group, _) = wished.iter().find(its).expect("a group wished under it");
        let (group, key) = (*group, key_in(*group));
        let holder = cluster.holder(0, group).expect("a holder");
        let wrote = cluster.append_when_ready(holder, &key, b"while behind");
        assert_eq!(wrote.await, 1);
        cluster.settle().await;
        let behind = &cluster.nodes[late].parts.lease_store;
        assert!(!behind.is_armed() && behind.state().leases().count() == 0);
        assert_eq!(member_and_voter(&cluster, late), (true, false));
        assert!(
            !named(&cluster, late),
            "a set names the node that is behind"
        );

        let ends = snapshot_and_let_the_log_go(&cluster).await;
        // A set change after the snapshot, and its seal: entries the node gets as
        // entries. The followers of a group are turned round.
        let whole = |(at, set): &(&GroupId, &Vec<usize>)| **at != group && !set.contains(&4);
        let (turned, set) = sets.iter().find(whole).expect("a group without node 4");
        cluster.place(*turned, &[set[0], set[2], set[1]]).await;
        sealed(&cluster, *turned).await;
        cluster.settle().await;
        assert!(
            cluster.last_log() > ends,
            "nothing was written after the snapshot"
        );
        // Its lease store is slow while it catches up: it has the snapshot and
        // follows the log some ticks before it has applied the entries after the
        // snapshot, and its store is without its fences until then.
        cluster.slow_lease_store(late, Duration::from_secs(2));
        assert_eq!(cluster.let_go(0, &[late]), 0, "nothing was kept");
        named_once_filled(&cluster, late).await;
        cluster.slow_lease_store(late, Duration::ZERO);
        let metrics = cluster.nodes[late].parts.plane.raft().metrics();
        let installed = metrics
            .borrow_watched()
            .snapshot
            .as_ref()
            .map(|id| id.index);
        assert_eq!(installed, Some(ends), "the snapshot it installed");

        until("the node never became a voter", 120, || {
            member_and_voter(&cluster, late) == (true, true)
        })
        .await;
        cluster.at_rest().await;
        let same = leases_of(&cluster, late) == leases_of(&cluster, 0);
        assert!(same, "its lease state is not the leader's");
        let seen = watch.end();
        assert_eq!(seen.for_dead_holder, held.len(), "{seen:?}");
        assert!(seen.open <= held.len().max(OPEN_REPAIRS_MAX), "{seen:?}");
        let (names, holds) = in_sets_and_holder(&cluster, late);
        assert!(names > 20 && holds > 20, "in {names} sets, holds {holds}");
        assert_eq!(cluster.holder(0, group), Some(late));
        let served = cluster.read_when_ready(late, &key).await;
        assert_eq!(served, [(1, b"while behind".to_vec())]);
        assert_eq!(cluster.append_when_ready(late, &key, b"caught up").await, 2);
        cluster.stop().await;
    }

    /// A dead holder's groups are taken over, sealed and left alone, at factor 3.
    #[tokio::test(start_paused = true)]
    async fn a_dead_holders_groups_are_taken_over_sealed_and_left_alone_at_factor_3() {
        a_dead_holder(3).await;
    }

    /// The same at factor 2, where the dead holder's one follower has the only
    /// other copy.
    #[tokio::test(start_paused = true)]
    async fn a_dead_holders_groups_are_taken_over_sealed_and_left_alone_at_factor_2() {
        a_dead_holder(2).await;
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
        // Every group is where the ring wishes it, on every node's applied state:
        // the wished holder, and the wished members.
        for at in cluster.running() {
            assert_eq!(cluster.off_wish(at), [], "node {at}");
        }
        let last = cluster.last_log();
        // SETTLE(cut-settled-rests): the claim is a negative, that a settled
        // cluster's lease log gets no entry more. Ten of the planner's ticks pass.
        tokio::time::sleep(PLAN_TICK * 10).await;
        assert_eq!(cluster.last_log(), last, "the lease log grew at rest");
        cluster.stop().await;
    }
    // ── clients while a carry runs ───────────────────────────────────────────

    /// What a client of the carry case does with its key beside appending to it.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Does {
        Append,
        Truncate,
        Remove,
    }

    /// What the client of a key was answered about it.
    #[derive(Debug, Default, Clone)]
    struct Kept {
        /// Every record it was acknowledged, by its offset.
        acked: BTreeMap<u64, Vec<u8>>,
        /// Up to here the records were let go for certain: by a counted truncation
        /// that was acknowledged, or by a removal under an unsealed chain that an
        /// acknowledged append of the same holder at the same epoch followed, since
        /// that holder counts the removal's mark before it gives an offset.
        gone: u64,
        /// Up to here they may be gone: a removal, which answers whether or not a
        /// quorum took it, or a counted truncation that was refused for want of a
        /// quorum, which the holder's own copy can hold all the same.
        maybe_gone: u64,
        /// The last removal that no append has followed yet: who took it, at which
        /// epoch, and the key's top then.
        removed: Option<(usize, Epoch, u64)>,
    }

    /// Whether a refusal is one a client asks again after.
    fn asks_again(refused: &str) -> bool {
        let waits = ["NotOwner", "NoQuorum", "UnderReplicated"];
        waits.iter().any(|kind| refused.starts_with(kind))
    }

    impl Kept {
        /// An append that node `by` acknowledged at `offset`, the group at `epoch`
        /// by that node before and after.
        fn appended(
            &mut self,
            key: &str,
            by: (usize, Option<Epoch>),
            offset: u64,
            record: Vec<u8>,
        ) {
            let gone = self.gone;
            assert!(offset > gone, "{key}: offset {offset}, let go up to {gone}");
            let twice = self.acked.insert(offset, record);
            assert!(
                twice.is_none(),
                "{key}: offset {offset} was given out twice"
            );
            if let Some((at, epoch, top)) = self.removed.take() {
                if by == (at, Some(epoch)) {
                    self.gone = self.gone.max(top);
                }
            }
        }

        /// A counted truncation up to `up_to` and its answer. Whether it was done.
        fn truncated(&mut self, key: &str, up_to: u64, answer: &Result<(), String>) -> bool {
            match answer {
                Ok(()) => {
                    self.gone = self.gone.max(up_to);
                    self.maybe_gone = self.maybe_gone.max(up_to);
                    true
                }
                Err(refused) => {
                    assert!(asks_again(refused), "{key}: truncation {refused}");
                    if !refused.starts_with("NotOwner") {
                        self.maybe_gone = self.maybe_gone.max(up_to);
                    }
                    false
                }
            }
        }

        /// A removal that node `by` was asked for at `epoch`, and its answer.
        /// Whether it was done.
        fn removed(&mut self, key: &str, by: (usize, Epoch), answer: &Result<(), String>) -> bool {
            let top = self.acked.keys().next_back().copied().unwrap_or(0);
            self.maybe_gone = self.maybe_gone.max(top);
            match answer {
                Ok(()) => {
                    self.removed = Some((by.0, by.1, top));
                    true
                }
                Err(refused) => {
                    assert!(asks_again(refused), "{key}: removal {refused}");
                    false
                }
            }
        }
    }

    /// What the clients of the carry case were answered so far, all of them.
    struct Answered {
        /// The appends each client was acknowledged.
        appends: Vec<Cell<usize>>,
        /// The counted truncations each client was acknowledged.
        truncations: Vec<Cell<usize>>,
        /// The appends, counted truncations and removals that were done while the
        /// group's carry was under way at the node that answered.
        during: [Cell<usize>; 3],
        /// Set when the clients are to stop.
        stop: Cell<bool>,
    }

    /// Whether the carry of `group` has begun at node `at`, its holder, and is not
    /// recorded: the chain is not sealed, the carry has taken its own key over,
    /// and its record is not written. The record of the carry before stands on the
    /// node's copy under the present epoch's tag then. Clients never touch that
    /// key. A carry that was refused and waits for its next try counts as begun.
    fn carrying(cluster: &Cluster, at: usize, group: GroupId) -> bool {
        use crate::cluster_store::{carried_key, encode_carried};
        let node = &cluster.nodes[at].parts;
        let last = (node.plane).with_copies(|copy| copy.epoch_entries(carried_key(group)).pop());
        let open = node.lease_store.state().chain_len(group) > 0;
        let epoch = cluster.epoch(at, group);
        let begun = |last: crate::cluster_log::EpochEntry| {
            Some(last.epoch) == epoch && last.record != encode_carried(last.epoch)
        };
        open && last.is_some_and(begun)
    }

    /// One client of one key of `group`, the `n`th: it appends, and by `does` it
    /// now and then truncates, counted, or removes, the last only while the chain
    /// of the node it asks is not sealed: a removal under a sealed chain begins
    /// the key at offset 1 again, by design. One operation at a time, each at the
    /// node the first node's lease state names as holder, four a second, until it
    /// is told to stop. It starts from `kept`, what the key holds, and gives what
    /// it was answered.
    async fn writer(
        cluster: &Cluster,
        group: GroupId,
        (n, key, does): (usize, &str, Does),
        mut kept: Kept,
        told: &Answered,
    ) -> Kept {
        let deadline = tokio::time::Instant::now() + Duration::from_mins(10);
        for tries in 1_u32.. {
            if told.stop.get() {
                break;
            }
            let late = tokio::time::Instant::now() >= deadline;
            assert!(!late, "{key}: its client was never told to stop");
            let at = cluster.holder(0, group).expect("a holder");
            let epoch = cluster.epoch(at, group);
            let chained = cluster.nodes[at].parts.lease_store.state().chain_len(group) > 0;
            // Up to the record below the top, if that was not let go already.
            let below = kept.acked.keys().rev().nth(1).copied();
            let below = below.filter(|offset| *offset > kept.maybe_gone);
            let (did, done) = match (does, below, epoch) {
                (Does::Truncate, Some(up_to), _) if tries % 4 == 0 => {
                    let answer = cluster.truncate_counted(at, key, up_to).await;
                    let done = kept.truncated(key, up_to, &answer);
                    told.truncations[n].set(told.truncations[n].get() + usize::from(done));
                    (Does::Truncate, done)
                }
                (Does::Remove, _, Some(epoch)) if tries % 5 == 0 && chained => {
                    let answer = cluster.remove(at, key).await;
                    (Does::Remove, kept.removed(key, (at, epoch), &answer))
                }
                _ => {
                    let record = format!("{key} try {tries}").into_bytes();
                    let answer = cluster.append(at, key, &record).await;
                    if let Err(refused) = &answer {
                        assert!(asks_again(refused), "{key}: append {refused}");
                    }
                    if let Ok(offset) = answer {
                        // At one epoch before and after, or at none that counts.
                        let stood = epoch.filter(|_| cluster.epoch(at, group) == epoch);
                        kept.appended(key, (at, stood), offset, record);
                        told.appends[n].set(told.appends[n].get() + 1);
                    }
                    (Does::Append, answer.is_ok())
                }
            };
            if done && carrying(cluster, at, group) {
                let during = &told.during[did as usize];
                during.set(during.get() + 1);
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        kept
    }

    /// Fail unless node `at` serves `key` as its client was answered: every
    /// record that was acknowledged and not let go since, at its offset; nothing
    /// at or below what was let go for certain; and beside those only tries of
    /// the key's own client that were refused.
    async fn serves_what_was_answered(cluster: &Cluster, at: usize, key: &str, kept: &Kept) {
        let read = cluster.read_when_ready(at, key).await;
        let served: BTreeMap<u64, Vec<u8>> = read.iter().cloned().collect();
        assert_eq!(served.len(), read.len(), "{key}: an offset is served twice");
        for (offset, record) in &kept.acked {
            if let Some(found) = served.get(offset) {
                assert_eq!(found, record, "{key}@{offset}: another record");
            } else {
                let let_go = *offset <= kept.maybe_gone;
                assert!(let_go, "{key}@{offset}: acknowledged, kept, and not served");
            }
        }
        let lowest = served.keys().next().copied();
        let came_back = lowest.filter(|lowest| *lowest <= kept.gone);
        assert_eq!(
            came_back, None,
            "{key}: let go up to {} and served",
            kept.gone
        );
        let own = format!("{key} try ");
        let other = served.iter().find(|(offset, record)| {
            !kept.acked.contains_key(offset) && !record.starts_with(own.as_bytes())
        });
        assert_eq!(other, None, "{key}: served and never written");
    }

    /// Five armed nodes at factor 3 at rest, the first leading, every planner
    /// told to seal and to move nothing. With them a group whose set does not
    /// name the first node, by node indexes: its holder, its two other members,
    /// and the one node beside the first that is not in it.
    async fn before_a_carry() -> (Cluster, GroupId, [usize; 4]) {
        let cluster = Cluster::start(5, 3).await;
        cluster.never_lead(&[1, 2, 3, 4]);
        cluster.formed(5).await;
        cluster.arm().await;
        cluster.at_rest().await;
        until("the founder does not lead the lease group", 30, || {
            cluster.leader_among(&[0]).is_some()
        })
        .await;
        cluster.set_mode(&[0, 1, 2, 3, 4], Mode::Still);
        // SETTLE(cut-planner-stands-still): a mode holds from a planner's next
        // round on, and the case's own set change must not meet one of its moves.
        tokio::time::sleep(PLAN_TICK * 2).await;
        let sets = sets_by_index(&cluster);
        let without = sets.iter().find(|(_, set)| !set.contains(&0));
        let (group, set) = without.expect("a group whose set does not name the first node");
        let spare = (1..5).find(|at| !set.contains(at));
        let spare = spare.expect("a node outside the set");
        (cluster, *group, [set[0], set[1], set[2], spare])
    }

    /// What the `n`th key of the carry case is for: twenty keys whose clients
    /// append, fifteen whose clients also truncate, fifteen whose clients also
    /// remove, and thirty-two that nobody touches.
    fn role(n: usize) -> Option<Does> {
        match n {
            0..20 => Some(Does::Append),
            20..35 => Some(Does::Truncate),
            35..50 => Some(Does::Remove),
            _ => None,
        }
    }

    /// Eighty-two keys of `group`, written through its holder, the first of
    /// `set`: one record each, and a second with a counted truncation of the first
    /// for the keys whose clients truncate and for the idle ones. Their takeover
    /// then carries a mark beside an entry, and takes two rounds where the others
    /// take one. Gives the keys and what each holds, once every member holds it.
    async fn keys_before_a_carry(
        cluster: &Cluster,
        group: GroupId,
        set: [usize; 3],
    ) -> (Vec<String>, Vec<Kept>) {
        let keys = keys_in(group, 82);
        let mut held = Vec::new();
        for (n, key) in keys.iter().enumerate() {
            let mut kept = Kept::default();
            assert_eq!(cluster.append_when_ready(set[0], key, b"before").await, 1);
            kept.acked.insert(1, b"before".to_vec());
            if matches!(role(n), Some(Does::Truncate) | None) {
                assert_eq!(cluster.append_when_ready(set[0], key, b"second").await, 2);
                kept.acked.insert(2, b"second".to_vec());
                let done = cluster.truncate_counted(set[0], key, 1).await;
                assert_eq!(done, Ok(()), "{key}: a counted truncation at rest");
                (kept.gone, kept.maybe_gone) = (1, 1);
            }
            held.push(kept);
        }
        until("a member never took the keys", 120, || {
            keys.iter().zip(&held).all(|(key, kept)| {
                set.iter().all(|at| {
                    let plane = &cluster.nodes[*at].parts.plane;
                    let mark = plane.with_copies(|copy| copy.watermark(key));
                    cluster.held(*at, key) == 1 && mark == kept.gone
                })
            })
        })
        .await;
        (keys, held)
    }

    /// Clients write while a group is carried, and what they were answered holds.
    ///
    /// Five armed nodes at factor 3. A group's set is `[old, new, third]`, none of
    /// them the lease leader. Fifty keys of it have a client each, one operation
    /// at a time: twenty append, fifteen also truncate with the truncation that
    /// is counted, fifteen also remove while the chain is not sealed. Thirty-two
    /// more keys are idle.
    ///
    /// First `new` falls behind: what `old` sends it is kept. What the clients
    /// are acknowledged then, appends and counted truncations, is held by `old`
    /// and `third` alone, and so are six keys written then, of which `new` never
    /// hears. The case then gives the group the set `[new, third, spare]` while
    /// the clients run. The answers of `old` are kept too, so `new` cannot read
    /// the old holder: it takes what it lacks from `third`, as it would if the
    /// old holder were gone, and the keys it never heard of come by the carry's
    /// listing alone. What `new` sends to `spare` on the copies' plane is kept as
    /// well: every key's first touch then waits five seconds for that member, and
    /// ten where the key has a truncation mark, and the carry, which takes
    /// sixteen idle keys at a time, has begun and is not recorded for long after
    /// the clients' own keys are served.
    ///
    /// Asserted first, or the case shows nothing: at least one append, one counted
    /// truncation and one removal were answered by the new holder in that time,
    /// between the carry's taking of its own key and its record. Then the kept
    /// frames are let go, the planner seals the change as it was placed, every
    /// client is acknowledged once more, and the clients stop.
    ///
    /// The group is then given to `third`, with what `new`, the node that wrote,
    /// sends it kept: `third` cannot read the writer and has to go by its own copy
    /// and by `spare`'s. There, for every key: every record that was acknowledged
    /// and not let go is served at its offset; nothing comes back at or below
    /// what was let go for certain; no offset was given out twice; and what else
    /// is served is a try of the key's own client that was refused and adopted
    /// later. At the end the planners move again and bring the group back to the
    /// ring's wish, and its holder there serves the same.
    #[tokio::test(start_paused = true)]
    async fn clients_that_write_while_a_carry_runs() {
        let (cluster, group, [old, new, third, spare]) = before_a_carry().await;
        let (mut keys, mut held) = keys_before_a_carry(&cluster, group, [old, new, third]).await;
        let cells = |n: usize| -> Vec<Cell<usize>> { (0..n).map(|_| Cell::new(0)).collect() };
        let told = Answered {
            appends: cells(50),
            truncations: cells(50),
            during: Default::default(),
            stop: Cell::new(false),
        };
        let clients = (0..50).map(|n| {
            let does = role(n).expect("a client's key");
            writer(&cluster, group, (n, &keys[n], does), held[n].clone(), &told)
        });
        // Keys of the group that are written only once `new` is behind.
        let late: Vec<String> = keys_in(group, 88).split_off(82);
        let moved = while_a_carry_runs(
            &cluster,
            group,
            [old, new, third, spare],
            (&keys, &late),
            &told,
        );
        let ((), kept) = tokio::join!(moved, futures_util::future::join_all(clients));
        // Appends, counted truncations and removals, each answered at least once
        // between the carry's taking of its own key and its record.
        let during: Vec<usize> = told.during.iter().map(Cell::get).collect();
        assert!(during.iter().all(|count| *count > 0), "{during:?}");
        for (n, kept) in kept.into_iter().enumerate() {
            held[n] = kept;
        }
        for key in late {
            let acked = [(1, b"before".to_vec())].into_iter().collect();
            held.push(Kept {
                acked,
                ..Kept::default()
            });
            keys.push(key);
        }

        // A holder that cannot read the node that wrote.
        cluster.keep_copies(new, &[third]);
        cluster.place(group, &[third, new, spare]).await;
        for (key, kept) in keys.iter().zip(&held) {
            serves_what_was_answered(&cluster, third, key, kept).await;
        }
        assert!(
            cluster.let_copies_go(new, &[third]) > 0,
            "no frame was kept"
        );
        cluster.set_mode(&[0, 1, 2, 3, 4], Mode::Moving);
        cluster.at_rest().await;
        assert_eq!(
            cluster.holder(0, group),
            Some(old),
            "not at the ring's wish"
        );
        for (key, kept) in keys.iter().zip(&held) {
            serves_what_was_answered(&cluster, old, key, kept).await;
        }
        cluster.stop().await;
    }

    /// What the carry case does beside its clients: a member falls behind, the
    /// group is given a set that this member holds, the carry is held until every
    /// kind of write was answered in it, and the change is sealed. Then the
    /// clients are told to stop.
    async fn while_a_carry_runs(
        cluster: &Cluster,
        group: GroupId,
        [old, new, third, spare]: [usize; 4],
        (keys, late): (&[String], &[String]),
        told: &Answered,
    ) {
        let acks = || -> Vec<usize> { told.appends.iter().map(Cell::get).collect() };
        let every = |more_than: &[usize]| {
            let appends = told.appends.iter().zip(more_than);
            appends.clone().all(|(now, then)| now.get() > *then)
        };
        until("a client was never acknowledged at rest", 60, || {
            every(&[1; 50])
        })
        .await;
        // The member that is to hold the group falls behind: what the holder
        // sends it is kept, and what is acknowledged from here on is held by the
        // holder and the third member alone.
        cluster.keep_copies(old, &[new]);
        for key in late {
            assert_eq!(cluster.append_when_ready(old, key, b"before").await, 1);
        }
        let then = acks();
        until(
            "a client was never answered with a member behind",
            120,
            || every(&then) && told.truncations[20..35].iter().all(|done| done.get() > 0),
        )
        .await;
        let mark = |at: usize, key: &str| {
            let plane = &cluster.nodes[at].parts.plane;
            plane.with_copies(|copy| copy.watermark(key))
        };
        let short = |key: &&String| cluster.held(new, key) < cluster.held(old, key);
        let unmarked = |key: &&String| mark(new, key) < mark(old, key);
        let unheard = |key: &&String| cluster.held(new, key) == 0;
        let behind = (
            keys[..20].iter().filter(short).count(),
            keys[20..35].iter().filter(unmarked).count(),
            late.iter().filter(unheard).count(),
        );
        assert_eq!(behind, (20, 15, late.len()), "entries, marks, whole keys");

        cluster.keep_copies(new, &[spare]);
        cluster.place(group, &[new, third, spare]).await;
        let placed = cluster.epoch(0, group);
        until(
            "not every kind of write was answered while the carry ran",
            120,
            || told.during.iter().all(|during| during.get() > 0),
        )
        .await;
        let under_way = carrying(cluster, new, group);
        assert!(
            under_way,
            "the carry was recorded before its frames were let go"
        );
        assert!(
            cluster.let_copies_go(new, &[spare]) > 0,
            "no frame was kept"
        );
        assert!(cluster.let_copies_go(old, &[new]) > 0, "no frame was kept");
        sealed(cluster, group).await;
        let now = (cluster.set_of(0, group), cluster.epoch(0, group));
        assert_eq!(now, (vec![new, third, spare], placed), "sealed as placed");
        let then = acks();
        until(
            "a client was never acknowledged after the seal",
            120,
            || every(&then),
        )
        .await;
        told.stop.set(true);
    }

    // ── an arming with the old holder behind ─────────────────────────────────

    /// What the arming case starts from: five unarmed nodes at factor 3, the first
    /// leading, every planner told to seal and to move nothing once there is an
    /// arming. A group that the last node holds has three keys with one record
    /// each, on every member, and every member's stamp covers the whole set.
    struct Unarmed {
        cluster: Cluster,
        /// The sets an arming gives the groups: the ring's, holder first.
        sets: BTreeMap<GroupId, Vec<NodeId>>,
        group: GroupId,
        /// The group's holder, the last node.
        old: usize,
        /// The follower the case gives the group to: the first node where it is
        /// one, since that one leads the lease group and cannot be behind on it;
        /// else the second member of the set.
        new: usize,
        /// The other follower.
        third: usize,
        keys: Vec<String>,
    }

    async fn before_an_arming() -> Unarmed {
        let cluster = Cluster::start(5, 3).await;
        cluster.never_lead(&[1, 2, 3, 4]);
        cluster.formed(5).await;
        until("the founder does not lead the lease group", 30, || {
            cluster.leader_among(&[0]).is_some()
        })
        .await;
        // The planners are told before there is an arming they could act on. One
        // that moves would give a group it has sealed back to the ring's owner,
        // which here is a node that has not heard that it lost it.
        cluster.set_mode(&[0, 1, 2, 3, 4], Mode::Still);
        let sets = cluster.stamped().await;
        let held_by_last = |(_, set): &(&GroupId, &Vec<NodeId>)| cluster.index_of(&set[0]) == 4;
        let (group, set) = sets.iter().find(held_by_last).expect("such a group");
        let at: Vec<usize> = set.iter().map(|name| cluster.index_of(name)).collect();
        let (new, third) = if at[2] == 0 {
            (at[2], at[1])
        } else {
            (at[1], at[2])
        };
        let keys = keys_in(*group, 3);
        for key in &keys {
            assert_eq!(cluster.append_when_ready(at[0], key, b"before").await, 1);
        }
        // The entry from before an arming is read from copies that vouch for it:
        // stamped for the whole set, with no gap in the key.
        until(
            "a member never held the first records under a whole stamp",
            120,
            || {
                at.iter().all(|member| {
                    let plane = &cluster.nodes[*member].parts.plane;
                    let whole = plane.with_copies(|copy| copy.group_current(*group, set));
                    whole && keys.iter().all(|key| cluster.held(*member, key) == 1)
                })
            },
        )
        .await;
        let (group, old) = (*group, at[0]);
        Unarmed {
            cluster,
            sets,
            group,
            old,
            new,
            third,
            keys,
        }
    }

    /// Node `at` appends `record` to each of `keys` and is acknowledged at
    /// `offset` at the first try, and each node of `takers` comes to hold as
    /// many records.
    async fn one_more(
        cluster: &Cluster,
        at: usize,
        keys: &[String],
        (offset, record): (u64, &[u8]),
        takers: &[usize],
    ) {
        for key in keys {
            let acked = cluster.append(at, key, record).await;
            assert_eq!(acked, Ok(offset), "{key}: node {at}");
        }
        let held = usize::try_from(offset).expect("an offset");
        until("a member never took the record", 60, || {
            let has = |at: &usize| keys.iter().all(|key| cluster.held(*at, key) == held);
            takers.iter().all(has)
        })
        .await;
    }

    /// How many writes the copy of node `at` refused because their epoch was
    /// below the start of a group's tenure, all groups together.
    fn below_the_tenure(cluster: &Cluster, at: usize) -> u64 {
        cluster.nodes[at].parts.plane.admission().refused().0
    }

    /// How many writes the copy of node `at` refused as ahead of its lease state.
    fn ahead_of_it(cluster: &Cluster, at: usize) -> u64 {
        cluster.nodes[at].parts.plane.admission().refused_by_gate()[0]
    }

    /// What the copy of node `at` holds of each of `keys`: offsets and records.
    fn rows_of(cluster: &Cluster, at: usize, keys: &[String]) -> Vec<Vec<(u64, Vec<u8>)>> {
        let plane = &cluster.nodes[at].parts.plane;
        let rows = |key: &String| {
            let rows = plane.with_copies(|copy| copy.entries(key));
            rows.into_iter()
                .map(|row| (row.offset, row.record))
                .collect()
        };
        keys.iter().map(rows).collect()
    }

    /// The end of the arming case: node `old` hears of the lease group again. Its
    /// copy comes to hold what the copy of `new` holds, which is `served` for
    /// each of `keys`; then the planners may move, the group goes back to it,
    /// and it serves the same.
    async fn back_to_the_old_holder(
        cluster: &Cluster,
        group: GroupId,
        (old, new): (usize, usize),
        keys: &[String],
        served: &[(u64, Vec<u8>)],
    ) {
        for from in [0, 1, 2, 3] {
            cluster.let_go(from, &[old]);
        }
        let armed = || cluster.nodes[old].parts.lease_store.is_armed();
        until(
            "the old holder's copy never became the new holder's",
            120,
            || armed() && rows_of(cluster, old, keys) == rows_of(cluster, new, keys),
        )
        .await;
        for rows in rows_of(cluster, old, keys) {
            assert_eq!(rows, served, "the old holder's copy");
        }
        cluster.set_mode(&[0, 1, 2, 3, 4], Mode::Moving);
        cluster.at_rest().await;
        assert_eq!(cluster.holder(0, group), Some(old), "not the ring's owner");
        for key in keys {
            assert_eq!(cluster.read_when_ready(old, key).await, served, "{key}");
        }
    }

    /// An arming that the holder of a group does not hear of costs nothing that
    /// was acknowledged: not what the holder goes on acknowledging at its old
    /// epoch, and not what it acknowledges after the group was given to another
    /// node, with a member that has not heard of that either. The words are those
    /// of ADR 0094, D4, D5 and D7.
    ///
    /// Five unarmed nodes at factor 3. The last node holds a group with one record
    /// in each of three keys. From here it hears nothing of the lease group: what
    /// the others send it there is kept. The other four are armed. The old holder
    /// is acknowledged a second record in each key: its followers are armed, and
    /// take what it sends at its old epoch, which is the one the arming put on
    /// the group's chain for everything from before.
    ///
    /// Then one follower is kept from the lease group too, and the case gives the
    /// group to the other. The old holder is acknowledged a third record in each
    /// key, by itself and the follower that has not heard of the change. The new
    /// holder's copy refuses all three, below the start of the group's new tenure,
    /// and so lacks records that were acknowledged. A read at the new holder is
    /// refused. That shows little by itself: the old holder and the other follower
    /// refuse its fence, as ahead of their lease state, so it can read neither of
    /// the group's two earlier epochs from enough copies, and could not write
    /// back what it read.
    ///
    /// The follower is let go. It applies the change and takes the new holder's
    /// fence, and the new holder carries the group and serves the three records
    /// of each key; the planner seals. The third record it can only have from the
    /// follower's copy: the entry from before the arming is read from more than
    /// half of the set's copies, or from every member where all answer, and not
    /// from the holder's own. The old holder is refused now, by each follower
    /// below the tenure's start, and its own copy keeps the record it tried. The
    /// new holder is acknowledged a fourth record, at that record's offset. The
    /// old holder still has not heard of the arming.
    ///
    /// Then it is let go. It is named under an epoch above its copy's fence, so
    /// its copy is emptied, the record it tried with it, and filled from the new
    /// holder's. The planners may move: the group goes back to it, the ring's
    /// owner, and it serves the four records that were acknowledged.
    ///
    /// Not drawn: an arming that gives the group another set than the one its
    /// holder counts over, which the decision record names as a limit; factor 2,
    /// where the new holder cannot read without the old one; a copy that does not
    /// vouch for the entry from before the arming, without a stamp or with a gap,
    /// since every copy here vouches (the custody rules' own tests hold that);
    /// a write of the old holder while the new one carries; a truncation or a
    /// removal at the old epoch; and the old holder's other groups.
    #[tokio::test(start_paused = true)]
    async fn an_arming_while_the_old_holder_is_behind() {
        let Unarmed {
            cluster,
            sets,
            group,
            old,
            new,
            third,
            keys,
        } = before_an_arming().await;
        let others = [0, 1, 2, 3];
        let armed = |at: usize| cluster.nodes[at].parts.lease_store.is_armed();
        let chain = || cluster.nodes[0].parts.lease_store.state().chain_len(group);
        let records = |all: &[&[u8]]| -> Vec<(u64, Vec<u8>)> {
            let all = all.iter().map(|record| record.to_vec());
            (1..).zip(all).collect()
        };
        for from in others {
            cluster.keep_leases(from, &[old]);
        }
        cluster.arm_on(&sets, &others).await;
        let before = cluster.epoch(old, group).expect("a lease");
        assert!(!armed(old), "the old holder heard of the arming");
        assert_eq!(cluster.holder(0, group), Some(old), "an arming moved it");
        assert!(cluster.epoch(0, group) > Some(before), "no new epoch");
        // It goes on, with followers that are armed.
        one_more(&cluster, old, &keys, (2, b"during"), &[old, new, third]).await;

        // The group is given to one follower; the other does not hear of it.
        let to_third: Vec<usize> = (others.into_iter()).filter(|from| *from != third).collect();
        for from in &to_third {
            cluster.keep_leases(*from, &[third]);
        }
        let ahead = [old, third].map(|at| ahead_of_it(&cluster, at));
        cluster.place(group, &[new, old, third]).await;
        let moved = cluster.epoch(0, group).expect("a lease");
        until("the new holder never applied the change", 30, || {
            cluster.epoch(new, group) == Some(moved)
        })
        .await;
        let refused = below_the_tenure(&cluster, new);
        one_more(&cluster, old, &keys, (3, b"across"), &[old, third]).await;
        assert!(below_the_tenure(&cluster, new) >= refused + 3, "the floor");
        for key in &keys {
            assert_eq!(cluster.held(new, key), 2, "{key}: the new holder's copy");
        }
        let alone = cluster.read(new, &keys[0]).await;
        assert!(alone.is_err(), "read from one copy: {alone:?}");
        for (n, at) in [old, third].into_iter().enumerate() {
            let rose = ahead_of_it(&cluster, at) > ahead[n];
            assert!(rose, "node {at} did not refuse the new holder's fence");
        }

        // The follower hears of the change, and the new holder reads its copy.
        for from in &to_third {
            cluster.let_go(*from, &[third]);
        }
        until("the change was never carried and sealed", 120, || {
            chain() == 0
        })
        .await;
        let three = records(&[b"before", b"during", b"across"]);
        for key in &keys {
            assert_eq!(cluster.read_when_ready(new, key).await, three, "{key}");
        }
        let floor = [new, third].map(|at| below_the_tenure(&cluster, at));
        let late = cluster.append(old, &keys[0], b"late").await;
        assert!(late.is_err(), "the old holder was acknowledged: {late:?}");
        for (n, at) in [new, third].into_iter().enumerate() {
            let rose = below_the_tenure(&cluster, at) > floor[n];
            assert!(rose, "node {at} did not refuse it below the tenure");
        }
        for key in &keys {
            assert_eq!(cluster.append_when_ready(new, key, b"after").await, 4);
        }
        let four = records(&[b"before", b"during", b"across", b"after"]);
        assert_eq!(cluster.read_when_ready(new, &keys[0]).await, four);
        assert!(!armed(old), "the old holder heard of the arming");
        assert_eq!(cluster.epoch(old, group), Some(before), "it is not behind");
        // Its own copy took the try that was refused, at the offset the new
        // holder has since given to another record.
        let own = rows_of(&cluster, old, &keys[..1]).remove(0);
        assert_eq!(own.last(), Some(&(4, b"late".to_vec())), "its own copy");

        back_to_the_old_holder(&cluster, group, (old, new), &keys, &four).await;
        cluster.stop().await;
    }

    // ── a disarming with one node behind ─────────────────────────────────────

    /// What the disarming case starts from: five armed nodes, the first leading,
    /// every group at the planner's wish and sealed, every planner told to move
    /// nothing, and a lease state that can be disarmed.
    struct Armed {
        cluster: Cluster,
        /// Three groups, by what the last node is to each: it holds the first,
        /// follows in the second, and is not named by the third.
        groups: [GroupId; 3],
        /// One key of each, which the case writes itself.
        keys: Vec<String>,
        /// What was acknowledged of each of those keys, with its offset.
        acked: Vec<Vec<(u64, Vec<u8>)>>,
        /// A second key of each, with one record, for a client.
        clients: Vec<String>,
    }

    /// The start of the disarming case at `factor`. Each key has a record on
    /// every member. On the way the third group is given another holder by the
    /// case and written to there. The state cannot be disarmed then, and the
    /// reason names the group: first for its open chain, and when that is
    /// sealed, for its holder. The planner then brings it back to the ring's
    /// owner, and the state can be.
    async fn before_a_disarming(factor: u8) -> Armed {
        const ALL: [usize; 5] = [0, 1, 2, 3, 4];
        let cluster = Cluster::start(5, factor).await;
        cluster.never_lead(&[1, 2, 3, 4]);
        cluster.formed(5).await;
        cluster.arm().await;
        cluster.at_rest().await;
        until("the founder does not lead the lease group", 30, || {
            cluster.leader_among(&[0]).is_some()
        })
        .await;
        let sets = sets_by_index(&cluster);
        let find = |wanted: &dyn Fn(&Vec<usize>) -> bool| {
            let found = sets.iter().find(|(_, set)| wanted(set));
            *found.expect("such a group").0
        };
        let groups = [
            find(&|set| set[0] == 4),
            find(&|set| set[0] != 4 && set.contains(&4)),
            find(&|set| !set.contains(&4)),
        ];
        let (mut keys, mut clients) = (Vec::new(), Vec::new());
        for group in groups {
            let set = &sets[&group];
            let two = keys_in(group, 2);
            for key in &two {
                assert_eq!(cluster.append_when_ready(set[0], key, b"before").await, 1);
            }
            until("a member never took the first records", 60, || {
                let has = |at: &usize| two.iter().all(|key| cluster.held(*at, key) == 1);
                set.iter().all(has)
            })
            .await;
            keys.push(two[0].clone());
            clients.push(two[1].clone());
        }
        let mut acked = vec![vec![(1, b"before".to_vec())]; 3];

        cluster.set_mode(&ALL, Mode::Still);
        // SETTLE(cut-disarm-planner-stands-still): a mode holds from a planner's next
        // round on, and the case's own set change must not meet one of its moves.
        tokio::time::sleep(PLAN_TICK * 2).await;
        let (moved, wished) = (groups[2], &sets[&groups[2]]);
        let mut swapped = wished.clone();
        swapped.swap(0, 1);
        cluster.place(moved, &swapped).await;
        let open = DisarmFault::Refused(Refusal::Chain(moved));
        assert_eq!(cluster.may_disarm(), Err(open), "over an open chain");
        until("the move was never sealed", 60, || {
            cluster.nodes[0].parts.lease_store.state().chain_len(moved) == 0
        })
        .await;
        assert_eq!(cluster.may_disarm(), Err(DisarmFault::Differs(moved)));
        let offset = cluster
            .append_when_ready(swapped[0], &keys[2], b"moved")
            .await;
        acked[2].push((offset, b"moved".to_vec()));
        cluster.set_mode(&ALL, Mode::Moving);
        cluster.at_rest().await;
        assert_eq!(cluster.holder(0, moved), Some(wished[0]), "not back");
        cluster.set_mode(&ALL, Mode::Still);
        // SETTLE(cut-disarm-planner-stands-still-again): as above. A set change
        // between the look at the state and the disarming would leave it undone.
        tokio::time::sleep(PLAN_TICK * 2).await;
        assert_eq!(cluster.may_disarm(), Ok(()));
        Armed {
            cluster,
            groups,
            keys,
            acked,
            clients,
        }
    }

    /// The nodes of `at` are disarmed while each of `keys` has a client
    /// ([`client_of`]), from a tick before the request until two ticks after the
    /// last of them has applied it. Gives what each client was acknowledged. Fail
    /// if two acknowledgements of one key are more than a tick apart.
    async fn disarmed_under_clients(
        cluster: &Cluster,
        keys: &[String],
        at: &[usize],
    ) -> Vec<Vec<(u64, Vec<u8>)>> {
        let stop = Cell::new(false);
        let disarm = async {
            // SETTLE(cut-disarm-clients-before): the clients write for a tick under
            // the armed state before the disarming is asked for.
            tokio::time::sleep(PLAN_TICK).await;
            cluster.disarm_on(at).await;
            // SETTLE(cut-disarm-clients-after): and for two ticks under the state
            // without agreed sets, in which the assigner's first tick comes.
            tokio::time::sleep(PLAN_TICK * 2).await;
            stop.set(true);
        };
        let clients = keys.iter().map(|key| client_of(cluster, key, &stop));
        let clients = futures_util::future::join_all(clients);
        let ((), clients) = tokio::join!(disarm, clients);
        for (key, (acked, gap)) in keys.iter().zip(&clients) {
            let often = acked.len() > 20 && *gap <= SERVED_WITHIN;
            assert!(often, "{key}: {} records, {gap:?} apart", acked.len());
        }
        clients.into_iter().map(|(acked, _)| acked).collect()
    }

    /// The holder of the group of each of `keys` is acknowledged `record`, and
    /// it is written down in `acked`. `at_once`: at the first try; else it is
    /// asked again where it refuses for a moment.
    async fn each_goes_on(
        cluster: &Cluster,
        keys: &[&String],
        (record, at_once): (&[u8], bool),
        acked: &mut [&mut Vec<(u64, Vec<u8>)>],
    ) {
        for (key, acked) in keys.iter().zip(acked.iter_mut()) {
            let group = crate::placement::group_of_key(key);
            let holder = cluster.holder(0, group).expect("a holder");
            let offset = if at_once {
                let first = cluster.append(holder, key, record).await;
                first.unwrap_or_else(|refused| panic!("{key}: {refused} at the first try"))
            } else {
                cluster.append_when_ready(holder, key, record).await
            };
            acked.push((offset, record.to_vec()));
        }
    }

    /// Node `behind` hears of the lease group again and applies what it missed:
    /// no node is armed then, and its lease state is the first node's.
    async fn hears_of_the_disarming(cluster: &Cluster, behind: usize) {
        for from in [0, 1, 2, 3] {
            cluster.let_go(from, &[behind]);
        }
        let armed = |at: usize| cluster.nodes[at].parts.lease_store.is_armed();
        until("the node behind never applied the disarming", 60, || {
            !armed(behind) && leases_of(cluster, behind) == leases_of(cluster, 0)
        })
        .await;
        assert!(!(0..5).any(armed), "a node is armed");
    }

    /// Who holds each group, at which epoch, by the first node's lease state.
    fn lease_table(cluster: &Cluster) -> Vec<Option<(usize, Epoch)>> {
        let lease = |group| cluster.holder(0, group).zip(cluster.epoch(0, group));
        (0..NUM_GROUPS).map(lease).collect()
    }

    /// Fail unless, after twenty ticks more, the lease log ends at `log` and
    /// every lease is as in `before`, but for `minted`, which has a later epoch
    /// under the same holder: since `before` was taken, nothing was asked of the
    /// lease group but the case's own new epoch.
    async fn no_lease_moved(
        cluster: &Cluster,
        before: &[Option<(usize, Epoch)>],
        (minted, log): (GroupId, u64),
    ) {
        // SETTLE(cut-disarmed-rests): the claim is a negative, that the assigner
        // moves no lease after a disarming. Twenty more of its ticks pass.
        tokio::time::sleep(PLAN_TICK * 20).await;
        assert_eq!(cluster.last_log(), log, "the lease log grew");
        let now = lease_table(cluster);
        for (group, (now, then)) in (0..NUM_GROUPS).zip(now.iter().zip(before)) {
            let (now, then) = (now.expect("a lease"), then.expect("a lease"));
            let same = if group == minted {
                now.0 == then.0 && now.1 > then.1
            } else {
                now == then
            };
            assert!(same, "group {group}: {then:?}, then {now:?}");
        }
    }

    /// A disarming that one node does not hear of. Five armed nodes at `factor`,
    /// every group where the ring wishes it. What the others send the last node
    /// in the lease group is kept, and the other four are disarmed, while a
    /// client appends to a key of each of three groups, ten times a tick: one the
    /// node behind holds, one it follows in, one that does not name it. No
    /// client waits a tick for an acknowledgement. No lease has another holder
    /// or epoch after the disarming, and every holder forms, by the ring, the
    /// set the planner left. The words are those of ADR 0094, D4, D5 and D7.
    ///
    /// First nothing is refused, and nothing waits, at either factor: a
    /// disarming mints no epoch, so every holder writes at an epoch the node
    /// behind has, over a set that names it where it did before. A record is
    /// acknowledged at the first try in each of the three groups: by the node
    /// behind itself, by the holder it follows, whose record it takes, and in
    /// the third. Over six ticks more its custody rules and its floor refuse
    /// nothing, its rows stay, and the lease log gets no entry: the assigner
    /// finds every group under the ring's owner.
    ///
    /// Then the group it follows in gets a new epoch under the same holder, by
    /// an assignment of the case's own. The node behind has not heard of that
    /// epoch, and refuses what the holder sends at it as ahead of its lease
    /// state, which is the rule for any node behind on the lease log, armed or
    /// not. Its rows stay. At factor 3 the holder is acknowledged at the first
    /// try, with the third member. At factor 2 it is refused for want of a
    /// quorum, ten tries half a second apart: its set is itself and the node
    /// behind, and its new log cannot write back what it read. The other two
    /// groups go on at the first try at both factors, the node's own too: its
    /// followers are disarmed, and the epoch it writes at is their present one.
    /// The node is armed still.
    ///
    /// The node is let go and applies the disarming and the new epoch: no node
    /// is armed, and its lease state is the first node's. The holder of each of
    /// the three groups is acknowledged once more and serves exactly what was
    /// acknowledged, each record at its offset; the clients' keys are served as
    /// they were acknowledged. After twenty ticks more the lease log holds one
    /// entry more than right after the disarming, the case's new epoch, and
    /// every other lease is as before the disarming.
    ///
    /// Not drawn: a node that is behind by more than the disarming. ADR 0094
    /// names as a limit the stamp that a member keeps which was taken out of a
    /// set and named again, and leaves open what a node that was down may claim
    /// by its old stamp; unarmed rules count such a stamp, and that is for the
    /// task that brings a disarming into a broker. Nor: a truncation or a
    /// removal sent to the node behind; a write at an epoch whose set does not
    /// name it; a copy that nothing names, which the node's pass over its copies
    /// must keep while its fence is the present epoch; and what the node's copy
    /// holds afterwards of the group that got the new epoch.
    async fn a_disarming(factor: u8) {
        let Armed {
            cluster,
            groups,
            keys,
            mut acked,
            clients,
        } = before_a_disarming(factor).await;
        let (behind, others) = (4, [0, 1, 2, 3]);
        let armed = |at: usize| cluster.nodes[at].parts.lease_store.is_armed();
        let refusals = || {
            let admission = cluster.nodes[behind].parts.plane.admission();
            (admission.refused_by_gate(), admission.refused())
        };
        let rows = || [0, 1].map(|n| cluster.held(behind, &keys[n]));
        let leases = lease_table(&cluster);
        for from in others {
            cluster.keep_leases(from, &[behind]);
        }
        let written = disarmed_under_clients(&cluster, &clients, &others).await;
        assert!(armed(behind), "the node behind heard of the disarming");
        assert_eq!(lease_table(&cluster), leases, "a disarming moved a lease");
        assert_eq!(cluster.ring_sets(), cluster.wished_sets(), "the sets");
        let log = cluster.last_log();

        let refused = refusals();
        let [own, follows, third] = &mut acked[..] else {
            unreachable!("three keys")
        };
        let all: Vec<&String> = keys.iter().collect();
        each_goes_on(
            &cluster,
            &all,
            (b"disarmed", true),
            &mut [own, follows, third],
        )
        .await;
        until("the node behind never took what it follows in", 60, || {
            rows() == [2, 2]
        })
        .await;
        // SETTLE(cut-disarmed-nothing-refused): the claim is a negative, that the
        // node behind refuses and empties nothing. Its pass comes every five ticks.
        tokio::time::sleep(PLAN_TICK * 6).await;
        assert_eq!(
            (refusals(), rows()),
            (refused, [2, 2]),
            "refused or emptied"
        );
        assert_eq!(
            (lease_table(&cluster), cluster.last_log()),
            (leases.clone(), log)
        );

        cluster.mint(groups[1]).await;
        let holder = cluster.holder(0, groups[1]).expect("a holder");
        assert!(cluster.epoch(behind, groups[1]) < cluster.epoch(0, groups[1]));
        if factor == 3 {
            each_goes_on(&cluster, &[&keys[1]], (b"minted", true), &mut [follows]).await;
        }
        for _ in 0..if factor == 2 { 10 } else { 0 } {
            let waits = cluster.append(holder, &keys[1], b"try minted").await;
            let short = waits.as_ref().is_err_and(|why| why.starts_with("NoQuorum"));
            assert!(short, "without the node behind: {waits:?}");
            // SETTLE(cut-disarmed-two-wait): the claim is a negative, that a group
            // of two is not acknowledged without its second member. Ten tries.
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        until(
            "the node behind never refused a write ahead of it",
            30,
            || refusals().0[0] > refused.0[0],
        )
        .await;
        each_goes_on(
            &cluster,
            &[&keys[0], &keys[2]],
            (b"meanwhile", true),
            &mut [own, third],
        )
        .await;
        assert_eq!(rows(), [3, 2], "the rows of the node behind");
        assert!(armed(behind), "the node behind heard of the disarming");

        hears_of_the_disarming(&cluster, behind).await;
        each_goes_on(
            &cluster,
            &all,
            (b"after", false),
            &mut [own, follows, third],
        )
        .await;
        for (n, key) in keys.iter().enumerate() {
            let holder = cluster.holder(0, groups[n]).expect("a holder");
            assert_eq!(
                cluster.read_when_ready(holder, key).await,
                acked[n],
                "{key}"
            );
        }
        served_as_acknowledged(&cluster, &clients, &written).await;
        no_lease_moved(&cluster, &leases, (groups[1], log + 1)).await;
        cluster.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_disarming_with_one_node_behind_refuses_only_a_new_epoch_at_factor_3() {
        a_disarming(3).await;
    }

    /// The same at factor 2, where the group with the new epoch waits for the
    /// node behind.
    #[tokio::test(start_paused = true)]
    async fn a_disarming_with_one_node_behind_refuses_only_a_new_epoch_at_factor_2() {
        a_disarming(2).await;
    }
}
