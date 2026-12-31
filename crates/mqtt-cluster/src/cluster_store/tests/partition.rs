//! Two sides of a partition and one log (issue #1030).
//!
//! A group's lease holder that is cut off with a write quorum of the group's replicas
//! goes on acknowledging appends. The other side holds it dead, gives the group to one
//! of its own nodes at a higher epoch, and that node recovers from what its side has.
//! Once both sides have acknowledged an append to the same log, no heal can keep both.
//!
//! Every node here runs the real store: its own placement, its own transport, its own
//! copy. What stands in for the rest of a node: the lease each one reads is set by the
//! test (the lease group gives the cut-off holder nothing new, and the other side a new
//! epoch), gossip verdicts are fed to each placement, and a stamp stands in for the
//! catch-up sweep.
//!
//! The lease state is a real one, holding agreed replica sets (ADR 0094), and each node
//! reads it as far as the test says the node has applied it. When a test hands a node
//! an epoch the lease group has not minted yet, the group commits what a leader on
//! that node's side would propose: the set that node's gossip gives. A real leader
//! would hold the group while the old set cannot be read (D3). The harness hands the
//! taker its epoch all the same, and the store is what has to refuse.

use super::*;
use crate::cluster_store::{grant_from_view, LeaseGrant, RecoveryRefusal};
use crate::lease_raft::{LeaseMap, LeaseRequest, SetChange};
use crate::node_registry::raft_id;
use crate::placement::WriteFloor;
use mqtt_storage::repl::ReplError;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

/// What the lease group has committed, and the lease state as of each epoch.
pub(super) struct LeaseGroup {
    pub(super) state: LeaseMap,
    /// The states a node can have applied, by the number its cell holds. The tests
    /// here number them by the lease's epoch.
    pub(super) at: BTreeMap<Epoch, LeaseMap>,
    /// Whether a node whose cell is ahead of the lease is given the group there and
    /// then, over the set its gossip gives. Off for a test that commits every state
    /// itself.
    pub(super) gives_on_demand: bool,
}

impl LeaseGroup {
    /// A lease state that is armed and holds no lease yet.
    fn armed() -> Self {
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::Arm {
            at: 0,
            names: Vec::new(),
            sets: Vec::new(),
        });
        assert!(state.is_armed());
        Self {
            state,
            at: BTreeMap::new(),
            gives_on_demand: true,
        }
    }
}

/// The lease a node reads from its own copy of the lease state: the state as of the
/// epoch the test says the node has applied.
pub(super) struct AppliedLease {
    applied: Arc<Mutex<Option<Epoch>>>,
    me: NodeId,
    placement: Arc<RwLock<Placement>>,
    leases: Arc<Mutex<LeaseGroup>>,
}

#[async_trait]
impl LeaseSource for AppliedLease {
    async fn epoch_for(&self, group: GroupId) -> Result<Epoch, ReplError> {
        self.grant_for(group).await.map(|grant| grant.epoch)
    }

    async fn grant_for(&self, group: GroupId) -> Result<LeaseGrant, ReplError> {
        let Some(applied) = *self.applied.lock().unwrap() else {
            return Err(ReplError::NotOwner);
        };
        let mut leases = self.leases.lock().unwrap();
        let present = leases.state.get(group).map_or(0, |lease| lease.epoch);
        if leases.gives_on_demand && applied > present {
            // The lease group gives the group to this node, over the set this node's
            // gossip gives: one set change, which mints the epoch the test named. Only
            // a node its own gossip names is given a lease this way; the store asks
            // this source before it asks placement, so the test has to see to that.
            let set = self.placement.read().unwrap().group_replica_set(group);
            assert_eq!(set.first(), Some(&self.me), "the taker leads its own set");
            let minted = leases.state.apply(&LeaseRequest::Place {
                names: NAMES
                    .iter()
                    .map(|n| (raft_id(&nid(n)), (*n).to_owned()))
                    .collect(),
                changes: vec![SetChange {
                    group,
                    expect: present,
                    set: set.iter().map(raft_id).collect(),
                }],
            });
            assert_eq!(minted.map(|lease| lease.epoch), Some(applied));
            let state = leases.state.clone();
            leases.at.insert(applied, state);
        }
        let state = leases
            .at
            .get(&applied)
            .expect("an epoch the lease group minted");
        grant_from_view(&state.view(group), raft_id(&self.me))
    }

    /// The lease group's state holds agreed sets, whatever this node has applied of
    /// it: the store asks it who holds a group, and not this node's placement.
    fn armed(&self) -> bool {
        self.leases.lock().unwrap().state.is_armed()
    }
}

/// A node's store, as the harness builds it.
pub(super) type Store = GroupRoutedLog<AppliedLease, Arc<PeerReplicaTransport>>;

pub(super) struct Member {
    pub(super) id: NodeId,
    pub(super) copy: Arc<Mutex<ReplicaState>>,
    pub(super) placement: Arc<RwLock<Placement>>,
    pub(super) transport: Arc<PeerReplicaTransport>,
    /// The epoch up to which the node has applied the lease state.
    pub(super) lease: Arc<Mutex<Option<Epoch>>>,
    log: Store,
}

/// Five nodes that all see each other, with one group picked and a key in it.
pub(super) struct Cluster {
    pub(super) members: Vec<Member>,
    pub(super) group: GroupId,
    pub(super) key: String,
    /// What the lease group has committed.
    pub(super) leases: Arc<Mutex<LeaseGroup>>,
}

pub(super) const NAMES: [&str; 5] = ["n1", "n2", "n3", "n4", "n5"];

impl Cluster {
    /// A store for `member` over its copy, its links and its reading of the lease
    /// state: the one it starts with, or its next life after a restart.
    pub(super) fn store_for(&self, member: &Member) -> Store {
        let source = AppliedLease {
            applied: member.lease.clone(),
            me: member.id.clone(),
            placement: member.placement.clone(),
            leases: self.leases.clone(),
        };
        GroupRoutedLog::new(
            member.id.clone(),
            member.placement.clone(),
            member.transport.clone(),
            source,
            member.copy.clone(),
        )
        .with_agreed_sets(true)
    }

    /// `replicas` is the replication factor. Nobody holds a lease yet.
    pub(super) fn start(replicas: usize) -> Self {
        let all: BTreeSet<NodeId> = NAMES.iter().map(|n| nid(n)).collect();
        let leases = Arc::new(Mutex::new(LeaseGroup::armed()));
        let members: Vec<Member> = NAMES
            .iter()
            .map(|name| {
                let id = nid(name);
                let mut p = Placement::new(id.clone(), replicas)
                    .with_write_floor(WriteFloor::Majority { declared: 1 });
                for other in NAMES.iter().filter(|o| *o != name) {
                    p.observe(
                        &nid(other),
                        MemberState::Alive,
                        &format!("{other}:7000"),
                        None,
                    );
                }
                p.set_durable_roster(all.clone(), 0);
                let copy = Arc::new(Mutex::new(ReplicaState::new()));
                stamp_current(&copy, &p);
                // The copy of a node whose store is open: it has its fences from the
                // lease state (ADR 0094 D5), which here holds no lease yet.
                assert!(copy.lock().unwrap().fill_fences(|_| 0));
                let placement = Arc::new(RwLock::new(p));
                let transport = Arc::new(PeerReplicaTransport::with_timeout(
                    Duration::from_millis(200),
                ));
                let lease = Arc::new(Mutex::new(None));
                let source = AppliedLease {
                    applied: lease.clone(),
                    me: id.clone(),
                    placement: placement.clone(),
                    leases: leases.clone(),
                };
                let log = GroupRoutedLog::new(
                    id.clone(),
                    placement.clone(),
                    transport.clone(),
                    source,
                    copy.clone(),
                )
                .with_agreed_sets(true);
                Member {
                    id,
                    copy,
                    placement,
                    transport,
                    lease,
                    log,
                }
            })
            .collect();
        let group = 0;
        let key = (0..100_000)
            .map(|i| format!("client-{i}"))
            .find(|c| group_of(c) == group)
            .map(|c| format!("q/{c}"))
            .expect("a client hashes to the group");
        let cluster = Self {
            members,
            group,
            key,
            leases,
        };
        for from in &cluster.members {
            for to in &cluster.members {
                Cluster::link(from, to);
            }
        }
        cluster
    }

    fn member(&self, id: &NodeId) -> &Member {
        self.members.iter().find(|m| m.id == *id).unwrap()
    }

    /// `from` reaches `to`: what `from` replicates lands on `to`'s copy.
    fn link(from: &Member, to: &Member) {
        if from.id == to.id {
            return;
        }
        let (tx, rx) = mpsc::unbounded_channel();
        // At the version that carries the read with a copy's facts.
        let proto = crate::peer::PROTO_AGREED_SETS;
        (from.transport).register_with_proto(to.id.clone(), tx, proto);
        spawn_follower(from.transport.clone(), to.copy.clone(), rx);
    }

    /// The group's replica set as the cluster stands before any cut, its owner first.
    fn replicas(&self) -> Vec<NodeId> {
        let set = self.members[0]
            .placement
            .read()
            .unwrap()
            .group_replica_set(self.group);
        set
    }

    /// No frame crosses between `side` and the rest, in either direction.
    fn cut(&self, side: &[NodeId]) {
        for from in &self.members {
            for to in &self.members {
                if side.contains(&from.id) != side.contains(&to.id) {
                    from.transport.fail_node(&to.id);
                }
            }
        }
    }

    /// Every node of `side` holds every other node dead. Its copies are caught up for
    /// the sets that leaves, as the catch-up sweep leaves them, and its roster is what
    /// the lease group's leader makes of it: `roster`.
    fn bury_the_rest(&self, side: &[NodeId], roster: &[NodeId]) {
        for m in self.members.iter().filter(|m| side.contains(&m.id)) {
            let mut p = m.placement.write().unwrap();
            for other in self.members.iter().filter(|o| !side.contains(&o.id)) {
                p.observe(&other.id, MemberState::Dead, "", None);
            }
            p.set_durable_roster(roster.iter().cloned().collect(), 0);
            stamp_current(&m.copy, &p);
        }
    }

    /// The node `side` takes for the group's owner once it has buried the rest.
    fn owner_on(&self, side: &[NodeId]) -> &Member {
        let owner = self
            .member(&side[0])
            .placement
            .read()
            .unwrap()
            .group_owner(self.group);
        self.member(&owner)
    }

    async fn append(&self, on: &Member, record: &[u8]) -> Result<u64, ReplError> {
        on.log.append(&self.key, record.to_vec()).await
    }

    /// The key's records as `on` serves them, with their offsets.
    async fn served(&self, on: &Member) -> Result<Vec<(u64, String)>, ReplError> {
        let entries = on.log.read(&self.key, 0, 10).await?;
        let text = |record: &[u8]| String::from_utf8_lossy(record).into_owned();
        Ok(entries
            .iter()
            .map(|e| (e.offset, text(&e.record)))
            .collect())
    }

    /// The heal. Every node sees every other again, the old holder learns that the
    /// lease moved, and the copies are caught up for the sets of five nodes. No
    /// placement is told who holds the group: the stores ask the lease state.
    fn heal(&self, old_holder: &Member) {
        let all: Vec<NodeId> = self.members.iter().map(|m| m.id.clone()).collect();
        for from in &self.members {
            for to in &self.members {
                Cluster::link(from, to);
            }
        }
        *old_holder.lease.lock().unwrap() = None;
        for m in &self.members {
            let mut p = m.placement.write().unwrap();
            for other in self.members.iter().filter(|o| o.id != m.id) {
                p.observe(&other.id, MemberState::Alive, "", None);
            }
            p.set_durable_roster(all.iter().cloned().collect(), 0);
            stamp_current(&m.copy, &p);
        }
    }

    /// Why `taker` refused the group, by the refusals it has recorded.
    fn refused_for(&self, taker: &Member) -> Vec<RecoveryRefusal> {
        let seen = refusals(&taker.log);
        assert!(seen.iter().all(|(group, _)| *group == self.group));
        seen.into_iter().map(|(_, why)| why).collect()
    }

    /// Every replica of the group holds what `holder` holds of the key. An append is done
    /// once a quorum has it, and these followers answer so fast that the delivery to the
    /// last copy can be dropped before it is sent; the layouts here need the copy on the
    /// other side of the cut to hold what was written before it.
    fn level(&self, holder: &Member) {
        let entries = holder.copy.lock().unwrap().epoch_entries(&self.key);
        for id in self.replicas().iter().filter(|id| **id != holder.id) {
            let mut copy = self.member(id).copy.lock().unwrap();
            let held: BTreeSet<u64> = copy
                .epoch_entries(&self.key)
                .iter()
                .map(|e| e.offset)
                .collect();
            for e in entries.iter().filter(|e| !held.contains(&e.offset)) {
                let op = ReplOp::Append {
                    key: self.key.clone(),
                    offset: e.offset,
                    seq: e.seq,
                    record: e.record.clone(),
                };
                assert!(copy.apply(e.epoch, &op));
            }
        }
    }
}

/// The two sides after a cut: the holder's, and the one that takes the group over.
struct Sides {
    holder: Vec<NodeId>,
    other: Vec<NodeId>,
}

impl Cluster {
    /// The holder's side is the holder and one more node of the replica set; the other
    /// three nodes are the side that holds a majority of the cluster.
    fn sides(&self) -> Sides {
        let holder: Vec<NodeId> = self.replicas().into_iter().take(2).collect();
        // The layout leans on the set naming the group's owner first: the node that is
        // given the lease has to be the one its own placement takes for the owner.
        let owner = self.member(&holder[0]).placement.read().unwrap();
        assert_eq!(owner.group_owner(self.group), holder[0]);
        drop(owner);
        let other = self
            .members
            .iter()
            .map(|m| m.id.clone())
            .filter(|id| !holder.contains(id))
            .collect();
        Sides { holder, other }
    }
}

/// Replication factor 3, five nodes, cut two against three. The holder keeps one other
/// replica on its side, which is a write quorum of the three. The larger side has the
/// third replica and takes the group over with it.
///
/// The holder has its write quorum and goes on. The other side cannot read what the holder
/// may have acknowledged, so it has to refuse: `NoQuorum`, as for any recovery that cannot
/// reach the copies it needs (ADR 0094 D4). The taker is the replica on its side and its
/// copy vouches: one of the two others is not enough to read an epoch whose holder is
/// gone.
#[tokio::test]
async fn two_sides_of_a_partition_do_not_both_acknowledge_at_factor_three() {
    let cluster = Cluster::start(3);
    let replicas = cluster.replicas();
    let sides = cluster.sides();
    let holder = cluster.member(&sides.holder[0]);
    *holder.lease.lock().unwrap() = Some(1);
    assert!(matches!(cluster.append(holder, b"before").await, Ok(1)));
    cluster.level(holder);

    cluster.cut(&sides.holder);
    let cut_off = cluster.append(holder, b"cut-off side").await;

    // The larger side holds the holder dead; the lease group, which has its quorum
    // there, drops the two from its membership and gives the group to a node there.
    cluster.bury_the_rest(&sides.other, &sides.other);
    let taker = cluster.owner_on(&sides.other);
    *taker.lease.lock().unwrap() = Some(2);
    let taken_over = cluster.append(taker, b"larger side").await;

    assert!(
        matches!(cut_off, Ok(2)),
        "the holder has two of its three copies and was not acknowledged: {cut_off:?}"
    );
    assert!(
        matches!(taken_over, Err(ReplError::NoQuorum)),
        "the side that took over answered {taken_over:?} where it has to refuse with \
         NoQuorum; the cut-off holder was acknowledged at {cut_off:?}"
    );
    assert!(
        replicas.contains(&taker.id),
        "the taker is the replica on its side"
    );
    assert_eq!(cluster.refused_for(taker), [RecoveryRefusal::ChainUnread]);
}

/// Replication factor 2, the default. Both replicas are on the smaller side, so the
/// larger side has no copy at all. It must not serve the group as if it were empty: an
/// append acknowledged there shares its offset with one acknowledged before the cut.
#[tokio::test]
async fn a_side_without_a_copy_does_not_start_the_log_over() {
    let cluster = Cluster::start(2);
    let replicas = cluster.replicas();
    let sides = cluster.sides();
    let holder = cluster.member(&sides.holder[0]);
    *holder.lease.lock().unwrap() = Some(1);
    assert!(matches!(cluster.append(holder, b"before").await, Ok(1)));
    cluster.level(holder);

    cluster.cut(&sides.holder);
    cluster.bury_the_rest(&sides.other, &sides.other);
    let taker = cluster.owner_on(&sides.other);
    *taker.lease.lock().unwrap() = Some(2);

    let taken_over = cluster.append(taker, b"larger side").await;
    assert!(
        matches!(taken_over, Err(ReplError::NoQuorum)),
        "the side that holds no copy of the log answered {taken_over:?}; offset 1 was \
         acknowledged before the cut, and the group has to wait for a copy (ADR 0094 D6)"
    );
    assert!(!replicas.contains(&taker.id), "the taker holds no copy");
    assert_eq!(cluster.refused_for(taker), [RecoveryRefusal::ChainUnread]);
}

/// The second way to the same loss: no cut-off holder that is acknowledged, but a copy
/// that was lost and counted again. At factor 2 the follower loses its store. The one
/// in its place has its fences from the lease state, holds nothing, and is stamped
/// caught up by the sweep on a side that sees nobody to heal from. The holder is cut
/// off. Whoever takes the group over reads the old epoch from the follower, the one
/// member left of its set, and that copy does not vouch: it was filled at that epoch.
/// A stamp alone used to be enough, and the log started over at offset 1.
#[tokio::test]
async fn a_lost_store_that_was_stamped_does_not_start_the_log_over() {
    let cluster = Cluster::start(2);
    let replicas = cluster.replicas();
    let (holder, follower) = (cluster.member(&replicas[0]), cluster.member(&replicas[1]));
    *holder.lease.lock().unwrap() = Some(1);
    assert!(matches!(cluster.append(holder, b"before").await, Ok(1)));
    cluster.level(holder);
    assert_eq!(
        follower
            .copy
            .lock()
            .unwrap()
            .epoch_entries(&cluster.key)
            .len(),
        1
    );
    {
        let mut fresh = ReplicaState::new();
        assert!(fresh.fill_fences(|group| u64::from(group == cluster.group)));
        *follower.copy.lock().unwrap() = fresh;
    }

    let alone = [holder.id.clone()];
    cluster.cut(&alone);
    let others: Vec<NodeId> = (cluster.members.iter())
        .map(|m| m.id.clone())
        .filter(|id| *id != holder.id)
        .collect();
    // Burying the holder stamps every copy on this side, the empty one among them.
    cluster.bury_the_rest(&others, &others);
    let stamped = follower.copy.lock().unwrap().facts(cluster.group);
    assert!(stamped.filled && !stamped.stamp.is_empty() && stamped.start == 1);

    let taker = cluster.owner_on(&others);
    *taker.lease.lock().unwrap() = Some(2);
    let taken_over = cluster.append(taker, b"after").await;
    assert!(
        matches!(taken_over, Err(ReplError::NoQuorum)),
        "a copy that lost its rows was taken for the log's history: {taken_over:?}"
    );
    assert_eq!(cluster.refused_for(taker), [RecoveryRefusal::ChainUnread]);
}

/// What the heal makes of it. During the cut the holder is acknowledged for one more
/// append, and the other side's takeover is refused and writes nothing. After the heal
/// the taker reads the old set, and serves what the cut-off holder was acknowledged
/// for. (Without agreed sets, as the broker runs until they are turned on, the taker
/// reads the copy on its side during the cut, and that append is gone after the heal:
/// issue 1030.)
#[tokio::test]
async fn an_append_acknowledged_on_the_cut_off_side_survives_the_heal() {
    let cluster = Cluster::start(3);
    let sides = cluster.sides();
    let holder = cluster.member(&sides.holder[0]);
    *holder.lease.lock().unwrap() = Some(1);
    assert!(matches!(cluster.append(holder, b"before").await, Ok(1)));
    cluster.level(holder);

    cluster.cut(&sides.holder);
    let cut_off = cluster.append(holder, b"cut-off side").await;
    cluster.bury_the_rest(&sides.other, &sides.other);
    let taker = cluster.owner_on(&sides.other);
    *taker.lease.lock().unwrap() = Some(2);
    // A read is a first touch like any other, and is refused during the cut.
    let during = cluster.served(taker).await;
    assert!(matches!(during, Err(ReplError::NoQuorum)), "{during:?}");

    cluster.heal(holder);

    assert!(
        matches!(cut_off, Ok(2)),
        "the holder has two of its three copies and was not acknowledged: {cut_off:?}"
    );
    assert_eq!(
        cluster.served(taker).await.unwrap(),
        [(1, "before".to_string()), (2, "cut-off side".to_string())],
        "what the cut-off holder acknowledged is not in the log after the heal"
    );
}

/// The control for the refusals above: a side that takes the group over and does reach
/// enough of the old set serves what was acknowledged, and goes on from there. Here
/// the cut leaves the old holder alone, and the larger side holds the two other
/// replicas: between them they hold everything the old epoch acknowledged.
#[tokio::test]
async fn a_taker_that_reaches_enough_of_the_old_set_serves_what_was_acknowledged() {
    let cluster = Cluster::start(3);
    let replicas = cluster.replicas();
    let holder = cluster.member(&replicas[0]);
    *holder.lease.lock().unwrap() = Some(1);
    assert!(matches!(cluster.append(holder, b"before").await, Ok(1)));
    cluster.level(holder);

    // The old holder is cut off alone: it has one copy of three, and no write quorum.
    let alone = [holder.id.clone()];
    cluster.cut(&alone);
    let cut_off = cluster.append(holder, b"cut-off side").await;
    assert!(
        matches!(cut_off, Err(ReplError::NoQuorum)),
        "a holder with one copy of three was acknowledged: {cut_off:?}"
    );

    let others: Vec<NodeId> = cluster
        .members
        .iter()
        .map(|m| m.id.clone())
        .filter(|id| *id != holder.id)
        .collect();
    cluster.bury_the_rest(&others, &others);
    let taker = cluster.owner_on(&others);
    *taker.lease.lock().unwrap() = Some(2);
    let taken_over = cluster.append(taker, b"larger side").await;
    assert!(
        matches!(taken_over, Ok(2)),
        "the side that holds both other replicas answered {taken_over:?}"
    );
    assert_eq!(
        cluster.served(taker).await.unwrap(),
        [(1, "before".to_string()), (2, "larger side".to_string())]
    );
}

/// The same cut, and the taker's own copy lacks the last record the old epoch
/// acknowledged: the holder and the third replica had it, which is a quorum. The
/// taker's copy vouches all the same, for a copy does not know what it was not sent.
/// With the holder gone both others are read, and the record is on one of them.
#[tokio::test]
async fn a_taker_that_lacks_the_last_record_reads_it_from_the_other_member() {
    let cluster = Cluster::start(3);
    let replicas = cluster.replicas();
    let holder = cluster.member(&replicas[0]);
    *holder.lease.lock().unwrap() = Some(1);
    assert!(matches!(cluster.append(holder, b"before").await, Ok(1)));
    cluster.level(holder);

    // The holder loses its link to the second replica, and is acknowledged by the third.
    holder.transport.fail_node(&replicas[1]);
    assert!(matches!(cluster.append(holder, b"last").await, Ok(2)));
    let on = |id: &NodeId| {
        cluster
            .member(id)
            .copy
            .lock()
            .unwrap()
            .epoch_entries(&cluster.key)
    };
    assert_eq!((on(&replicas[1]).len(), on(&replicas[2]).len()), (1, 2));

    let alone = [holder.id.clone()];
    cluster.cut(&alone);
    let others: Vec<NodeId> = (cluster.members.iter())
        .map(|m| m.id.clone())
        .filter(|id| *id != holder.id)
        .collect();
    cluster.bury_the_rest(&others, &others);
    let taker = cluster.owner_on(&others);
    assert_eq!(
        taker.id, replicas[1],
        "the taker is the replica that lacks the record"
    );
    *taker.lease.lock().unwrap() = Some(2);
    assert_eq!(
        cluster.served(taker).await.unwrap(),
        [(1, "before".to_string()), (2, "last".to_string())]
    );
}

/// A takeover that is refused leaves nothing of its epoch behind for the key: no copy
/// on its side holds an entry of the new epoch, and when the old set answers after
/// the heal the key goes on above what was acknowledged, not from offset 1.
#[tokio::test]
async fn a_refused_takeover_leaves_no_entry_of_its_epoch() {
    let cluster = Cluster::start(3);
    let sides = cluster.sides();
    let holder = cluster.member(&sides.holder[0]);
    *holder.lease.lock().unwrap() = Some(1);
    assert!(matches!(cluster.append(holder, b"before").await, Ok(1)));
    cluster.level(holder);
    cluster.cut(&sides.holder);
    cluster.bury_the_rest(&sides.other, &sides.other);
    let taker = cluster.owner_on(&sides.other);
    *taker.lease.lock().unwrap() = Some(2);
    for _ in 0..3 {
        let refused = cluster.append(taker, b"larger side").await;
        assert!(matches!(refused, Err(ReplError::NoQuorum)), "{refused:?}");
    }
    let mut held = 0;
    for m in &cluster.members {
        let entries = m.copy.lock().unwrap().epoch_entries(&cluster.key);
        held += usize::from(!entries.is_empty());
        assert!(
            entries.iter().all(|e| e.epoch < 2),
            "{:?} holds an entry of the refused epoch",
            m.id
        );
    }
    assert_eq!(held, 3, "the three replicas hold the key");

    cluster.heal(holder);
    assert!(matches!(
        cluster.append(taker, b"after the heal").await,
        Ok(2)
    ));
    assert_eq!(
        cluster.served(taker).await.unwrap(),
        [(1, "before".to_string()), (2, "after the heal".to_string())]
    );
}
