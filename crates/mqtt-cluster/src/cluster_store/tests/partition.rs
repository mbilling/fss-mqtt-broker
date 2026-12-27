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

use super::*;
use crate::placement::WriteFloor;
use mqtt_storage::repl::ReplError;
use std::collections::BTreeSet;
use std::time::Duration;

/// The lease a node reads from its own copy of the lease map.
struct AppliedLease(Arc<Mutex<Option<Epoch>>>);

#[async_trait]
impl LeaseSource for AppliedLease {
    async fn epoch_for(&self, _group: GroupId) -> Result<Epoch, ReplError> {
        self.0.lock().unwrap().ok_or(ReplError::NotOwner)
    }
}

struct Member {
    id: NodeId,
    copy: Arc<Mutex<ReplicaState>>,
    placement: Arc<RwLock<Placement>>,
    transport: Arc<PeerReplicaTransport>,
    lease: Arc<Mutex<Option<Epoch>>>,
    log: GroupRoutedLog<AppliedLease, Arc<PeerReplicaTransport>>,
}

/// Five nodes that all see each other, with one group picked and a key in it.
struct Cluster {
    members: Vec<Member>,
    group: GroupId,
    key: String,
}

const NAMES: [&str; 5] = ["n1", "n2", "n3", "n4", "n5"];

impl Cluster {
    /// `replicas` is the replication factor. Nobody holds a lease yet.
    fn start(replicas: usize) -> Self {
        let all: BTreeSet<NodeId> = NAMES.iter().map(|n| nid(n)).collect();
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
                let placement = Arc::new(RwLock::new(p));
                let transport = Arc::new(PeerReplicaTransport::with_timeout(
                    Duration::from_millis(200),
                ));
                let lease = Arc::new(Mutex::new(None));
                let log = GroupRoutedLog::new(
                    id.clone(),
                    placement.clone(),
                    transport.clone(),
                    AppliedLease(lease.clone()),
                    copy.clone(),
                );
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
        from.transport.register(to.id.clone(), tx);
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
/// reach the copies it needs (ADR 0094 D4).
#[tokio::test]
#[ignore = "known defect #1030: both sides of a partition acknowledge"]
async fn two_sides_of_a_partition_do_not_both_acknowledge_at_factor_three() {
    let cluster = Cluster::start(3);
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
}

/// Replication factor 2, the default. Both replicas are on the smaller side, so the
/// larger side has no copy at all. It must not serve the group as if it were empty: an
/// append acknowledged there shares its offset with one acknowledged before the cut.
#[tokio::test]
#[ignore = "known defect #1030: a side without a copy starts the log over"]
async fn a_side_without_a_copy_does_not_start_the_log_over() {
    let cluster = Cluster::start(2);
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
}

/// What the heal makes of it, for the record of the defect: the append the cut-off
/// holder acknowledged is gone once the new owner has read the log back.
#[tokio::test]
#[ignore = "known defect #1030: an acknowledged append is lost at the heal"]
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
    // Reading is enough: the takeover re-commits what it recovered at its own epoch.
    let _ = taker.log.read(&cluster.key, 0, 10).await;

    // The heal. Every node sees every other again, the old holder learns that the lease
    // moved, and the copies are caught up for the sets of five nodes.
    let all: Vec<NodeId> = cluster.members.iter().map(|m| m.id.clone()).collect();
    for from in &cluster.members {
        for to in &cluster.members {
            Cluster::link(from, to);
        }
    }
    *holder.lease.lock().unwrap() = None;
    let owners = std::collections::BTreeMap::from([(cluster.group, taker.id.clone())]);
    for m in &cluster.members {
        let mut p = m.placement.write().unwrap();
        for other in cluster.members.iter().filter(|o| o.id != m.id) {
            p.observe(&other.id, MemberState::Alive, "", None);
        }
        p.set_durable_roster(all.iter().cloned().collect(), 0);
        p.set_lease_owners(owners.clone());
        stamp_current(&m.copy, &p);
    }

    assert!(
        matches!(cut_off, Ok(2)),
        "the holder has two of its three copies and was not acknowledged: {cut_off:?}"
    );
    let after = taker.log.read(&cluster.key, 0, 10).await.unwrap();
    let records: Vec<_> = after
        .iter()
        .map(|e| (e.offset, String::from_utf8_lossy(&e.record).into_owned()))
        .collect();
    assert_eq!(
        records,
        [(1, "before".to_string()), (2, "cut-off side".to_string())],
        "what the cut-off holder acknowledged is not in the log after the heal"
    );
}
