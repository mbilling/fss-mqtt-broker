//! A store that reads agreed replica sets (ADR 0094 D2, D4): a group's log is built
//! over the set the lease state names for its epoch, whatever gossip shows the node.

use super::*;
use crate::cluster_log::ClusterLog;
use crate::cluster_store::{grant_from_view, AgreedGrant, LeaseGrant};
use crate::lease_raft::{LeaseMap, LeaseRequest, SetChange};
use crate::node_registry::raft_id;
use mqtt_storage::repl::ReplError;
use std::collections::BTreeMap;

/// A lease source over a lease state the test moves: what the production source gives
/// over the node's lease store.
#[derive(Clone)]
struct StateLease {
    state: Arc<Mutex<LeaseMap>>,
    local: u64,
}

#[async_trait]
impl LeaseSource for StateLease {
    async fn epoch_for(&self, group: GroupId) -> Result<Epoch, ReplError> {
        self.grant_for(group).await.map(|grant| grant.epoch)
    }

    async fn grant_for(&self, group: GroupId) -> Result<LeaseGrant, ReplError> {
        grant_from_view(&self.state.lock().unwrap().view(group), self.local)
    }
}

fn id(name: &str) -> u64 {
    raft_id(&nid(name))
}

/// What a follower was sent, in order: each replicated write with its epoch, and each
/// read.
type Frames = Arc<Mutex<Vec<String>>>;

/// An owner and three followers that gossip shows alive, over a lease state that
/// starts armed and empty. The owner's store reads agreed sets.
struct Rig {
    log: GroupRoutedLog<StateLease, Arc<PeerReplicaTransport>>,
    state: Arc<Mutex<LeaseMap>>,
    placement: Arc<RwLock<Placement>>,
    group: GroupId,
    key: String,
    frames: BTreeMap<&'static str, Frames>,
}

const FOLLOWERS: [&str; 3] = ["f1", "f2", "f3"];

impl Rig {
    /// A rig whose lease state is `state`, with the store built to read agreed sets
    /// or not.
    fn over(state: LeaseMap, agreed_sets: bool) -> Self {
        Self::with_floor(state, agreed_sets, 1)
    }

    /// [`over`](Self::over), with the write floor at `floor` copies.
    fn with_floor(state: LeaseMap, agreed_sets: bool, floor: usize) -> Self {
        let mut p = Placement::new(nid("owner"), DEFAULT_REPLICAS).with_min_replicas(floor);
        for name in FOLLOWERS {
            p.observe(
                &nid(name),
                MemberState::Alive,
                &format!("{name}:7000"),
                None,
            );
        }
        let (group, client) = owned_group_and_client(&p);
        let key = format!("q/{}", client.0);
        let transport = Arc::new(PeerReplicaTransport::new());
        let mut frames = BTreeMap::new();
        for name in FOLLOWERS {
            let copy = Arc::new(Mutex::new(ReplicaState::new()));
            stamp_current(&copy, &p);
            let (tx, mut rx) = mpsc::unbounded_channel();
            transport.register(nid(name), tx);
            let (on, relayed) = mpsc::unbounded_channel();
            let seen: Frames = Arc::default();
            frames.insert(name, seen.clone());
            tokio::spawn(async move {
                while let Some(frame) = rx.recv().await {
                    let line = match &frame {
                        PeerMessage::Replicate { epoch, op, .. } => format!("{epoch} {op:?}"),
                        PeerMessage::ReplicaRead { key, .. } => format!("read {key}"),
                        _ => "other".to_owned(),
                    };
                    seen.lock().unwrap().push(line);
                    if on.send(frame).is_err() {
                        break;
                    }
                }
            });
            spawn_follower(transport.clone(), copy, relayed);
        }
        let own = Arc::new(Mutex::new(ReplicaState::new()));
        stamp_current(&own, &p);
        let placement = Arc::new(RwLock::new(p));
        let state = Arc::new(Mutex::new(state));
        let leases = StateLease {
            state: state.clone(),
            local: id("owner"),
        };
        let log = GroupRoutedLog::new(nid("owner"), placement.clone(), transport, leases, own)
            .with_agreed_sets(agreed_sets);
        Self {
            log,
            state,
            placement,
            group,
            key,
            frames,
        }
    }

    /// A lease state that is armed and holds no lease yet.
    fn armed_state() -> LeaseMap {
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::Arm {
            at: 0,
            names: Vec::new(),
            sets: Vec::new(),
        });
        state
    }

    /// A rig over a lease state that is armed and holds no lease yet.
    fn armed() -> Self {
        Self::over(Self::armed_state(), true)
    }

    fn apply(&self, request: &LeaseRequest) {
        let mut state = self.state.lock().unwrap();
        let before = state.clone();
        state.apply(request);
        assert!(*state != before, "{request} changed nothing");
    }

    /// The lease state gives the group the set `names`, holder first: a new epoch.
    fn place(&self, names: &[&str]) -> Epoch {
        let expect = self.epoch();
        self.apply(&LeaseRequest::Place {
            names: names.iter().map(|n| (id(n), (*n).to_owned())).collect(),
            changes: vec![SetChange {
                group: self.group,
                expect,
                set: names.iter().map(|n| id(n)).collect(),
            }],
        });
        self.epoch()
    }

    fn epoch(&self) -> Epoch {
        let state = self.state.lock().unwrap();
        state.get(self.group).map_or(0, |lease| lease.epoch)
    }

    /// The set gossip gives this node for the group, as names.
    fn gossip_set(&self) -> Vec<String> {
        let placement = self.placement.read().unwrap();
        let set = placement.group_replica_set(self.group);
        set.into_iter().map(|node| node.0).collect()
    }

    /// The group's cached log: what it was built over, whether as an agreed set, and
    /// the log itself.
    fn entry(
        &self,
    ) -> (
        Vec<String>,
        bool,
        Arc<ClusterLog<Arc<PeerReplicaTransport>>>,
    ) {
        let cache = self.log.groups.lock().unwrap();
        let entry = cache.get(&self.group).expect("the group has a log");
        let set = entry.replica_set.iter().map(|n| n.0.clone()).collect();
        (set, entry.armed, entry.log.clone())
    }

    fn sent(&self, follower: &str) -> Vec<String> {
        self.frames[follower].lock().unwrap().clone()
    }
}

/// A group's log is built over the set the lease state names for the epoch, and not
/// over the one gossip gives this node, when the two differ: here in their width and
/// in their members.
#[tokio::test]
async fn an_armed_group_is_built_over_the_set_the_lease_state_names() {
    let rig = Rig::armed();
    let gossip = rig.gossip_set();
    assert_eq!(gossip.len(), 3);
    let outside = FOLLOWERS
        .into_iter()
        .find(|f| !gossip.iter().any(|g| g == f));
    let outside = outside.expect("gossip leaves one follower out");
    rig.place(&["owner", outside]);

    // The touch itself is refused for now: the takeover over agreed sets comes next.
    assert!(matches!(
        rig.log.read(&rig.key, 0, 10).await,
        Err(ReplError::NoQuorum)
    ));
    let (set, armed, log) = rig.entry();
    assert_eq!(set, ["owner", outside]);
    assert!(armed);
    assert_eq!(log.epoch(), rig.epoch());
    assert_eq!(
        refusals(&rig.log),
        vec![(rig.group, super::super::RecoveryRefusal::ChainUnread)]
    );
}

/// A disarming keeps the epoch and drops the set. The set gossip then gives can be
/// the very same nodes, and the log is still another one: what it counts and how it
/// recovers go by the other rules. The log from before is closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_disarming_at_the_same_epoch_replaces_the_log() {
    let rig = Rig::armed();
    let gossip = rig.gossip_set();
    let names: Vec<&str> = gossip.iter().map(String::as_str).collect();
    let epoch = rig.place(&names);
    assert!(matches!(
        rig.log.read(&rig.key, 0, 10).await,
        Err(ReplError::NoQuorum)
    ));
    let (set, armed, before) = rig.entry();
    assert!(armed && set == gossip);

    // The group's first lease has nothing on its chain: the state can be disarmed.
    rig.apply(&LeaseRequest::Disarm { at: epoch });
    assert_eq!(rig.epoch(), epoch, "a disarming minted");
    rig.log.append(&rig.key, b"after".to_vec()).await.unwrap();
    let (set, armed, after) = rig.entry();
    assert!(!armed, "the log from the armed epoch was kept");
    assert_eq!(set, gossip);
    assert_eq!(after.epoch(), epoch);
    assert!(!Arc::ptr_eq(&before, &after));
    assert!(before.is_closed());
}

/// A seal changes neither the epoch nor the set: the group's log stays.
#[tokio::test]
async fn a_seal_keeps_the_log() {
    let rig = Rig::armed();
    rig.place(&["owner", "f1"]);
    let epoch = rig.place(&["owner", "f2"]);
    assert!(matches!(
        rig.log.read(&rig.key, 0, 10).await,
        Err(ReplError::NoQuorum)
    ));
    let (_, _, before) = rig.entry();
    rig.apply(&LeaseRequest::Seal {
        seals: vec![(rig.group, epoch)],
    });
    assert!(matches!(
        rig.log.read(&rig.key, 0, 10).await,
        Err(ReplError::NoQuorum)
    ));
    let (set, armed, after) = rig.entry();
    assert!(Arc::ptr_eq(&before, &after));
    assert!(armed && set == ["owner", "f2"]);
}

/// A lease source that grants this node a set that begins with another node. The
/// lease state cannot hold one; a log built over it would panic.
struct LedByAnother;

#[async_trait]
impl LeaseSource for LedByAnother {
    async fn epoch_for(&self, _group: GroupId) -> Result<Epoch, ReplError> {
        Ok(2)
    }

    async fn grant_for(&self, _group: GroupId) -> Result<LeaseGrant, ReplError> {
        Ok(LeaseGrant {
            epoch: 2,
            replication: None,
            agreed: Some(Arc::new(AgreedGrant {
                set: vec![nid("f1"), nid("owner")],
                chain: Vec::new(),
            })),
        })
    }
}

/// A set that does not begin with this node is refused, with its reason, and no log
/// is built over it.
#[tokio::test]
async fn a_set_that_does_not_begin_with_this_node_is_refused() {
    let mut p = Placement::new(nid("owner"), DEFAULT_REPLICAS);
    p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
    let (group, client) = owned_group_and_client(&p);
    let key = format!("q/{}", client.0);
    let log = GroupRoutedLog::new(
        nid("owner"),
        Arc::new(RwLock::new(p)),
        Arc::new(PeerReplicaTransport::new()),
        LedByAnother,
        Arc::new(Mutex::new(ReplicaState::new())),
    )
    .with_agreed_sets(true);
    assert!(matches!(
        log.append(&key, b"m".to_vec()).await,
        Err(ReplError::NoQuorum)
    ));
    assert_eq!(
        refusals(&log),
        vec![(group, super::super::RecoveryRefusal::SetUnusable)]
    );
    assert!(log.groups.lock().unwrap().is_empty());
}

/// The write floor is judged on the agreed set, on every append: a set of one in a
/// cluster this node knows to be larger takes no new promise, also for a key that a
/// read touched first. A read is not gated, as before.
#[tokio::test]
async fn an_agreed_set_below_the_write_floor_takes_no_append() {
    let rig = Rig::with_floor(Rig::armed_state(), true, 2);
    rig.place(&["owner"]);
    let under = |result: Result<u64, ReplError>| {
        matches!(
            result,
            Err(ReplError::UnderReplicated {
                actual: 1,
                floor: 2
            })
        )
    };
    assert!(under(rig.log.append(&rig.key, b"m".to_vec()).await));
    assert!(matches!(
        rig.log.read(&rig.key, 0, 10).await,
        Err(ReplError::NoQuorum)
    ));
    assert!(under(rig.log.append(&rig.key, b"m".to_vec()).await));
    let (set, armed, _) = rig.entry();
    assert!(armed && set == ["owner"]);
}

/// What a store does under a lease state that is not armed, traced as the frames each
/// follower is sent: appends, a read, a set change under one lease, a removal, and a
/// takeover at the next epoch.
async fn unarmed_frames(agreed_sets: bool) -> BTreeMap<&'static str, Vec<String>> {
    let mut state = LeaseMap::new();
    state.apply(&LeaseRequest::SetReplicas { r: 3 });
    let rig = Rig::over(state, agreed_sets);
    let lease = |rig: &Rig| {
        rig.apply(&LeaseRequest::Assign {
            group: rig.group,
            node: id("owner"),
        });
    };
    lease(&rig);
    for record in [b"one", b"two"] {
        rig.log.append(&rig.key, record.to_vec()).await.unwrap();
    }
    assert_eq!(rig.log.read(&rig.key, 0, 10).await.unwrap().len(), 2);
    // Gossip buries a member of the set: another set under the same lease.
    let buried = rig.gossip_set()[2].clone();
    {
        let mut p = rig.placement.write().unwrap();
        p.observe(&nid(&buried), MemberState::Dead, "gone:7000", None);
    }
    rig.log.append(&rig.key, b"three".to_vec()).await.unwrap();
    // The lease is minted again: a takeover of the key at the next epoch.
    lease(&rig);
    assert_eq!(rig.log.read(&rig.key, 0, 10).await.unwrap().len(), 3);
    rig.log.remove(&rig.key).await.unwrap();
    FOLLOWERS.into_iter().map(|f| (f, rig.sent(f))).collect()
}

/// A store built to read agreed sets does, under a lease state that is not armed,
/// exactly what a store not built for them does: the same frames to the same nodes
/// in the same order. On one thread: which follower still gets a frame once an
/// append has its quorum is a matter of scheduling, and one thread schedules both
/// runs alike.
#[tokio::test]
async fn an_unarmed_store_built_for_agreed_sets_sends_what_it_sent_before() {
    let before = unarmed_frames(false).await;
    let with = unarmed_frames(true).await;
    assert!(
        before.values().map(Vec::len).sum::<usize>() >= 8,
        "{before:?}"
    );
    assert_eq!(with, before);
}
