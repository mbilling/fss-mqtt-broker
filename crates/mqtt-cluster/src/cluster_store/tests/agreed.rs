//! A store that reads agreed replica sets (ADR 0094 D2, D4): a group's log is built
//! over the set the lease state names for its epoch, whatever gossip shows the node,
//! and a key is taken over by fencing and then reading the earlier sets.

use super::*;
use crate::cluster_log::{ClusterLog, DurableWrite, ReplicaTransport};
use crate::cluster_store::{grant_from_view, AgreedGrant, Carry, LeaseGrant, RecoveryRefusal};
use crate::cluster_store::{read_carried, seals_for, Carried};
use crate::lease_raft::{LeaseMap, LeaseRequest, SetChange};
use crate::node_registry::raft_id;
use mqtt_storage::repl::ReplError;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::watch;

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

    fn armed(&self) -> bool {
        self.state.lock().unwrap().is_armed()
    }

    fn naming(&self, group: GroupId) -> Option<crate::lease_raft::Naming> {
        Some(self.state.lock().unwrap().naming(group, self.local))
    }

    fn held(&self, group: GroupId) -> Option<crate::lease_raft::Held> {
        self.state.lock().unwrap().held(group, self.local)
    }
}

fn id(name: &str) -> u64 {
    raft_id(&nid(name))
}

/// What a follower was sent, in order: each replicated write with its epoch, and each
/// read.
type Frames = Arc<Mutex<Vec<String>>>;

/// A follower, and how the test has it behave. Like a node's copy, it takes its
/// writes one after the other, and answers a read at once, from what it holds then:
/// a copy does not order a read against the writes it has queued.
struct Follower {
    copy: Arc<Mutex<ReplicaState>>,
    frames: Frames,
    /// How it behaves: see [`Ways`].
    ways: Arc<Ways>,
    /// While true, a replicated write waits here before the copy takes it, and the
    /// writes behind it wait with it.
    hold: watch::Sender<bool>,
}

/// The ways a follower can be told to behave.
#[derive(Default)]
struct Ways {
    /// It answers reads as a copy that does not vouch: one whose store is not filled.
    hollow: AtomicBool,
    /// It takes frames off the link and does nothing with them.
    silent: AtomicBool,
    /// It takes its writes and does not answer them.
    mute: AtomicBool,
    /// It answers everything but a group listing.
    no_listing: AtomicBool,
}

/// An owner and three followers that gossip shows alive, over a lease state the test
/// moves. The owner's own writes go through a writer, as on a node.
struct Rig {
    log: GroupRoutedLog<StateLease, Arc<PeerReplicaTransport>>,
    state: Arc<Mutex<LeaseMap>>,
    placement: Arc<RwLock<Placement>>,
    transport: Arc<PeerReplicaTransport>,
    writer: mpsc::UnboundedSender<DurableWrite>,
    group: GroupId,
    key: String,
    own: Arc<Mutex<ReplicaState>>,
    /// While true, the owner's own writes wait before its copy takes them.
    own_hold: watch::Sender<bool>,
    /// While true, the owner's writer refuses every write, as a store behind its
    /// barrier does, or a disk that fails.
    own_refuses: Arc<AtomicBool>,
    followers: BTreeMap<&'static str, Follower>,
}

const FOLLOWERS: [&str; 3] = ["f1", "f2", "f3"];

/// How a rig is built.
struct Setup {
    state: LeaseMap,
    agreed_sets: bool,
    floor: usize,
    /// Whether the owner's own copy carries a caught-up stamp, for the set gossip
    /// gives. Only the entry from before the arming asks for one.
    stamped: bool,
    /// The epoch the owner's own copy stands from: 0, from the beginning; [`LOST`],
    /// a copy that vouches for nothing a test mints.
    own_start: Epoch,
    /// Whether the owner's own copy has its fences from the lease state (ADR 0094
    /// D5): a node's store has, once it is open.
    filled: bool,
    /// After how long a link gives up a member that takes a frame and does not answer.
    gives_up: Duration,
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

impl Setup {
    fn armed() -> Self {
        Self {
            state: armed_state(),
            agreed_sets: true,
            floor: 1,
            stamped: true,
            own_start: 0,
            filled: true,
            // Short: such a member is given up soon, and asked again by the next touch.
            gives_up: Duration::from_millis(200),
        }
    }
}

/// The copy's writer: its replicated writes in the order they came, each behind the
/// hold, each answered once the copy has it.
async fn take_writes(
    transport: Arc<PeerReplicaTransport>,
    copy: Arc<Mutex<ReplicaState>>,
    ways: Arc<Ways>,
    mut hold: watch::Receiver<bool>,
    mut writes: mpsc::UnboundedReceiver<(u64, Epoch, ReplOp)>,
) {
    while let Some((req_id, epoch, op)) = writes.recv().await {
        let _ = hold.wait_for(|held| !*held).await;
        let accepted = copy.lock().unwrap().apply(epoch, &op);
        if !ways.mute.load(Ordering::SeqCst) {
            transport.complete_ack(req_id, accepted);
        }
    }
}

async fn follow(
    transport: Arc<PeerReplicaTransport>,
    follower: (Arc<Mutex<ReplicaState>>, Frames, Arc<Ways>),
    hold: watch::Receiver<bool>,
    mut rx: mpsc::UnboundedReceiver<PeerMessage>,
) {
    let (copy, frames, ways) = follower;
    let (queue, writes) = mpsc::unbounded_channel();
    tokio::spawn(take_writes(
        transport.clone(),
        copy.clone(),
        ways.clone(),
        hold,
        writes,
    ));
    while let Some(frame) = rx.recv().await {
        let line = match &frame {
            PeerMessage::Replicate { epoch, op, .. } => format!("{epoch} {op:?}"),
            PeerMessage::ReplicaRead { key, .. } | PeerMessage::ReplicaReadFrom { key, .. } => {
                format!("read {key}")
            }
            PeerMessage::ReplicaReadVouched { key, .. } => facts_read(key),
            PeerMessage::ReplicaGroupKeys { group, .. } => format!("list {group}"),
            _ => "other".to_owned(),
        };
        frames.lock().unwrap().push(line);
        if ways.silent.load(Ordering::SeqCst) {
            continue;
        }
        match frame {
            PeerMessage::Replicate {
                req_id, epoch, op, ..
            } => {
                let _ = queue.send((req_id, epoch, op));
            }
            PeerMessage::ReplicaRead { req_id, key } => {
                let (watermark, complete, entries) = {
                    let copy = copy.lock().unwrap();
                    let wire = |e: crate::cluster_log::EpochEntry| crate::peer::ReplicaEntryWire {
                        offset: e.offset,
                        epoch: e.epoch,
                        seq: e.seq,
                        record: e.record,
                    };
                    (
                        copy.watermark(&key),
                        copy.complete(&key) && !ways.hollow.load(Ordering::SeqCst),
                        copy.epoch_entries(&key).into_iter().map(wire).collect(),
                    )
                };
                transport.complete_read(req_id, watermark, complete, entries);
            }
            // The read from before agreed sets on a link that pages reads: what a
            // store that is no longer armed asks, with the verdict it trusts.
            PeerMessage::ReplicaReadFrom {
                req_id, key, after, ..
            } => {
                let page = vouched_page(&copy.lock().unwrap(), &key, after);
                let complete = page.gap_free && !ways.hollow.load(Ordering::SeqCst);
                transport.complete_read_chunk(
                    req_id,
                    page.watermark,
                    complete,
                    page.entries,
                    false,
                );
            }
            PeerMessage::ReplicaReadVouched {
                req_id, key, after, ..
            } => {
                let mut page = vouched_page(&copy.lock().unwrap(), &key, after);
                page.filled &= !ways.hollow.load(Ordering::SeqCst);
                transport.complete_read_vouched(req_id, page);
            }
            PeerMessage::ReplicaGroupKeys {
                req_id,
                group,
                after,
                max_bytes,
            } if !ways.no_listing.load(Ordering::SeqCst) => {
                let mut page = {
                    let mut copy = copy.lock().unwrap();
                    listing_page(&mut copy, group, &after, max_bytes)
                };
                page.filled &= !ways.hollow.load(Ordering::SeqCst);
                transport.complete_group_keys(req_id, page);
            }
            _ => {}
        }
    }
}

/// How a follower's trace names the read that carries its copy's facts: the one an
/// armed log sends, and only over a link at the version that knows it.
fn facts_read(key: &str) -> String {
    format!("read with facts {key}")
}

/// Register the link to `follower`: at the protocol version that carries the read
/// with a copy's facts when the cluster is `armed`, and as it always was when not.
fn link_to(
    transport: &PeerReplicaTransport,
    follower: &str,
    tx: mpsc::UnboundedSender<PeerMessage>,
    armed: bool,
) {
    if armed {
        transport.register_with_proto(nid(follower), tx, crate::peer::PROTO_AGREED_SETS);
    } else {
        transport.register(nid(follower), tx);
    }
}

/// The start of a copy that does not vouch: above every epoch a test mints. As a
/// store that lost its rows and was filled again later.
const LOST: Epoch = 99;

impl Rig {
    fn start(setup: Setup) -> Self {
        let mut p = Placement::new(nid("owner"), DEFAULT_REPLICAS).with_min_replicas(setup.floor);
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
        let transport = Arc::new(PeerReplicaTransport::with_timeout(setup.gives_up));
        // The links of an armed cluster carry the read that says what a copy is; a
        // cluster that is not armed has the links it had.
        let armed = setup.state.is_armed();
        let mut followers = BTreeMap::new();
        for name in FOLLOWERS {
            let copy = Arc::new(Mutex::new(ReplicaState::new()));
            stamp_current(&copy, &p);
            // A node's store is filled once it is open, and stands from then.
            assert!(copy.lock().unwrap().fill_fences(|_| 0));
            let (tx, rx) = mpsc::unbounded_channel();
            link_to(&transport, name, tx, armed);
            let (hold, gate) = watch::channel(false);
            let follower = Follower {
                copy,
                frames: Arc::default(),
                ways: Arc::default(),
                hold,
            };
            let parts = (
                follower.copy.clone(),
                follower.frames.clone(),
                follower.ways.clone(),
            );
            tokio::spawn(follow(transport.clone(), parts, gate, rx));
            followers.insert(name, follower);
        }
        let own = Arc::new(Mutex::new(ReplicaState::new()));
        if setup.stamped {
            stamp_current(&own, &p);
        }
        if setup.filled {
            let mut own = own.lock().unwrap();
            assert!(own.fill_fences(|_| 0) && own.start_from(setup.own_start));
        } else {
            assert_eq!(
                setup.own_start, 0,
                "a store that is not filled has no start"
            );
        }
        let (own_hold, mut own_gate) = watch::channel(false);
        let own_refuses = Arc::new(AtomicBool::new(false));
        let (writer, mut queued) = mpsc::unbounded_channel::<DurableWrite>();
        let (copy, barred) = (own.clone(), own_refuses.clone());
        tokio::spawn(async move {
            while let Some((epoch, op, reply)) = queued.recv().await {
                let _ = own_gate.wait_for(|held| !*held).await;
                let open = !barred.load(Ordering::SeqCst);
                reply.send(open && copy.lock().unwrap().apply(epoch, &op));
            }
        });
        let placement = Arc::new(RwLock::new(p));
        let state = Arc::new(Mutex::new(setup.state));
        let mut rig = Self {
            log: GroupRoutedLog::new(
                nid("owner"),
                placement.clone(),
                transport.clone(),
                StateLease {
                    state: state.clone(),
                    local: id("owner"),
                },
                own.clone(),
            ),
            state,
            placement,
            transport,
            writer,
            group,
            key,
            own,
            own_hold,
            own_refuses,
            followers,
        };
        rig.log = rig.store(setup.agreed_sets);
        rig
    }

    /// A store of the owner over the rig's copy, lease state and links: the one the
    /// rig starts with, or the owner's next life after a restart.
    fn store(&self, agreed_sets: bool) -> GroupRoutedLog<StateLease, Arc<PeerReplicaTransport>> {
        let leases = StateLease {
            state: self.state.clone(),
            local: id("owner"),
        };
        GroupRoutedLog::new(
            nid("owner"),
            self.placement.clone(),
            self.transport.clone(),
            leases,
            self.own.clone(),
        )
        .with_owner_writer(Arc::new(vec![self.writer.clone()]))
        .with_agreed_sets(agreed_sets)
    }

    fn armed() -> Self {
        Self::start(Setup::armed())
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
        let all = ["owner", "f1", "f2", "f3"];
        self.apply(&LeaseRequest::Place {
            names: all.iter().map(|n| (id(n), (*n).to_owned())).collect(),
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
        self.followers[follower].frames.lock().unwrap().clone()
    }

    /// The copy of `node`: a follower's, or the owner's.
    fn copy_of(&self, node: &str) -> &Arc<Mutex<ReplicaState>> {
        match node {
            "owner" => &self.own,
            follower => &self.followers[follower].copy,
        }
    }

    /// The copy of `node` holds `records` of the rig's key at the offsets given, as
    /// `epoch` wrote them.
    fn puts(&self, node: &str, epoch: Epoch, records: &[(u64, &str)]) {
        self.puts_key(node, epoch, &self.key, records);
    }

    /// The same of `key`, another key of the rig's group.
    fn puts_key(&self, node: &str, epoch: Epoch, key: &str, records: &[(u64, &str)]) {
        let mut copy = self.copy_of(node).lock().unwrap();
        for (offset, record) in records {
            let op = ReplOp::Append {
                key: key.to_owned(),
                offset: *offset,
                seq: *offset,
                record: record.as_bytes().to_vec(),
            };
            assert!(copy.apply(epoch, &op), "{node} refused a write at {epoch}");
        }
    }

    /// The copy of `node` has let go of the rig's key up to `up_to`, at `epoch`.
    fn mark(&self, node: &str, epoch: Epoch, up_to: u64) {
        self.mark_key(node, epoch, &self.key, up_to);
    }

    /// The copy of `node` holds the record of a carry of the rig's group: written at
    /// the epoch `tag`, and naming the epoch `body`.
    fn plants_record(&self, node: &str, tag: Epoch, body: Epoch) {
        let op = ReplOp::Append {
            key: super::super::carry::carried_key(self.group).to_owned(),
            offset: 1,
            seq: 1,
            record: super::super::carry::encode_carried(body),
        };
        assert!(self.copy_of(node).lock().unwrap().apply(tag, &op));
    }

    /// The epochs the records of the group's carry on the copy of `node` name.
    fn records_on(&self, node: &str) -> Vec<Option<Epoch>> {
        let key = super::super::carry::carried_key(self.group);
        let held = self.copy_of(node).lock().unwrap().epoch_entries(key);
        let named =
            |e: &crate::cluster_log::EpochEntry| super::super::carry::decode_carried(&e.record);
        held.iter().map(named).collect()
    }

    /// How many frames the followers were sent, all told.
    fn frames(&self) -> usize {
        FOLLOWERS.iter().map(|f| self.sent(f).len()).sum()
    }

    /// The epochs `key` is held at on the copy of `node`, one for each entry.
    fn epochs_of(&self, node: &str, key: &str) -> Vec<Epoch> {
        let held = self.copy_of(node).lock().unwrap().epoch_entries(key);
        held.iter().map(|e| e.epoch).collect()
    }

    /// The same of `key`, another key of the rig's group.
    fn mark_key(&self, node: &str, epoch: Epoch, key: &str, up_to: u64) {
        let op = ReplOp::Truncate {
            key: key.to_owned(),
            up_to,
        };
        assert!(self.copy_of(node).lock().unwrap().apply(epoch, &op));
    }

    /// The store of `node` (a follower, or the owner) is gone. The one in its place
    /// holds nothing, and got its fences when every lease stood at `epoch`: its
    /// copies stand from there.
    fn lost(&self, node: &str, epoch: Epoch) {
        let copy = self.copy_of(node);
        let mut fresh = ReplicaState::new();
        assert!(fresh.fill_fences(|_| epoch));
        *copy.lock().unwrap() = fresh;
    }

    /// The copy of `node` (a follower, or the owner) carries a caught-up stamp for
    /// `set` in the rig's group, as the sweep leaves one.
    fn stamped_for(&self, node: &str, set: &[&str]) {
        let copy = self.copy_of(node);
        let set: Vec<NodeId> = set.iter().map(|name| nid(name)).collect();
        (copy.lock().unwrap()).mark_groups_current(&[(self.group, set)]);
    }

    /// The copy of `node` (a follower, or the owner) holds `records` of the rig's key
    /// at offsets 1.., as `epoch` wrote them.
    fn holds(&self, node: &str, epoch: Epoch, records: &[&str]) {
        let copy = self.copy_of(node);
        let mut copy = copy.lock().unwrap();
        for (offset, record) in (1..).zip(records) {
            let op = ReplOp::Append {
                key: self.key.clone(),
                offset,
                seq: offset,
                record: record.as_bytes().to_vec(),
            };
            assert!(copy.apply(epoch, &op), "{node} refused a write at {epoch}");
        }
    }

    /// The key's records as the store serves them.
    async fn records(&self) -> Result<Vec<String>, ReplError> {
        let entries = self.log.read(&self.key, 0, 100).await?;
        let text = |record: &[u8]| String::from_utf8_lossy(record).into_owned();
        Ok(entries.iter().map(|e| text(&e.record)).collect())
    }

    fn set_silent(&self, follower: &str, silent: bool) {
        let ways = &self.followers[follower].ways;
        ways.silent.store(silent, Ordering::SeqCst);
    }

    fn set_hollow(&self, follower: &str) {
        let ways = &self.followers[follower].ways;
        ways.hollow.store(true, Ordering::SeqCst);
    }

    /// `follower` answers its fence and its reads, and no group listing.
    fn set_no_listing(&self, follower: &str, none: bool) {
        let ways = &self.followers[follower].ways;
        ways.no_listing.store(none, Ordering::SeqCst);
    }

    /// How many pages of a group listing `follower` was asked for.
    fn listings(&self, follower: &str) -> usize {
        let sent = self.sent(follower);
        sent.iter()
            .filter(|frame| frame.starts_with("list "))
            .count()
    }

    /// `count` further keys of the rig's group.
    fn keys(&self, count: usize) -> Vec<String> {
        let candidates = (0..1_000_000).map(|i| format!("q/more-{i}"));
        let ours = candidates.filter(|key| super::super::group_of_key(key) == self.group);
        ours.take(count).collect()
    }

    /// The link to `follower` is gone: a frame for it is refused at once.
    fn unlink(&self, follower: &str) {
        self.transport.fail_node(&nid(follower));
    }

    /// The link to `follower` is back, to the copy it had.
    fn relink(&self, follower: &'static str) {
        let (tx, rx) = mpsc::unbounded_channel();
        let armed = self.state.lock().unwrap().is_armed();
        link_to(&self.transport, follower, tx, armed);
        let known = &self.followers[follower];
        let parts = (known.copy.clone(), known.frames.clone(), known.ways.clone());
        let gate = known.hold.subscribe();
        tokio::spawn(follow(self.transport.clone(), parts, gate, rx));
    }

    /// Let the tasks run until `done`, and no longer than a task could need.
    async fn until(&self, done: impl Fn() -> bool) {
        for _ in 0..10_000 {
            if done() {
                break;
            }
            tokio::task::yield_now().await;
        }
    }

    /// How many removals `follower` was sent.
    fn removals(&self, follower: &str) -> usize {
        let sent = self.sent(follower);
        sent.iter().filter(|frame| frame.contains("Remove")).count()
    }

    /// How many times `follower` was sent the fence at `epoch`.
    fn fences(&self, follower: &str, epoch: Epoch) -> usize {
        let fence = self.fence_frame(epoch);
        self.sent(follower).iter().filter(|f| **f == fence).count()
    }

    fn set_mute(&self, follower: &str, mute: bool) {
        let ways = &self.followers[follower].ways;
        ways.mute.store(mute, Ordering::SeqCst);
    }

    /// What the copy of `node` holds of the rig's key: offset, tag and record.
    fn held(&self, node: &str) -> Vec<(u64, (Epoch, u64), String)> {
        let copy = self.copy_of(node);
        let entries = copy.lock().unwrap().epoch_entries(&self.key);
        let text = |record: &[u8]| String::from_utf8_lossy(record).into_owned();
        (entries.iter())
            .map(|e| (e.offset, (e.epoch, e.seq), text(&e.record)))
            .collect()
    }

    /// Another key of the rig's group.
    fn other_key(&self) -> String {
        (0..100_000)
            .map(|i| format!("q/other-{i}"))
            .find(|key| super::super::group_of_key(key) == self.group)
            .unwrap()
    }

    /// The fence frame a member is sent at `epoch`: a truncation up to 0 on the
    /// group's floor key.
    fn fence_frame(&self, epoch: Epoch) -> String {
        let fence = ReplOp::Truncate {
            key: super::super::floor_key(self.group).to_string(),
            up_to: 0,
        };
        format!("{epoch} {fence:?}")
    }

    /// The group has run at epoch 1 under `f1` over [f1, f2], which acknowledged
    /// "a" and "b", and is this node's at epoch 2 over [owner, f3].
    fn taken_from_f1(&self) -> Epoch {
        assert_eq!(self.place(&["f1", "f2"]), 1);
        self.holds("f1", 1, &["a", "b"]);
        self.holds("f2", 1, &["a", "b"]);
        self.place(&["owner", "f3"])
    }
}

/// The rig's followers answer a group listing as a node does: in pages, every key
/// with an entry or a mark, with what the copy is. One told not to list answers its
/// other frames and no listing, and the listing is none.
#[tokio::test(start_paused = true)]
async fn the_rigs_followers_list_a_group_in_pages_with_their_facts() {
    let rig = Rig::armed();
    let mut keys = rig.keys(3);
    for (key, record) in keys.iter().zip(["a", "b", "c"]) {
        rig.puts_key("f1", 1, key, &[(1, record)]);
    }
    // One of them is a mark alone.
    rig.mark_key("f1", 1, &keys[1], 1);
    keys.sort();
    let facts = rig.copy_of("f1").lock().unwrap().facts(rig.group);
    // A page walks one key.
    rig.transport.set_listing_page_bytes(1);
    let listing = rig.transport.list_group(&nid("f1"), rig.group).await;
    let listing = listing.expect("a listing");
    assert_eq!((listing.keys, listing.facts), (keys, facts));
    assert_eq!(rig.listings("f1"), 3, "a page for each key");

    rig.set_no_listing("f1", true);
    let none = rig.transport.list_group(&nid("f1"), rig.group).await;
    assert!(none.is_none(), "{none:?}");
    assert_eq!(rig.listings("f1"), 4, "it was asked");
}

/// What the rig's store lists for its group's carry, or the name of the rule that
/// refused.
async fn listed_for_carry(
    rig: &Rig,
    recorded: bool,
) -> Result<super::super::takeover::Listed, &'static str> {
    listed_by(&rig.log, rig.group, recorded).await
}

/// The same of `store`, which can be a second store over the rig's copies: a holder
/// that came back.
async fn listed_by(
    store: &GroupRoutedLog<StateLease, Arc<PeerReplicaTransport>>,
    group: GroupId,
    recorded: bool,
) -> Result<super::super::takeover::Listed, &'static str> {
    let key = super::super::carry::carried_key(group);
    let found = store.entry_of(key, group, false).await;
    let (entry, grant, _) = found.map_err(|refused| refused.why)?;
    let agreed = grant.agreed.expect("the lease state is armed");
    let listed = store.list_for_carry(group, &entry, &agreed, recorded);
    listed.await.map_err(|refused| refused.why)
}

/// A member is listed only after it has answered the fence, as it is read only after
/// it. A listing is no snapshot: asked with the fence, it would miss a write of the
/// old epoch that is queued at the member before the fence. Here a key's first record
/// is on its way to a member of the old set when the group moves, and the listing has
/// the key.
#[tokio::test(start_paused = true)]
async fn a_listing_from_before_the_fence_is_not_used() {
    use super::super::takeover::Work;
    let rig = Arc::new(Rig::armed());
    assert_eq!(rig.place(&["f1", "f2", "f3"]), 1);
    let late = rig.keys(1).remove(0);
    rig.followers["f2"].hold.send(true).unwrap();
    let first = ReplOp::Append {
        key: late.clone(),
        offset: 1,
        seq: 1,
        record: b"x".to_vec(),
    };
    let on_its_way = {
        let rig = rig.clone();
        tokio::spawn(async move { rig.transport.deliver(&nid("f2"), 1, &first).await })
    };
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
    // The group moves. The old holder does not vouch, so the two others have to
    // list, and one of them has not answered its fence.
    let epoch = rig.place(&["owner", "f3"]);
    rig.set_hollow("f1");
    let listing = {
        let rig = rig.clone();
        tokio::spawn(async move { listed_for_carry(&rig, false).await })
    };
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
    assert_eq!(rig.sent("f2")[1..], [rig.fence_frame(epoch)], "asked early");
    rig.followers["f2"].hold.send(false).unwrap();
    assert!(on_its_way.await.unwrap());
    let listed = listing.await.unwrap().expect("a listing");
    assert_eq!(listed.work, Work::Carry);
    assert!(listed.keys.contains(&late), "{:?}", listed.keys);
    assert_eq!(rig.listings("f2"), 1);
}

/// An entry is listed by its holder, or by enough of its other members, as a key's
/// touch reads it: the holder took every write the entry acknowledged, and so did
/// all but half of the others between them. One of the others alone lists nothing
/// that counts, and the carry is refused as a touch is.
#[tokio::test(start_paused = true)]
async fn an_entry_is_listed_by_its_holder_or_enough_of_the_others() {
    let cases: [(&[&str], bool); 3] = [
        (&["f1"], true),
        (&["f2", "f3"], true),
        (&["f1", "f3"], false),
    ];
    for (not_listing, listed) in cases {
        let rig = Rig::armed();
        assert_eq!(rig.place(&["f1", "f2", "f3"]), 1);
        for member in ["f1", "f2", "f3"] {
            rig.holds(member, 1, &["a"]);
        }
        rig.place(&["owner", "f3"]);
        for member in not_listing {
            rig.set_no_listing(member, true);
        }
        match listed_for_carry(&rig, false).await {
            Ok(got) if listed => assert!(got.keys.contains(&rig.key), "{got:?}"),
            Err("chain-unread") if !listed => {}
            other => panic!("without {not_listing:?}: {other:?}"),
        }
    }
}

/// A member whose copy does not vouch lists nothing that counts: its listing arrives,
/// and the entry still needs the members that do. Here that is the entry's holder,
/// with one other member silent to listings.
#[tokio::test(start_paused = true)]
async fn a_member_whose_facts_do_not_vouch_lists_nothing_that_counts() {
    for (silent, listed) in [(None, true), (Some("f2"), false)] {
        let rig = Rig::armed();
        assert_eq!(rig.place(&["f1", "f2", "f3"]), 1);
        for member in ["f1", "f2", "f3"] {
            rig.holds(member, 1, &["a"]);
        }
        rig.place(&["owner", "f3"]);
        rig.set_hollow("f1");
        if let Some(member) = silent {
            rig.set_no_listing(member, true);
        }
        let got = listed_for_carry(&rig, false).await;
        assert_eq!(rig.listings("f1"), 1, "it was asked, and answered");
        assert_eq!(got.as_ref().map(|_| ()).is_ok(), listed, "{got:?}");
        if !listed {
            assert_eq!(got.err(), Some("chain-unread"));
        }
    }
}

/// A listing that does not count still adds its keys. Here the old holder's store is
/// not filled, so its listing stands for nothing; it alone holds one key. The two
/// members that count are listed after it: one is held until the old holder's
/// listing is in. The key is in what the carry is given to take over, and that key's
/// own touch judges what is read of it.
#[tokio::test(start_paused = true)]
async fn a_listing_that_does_not_count_still_adds_its_keys() {
    let rig = Arc::new(Rig::start(slow_links()));
    assert_eq!(rig.place(&["f1", "f2", "f3"]), 1);
    for member in ["f1", "f2", "f3"] {
        rig.holds(member, 1, &["a"]);
    }
    let only = rig.other_key();
    rig.puts_key("f1", 1, &only, &[(1, "x")]);
    rig.place(&["owner", "f3"]);
    rig.set_hollow("f1");
    rig.followers["f2"].hold.send(true).unwrap();
    let listing = {
        let rig = rig.clone();
        tokio::spawn(async move { listed_for_carry(&rig, false).await })
    };
    rig.until(|| rig.listings("f1") == 1).await;
    assert_eq!(rig.listings("f1"), 1, "the old holder was not listed");
    for _ in 0..1000 {
        tokio::task::yield_now().await;
    }
    rig.followers["f2"].hold.send(false).unwrap();
    let listed = listing.await.unwrap().unwrap();
    assert!(listed.keys.contains(&only), "{:?}", listed.keys);
}

/// A holder that was a follower of the earlier set counts for that set's entry and
/// does not read it alone: at three members it is one of the two others the entry
/// needs. So the members are fenced and listed all the same, and a key the old
/// holder and the other follower acknowledged between them, which this node never
/// got, is in the listing whichever of the two answers first.
#[tokio::test(start_paused = true)]
async fn a_new_holder_from_the_old_set_still_lists_others() {
    use super::super::takeover::Work;
    let rig = Rig::armed();
    assert_eq!(rig.place(&["f1", "owner", "f2"]), 1);
    let missed = rig.keys(1).remove(0);
    for member in ["f1", "f2"] {
        rig.puts_key(member, 1, &missed, &[(1, "x")]);
    }
    rig.place(&["owner", "f3"]);
    let listed = listed_for_carry(&rig, false).await.expect("a listing");
    assert_eq!(listed.work, Work::Carry);
    assert!(listed.keys.contains(&missed), "{:?}", listed.keys);
    assert!(rig.listings("f1") + rig.listings("f2") > 0);
}

/// What a carry has to do goes by the chain, the record and this node's own copy.
/// With no earlier set there is nothing. With one, and no record, the group is
/// carried, also where the holder stayed and its own copy reads everything: nobody is
/// fenced or listed then. With the record written there is nothing again, unless the
/// own copy was lost since: then it is filled again from the members, and they are
/// listed.
#[tokio::test(start_paused = true)]
async fn the_work_of_a_carry_goes_by_the_chain_the_record_and_the_own_copy() {
    use super::super::takeover::Work;
    let rig = Rig::armed();
    assert_eq!(rig.place(&["owner", "f1"]), 1);
    let first = listed_for_carry(&rig, false).await.expect("a listing");
    assert_eq!(first.work, Work::Nothing, "no earlier set");

    let epoch = rig.place(&["owner", "f2"]);
    let own = rig.keys(1).remove(0);
    rig.puts_key("owner", 1, &own, &[(1, "x")]);
    let carry = listed_for_carry(&rig, false).await.expect("a listing");
    assert_eq!(carry.work, Work::Carry);
    assert!(carry.keys.contains(&own), "{:?}", carry.keys);
    let recorded = listed_for_carry(&rig, true).await.expect("a listing");
    assert_eq!(recorded.work, Work::Nothing, "the record is written");
    // More turns than a fence on its way would need.
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    for member in ["f1", "f2"] {
        let sent = rig.sent(member);
        assert_eq!(sent, Vec::<String>::new(), "{member} was fenced or asked");
    }

    // The store is lost after the record: the copy in its place stands from this
    // epoch and reads nothing of the one before.
    rig.puts_key("f1", 1, &own, &[(1, "x")]);
    rig.lost("owner", epoch);
    let back = rig.store(true);
    let refill = listed_by(&back, rig.group, true).await.expect("a listing");
    assert_eq!(refill.work, Work::Refill);
    assert!(refill.keys.contains(&own), "{:?}", refill.keys);
    assert_eq!(rig.listings("f1"), 1, "the other member of the earlier set");
}

/// A listing has no gap test. The entry from before the arming is read from copies
/// whose key is gap-free, and a listing names keys, not their offsets: it counts as
/// a copy without a hole, and whether a key has one is for that key's own touch.
/// Counted as a copy with a hole, no listing could ever stand for that entry.
#[tokio::test(start_paused = true)]
async fn a_listing_has_no_gap_test_for_the_entry_from_before_the_arming() {
    let rig = armed_over_three();
    rig.place(&["owner", "f3"]);
    let listed = listed_for_carry(&rig, false).await.expect("a listing");
    assert!(listed.keys.contains(&rig.key), "{:?}", listed.keys);
    assert!(rig.listings("f1") + rig.listings("f2") > 0);
}

/// What `store` reads of `key`, as text.
async fn read_by(
    store: &GroupRoutedLog<StateLease, Arc<PeerReplicaTransport>>,
    key: &String,
) -> Result<Vec<String>, ReplError> {
    let entries = store.read(key, 0, usize::MAX).await?;
    let text = |record: &[u8]| String::from_utf8_lossy(record).into_owned();
    Ok(entries.iter().map(|e| text(&e.record)).collect())
}

/// A rig whose group came to this node from `f1` and `f2` and whose carry is under
/// way in a task of its own, stopped where the one listed key's re-commit is on its
/// way to the follower `f3`, which is held. The record's own key was taken over
/// before, with everybody answering.
async fn carry_held_at_its_one_key() -> (Arc<Rig>, tokio::task::JoinHandle<Carry>) {
    let rig = Arc::new(Rig::armed());
    rig.taken_from_f1();
    let record_key = super::super::carry::carried_key(rig.group).to_owned();
    assert!(rig.log.read(&record_key, 0, 10).await.unwrap().is_empty());
    rig.followers["f3"].hold.send(true).unwrap();
    let carry = {
        let rig = rig.clone();
        tokio::spawn(async move { rig.log.carry_group(rig.group).await })
    };
    let under_way = |rig: &Rig| {
        let sent = rig.sent("f3");
        (sent.iter()).any(|frame| frame.contains("Append") && frame.contains(&rig.key))
    };
    rig.until(|| under_way(&rig)).await;
    assert!(under_way(&rig), "the key's takeover did not begin");
    (rig, carry)
}

/// The distinct keys among `keys` that `node` was sent an append of.
fn appended_to(rig: &Rig, node: &str, keys: &[String]) -> usize {
    let sent = rig.sent(node);
    let appends: Vec<&String> = sent.iter().filter(|f| f.contains("Append")).collect();
    let begun = |key: &&String| appends.iter().any(|frame| frame.contains(key.as_str()));
    keys.iter().filter(begun).count()
}

/// A rig whose group came to this node from `f1` and `f2`, which hold `count` keys of
/// it between them, with the record's own key taken over already.
async fn with_keys_to_carry(count: usize) -> (Arc<Rig>, Vec<String>, Epoch) {
    let rig = Arc::new(Rig::armed());
    assert_eq!(rig.place(&["f1", "f2"]), 1);
    let keys = rig.keys(count);
    for key in &keys {
        for member in ["f1", "f2"] {
            rig.puts_key(member, 1, key, &[(1, "x")]);
        }
    }
    let epoch = rig.place(&["owner", "f3"]);
    let record_key = super::super::carry::carried_key(rig.group).to_owned();
    assert!(rig.log.read(&record_key, 0, 10).await.unwrap().is_empty());
    (rig, keys, epoch)
}

/// A rig whose group came to this node at epoch 2 from `f1` and `f2`, with the rig's
/// key read once, the record of a carry on this node's copy, written at epoch 2 and
/// naming `names`, and the two members of the earlier set silent from then on.
async fn carried_from_f1(setup: Setup, names: Epoch) -> Rig {
    let rig = Rig::start(setup);
    let epoch = rig.taken_from_f1();
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    rig.plants_record("owner", epoch, names);
    rig.set_silent("f1", true);
    rig.set_silent("f2", true);
    rig
}

/// A key first touched after the group was carried reads no earlier set: this node's
/// own copy holds the record, and with it everything the earlier epochs acknowledged.
/// The members of the earlier set are not asked, and need not answer.
#[tokio::test(start_paused = true)]
async fn a_key_first_touched_after_the_record_reads_no_earlier_set() {
    let rig = carried_from_f1(Setup::armed(), 2).await;
    let asked = (rig.sent("f1").len(), rig.sent("f2").len());
    let other = rig.other_key();
    assert_eq!(rig.log.append(&other, b"x".to_vec()).await.unwrap(), 1);
    assert_eq!((rig.sent("f1").len(), rig.sent("f2").len()), asked);
}

/// A holder that comes back at its epoch and finds its record reads its own epoch
/// only, from its own copy: a key it holds is served with the earlier set silent.
#[tokio::test(start_paused = true)]
async fn a_restarted_holder_that_finds_its_record_reads_its_own_epoch_only() {
    let rig = carried_from_f1(Setup::armed(), 2).await;
    let back = rig.store(true);
    assert_eq!(read_by(&back, &rig.key).await.unwrap(), ["a", "b"]);
}

/// A holder that comes back and holds nothing of a key still reads the earlier sets
/// for it, record or not. It numbers the key on from what it reads, and of a key it
/// holds nothing of a member can still hold an attempt at a higher number.
#[tokio::test(start_paused = true)]
async fn a_restarted_holder_without_a_row_of_the_key_still_reads_the_chain() {
    let rig = carried_from_f1(Setup::armed(), 2).await;
    let back = rig.store(true);
    let other = rig.other_key();
    let refused = back.append(&other, b"x".to_vec()).await;
    assert!(matches!(refused, Err(ReplError::NoQuorum)), "{refused:?}");
    rig.set_silent("f1", false);
    rig.set_silent("f2", false);
    tokio::time::sleep(super::super::takeover::FENCE_RETRY).await;
    assert_eq!(back.append(&other, b"x".to_vec()).await.unwrap(), 1);
}

/// A record that names another epoch shortens nothing, whatever epoch it was written
/// at: a later holder takes the record over like any key and writes it again under
/// its own tag, with the body as it was.
#[tokio::test(start_paused = true)]
async fn a_record_of_another_epoch_shortens_nothing() {
    let rig = carried_from_f1(Setup::armed(), 1).await;
    let other = rig.other_key();
    let refused = rig.log.append(&other, b"x".to_vec()).await;
    assert!(matches!(refused, Err(ReplError::NoQuorum)), "{refused:?}");
}

/// A record on a copy that does not vouch for the epoch shortens nothing: a store
/// that was lost and filled again holds the record, and none of what it stands for.
#[tokio::test(start_paused = true)]
async fn a_record_on_a_copy_that_does_not_vouch_shortens_nothing() {
    let lost = Setup {
        own_start: LOST,
        ..Setup::armed()
    };
    let rig = carried_from_f1(lost, 2).await;
    let other = rig.other_key();
    let refused = rig.log.append(&other, b"x".to_vec()).await;
    assert!(matches!(refused, Err(ReplError::NoQuorum)), "{refused:?}");
}

/// A key of which this node's own copy holds only the top of an earlier re-commit
/// still reads the earlier set, record or not: the top is not the key, and the rest
/// is where it was read from.
#[tokio::test(start_paused = true)]
async fn a_key_with_only_the_top_of_a_try_still_reads_the_chain() {
    let rig = Rig::armed();
    assert_eq!(rig.place(&["f1", "f2"]), 1);
    for member in ["f1", "f2"] {
        rig.holds(member, 1, &["a", "b", "c"]);
    }
    let epoch = rig.place(&["owner", "f3"]);
    rig.puts("owner", epoch, &[(3, "c")]);
    rig.plants_record("owner", epoch, epoch);
    assert_eq!(rig.records().await.unwrap(), ["a", "b", "c"]);
}

/// A group that came to this node from another set is carried: every key the earlier
/// set acknowledged is on this node's copy and on its follower at this epoch, and
/// then the record says so, on both. The next call finds the record and asks nobody.
#[tokio::test(start_paused = true)]
async fn a_carried_group_has_every_key_on_the_holders_copy_at_its_epoch() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    let more = rig.keys(2);
    for (key, member) in more.iter().zip(["f1", "f2"]) {
        // Two more keys: both on the old holder, one of them on its follower too.
        rig.puts_key("f1", 1, key, &[(1, "x")]);
        rig.puts_key(member, 1, key, &[(1, "x")]);
    }
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    for key in [&rig.key, &more[0], &more[1]] {
        for node in ["owner", "f3"] {
            let at = rig.epochs_of(node, key);
            assert!(
                !at.is_empty() && at.iter().all(|e| *e == epoch),
                "{node} {key}"
            );
        }
    }
    for node in ["owner", "f3"] {
        assert_eq!(rig.records_on(node), [Some(epoch)], "{node}");
    }
    let status = rig.log.carry_status();
    assert_eq!(status, BTreeMap::from([(rig.group, Carry::Carried(epoch))]));

    let asked = rig.frames();
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    assert_eq!(rig.frames(), asked, "a carry that is recorded asks nobody");
}

/// A queue that was read to its end is a mark and no entry, and it is carried like
/// any key. After the seal nothing reads the earlier set any more; had the carry
/// left the queue out, its next record would be numbered from 1, below the mark the
/// older copies hold.
#[tokio::test(start_paused = true)]
async fn a_drained_queue_is_carried_and_the_next_append_lands_above_its_mark() {
    let rig = Rig::armed();
    assert_eq!(rig.place(&["f1", "f2"]), 1);
    for member in ["f1", "f2"] {
        rig.mark(member, 1, 10);
    }
    let epoch = rig.place(&["owner", "f3"]);
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    rig.apply(&LeaseRequest::Seal {
        seals: vec![(rig.group, epoch)],
    });
    rig.set_silent("f1", true);
    rig.set_silent("f2", true);
    assert_eq!(
        rig.log.append(&rig.key, b"next".to_vec()).await.unwrap(),
        11
    );
}

/// A change of the set under the same holder is carried from the holder's own copy:
/// it took every write of the earlier epoch, so nobody is fenced or listed, and the
/// keys go to the member that is new.
#[tokio::test(start_paused = true)]
async fn a_change_under_the_same_holder_is_carried_from_its_own_copy_and_fences_nobody() {
    let rig = Rig::armed();
    assert_eq!(rig.place(&["owner", "f1"]), 1);
    assert_eq!(rig.log.append(&rig.key, b"a".to_vec()).await.unwrap(), 1);
    let epoch = rig.place(&["owner", "f2"]);
    let (old, outside) = (rig.sent("f1").len(), rig.sent("f3").len());
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    assert_eq!((rig.sent("f1").len(), rig.sent("f3").len()), (old, outside));
    assert_eq!(rig.epochs_of("f2", &rig.key), [epoch]);
    assert_eq!(rig.records_on("f2"), [Some(epoch)]);
}

/// A holder that comes back at its epoch finds its record and has nothing to carry:
/// nobody is asked. Without the record it carries again.
#[tokio::test(start_paused = true)]
async fn a_holder_that_comes_back_finds_its_record_or_carries_again() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    rig.set_silent("f1", true);
    rig.set_silent("f2", true);
    let asked = (rig.sent("f1").len(), rig.sent("f2").len());
    let back = rig.store(true);
    assert_eq!(back.carry_group(rig.group).await, Carry::Carried(epoch));
    assert_eq!(read_by(&back, &rig.key).await.unwrap(), ["a", "b"]);
    let now = (rig.sent("f1").len(), rig.sent("f2").len());
    assert_eq!(now, asked, "it has its record, and asks no earlier set");

    // Another group of keys under the same story, with the record never written.
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    let back = rig.store(true);
    assert_eq!(back.carry_group(rig.group).await, Carry::Carried(epoch));
    assert_eq!(rig.records_on("owner"), [Some(epoch)]);
}

/// A holder whose store was lost, with no earlier set left to carry, is filled again
/// from its follower: every key is on its copy afterwards, and no record is written
/// for that. It is done once in the life of the log: the copy never comes to vouch
/// for the epoch it was filled at, and would else be filled at every call. With the
/// follower silent the refill waits.
#[tokio::test(start_paused = true)]
async fn a_holder_that_lost_its_store_under_a_sealed_chain_is_refilled() {
    let rig = Rig::armed();
    let epoch = rig.place(&["owner", "f1"]);
    for record in ["a", "b"] {
        (rig.log.append(&rig.key, record.as_bytes().to_vec()).await).unwrap();
    }
    rig.lost("owner", epoch);
    let back = rig.store(true);
    rig.set_silent("f1", true);
    let waits = back.carry_group(rig.group).await;
    assert!(
        matches!(waits, Carry::Waiting { why: "own-epoch-unread", epoch: at, .. } if at == epoch),
        "{waits:?}"
    );
    rig.set_silent("f1", false);
    tokio::time::sleep(super::super::takeover::FENCE_RETRY).await;
    assert_eq!(back.carry_group(rig.group).await, Carry::Refilled(epoch));
    assert_eq!(rig.held("owner").len(), 2, "the key is on the copy again");
    assert_eq!(rig.records_on("owner"), Vec::<Option<Epoch>>::new());

    let listed = rig.listings("f1");
    assert_eq!(back.carry_group(rig.group).await, Carry::Refilled(epoch));
    assert_eq!(rig.listings("f1"), listed, "filled once");
}

/// A holder whose store was lost after it carried the group holds the record again,
/// brought by the copy that filled it, and none of what the record stands for until
/// it is filled. The record stands, the copy is filled from the follower, and no
/// second record is written.
#[tokio::test(start_paused = true)]
async fn a_holder_that_lost_its_store_after_the_carry_is_refilled_and_its_record_stands() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    rig.lost("owner", epoch);
    rig.plants_record("owner", epoch, epoch);
    let back = rig.store(true);
    assert_eq!(back.carry_group(rig.group).await, Carry::Refilled(epoch));
    assert_eq!(rig.held("owner").len(), 2, "the key is on the copy again");
    assert_eq!(rig.records_on("owner"), [Some(epoch)]);
    // From then on the answer is the record's: the copy holds what it stands for.
    let asked = rig.frames();
    assert_eq!(back.carry_group(rig.group).await, Carry::Carried(epoch));
    assert_eq!(rig.frames(), asked, "filled once");
}

/// The record's own key is taken over before anything is decided by it. A holder
/// whose store was lost and came back empty finds the record of its epoch on its
/// follower that way: the record stands, the copy is filled, and no second record is
/// written above it.
#[tokio::test(start_paused = true)]
async fn a_lost_store_finds_its_record_on_its_follower() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    rig.lost("owner", epoch);
    let back = rig.store(true);
    assert_eq!(back.carry_group(rig.group).await, Carry::Refilled(epoch));
    assert_eq!(back.carry_group(rig.group).await, Carry::Carried(epoch));
    let record_key = super::super::carry::carried_key(rig.group);
    for node in ["owner", "f3"] {
        assert_eq!(rig.records_on(node), [Some(epoch)], "{node}");
        let mark = rig.copy_of(node).lock().unwrap().watermark(record_key);
        assert_eq!(mark, 0, "{node}: a second record was written");
    }
}

/// A key that was removed is carried as its mark. The member that missed the removal
/// still holds the removed life and lists it; the mark on the copy that stands for
/// the entry hides that life, whether the stale copy is read or not, and the key's
/// next record lands above the mark.
#[tokio::test(start_paused = true)]
async fn a_removed_key_a_stale_member_lists_is_carried_as_removed() {
    let rig = Rig::armed();
    assert_eq!(rig.place(&["f1", "f2"]), 1);
    let gone = rig.other_key();
    rig.mark_key("f1", 1, &gone, 2);
    rig.puts_key("f2", 1, &gone, &[(1, "a"), (2, "b")]);
    let epoch = rig.place(&["owner", "f3"]);
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    assert!(rig.log.read(&gone, 0, 10).await.unwrap().is_empty());
    assert_eq!(rig.log.append(&gone, b"next".to_vec()).await.unwrap(), 3);
}

/// A lost store under a chain that has no record still carries, also where this log
/// took every key over once already and its record did not reach the copy: answered
/// as filled, the group would never get its record, and never be sealed.
#[tokio::test(start_paused = true)]
async fn a_lost_store_without_a_record_under_a_chain_still_carries() {
    let rig = Rig::start(Setup {
        own_start: LOST,
        ..Setup::armed()
    });
    let epoch = rig.taken_from_f1();
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    let entry = rig.log.groups.lock().unwrap()[&rig.group].clone();
    entry.taken_over.store(true, Ordering::SeqCst);
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    assert_eq!(rig.records_on("owner"), [Some(epoch)]);
    // The answer stays the record's. A copy that lost its store never vouches for
    // the epoch; answered as filled, a carry that wrote its record would look like
    // one that wrote none.
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
}

/// A set change in the middle of a carry writes no record. The change shows nowhere
/// until somebody touches the group under it, so the carry asks the lease state once
/// more before it writes: a record of the old epoch would say the old set's keys
/// were carried by a log that is no longer the group's. The same where the group
/// went to another holder.
#[tokio::test(start_paused = true)]
async fn a_set_change_in_the_middle_writes_no_record() {
    for next in [["owner", "f2"], ["f1", "f2"]] {
        let (rig, carry) = carry_held_at_its_one_key().await;
        rig.place(&next);
        rig.followers["f3"].hold.send(false).unwrap();
        assert_eq!(carry.await.unwrap(), Carry::Moved, "{next:?}");
        for node in ["owner", "f1", "f2", "f3"] {
            assert_eq!(rig.records_on(node), Vec::<Option<Epoch>>::new(), "{node}");
        }
    }
}

/// A key whose touch began after the listing and stopped half way leaves the top of
/// its re-commit on this node's own copy and nothing else. The carry lists its own
/// copy once more before the record and takes such a key over whole. Left out, the
/// seal would leave the key with nothing to read the rest from.
#[tokio::test(start_paused = true)]
async fn a_top_left_after_the_listing_is_taken_over_before_the_record() {
    let (rig, carry) = carry_held_at_its_one_key().await;
    let epoch = rig.log.groups.lock().unwrap()[&rig.group].log.epoch();
    let late = rig.other_key();
    rig.puts_key("owner", epoch, &late, &[(3, "c")]);
    rig.followers["f3"].hold.send(false).unwrap();
    assert_eq!(carry.await.unwrap(), Carry::Carried(epoch));
    let entry = rig.log.groups.lock().unwrap()[&rig.group].clone();
    let taken = entry.recovered.lock().unwrap().contains(&late);
    assert!(taken, "the key was not taken over before the record");
    rig.apply(&LeaseRequest::Seal {
        seals: vec![(rig.group, epoch)],
    });
    let read = rig.log.read(&late, 0, 10).await;
    assert!(read.is_ok(), "{read:?}");
}

/// Such a key holds the record back while it cannot be taken over: the second pass
/// over this node's own copy is refused like the first, and says what is left.
#[tokio::test(start_paused = true)]
async fn a_top_left_after_the_listing_that_cannot_be_read_holds_the_record_back() {
    let (rig, carry) = carry_held_at_its_one_key().await;
    let epoch = rig.log.groups.lock().unwrap()[&rig.group].log.epoch();
    let late = rig.other_key();
    rig.puts_key("owner", epoch, &late, &[(3, "c")]);
    rig.set_silent("f1", true);
    rig.set_silent("f2", true);
    rig.followers["f3"].hold.send(false).unwrap();
    let waits = Carry::Waiting {
        epoch,
        listed: 2,
        left: 1,
        why: "chain-unread",
    };
    assert_eq!(carry.await.unwrap(), waits);
    assert_eq!(rig.records_on("owner"), Vec::<Option<Epoch>>::new());
}

/// A carry that took every key over and could not write its record owes the record
/// alone. It does not list the earlier sets again: nothing below its epoch was
/// acknowledged since, and their members may be gone for good by then.
#[tokio::test(start_paused = true)]
async fn a_carry_that_took_every_key_over_owes_only_its_record() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    let record_key = super::super::carry::carried_key(rig.group).to_owned();
    assert!(rig.log.read(&record_key, 0, 10).await.unwrap().is_empty());
    // The record cannot be written: this node's own copy takes no write.
    rig.own_refuses.store(true, Ordering::SeqCst);
    let short = Carry::Waiting {
        epoch,
        listed: 1,
        left: 0,
        why: "record-short",
    };
    assert_eq!(rig.log.carry_group(rig.group).await, short);
    assert_eq!(rig.records_on("owner"), Vec::<Option<Epoch>>::new());
    rig.own_refuses.store(false, Ordering::SeqCst);
    rig.set_silent("f1", true);
    rig.set_silent("f2", true);
    let asked = (rig.listings("f1"), rig.listings("f2"));
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    assert_eq!((rig.listings("f1"), rig.listings("f2")), asked);
    assert_eq!(rig.records_on("owner"), [Some(epoch)]);
}

/// One carry of a group runs at a time. Two at once would both find no record, both
/// take the keys over and both write one.
#[tokio::test(start_paused = true)]
async fn two_carries_of_one_group_at_once_write_one_record() {
    let (rig, _, epoch) = with_keys_to_carry(3).await;
    let both = tokio::join!(
        rig.log.carry_group(rig.group),
        rig.log.carry_group(rig.group)
    );
    assert_eq!(both, (Carry::Carried(epoch), Carry::Carried(epoch)));
    let record_key = super::super::carry::carried_key(rig.group);
    for node in ["owner", "f3"] {
        assert_eq!(rig.records_on(node), [Some(epoch)], "{node}");
        let mark = rig.copy_of(node).lock().unwrap().watermark(record_key);
        assert_eq!(mark, 0, "{node}: a second record was written");
    }
}

/// A carry that is dropped half way leaves nothing a later one trips on: its turn is
/// free, and the key whose takeover was under way is taken over again.
#[tokio::test(start_paused = true)]
async fn a_carry_dropped_half_way_is_carried_by_the_next() {
    let (rig, carry) = carry_held_at_its_one_key().await;
    let epoch = rig.log.groups.lock().unwrap()[&rig.group].log.epoch();
    carry.abort();
    assert!(carry.await.unwrap_err().is_cancelled());
    rig.followers["f3"].hold.send(false).unwrap();
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    assert_eq!(rig.records_on("owner"), [Some(epoch)]);
}

/// A key touched under an entry that is no longer the group's is a move and no
/// refusal: whether the group has another log on this node by then, or another
/// holder.
#[tokio::test(start_paused = true)]
async fn a_touch_under_an_entry_that_was_replaced_is_a_move() {
    for next in [["owner", "f2"], ["f1", "f2"]] {
        let rig = Rig::armed();
        rig.taken_from_f1();
        let record_key = super::super::carry::carried_key(rig.group);
        let found = rig.log.entry_of(record_key, rig.group, false).await;
        let (entry, _, _) = found.unwrap();
        rig.place(&next);
        let keys = std::slice::from_ref(&rig.key);
        let touched = rig.log.touch_all(&entry, keys).await;
        let moved = matches!(touched, Err(super::super::carry::Stopped::Moved));
        assert!(moved, "{next:?}: {touched:?}");
    }
}

/// The store keeps the last answer of each group a carry was asked for. A group this
/// node lost is not asked about again, so its answer goes when the caller says which
/// groups it still holds.
#[tokio::test(start_paused = true)]
async fn the_answer_for_a_group_this_node_lost_goes_when_the_caller_says_so() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    rig.place(&["f1", "f2"]);
    let kept = BTreeMap::from([(rig.group, Carry::Carried(epoch))]);
    assert_eq!(rig.log.carry_status(), kept, "nobody asked again");
    rig.log.keep_carry_status(|group| group == rig.group);
    assert_eq!(rig.log.carry_status(), kept);
    rig.log.keep_carry_status(|group| group != rig.group);
    assert!(rig.log.carry_status().is_empty());
}

/// A holder that comes back holding only the mark of a key holds something of it: a
/// drained queue is a mark and no entry. It reads no earlier set for it, and the
/// next record lands above the mark.
#[tokio::test(start_paused = true)]
async fn a_restarted_holder_with_only_a_mark_of_the_key_reads_no_earlier_set() {
    let rig = Rig::armed();
    assert_eq!(rig.place(&["f1", "f2"]), 1);
    for member in ["f1", "f2"] {
        rig.mark(member, 1, 10);
    }
    let epoch = rig.place(&["owner", "f3"]);
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    rig.set_silent("f1", true);
    rig.set_silent("f2", true);
    let back = rig.store(true);
    assert_eq!(back.append(&rig.key, b"next".to_vec()).await.unwrap(), 11);
}

/// While keys are refused no record can be written, so a carry that is refused stops
/// beginning keys: after as many refusals as go at a time. With a follower that
/// takes its writes and never answers, no key of forty is taken over, and at most
/// thirty-one were begun: sixteen, and one more for each refusal before the last.
#[tokio::test(start_paused = true)]
async fn a_carry_that_is_refused_stops_asking() {
    let (rig, keys, epoch) = with_keys_to_carry(40).await;
    rig.set_mute("f3", true);
    let waits = Carry::Waiting {
        epoch,
        listed: 40,
        left: 40,
        why: "recommit-short",
    };
    assert_eq!(rig.log.carry_group(rig.group).await, waits);
    let begun = appended_to(&rig, "f3", &keys);
    assert!((16..=31).contains(&begun), "{begun} keys were begun");
}

/// One key that is refused holds the record back, and the others are taken over all
/// the same. The answer counts what is left.
#[tokio::test(start_paused = true)]
async fn a_refused_key_holds_the_record_back() {
    let rig = armed_over_three();
    // A key from before the arming of which one of the two members that answer holds
    // a copy with a hole: that copy does not count, and one is no majority of three.
    let holed = rig.other_key();
    rig.puts_key("f1", 1, &holed, &[(1, "x"), (2, "y"), (3, "z")]);
    rig.puts_key("f2", 1, &holed, &[(1, "x"), (3, "z")]);
    let epoch = rig.place(&["owner", "f1"]);
    rig.set_silent("f3", true);
    let waits = Carry::Waiting {
        epoch,
        listed: 2,
        left: 1,
        why: "chain-unread",
    };
    assert_eq!(rig.log.carry_group(rig.group).await, waits);
    assert_eq!(
        rig.epochs_of("owner", &rig.key),
        [epoch, epoch],
        "the other key"
    );
    for node in ["owner", "f1"] {
        assert_eq!(rig.records_on(node), Vec::<Option<Epoch>>::new(), "{node}");
    }
}

/// After its seal a carried group has nothing to carry: no earlier set is left, and
/// this node's own copy reads everything alone. Nobody is asked.
#[tokio::test(start_paused = true)]
async fn a_carry_after_its_seal_has_nothing_to_do() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    rig.apply(&LeaseRequest::Seal {
        seals: vec![(rig.group, epoch)],
    });
    let asked = rig.frames();
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Nothing);
    assert_eq!(rig.frames(), asked);
}

/// The record's key holds its last value, as a group's floor does: a carry at the
/// next epoch takes the earlier record over, writes its own above it and lets go of
/// the one below.
#[tokio::test(start_paused = true)]
async fn a_second_epochs_record_replaces_the_first() {
    let rig = Rig::armed();
    let first = rig.taken_from_f1();
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(first));
    let second = rig.place(&["owner", "f2"]);
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(second));
    let record_key = super::super::carry::carried_key(rig.group);
    for node in ["owner", "f2"] {
        assert_eq!(rig.records_on(node), [Some(second)], "{node}");
        let mark = rig.copy_of(node).lock().unwrap().watermark(record_key);
        assert_eq!(mark, 1, "{node}");
    }
}

/// A log that was closed takes no record: the group has another log by then, and
/// what it carried is that log's to say.
#[tokio::test(start_paused = true)]
async fn a_record_is_not_written_to_a_closed_log() {
    let rig = Rig::armed();
    rig.taken_from_f1();
    let record_key = super::super::carry::carried_key(rig.group);
    assert!(rig
        .log
        .read(&record_key.to_owned(), 0, 10)
        .await
        .unwrap()
        .is_empty());
    let (entry, _, _) = rig.log.entry_of(record_key, rig.group, true).await.unwrap();
    entry.log.close();
    let written = rig.log.write_record(rig.group, &entry, 0).await;
    assert!(matches!(written, Err(super::super::carry::Stopped::Moved)));
    assert_eq!(rig.records_on("owner"), Vec::<Option<Epoch>>::new());
}

/// The record names the epoch of the log that writes it, and not the epoch the lease
/// state has by then. A group whose set changes under its holder between the carry
/// and the record is not carried at the new epoch: its keys are not on that set yet.
/// A record of the old log that named the new epoch would be no report at first, its
/// tag lying below what it names. It would become the seal of an epoch nobody
/// carried at as soon as a later holder had taken the record's key over.
#[tokio::test(start_paused = true)]
async fn the_record_names_the_epoch_of_the_log_that_wrote_it() {
    let rig = Rig::armed();
    let first = rig.taken_from_f1();
    let record_key = super::super::carry::carried_key(rig.group);
    // This read is what takes the record's key over, under the first epoch, as a
    // carry does first: it is not only a look at an empty key.
    assert!(rig
        .log
        .read(&record_key.to_owned(), 0, 10)
        .await
        .unwrap()
        .is_empty());
    let (entry, _, _) = rig.log.entry_of(record_key, rig.group, true).await.unwrap();
    // The set changes under the same holder: the lease state is at the next epoch,
    // and the store has not asked it since.
    let second = rig.place(&["owner", "f2"]);
    assert!(second > first && !entry.log.is_closed());
    let written = rig.log.write_record(rig.group, &entry, 0).await;
    assert!(
        matches!(written, Ok(Carry::Carried(epoch)) if epoch == first),
        "{written:?}"
    );
    assert_eq!(rig.records_on("owner"), [Some(first)]);
    // It went out at the write quorum of the old log's set, [owner, f3], and not to
    // the member that only the new set names.
    assert_eq!(rig.records_on("f3"), [Some(first)]);
    assert_eq!(rig.records_on("f2"), Vec::<Option<Epoch>>::new());
}

/// The record is a new promise: its seal moves what the earlier sets acknowledged
/// onto this set. So it is written with the write floor on, and a set below the floor
/// leaves no record. The keys are taken over all the same, as a read would.
#[tokio::test(start_paused = true)]
async fn a_set_below_the_write_floor_leaves_no_record() {
    let rig = Rig::start(Setup {
        floor: 3,
        ..Setup::armed()
    });
    let epoch = rig.taken_from_f1();
    let waits = Carry::Waiting {
        epoch,
        listed: 1,
        left: 0,
        why: "under-replicated",
    };
    assert_eq!(rig.log.carry_group(rig.group).await, waits);
    assert_eq!(rig.epochs_of("f3", &rig.key), [epoch, epoch]);
    for node in ["owner", "f3"] {
        assert_eq!(rig.records_on(node), Vec::<Option<Epoch>>::new(), "{node}");
    }
}

/// A record that reached no quorum is true all the same: it says what was done before
/// it was written. The carry that wrote it says the record fell short, and the next
/// one finds it on this node's own copy.
#[tokio::test(start_paused = true)]
async fn a_record_that_reached_no_quorum_is_true_and_is_found() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    let record_key = super::super::carry::carried_key(rig.group).to_owned();
    assert!(rig.log.read(&record_key, 0, 10).await.unwrap().is_empty());
    rig.set_silent("f3", true);
    let short = Carry::Waiting {
        epoch,
        listed: 1,
        left: 0,
        why: "record-short",
    };
    assert_eq!(rig.log.carry_group(rig.group).await, short);
    assert_eq!(rig.records_on("owner"), [Some(epoch)]);
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
}

/// A holder whose own copy does not take the fence carries nothing, and says so by
/// the rule's name.
#[tokio::test(start_paused = true)]
async fn a_carry_whose_own_copy_refuses_the_fence_waits_and_says_so() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    rig.own_refuses.store(true, Ordering::SeqCst);
    let waits = Carry::Waiting {
        epoch,
        listed: 0,
        left: 0,
        why: "own-copy-refused-fence",
    };
    assert_eq!(rig.log.carry_group(rig.group).await, waits);
}

/// Under a lease state that holds no agreed sets there is nothing to carry, and no
/// log is built to find that out.
#[tokio::test(start_paused = true)]
async fn an_unarmed_store_carries_nothing_and_builds_no_log() {
    let mut state = LeaseMap::new();
    state.apply(&LeaseRequest::SetReplicas { r: 3 });
    let rig = Rig::start(Setup {
        state,
        ..Setup::armed()
    });
    rig.apply(&LeaseRequest::Assign {
        group: rig.group,
        node: id("owner"),
    });
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Nothing);
    assert!(rig.log.groups.lock().unwrap().is_empty(), "a log was built");
    assert!(rig.log.carry_status().is_empty(), "an answer was kept");
    assert_eq!(rig.frames(), 0);
}

/// A carry that cannot go on says which rule refused, and the store keeps the answer
/// for whoever asks how the groups stand. A node that no longer holds the group has
/// no answer for it.
#[tokio::test(start_paused = true)]
async fn a_waiting_carry_says_why_and_a_node_without_the_lease_has_no_status() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    rig.set_silent("f1", true);
    rig.set_silent("f2", true);
    let waits = Carry::Waiting {
        epoch,
        listed: 0,
        left: 0,
        why: "chain-unread",
    };
    assert_eq!(rig.log.carry_group(rig.group).await, waits);
    assert_eq!(rig.log.carry_status(), BTreeMap::from([(rig.group, waits)]));

    rig.place(&["f1", "f2"]);
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::NotHolder);
    assert!(rig.log.carry_status().is_empty());
}

/// A store that reads no agreed sets has nothing to carry, and builds no log to find
/// that out.
#[tokio::test(start_paused = true)]
async fn a_store_without_agreed_sets_carries_nothing_and_builds_no_log() {
    let rig = Rig::armed();
    rig.taken_from_f1();
    let plain = rig.store(false);
    assert_eq!(plain.carry_group(rig.group).await, Carry::Nothing);
    assert!(plain.groups.lock().unwrap().is_empty(), "a log was built");
    assert!(plain.carry_status().is_empty(), "an answer was kept");
}

/// No more than sixteen keys are taken over at a time, and the carry runs in a task
/// of its own: with the new follower held, sixteen keys have their re-commit on the
/// way to it and no seventeenth has begun.
#[tokio::test(start_paused = true)]
async fn no_more_than_16_keys_are_under_way() {
    let (rig, keys, epoch) = with_keys_to_carry(40).await;
    rig.followers["f3"].hold.send(true).unwrap();
    let carry = {
        let rig = rig.clone();
        tokio::spawn(async move { rig.log.carry_group(rig.group).await })
    };
    rig.until(|| appended_to(&rig, "f3", &keys) >= 16).await;
    for _ in 0..1000 {
        tokio::task::yield_now().await;
    }
    assert_eq!(appended_to(&rig, "f3", &keys), 16);
    rig.followers["f3"].hold.send(false).unwrap();
    assert_eq!(carry.await.unwrap(), Carry::Carried(epoch));
    assert_eq!(appended_to(&rig, "f3", &keys), 40);
}

/// The store says that its carry task runs, as the task itself does when it starts.
fn task_runs(store: &GroupRoutedLog<StateLease, Arc<PeerReplicaTransport>>) {
    store.carry_task.store(true, Ordering::SeqCst);
}

/// How many groups the task would begin now.
fn picked(rig: &Rig, turns: &mut super::super::carry_task::Turns) -> usize {
    turns.ready(&rig.log).len()
}

/// Without its task a store says of no group that a carry is pending: the sweep
/// then heals as it does without agreed sets, and nothing would ever end the wait.
#[tokio::test(start_paused = true)]
async fn without_its_task_no_carry_is_pending() {
    let rig = Rig::armed();
    rig.taken_from_f1();
    assert!(!rig.log.carry_pending(rig.group));
    task_runs(&rig.log);
    assert!(rig.log.carry_pending(rig.group));
    // And that is what the catch-up sweep is answered with.
    let asked: &dyn crate::durable_plane::CatchUpSource = &rig.log;
    assert!(asked.carry_pending(rig.group));
}

/// A carry is pending from the moment the group has work until a pass over it has
/// ended; then the sweep goes on. A seal leaves a carried group with no work. A set
/// change gives it work again, at a new version of its lease, and the next pass
/// carries it there.
#[tokio::test(start_paused = true)]
async fn the_carry_is_pending_until_its_pass_has_ended() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    task_runs(&rig.log);
    let mut turns = super::super::carry_task::Turns::default();
    assert!(rig.log.carry_pending(rig.group));
    let carried = rig.log.carry_pass(&mut turns).await;
    assert_eq!(carried, [(rig.group, Carry::Carried(epoch))]);
    assert!(!rig.log.carry_pending(rig.group));
    assert!(
        rig.log.carry_pass(&mut turns).await.is_empty(),
        "done there"
    );

    rig.apply(&LeaseRequest::Seal {
        seals: vec![(rig.group, epoch)],
    });
    assert!(
        !rig.log.carry_pending(rig.group),
        "sealed, and the copy vouches"
    );
    assert!(rig.log.carry_pass(&mut turns).await.is_empty());

    let next = rig.place(&["owner", "f2"]);
    assert!(rig.log.carry_pending(rig.group));
    let carried = rig.log.carry_pass(&mut turns).await;
    assert_eq!(carried, [(rig.group, Carry::Carried(next))]);
    assert!(!rig.log.carry_pending(rig.group));
}

/// A copy that lost its store is work too, under a sealed chain: pending until the
/// pass that fills it has ended, and not picked again after it, though the copy
/// still does not vouch for the epoch it was filled at.
#[tokio::test(start_paused = true)]
async fn a_refill_is_pending_until_its_pass_has_ended() {
    let rig = Rig::armed();
    let epoch = rig.place(&["owner", "f1"]);
    (rig.log.append(&rig.key, b"a".to_vec()).await).unwrap();
    rig.lost("owner", epoch);
    let back = rig.store(true);
    task_runs(&back);
    let mut turns = super::super::carry_task::Turns::default();
    assert!(back.carry_pending(rig.group));
    let filled = back.carry_pass(&mut turns).await;
    assert_eq!(filled, [(rig.group, Carry::Refilled(epoch))]);
    assert!(!back.carry_pending(rig.group));
    assert!(back.carry_pass(&mut turns).await.is_empty(), "filled once");
}

/// A carry that was refused ends the pending as well: the sweep goes on as it does
/// without a carry, and heals what it can key by key, while the task tries again.
/// Held for good, it would hold the sweep for good. The group waits a second before
/// its next try and twice as long each time after; a set change ends the wait, since
/// it can have taken away what refused.
#[tokio::test(start_paused = true)]
async fn a_carry_that_waits_is_tried_again_after_one_second_then_two() {
    let rig = Rig::armed();
    rig.taken_from_f1();
    task_runs(&rig.log);
    rig.set_silent("f1", true);
    rig.set_silent("f2", true);
    let mut turns = super::super::carry_task::Turns::default();
    let refused = |answers: Vec<(GroupId, Carry)>| {
        matches!(
            answers[..],
            [(
                _,
                Carry::Waiting {
                    why: "chain-unread",
                    ..
                }
            )]
        )
    };
    assert!(refused(rig.log.carry_pass(&mut turns).await));
    assert!(!rig.log.carry_pending(rig.group), "the sweep goes on");

    // Twice as long each time, and never longer than thirty seconds.
    for wait in [1, 2, 4, 8, 16, 30, 30] {
        tokio::time::sleep(Duration::from_millis(wait * 1000 - 100)).await;
        assert_eq!(picked(&rig, &mut turns), 0, "before {wait} s are over");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(picked(&rig, &mut turns), 1, "after {wait} s");
        assert!(refused(rig.log.carry_pass(&mut turns).await));
    }
    assert_eq!(picked(&rig, &mut turns), 0);
    let before = rig.place(&["owner", "f2"]) - 1;
    assert_eq!(
        picked(&rig, &mut turns),
        1,
        "a new version waits for nothing"
    );
    // And a seal ends a wait as a set change does: it can have taken away the very
    // entry that could not be read.
    assert!(refused(rig.log.carry_pass(&mut turns).await));
    assert_eq!(picked(&rig, &mut turns), 0);
    rig.apply(&LeaseRequest::Seal {
        seals: vec![(rig.group, before)],
    });
    assert_eq!(
        picked(&rig, &mut turns),
        1,
        "nor does a group that was sealed"
    );
}

/// A place that founds a group leaves nothing to carry: no earlier set, and a copy
/// that stands from before. The task does not pick it, nobody is asked, and a carry
/// asked for by hand answers that there is nothing and leaves no record.
#[tokio::test(start_paused = true)]
async fn a_place_that_founds_a_group_has_nothing_to_carry() {
    let rig = Rig::armed();
    rig.place(&["owner", "f1"]);
    task_runs(&rig.log);
    let mut turns = super::super::carry_task::Turns::default();
    assert!(!rig.log.carry_pending(rig.group));
    assert!(rig.log.carry_pass(&mut turns).await.is_empty());
    assert_eq!(rig.frames(), 0);
    assert!(rig.log.carry_status().is_empty());
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Nothing);
    assert_eq!(rig.records_on("owner"), Vec::<Option<Epoch>>::new());
}

/// A pass lets go of the answer of a group this node no longer holds: nobody asks
/// for a carry of it again, and its last answer would stand for good.
#[tokio::test(start_paused = true)]
async fn a_pass_drops_the_answer_of_a_group_this_node_lost() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    task_runs(&rig.log);
    let mut turns = super::super::carry_task::Turns::default();
    let carried = rig.log.carry_pass(&mut turns).await;
    assert_eq!(carried, [(rig.group, Carry::Carried(epoch))]);
    rig.place(&["f1", "f2"]);
    assert!(rig.log.carry_pass(&mut turns).await.is_empty());
    assert!(rig.log.carry_status().is_empty());
}

/// A carry asked for by hand is remembered like the task's: the group is no longer
/// pending, and the task does not carry it a second time.
#[tokio::test(start_paused = true)]
async fn a_carry_called_by_hand_is_remembered_like_the_tasks() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    task_runs(&rig.log);
    assert!(rig.log.carry_pending(rig.group));
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    assert!(!rig.log.carry_pending(rig.group));
    let mut turns = super::super::carry_task::Turns::default();
    assert_eq!(picked(&rig, &mut turns), 0);
}

/// A store that has not got its fences from the lease state yet carries nothing: its
/// copy can neither vouch nor take the fence. No carry is tried, so none is refused
/// and none waits: filled, the store is carried by the very next pass.
#[tokio::test(start_paused = true)]
async fn an_unfilled_store_is_carried_once_it_is_filled() {
    let rig = Rig::start(Setup {
        stamped: false,
        filled: false,
        ..Setup::armed()
    });
    let epoch = rig.taken_from_f1();
    task_runs(&rig.log);
    let mut turns = super::super::carry_task::Turns::default();
    assert!(rig.log.carry_pass(&mut turns).await.is_empty());
    assert!(rig.log.carry_status().is_empty(), "a carry was tried");
    // Nor is one pending: no carry would come to end it.
    assert!(!rig.log.carry_pending(rig.group));
    assert!(rig.own.lock().unwrap().fill_fences(|_| 0));
    assert!(rig.log.carry_pending(rig.group));
    let carried = rig.log.carry_pass(&mut turns).await;
    assert_eq!(carried, [(rig.group, Carry::Carried(epoch))]);
}

/// A lease source that says what this node holds, of as many groups as a test gives
/// it, and grants nothing: for the task's picking, which carries nothing itself.
#[derive(Default)]
struct Holds(Mutex<BTreeMap<GroupId, crate::lease_raft::Held>>);

#[async_trait]
impl LeaseSource for Holds {
    async fn epoch_for(&self, _group: GroupId) -> Result<Epoch, ReplError> {
        Err(ReplError::NotOwner)
    }

    fn armed(&self) -> bool {
        true
    }

    fn held(&self, group: GroupId) -> Option<crate::lease_raft::Held> {
        self.0.lock().unwrap().get(&group).cloned()
    }
}

/// A store over a filled copy whose lease source holds `groups`, each with earlier
/// sets left, at one lease version.
type Picking = GroupRoutedLog<Holds, Arc<PeerReplicaTransport>>;

fn picking_over(groups: &[GroupId]) -> (Picking, crate::lease_raft::LeaseVersion) {
    let version = LeaseMap::new().version(0);
    let held = crate::lease_raft::Held {
        version,
        epoch: 2,
        chained: true,
    };
    let source = Holds::default();
    let all = groups.iter().map(|group| (*group, held.clone()));
    source.0.lock().unwrap().extend(all);
    let mut copy = ReplicaState::new();
    assert!(copy.fill_fences(|_| 0));
    let store = GroupRoutedLog::new(
        nid("owner"),
        Arc::new(RwLock::new(Placement::new(nid("owner"), 3))),
        Arc::new(PeerReplicaTransport::new()),
        source,
        Arc::new(Mutex::new(copy)),
    );
    (store, held.version)
}

/// The groups a look began, without their versions.
fn began(picked: Vec<(GroupId, crate::lease_raft::LeaseVersion)>) -> Vec<GroupId> {
    picked.into_iter().map(|(group, _)| group).collect()
}

/// Four groups are under way at a time: what is under way counts against the room,
/// a group under way is not begun a second time, and a place that comes free is
/// filled by the next group.
#[tokio::test(start_paused = true)]
async fn four_groups_are_under_way_and_a_freed_place_is_filled() {
    let (store, version) = picking_over(&[3, 9, 20, 31, 40, 55]);
    let mut turns = super::super::carry_task::Turns::default();
    assert_eq!(began(turns.begin(&store)), [3, 9, 20, 31]);
    assert_eq!(began(turns.begin(&store)), Vec::<GroupId>::new(), "no room");
    // One of them is carried: done at its version, and its place is the next one's.
    let done = super::super::carry::Kept {
        answer: Carry::Carried(2),
        version: Some(version),
    };
    store.carries.lock().unwrap().insert(9, done);
    turns.ended(9, version, &Carry::Carried(2));
    assert_eq!(began(turns.begin(&store)), [40]);
    assert_eq!(began(turns.begin(&store)), Vec::<GroupId>::new());
}

/// Of the groups whose wait is over, the one that has been ready longest is tried
/// first, whatever its number: taken by their numbers, enough groups that are
/// refused for good would keep a higher one from ever being tried again. And a
/// group that was never tried at its version goes before them all.
#[tokio::test(start_paused = true)]
async fn the_group_that_waited_longest_is_tried_first_after_those_never_tried() {
    let (store, version) = picking_over(&[3, 9]);
    let mut turns = super::super::carry_task::Turns::default();
    assert_eq!(began(turns.begin(&store)), [3, 9]);
    // The higher one is refused first, the lower half a second later.
    turns.ended(9, version, &Carry::Moved);
    tokio::time::sleep(Duration::from_millis(500)).await;
    turns.ended(3, version, &Carry::Moved);
    tokio::time::sleep(Duration::from_secs(2)).await;
    // A group that turns up now was never tried.
    let fresh = crate::lease_raft::Held {
        version,
        epoch: 2,
        chained: true,
    };
    store.leases.0.lock().unwrap().insert(200, fresh);
    assert_eq!(began(turns.begin(&store)), [200, 9, 3]);
}

/// A carry is pending while it is under way: the sweep stands back for the whole of
/// a group's first carry, not only until it has begun.
#[tokio::test(start_paused = true)]
async fn a_carry_under_way_is_still_pending() {
    let (rig, carry) = carry_held_at_its_one_key().await;
    task_runs(&rig.log);
    assert!(
        rig.log.carry_pending(rig.group),
        "while its key is taken over"
    );
    rig.followers["f3"].hold.send(false).unwrap();
    assert!(matches!(carry.await.unwrap(), Carry::Carried(_)));
    assert!(!rig.log.carry_pending(rig.group));
}

/// The task itself, run as the driver runs it: it says that it runs, carries the
/// group within its first looks, and takes its word back when it is stopped.
#[tokio::test(start_paused = true)]
async fn the_task_carries_and_says_while_it_lives_that_it_runs() {
    let rig = Arc::new(Rig::armed());
    let epoch = rig.taken_from_f1();
    let store = Arc::new(rig.store(true));
    assert!(!store.carry_task_runs());
    let task = tokio::spawn(crate::cluster_store::run_carry(store.clone()));
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(store.carry_task_runs());
    let status = store.carry_status();
    assert_eq!(status, BTreeMap::from([(rig.group, Carry::Carried(epoch))]));
    assert_eq!(rig.records_on("owner"), [Some(epoch)]);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(
        !store.carry_task_runs(),
        "a task that is gone leaves nothing pending"
    );
}

/// The task books a refusal itself: a group whose earlier members do not answer is
/// tried a few times in eight seconds, not at every look, and is carried once they
/// answer again.
#[tokio::test(start_paused = true)]
async fn the_task_tries_a_refused_group_again_and_carries_it() {
    let rig = Arc::new(Rig::armed());
    let epoch = rig.taken_from_f1();
    rig.set_silent("f1", true);
    rig.set_silent("f2", true);
    let store = Arc::new(rig.store(true));
    let task = tokio::spawn(crate::cluster_store::run_carry(store.clone()));
    tokio::time::sleep(Duration::from_secs(8)).await;
    let waits = store.carry_status();
    assert!(
        matches!(waits.get(&rig.group), Some(Carry::Waiting { .. })),
        "{waits:?}"
    );
    // Tried at once, then after one, two and four seconds: four times, where a try
    // at every look would be eight.
    let tries = rig.fences("f1", epoch);
    assert!((3..=5).contains(&tries), "{tries} tries in eight seconds");
    rig.set_silent("f1", false);
    rig.set_silent("f2", false);
    tokio::time::sleep(Duration::from_secs(12)).await;
    let status = store.carry_status();
    assert_eq!(status, BTreeMap::from([(rig.group, Carry::Carried(epoch))]));
    task.abort();
}

/// What the copies say of the carry of the rig's group, read from this node as the
/// lease leader reads it, and the seals that allows in the rig's lease state.
async fn carried_by(rig: &Rig) -> (Carried, Vec<(GroupId, Epoch)>) {
    let state = rig.state.lock().unwrap().clone();
    let local = nid("owner");
    let read = read_carried(&rig.transport, &rig.own, &local, &state, &[rig.group]).await;
    let seals = seals_for(&state, &read.reports);
    (read, seals)
}

/// Who reported a record, by name, in order.
fn reporters(read: &Carried) -> Vec<String> {
    let mut from: Vec<String> = read.reports.iter().map(|r| r.from.0.clone()).collect();
    from.sort();
    from
}

/// The record of a carry is read from every copy the lease state names for the
/// group, of the present set and of the chain's sets, and allows the seal at its
/// epoch: applied, the chain is empty. Before the carry no copy reports, and nothing
/// is allowed.
#[tokio::test(start_paused = true)]
async fn the_record_is_read_from_every_copy_and_allows_its_seal() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    let (before, nothing) = carried_by(&rig).await;
    assert!(before.reports.is_empty() && nothing.is_empty());
    assert_eq!(
        before.copies.len(),
        4,
        "every member of both sets was asked"
    );

    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    let (read, seals) = carried_by(&rig).await;
    assert_eq!(reporters(&read), ["f3", "owner"]);
    assert!(read.reports.iter().all(|r| r.epoch == epoch));
    assert!(read.copies.iter().all(|copy| copy.facts.is_some()));
    assert_eq!(seals, [(rig.group, epoch)]);
    rig.apply(&LeaseRequest::Seal { seals });
    assert_eq!(rig.state.lock().unwrap().chain_len(rig.group), 0);
    // The same record read again allows nothing more.
    assert!(carried_by(&rig).await.1.is_empty());
}

/// A record the next holder took over still names its own epoch: it is written again
/// under the later epoch's tag with the body as it was. So it allows the seal at the
/// epoch it names, which keeps that epoch's own entry, and none at the epoch the
/// group has moved to, whose holder has carried nothing.
#[tokio::test(start_paused = true)]
async fn a_record_taken_over_by_the_next_holder_still_names_its_own_epoch() {
    let rig = Rig::armed();
    let first = rig.taken_from_f1();
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(first));
    let second = rig.place(&["owner", "f2"]);
    let record_key = super::super::carry::carried_key(rig.group);
    assert_eq!(
        rig.log
            .read(&record_key.to_owned(), 0, 10)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(rig.epochs_of("f2", record_key), [second], "written again");

    let (read, seals) = carried_by(&rig).await;
    assert_eq!(reporters(&read), ["f2", "f3", "owner"]);
    assert!(read.reports.iter().all(|r| r.epoch == first), "{read:?}");
    assert_eq!(seals, [(rig.group, first)]);

    // The next holder carries too. The member it left behind still reports the
    // earlier epoch, and of the two seals the reports allow the higher is asked for:
    // it takes what the lower would, and that epoch's own entry.
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(second));
    let (read, seals) = carried_by(&rig).await;
    let named = |name: &str| {
        let by = read.reports.iter().find(|r| r.from == nid(name));
        by.map(|r| r.epoch)
    };
    assert_eq!((named("f3"), named("owner")), (Some(first), Some(second)));
    assert_eq!(seals, [(rig.group, second)]);
    rig.apply(&LeaseRequest::Seal { seals });
    assert_eq!(rig.state.lock().unwrap().chain_len(rig.group), 0);
}

/// With the holder gone, a member that holds the record still reports it, and its
/// word allows the seal: the record says what was done before it was written, so it
/// is true on whichever copy it is found. Read here from a node that is in no set of
/// the group, over links alone; the holder does not answer.
#[tokio::test(start_paused = true)]
async fn the_holder_gone_a_member_that_holds_the_record_still_reports_it() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    let state = rig.state.lock().unwrap().clone();
    let (elsewhere, nobody) = (Mutex::new(ReplicaState::new()), nid("leader"));
    let groups = [rig.group];
    let read = read_carried(&rig.transport, &elsewhere, &nobody, &state, &groups).await;
    assert_eq!(reporters(&read), ["f3"]);
    let holder = read.copies.iter().find(|copy| copy.from == nid("owner"));
    assert_eq!(holder.map(|copy| copy.facts.clone()), Some(None));
    assert_eq!(seals_for(&state, &read.reports), [(rig.group, epoch)]);
}

/// A copy's facts are reported for a group with an empty chain too. A copy that was
/// lost and filled again at the group's epoch shows as one that does not vouch for
/// that epoch, which is what the lease leader has to see before it lets the group
/// rest on it. A member that does not answer is reported without facts.
#[tokio::test(start_paused = true)]
async fn a_copy_filled_at_the_groups_epoch_is_reported_as_one_that_does_not_vouch() {
    let rig = Rig::armed();
    let epoch = rig.place(&["owner", "f1", "f2"]);
    rig.lost("f1", epoch);
    rig.set_silent("f2", true);
    let asked = rig.sent("f2").len();
    let (read, seals) = carried_by(&rig).await;
    assert!(read.reports.is_empty() && seals.is_empty());
    assert_eq!(
        rig.sent("f2").len(),
        asked + 1,
        "asked once, not again for less"
    );
    let vouches = |name: &str| {
        let copy = read.copies.iter().find(|copy| copy.from == nid(name));
        let facts = copy.expect("asked").facts.as_ref();
        facts.map(|facts| crate::custody::vouches_for(facts, epoch))
    };
    assert_eq!(vouches("owner"), Some(true));
    assert_eq!(vouches("f1"), Some(false));
    assert_eq!(vouches("f2"), None);
}

/// A member that gave no answer is asked for nothing more in the same read. Asked
/// for seventy copies here, sixty-four at a time, the silent member is asked for
/// those that were on their way when its first answer failed to come and for none
/// after: the read waits one answer's time for it, not one for each sixty-four.
#[tokio::test(start_paused = true)]
async fn a_member_that_gave_no_answer_is_asked_for_nothing_more_in_that_read() {
    let rig = Rig::armed();
    rig.place(&["owner", "f1", "f2"]);
    rig.set_silent("f2", true);
    let state = rig.state.lock().unwrap().clone();
    let (asked, answering) = (rig.sent("f2").len(), rig.sent("f1").len());
    let many = vec![rig.group; 70];
    let local = nid("owner");
    let read = read_carried(&rig.transport, &rig.own, &local, &state, &many).await;
    assert_eq!(read.copies.len(), 3 * 70);
    assert_eq!(
        rig.sent("f1").len(),
        answering + 70,
        "one that answers is asked each time"
    );
    let silent = rig.sent("f2").len() - asked;
    assert!(
        (1..70).contains(&silent),
        "the silent member was asked {silent} times"
    );
}

/// Over a link that does not carry a copy's facts the record is still read, alone:
/// the report stands, and the copy is reported without facts.
#[tokio::test(start_paused = true)]
async fn over_a_link_without_the_facts_the_record_is_read_alone() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    assert_eq!(rig.log.carry_group(rig.group).await, Carry::Carried(epoch));
    rig.unlink("f3");
    let (tx, rx) = mpsc::unbounded_channel();
    link_to(&rig.transport, "f3", tx, false);
    let known = &rig.followers["f3"];
    let parts = (known.copy.clone(), known.frames.clone(), known.ways.clone());
    tokio::spawn(follow(
        rig.transport.clone(),
        parts,
        known.hold.subscribe(),
        rx,
    ));
    let (read, seals) = carried_by(&rig).await;
    assert_eq!(reporters(&read), ["f3", "owner"]);
    let member = read.copies.iter().find(|copy| copy.from == nid("f3"));
    assert_eq!(member.map(|copy| copy.facts.clone()), Some(None));
    assert_eq!(seals, [(rig.group, epoch)]);
}

/// A record written under an epoch below the one it names is no report: no writer
/// leaves one, and a copy that shows one is not believed.
#[tokio::test(start_paused = true)]
async fn a_record_under_an_epoch_below_the_one_it_names_is_no_report() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    rig.plants_record("owner", epoch, epoch + 1);
    rig.plants_record("f3", epoch, epoch);
    let (read, seals) = carried_by(&rig).await;
    assert_eq!(reporters(&read), ["f3"]);
    assert_eq!(seals, [(rig.group, epoch)]);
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

    assert_eq!(rig.log.append(&rig.key, b"m".to_vec()).await.unwrap(), 1);
    let (set, armed, log) = rig.entry();
    assert_eq!(set, ["owner", outside]);
    assert!(armed);
    assert_eq!(log.epoch(), rig.epoch());
    // The write went to the member the lease state names, and to nobody gossip names.
    assert!(rig
        .sent(outside)
        .iter()
        .any(|frame| frame.contains("Append")));
    for other in FOLLOWERS.into_iter().filter(|f| *f != outside) {
        assert_eq!(
            rig.sent(other),
            Vec::<String>::new(),
            "{other} is in no agreed set"
        );
    }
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
    assert_eq!(
        rig.log.append(&rig.key, b"before".to_vec()).await.unwrap(),
        1
    );
    let (set, armed, before) = rig.entry();
    assert!(armed && set == gossip);

    // The group's first lease has nothing on its chain: the state can be disarmed.
    rig.apply(&LeaseRequest::Disarm { at: epoch });
    assert_eq!(rig.epoch(), epoch, "a disarming minted");
    assert_eq!(
        rig.log.append(&rig.key, b"after".to_vec()).await.unwrap(),
        2
    );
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
    assert_eq!(rig.log.append(&rig.key, b"m".to_vec()).await.unwrap(), 1);
    let (_, _, before) = rig.entry();
    rig.apply(&LeaseRequest::Seal {
        seals: vec![(rig.group, epoch)],
    });
    assert_eq!(rig.records().await.unwrap(), ["m"]);
    let (set, armed, after) = rig.entry();
    assert!(Arc::ptr_eq(&before, &after));
    assert!(armed && set == ["owner", "f2"]);
}

impl Rig {
    /// Gossip, or a push of the lease owners that is behind, names `owner` for the
    /// rig's group, whatever the lease state says.
    fn gossip_names(&self, owner: &str) {
        let mut placement = self.placement.write().unwrap();
        placement.set_lease_owners(BTreeMap::from([(self.group, nid(owner))]));
        assert_eq!(placement.group_owner(self.group), nid(owner));
    }
}

/// Armed, the lease state says who holds a group, and the store asks it first. Its
/// holder serves the group whatever gossip says: here placement names another node
/// for the owner, as it does while a push of the lease owners is behind, or once
/// gossip has buried a holder that is alive.
#[tokio::test(start_paused = true)]
async fn the_lease_states_holder_serves_whatever_gossip_says() {
    let rig = Rig::armed();
    rig.place(&["owner", "f1"]);
    rig.gossip_names("f1");
    assert_eq!(rig.log.append(&rig.key, b"a".to_vec()).await.unwrap(), 1);
    assert_eq!(rig.records().await.unwrap(), ["a"]);
    assert_eq!(refusals(&rig.log), []);
}

/// And the node gossip names, which the lease state does not, is not the owner: it
/// answers as for a group another node holds, which a scan takes for a clean skip,
/// records no refusal, and sends nothing. That held when placement was asked first,
/// since the lease was asked after it; it is kept here as what must not change.
#[tokio::test(start_paused = true)]
async fn gossips_owner_without_the_lease_is_not_the_owner() {
    let rig = Rig::armed();
    rig.place(&["f1", "owner"]);
    rig.gossip_names("owner");
    let read = rig.log.read(&rig.key, 0, 10).await;
    assert!(matches!(read, Err(ReplError::NotOwner)), "{read:?}");
    let write = rig.log.append(&rig.key, b"a".to_vec()).await;
    assert!(matches!(write, Err(ReplError::NotOwner)), "{write:?}");
    assert_eq!(refusals(&rig.log), []);
    for follower in FOLLOWERS {
        assert_eq!(rig.sent(follower), Vec::<String>::new(), "{follower}");
    }
}

/// A store that was not built to read agreed sets asks placement first, as it always
/// did, also under an armed lease state: a group that gossip gives another node is
/// that node's, and nothing is refused or recorded for it.
#[tokio::test(start_paused = true)]
async fn a_store_that_does_not_read_agreed_sets_asks_placement_first() {
    let rig = Rig::armed();
    rig.place(&["owner", "f1"]);
    rig.gossip_names("f1");
    let old = rig.store(false);
    let read = old.read(&rig.key, 0, 10).await;
    assert!(matches!(read, Err(ReplError::NotOwner)), "{read:?}");
    assert_eq!(refusals(&old), []);
}

/// A lease source that counts how often it is asked for a grant, and how often
/// whether it is armed.
#[derive(Clone)]
struct Counting {
    inner: StateLease,
    asked: Arc<std::sync::atomic::AtomicUsize>,
    asked_armed: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait]
impl LeaseSource for Counting {
    async fn epoch_for(&self, group: GroupId) -> Result<Epoch, ReplError> {
        self.inner.epoch_for(group).await
    }

    async fn grant_for(&self, group: GroupId) -> Result<LeaseGrant, ReplError> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        self.inner.grant_for(group).await
    }

    fn armed(&self) -> bool {
        self.asked_armed.fetch_add(1, Ordering::SeqCst);
        self.inner.armed()
    }
}

/// A lease state that is not armed is asked for the lease once a touch, as before.
/// A store built to read agreed sets asks it once more, whether it is armed, which is
/// one flag read; a store that does not read them is never asked that. An armed
/// state is asked for the lease once a touch too.
#[tokio::test(start_paused = true)]
async fn the_lease_state_is_asked_once_a_touch_armed_or_not() {
    for armed in [false, true] {
        let rig = if armed {
            let rig = Rig::armed();
            rig.place(&["owner", "f1"]);
            rig
        } else {
            let mut state = LeaseMap::new();
            state.apply(&LeaseRequest::SetReplicas { r: 3 });
            let rig = Rig::start(Setup {
                state,
                ..Setup::armed()
            });
            rig.apply(&LeaseRequest::Assign {
                group: rig.group,
                node: id("owner"),
            });
            rig
        };
        let leases = Counting {
            inner: StateLease {
                state: rig.state.clone(),
                local: id("owner"),
            },
            asked: Arc::default(),
            asked_armed: Arc::default(),
        };
        let store = GroupRoutedLog::new(
            nid("owner"),
            rig.placement.clone(),
            rig.transport.clone(),
            leases.clone(),
            rig.own.clone(),
        )
        .with_owner_writer(Arc::new(vec![rig.writer.clone()]))
        .with_agreed_sets(true);
        assert_eq!(store.append(&rig.key, b"a".to_vec()).await.unwrap(), 1);
        assert_eq!(store.read(&rig.key, 0, 10).await.unwrap().len(), 1);
        let asked = leases.asked.load(Ordering::SeqCst);
        assert_eq!(
            asked, 2,
            "armed {armed}: asked {asked} times for two touches"
        );
        assert_eq!(
            leases.asked_armed.load(Ordering::SeqCst),
            2,
            "armed {armed}"
        );

        // A store that does not read agreed sets never asks whether the state is.
        let leases = Counting {
            asked: Arc::default(),
            asked_armed: Arc::default(),
            ..leases
        };
        let old = GroupRoutedLog::new(
            nid("owner"),
            rig.placement.clone(),
            rig.transport.clone(),
            leases.clone(),
            rig.own.clone(),
        )
        .with_owner_writer(Arc::new(vec![rig.writer.clone()]));
        let _ = old.read(&rig.key, 0, 10).await;
        assert_eq!(
            leases.asked_armed.load(Ordering::SeqCst),
            0,
            "armed {armed}"
        );
        assert_eq!(leases.asked.load(Ordering::SeqCst), 1, "armed {armed}");
    }
}

/// A lease source over an armed state that gives this node its groups over a set it
/// cannot use: a member the state has no usable name for.
struct Unnamed;

#[async_trait]
impl LeaseSource for Unnamed {
    async fn epoch_for(&self, _group: GroupId) -> Result<Epoch, ReplError> {
        Err(ReplError::NoQuorum)
    }

    async fn grant_for(&self, _group: GroupId) -> Result<LeaseGrant, ReplError> {
        Err(ReplError::NoQuorum)
    }

    fn armed(&self) -> bool {
        true
    }
}

/// A group the armed lease state gives this node over a set the store cannot use is
/// refused with that reason, whatever gossip says of the group: it is this node's,
/// and a scan must not take it for another's.
#[tokio::test(start_paused = true)]
async fn a_set_the_store_cannot_use_is_refused_with_its_reason_whatever_gossip_says() {
    let rig = Rig::armed();
    rig.gossip_names("f1");
    let store = GroupRoutedLog::new(
        nid("owner"),
        rig.placement.clone(),
        rig.transport.clone(),
        Unnamed,
        rig.own.clone(),
    )
    .with_owner_writer(Arc::new(vec![rig.writer.clone()]))
    .with_agreed_sets(true);
    let read = store.read(&rig.key, 0, 10).await;
    assert!(matches!(read, Err(ReplError::NoQuorum)), "{read:?}");
    assert_eq!(
        refusals(&store),
        vec![(rig.group, RecoveryRefusal::SetUnusable)]
    );
}

/// The tick after a disarming, placement can still hold a copy of the agreed sets
/// while the lease state grants a lease without one. The store then goes by the rules
/// from before, and by the owner gossip gives, not by the copy: no log is built over
/// an agreed set by the unarmed rule, and nothing is refused for the copy's holder
/// being another node or its set having a member without a name.
#[tokio::test(start_paused = true)]
async fn the_tick_after_a_disarming_builds_no_log_over_an_agreed_set() {
    use crate::placement::AgreedGroup;
    let mut state = LeaseMap::new();
    state.apply(&LeaseRequest::SetReplicas { r: 3 });
    let rig = Rig::start(Setup {
        state,
        ..Setup::armed()
    });
    rig.apply(&LeaseRequest::Assign {
        group: rig.group,
        node: id("owner"),
    });
    // What the driver pushed a tick ago: another holder, and a member it could not
    // name.
    let behind = AgreedGroup {
        epoch: 9,
        holder: Some(nid("f1")),
        set: vec![nid("f1")],
        unnamed: 1,
        ..AgreedGroup::default()
    };
    // The set gossip forms, read before placement holds the copy.
    let gossip = rig.gossip_set();
    {
        let mut placement = rig.placement.write().unwrap();
        placement.set_agreed(Some(BTreeMap::from([(rig.group, behind)])));
        assert_eq!(placement.group_owner(rig.group), nid("f1"));
        assert_eq!(placement.gossip_owner(rig.group), nid("owner"));
    }
    assert_eq!(rig.log.append(&rig.key, b"a".to_vec()).await.unwrap(), 1);
    let (set, armed, _) = rig.entry();
    assert!(!armed);
    assert_eq!(set, gossip);
    assert_eq!(refusals(&rig.log), []);
}

/// A copy is handed only to a member of the agreed set. The targeted catch-up, which
/// the decommission drain and the factor change ask for by the sets gossip forms,
/// gives a member of the set this log leads the key, and a node outside it nothing:
/// that node would hold the key at this epoch with no fence, stamp or seal of the
/// group accounting for the copy.
#[tokio::test(start_paused = true)]
async fn a_copy_is_handed_only_to_a_member_of_the_agreed_set() {
    use crate::durable_plane::CatchUpSource;
    let rig = Rig::armed();
    rig.place(&["owner", "f1"]);
    assert_eq!(rig.log.append(&rig.key, b"a".to_vec()).await.unwrap(), 1);
    let before = rig.sent("f1").len();
    let fence = |node: &str| rig.copy_of(node).lock().unwrap().group_fence(rig.group);
    let unfenced = fence("f2");
    rig.log.catch_up_key_to(&rig.key, &nid("f2")).await;
    assert_eq!(
        rig.sent("f2"),
        Vec::<String>::new(),
        "a node outside the set"
    );
    assert!(rig.held("f2").is_empty());
    assert_eq!(fence("f2"), unfenced, "and its fence is where it was");
    rig.log.catch_up_key_to(&rig.key, &nid("f1")).await;
    assert!(rig.sent("f1").len() > before, "a member was handed nothing");

    // Not armed, the target is whom the caller names, as before.
    let mut state = LeaseMap::new();
    state.apply(&LeaseRequest::SetReplicas { r: 3 });
    let rig = Rig::start(Setup {
        state,
        ..Setup::armed()
    });
    rig.apply(&LeaseRequest::Assign {
        group: rig.group,
        node: id("owner"),
    });
    assert_eq!(rig.log.append(&rig.key, b"a".to_vec()).await.unwrap(), 1);
    let outside = FOLLOWERS
        .into_iter()
        .find(|f| !rig.gossip_set().contains(&(*f).to_owned()))
        .expect("a node outside the gossip set");
    rig.log.catch_up_key_to(&rig.key, &nid(outside)).await;
    assert!(
        !rig.sent(outside).is_empty(),
        "the unarmed catch-up was held back"
    );
}

/// A holder that cannot read its chain reports its sessions unread, whatever gossip
/// says. Its scan of the sessions is not complete, and names the first of them
/// (`SessionScan::UNREAD_KEPT`) beside their number. Answering as for a group another
/// node holds, it would report a complete scan with none of them in it, and the node
/// would take its view for the whole truth. A node the lease state does not name
/// skips them cleanly.
#[tokio::test(start_paused = true)]
async fn a_holder_that_cannot_read_its_chain_reports_its_sessions_unread() {
    use mqtt_storage::logged::ReplicatedSessionStore;
    use mqtt_storage::{SessionScan, SessionStore};
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    rig.gossip_names("f1");
    rig.set_silent("f1", true);
    rig.set_silent("f2", true);
    // Seventeen sessions of the group, which this node holds a copy of.
    let sessions: Vec<String> = (0..100_000)
        .map(|i| format!("m/held-{i}"))
        .filter(|key| super::super::group_of_key(key) == rig.group)
        .take(17)
        .collect();
    for key in &sessions {
        let op = ReplOp::Append {
            key: key.clone(),
            offset: 1,
            seq: 1,
            record: b"meta".to_vec(),
        };
        assert!(rig.own.lock().unwrap().apply(1, &op));
    }
    let store = ReplicatedSessionStore::new(rig.store(true));
    let scan = store.all_sessions().await.unwrap();
    assert!(!scan.complete, "a scan that read none of them is complete");
    assert!(scan.sessions.is_empty());
    assert_eq!(scan.unread_total, 17);
    assert_eq!(scan.unread.len(), SessionScan::UNREAD_KEPT);
    assert_eq!(SessionScan::UNREAD_KEPT, 16);

    // The lease moves to another node: its sessions are that node's to read.
    assert!(rig.place(&["f3", "owner"]) > epoch);
    let scan = store.all_sessions().await.unwrap();
    assert!(scan.complete && scan.sessions.is_empty());
    assert_eq!((scan.unread_total, scan.unread.len()), (0, 0));
}

/// A lease source that grants this node a set that begins with another node. The
/// lease state cannot hold one. A log built over it would send the first member the
/// holder's share of every write and count this node as one of the others.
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
    assert_eq!(refusals(&log), vec![(group, RecoveryRefusal::SetUnusable)]);
    assert!(log.groups.lock().unwrap().is_empty());
}

/// The write floor is judged on the agreed set, on every append: a set of one in a
/// cluster this node knows to be larger takes no new promise, also for a key that a
/// read touched first. A read is not gated, as before.
#[tokio::test]
async fn an_agreed_set_below_the_write_floor_takes_no_append() {
    let rig = Rig::start(Setup {
        floor: 2,
        ..Setup::armed()
    });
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
    assert_eq!(rig.records().await.unwrap(), Vec::<String>::new());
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
    let rig = Rig::start(Setup {
        state,
        agreed_sets,
        ..Setup::armed()
    });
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
    assert_eq!(rig.records().await.unwrap().len(), 2);
    // Gossip buries a member of the set: another set under the same lease.
    let buried = rig.gossip_set()[2].clone();
    {
        let mut p = rig.placement.write().unwrap();
        p.observe(&nid(&buried), MemberState::Dead, "gone:7000", None);
    }
    rig.log.append(&rig.key, b"three".to_vec()).await.unwrap();
    // The lease is minted again: a takeover of the key at the next epoch.
    lease(&rig);
    assert_eq!(rig.records().await.unwrap().len(), 3);
    rig.log.remove(&rig.key).await.unwrap();
    FOLLOWERS.into_iter().map(|f| (f, rig.sent(f))).collect()
}

/// What the store sent each follower in that scenario before it read agreed sets:
/// recorded on the commit before that work (5350f5d), from the same steps over that
/// tree's store and a lease source that gave it the epoch and the record. The key is
/// the one the placement hash gives this rig; another hash needs another recording.
const SENT_BEFORE_AGREED_SETS: &[(&str, &str)] = &[
    ("f1", "read q/client-33"),
    ("f1", r#"1 Truncate { key: "q/client-33", up_to: 0 }"#),
    (
        "f1",
        r#"1 Append { key: "q/client-33", offset: 1, seq: 1, record: [111, 110, 101] }"#,
    ),
    (
        "f1",
        r#"1 Append { key: "q/client-33", offset: 2, seq: 2, record: [116, 119, 111] }"#,
    ),
    ("f2", "read q/client-33"),
    ("f2", r#"1 Truncate { key: "q/client-33", up_to: 0 }"#),
    (
        "f2",
        r#"1 Append { key: "q/client-33", offset: 1, seq: 1, record: [111, 110, 101] }"#,
    ),
    (
        "f2",
        r#"1 Append { key: "q/client-33", offset: 2, seq: 2, record: [116, 119, 111] }"#,
    ),
    ("f2", "read q/client-33"),
    (
        "f2",
        r#"1 Append { key: "q/client-33", offset: 2, seq: 4, record: [116, 119, 111] }"#,
    ),
    (
        "f2",
        r#"1 Append { key: "q/client-33", offset: 1, seq: 3, record: [111, 110, 101] }"#,
    ),
    (
        "f2",
        r#"1 Append { key: "q/client-33", offset: 3, seq: 5, record: [116, 104, 114, 101, 101] }"#,
    ),
    ("f2", "read q/client-33"),
    (
        "f2",
        r#"2 Append { key: "q/client-33", offset: 3, seq: 8, record: [116, 104, 114, 101, 101] }"#,
    ),
    (
        "f2",
        r#"2 Append { key: "q/client-33", offset: 2, seq: 7, record: [116, 119, 111] }"#,
    ),
    (
        "f2",
        r#"2 Append { key: "q/client-33", offset: 1, seq: 6, record: [111, 110, 101] }"#,
    ),
    ("f2", r#"2 Remove { key: "q/client-33" }"#),
    ("f3", "read q/client-33"),
    (
        "f3",
        r#"1 Append { key: "q/client-33", offset: 2, seq: 4, record: [116, 119, 111] }"#,
    ),
    (
        "f3",
        r#"1 Append { key: "q/client-33", offset: 1, seq: 3, record: [111, 110, 101] }"#,
    ),
    (
        "f3",
        r#"1 Append { key: "q/client-33", offset: 3, seq: 5, record: [116, 104, 114, 101, 101] }"#,
    ),
    ("f3", "read q/client-33"),
    (
        "f3",
        r#"2 Append { key: "q/client-33", offset: 3, seq: 8, record: [116, 104, 114, 101, 101] }"#,
    ),
    (
        "f3",
        r#"2 Append { key: "q/client-33", offset: 2, seq: 7, record: [116, 119, 111] }"#,
    ),
    (
        "f3",
        r#"2 Append { key: "q/client-33", offset: 1, seq: 6, record: [111, 110, 101] }"#,
    ),
    ("f3", r#"2 Remove { key: "q/client-33" }"#),
];

/// Under a lease state that is not armed the store sends what it sent before it read
/// agreed sets: the same frames to the same nodes in the same order, against a
/// recording from before that work. And a store built to read agreed sets sends the
/// same as one that is not. On one thread: which follower still gets a frame once an
/// append has its quorum is a matter of scheduling, and one thread schedules every
/// run alike.
#[tokio::test]
async fn an_unarmed_store_built_for_agreed_sets_sends_what_it_sent_before() {
    let mut recorded: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for (follower, frame) in SENT_BEFORE_AGREED_SETS {
        recorded
            .entry(follower)
            .or_default()
            .push((*frame).to_owned());
    }
    let before = unarmed_frames(false).await;
    assert_eq!(
        before, recorded,
        "an unarmed store sends other frames than it did"
    );
    assert_eq!(unarmed_frames(true).await, before);
}

/// The takeover of a group from another holder: the key is read from the old set, the
/// old holder's copy alone when it answers and vouches, and what the old epoch
/// acknowledged is served and written at the new epoch to the new set.
#[tokio::test(start_paused = true)]
async fn a_takeover_reads_the_old_holder_and_carries_what_it_acknowledged() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    assert_eq!(rig.log.append(&rig.key, b"c".to_vec()).await.unwrap(), 3);
    // Both old members were sent the fence; the new member got the records at the
    // new epoch, and no fence of its own: its fence rises with the first write.
    assert_eq!(rig.sent("f1")[0], rig.fence_frame(epoch));
    assert_eq!(rig.sent("f2")[0], rig.fence_frame(epoch));
    let carried = rig.followers["f3"]
        .copy
        .lock()
        .unwrap()
        .epoch_entries(&rig.key);
    let tags: Vec<_> = carried.iter().map(|e| (e.offset, e.epoch)).collect();
    assert_eq!(tags, [(1, epoch), (2, epoch), (3, epoch)]);
    // Only writes and reads went out. The reads are the ones that carry a copy's
    // facts, which these links know; a link that does not is sent none
    // (`a_member_on_a_link_without_the_facts_does_not_count`).
    for follower in FOLLOWERS {
        let sent = rig.sent(follower);
        assert!(!sent
            .iter()
            .any(|frame| frame == "other" || frame.starts_with("read q/")));
    }
    assert!(rig.sent("f1").contains(&facts_read(&rig.key)));
}

/// This node's own copy is fenced first, through its own writer, and no frame at the
/// new epoch leaves the node before that copy has answered.
#[tokio::test(start_paused = true)]
async fn the_own_copy_is_fenced_before_any_member_is_asked() {
    let rig = Arc::new(Rig::armed());
    let epoch = rig.taken_from_f1();
    rig.own_hold.send(true).unwrap();
    let touch = {
        let rig = rig.clone();
        tokio::spawn(async move { rig.records().await })
    };
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
    assert!(!touch.is_finished());
    for follower in FOLLOWERS {
        assert_eq!(
            rig.sent(follower),
            Vec::<String>::new(),
            "{follower} was sent a frame"
        );
    }
    assert_eq!(rig.own.lock().unwrap().fence_for_key(&rig.key), 0);
    rig.own_hold.send(false).unwrap();
    assert_eq!(touch.await.unwrap().unwrap(), ["a", "b"]);
    assert_eq!(rig.own.lock().unwrap().fence_for_key(&rig.key), epoch);
}

/// A holder whose own copy has taken a later epoch for the group is refused, with
/// its reason: the copy does not take the fence at the epoch of the lease this node
/// reads, which is behind, and no frame at that epoch leaves the node.
#[tokio::test(start_paused = true)]
async fn a_holder_whose_copy_took_a_later_epoch_is_refused() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    let later = ReplOp::Truncate {
        key: super::super::floor_key(rig.group).to_string(),
        up_to: 0,
    };
    assert!(rig.own.lock().unwrap().apply(epoch + 1, &later));
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    assert_eq!(
        refusals(&rig.log),
        vec![(rig.group, RecoveryRefusal::OwnCopyRefused)]
    );
    // The custody rules give no reason for it: the words are the ones from before.
    let (_, said) = rig.log.own_copy_refusal(rig.group, epoch);
    assert_eq!(
        said,
        "this node's own copy did not take the fence at the group's epoch"
    );
    for follower in FOLLOWERS {
        assert_eq!(
            rig.sent(follower),
            Vec::<String>::new(),
            "{follower} was sent a frame"
        );
    }
}

/// A member is read only after it has answered the fence: a copy does not order a
/// read against the writes it has queued, so the reader sends the read afterwards.
/// A write of the old epoch that was queued at the member before the fence is then
/// in what the takeover reads. Here that write is acknowledged, by the old holder
/// and this member, and a read sent with the fence would not have found it.
#[tokio::test(start_paused = true)]
async fn a_member_is_read_only_after_its_fence_was_answered() {
    let rig = Arc::new(Rig::armed());
    assert_eq!(rig.place(&["f1", "f2", "f3"]), 1);
    rig.holds("f1", 1, &["a", "b", "c"]);
    rig.holds("f2", 1, &["a", "b"]);
    rig.holds("f3", 1, &["a", "b"]);
    // The old holder's third record is on its way to one member: on the link, behind
    // the member's hold, not on its copy yet.
    rig.followers["f2"].hold.send(true).unwrap();
    let third = ReplOp::Append {
        key: rig.key.clone(),
        offset: 3,
        seq: 3,
        record: b"c".to_vec(),
    };
    let on_its_way = {
        let rig = rig.clone();
        tokio::spawn(async move { rig.transport.deliver(&nid("f2"), 1, &third).await })
    };
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        rig.sent("f2").len(),
        1,
        "the old holder's write is not on the link"
    );

    // The group moves. The old holder answers the fence at once and does not vouch,
    // so the two others are the witnesses, and one of them has not answered yet.
    let epoch = rig.place(&["owner", "f3"]);
    rig.set_hollow("f1");
    let touch = {
        let rig = rig.clone();
        tokio::spawn(async move { rig.records().await })
    };
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
    // The old holder has been read by now. This member's fence is queued behind the
    // write, and no read has been sent to it.
    let read = facts_read(&rig.key);
    assert!(
        rig.sent("f1").contains(&read),
        "the old holder was not read"
    );
    assert_eq!(
        rig.sent("f2")[1..],
        [rig.fence_frame(epoch)],
        "a read went out early"
    );
    rig.followers["f2"].hold.send(false).unwrap();
    assert!(
        on_its_way.await.unwrap(),
        "the write queued before the fence was refused"
    );
    assert_eq!(touch.await.unwrap().unwrap(), ["a", "b", "c"]);
    assert_eq!(rig.sent("f2")[1..3], [rig.fence_frame(epoch), read]);
}

/// A copy that does not vouch does not count: a member whose store is not filled,
/// and this node's own copy when it was filled at the entry's epoch or later. A
/// stamp is not asked for: an own copy that stands from before the epoch counts with
/// any stamp and with none.
#[tokio::test(start_paused = true)]
async fn a_copy_that_does_not_vouch_does_not_count() {
    // The old holder does not vouch; the other member of the old set does, and one
    // other of two is enough.
    let rig = Rig::armed();
    rig.taken_from_f1();
    rig.set_hollow("f1");
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);

    // Neither vouches: refused.
    let rig = Rig::armed();
    rig.taken_from_f1();
    rig.set_hollow("f1");
    rig.set_hollow("f2");
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    assert_eq!(
        refusals(&rig.log),
        vec![(rig.group, RecoveryRefusal::ChainUnread)]
    );

    // This node was the other member of the old set. Its own copy is enough, with
    // the old holder gone, when it stands from before that epoch: with a stamp, with
    // none, and with the empty one a node is left with for a set it is no longer in.
    // A copy that was filled at that epoch or later lost what it held, and is not.
    for (start, stamp, served) in [
        (0, "whole", true),
        (0, "none", true),
        (0, "empty", true),
        (1, "whole", false),
        (LOST, "none", false),
    ] {
        let rig = Rig::start(Setup {
            stamped: stamp == "whole",
            own_start: start,
            ..Setup::armed()
        });
        if stamp == "empty" {
            let mut own = rig.own.lock().unwrap();
            own.mark_groups_current(&[(rig.group, Vec::new())]);
            assert!(own
                .caught_up_set(rig.group)
                .is_some_and(std::collections::BTreeSet::is_empty));
        }
        assert_eq!(rig.place(&["f1", "owner"]), 1);
        rig.holds("f1", 1, &["a", "b"]);
        rig.holds("owner", 1, &["a", "b"]);
        rig.place(&["owner", "f3"]);
        rig.set_silent("f1", true);
        let read = rig.records().await;
        assert_eq!(
            read.is_ok(),
            served,
            "start {start}, stamp {stamp}: {read:?}"
        );
    }
}

/// A member counts by what its copy is, not by a stamp: for an agreed entry a copy
/// with no stamp, or one for a set that leaves its own node out, vouches as any other
/// that stands from before the entry's epoch. A node the lease state names and its
/// own gossip does not is such a member.
#[tokio::test(start_paused = true)]
async fn a_member_its_own_gossip_leaves_out_still_counts() {
    for stamp in [None, Some(&["f2", "f3"][..]), Some(&[][..])] {
        let rig = Rig::armed();
        rig.taken_from_f1();
        if let Some(stamp) = stamp {
            rig.stamped_for("f1", stamp);
        } else {
            // A copy with no stamp at all, which stands from the beginning.
            rig.lost("f1", 0);
            rig.holds("f1", 1, &["a", "b"]);
        }
        rig.set_silent("f2", true);
        assert_eq!(rig.records().await.unwrap(), ["a", "b"], "{stamp:?}");
    }
}

/// Each entry is judged by itself. A member whose copy was filled at the first of
/// two epochs holds nothing of that one and everything of the next, which it held the
/// group at: it counts for the later entry and not for the earlier. One verdict a
/// member would refuse both, and the group with them.
#[tokio::test(start_paused = true)]
async fn a_member_whose_start_lies_between_two_entries_counts_for_the_later_one() {
    for (old_holder_answers, served) in [(true, true), (false, false)] {
        let rig = Rig::armed();
        assert_eq!(rig.place(&["f1", "f2"]), 1);
        rig.holds("f1", 1, &["a", "b"]);
        // The other member lost its store at that epoch, took the group over at the
        // next, read the first from its holder, and appended.
        rig.lost("f2", 1);
        assert_eq!(rig.place(&["f2", "f3"]), 2);
        rig.holds("f2", 2, &["a", "b", "c"]);
        rig.holds("f3", 2, &["a", "b", "c"]);
        assert_eq!(rig.place(&["owner", "f1"]), 3);
        rig.set_silent("f3", true);
        rig.set_silent("f1", !old_holder_answers);
        let read = rig.records().await;
        if served {
            assert_eq!(read.unwrap(), ["a", "b", "c"]);
        } else {
            // It answers, and vouches for the second epoch: the first is unread.
            assert!(matches!(read, Err(ReplError::NoQuorum)), "{read:?}");
            assert_eq!(
                refusals(&rig.log),
                vec![(rig.group, RecoveryRefusal::ChainUnread)]
            );
        }
    }
}

/// Two members that each lack a record read an agreed entry whole between them. What
/// the epoch acknowledged is on its holder and on one of them, each record on its
/// own one; a hole in a copy is no reason not to count it there. With the holder gone
/// both others are read, and the merge has every record.
#[tokio::test(start_paused = true)]
async fn two_members_with_a_hole_each_read_an_agreed_entry_whole() {
    let rig = Rig::armed();
    assert_eq!(rig.place(&["f1", "f2", "f3"]), 1);
    rig.holds("f1", 1, &["a", "b", "c"]);
    let record = |offset: u64, record: &str| ReplOp::Append {
        key: rig.key.clone(),
        offset,
        seq: offset,
        record: record.as_bytes().to_vec(),
    };
    for (member, held) in [("f2", [(1, "a"), (3, "c")]), ("f3", [(1, "a"), (2, "b")])] {
        let mut copy = rig.followers[member].copy.lock().unwrap();
        for (offset, text) in held {
            assert!(copy.apply(1, &record(offset, text)));
        }
    }
    assert!(!rig.followers["f2"].copy.lock().unwrap().complete(&rig.key));
    assert_eq!(rig.place(&["owner", "f2"]), 2);
    rig.set_silent("f1", true);
    assert_eq!(rig.records().await.unwrap(), ["a", "b", "c"]);
}

/// A member whose link does not carry the read with a copy's facts gives no read, and
/// does not count. It is sent the fence once, which every link carries and which
/// stops its old holder there, and no read: asked for one it would be taken off the
/// fenced members and fenced again at every touch.
#[tokio::test(start_paused = true)]
async fn a_member_on_a_link_without_the_facts_does_not_count() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    // Both old members are on links of the version from before.
    for old in ["f1", "f2"] {
        rig.unlink(old);
        let (tx, rx) = mpsc::unbounded_channel();
        link_to(&rig.transport, old, tx, false);
        let known = &rig.followers[old];
        let parts = (known.copy.clone(), known.frames.clone(), known.ways.clone());
        tokio::spawn(follow(
            rig.transport.clone(),
            parts,
            known.hold.subscribe(),
            rx,
        ));
    }
    let started = tokio::time::Instant::now();
    for _ in 0..3 {
        assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    }
    assert_eq!(started.elapsed(), Duration::ZERO, "it was waited for");
    // The fence is on its way while the touch is refused: nobody waits for it.
    rig.until(|| !rig.sent("f1").is_empty() && !rig.sent("f2").is_empty())
        .await;
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    for old in ["f1", "f2"] {
        assert_eq!(rig.sent(old), [rig.fence_frame(epoch)], "{old}");
    }
    // On a link that carries it, the old holder is read at the next touch, after
    // one more fence: the one it took may be from another life of it, on a build
    // that does not keep a lost store from taking writes.
    rig.unlink("f1");
    rig.relink("f1");
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    let fence = rig.fence_frame(epoch);
    assert_eq!(
        rig.sent("f1")[..3],
        [fence.clone(), fence.clone(), facts_read(&rig.key)]
    );
    assert_eq!(rig.sent("f2"), [fence]);
}

/// A member that took the fence over a link that carried the read, and whose link
/// came back at a version that does not, is not fenced again: it is asked for no
/// read, so it stays fenced, and from then on it is sent nothing.
#[tokio::test(start_paused = true)]
async fn a_member_whose_link_came_back_without_the_facts_is_not_fenced_again() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    // The old holder does not vouch: the first touch fences both and reads both.
    rig.set_hollow("f1");
    rig.set_hollow("f2");
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    let before = rig.sent("f1");
    assert_eq!(before, [rig.fence_frame(epoch), facts_read(&rig.key)]);
    // Its link comes back at the version from before.
    rig.unlink("f1");
    let (tx, rx) = mpsc::unbounded_channel();
    link_to(&rig.transport, "f1", tx, false);
    let known = &rig.followers["f1"];
    let parts = (known.copy.clone(), known.frames.clone(), known.ways.clone());
    tokio::spawn(follow(
        rig.transport.clone(),
        parts,
        known.hold.subscribe(),
        rx,
    ));
    for _ in 0..3 {
        let refused = rig.log.read(&rig.other_key(), 0, 10).await;
        assert!(matches!(refused, Err(ReplError::NoQuorum)), "{refused:?}");
    }
    assert_eq!(rig.sent("f1"), before, "the member was sent something more");

    // Its link carries the read again, and its copy vouches now. It is fenced once
    // more before it is read: what it did on the other link, this node cannot know.
    rig.unlink("f1");
    rig.relink("f1");
    rig.followers["f1"]
        .ways
        .hollow
        .store(false, Ordering::SeqCst);
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    let after = rig.sent("f1")[before.len()..].to_vec();
    assert_eq!(after[..2], [rig.fence_frame(epoch), facts_read(&rig.key)]);
}

/// The old holder answers the fence first and does not vouch. That is no reason to
/// refuse while the other members have not answered yet: they are waited for, and
/// between them they read the entry.
#[tokio::test(start_paused = true)]
async fn an_old_holder_that_does_not_vouch_does_not_block_the_others() {
    let rig = Arc::new(Rig::armed());
    assert_eq!(rig.place(&["f1", "f2", "f3"]), 1);
    for member in ["f1", "f2", "f3"] {
        rig.holds(member, 1, &["a", "b"]);
    }
    rig.set_hollow("f1");
    for slow in ["f2", "f3"] {
        rig.followers[slow].hold.send(true).unwrap();
    }
    rig.place(&["owner", "f1"]);
    let touch = {
        let rig = rig.clone();
        tokio::spawn(async move { rig.records().await })
    };
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
    // The old holder has been fenced and read by now, and its copy does not count.
    assert!(rig.sent("f1").contains(&facts_read(&rig.key)));
    assert!(
        !touch.is_finished(),
        "the touch gave up before the others had answered"
    );
    for slow in ["f2", "f3"] {
        rig.followers[slow].hold.send(false).unwrap();
    }
    assert_eq!(touch.await.unwrap().unwrap(), ["a", "b"]);
}

/// A takeover puts the truncation mark it read on the new set: this node's own copy
/// and the new member hold it, although neither held the key before.
#[tokio::test(start_paused = true)]
async fn a_takeover_writes_the_mark_it_read_to_the_new_set() {
    let rig = Rig::armed();
    assert_eq!(rig.place(&["f1", "f2"]), 1);
    // The old epoch acknowledged five records and let go of all of them.
    let mark = ReplOp::Truncate {
        key: rig.key.clone(),
        up_to: 5,
    };
    for old in ["f1", "f2"] {
        assert!(rig.followers[old].copy.lock().unwrap().apply(1, &mark));
    }
    rig.place(&["owner", "f3"]);
    assert_eq!(rig.records().await.unwrap(), Vec::<String>::new());
    assert_eq!(rig.own.lock().unwrap().watermark(&rig.key), 5);
    assert_eq!(
        rig.followers["f3"].copy.lock().unwrap().watermark(&rig.key),
        5
    );
    // The key goes on above the mark.
    assert_eq!(rig.log.append(&rig.key, b"next".to_vec()).await.unwrap(), 6);
}

/// One witness of an entry is merged and no other copy. A member of the old set that
/// is read along, and is not needed, can hold a mark from an earlier life of the key
/// that this one never took: it does not enter the new epoch by being read.
#[tokio::test(start_paused = true)]
async fn only_the_witness_is_merged() {
    let rig = Arc::new(Rig::armed());
    assert_eq!(rig.place(&["f1", "f2", "f3"]), 1);
    // What epoch 1 acknowledged is on its holder and on one more member.
    rig.holds("f1", 1, &["a", "b"]);
    rig.holds("f3", 1, &["a", "b"]);
    // The third member holds a mark above all of it.
    let mark = ReplOp::Truncate {
        key: rig.key.clone(),
        up_to: 7,
    };
    assert!(rig.followers["f2"].copy.lock().unwrap().apply(1, &mark));
    // One of the others does not answer, so the old holder is needed; and it answers
    // last, so that the member with the mark has been fenced and read by then.
    rig.set_silent("f3", true);
    rig.followers["f1"].hold.send(true).unwrap();
    rig.place(&["owner", "f1"]);
    let touch = {
        let rig = rig.clone();
        tokio::spawn(async move { rig.records().await })
    };
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
    assert!(!touch.is_finished());
    rig.followers["f1"].hold.send(false).unwrap();
    assert_eq!(touch.await.unwrap().unwrap(), ["a", "b"]);
    let read = facts_read(&rig.key);
    assert!(
        rig.sent("f2").contains(&read),
        "the member with the mark was not read"
    );
}

/// While a member of its set does not answer, the entry from before the arming is
/// read only from a majority of the set the lease state names for it, each of them
/// vouching: its holder's copy was one vote among the others, and alone it reads
/// nothing.
#[tokio::test(start_paused = true)]
async fn an_entry_from_before_the_arming_needs_a_majority_while_a_member_is_silent() {
    for (second_answers, served) in [(true, true), (false, false)] {
        // The group ran unarmed under f1, at epoch 1. Arming names its set as
        // [f1, f2, f3] and mints epoch 2; then it moves to this node at epoch 3.
        let mut state = LeaseMap::new();
        let rig_group = Rig::armed().group;
        state.apply(&LeaseRequest::Assign {
            group: rig_group,
            node: id("f1"),
        });
        let all = ["owner", "f1", "f2", "f3"];
        state.apply(&LeaseRequest::Arm {
            at: 1,
            names: all.iter().map(|n| (id(n), (*n).to_owned())).collect(),
            sets: vec![(rig_group, vec![id("f1"), id("f2"), id("f3")])],
        });
        assert!(state.is_armed());
        let rig = Rig::start(Setup {
            state,
            ..Setup::armed()
        });
        assert_eq!(rig.group, rig_group);
        for member in ["f1", "f2"] {
            rig.holds(member, 1, &["a", "b"]);
            rig.stamped_for(member, &["f1", "f2", "f3"]);
        }
        assert_eq!(rig.place(&["owner", "f1"]), 3);
        rig.set_silent("f3", true);
        rig.set_silent("f2", !second_answers);
        let read = rig.records().await;
        if served {
            assert_eq!(read.unwrap(), ["a", "b"]);
        } else {
            assert!(
                matches!(read, Err(ReplError::NoQuorum)),
                "its holder alone read it"
            );
        }
    }
}

/// The entry from before the arming gives everything its witnesses hold, whatever its
/// tag. Before the arming a holder re-committed a key when it was first touched, so a
/// key its last holder never touched still carries an earlier holder's tags.
#[tokio::test(start_paused = true)]
async fn an_entry_from_before_the_arming_gives_what_an_earlier_holder_wrote() {
    // The group ran unarmed under f2 at epoch 1, which wrote the key, and then under
    // f1 at epoch 2, which did not touch it. Arming names the set and mints epoch 3.
    let group = Rig::armed().group;
    let mut state = LeaseMap::new();
    for holder in ["f2", "f1"] {
        state.apply(&LeaseRequest::Assign {
            group,
            node: id(holder),
        });
    }
    let all = ["owner", "f1", "f2", "f3"];
    state.apply(&LeaseRequest::Arm {
        at: 2,
        names: all.iter().map(|n| (id(n), (*n).to_owned())).collect(),
        sets: vec![(group, vec![id("f1"), id("f2"), id("f3")])],
    });
    assert!(state.is_armed());
    let rig = Rig::start(Setup {
        state,
        ..Setup::armed()
    });
    for member in ["f1", "f2"] {
        rig.holds(member, 1, &["a", "b"]);
        rig.stamped_for(member, &["f1", "f2", "f3"]);
    }
    assert_eq!(rig.place(&["owner", "f1"]), 4);
    rig.set_silent("f3", true);
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
}

/// A rig whose group ran unarmed under `holder` at epoch 1 and was armed over `set`,
/// which mints epoch 2 under the same holder: the chain is the entry from before the
/// arming alone. No copy holds anything, and only the owner's has a stamp, if
/// `own_stamped` says so.
fn armed_at_one(holder: &str, set: &[&str], own_stamped: bool) -> Rig {
    let group = Rig::armed().group;
    let mut state = LeaseMap::new();
    state.apply(&LeaseRequest::Assign {
        group,
        node: id(holder),
    });
    let all = ["owner", "f1", "f2", "f3"];
    state.apply(&LeaseRequest::Arm {
        at: 1,
        names: all.iter().map(|n| (id(n), (*n).to_owned())).collect(),
        sets: vec![(group, set.iter().map(|n| id(n)).collect())],
    });
    let rig = Rig::start(Setup {
        state,
        stamped: own_stamped,
        ..Setup::armed()
    });
    assert_eq!(rig.epoch(), 2, "the arming mints the first agreed epoch");
    // A follower's stamp is laid by the test that wants one.
    for follower in FOLLOWERS {
        rig.lost(follower, 0);
    }
    rig
}

/// A node that is named holder before the group's first seal, outside the set from
/// before the arming, with rows on its own copy: the copy can be neither written, for
/// what it holds is not what the group holds, nor emptied, for until the seal it may
/// be the only copy of what an earlier holder acknowledged. Its writer refuses the
/// fence, and the takeover says why: the group is refused whole, and what ends that is
/// the seal of an earlier holder's record, or another holder. Once that entry is
/// sealed the copy is one to empty, and the reason says so.
#[tokio::test(start_paused = true)]
async fn a_newcomer_with_rows_named_holder_before_the_first_seal_holds_the_group_and_says_why() {
    let rig = armed_at_one("f1", &["f1", "f2"], false);
    rig.holds("owner", 1, &["from before"]);
    let epoch = rig.place(&["owner", "f1"]);
    // The copy's writer refuses the fence, as the gate does for such a copy.
    rig.own_refuses.store(true, Ordering::SeqCst);

    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    assert_eq!(
        refusals(&rig.log),
        vec![(rig.group, RecoveryRefusal::OwnCopyHeld)]
    );
    let (why, said) = rig.log.own_copy_refusal(rig.group, epoch);
    assert_eq!(why, RecoveryRefusal::OwnCopyHeld);
    assert!(
        said.contains("no seal yet") && said.contains("another holder"),
        "{said}"
    );
    for follower in FOLLOWERS {
        assert_eq!(rig.sent(follower), Vec::<String>::new(), "{follower}");
    }

    // The entry from before the arming is sealed: the copy is to be emptied.
    rig.apply(&LeaseRequest::Seal {
        seals: vec![(rig.group, epoch)],
    });
    let (why, said) = rig.log.own_copy_refusal(rig.group, epoch);
    assert_eq!(why, RecoveryRefusal::OwnCopyRefused);
    assert!(said.contains("emptied first"), "{said}");

    // Emptied, the same question has no reason of its own left: whatever refuses
    // the fence then is said in the words from before.
    let naming = |group| rig.state.lock().unwrap().naming(group, id("owner"));
    assert_eq!(
        crate::custody::purge(&rig.own, &naming, rig.group, &|| true),
        1
    );
    let (why, said) = rig.log.own_copy_refusal(rig.group, epoch);
    assert_eq!(why, RecoveryRefusal::OwnCopyRefused);
    assert!(
        !said.contains("emptied") && !said.contains("seal"),
        "{said}"
    );
}

/// A refusal keeps the name of the rule that refused on its way through the store,
/// for a caller inside it that has to say why it waits. At the store's edge it is
/// the error alone, which says what it always said. An error that no rule of the
/// recovery made is named by itself.
#[tokio::test(start_paused = true)]
async fn a_refusal_says_which_rule_refused() {
    let rig = armed_at_one("f1", &["f1", "f2"], false);
    rig.holds("owner", 1, &["from before"]);
    rig.place(&["owner", "f1"]);
    rig.own_refuses.store(true, Ordering::SeqCst);
    let inside = rig.log.log_and_grant(&rig.key, false).await;
    let why = inside.err().map(|refused| refused.why);
    assert_eq!(why, Some("own-copy-held"));
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));

    rig.place(&["f1", "f2"]);
    let inside = rig.log.log_and_grant(&rig.key, false).await;
    let why = inside.err().map(|refused| refused.why);
    assert_eq!(why, Some("not-owner"));
    assert!(matches!(rig.records().await, Err(ReplError::NotOwner)));
}

/// At factor 2 a follower that was hollow at the arming does not hold the group for
/// good. It has no stamp and lacks a key, so it does not vouch, and it can never make
/// up more than half with the holder. Every member answered after its fence, and the
/// holder's copy vouches: the key is read from both, and the re-commit gives the
/// follower what it lacked.
#[tokio::test(start_paused = true)]
async fn a_follower_hollow_at_the_arming_does_not_hold_the_group_at_factor_2() {
    let rig = armed_at_one("owner", &["owner", "f1"], true);
    rig.holds("owner", 1, &["a", "b"]);
    rig.stamped_for("owner", &["owner", "f1"]);
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    let healed = rig.copy_of("f1").lock().unwrap().epoch_entries(&rig.key);
    let tags: Vec<_> = healed.iter().map(|e| (e.offset, e.epoch)).collect();
    assert_eq!(tags, [(1, 2), (2, 2)]);
}

/// The same with the holder the hollow one. Its copy does not vouch, and it holds a
/// truncation the follower was never sent, the kind an acknowledgement sends along
/// without waiting. Its copy is merged with its mark all the same: what the queue had
/// let go is not delivered again.
#[tokio::test(start_paused = true)]
async fn the_same_with_the_holder_hollow_honours_its_own_lazy_mark() {
    let rig = armed_at_one("owner", &["owner", "f1"], false);
    rig.holds("owner", 1, &["a", "b", "c"]);
    rig.mark("owner", 1, 2);
    rig.holds("f1", 1, &["a", "b", "c"]);
    rig.stamped_for("f1", &["owner", "f1"]);
    assert_eq!(rig.records().await.unwrap(), ["c"]);
}

/// A member of that set that does not answer holds the group: with one copy unread
/// the others are not all of them, and one that vouches is no majority. The key is
/// refused and never served as an empty log. At factor 2 with the holder's copy
/// vouching; and at factor 3 with a follower's, where the two that answered would be
/// enough to write what they hold, and are still not all that may hold something.
#[tokio::test(start_paused = true)]
async fn a_member_of_that_set_that_does_not_answer_holds_the_group() {
    let rig = armed_at_one("owner", &["owner", "f1"], true);
    rig.holds("owner", 1, &["a", "b"]);
    rig.stamped_for("owner", &["owner", "f1"]);
    rig.set_silent("f1", true);
    let read = rig.records().await;
    assert!(matches!(read, Err(ReplError::NoQuorum)), "{read:?}");
    assert_eq!(
        refusals(&rig.log),
        vec![(rig.group, RecoveryRefusal::ChainUnread)]
    );

    let rig = armed_at_one("owner", &["owner", "f1", "f2"], false);
    rig.holds("owner", 1, &["a", "b"]);
    rig.holds("f1", 1, &["a", "b"]);
    rig.stamped_for("f1", &["owner", "f1", "f2"]);
    rig.set_silent("f2", true);
    let read = rig.records().await;
    assert!(matches!(read, Err(ReplError::NoQuorum)), "{read:?}");
    assert_eq!(
        refusals(&rig.log),
        vec![(rig.group, RecoveryRefusal::ChainUnread)]
    );

    // And the silent member is the one whose copy would vouch.
    let rig = armed_at_one("owner", &["owner", "f1"], false);
    rig.holds("owner", 1, &["a", "b"]);
    rig.holds("f1", 1, &["a", "b"]);
    rig.stamped_for("f1", &["owner", "f1"]);
    rig.set_silent("f1", true);
    let read = rig.records().await;
    assert!(matches!(read, Err(ReplError::NoQuorum)), "{read:?}");
    rig.set_silent("f1", false);
    tokio::time::sleep(super::super::takeover::FENCE_RETRY).await;
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
}

/// A set in which no copy vouches is refused, though every member answered: nothing
/// rules out that all of them joined hollow.
#[tokio::test(start_paused = true)]
async fn a_set_in_which_no_copy_vouches_is_refused() {
    let rig = armed_at_one("owner", &["owner", "f1"], false);
    rig.holds("owner", 1, &["a", "b"]);
    rig.holds("f1", 1, &["a", "b"]);
    let read = rig.records().await;
    assert!(matches!(read, Err(ReplError::NoQuorum)), "{read:?}");
    assert_eq!(
        refusals(&rig.log),
        vec![(rig.group, RecoveryRefusal::ChainUnread)]
    );
}

/// At factor 3, one copy that vouches and two that answer: all three are merged. An
/// append the two that do not vouch were acknowledged for, and the vouching copy
/// never got, is served. Read from the vouching copy alone it would be gone.
#[tokio::test(start_paused = true)]
async fn at_factor_3_one_copy_that_vouches_and_two_that_answer_merge_all_three() {
    let rig = armed_at_one("f1", &["f1", "f2", "f3"], true);
    rig.holds("f1", 1, &["a", "b"]);
    rig.stamped_for("f1", &["f1", "f2", "f3"]);
    for member in ["f2", "f3"] {
        rig.holds(member, 1, &["a", "b", "c"]);
    }
    assert_eq!(rig.place(&["owner", "f1"]), 3);
    assert_eq!(rig.records().await.unwrap(), ["a", "b", "c"]);
}

/// Read from every member, the copies that stand from before the arming have to
/// meet every majority of the set: at factor 3, two of them. A copy that was filled
/// at the first agreed epoch or later lost its store after the arming, and holds
/// nothing it was acknowledged for before. With two such copies and one that
/// vouches, an append only those two took is gone, and nothing says it was not
/// there: the key is refused. With one such copy the two others meet every majority.
/// At factor 2 the copy that vouches holds every acknowledgement by itself.
#[tokio::test(start_paused = true)]
async fn read_from_all_the_copies_that_stand_from_before_meet_every_majority() {
    for (lost, served) in [
        (&["f2", "f3"][..], false),
        (&["f3"][..], true),
        (&[][..], true),
    ] {
        let rig = armed_at_one("f1", &["f1", "f2", "f3"], true);
        rig.holds("f1", 1, &["a", "b"]);
        rig.stamped_for("f1", &["f1", "f2", "f3"]);
        for member in ["f2", "f3"] {
            if lost.contains(&member) {
                // Lost after the arming, and filled when the group stood at 2.
                rig.lost(member, 2);
            } else {
                rig.holds(member, 1, &["a", "b"]);
            }
        }
        assert_eq!(rig.place(&["owner", "f1"]), 3);
        let read = rig.records().await;
        assert_eq!(read.is_ok(), served, "lost {lost:?}: {read:?}");
        if !served {
            assert_eq!(
                refusals(&rig.log),
                vec![(rig.group, RecoveryRefusal::ChainUnread)]
            );
        }
    }
    // Factor 2: the follower lost its store after the arming, the holder vouches.
    let rig = armed_at_one("owner", &["owner", "f1"], true);
    rig.holds("owner", 1, &["a", "b"]);
    rig.stamped_for("owner", &["owner", "f1"]);
    rig.lost("f1", 2);
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
}

/// A touch waits for a member that may still turn out to stand from before the
/// arming. Of four members this node's copy vouches and two lost their stores after
/// the arming: two copies have to stand, so everything turns on the fourth, whose
/// answer to the fence is out. The touch waits for it, and serves when it has
/// answered with a copy that stands, though it has no stamp.
#[tokio::test(start_paused = true)]
async fn a_touch_waits_for_a_member_that_may_stand_from_before_the_arming() {
    let all = ["owner", "f1", "f2", "f3"];
    let rig = Arc::new(armed_at_one("owner", &all, true));
    rig.holds("owner", 1, &["a", "b"]);
    rig.stamped_for("owner", &all);
    rig.lost("f1", 2);
    rig.lost("f2", 2);
    rig.holds("f3", 1, &["a", "b"]);
    rig.followers["f3"].hold.send(true).unwrap();
    let touch = {
        let rig = rig.clone();
        tokio::spawn(async move { rig.records().await })
    };
    let read = facts_read(&rig.key);
    let reads = |node: &str| rig.sent(node).iter().filter(|f| **f == read).count();
    rig.until(|| reads("f1") == 1 && reads("f2") == 1).await;
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
    assert!(
        !touch.is_finished(),
        "it did not wait for the fourth member"
    );
    rig.followers["f3"].hold.send(false).unwrap();
    assert_eq!(touch.await.unwrap().unwrap(), ["a", "b"]);
}

/// A truncation the vouching copy missed is honoured. The vouching copy holds 1 to
/// 5. The two others, which do not vouch, were acknowledged for a truncation up to 7
/// and hold 8 to 10. With every copy's mark taken, 8 to 10 are served, 1 to 5 are not,
/// and the key goes on at 11.
#[tokio::test(start_paused = true)]
async fn a_truncation_the_vouching_copy_missed_is_honoured() {
    let rig = armed_at_one("f1", &["f1", "f2", "f3"], true);
    rig.holds("f1", 1, &["a", "b", "c", "d", "e"]);
    rig.stamped_for("f1", &["f1", "f2", "f3"]);
    for member in ["f2", "f3"] {
        rig.mark(member, 1, 7);
        rig.puts(member, 1, &[(8, "h"), (9, "i"), (10, "j")]);
    }
    assert_eq!(rig.place(&["owner", "f1"]), 3);
    assert_eq!(rig.records().await.unwrap(), ["h", "i", "j"]);
    assert_eq!(rig.log.append(&rig.key, b"k".to_vec()).await.unwrap(), 11);
}

/// A key's start that two copies counted is honoured though neither vouches. They
/// hold a mark at 1024 and a record at 1025: the key was removed and begun again at
/// a counted start. The vouching copy holds a mark at 4 and a cleared record at 5,
/// from the life before. The record at 1025 is served, and the cleared one is not.
#[tokio::test(start_paused = true)]
async fn a_start_counted_by_two_copies_that_do_not_vouch_is_honoured() {
    let rig = armed_at_one("f1", &["f1", "f2", "f3"], true);
    rig.mark("f1", 1, 4);
    rig.puts("f1", 1, &[(5, "cleared")]);
    rig.stamped_for("f1", &["f1", "f2", "f3"]);
    for member in ["f2", "f3"] {
        rig.mark(member, 1, 1024);
        rig.puts(member, 1, &[(1025, "new")]);
    }
    assert_eq!(rig.place(&["owner", "f1"]), 3);
    assert_eq!(rig.records().await.unwrap(), ["new"]);
}

/// A drained queue the vouching copy never held goes on above the holder's mark. The
/// holder does not vouch, and holds a mark at 10 and nothing else; the follower
/// vouches and holds no row of the key. The next append is 11, and a restart of the
/// holder still serves it.
#[tokio::test(start_paused = true)]
async fn a_drained_queue_the_vouching_copy_never_held_goes_on_above_the_holders_mark() {
    let rig = armed_at_one("owner", &["owner", "f1"], false);
    rig.mark("owner", 1, 10);
    rig.stamped_for("f1", &["owner", "f1"]);
    assert_eq!(rig.records().await.unwrap(), Vec::<String>::new());
    assert_eq!(rig.log.append(&rig.key, b"k".to_vec()).await.unwrap(), 11);
    let restarted = rig.store(true);
    let served = restarted.read(&rig.key, 0, 100).await.unwrap();
    let offsets: Vec<u64> = served.iter().map(|e| e.offset).collect();
    assert_eq!(offsets, [11]);
}

/// A rig whose group ran unarmed under `f1` at epoch 1, was armed over
/// `[f1, f2, f3]`, which mints epoch 2, and whose two first members hold "a" and "b"
/// from before the arming, each with a caught-up stamp for that set.
fn armed_over_three() -> Rig {
    let group = Rig::armed().group;
    let mut state = LeaseMap::new();
    state.apply(&LeaseRequest::Assign {
        group,
        node: id("f1"),
    });
    let all = ["owner", "f1", "f2", "f3"];
    state.apply(&LeaseRequest::Arm {
        at: 1,
        names: all.iter().map(|n| (id(n), (*n).to_owned())).collect(),
        sets: vec![(group, vec![id("f1"), id("f2"), id("f3")])],
    });
    let rig = Rig::start(Setup {
        state,
        ..Setup::armed()
    });
    for member in ["f1", "f2"] {
        rig.holds(member, 1, &["a", "b"]);
        rig.stamped_for(member, &["f1", "f2", "f3"]);
    }
    rig
}

/// A copy that was filled at the first agreed epoch does not count for the entry from
/// before the arming, stamped again or not: its store was lost after the arming, and
/// the stamp it has since says nothing of what the unarmed epochs wrote. Here it is
/// one of the two members that answer, and the entry is not read.
#[tokio::test(start_paused = true)]
async fn a_copy_filled_at_the_first_agreed_epoch_does_not_count_for_the_entry_from_before() {
    // A member.
    for (lost, served) in [(false, true), (true, false)] {
        let rig = armed_over_three();
        if lost {
            rig.lost("f2", 2);
            rig.stamped_for("f2", &["f1", "f2", "f3"]);
        }
        assert_eq!(rig.place(&["owner", "f1"]), 3);
        rig.set_silent("f3", true);
        let read = rig.records().await;
        assert_eq!(read.is_ok(), served, "lost {lost}: {read:?}");
        if !served {
            assert_eq!(
                refusals(&rig.log),
                vec![(rig.group, RecoveryRefusal::ChainUnread)]
            );
        }
    }
    // This node's own copy, as a member of that set.
    for (start, served) in [(0, true), (1, true), (2, false)] {
        let group = Rig::armed().group;
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::Assign {
            group,
            node: id("f1"),
        });
        let all = ["owner", "f1", "f2", "f3"];
        state.apply(&LeaseRequest::Arm {
            at: 1,
            names: all.iter().map(|n| (id(n), (*n).to_owned())).collect(),
            sets: vec![(group, vec![id("f1"), id("owner"), id("f2")])],
        });
        let rig = Rig::start(Setup {
            state,
            own_start: start,
            ..Setup::armed()
        });
        for member in ["f1", "owner"] {
            rig.holds(member, 1, &["a", "b"]);
            rig.stamped_for(member, &["f1", "owner", "f2"]);
        }
        assert_eq!(rig.place(&["owner", "f1"]), 3);
        rig.set_silent("f2", true);
        let read = rig.records().await;
        assert_eq!(read.is_ok(), served, "own start {start}: {read:?}");
    }
}

/// The entry from before the arming can be the only one on the chain: the group was
/// armed under this node and its set has not changed since. The first agreed epoch
/// is then this log's own, and a copy has to stand from before it. One that was
/// filled at it, this node's or a member's, lost its store after the arming.
#[tokio::test(start_paused = true)]
async fn alone_on_the_chain_the_entry_from_before_asks_for_a_start_below_the_logs_epoch() {
    for (own_start, member_lost, served) in [
        (0, false, true),
        (1, false, true),
        (2, false, false),
        (1, true, false),
    ] {
        let group = Rig::armed().group;
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::Assign {
            group,
            node: id("owner"),
        });
        let all = ["owner", "f1", "f2", "f3"];
        state.apply(&LeaseRequest::Arm {
            at: 1,
            names: all.iter().map(|n| (id(n), (*n).to_owned())).collect(),
            sets: vec![(group, vec![id("owner"), id("f1"), id("f2")])],
        });
        let rig = Rig::start(Setup {
            state,
            own_start,
            ..Setup::armed()
        });
        assert_eq!(rig.epoch(), 2, "the arming mints the first agreed epoch");
        for member in ["owner", "f1"] {
            rig.holds(member, 1, &["a", "b"]);
            rig.stamped_for(member, &["owner", "f1", "f2"]);
        }
        if member_lost {
            rig.lost("f1", 2);
            rig.stamped_for("f1", &["owner", "f1", "f2"]);
        }
        rig.set_silent("f2", true);
        let read = rig.records().await;
        let case = format!("own start {own_start}, member lost {member_lost}");
        assert_eq!(read.is_ok(), served, "{case}: {read:?}");
        if !served {
            assert_eq!(
                refusals(&rig.log),
                vec![(rig.group, RecoveryRefusal::ChainUnread)],
                "{case}"
            );
        }
    }
}

/// The entry from before the arming asks for a caught-up stamp that covers its set:
/// a stamp for another set and the empty stamp do not count, and a stamp for a wider
/// set does. A copy with no stamp at all says the same as one with the empty stamp.
#[tokio::test(start_paused = true)]
async fn the_entry_from_before_the_arming_asks_for_a_stamp_that_covers_its_set() {
    let stamps: [(&[&str], bool); 4] = [
        (&["f1", "f2", "f3"], true),
        (&["owner", "f1", "f2", "f3"], true),
        (&["f2", "f3"], false),
        (&[], false),
    ];
    for (stamp, served) in stamps {
        let rig = armed_over_three();
        rig.stamped_for("f2", stamp);
        assert_eq!(rig.place(&["owner", "f1"]), 3);
        rig.set_silent("f3", true);
        let read = rig.records().await;
        assert_eq!(read.is_ok(), served, "stamped for {stamp:?}: {read:?}");
        if !served {
            assert_eq!(
                refusals(&rig.log),
                vec![(rig.group, RecoveryRefusal::ChainUnread)]
            );
        }
    }
}

/// For the entry from before the arming a copy is one vote, and it has to be gap-free
/// as that vote was: a copy with a hole does not make up the majority, this node's
/// own or a member's.
#[tokio::test(start_paused = true)]
async fn a_copy_with_a_hole_is_no_vote_for_the_entry_from_before_the_arming() {
    for (whole, served) in [(true, true), (false, false)] {
        let group = Rig::armed().group;
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::Assign {
            group,
            node: id("f1"),
        });
        let all = ["owner", "f1", "f2", "f3"];
        state.apply(&LeaseRequest::Arm {
            at: 1,
            names: all.iter().map(|n| (id(n), (*n).to_owned())).collect(),
            sets: vec![(group, vec![id("f1"), id("owner"), id("f2")])],
        });
        let rig = Rig::start(Setup {
            state,
            ..Setup::armed()
        });
        rig.holds("f1", 1, &["a", "b"]);
        for member in ["f1", "owner"] {
            rig.stamped_for(member, &["f1", "owner", "f2"]);
        }
        if whole {
            rig.holds("owner", 1, &["a", "b"]);
        } else {
            // This node joined the set in mid-history: it holds the second record only.
            let second = ReplOp::Append {
                key: rig.key.clone(),
                offset: 2,
                seq: 2,
                record: b"b".to_vec(),
            };
            assert!(rig.own.lock().unwrap().apply(1, &second));
        }
        assert_eq!(rig.place(&["owner", "f1"]), 3);
        rig.set_silent("f2", true);
        let read = rig.records().await;
        assert_eq!(read.is_ok(), served, "own copy whole {whole}: {read:?}");
    }
    // The same for a member: its gap comes with its read, beside its facts.
    let rig = armed_over_three();
    rig.lost("f2", 0);
    rig.stamped_for("f2", &["f1", "f2", "f3"]);
    for (offset, record) in [(1, "a"), (3, "c")] {
        let op = ReplOp::Append {
            key: rig.key.clone(),
            offset,
            seq: offset,
            record: record.as_bytes().to_vec(),
        };
        assert!(rig.followers["f2"].copy.lock().unwrap().apply(1, &op));
    }
    assert_eq!(rig.place(&["owner", "f1"]), 3);
    rig.set_silent("f3", true);
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    assert_eq!(
        refusals(&rig.log),
        vec![(rig.group, RecoveryRefusal::ChainUnread)]
    );
}

/// A holder that restarts at its epoch finds its own copy fenced at that epoch
/// already: an earlier life of it may have acknowledged there, and it reads its own
/// epoch too. Its own copy is enough when it stands from before the epoch, with a
/// stamp or without one. A holder that lost its store has a copy that was filled at
/// the epoch and holds nothing of it. Stamped again or not, that copy reads nothing:
/// every other member of the set has to answer, or the key is refused.
#[tokio::test(start_paused = true)]
async fn a_holder_that_lost_its_store_reads_its_own_epoch_from_every_other_member() {
    for (lost, stamped, all_others_answer, served) in [
        (false, true, false, true),
        (false, false, false, true),
        (true, true, true, true),
        (true, true, false, false),
        (true, false, false, false),
    ] {
        let rig = Rig::start(Setup {
            stamped,
            ..Setup::armed()
        });
        let epoch = rig.place(&["owner", "f1", "f2"]);
        // The earlier life: the group's first lease, and an append at it. It read
        // nothing of its own epoch: its copy was not fenced there yet.
        assert_eq!(rig.log.append(&rig.key, b"a".to_vec()).await.unwrap(), 1);
        assert_eq!(rig.own.lock().unwrap().fence_for_key(&rig.key), epoch);
        if lost {
            // The store in its place got its fences when the lease stood at this
            // epoch, and the sweep may have stamped it since.
            rig.lost("owner", epoch);
            if stamped {
                rig.stamped_for("owner", &["owner", "f1", "f2"]);
            }
        }
        let fenced_before = rig.sent("f1").len();

        let restarted = rig.store(true);
        rig.set_silent("f1", !all_others_answer);
        let read = restarted.read(&rig.key, 0, 100).await;
        let case = format!("lost {lost}, stamped {stamped}, all others answer {all_others_answer}");
        if served {
            assert_eq!(read.unwrap().len(), 1, "{case}");
        } else {
            assert!(matches!(read, Err(ReplError::NoQuorum)), "{case}");
            assert_eq!(
                refusals(&restarted),
                vec![(rig.group, RecoveryRefusal::OwnEpochUnread)]
            );
        }
        // With a copy that vouches, the holder fences no member before it reads.
        let after = rig.sent("f1")[fenced_before..].to_vec();
        let asked = after.contains(&rig.fence_frame(epoch));
        assert_eq!(asked, lost, "{case}: {after:?}");
    }
}

/// A takeover that is refused writes nothing for the key: no copy holds an entry or
/// a mark for it from the new epoch, and the members were sent the fence and nothing
/// else. The next touch tries again, and serves once the old set answers.
#[tokio::test(start_paused = true)]
async fn a_refused_takeover_writes_nothing_for_the_key_and_is_tried_again() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    rig.set_silent("f1", true);
    rig.set_silent("f2", true);
    assert!(matches!(
        rig.log.append(&rig.key, b"c".to_vec()).await,
        Err(ReplError::NoQuorum)
    ));
    assert_eq!(rig.own.lock().unwrap().epoch_entries(&rig.key), []);
    assert_eq!(
        rig.sent("f3"),
        Vec::<String>::new(),
        "the new member was sent something"
    );
    for old in ["f1", "f2"] {
        assert_eq!(rig.sent(old), [rig.fence_frame(epoch)]);
    }
    rig.set_silent("f1", false);
    // A member that did not answer is left alone for a moment.
    tokio::time::sleep(super::super::takeover::FENCE_RETRY).await;
    assert_eq!(rig.log.append(&rig.key, b"c".to_vec()).await.unwrap(), 3);
    assert_eq!(rig.records().await.unwrap(), ["a", "b", "c"]);
}

/// An answer to the fence that comes after a touch stopped waiting for it is kept:
/// the next key's touch finds the member fenced and does not ask it again.
#[tokio::test(start_paused = true)]
async fn an_answer_that_came_after_the_wait_ended_is_kept() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    // The old holder answers at once, which is enough; the other member is slow.
    rig.followers["f2"].hold.send(true).unwrap();
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    rig.followers["f2"].hold.send(false).unwrap();
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        rig.followers["f2"]
            .copy
            .lock()
            .unwrap()
            .fence_for_key(&rig.key),
        epoch
    );
    // Another key of the group: the old holder does not vouch for it, so the other
    // member is needed, and it is read without being fenced a second time.
    rig.set_hollow("f1");
    let other = rig.other_key();
    assert_eq!(rig.log.read(&other, 0, 10).await.unwrap().len(), 0);
    let fences = rig
        .sent("f2")
        .iter()
        .filter(|frame| **frame == rig.fence_frame(epoch))
        .count();
    assert_eq!(fences, 1, "{:?}", rig.sent("f2"));
    assert!(rig.sent("f2").contains(&facts_read(&other)));
}

/// A member that did not answer the fence, and was given up after a touch had stopped
/// waiting for it, is asked again by the next touch: that touch takes the answers
/// that are in before it decides whom to ask.
#[tokio::test(start_paused = true)]
async fn a_member_given_up_after_the_wait_ended_is_asked_again() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    // The old holder answers, which is enough; the other old member says nothing.
    rig.set_silent("f2", true);
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    // The link gives the silent member up, after the touch is over, and the member
    // is left alone for a moment.
    tokio::time::sleep(Duration::from_secs(2)).await;
    rig.set_silent("f2", false);

    // Another key of the group, for which the old holder does not vouch: the other
    // member is needed, it is asked again, and this touch is served by it.
    rig.set_hollow("f1");
    let other = rig.other_key();
    assert_eq!(rig.log.read(&other, 0, 10).await.unwrap().len(), 0);
    let fence = rig.fence_frame(epoch);
    let fences = rig.sent("f2").iter().filter(|f| **f == fence).count();
    assert_eq!(fences, 2, "{:?}", rig.sent("f2"));
}

/// What this node's own copy was fenced at before this log fenced it is kept for the
/// log's life. Read again at a later touch it would be this log's own epoch, and
/// every key would then need every other member of the present set as well.
#[tokio::test(start_paused = true)]
async fn the_own_fence_as_first_found_is_kept_for_the_logs_life() {
    // The own copy vouches for nothing: were its fence read again, the keys would
    // need the new member, which is not there for them.
    let rig = Rig::start(Setup {
        own_start: LOST,
        ..Setup::armed()
    });
    let epoch = rig.taken_from_f1();
    rig.set_silent("f1", true);
    rig.set_silent("f2", true);
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    // The refused touch has fenced the own copy at this log's epoch.
    assert_eq!(rig.own.lock().unwrap().fence_for_key(&rig.key), epoch);

    rig.set_silent("f1", false);
    // The new member vouches for nothing, and is not asked to.
    rig.set_hollow("f3");
    tokio::time::sleep(super::super::takeover::FENCE_RETRY).await;
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    assert_eq!(
        rig.log.read(&rig.other_key(), 0, 10).await.unwrap().len(),
        0
    );
    let fence = rig.fence_frame(epoch);
    assert!(
        !rig.sent("f3").contains(&fence),
        "the new member was fenced and read"
    );
}

/// A store that lost its rows has no fence, and is given one from the lease state
/// before it opens (ADR 0094 D5). A touch that comes before that is refused and keeps
/// nothing of what it found. The touch after it finds the copy fenced at this node's
/// own epoch, reads that epoch from every other member, and serves what the earlier
/// life acknowledged.
#[tokio::test(start_paused = true)]
async fn a_store_that_lost_its_rows_reads_its_own_epoch_once_it_has_its_fences() {
    let rig = Rig::start(Setup {
        stamped: false,
        filled: false,
        ..Setup::armed()
    });
    let epoch = rig.place(&["owner", "f1", "f2"]);
    // What the earlier life acknowledged is on the two others. This copy is new.
    rig.holds("f1", epoch, &["a", "b"]);
    rig.holds("f2", epoch, &["a", "b"]);
    // Behind its barrier the store takes no write.
    rig.own_refuses.store(true, Ordering::SeqCst);
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    assert_eq!(
        refusals(&rig.log),
        vec![(rig.group, RecoveryRefusal::OwnCopyUnfilled)]
    );
    for follower in FOLLOWERS {
        assert_eq!(
            rig.sent(follower),
            Vec::<String>::new(),
            "{follower} was sent a frame"
        );
    }

    // The lease state is current: the copy gets its fences, the group's at the epoch
    // of the lease this node holds, and the store opens.
    assert!(rig.own.lock().unwrap().fill_fences(|_| epoch));
    rig.own_refuses.store(false, Ordering::SeqCst);
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    assert_eq!(rig.log.append(&rig.key, b"c".to_vec()).await.unwrap(), 3);
}

/// A takeover goes on above every tag of its epoch on any copy it read, also a copy it
/// does not merge. Here the holder restarts with a copy that does not vouch and
/// holds an attempt no follower took. The followers are merged; the next append has
/// to replace that attempt on the holder's own copy, which a tag below it would not.
#[tokio::test(start_paused = true)]
async fn a_takeover_goes_on_above_every_tag_it_read() {
    let rig = Rig::start(Setup {
        own_start: LOST,
        ..Setup::armed()
    });
    let epoch = rig.place(&["owner", "f1", "f2"]);
    let write = |offset, seq, record: &str| ReplOp::Append {
        key: rig.key.clone(),
        offset,
        seq,
        record: record.as_bytes().to_vec(),
    };
    for node in ["owner", "f1", "f2"] {
        rig.holds(node, epoch, &["a"]);
    }
    assert!(rig.own.lock().unwrap().apply(epoch, &write(2, 9, "x")));

    let restarted = rig.store(true);
    assert_eq!(restarted.append(&rig.key, b"b".to_vec()).await.unwrap(), 2);
    for node in ["owner", "f1", "f2"] {
        let held = rig.held(node);
        let top = held.last().expect("the copy holds the key");
        assert_eq!((top.0, top.2.as_str()), (2, "b"), "{node} holds {held:?}");
        assert!(top.1 > (epoch, 9), "{node} holds {held:?}");
    }
}

/// A takeover that is tried again numbers its re-commit above what its first try
/// wrote. The two tries can merge different copies, which differ where the old epoch
/// acknowledged nothing. Numbered alike, the second try's record would stand under
/// the first try's tag: on a copy that took only the first try, beside another record.
#[tokio::test(start_paused = true)]
async fn a_takeover_tried_again_numbers_above_its_first_try() {
    let rig = Rig::armed();
    assert_eq!(rig.place(&["f1", "f2"]), 1);
    // Two records were acknowledged. At offset 3 the old holder made two attempts
    // that were not: the later one is on its own copy, the earlier on the other.
    let attempt = |seq, record: &str| ReplOp::Append {
        key: rig.key.clone(),
        offset: 3,
        seq,
        record: record.as_bytes().to_vec(),
    };
    for (member, seq, record) in [("f1", 4, "y"), ("f2", 3, "x")] {
        rig.holds(member, 1, &["a", "b"]);
        let mut copy = rig.followers[member].copy.lock().unwrap();
        assert!(copy.apply(1, &attempt(seq, record)));
    }
    let epoch = rig.place(&["owner", "f2", "f3"]);

    // The first try reads the old holder. Its re-commit reaches this node's copy and
    // one new member, whose answers are lost; the other member takes nothing.
    rig.set_silent("f2", true);
    rig.set_mute("f3", true);
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    assert_eq!(rig.held("f3").last().map(|e| e.2.as_str()), Some("y"));

    // The second try, a moment later: the old holder is gone, and the other old
    // member is read.
    rig.set_silent("f1", true);
    rig.set_silent("f2", false);
    rig.set_silent("f3", true);
    tokio::time::sleep(super::super::takeover::FENCE_RETRY).await;
    assert_eq!(rig.records().await.unwrap(), ["a", "b", "x"]);

    // No two copies hold different records under one tag.
    let mut under: BTreeMap<(u64, (Epoch, u64)), String> = BTreeMap::new();
    for node in ["owner", "f2", "f3"] {
        for (offset, tag, record) in rig.held(node) {
            let first = under.entry((offset, tag)).or_insert_with(|| record.clone());
            assert_eq!(*first, record, "offset {offset} under {tag:?} on {node}");
        }
    }
    assert!(under.keys().any(|(_, tag)| *tag > (epoch, 3)));
}

/// A key's first touch that has nothing to read still finds what this log's own
/// earlier try at the key left on this node's copy, and goes on above it. Here the
/// first try read the old holder and re-committed; that reached this node's copy
/// and one member, and no quorum. Then the group was sealed. Numbered from 1 again,
/// the key's next records would stand under the tags of that try: on the member
/// that took only the try, beside other records, and a later merge keeps the first
/// it meets.
#[tokio::test(start_paused = true)]
async fn a_first_touch_after_a_failed_try_and_a_seal_numbers_above_that_try() {
    let rig = Rig::armed();
    assert_eq!(rig.place(&["f1", "f2"]), 1);
    rig.holds("f1", 1, &["m1", "m2", "m3"]);
    let epoch = rig.place(&["owner", "f2", "f3"]);

    // The first try: the old holder is read, the re-commit reaches this node's copy
    // and one new member whose answers are lost, and the other member takes nothing.
    rig.set_silent("f2", true);
    rig.set_mute("f3", true);
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    let tags = |node: &str| -> Vec<(Epoch, u64)> { rig.held(node).iter().map(|e| e.1).collect() };
    assert_eq!(tags("owner"), [(epoch, 1), (epoch, 2), (epoch, 3)]);
    assert_eq!(rig.held("f3").last().map(|e| e.2.as_str()), Some("m3"));

    // The group is sealed, and the member that took the try is gone.
    rig.apply(&LeaseRequest::Seal {
        seals: vec![(rig.group, epoch)],
    });
    rig.set_silent("f2", false);
    rig.set_silent("f3", true);
    for (offset, record) in (4..).zip(["p1", "p2", "p3"]) {
        let appended = rig.log.append(&rig.key, record.as_bytes().to_vec()).await;
        assert_eq!(appended.unwrap(), offset, "{record}");
    }
    let all = ["m1", "m2", "m3", "p1", "p2", "p3"];
    assert_eq!(rig.records().await.unwrap(), all);

    // No two copies hold different records under one tag.
    let mut under: BTreeMap<(u64, (Epoch, u64)), String> = BTreeMap::new();
    for node in ["owner", "f2", "f3"] {
        for (offset, tag, record) in rig.held(node) {
            let first = under.entry((offset, tag)).or_insert_with(|| record.clone());
            assert_eq!(*first, record, "offset {offset} under {tag:?} on {node}");
        }
    }
    assert!(
        tags("owner").iter().all(|tag| *tag > (epoch, 3)),
        "{:?}",
        tags("owner")
    );
}

/// The same with the record of a carry in place of the seal: a first touch that
/// reads no earlier set because of the record still finds this log's own earlier try
/// on this node's copy, and numbers the key on above it. The earlier set is silent
/// by then, so the try is all there is to read.
#[tokio::test(start_paused = true)]
async fn a_try_before_the_record_is_not_numbered_over() {
    let rig = Rig::armed();
    assert_eq!(rig.place(&["f1", "f2"]), 1);
    rig.holds("f1", 1, &["m1", "m2", "m3"]);
    let epoch = rig.place(&["owner", "f2", "f3"]);
    rig.set_silent("f2", true);
    rig.set_mute("f3", true);
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    let tags = |node: &str| -> Vec<(Epoch, u64)> { rig.held(node).iter().map(|e| e.1).collect() };
    assert_eq!(tags("owner"), [(epoch, 1), (epoch, 2), (epoch, 3)]);

    rig.plants_record("owner", epoch, epoch);
    rig.set_silent("f1", true);
    rig.set_silent("f2", false);
    rig.set_silent("f3", true);
    for (offset, record) in (4..).zip(["p1", "p2", "p3"]) {
        let appended = rig.log.append(&rig.key, record.as_bytes().to_vec()).await;
        assert_eq!(appended.unwrap(), offset, "{record}");
    }
    let all = ["m1", "m2", "m3", "p1", "p2", "p3"];
    assert_eq!(rig.records().await.unwrap(), all);
    assert!(
        tags("owner").iter().all(|tag| *tag > (epoch, 3)),
        "{:?}",
        tags("owner")
    );
}

/// An earlier try that put only the top of its re-commit on this node's own copy
/// left the top of the key and not the key: a re-commit goes onto the copy one entry
/// after the other, from the top down, and stops where the copy refuses a write. With
/// nothing left to read the rest from, the key is refused. Served from its top it
/// would have lost what lay below, and nobody would have seen it go.
#[tokio::test(start_paused = true)]
async fn the_top_of_an_earlier_try_alone_is_not_taken_for_the_key() {
    let rig = Rig::armed();
    assert_eq!(rig.place(&["f1", "f2"]), 1);
    let epoch = rig.place(&["owner", "f2", "f3"]);
    // Another key's touch has fenced this node's copy for the log.
    assert_eq!(
        rig.log.read(&rig.other_key(), 0, 10).await.unwrap().len(),
        0
    );
    // Of a re-commit of three entries the copy took the third and no more.
    let top = ReplOp::Append {
        key: rig.key.clone(),
        offset: 3,
        seq: 3,
        record: b"c".to_vec(),
    };
    assert!(rig.own.lock().unwrap().apply(epoch, &top));
    rig.apply(&LeaseRequest::Seal {
        seals: vec![(rig.group, epoch)],
    });
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    assert_eq!(
        refusals(&rig.log),
        vec![(rig.group, RecoveryRefusal::OwnEpochUnread)]
    );
    // With the first as well there is a hole in it: still not the key, and refused
    // for the same reason.
    let lower = |offset, record: &str| ReplOp::Append {
        key: rig.key.clone(),
        offset,
        seq: offset,
        record: record.as_bytes().to_vec(),
    };
    assert!(rig.own.lock().unwrap().apply(epoch, &lower(1, "a")));
    rig.log.refusals_warned.lock().unwrap().clear();
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    assert_eq!(
        refusals(&rig.log),
        vec![(rig.group, RecoveryRefusal::OwnEpochUnread)]
    );
    // The whole of it, from above the mark, is taken.
    assert!(rig.own.lock().unwrap().apply(epoch, &lower(2, "b")));
    assert_eq!(rig.records().await.unwrap(), ["a", "b", "c"]);
}

/// The chain a touch reads is the one of its own grant. After a seal, which says
/// every key of the earlier epochs is carried, the next key's first touch reads no
/// earlier set.
#[tokio::test(start_paused = true)]
async fn a_seal_shortens_what_the_next_key_reads() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    let other = rig.other_key();
    // Before the seal another key needs the old set as well.
    rig.set_silent("f1", true);
    rig.set_silent("f2", true);
    assert!(matches!(
        rig.log.read(&other, 0, 10).await,
        Err(ReplError::NoQuorum)
    ));
    rig.apply(&LeaseRequest::Seal {
        seals: vec![(rig.group, epoch)],
    });
    assert_eq!(rig.log.read(&other, 0, 10).await.unwrap().len(), 0);
}

/// A witness gives what it took at its entry's epoch or later. What it holds from
/// before is from an earlier time it was named, and what became of those entries
/// since is not on it: here the key was removed while the node was named nowhere,
/// and its rows of the first epoch are the only ones any copy holds.
#[tokio::test(start_paused = true)]
async fn what_a_witness_holds_from_before_its_entry_is_not_merged() {
    let rig = Rig::armed();
    assert_eq!(rig.place(&["f1", "f2"]), 1);
    rig.holds("f1", 1, &["removed since", "also"]);
    // The group goes on without the node, and the key is removed there.
    assert_eq!(rig.place(&["f2", "f3"]), 2);
    // The node is named again, the earlier epochs are sealed, and the group moves on.
    assert_eq!(rig.place(&["f1", "f3"]), 3);
    rig.apply(&LeaseRequest::Seal {
        seals: vec![(rig.group, 3)],
    });
    assert_eq!(rig.place(&["owner", "f3"]), 4);
    // The holder of the one earlier epoch is its witness.
    rig.set_hollow("f3");
    assert_eq!(rig.records().await.unwrap(), Vec::<String>::new());
    assert_eq!(rig.log.append(&rig.key, b"new".to_vec()).await.unwrap(), 1);
    assert_eq!(rig.records().await.unwrap(), ["new"]);
}

/// A node that is the witness of two epochs gives what it took from the earlier of
/// them on. Here the second epoch's holder had re-committed the key's last entry and
/// no more when it was lost: the entries below it carry the first epoch's tags, and
/// the key is whole only with them.
#[tokio::test(start_paused = true)]
async fn a_recommit_that_stopped_half_way_still_merges_whole() {
    let rig = Rig::armed();
    assert_eq!(rig.place(&["f1", "f2"]), 1);
    rig.holds("f1", 1, &["a", "b", "c"]);
    rig.holds("f2", 1, &["a", "b", "c"]);
    assert_eq!(rig.place(&["f2", "f1"]), 2);
    // From the top down: the last entry got the second epoch's tag, on both.
    let last = ReplOp::Append {
        key: rig.key.clone(),
        offset: 3,
        seq: 1,
        record: b"c".to_vec(),
    };
    for node in ["f1", "f2"] {
        assert!(rig.followers[node].copy.lock().unwrap().apply(2, &last));
    }
    assert_eq!(rig.place(&["owner", "f3"]), 3);
    // The second epoch's holder is gone: the other member is the witness of both.
    rig.set_silent("f2", true);
    assert_eq!(rig.records().await.unwrap(), ["a", "b", "c"]);
}

/// A key's first touch that has nothing to read goes on above the mark this node's
/// own copy holds for it. A queue that was read to its end is a mark and no entry;
/// numbered from 1 again, its next record would sit below that mark on every copy
/// that holds it, and a later read would not find it.
#[tokio::test(start_paused = true)]
async fn a_first_touch_after_a_seal_goes_on_above_its_own_mark() {
    let rig = Rig::armed();
    // As a member of the first epoch this node took the queue's mark.
    assert_eq!(rig.place(&["f1", "owner"]), 1);
    let mark = ReplOp::Truncate {
        key: rig.key.clone(),
        up_to: 5,
    };
    assert!(rig.own.lock().unwrap().apply(1, &mark));
    assert_eq!(rig.place(&["owner", "f3"]), 2);
    rig.apply(&LeaseRequest::Seal {
        seals: vec![(rig.group, 2)],
    });
    // Nothing is read: no member is sent a read, and none of the first epoch a fence.
    assert_eq!(rig.log.append(&rig.key, b"next".to_vec()).await.unwrap(), 6);
    assert_eq!(rig.sent("f1"), Vec::<String>::new());
    assert_eq!(rig.held("owner"), [(6, (2, 1), "next".to_owned())]);
    assert_eq!(
        rig.followers["f3"].copy.lock().unwrap().watermark(&rig.key),
        5
    );

    // The next holder's takeover serves it.
    assert_eq!(rig.place(&["owner", "f1"]), 3);
    assert_eq!(rig.records().await.unwrap(), ["next"]);
}

/// With nothing to read, an entry on this node's own copy is not taken either: no
/// epoch of the group's chain vouches for it. Only the mark is, which can do no more
/// than move the key's offsets up.
#[tokio::test(start_paused = true)]
async fn an_entry_on_the_own_copy_is_not_read_when_nothing_is_required() {
    let rig = Rig::armed();
    assert_eq!(rig.place(&["f1", "owner"]), 1);
    rig.holds("owner", 1, &["left over"]);
    assert_eq!(rig.place(&["owner", "f3"]), 2);
    rig.apply(&LeaseRequest::Seal {
        seals: vec![(rig.group, 2)],
    });
    assert_eq!(rig.records().await.unwrap(), Vec::<String>::new());
}

/// What the fence is for. Once the taker has asked an old member, that member takes
/// no write of the old epoch, and that is so before the taker has written anything of
/// its own to it. The old holder, cut off from the taker and still reaching that
/// member, is then acknowledged for nothing the taker did not read.
#[tokio::test(start_paused = true)]
async fn an_old_member_takes_no_old_write_once_the_taker_has_read_it() {
    let rig = Arc::new(Rig::armed());
    let epoch = rig.taken_from_f1();
    // The old holder is cut off from this node. The new member is slow, so the
    // takeover has read and has not re-committed.
    rig.set_silent("f1", true);
    rig.followers["f3"].hold.send(true).unwrap();
    let touch = {
        let rig = rig.clone();
        tokio::spawn(async move { rig.records().await })
    };
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
    assert!(!touch.is_finished());
    let read = facts_read(&rig.key);
    assert_eq!(rig.sent("f2"), [rig.fence_frame(epoch), read]);
    // The old holder's next record reaches the member, and is refused.
    let late = ReplOp::Append {
        key: rig.key.clone(),
        offset: 3,
        seq: 3,
        record: b"late".to_vec(),
    };
    let took = rig.followers["f2"].copy.lock().unwrap().apply(1, &late);
    assert!(
        !took,
        "an old member took a write of the old epoch after it was read"
    );
    rig.followers["f3"].hold.send(false).unwrap();
    assert_eq!(touch.await.unwrap().unwrap(), ["a", "b"]);
}

/// Under an agreed set an append that this node's own copy did not take is not
/// acknowledged, and no follower is sent it. So the holder's copy holds every record
/// that was acknowledged, and no follower holds an attempt it does not: a restart,
/// which reads the holder's own copy alone, serves exactly what was acknowledged.
#[tokio::test(start_paused = true)]
async fn an_append_the_holders_copy_did_not_take_is_not_acknowledged() {
    let rig = Rig::armed();
    let epoch = rig.place(&["owner", "f1", "f2"]);
    assert_eq!(rig.log.append(&rig.key, b"a".to_vec()).await.unwrap(), 1);
    let before = (rig.sent("f1"), rig.sent("f2"));

    rig.own_refuses.store(true, Ordering::SeqCst);
    let refused = rig.log.append(&rig.key, b"b".to_vec()).await;
    assert!(matches!(refused, Err(ReplError::NoQuorum)), "{refused:?}");
    assert_eq!(
        (rig.sent("f1"), rig.sent("f2")),
        before,
        "a follower was sent it"
    );

    rig.own_refuses.store(false, Ordering::SeqCst);
    assert_eq!(rig.log.append(&rig.key, b"c".to_vec()).await.unwrap(), 2);
    let restarted = rig.store(true);
    let served = restarted.read(&rig.key, 0, 100).await.unwrap();
    let records: Vec<&[u8]> = served.iter().map(|e| e.record.as_slice()).collect();
    assert_eq!(records, [b"a".as_slice(), b"c".as_slice()]);
    // It read its own epoch from its own copy, and fenced no member for it.
    let fence = rig.fence_frame(epoch);
    assert!(!rig.sent("f1").contains(&fence) && !rig.sent("f2").contains(&fence));
}

/// A write of the log that a set change replaced, which this node's own copy refuses
/// because the new epoch has fenced it, is not counted and reaches no follower. The
/// old members would have taken it: the holder reads its own copy alone and has not
/// fenced them.
#[tokio::test(start_paused = true)]
async fn a_write_of_the_replaced_log_after_the_new_fence_reaches_nobody() {
    use mqtt_storage::repl::ReplicatedLog;
    let rig = Rig::armed();
    rig.place(&["owner", "f1", "f2"]);
    assert_eq!(rig.log.append(&rig.key, b"a".to_vec()).await.unwrap(), 1);
    let (_, _, old) = rig.entry();

    // The set changes under the same holder, and another key is touched at the new
    // epoch: the own copy is fenced there, and no old member is asked.
    let epoch = rig.place(&["owner", "f3"]);
    assert_eq!(
        rig.log.read(&rig.other_key(), 0, 10).await.unwrap().len(),
        0
    );
    assert_eq!(rig.own.lock().unwrap().fence_for_key(&rig.key), epoch);
    let before = (rig.sent("f1"), rig.sent("f2"));
    assert!(!before.0.contains(&rig.fence_frame(epoch)));

    // A durable truncation that was on its way through the old log.
    let late = old.truncate_durable(&rig.key, 1).await;
    assert!(matches!(late, Err(ReplError::NoQuorum)), "{late:?}");
    assert_eq!(
        (rig.sent("f1"), rig.sent("f2")),
        before,
        "an old member was sent it"
    );
}

/// The link of a real node gives a member up after seconds, not at once.
fn slow_links() -> Setup {
    Setup {
        gives_up: Duration::from_secs(5),
        ..Setup::armed()
    }
}

/// Many keys of one group touched at once wait for a member that does not answer
/// together, once, and not one after the other. And for a moment after it was given up
/// the member is not asked again: the touches in between are refused at once.
#[tokio::test(start_paused = true)]
async fn the_keys_of_a_group_wait_for_a_silent_member_once() {
    let rig = Arc::new(Rig::start(slow_links()));
    let epoch = rig.taken_from_f1();
    rig.set_silent("f1", true);
    rig.set_silent("f2", true);
    let keys: Vec<String> = (0..100_000)
        .map(|i| format!("q/many-{i}"))
        .filter(|key| super::super::group_of_key(key) == rig.group)
        .take(10)
        .collect();
    let started = tokio::time::Instant::now();
    let mut touches = tokio::task::JoinSet::new();
    for key in keys {
        let rig = rig.clone();
        touches.spawn(async move { rig.log.read(&key, 0, 10).await });
    }
    while let Some(touch) = touches.join_next().await {
        assert!(matches!(touch.unwrap(), Err(ReplError::NoQuorum)));
    }
    let waited = started.elapsed();
    assert!(
        waited < Duration::from_secs(6),
        "ten keys waited {waited:?} between them"
    );
    assert_eq!((rig.fences("f1", epoch), rig.fences("f2", epoch)), (1, 1));

    // Straight after: refused at once, and nobody is asked.
    let started = tokio::time::Instant::now();
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!((rig.fences("f1", epoch), rig.fences("f2", epoch)), (1, 1));

    // A moment later the members are asked again, and answer.
    tokio::time::sleep(super::super::takeover::FENCE_RETRY).await;
    rig.set_silent("f1", false);
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    assert_eq!(rig.fences("f1", epoch), 2);
}

/// A member whose link is up and that refuses the fence at once, having taken a later
/// epoch, is sent the fence twice a second and not once a touch: a hundred touches in
/// a row cost it one frame, and each of them is refused without a wait. Half a second
/// is the lease group's heartbeat: a member that refused because its lease state was
/// a moment behind takes the fence one heartbeat later, and is not kept waiting a
/// whole second for it.
#[tokio::test(start_paused = true)]
async fn a_member_that_refuses_at_once_is_asked_again_after_half_a_second() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    // Both old members have taken a later epoch for the group.
    let later = ReplOp::Truncate {
        key: super::super::floor_key(rig.group).to_string(),
        up_to: 0,
    };
    for old in ["f1", "f2"] {
        assert!(rig.copy_of(old).lock().unwrap().apply(epoch + 1, &later));
    }
    let started = tokio::time::Instant::now();
    for _ in 0..100 {
        assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    }
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!((rig.fences("f1", epoch), rig.fences("f2", epoch)), (1, 1));

    // Touches every tenth of a second for two seconds: asked at 0, and again by the
    // first touch half a second after each refusal, the one at two seconds included.
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    }
    assert_eq!(started.elapsed(), Duration::from_secs(2));
    assert_eq!((rig.fences("f1", epoch), rig.fences("f2", epoch)), (5, 5));
}

/// A member that was slow to say no, one the link gave up after seconds, is left
/// alone for a whole second: it does not answer, and half a second later it would
/// cost the touch that asks it the same wait again.
#[tokio::test(start_paused = true)]
async fn a_member_that_was_slow_to_refuse_is_left_alone_for_a_second() {
    let rig = Rig::start(slow_links());
    let epoch = rig.taken_from_f1();
    rig.set_silent("f1", true);
    rig.set_silent("f2", true);
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    assert_eq!((rig.fences("f1", epoch), rig.fences("f2", epoch)), (1, 1));

    // Half a second later: refused at once, and nobody is asked.
    tokio::time::sleep(super::super::takeover::REFUSED_RETRY).await;
    let started = tokio::time::Instant::now();
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!((rig.fences("f1", epoch), rig.fences("f2", epoch)), (1, 1));

    // After the whole second the member is asked again.
    let rest = (super::super::takeover::FENCE_RETRY)
        .checked_sub(super::super::takeover::REFUSED_RETRY)
        .expect("the pause after a slow no is the longer one");
    tokio::time::sleep(rest).await;
    rig.set_silent("f1", false);
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    assert_eq!(rig.fences("f1", epoch), 2);
}

/// A touch keeps the read it holds from a member when another key's touch has to
/// fence that member again, and waits for that fence like for any answer that can
/// still decide it. The member is not read again for the key.
///
/// Here the first touch has read the old holder and waits for a member of the next
/// set. A second key's touch gets no read from the old holder, which is therefore
/// fenced again before it is read again; a third touch sends that fence. The answer
/// the first touch waited for comes while the fence is out.
#[tokio::test(start_paused = true)]
async fn a_touch_that_waited_for_another_keys_renewed_fence_counts_the_read_it_holds() {
    let rig = Arc::new(Rig::armed());
    assert_eq!(rig.place(&["f1", "f2"]), 1);
    rig.holds("f1", 1, &["a", "b"]);
    rig.holds("f2", 1, &["a", "b"]);
    assert_eq!(rig.place(&["f2", "f3"]), 2);
    rig.holds("f2", 2, &["a", "b"]);
    rig.holds("f3", 2, &["a", "b"]);
    let epoch = rig.place(&["owner", "f3"]);
    // The member of both earlier sets does not vouch: the first set is read from its
    // holder, the second from its other member, whose answer to the fence is held.
    rig.set_hollow("f2");
    rig.followers["f3"].hold.send(true).unwrap();
    let started = tokio::time::Instant::now();
    let first = {
        let rig = rig.clone();
        tokio::spawn(async move { rig.records().await })
    };
    let read = facts_read(&rig.key);
    let reads = |node: &str| rig.sent(node).iter().filter(|f| **f == read).count();
    rig.until(|| reads("f1") == 1 && reads("f2") == 1).await;
    assert_eq!((reads("f1"), reads("f2"), reads("f3")), (1, 1, 0));

    // Another key: the old holder has no link and gives it no read.
    let other = rig.other_key();
    rig.unlink("f1");
    let refused = rig.log.read(&other, 0, 10).await;
    assert!(matches!(refused, Err(ReplError::NoQuorum)), "{refused:?}");
    // Its link is back, and the other key's next touch fences it again. That answer
    // is held too.
    rig.relink("f1");
    rig.followers["f1"].hold.send(true).unwrap();
    let third = {
        let (rig, other) = (rig.clone(), other.clone());
        tokio::spawn(async move { rig.log.read(&other, 0, 10).await })
    };
    rig.until(|| rig.fences("f1", epoch) == 2).await;
    assert_eq!(rig.fences("f1", epoch), 2);

    // What the first touch waited for comes in while the old holder's fence is out.
    rig.followers["f3"].hold.send(false).unwrap();
    // On a paused clock a sleep ends only once no task can run any further: every
    // touch has then seen that answer.
    let moment = Duration::from_millis(1);
    tokio::time::sleep(moment).await;
    assert!(!first.is_finished(), "the touch did not wait for the fence");
    rig.followers["f1"].hold.send(false).unwrap();
    assert_eq!(first.await.unwrap().unwrap(), ["a", "b"]);
    assert_eq!(third.await.unwrap().unwrap().len(), 0);
    // The key was read from the old holder once, before its second fence.
    assert_eq!(reads("f1"), 1);
    assert_eq!(started.elapsed(), moment);
}

/// A read counts only while its member is fenced. A touch holds the first holder's
/// read and waits for the second holder's fence. Another key's touch gets no read
/// from the first holder, which is therefore no longer taken as fenced, and has no
/// link to be fenced again over. The second holder then answers; its copy stands
/// from the first epoch, so it vouches for the second entry and not for the first.
/// The read the first touch holds would complete the chain, and does not count:
/// whatever stopped the other read may have been the member starting anew.
#[tokio::test(start_paused = true)]
async fn a_read_from_a_member_that_is_no_longer_fenced_does_not_count() {
    let rig = Arc::new(Rig::armed());
    assert_eq!(rig.place(&["f1", "f2"]), 1);
    rig.holds("f1", 1, &["a", "b"]);
    // The other member lost its store at that epoch, and held the group at the next.
    rig.lost("f2", 1);
    assert_eq!(rig.place(&["f2", "f3"]), 2);
    rig.holds("f2", 2, &["a", "b"]);
    rig.holds("f3", 2, &["a", "b"]);
    rig.place(&["owner", "f3"]);
    // The third member does not vouch, and the second holder's answer is held: the
    // touch reads the first holder and the third member, and waits for the second.
    rig.set_hollow("f3");
    rig.followers["f2"].hold.send(true).unwrap();
    let first = {
        let rig = rig.clone();
        tokio::spawn(async move { rig.records().await })
    };
    let read = facts_read(&rig.key);
    let reads = |node: &str| rig.sent(node).iter().filter(|f| **f == read).count();
    rig.until(|| reads("f1") == 1 && reads("f3") == 1).await;

    // Another key: the first holder has no link and gives it no read.
    rig.unlink("f1");
    let other = rig.other_key();
    let second = {
        let (rig, other) = (rig.clone(), other.clone());
        tokio::spawn(async move { rig.log.read(&other, 0, 10).await })
    };
    let read_other = facts_read(&other);
    rig.until(|| rig.sent("f3").contains(&read_other)).await;
    tokio::time::sleep(Duration::from_millis(1)).await;

    // The second holder answers. Both touches read it. The first holds a read of
    // each entry's witness, one of them from a member that is no longer fenced.
    rig.followers["f2"].hold.send(false).unwrap();
    let served = first.await.unwrap();
    assert!(matches!(served, Err(ReplError::NoQuorum)), "{served:?}");
    let refused = second.await.unwrap();
    assert!(matches!(refused, Err(ReplError::NoQuorum)), "{refused:?}");
    assert_eq!((reads("f1"), reads("f2")), (1, 1));

    // Fenced again over its link, the first holder is read again, and the key served.
    rig.relink("f1");
    tokio::time::sleep(super::super::takeover::FENCE_RETRY).await;
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
}

/// For the entry from before the arming a member has answered only while it is
/// fenced. One copy of three vouches, so the entry is read from all three once each
/// has answered. A touch holds the reads of two and waits for the third's fence.
/// Another key's touch gets no read from one of the two, which is therefore no longer
/// taken as fenced. When the third answers, the read the first touch holds of that
/// member is not an answer, and the touch is refused.
#[tokio::test(start_paused = true)]
async fn a_member_that_is_no_longer_fenced_has_not_answered_for_the_entry_from_before() {
    let rig = Arc::new(armed_at_one("f1", &["f1", "f2", "f3"], true));
    for member in ["f1", "f2", "f3"] {
        rig.holds(member, 1, &["a", "b"]);
    }
    rig.stamped_for("f2", &["f1", "f2", "f3"]);
    // The new set leaves the first member out: what is read is written to this
    // node and the second member, whatever becomes of the first.
    assert_eq!(rig.place(&["owner", "f2"]), 3);
    rig.followers["f3"].hold.send(true).unwrap();
    let first = {
        let rig = rig.clone();
        tokio::spawn(async move { rig.records().await })
    };
    let read = facts_read(&rig.key);
    let reads = |node: &str| rig.sent(node).iter().filter(|f| **f == read).count();
    rig.until(|| reads("f1") == 1 && reads("f2") == 1).await;

    // Another key: the first member has no link and gives it no read.
    rig.unlink("f1");
    let other = rig.other_key();
    let second = {
        let (rig, other) = (rig.clone(), other.clone());
        tokio::spawn(async move { rig.log.read(&other, 0, 10).await })
    };
    let read_other = facts_read(&other);
    rig.until(|| rig.sent("f2").contains(&read_other)).await;
    tokio::time::sleep(Duration::from_millis(1)).await;

    // The third member answers, and is read. The first touch now holds a read of
    // every member, one of them from a member that is no longer fenced.
    rig.followers["f3"].hold.send(false).unwrap();
    let served = first.await.unwrap();
    assert!(matches!(served, Err(ReplError::NoQuorum)), "{served:?}");
    let refused = second.await.unwrap();
    assert!(matches!(refused, Err(ReplError::NoQuorum)), "{refused:?}");
    assert_eq!((reads("f1"), reads("f3")), (1, 1));
    assert_eq!(
        refusals(&rig.log),
        vec![(rig.group, RecoveryRefusal::ChainUnread)]
    );

    // Fenced again over its link, the member is read again, and the key served.
    rig.relink("f1");
    tokio::time::sleep(super::super::takeover::FENCE_RETRY).await;
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
}

/// A member with no link says so at once, and is asked again by the very next touch:
/// when the link is back nothing has to pass first.
#[tokio::test(start_paused = true)]
async fn a_member_with_no_link_is_asked_again_at_once() {
    let rig = Rig::start(slow_links());
    rig.taken_from_f1();
    rig.unlink("f1");
    rig.unlink("f2");
    let started = tokio::time::Instant::now();
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    rig.relink("f1");
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    assert_eq!(started.elapsed(), Duration::ZERO);
}

/// A touch that cannot be served is refused when that is certain, and does not wait
/// for an answer that cannot change it. Here one earlier epoch's members have no
/// link, and the holder of another does not answer.
#[tokio::test(start_paused = true)]
async fn a_touch_that_cannot_be_served_does_not_wait_for_what_cannot_help() {
    let rig = Rig::start(slow_links());
    assert_eq!(rig.place(&["f1", "f2"]), 1);
    assert_eq!(rig.place(&["f3", "f2"]), 2);
    let epoch = rig.place(&["owner", "f3"]);
    rig.unlink("f1");
    rig.unlink("f2");
    rig.set_silent("f3", true);
    let started = tokio::time::Instant::now();
    assert!(matches!(rig.records().await, Err(ReplError::NoQuorum)));
    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "it waited for the silent holder"
    );
    assert_eq!(rig.fences("f3", epoch), 1);
}

/// A member that is not needed is not waited for. Of four, the old holder answers and
/// does not vouch; this node's own copy and one more member are the two of three
/// others that read the epoch; the last one does not answer.
#[tokio::test(start_paused = true)]
async fn a_member_that_is_not_needed_is_not_waited_for() {
    let rig = Rig::start(slow_links());
    assert_eq!(rig.place(&["f1", "f2", "f3", "owner"]), 1);
    for member in ["f1", "f2", "f3", "owner"] {
        rig.holds(member, 1, &["a", "b"]);
    }
    rig.place(&["owner", "f2"]);
    rig.set_hollow("f1");
    rig.set_silent("f3", true);
    let started = tokio::time::Instant::now();
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "it waited for the silent member"
    );
}

/// A read that is not needed is not waited for. Both old members took the fence at an
/// earlier key. At the next key one of them takes the read and does not answer; the
/// old holder's copy is the witness, and the key is served when it has answered.
#[tokio::test(start_paused = true)]
async fn a_read_that_is_not_needed_is_not_waited_for() {
    let rig = Rig::start(slow_links());
    let epoch = rig.taken_from_f1();
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    let fenced = |member: &str| {
        rig.followers[member]
            .copy
            .lock()
            .unwrap()
            .fence_for_key(&rig.key)
    };
    assert_eq!((fenced("f1"), fenced("f2")), (epoch, epoch));

    rig.set_silent("f2", true);
    let started = tokio::time::Instant::now();
    assert_eq!(
        rig.log.read(&rig.other_key(), 0, 10).await.unwrap().len(),
        0
    );
    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "it waited for a read it did not need"
    );
}

/// A member that took the fence and then gives no read is fenced again before it is
/// read again: whatever stopped the read may have been the member starting anew.
#[tokio::test(start_paused = true)]
async fn a_fenced_member_that_gives_no_read_is_fenced_again() {
    let rig = Rig::armed();
    let epoch = rig.taken_from_f1();
    rig.set_silent("f2", true);
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    assert_eq!(rig.fences("f1", epoch), 1);

    // Another key: the old holder takes the read and does not answer it.
    let other = rig.other_key();
    rig.set_silent("f1", true);
    assert!(matches!(
        rig.log.read(&other, 0, 10).await,
        Err(ReplError::NoQuorum)
    ));
    assert_eq!(rig.fences("f1", epoch), 1, "it was fenced, and only read");
    rig.set_silent("f1", false);
    assert_eq!(rig.log.read(&other, 0, 10).await.unwrap().len(), 0);
    assert_eq!(rig.fences("f1", epoch), 2);
}

/// A fenced member whose read the link gave up after seconds is left alone for a
/// second, like one that was slow to refuse the fence: the touches in between are
/// refused at once and send it nothing. Then it is fenced again, and read.
#[tokio::test(start_paused = true)]
async fn a_fenced_member_that_was_slow_to_give_no_read_is_left_alone_for_a_second() {
    let rig = Rig::start(slow_links());
    let epoch = rig.taken_from_f1();
    // The other old member answers and does not vouch: only the old holder reads.
    rig.set_hollow("f2");
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    assert_eq!(rig.fences("f1", epoch), 1);

    // Another key: the old holder takes the read and does not answer it.
    let other = rig.other_key();
    rig.set_silent("f1", true);
    let started = tokio::time::Instant::now();
    let refused = rig.log.read(&other, 0, 10).await;
    assert!(matches!(refused, Err(ReplError::NoQuorum)), "{refused:?}");
    assert!(
        started.elapsed() >= Duration::from_secs(5),
        "it was not waited for"
    );
    let sent = rig.sent("f1").len();

    // It answers again. Straight after it is still left alone.
    rig.set_silent("f1", false);
    let started = tokio::time::Instant::now();
    let refused = rig.log.read(&other, 0, 10).await;
    assert!(matches!(refused, Err(ReplError::NoQuorum)), "{refused:?}");
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(rig.sent("f1").len(), sent, "it was sent something");

    // A second later it is fenced again and read.
    tokio::time::sleep(super::super::takeover::FENCE_RETRY).await;
    assert_eq!(rig.log.read(&other, 0, 10).await.unwrap().len(), 0);
    assert_eq!(rig.fences("f1", epoch), 2);
}

/// A removal reaches the members of the group's earlier sets, which are no followers
/// of its log. They hold the key until the group is carried and sealed, and the next
/// takeover would read it back from them. A node that is in an earlier set and in the
/// present one is sent it once.
#[tokio::test(start_paused = true)]
async fn a_removal_reaches_the_members_of_earlier_sets() {
    let rig = Rig::armed();
    assert_eq!(rig.place(&["f1", "f2"]), 1);
    rig.holds("f1", 1, &["a", "b"]);
    rig.holds("f2", 1, &["a", "b"]);
    let epoch = rig.place(&["owner", "f2"]);
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    rig.log.remove(&rig.key).await.unwrap();
    // The earlier member is sent it from a task of its own.
    rig.until(|| rig.removals("f1") == 1 && rig.held("f1").is_empty())
        .await;
    // The member of the earlier set alone is sent the removal. The member of the
    // present set, which is in the earlier one too, is sent the mark the removal
    // keeps while the chain is not sealed, and no removal, which would take the mark
    // away again.
    let frame = |op: ReplOp| format!("{epoch} {op:?}");
    let removal = frame(ReplOp::Remove {
        key: rig.key.clone(),
    });
    let mark = frame(ReplOp::Truncate {
        key: rig.key.clone(),
        up_to: 2,
    });
    let sent = |member: &str, frame: &String| {
        let all = rig.sent(member);
        all.iter().filter(|f| *f == frame).count()
    };
    assert_eq!((sent("f1", &removal), sent("f1", &mark)), (1, 0));
    assert_eq!((sent("f2", &removal), sent("f2", &mark)), (0, 1));
    for member in ["f1", "f2"] {
        assert_eq!(rig.held(member), [], "{member} still holds the key");
    }
    assert_eq!(rig.copy_of("f2").lock().unwrap().watermark(&rig.key), 2);
    // After a seal no earlier set is left: nobody outside the set is sent a removal.
    // A key this log has not let go is removed as before, which keeps no mark. The
    // key it has let go keeps one this time too.
    let other = rig.other_key();
    assert_eq!(rig.log.append(&other, b"x".to_vec()).await.unwrap(), 1);
    assert_eq!(rig.log.append(&rig.key, b"c".to_vec()).await.unwrap(), 3);
    rig.apply(&LeaseRequest::Seal {
        seals: vec![(rig.group, epoch)],
    });
    let before = rig.sent("f1").len();
    rig.log.remove(&other).await.unwrap();
    rig.log.remove(&rig.key).await.unwrap();
    // The member of the present set has both when the removals return; a task for
    // the earlier one, had there been one, has had its turns by then too.
    let plain = frame(ReplOp::Remove { key: other });
    assert_eq!((sent("f2", &plain), rig.removals("f2")), (1, 1));
    assert_eq!(rig.copy_of("f2").lock().unwrap().watermark(&rig.key), 3);
    // More turns than a task needs: a removal to the earlier member would have gone.
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(rig.sent("f1").len(), before);
}

/// What `node`'s copy holds of the rig's key: its mark, and its entries by offset.
fn mark_and_records(rig: &Rig, node: &str) -> (u64, Vec<(u64, String)>) {
    let mark = rig.copy_of(node).lock().unwrap().watermark(&rig.key);
    let held = rig.held(node);
    (
        mark,
        held.into_iter()
            .map(|(at, _, record)| (at, record))
            .collect(),
    )
}

/// A key removed and created again before the seal keeps what its next life
/// acknowledges. The key was a queue drained up to 9, and a member of the earlier set
/// misses the removal: it keeps the old life, its mark included. A next life that
/// began at 1 again lay below that mark, and the takeover that read the member dropped
/// it and served the removed life. The removal keeps a mark where the key ended, and
/// the next life is numbered above it.
#[tokio::test(start_paused = true)]
async fn a_key_removed_and_created_again_before_the_seal_keeps_what_it_then_acknowledges() {
    let rig = Rig::armed();
    assert_eq!(rig.place(&["f1", "f2"]), 1);
    for member in ["f1", "f2"] {
        rig.mark(member, 1, 9);
        rig.puts(member, 1, &[(10, "a"), (11, "b")]);
    }
    rig.place(&["owner", "f3"]);
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    rig.set_silent("f1", true);
    rig.log.remove(&rig.key).await.unwrap();
    rig.until(|| rig.removals("f2") == 1).await;
    assert_eq!(rig.removals("f2"), 1, "the earlier member that answers");
    // The key's next life, acknowledged by this node and f3.
    let c = rig.log.append(&rig.key, b"c".to_vec()).await.unwrap();
    let d = rig.log.append(&rig.key, b"d".to_vec()).await.unwrap();
    assert_eq!((c, d), (12, 13), "above everything the key reached");
    rig.set_silent("f1", false);
    // The next takeover reads the earlier set again, f1 with its mark among it.
    rig.place(&["owner", "f2"]);
    assert_eq!(rig.records().await.unwrap(), ["c", "d"]);
}

/// At factor 2 the follower holds the removal's mark before the key's next life is
/// acknowledged. It missed the removal; had the next life been given offsets all the
/// same, it would hold the old life with the new one written over its start, and as
/// the next holder serve that. So the key is given no offset while the mark is on
/// this node alone, and the first append that finds the follower puts the mark there
/// first.
#[tokio::test(start_paused = true)]
async fn a_follower_that_missed_the_removals_mark_holds_it_before_the_next_life_is_acknowledged() {
    let rig = Rig::armed();
    rig.taken_from_f1();
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    rig.set_silent("f3", true);
    rig.log.remove(&rig.key).await.unwrap();
    assert_eq!(rig.records().await.unwrap(), Vec::<String>::new());
    let refused = rig.log.append(&rig.key, b"c".to_vec()).await;
    assert!(matches!(refused, Err(ReplError::NoQuorum)));
    assert_eq!(mark_and_records(&rig, "owner"), (2, vec![]), "no offset");
    assert_eq!(mark_and_records(&rig, "f3").0, 0, "it missed the mark");

    rig.set_silent("f3", false);
    assert_eq!(rig.log.append(&rig.key, b"c".to_vec()).await.unwrap(), 3);
    for node in ["owner", "f3"] {
        let held = mark_and_records(&rig, node);
        assert_eq!(held, (2, vec![(3, "c".to_owned())]), "{node}");
    }
}

/// The mark is the key's committed top, also where an attempt failed above it and is
/// on the holder's copy, and also while no write quorum holds the mark. Above the top
/// it would hide what the next holder acknowledges: that holder numbers on from what
/// it reads, which is the top. The attempt is left where it is, and the key's next
/// life writes over it.
#[tokio::test(start_paused = true)]
async fn a_removals_mark_is_the_committed_top_and_the_next_life_writes_over_a_failed_attempt() {
    let rig = Rig::armed();
    rig.taken_from_f1();
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    rig.set_silent("f3", true);
    let failed = rig.log.append(&rig.key, b"x".to_vec()).await;
    assert!(matches!(failed, Err(ReplError::NoQuorum)));
    assert_eq!(rig.held("owner").len(), 3, "the attempt is on the copy");
    rig.log.remove(&rig.key).await.unwrap();
    let left = mark_and_records(&rig, "owner");
    assert_eq!(
        left,
        (2, vec![(3, "x".to_owned())]),
        "the mark, not counted"
    );

    rig.set_silent("f3", false);
    assert_eq!(rig.log.append(&rig.key, b"c".to_vec()).await.unwrap(), 3);
    for node in ["owner", "f3"] {
        let held = mark_and_records(&rig, node);
        assert_eq!(held, (2, vec![(3, "c".to_owned())]), "{node}");
    }
    assert_eq!(rig.records().await.unwrap(), ["c"]);
}

/// The removal to the members of earlier sets goes by the lease the log was found
/// under, the one the mark was chosen by. A set change that lands while the removal
/// is under way names a member of the log's own set as an earlier one; sent the
/// removal then, it would lose the mark it was just sent.
#[tokio::test(start_paused = true)]
async fn a_set_change_during_a_removal_takes_the_mark_from_nobody() {
    let rig = Arc::new(Rig::armed());
    rig.taken_from_f1();
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    // The removal waits for this node's own copy, and the set changes meanwhile.
    rig.own_hold.send(true).unwrap();
    let removal = {
        let rig = rig.clone();
        tokio::spawn(async move { rig.log.remove(&rig.key).await })
    };
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    rig.place(&["owner", "f1"]);
    rig.own_hold.send(false).unwrap();
    removal.await.unwrap().unwrap();
    rig.until(|| rig.removals("f1") == 1 && rig.removals("f2") == 1)
        .await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(rig.removals("f3"), 0, "sent the mark, and then the removal");
    assert_eq!(mark_and_records(&rig, "f3"), (2, vec![]));
}

/// A log that is replaced while it counts a removal's mark is not the one to count on.
/// The record it did not take goes to the group's present log, and is refused only by
/// a log that is still the group's.
#[tokio::test(start_paused = true)]
async fn a_log_replaced_while_it_counts_a_mark_hands_the_record_on() {
    use crate::cluster_log::Refused;
    let rig = Rig::armed();
    rig.taken_from_f1();
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    rig.set_silent("f3", true);
    rig.log.remove(&rig.key).await.unwrap();
    let log = rig.log.log_for_key(&rig.key, false).await.unwrap();
    let refused = || Refused::StartNotCounted(b"c".to_vec());
    let open = super::super::taken_back(&log, &rig.key, refused()).await;
    assert!(matches!(open, Err(ReplError::NoQuorum)));
    log.close();
    let closed = super::super::taken_back(&log, &rig.key, refused()).await;
    assert_eq!(closed.unwrap(), b"c");
}

/// A holder that restarts with a mark it had not counted counts it at its first
/// touch: its own copy holds the mark, and the takeover re-commits it to a write
/// quorum before the key is given an offset. The process needs no memory of the
/// removal.
#[tokio::test(start_paused = true)]
async fn a_restarted_holder_counts_the_mark_at_its_first_touch() {
    let rig = Rig::armed();
    rig.taken_from_f1();
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    rig.set_silent("f3", true);
    rig.log.remove(&rig.key).await.unwrap();
    rig.set_silent("f3", false);
    assert_eq!(mark_and_records(&rig, "f3").0, 0, "it missed the mark");

    let restarted = rig.store(true);
    let c = restarted.append(&rig.key, b"c".to_vec()).await.unwrap();
    assert_eq!(c, 3);
    let held = mark_and_records(&rig, "f3");
    assert_eq!(held, (2, vec![(3, "c".to_owned())]));
}

/// The epoch a position is stored with never falls: a retained write's token and an
/// export's take the lease's epoch, and a change of the holder's own set raises it.
/// The lease state has always done so; this pins it for the two readers.
#[tokio::test(start_paused = true)]
async fn a_token_taken_after_a_set_change_under_one_holder_is_above_one_taken_before() {
    let rig = Rig::armed();
    rig.place(&["owner", "f1"]);
    let before = rig.log.epoch_for(&rig.key).await.unwrap();
    rig.place(&["owner", "f2"]);
    let after = rig.log.epoch_for(&rig.key).await.unwrap();
    assert!(after > before, "{after} after {before}");
}

/// A removal does not wait for a member of an earlier set that does not answer: it is
/// sent the removal from a task of its own, and nobody reads its answer.
#[tokio::test(start_paused = true)]
async fn a_removal_does_not_wait_for_an_earlier_member_that_is_gone() {
    let rig = Rig::start(slow_links());
    rig.taken_from_f1();
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);
    rig.set_silent("f1", true);
    rig.set_silent("f2", true);
    let started = tokio::time::Instant::now();
    rig.log.remove(&rig.key).await.unwrap();
    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "it waited for the earlier members"
    );
}

/// No more than a few removals are on their way to one member of an earlier set at
/// once. With that member gone, each lives for the link's timeout, and a clear of many
/// keys would pile them up: the ones that find no place are not sent to it, and are
/// counted. Another earlier member, which answers, is sent every one. When the first
/// have ended, the member that is gone is sent a removal again.
#[tokio::test(start_paused = true)]
async fn removals_to_an_earlier_member_do_not_pile_up() {
    let most = super::super::EARLIER_REMOVALS_AT_ONCE;
    let setup = slow_links();
    let gives_up = setup.gives_up;
    let rig = Rig::start(setup);
    // This node held the group before, so it reads the earlier sets from its own copy.
    assert_eq!(rig.place(&["owner", "f1"]), 1);
    assert_eq!(rig.place(&["owner", "f3"]), 2);
    rig.place(&["owner", "f2"]);
    rig.set_silent("f1", true);
    let keys: Vec<String> = (0..1_000_000)
        .map(|i| format!("q/gone-{i}"))
        .filter(|key| super::super::group_of_key(key) == rig.group)
        .take(most + 20)
        .collect();
    let started = tokio::time::Instant::now();
    for key in &keys {
        rig.log.remove(key).await.unwrap();
    }
    assert_eq!(started.elapsed(), Duration::ZERO);
    rig.until(|| rig.removals("f1") >= most && rig.removals("f3") == keys.len())
        .await;
    // More turns than a task needs: a removal past the limit would have gone out.
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(rig.removals("f1"), most, "the member that is gone");
    assert_eq!(
        rig.removals("f3"),
        keys.len(),
        "the earlier member that answers"
    );
    assert_eq!(rig.removals("f2"), keys.len(), "the present set");
    assert_eq!(rig.log.removals_not_sent(), 20);

    // The link has given the first ones up: there is room again.
    tokio::time::sleep(gives_up + Duration::from_secs(1)).await;
    rig.log.remove(&keys[0]).await.unwrap();
    rig.until(|| rig.removals("f1") > most).await;
    assert_eq!(rig.removals("f1"), most + 1);
    assert_eq!(rig.log.removals_not_sent(), 20);
    // The member that answered has nothing on its way, and no entry is kept for it.
    let kept: Vec<String> = {
        let places = rig.log.earlier_removals.lock().unwrap();
        places.keys().map(|node| node.0.clone()).collect()
    };
    assert_eq!(kept, ["f1"]);
}

/// A set that names a node twice is refused like one that begins with another node:
/// the node would be counted twice. The lease state holds no such set.
#[tokio::test]
async fn a_set_that_names_a_node_twice_is_refused() {
    struct NamedTwice;
    #[async_trait]
    impl LeaseSource for NamedTwice {
        async fn epoch_for(&self, _group: GroupId) -> Result<Epoch, ReplError> {
            Ok(2)
        }

        async fn grant_for(&self, _group: GroupId) -> Result<LeaseGrant, ReplError> {
            Ok(LeaseGrant {
                epoch: 2,
                replication: None,
                agreed: Some(Arc::new(AgreedGrant {
                    set: vec![nid("owner"), nid("f1"), nid("f1")],
                    chain: Vec::new(),
                })),
            })
        }
    }
    let mut p = Placement::new(nid("owner"), DEFAULT_REPLICAS);
    p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
    let (group, client) = owned_group_and_client(&p);
    let key = format!("q/{}", client.0);
    let log = GroupRoutedLog::new(
        nid("owner"),
        Arc::new(RwLock::new(p)),
        Arc::new(PeerReplicaTransport::new()),
        NamedTwice,
        Arc::new(Mutex::new(ReplicaState::new())),
    )
    .with_agreed_sets(true);
    assert!(matches!(
        log.append(&key, b"m".to_vec()).await,
        Err(ReplError::NoQuorum)
    ));
    assert_eq!(refusals(&log), vec![(group, RecoveryRefusal::SetUnusable)]);
    assert!(log.groups.lock().unwrap().is_empty());
}

/// Letting go of a key's last record waits for the members of the group's earlier
/// sets as it waits for the roster: one of them that has not confirmed could hand the
/// record back to a later takeover. After a seal it waits for them no longer.
#[tokio::test(start_paused = true)]
async fn a_retirement_waits_for_the_members_of_earlier_sets() {
    use mqtt_storage::repl::ReplicatedLog;
    let rig = Rig::armed();
    {
        let roster = ["owner", "f3"].into_iter().map(nid).collect();
        rig.placement.write().unwrap().set_durable_roster(roster, 0);
    }
    let epoch = rig.taken_from_f1();
    assert_eq!(rig.records().await.unwrap(), ["a", "b"]);

    // A member of the earlier set, which the roster does not name, does not answer.
    rig.set_silent("f1", true);
    let refused = rig.log.retire(&rig.key, 2).await;
    let Err(ReplError::Backend(why)) = &refused else {
        panic!("the retirement did not wait for the earlier member: {refused:?}");
    };
    assert!(why.contains("f1"), "{why}");
    assert_eq!(
        rig.records().await.unwrap(),
        ["a", "b"],
        "the key was let go"
    );

    // It answers: the retirement goes through.
    rig.set_silent("f1", false);
    assert!(rig.log.retire(&rig.key, 2).await.unwrap());
    assert_eq!(rig.records().await.unwrap(), Vec::<String>::new());

    // After a seal the earlier member is not waited for.
    let last = rig.log.append(&rig.key, b"c".to_vec()).await.unwrap();
    rig.apply(&LeaseRequest::Seal {
        seals: vec![(rig.group, epoch)],
    });
    rig.set_silent("f1", true);
    assert!(rig.log.retire(&rig.key, last).await.unwrap());
}

/// A transport whose deliveries to one node panic, and that hands everything else to
/// the rig's links.
#[derive(Clone)]
struct PanicsFor {
    node: NodeId,
    links: Arc<PeerReplicaTransport>,
    /// How many deliveries to that node were tried.
    tried: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait]
impl ReplicaTransport for PanicsFor {
    async fn deliver(&self, replica: &NodeId, epoch: Epoch, op: &ReplOp) -> bool {
        if *replica == self.node {
            self.tried.fetch_add(1, Ordering::SeqCst);
        }
        assert!(*replica != self.node, "the delivery to {replica:?} fails");
        self.links.deliver(replica, epoch, op).await
    }

    async fn read_replica(
        &self,
        replica: &NodeId,
        key: &str,
    ) -> Option<crate::cluster_log::ReplicaRead> {
        self.links.read_replica(replica, key).await
    }

    async fn read_vouched(
        &self,
        replica: &NodeId,
        key: &str,
    ) -> Option<crate::cluster_log::VouchedRead> {
        self.links.read_vouched(replica, key).await
    }

    async fn list_group(
        &self,
        replica: &NodeId,
        group: GroupId,
    ) -> Option<crate::cluster_log::GroupListing> {
        self.links.list_group(replica, group).await
    }

    fn linked(&self, replica: &NodeId) -> bool {
        self.links.linked(replica)
    }

    fn reads_facts(&self, replica: &NodeId) -> bool {
        self.links.reads_facts(replica)
    }
}

/// A delivery of the fence that ends without an answer counts as a no. The member is
/// not left as one that is being asked, which nobody would ask again and every touch
/// that needs it would wait for: the touch is refused, and the next one is too. It
/// counts as a no over no link, so the next touch asks the member again at once.
#[tokio::test(start_paused = true)]
async fn a_delivery_that_dies_counts_as_a_no() {
    let rig = Rig::armed();
    rig.taken_from_f1();
    rig.set_silent("f2", true);
    let tried = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let store = GroupRoutedLog::new(
        nid("owner"),
        rig.placement.clone(),
        PanicsFor {
            node: nid("f1"),
            links: rig.transport.clone(),
            tried: tried.clone(),
        },
        StateLease {
            state: rig.state.clone(),
            local: id("owner"),
        },
        rig.own.clone(),
    )
    .with_owner_writer(Arc::new(vec![rig.writer.clone()]))
    .with_agreed_sets(true);
    for _ in 0..2 {
        let touch = tokio::time::timeout(Duration::from_mins(1), store.read(&rig.key, 0, 10));
        let refused = touch
            .await
            .expect("the touch waited for an answer that cannot come");
        assert!(matches!(refused, Err(ReplError::NoQuorum)), "{refused:?}");
    }
    assert_eq!(
        tried.load(Ordering::SeqCst),
        2,
        "each touch asked the member"
    );
}

/// What the log this one replaced still has under way gets its wait before the new
/// epoch is fenced, whichever key is touched: an append to one key that is on its
/// way when the set changes is waited for before another key's takeover fences this
/// node's copy and asks the old members. Fenced first, they would refuse it.
#[tokio::test(start_paused = true)]
async fn an_append_under_way_on_the_replaced_log_is_waited_for() {
    // The own copy does not vouch, so the takeover has to fence and ask the old
    // member: the one the append under way is waiting for.
    let rig = Arc::new(Rig::start(Setup {
        own_start: LOST,
        ..Setup::armed()
    }));
    let first = rig.place(&["owner", "f1"]);
    assert_eq!(rig.log.append(&rig.key, b"a".to_vec()).await.unwrap(), 1);
    // An append whose follower does not answer yet: under way.
    rig.followers["f1"].hold.send(true).unwrap();
    let under_way = {
        let rig = rig.clone();
        tokio::spawn(async move { rig.log.append(&rig.key, b"b".to_vec()).await })
    };
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
    assert!(!under_way.is_finished());

    // The set changes under the same holder, and another key of the group is touched.
    let second = rig.place(&["owner", "f2"]);
    let other = rig.other_key();
    let started = tokio::time::Instant::now();
    let touch = {
        let (rig, other) = (rig.clone(), other.clone());
        tokio::spawn(async move { rig.log.read(&other, 0, 10).await })
    };
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
    assert!(!touch.is_finished());
    let fence = rig.own.lock().unwrap().fence_for_key(&other);
    assert_eq!(
        fence, first,
        "the new epoch was fenced while an append was under way"
    );

    rig.followers["f1"].hold.send(false).unwrap();
    assert_eq!(
        under_way.await.unwrap().unwrap(),
        2,
        "the append under way was refused"
    );
    assert_eq!(touch.await.unwrap().unwrap().len(), 0);
    assert_eq!(rig.own.lock().unwrap().fence_for_key(&other), second);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "it waited out its bound"
    );
}
