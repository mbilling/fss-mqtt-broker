//! A second seeded world over five real stores that read agreed replica sets
//! (ADR 0094): several keys of one group, which are acknowledged, drained and removed,
//! a carry and a seal that are steps of their own, and copies that are judged by
//! what the lease state says of their node.
//!
//! The first world ([`schedules`](super::schedules)) holds one key that is only ever
//! appended to, and its holder carries the group right after it served that key, so
//! the carry there takes nothing over. Here a group has three client keys: a queue
//! that is appended to and acknowledged in part, a queue that is drained, and a
//! session key that is removed and written again. A carry finds keys its holder has
//! not touched at its epoch, and the node that reads the carry's record is drawn like
//! any other step.
//!
//! Each seed draws a schedule of steps. A node appends to a key, leaves an append
//! half way, acknowledges part of a key (counted, or the lazy way that waits for
//! nobody), removes it, reads every key, or carries the group. The lease group gives
//! the group to a node over a set, also one no planner would propose; a node applies
//! the lease state as far as the lease group has got; a node reads the copies'
//! records and what that allows is sealed after the next step. A link is cut,
//! stalled after a few frames, or joined, or it keeps its frames and hands them over
//! late and all at once; a node restarts, with its store or, once, without it.
//!
//! Each node reads its own copy of the lease state through the product's own lease
//! source, and applies the lease group's requests as far as the schedule lets it.
//!
//! In two seeds of three a node takes writes as a broker does (ADR 0094 D4, D5): one
//! writer per node decides what is queued for its copy as one batch, the holder's own
//! writes and its peers' together, by what the node's lease state says of the node;
//! a copy that has to be emptied first is emptied by a step of its own, which also
//! runs the pass that finds the copies nothing names; and a store that was lost
//! takes nothing until its node's lease state is current and has given it its
//! fences. In the third seed the copies take whatever their fence lets through and
//! the holder writes its own copy directly, as in the first world. No broker runs
//! agreed sets that way and the product claims nothing for it: those seeds are there
//! because the takeover's own rules then stand alone, without the gate behind them.
//!
//! What a record is held to has three states, not two:
//!
//! - **Acknowledged and not let go.** The holder at the lease state's present epoch
//!   serves it whenever it serves the key.
//! - **Maybe let go.** At or below a truncation that waited for nobody, a removal, or
//!   a counted truncation that answered an error: served or not, either is right. A
//!   mark that reached no write quorum stands on some copies and is honoured by a
//!   takeover that reads one of them.
//! - **Let go.** At or below a truncation that was counted, or a removal the same
//!   store then wrote over at the same lease state (it counts its mark before it
//!   gives the key an offset): never served again.
//!
//! What is checked: no offset of a key is acknowledged twice, across its lives too,
//! since a removal under an unsealed chain keeps a mark and offsets only rise; an
//! acknowledged offset is above the mark the acknowledging node's own copy holds; the
//! present holder serves every record of the first kind and none of the third, of
//! every key, and whatever it serves at an acknowledged offset is the record that
//! was acknowledged there; a node that answers that it carried the group at the
//! present epoch, or that there is nothing to carry, holds every such record and
//! every counted mark on its own copy; when a seal of an epoch takes effect, the
//! copy of the node that held the group at that epoch and a write quorum of that
//! epoch's set hold every such record acknowledged under an earlier epoch, tagged at
//! that epoch or later, which is what a seal says: nothing below it needs to be read
//! again; a copy is emptied only where no epoch the lease state still names its node
//! at is one the copy stood for; and at the end, with every link joined, the holder
//! of every seed serves every key, takes a write to each, and serves that.
//!
//! One seed in five begins before the arming: a group that ran by the earlier rules,
//! with records on a majority of its set, copies with and without a stamp, one with a
//! hole, and a node outside the set whose rows nobody collected, is armed with what
//! it holds. In half of those the copies stand from the lease's epoch, as stores
//! that were opened with these rules on over rows from before; in the other half
//! from 0, as stores that had them on from the first. While the entry from before
//! the arming stands, the node outside the set is held: checked after every step,
//! its copy is as it was. Where that holds the group to the end, because the node is
//! the holder or the other one of a pair, the lease group takes the exit the
//! decision record names, and for no other refusal.
//!
//! What the schedules keep out, because the decision record names each as a limit
//! and a schedule that drew it would lose records by its own doing. A key is removed
//! only while the lease state its node has applied holds an unsealed chain, and only
//! where its log holds something of it: a removal under a sealed chain, or of a key
//! with nothing committed, leaves no mark, and what that costs when a member misses
//! it, or still holds an attempt at a higher number, is such a limit. A set of one
//! is placed only where no store is lost. The node with rows from before the arming
//! is not given the group alone before the first seal. And no store is lost while
//! the entry from before the arming stands, so what a member that lost its rows
//! after the arming may answer is left to the tests of the takeover.
//!
//! What this world cannot show. Its steps run one after the other. Only a write
//! that a link or a late hand-over has queued for a node's writer may be decided
//! inside a later step, under the lease state the node has applied by then, and no
//! schedule aims one at a moment. So no write is placed between a carry's fence and
//! its listing, no log is busy when it is replaced, no two touches of one key
//! overlap, and no client touches a key while a carry is at it. The tests of the
//! store show those. Its copies are in memory: nothing lies between a write's decision and its
//! commit. It has no catch-up sweep, so no stamp is laid after the arming. No node
//! runs by the earlier rules: the holder from before the arming does not go on
//! acknowledging at its old epoch while the arming is on its way to it. And it does
//! not end with a disarming.
//!
//! A store that is lost keeps its node's lease state, though a broker keeps both in
//! one directory. A node whose lease log is gone gets it again from the lease group,
//! which is that group's matter; until it has it the node holds no lease and its
//! store takes nothing. What the store has to stand is a lease state that is behind,
//! and every node here is behind at times.
//!
//! The lease group here does not hold a group back while its old set cannot be read,
//! as a real leader would (D3): the store is what has to refuse.

use super::partition::{Cluster, NAMES};
use super::schedules::Rng;
use super::*;
use crate::cluster_log::{DurableWrite, WriteReply};
use crate::cluster_store::{read_carried, seals_for, Carry, LocalLeaseSource};
use crate::lease_raft::{LeaseMap, LeaseRequest, SetChange};
use crate::lease_store::LeaseStore;
use crate::node_registry::raft_id;
use mqtt_storage::repl::{DurabilityTier, LogEntry, ReplError};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use tokio::sync::oneshot;

/// A node's store, over the product's own lease source: it reads the node's copy of
/// the lease state, and keeps a grant until that state moves.
type Store = GroupRoutedLog<LocalLeaseSource, Arc<PeerReplicaTransport>>;

/// Where a node's writer takes its writes from.
type Writer = Arc<Mutex<mpsc::UnboundedSender<DurableWrite>>>;

/// How long a link waits for an answer: as long as a broker's.
const LINK_TIMEOUT: std::time::Duration = crate::repl_net::DEFAULT_RPC_TIMEOUT;

/// What the gates of a run counted, whom they asked to be emptied, and whose store
/// waits for its lease state.
#[derive(Default)]
struct Tally {
    /// Writes the custody rules refused, by why
    /// ([`Gated::WHY`](crate::cluster_log::Gated::WHY)).
    refused: Mutex<[u64; 5]>,
    /// Writes below the tenure start of their group (D5).
    below_tenure: AtomicU32,
    /// Writes that reached a store that waits for its lease state.
    barred_writes: AtomicU32,
    /// The nodes whose copy a refusal asked to have emptied.
    asked: Mutex<BTreeSet<usize>>,
    /// The nodes whose store was lost and has no fences yet: such a store takes no
    /// write until its node's lease state is current and has given it its fences.
    barred: Mutex<BTreeSet<usize>>,
    /// A task that the world's set does not hold panicked.
    died: AtomicBool,
}

/// Held by a task that the world's set of tasks does not hold: if the task panics,
/// it says so, and the run fails at the next step ([`World::reap`]).
struct Tripwire(Arc<Tally>);

impl Drop for Tripwire {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.died.store(true, Ordering::Release);
        }
    }
}

/// How a node takes a write: as a broker does, by what the node's own copy of the
/// lease state says of the node; or, with the gate off, by its fence alone.
#[derive(Clone)]
struct Gate {
    on: bool,
    node: usize,
    me: u64,
    /// The node's own copy of the lease state.
    leases: LeaseStore,
    copy: Arc<Mutex<ReplicaState>>,
    tally: Arc<Tally>,
    /// The node's writer: a new one after a restart.
    writer: Writer,
}

fn key_of(op: &ReplOp) -> &str {
    match op {
        ReplOp::Append { key, .. } | ReplOp::Truncate { key, .. } | ReplOp::Remove { key } => key,
    }
}

impl Gate {
    /// Decide a batch of writes, as the node's writer does. Whether each was taken.
    fn take(&self, batch: &[(Epoch, ReplOp)]) -> Vec<bool> {
        if !self.on {
            let mut copy = self.copy.lock().unwrap();
            return (batch.iter())
                .map(|(epoch, op)| copy.apply(*epoch, op))
                .collect();
        }
        let count = |n: usize| u32::try_from(n).expect("a batch");
        if self.tally.barred.lock().unwrap().contains(&self.node) {
            let refused = count(batch.len());
            self.tally
                .barred_writes
                .fetch_add(refused, Ordering::SeqCst);
            return vec![false; batch.len()];
        }
        // A write below the tenure start of its group is refused before the batch
        // is put together (D5).
        let admitted: Vec<bool> = (batch.iter())
            .map(|(epoch, op)| {
                let group = crate::placement::group_of_key(key_of(op));
                *epoch >= self.leases.tenure_start(group)
            })
            .collect();
        let below = admitted.iter().filter(|admitted| !**admitted).count();
        self.tally
            .below_tenure
            .fetch_add(count(below), Ordering::SeqCst);
        let ops: Vec<(Epoch, ReplOp)> = (batch.iter().zip(&admitted))
            .filter(|(_, admitted)| **admitted)
            .map(|(write, _)| write.clone())
            .collect();
        let custody = |group: GroupId| self.leases.naming(group, self.me);
        let gated = ReplicaState::apply_batch_gated(&self.copy, 0, &ops, Some(&custody));
        for (sum, refused) in (self.tally.refused.lock().unwrap().iter_mut()).zip(gated.refused) {
            *sum += refused;
        }
        if !gated.empty.is_empty() {
            self.tally.asked.lock().unwrap().insert(self.node);
        }
        let mut taken = gated.accepted.into_iter();
        (admitted.into_iter())
            .map(|admitted| admitted && taken.next().unwrap_or(false))
            .collect()
    }

    /// Hand a write to the node's writer. The answer comes when the writer has
    /// decided it, and never where the writer is gone by then.
    fn enqueue(&self, epoch: Epoch, op: ReplOp) -> oneshot::Receiver<bool> {
        let (answer, taken) = oneshot::channel();
        let queue = self.writer.lock().unwrap();
        let _ = queue.send((epoch, op, WriteReply::Oneshot(answer)));
        taken
    }
}

/// A node's writer, for one life of its store: it decides what is queued for the
/// node's copy as one batch, the node's own writes and its peers' together, as a
/// broker's does.
async fn writer(gate: Gate, mut queued: mpsc::UnboundedReceiver<DurableWrite>) {
    while let Some((epoch, op, reply)) = queued.recv().await {
        let (mut batch, mut replies) = (vec![(epoch, op)], vec![reply]);
        while let Ok((epoch, op, reply)) = queued.try_recv() {
            batch.push((epoch, op));
            replies.push(reply);
        }
        for (reply, taken) in replies.into_iter().zip(gate.take(&batch)) {
            reply.send(taken);
        }
    }
}

/// One direction of a link.
struct Wire {
    /// It takes frames and does nothing with them.
    stalled: AtomicBool,
    /// How many frames it still carries before it stalls.
    budget: AtomicU32,
    /// While it keeps its frames: the writes it has kept, in the order they came.
    kept: Mutex<Option<Vec<(u64, Epoch, ReplOp)>>>,
}

/// What a key is to its clients.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// A queue that is acknowledged in part.
    Queue,
    /// A queue that is acknowledged to its top.
    Drained,
    /// A session's key, which is removed and written again.
    Session,
}

/// A removal that answered: which node, in which life of its store and at which
/// lease state (how many requests it had applied), and the top it removed up to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Removed {
    node: usize,
    life: u64,
    fed: usize,
    top: u64,
}

/// What was acknowledged of a key, and what was let go of it.
struct Key {
    name: String,
    kind: Kind,
    /// Every append that was acknowledged: its offset, its record, and the epoch the
    /// acknowledging node held the group at.
    acked: BTreeMap<u64, (Vec<u8>, Epoch)>,
    /// Up to here the records are let go: none may be served again.
    gone: u64,
    /// Up to here the records may be let go.
    maybe_gone: u64,
    /// The last removal that answered, until the next append to the key.
    removed: Option<Removed>,
}

/// What a run counts, to show that the schedules do what they are meant to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum What {
    /// Appends acknowledged within the schedule.
    Acknowledged,
    /// Appends acknowledged after the heal, one to each key in every seed: counted
    /// apart, so that the floors speak of the schedules.
    WrittenAtTheEnd,
    /// Appends acknowledged on a set of one, where the floor lets one copy do.
    AcknowledgedAlone,
    /// Appends acknowledged where the copies go by their fence alone.
    AcknowledgedUngated,
    Refused,
    /// Appends that were left half way.
    Attempts,
    /// Reads of a key the present holder served.
    Served,
    /// Records the present holder was held to in those reads.
    RecordsServed,
    Moves,
    Seals,
    /// Seals that took effect at an epoch the group had left by then.
    SealsBehind,
    /// Records a seal was held to on the copy of the node that held the group then.
    RecordsSealed,
    /// Records a seal was held to with a copy of the epoch's set lost or emptied
    /// since: the copies still asked do not make a write quorum by themselves, and
    /// the check leans on the one that is gone.
    RecordsSealedShort,
    Restarts,
    StoresLost,
    TruncationsCounted,
    TruncationsLazy,
    Removals,
    /// Removals the same store then wrote over: their mark was counted.
    RemovalsCounted,
    Carried,
    Refilled,
    /// Carries by the present holder that found nothing to do: the group sealed and
    /// its copy whole.
    NothingToCarry,
    CarriesWaiting,
    /// Records a node that carried was held to on its own copy.
    RecordsCarried,
    /// Writes a link handed over late.
    LateWrites,
    /// Appends that reached a node the lease state does not name at their epoch.
    Strays,
    /// Runs that ended held by a node with rows from before an arming, and took the
    /// exit.
    Exits,
    /// Copies that held rows and were emptied.
    CopiesEmptied,
    /// Copies without a row that lost a stamp nothing stood behind any more.
    StampsCleared,
    /// Copies no set names that were kept: their fence is not below the group's
    /// present epoch.
    CopiesKept,
    /// Writes a gate refused: ahead of the node's lease state; below the first epoch
    /// that names the node; an append at an epoch whose set does not name it; onto
    /// rows held until the group's first seal; onto a copy that is emptied first;
    /// below the tenure start.
    GateAhead,
    GateBelowNaming,
    GateNotNamed,
    GateHeld,
    GateEmptiedFirst,
    GateBelowTenure,
    /// Writes that reached a store that waited for its lease state.
    GateBarred,
}

#[derive(Default, Debug)]
struct Counts(BTreeMap<What, usize>);

/// Where a run is: in its schedule, or past it, at the heal. What is written and
/// read from the heal on is in every seed, and is counted apart.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Schedule,
    Healed,
}

impl Counts {
    fn add(&mut self, what: What, n: usize) {
        *self.0.entry(what).or_default() += n;
    }

    fn of(&self, what: What) -> usize {
        self.0.get(&what).copied().unwrap_or(0)
    }

    fn take_in(&mut self, other: &Counts) {
        for (what, n) in &other.0 {
            self.add(*what, *n);
        }
    }
}

struct World {
    seed: u64,
    cluster: Cluster,
    /// Each node's store: replaced at a restart.
    stores: Vec<Store>,
    /// How many stores each node has had.
    lives: Vec<u64>,
    wires: BTreeMap<(usize, usize), Arc<Wire>>,
    keys: Vec<Key>,
    /// Every write passes the gate of the node that takes it.
    gated: bool,
    tally: Arc<Tally>,
    /// Every set is of two nodes: a write needs both, and one is enough to read.
    pairs: bool,
    /// A store may be lost in this run: sets of one are not placed, and no second
    /// store is lost. Either would lose what was acknowledged, by the operator's
    /// choice of a set that could not afford it.
    may_lose_a_store: bool,
    /// The nodes whose store was lost.
    lost: BTreeSet<usize>,
    counts: Counts,
    appends: u64,
    /// The lease state as the lease group has committed it.
    state: LeaseMap,
    /// Every request the lease group committed, in order.
    requests: Vec<LeaseRequest>,
    /// Each node's own copy of the lease state.
    leases: Vec<LeaseStore>,
    /// How many of the requests each node has applied.
    fed: Vec<usize>,
    /// Where each node's writer takes its writes from.
    writers: Vec<Writer>,
    /// Each node's writer, where writes are gated.
    writing: Vec<Option<tokio::task::AbortHandle>>,
    /// The links' and the writers' tasks: one that panicked fails the run.
    tasks: tokio::task::JoinSet<()>,
    /// Whether the schedule still runs.
    phase: Phase,
    /// The group's set at each epoch, its holder first.
    sets: BTreeMap<Epoch, Vec<usize>>,
    /// The epochs a read of the records allowed a seal at, which the lease group has
    /// not applied yet. They are applied after the next step, whatever that step did
    /// to the group.
    owed: Vec<Epoch>,
    /// In a world that began before the arming: what it began with.
    before: Option<Before>,
}

/// How a world that began before the arming began.
struct Before {
    /// The group's set from before the arming, its holder first.
    set: Vec<usize>,
    /// A node outside that set that holds rows from before.
    outsider: usize,
    /// What the outsider's copy held at the arming.
    rows: Rows,
}

/// What a copy holds of the group: its fence, its start, and every key's mark and
/// entries.
#[derive(Debug, PartialEq, Eq)]
struct Rows {
    fence: Epoch,
    start: Epoch,
    keys: Vec<(u64, Vec<Row>)>,
}

/// An entry of a copy: its offset, the epoch of its tag, and its record.
type Row = (u64, Epoch, Vec<u8>);

/// What a copy holds of a key: by offset, the epoch of the entry's tag and its record.
type Held = BTreeMap<u64, (Epoch, Vec<u8>)>;

/// The keys of a seed's world: three client keys of `group`.
fn keys_of(group: GroupId) -> Vec<Key> {
    let of_group = |prefix: &str, skip: usize| {
        let mut names = (0..100_000).map(|i| format!("{prefix}/client-{i}"));
        let mut found = names
            .by_ref()
            .filter(|key| crate::placement::group_of_key(key) == group);
        found.nth(skip).expect("a key of the group")
    };
    let key = |name: String, kind| Key {
        name,
        kind,
        acked: BTreeMap::new(),
        gone: 0,
        maybe_gone: 0,
        removed: None,
    };
    vec![
        key(of_group("q", 0), Kind::Queue),
        key(of_group("q", 1), Kind::Drained),
        key(of_group("m", 0), Kind::Session),
    ]
}

impl World {
    fn start(seed: u64, rng: &mut Rng) -> Self {
        let pairs = seed.is_multiple_of(4);
        let may_lose_a_store = seed % 3 == 1 || seed.is_multiple_of(6);
        let mut cluster = Cluster::start(if pairs { 2 } else { 3 });
        for member in &mut cluster.members {
            member.transport = Arc::new(PeerReplicaTransport::with_timeout(LINK_TIMEOUT));
            if !pairs && !may_lose_a_store {
                // Sets of one are placed in this run, and one copy is then enough for
                // an acknowledgement: the operator's own choice of a floor of one.
                let placement = member.placement.read().unwrap().clone();
                *member.placement.write().unwrap() = placement.with_min_replicas(1);
            }
        }
        // The lease state holds agreed sets before it holds a lease.
        let armed = LeaseRequest::Arm {
            at: 0,
            names: Vec::new(),
            sets: Vec::new(),
        };
        let mut state = LeaseMap::new();
        state.apply(&armed);
        assert!(state.is_armed());
        let nodes = NAMES.len();
        let mut world = Self {
            seed,
            state,
            requests: vec![armed],
            leases: (0..nodes).map(|_| LeaseStore::new()).collect(),
            fed: vec![0; nodes],
            writers: (0..nodes)
                .map(|_| Arc::new(Mutex::new(mpsc::unbounded_channel().0)))
                .collect(),
            writing: (0..nodes).map(|_| None).collect(),
            tasks: tokio::task::JoinSet::new(),
            phase: Phase::Schedule,
            stores: Vec::new(),
            lives: vec![0; nodes],
            wires: BTreeMap::new(),
            keys: keys_of(cluster.group),
            gated: !seed.is_multiple_of(3),
            tally: Arc::default(),
            pairs,
            may_lose_a_store,
            lost: BTreeSet::new(),
            counts: Counts::default(),
            appends: 0,
            sets: BTreeMap::new(),
            owed: Vec::new(),
            before: None,
            cluster,
        };
        if world.gated {
            // A guarded copy keeps count of its rows, which the gate asks for.
            for member in &world.cluster.members {
                member.copy.lock().unwrap().count_rows();
            }
        }
        if seed % 5 == 2 {
            world.arm_over_a_lease(rng);
        }
        for node in 0..nodes {
            world.new_writer(node);
            let store = world.store_for(node);
            world.stores.push(store);
        }
        for from in 0..nodes {
            for to in 0..nodes {
                world.join(from, to);
            }
        }
        world
    }

    /// The world begins before the arming: the group ran by the rules from before
    /// agreed sets, under one holder over a set, and is armed with what it holds.
    /// The lease state then has an entry for everything the group acknowledged
    /// before, which is read by the copies' stamps, and no copy goes while it stands.
    fn arm_over_a_lease(&mut self, rng: &mut Rng) {
        let group = self.cluster.group;
        let size = if self.pairs { 2 } else { 3 };
        let mut set = vec![rng.below(NAMES.len())];
        while set.len() < size {
            let more = rng.below(NAMES.len());
            if !set.contains(&more) {
                set.push(more);
            }
        }
        let id = |node: usize| raft_id(&nid(NAMES[node]));
        let mut requests = vec![
            LeaseRequest::SetReplicas {
                r: u8::try_from(size).expect("a factor"),
            },
            LeaseRequest::Assign {
                group,
                node: id(set[0]),
            },
        ];
        let mut state = LeaseMap::new();
        for request in &requests {
            state.apply(request);
        }
        let (before, planted) = (state.high_epoch(), requests.len());
        requests.push(LeaseRequest::Arm {
            at: before,
            names: (0..NAMES.len())
                .map(|n| (id(n), NAMES[n].to_owned()))
                .collect(),
            sets: vec![(group, set.iter().map(|n| id(*n)).collect())],
        });
        state.apply(&requests[planted]);
        assert!(
            state.is_armed() && state.chain_len(group) == 1,
            "seed {}: the arming was refused",
            self.seed
        );
        let armed = state.get(group).expect("a lease").epoch;
        self.state = state;
        self.requests = requests;
        self.sets.insert(armed, set.clone());
        self.plant(rng, &set, before);
        // Every node has the lease from before the arming: that state was the
        // cluster's while it acknowledged what is planted. None has the arming yet.
        for node in 0..NAMES.len() {
            for request in &self.requests[..planted] {
                self.leases[node].apply(request);
            }
            self.fed[node] = planted;
        }
        // In half of these worlds the copies stand from the lease's epoch: stores
        // that ran by the earlier rules and were opened with these rules on, their
        // rows in place. In the other half from 0: stores that had them on at first.
        if rng.below(2) == 0 {
            for member in &self.cluster.members {
                assert!(member.copy.lock().unwrap().start_from(before));
            }
        }
        // What the node outside the set holds, as the arming finds it.
        let outsider = self.before.as_ref().map(|began| began.outsider);
        let rows = outsider.map(|node| self.rows_of(node));
        if let (Some(began), Some(rows)) = (self.before.as_mut(), rows) {
            began.rows = rows;
        }
    }

    /// What the group acknowledged before the arming, at the epoch `before`: one to
    /// three records of each key, each on a majority of `set`, as an acknowledgement
    /// under the earlier rules left it.
    ///
    /// The first two members hold every record. The third of three holds every
    /// record, or every record but each key's last, or, with a hole, every record
    /// but each key's first. A copy is stamped as caught up for the set or not: all
    /// that have no hole, or the first member alone, or the second alone. A copy
    /// with a hole has no stamp: a sweep lays none on it.
    ///
    /// Where one member alone is stamped, the other of the first two holds a lazy
    /// truncation of the queue that the stamped one missed. And where it is the
    /// second, in a set of three it never held the drained queue: the two others
    /// acknowledged that, and the holder has let it go to its top.
    ///
    /// One node outside the set holds the first record of each key and no stamp: a
    /// node that left the set before the arming, whose copy nobody collected.
    fn plant(&mut self, rng: &mut Rng, set: &[usize], before: Epoch) {
        let (group, seed) = (self.cluster.group, self.seed);
        let (third, stamps) = (rng.below(3), rng.below(3));
        let outsider = (0..NAMES.len())
            .find(|node| !set.contains(node))
            .expect("a set of fewer than five");
        let names: Vec<NodeId> = set.iter().map(|node| nid(NAMES[*node])).collect();
        let lengths: Vec<u64> = (self.keys.iter())
            .map(|_| 1 + u64::try_from(rng.below(3)).expect("a few records"))
            .collect();
        let stamped = |place: usize| match stamps {
            0 => place < 2 || third != 2,
            only => place + 1 == only,
        };
        // The drained queue that the one stamped member, the second, never held.
        let never_held = |key: &Key| key.kind == Kind::Drained && stamps == 2 && set.len() == 3;
        // Whether the member at `place` holds a key's record at `offset` of `last`.
        let holds = |place: usize, key: &Key, offset: u64, last: u64| {
            if never_held(key) {
                return place != 1;
            }
            match (place, third) {
                (0 | 1, _) | (_, 0) => true,
                (_, 1) => offset < last,
                _ => offset > 1,
            }
        };
        // The mark the member at `place` holds of a key: none is 0.
        let mark = |place: usize, key: &Key, last: u64| {
            let lazy = key.kind == Kind::Queue && stamps != 0 && last > 1;
            match place {
                0 if never_held(key) => last,
                0 | 1 if lazy && !stamped(place) => 1,
                _ => 0,
            }
        };
        for (place, node) in set.iter().enumerate() {
            let mut copy = self.cluster.members[*node].copy.lock().unwrap();
            for (key, last) in self.keys.iter().zip(&lengths) {
                for offset in (1..=*last).filter(|offset| holds(place, key, *offset, *last)) {
                    assert!(copy.apply(before, &planted(seed, key, offset)));
                }
                let up_to = mark(place, key, *last);
                let let_go = ReplOp::Truncate {
                    key: key.name.clone(),
                    up_to,
                };
                assert!(up_to == 0 || copy.apply(before, &let_go));
            }
            let stamp = if stamped(place) {
                names.clone()
            } else {
                Vec::new()
            };
            copy.mark_groups_current(&[(group, stamp)]);
        }
        {
            let mut copy = self.cluster.members[outsider].copy.lock().unwrap();
            for key in &self.keys {
                assert!(copy.apply(before, &planted(seed, key, 1)));
            }
            copy.mark_groups_current(&[(group, Vec::new())]);
        }
        let marks: Vec<u64> = (self.keys.iter().zip(&lengths))
            .map(|(key, last)| mark(0, key, *last).max(mark(1, key, *last)))
            .collect();
        for ((key, last), mark) in self.keys.iter_mut().zip(&lengths).zip(marks) {
            for offset in 1..=*last {
                let ReplOp::Append { record, .. } = planted(seed, key, offset) else {
                    unreachable!("an append was planted");
                };
                key.acked.insert(offset, (record, before));
            }
            // A mark on a copy that does not vouch is honoured or not.
            key.maybe_gone = mark;
        }
        self.before = Some(Before {
            set: set.to_vec(),
            outsider,
            rows: self.rows_of(outsider),
        });
    }

    /// What `node`'s copy holds of the group.
    fn rows_of(&self, node: usize) -> Rows {
        let group = self.cluster.group;
        let copy = self.cluster.members[node].copy.lock().unwrap();
        let entries = |key: &Key| {
            let held = copy.epoch_entries(&key.name).into_iter();
            let held = held.map(|e| (e.offset, e.epoch, e.record)).collect();
            (copy.watermark(&key.name), held)
        };
        Rows {
            fence: copy.group_fence(group),
            start: copy.start_of(group),
            keys: self.keys.iter().map(entries).collect(),
        }
    }

    /// Whether the entry from before the arming stands on the group's chain.
    fn the_entry_from_before_stands(&self) -> bool {
        let named = self.state.naming(self.cluster.group, 0);
        named.legacy.is_some()
    }

    /// While the entry from before the arming stands, a node with rows from before
    /// that no set of that entry names keeps its copy as it is: named again, as a
    /// follower or as the holder, its gate takes nothing onto those rows and nothing
    /// empties them, since the lease state's reading of the set from before may be
    /// wrong, and those rows what was acknowledged. That holds the group where the
    /// node is needed, until a seal or another move ends it.
    fn the_outsider_holds(&self) {
        let Some(Before { outsider, rows, .. }) = &self.before else {
            return;
        };
        if !self.gated || !self.the_entry_from_before_stands() {
            return;
        }
        let node = outsider;
        assert_eq!(
            &self.rows_of(*node),
            rows,
            "seed {}: {} holds rows from before the arming, and its copy changed while the \
             entry from before the arming stands",
            self.seed,
            NAMES[*node]
        );
    }

    /// How `node` takes a write.
    fn gate(&self, node: usize) -> Gate {
        let member = &self.cluster.members[node];
        Gate {
            on: self.gated,
            node,
            me: raft_id(&member.id),
            leases: self.leases[node].clone(),
            copy: member.copy.clone(),
            tally: self.tally.clone(),
            writer: self.writers[node].clone(),
        }
    }

    /// A new writer for `node`: the one its store starts with, or the next after a
    /// restart. What the one before had queued is gone with its process.
    fn new_writer(&mut self, node: usize) {
        if let Some(gone) = self.writing[node].take() {
            gone.abort();
        }
        let (queue, queued) = mpsc::unbounded_channel();
        *self.writers[node].lock().unwrap() = queue;
        if self.gated {
            let gate = self.gate(node);
            self.writing[node] = Some(self.tasks.spawn(writer(gate, queued)));
        }
    }

    /// A store for `node` over its copy, its links and its own copy of the lease
    /// state: the one it starts with, or its next life after a restart. Where
    /// writes are gated, its own writes pass the node's writer, as a broker's do.
    fn store_for(&self, node: usize) -> Store {
        let member = &self.cluster.members[node];
        let leases = LocalLeaseSource::new(self.leases[node].clone(), raft_id(&member.id));
        let store = GroupRoutedLog::new(
            member.id.clone(),
            member.placement.clone(),
            member.transport.clone(),
            leases.asked_first(true),
            member.copy.clone(),
        )
        .with_agreed_sets(true);
        if !self.gated {
            return store;
        }
        let own = self.writers[node].lock().unwrap().clone();
        (store.with_owner_writer(Arc::new(vec![own]))).with_top_alone(true)
    }

    /// The link from `from` to `to` is up and carries everything. What it had kept
    /// is gone with the link it was.
    fn join(&mut self, from: usize, to: usize) {
        if from == to {
            return;
        }
        let wire = Arc::new(Wire {
            stalled: AtomicBool::new(false),
            budget: AtomicU32::new(u32::MAX),
            kept: Mutex::new(None),
        });
        let (tx, rx) = mpsc::unbounded_channel();
        let sender = &self.cluster.members[from];
        let receiver = self.cluster.members[to].id.clone();
        let proto = crate::peer::PROTO_AGREED_SETS;
        (sender.transport).register_with_proto(receiver, tx, proto);
        let (links, gate) = (sender.transport.clone(), self.gate(to));
        self.tasks.spawn(link(links, gate, wire.clone(), rx));
        self.wires.insert((from, to), wire);
    }

    /// Every link from `from` begins to keep its frames: the node is slow to send.
    fn keep(&mut self, from: usize) {
        for to in (0..NAMES.len()).filter(|to| *to != from) {
            let mut kept = self.wires[&(from, to)].kept.lock().unwrap();
            kept.get_or_insert_with(Vec::new);
        }
    }

    /// Every link from `from` hands over the writes it kept, late and in the order
    /// they came. Where writes are gated they are handed to the receiving node's
    /// writer together, and decided there as one batch with whatever else is queued.
    /// The links carry on as before.
    fn hand_over(&mut self, from: usize) {
        for to in (0..NAMES.len()).filter(|to| *to != from) {
            let kept = self.wires[&(from, to)].kept.lock().unwrap().take();
            let Some(kept) = kept.filter(|kept| !kept.is_empty()) else {
                continue;
            };
            self.counts.add(What::LateWrites, kept.len());
            let (links, gate) = (self.cluster.members[from].transport.clone(), self.gate(to));
            if !gate.on {
                let batch: Vec<(Epoch, ReplOp)> = (kept.iter())
                    .map(|(_, epoch, op)| (*epoch, op.clone()))
                    .collect();
                for ((req_id, _, _), taken) in kept.iter().zip(gate.take(&batch)) {
                    links.complete_ack(*req_id, taken);
                }
                continue;
            }
            let answers: Vec<(u64, oneshot::Receiver<bool>)> = (kept.into_iter())
                .map(|(req_id, epoch, op)| (req_id, gate.enqueue(epoch, op)))
                .collect();
            self.tasks.spawn(async move {
                for (req_id, answer) in answers {
                    if let Ok(taken) = answer.await {
                        links.complete_ack(req_id, taken);
                    }
                }
            });
        }
    }

    /// The lease as the lease group has it: its holder and its epoch.
    fn lease(&self) -> Option<(usize, Epoch)> {
        let lease = self.state.get(self.cluster.group)?;
        let holder = (0..NAMES.len()).find(|n| raft_id(&nid(NAMES[*n])) == lease.holder);
        Some((
            holder.expect("a lease held by one of the five"),
            lease.epoch,
        ))
    }

    /// The epoch `node` holds or knows the group at, by the lease state it has
    /// applied.
    fn epoch_at(&self, node: usize) -> Epoch {
        let lease = self.leases[node].current_lease(self.cluster.group);
        lease.map_or(0, |lease| lease.epoch)
    }

    /// The lease group gives the group to `set`, its first node the holder. Whether
    /// it did: a set that changes nothing is no move.
    fn place(&mut self, set: &[usize]) -> bool {
        let group = self.cluster.group;
        let expect = self.state.get(group).map_or(0, |lease| lease.epoch);
        let request = LeaseRequest::Place {
            names: (NAMES.iter())
                .map(|n| (raft_id(&nid(n)), (*n).to_owned()))
                .collect(),
            changes: vec![SetChange {
                group,
                expect,
                set: set.iter().map(|n| raft_id(&nid(NAMES[*n]))).collect(),
            }],
        };
        let placed = self.state.apply(&request);
        let Some(lease) = placed.filter(|lease| lease.epoch > expect) else {
            return false;
        };
        self.requests.push(request);
        self.sets.insert(lease.epoch, set.to_vec());
        self.counts.add(What::Moves, 1);
        true
    }

    /// The lease group seals the group at `epoch`: a record says its holder carried
    /// it there.
    fn seal(&mut self, epoch: Epoch) {
        let group = self.cluster.group;
        let request = LeaseRequest::Seal {
            seals: vec![(group, epoch)],
        };
        let before = self.state.clone();
        self.state.apply(&request);
        if self.state == before {
            return;
        }
        self.requests.push(request);
        self.counts.add(What::Seals, 1);
        let behind = before.get(group).is_some_and(|lease| lease.epoch != epoch);
        self.counts.add(What::SealsBehind, usize::from(behind));
        self.sealed_holds(epoch);
    }

    /// A seal of `epoch` took effect: nothing below it is read again. So every
    /// record acknowledged under an earlier epoch and not let go is on the copy of
    /// the node that held the group at that epoch and on a write quorum of that
    /// epoch's set, tagged at that epoch or later: its carry took each of them over,
    /// and its record says so. A copy that starts at that epoch or later, or that
    /// has no fences yet, was lost or emptied since: it is not asked, and counts as
    /// one that held them. That goes for the holder's own copy too. A record that is
    /// held only with such a copy counted is counted apart
    /// ([`What::RecordsSealedShort`]).
    fn sealed_holds(&mut self, epoch: Epoch) {
        let Some(set) = self.sets.get(&epoch) else {
            return;
        };
        let group = self.cluster.group;
        // What each member's copy holds of each key, or nothing where it is not asked.
        let copies: Vec<Option<Vec<Held>>> = (set.iter())
            .map(|member| {
                let copy = self.cluster.members[*member].copy.lock().unwrap();
                let rows = |key: &Key| {
                    let held = copy.epoch_entries(&key.name).into_iter();
                    held.map(|e| (e.offset, (e.epoch, e.record))).collect()
                };
                let stands = copy.filled() && copy.start_of(group) < epoch;
                stands.then(|| self.keys.iter().map(rows).collect())
            })
            .collect();
        let (mut held_to, mut short) = (0, 0);
        for (k, key) in self.keys.iter().enumerate() {
            let live = key.acked.range(key.maybe_gone + 1..);
            for (offset, (record, at)) in live.filter(|(_, (_, at))| *at < epoch) {
                let holds = |copy: &Option<Vec<Held>>| {
                    let Some(keys) = copy else {
                        return true;
                    };
                    let on_copy = keys[k].get(offset);
                    on_copy.is_some_and(|(tag, bytes)| *tag >= epoch && bytes == record)
                };
                let on = copies.iter().filter(|copy| holds(copy)).count();
                assert!(
                    holds(&copies[0]) && on > set.len() / 2,
                    "seed {}: the group is sealed at epoch {epoch}, and offset {offset} of \
                     {} from epoch {at} is on {on} of the {} copies of that epoch's set \
                     under a tag of that epoch or later (on its holder's, {}: {})",
                    self.seed,
                    key.name,
                    set.len(),
                    NAMES[set[0]],
                    holds(&copies[0])
                );
                // Shown by the copies that were asked, or only with one that is gone.
                let asked = copies.iter().filter(|copy| copy.is_some());
                if asked.filter(|copy| holds(copy)).count() > set.len() / 2 {
                    held_to += 1;
                } else {
                    short += 1;
                }
            }
        }
        self.counts.add(What::RecordsSealed, held_to);
        self.counts.add(What::RecordsSealedShort, short);
    }

    /// `node` applies the lease state as far as the lease group has got. Its
    /// placement is told nothing: the store asks the lease state who holds the group.
    ///
    /// A store that was lost gets its fences now, from the lease state its node has
    /// just brought up to date, and takes writes from here on.
    fn apply(&mut self, node: usize) {
        if self.lease().is_none() {
            return;
        }
        for request in &self.requests[self.fed[node]..] {
            self.leases[node].apply(request);
        }
        self.fed[node] = self.requests.len();
        if self.tally.barred.lock().unwrap().remove(&node) {
            let leases = &self.leases[node];
            let epoch_of = |group| leases.current_lease(group).map_or(0, |lease| lease.epoch);
            let mut copy = self.cluster.members[node].copy.lock().unwrap();
            assert!(copy.fill_fences(epoch_of));
        }
    }

    /// Whether `node` holds the group at the lease's present epoch by the state it
    /// has applied. It may be behind on a seal.
    fn is_the_present_holder(&self, node: usize) -> bool {
        let group = self.cluster.group;
        let seen = self.leases[node].current_lease(group);
        let holds = seen.is_some_and(|lease| lease.holder == raft_id(&nid(NAMES[node])));
        holds && seen == self.state.get(group)
    }

    async fn append(&mut self, node: usize, k: usize) {
        self.appends += 1;
        let record = format!("s{}-{}", self.seed, self.appends).into_bytes();
        let name = self.keys[k].name.clone();
        match self.stores[node].append(&name, record.clone()).await {
            Ok(offset) => self.acknowledged(node, k, offset, record),
            Err(ReplError::NoQuorum | ReplError::UnderReplicated { .. }) => {
                self.counts.add(What::Refused, 1);
            }
            Err(ReplError::NotOwner) => {}
            Err(other) => panic!("seed {}: an append answered {other:?}", self.seed),
        }
    }

    /// `node` begins an append to key `k` and leaves it half way: the offset is
    /// given and the write is on its way to the node's own copy, and nobody waits
    /// for it. Nothing is acknowledged, and what it left may be read back or not.
    async fn attempt(&mut self, node: usize, k: usize) {
        self.appends += 1;
        let record = format!("s{}-{}-left", self.seed, self.appends).into_bytes();
        let name = self.keys[k].name.clone();
        let left = |world: &Self| {
            let copy = world.cluster.members[node].copy.lock().unwrap();
            let held = copy.epoch_entries(&name).into_iter();
            held.map(|e| (e.offset, e.epoch, e.seq)).collect::<Vec<_>>()
        };
        let before = left(self);
        let tier = DurabilityTier::Quorum;
        drop(self.stores[node].submit_tiered(&name, record, tier).await);
        // The node's writer takes what was handed to it.
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        // Counted where it left something on the node's own copy.
        let staged = left(self) != before;
        self.counts.add(What::Attempts, usize::from(staged));
    }

    /// An append of the group's present epoch reaches `node`, which the lease state
    /// does not name at that epoch: a sender that formed its set some other way, as a
    /// hand-off to gossip's set would. It lands above the key's top under a tag no
    /// holder reaches, so a copy that took it would win the next merge. A gate
    /// refuses it, whatever the node has applied: ahead of its state, or not named.
    fn stray(&mut self, node: usize, k: usize) {
        let group = self.cluster.group;
        let Some((_, epoch)) = self.lease().filter(|_| self.gated) else {
            return;
        };
        let gate = self.gate(node);
        if (self.state.naming(group, gate.me).named_at).contains(&epoch) {
            return;
        }
        let key = &self.keys[k];
        let top = key.acked.keys().next_back().copied().unwrap_or(0);
        let op = ReplOp::Append {
            key: key.name.clone(),
            offset: top + 1,
            seq: u64::MAX / 2,
            record: b"stray".to_vec(),
        };
        let taken = gate.take(&[(epoch, op)]);
        assert!(
            !taken[0],
            "seed {}: {} took an append of epoch {epoch}, at which the lease state does \
             not name it",
            self.seed, NAMES[node]
        );
        self.counts.add(What::Strays, 1);
    }

    /// `node` acknowledged an append to key `k` at `offset`.
    fn acknowledged(&mut self, node: usize, k: usize, offset: u64, record: Vec<u8>) {
        let (seed, epoch) = (self.seed, self.epoch_at(node));
        let as_now = |top| Removed {
            node,
            life: self.lives[node],
            fed: self.fed[node],
            top,
        };
        let mark = {
            let copy = self.cluster.members[node].copy.lock().unwrap();
            copy.watermark(&self.keys[k].name)
        };
        // The store that removed the key and has not changed since: it counted the
        // removal's mark before it gave the key this offset.
        let counted = (self.keys[k].removed).filter(|removed| *removed == as_now(removed.top));
        let key = &mut self.keys[k];
        let twice = key.acked.insert(offset, (record, epoch));
        assert!(
            twice.is_none(),
            "seed {seed}: offset {offset} of {} was acknowledged twice, the second time by {}",
            key.name,
            NAMES[node]
        );
        assert!(
            offset > key.gone && offset > mark,
            "seed {seed}: {} acknowledged offset {offset} of {}, at or below what was let go \
             (up to {}) or the mark its own copy holds ({mark})",
            NAMES[node],
            key.name,
            key.gone
        );
        key.removed = None;
        if let Some(removed) = counted {
            key.gone = key.gone.max(removed.top);
            self.counts.add(What::RemovalsCounted, 1);
        }
        if self.phase == Phase::Healed {
            self.counts.add(What::WrittenAtTheEnd, 1);
            return;
        }
        self.counts.add(What::Acknowledged, 1);
        self.counts
            .add(What::AcknowledgedUngated, usize::from(!self.gated));
        let view = self.leases[node].lease_view(self.cluster.group);
        let alone = view.agreed.is_some_and(|agreed| agreed.set.len() == 1);
        self.counts.add(What::AcknowledgedAlone, usize::from(alone));
    }

    /// `node` lets go of part of key `k`: a queue is acknowledged up to one of its
    /// records, a drained queue up to its top, and a session's key is removed.
    async fn let_go(&mut self, rng: &mut Rng, node: usize, k: usize) {
        let key = &self.keys[k];
        let live: Vec<u64> = (key.acked.range(key.maybe_gone + 1..))
            .map(|(offset, _)| *offset)
            .collect();
        let counted = rng.below(3) != 0;
        let up_to = match key.kind {
            Kind::Session => return self.remove(node, k).await,
            Kind::Drained => live.last().copied(),
            Kind::Queue => live.get(rng.below(live.len().div_ceil(2).max(1))).copied(),
        };
        if let Some(up_to) = up_to {
            self.truncate(node, k, up_to, counted).await;
        }
    }

    /// The top of key `k` as `node`'s log has it, if it serves the key: the last
    /// record it serves, and 0 where it serves none. What the node lets go of the
    /// key ends there: a log that ends lower lets go less, a log that holds the key
    /// drained lets go nothing new, and a node that cannot take the key over lets go
    /// nothing. The mark on the node's own copy is not asked: a takeover that did
    /// not count that copy did not take its mark either.
    async fn top_at(&mut self, node: usize, k: usize) -> Option<u64> {
        let served = self.read_key(node, k).await?;
        Some(served.last().map_or(0, |entry| entry.offset))
    }

    /// `node` acknowledges key `k` up to `up_to`, or as far as its own log goes:
    /// counted, or the lazy way.
    async fn truncate(&mut self, node: usize, k: usize, up_to: u64, counted: bool) {
        let Some(top) = self.top_at(node, k).await else {
            return;
        };
        let up_to = up_to.min(top);
        if up_to == 0 {
            return;
        }
        let name = self.keys[k].name.clone();
        let store = &self.stores[node];
        let answer = if counted {
            store.truncate_durable(&name, up_to).await
        } else {
            store.truncate(&name, up_to).await
        };
        let key = &mut self.keys[k];
        match answer {
            Ok(()) if counted => {
                key.gone = key.gone.max(up_to);
                key.maybe_gone = key.maybe_gone.max(up_to);
                self.counts.add(What::TruncationsCounted, 1);
            }
            Ok(()) => {
                key.maybe_gone = key.maybe_gone.max(up_to);
                self.counts.add(What::TruncationsLazy, 1);
            }
            Err(ReplError::NotOwner) => {}
            // The node served the key a moment ago, so this is the truncation that
            // fell short: its mark can stand on the node's own copy all the same.
            Err(ReplError::NoQuorum | ReplError::UnderReplicated { .. }) => {
                key.maybe_gone = key.maybe_gone.max(up_to);
            }
            Err(other) => panic!("seed {}: a truncation answered {other:?}", self.seed),
        }
    }

    /// `node` removes key `k`, while the lease state it has applied holds an
    /// unsealed chain for the group: the removal then keeps a mark at the key's top.
    async fn remove(&mut self, node: usize, k: usize) {
        let group = self.cluster.group;
        let chained = self.leases[node].state().chain_len(group) > 0;
        if !chained {
            return;
        }
        // What the node serves of the key is what its removal lets go. A key it
        // serves nothing of is left: with nothing committed the removal keeps no
        // mark, under a chain too.
        let Some(top) = self.top_at(node, k).await.filter(|top| *top > 0) else {
            return;
        };
        let name = self.keys[k].name.clone();
        let answer = self.stores[node].remove(&name).await;
        let removed = match answer {
            Ok(()) => Some(Removed {
                node,
                life: self.lives[node],
                fed: self.fed[node],
                top,
            }),
            // Its mark can stand on some copies all the same.
            Err(ReplError::NoQuorum | ReplError::UnderReplicated { .. }) => None,
            Err(ReplError::NotOwner) => return,
            Err(other) => panic!("seed {}: a removal answered {other:?}", self.seed),
        };
        let key = &mut self.keys[k];
        key.maybe_gone = key.maybe_gone.max(top);
        key.removed = removed;
        self.counts.add(What::Removals, 1);
    }

    /// Read key `k` at `node`: what it served, if it served. The holder at the
    /// present epoch is held to what was acknowledged.
    async fn read_key(&mut self, node: usize, k: usize) -> Option<Vec<LogEntry>> {
        let present = self.is_the_present_holder(node);
        let name = self.keys[k].name.clone();
        let served = self.stores[node].read(&name, 0, 100_000).await.ok()?;
        // A node that the lease state has moved on from may serve what it has: only
        // the present holder is held to everything that was acknowledged.
        if present {
            self.served_holds(node, k, &served);
        }
        Some(served)
    }

    /// The present holder served key `k`: every record that was acknowledged and not
    /// let go, and none that was let go.
    fn served_holds(&mut self, node: usize, k: usize, served: &[LogEntry]) {
        let key = &self.keys[k];
        let by_offset: BTreeMap<u64, &[u8]> = served
            .iter()
            .map(|e| (e.offset, e.record.as_slice()))
            .collect();
        let mut held_to = 0;
        for (offset, (record, _)) in key.acked.range(key.maybe_gone + 1..) {
            assert_eq!(
                by_offset.get(offset).copied(),
                Some(record.as_slice()),
                "seed {}: {} holds the group at the present epoch and does not serve what \
                 was acknowledged of {} at offset {offset}",
                self.seed,
                NAMES[node],
                key.name
            );
            held_to += 1;
        }
        // An offset is never given twice: wherever an acknowledged one is served,
        // maybe let go or not, it is with the record that was acknowledged.
        for entry in served {
            let acked = key.acked.get(&entry.offset).map(|(record, _)| record);
            assert!(
                acked.is_none_or(|record| *record == entry.record),
                "seed {}: {} serves another record of {} at offset {} than the one that \
                 was acknowledged there",
                self.seed,
                NAMES[node],
                key.name,
                entry.offset
            );
        }
        let again = served.iter().find(|entry| entry.offset <= key.gone);
        assert!(
            again.is_none(),
            "seed {}: {} serves offset {:?} of {}, which was let go up to {}",
            self.seed,
            NAMES[node],
            again.map(|entry| entry.offset),
            key.name,
            key.gone
        );
        // The reads of the heal and after it are in every seed: not counted.
        if self.phase == Phase::Schedule {
            self.counts.add(What::Served, 1);
            self.counts.add(What::RecordsServed, held_to);
        }
    }

    /// Read every key at `node`. Whether it served them all.
    async fn read_all(&mut self, node: usize) -> bool {
        let mut all = true;
        for k in 0..self.keys.len() {
            all &= self.read_key(node, k).await.is_some();
        }
        all
    }

    /// `node` carries the group, if it holds it by the state it has applied. A node
    /// that answers that the group is carried at the present epoch holds every
    /// record that was acknowledged and not let go on its own copy, of every key: of
    /// those it had not touched at this epoch too.
    async fn carry(&mut self, node: usize) {
        let answer = self.stores[node].carry_group(self.cluster.group).await;
        let epoch = match answer {
            Carry::Carried(epoch) => {
                self.counts.add(What::Carried, 1);
                epoch
            }
            Carry::Refilled(epoch) => {
                self.counts.add(What::Refilled, 1);
                epoch
            }
            // Nothing to carry: no earlier set is left to read and the node's own
            // copy reads what there is alone. That says as much of the copy.
            Carry::Nothing => self.epoch_at(node),
            Carry::Waiting { .. } => return self.counts.add(What::CarriesWaiting, 1),
            Carry::NotHolder | Carry::Moved => return,
        };
        let present = self.lease().is_some_and(|(_, present)| present == epoch);
        if !present || !self.is_the_present_holder(node) {
            return;
        }
        let nothing = usize::from(answer == Carry::Nothing);
        self.counts.add(What::NothingToCarry, nothing);
        let mut held_to = 0;
        let copy = self.cluster.members[node].copy.lock().unwrap();
        for key in &self.keys {
            let held: BTreeMap<u64, Vec<u8>> = (copy.epoch_entries(&key.name))
                .into_iter()
                .map(|e| (e.offset, e.record))
                .collect();
            for (offset, (record, _)) in key.acked.range(key.maybe_gone + 1..) {
                assert_eq!(
                    held.get(offset),
                    Some(record),
                    "seed {}: {} answered {answer:?}, and its own copy does not hold what \
                     was acknowledged of {} at offset {offset}",
                    self.seed,
                    NAMES[node],
                    key.name
                );
                held_to += 1;
            }
            // And every mark that was counted: a key that is drained is a mark alone.
            let mark = copy.watermark(&key.name);
            assert!(
                mark >= key.gone,
                "seed {}: {} answered {answer:?}, and its own copy holds the mark {mark} \
                 of {}, which was let go up to {}",
                self.seed,
                NAMES[node],
                key.name,
                key.gone
            );
        }
        drop(copy);
        self.counts.add(What::RecordsCarried, held_to);
    }

    /// `reader` reads the records of the group's carries, as a lease leader does:
    /// its own copy directly and the others over its links as the schedule has them.
    /// What that allows is owed, and sealed after the next step: the group can have
    /// moved by then, and the seal names the epoch the record does.
    async fn report(&mut self, reader: usize) {
        let group = self.cluster.group;
        let member = &self.cluster.members[reader];
        let (links, copy, me) = (&member.transport, &member.copy, &member.id);
        let read = read_carried(links, copy, me, &self.state, &[group]).await;
        let allowed = seals_for(&self.state, &read.reports);
        self.owed
            .extend(allowed.into_iter().map(|(_, epoch)| epoch));
    }

    /// `node` runs the pass that finds the copies nothing names, and empties its
    /// copy of the group where the lease state it has applied says so: a copy no set
    /// and no chain names, or one that is named again above its fence and has to be
    /// empty before it takes a write.
    ///
    /// Whatever went, the lease state as the lease group has it now names the node
    /// at no epoch that copy stood for: an emptied copy starts at its fence, and
    /// vouches for nothing at or below it. And what the pass names, the purge takes.
    fn empty(&mut self, node: usize) {
        if !self.gated {
            return;
        }
        let (group, gate) = (self.cluster.group, self.gate(node));
        let custody = |group: GroupId| gate.leases.naming(group, gate.me);
        let facts = |copy: &ReplicaState| {
            let stamped = copy.caught_up_set(group).is_some_and(|set| !set.is_empty());
            (copy.start_of(group), copy.group_fence(group), stamped)
        };
        let before = facts(&gate.copy.lock().unwrap());
        let listed = crate::custody::sweep_unwanted(&gate.copy, &custody).contains(&group);
        self.tally.asked.lock().unwrap().remove(&node);
        let rows = crate::custody::purge(&gate.copy, &custody, group, &|| true);
        let after = facts(&gate.copy.lock().unwrap());
        let (start, fence, _) = before;
        let now = self.state.naming(group, gate.me);
        if rows == 0 && after == before {
            assert!(
                !listed,
                "seed {}: the pass named the copy of {}, and the purge left it",
                self.seed, NAMES[node]
            );
            // Kept, though no set and no chain names the node: the group has not
            // moved past the copy's fence, and the copy can still be read.
            let nowhere = now.armed && now.legacy.is_none() && now.named_at.is_empty();
            let held = gate.copy.lock().unwrap().rows_held(group);
            let kept = nowhere && held && fence >= now.present;
            return self.counts.add(What::CopiesKept, usize::from(kept));
        }
        let stood_for = (now.named_at.iter()).find(|epoch| start < **epoch && **epoch <= fence);
        assert!(
            now.legacy.is_none() && stood_for.is_none(),
            "seed {}: {} emptied its copy of the group (start {start}, fence {fence}) by \
             the lease state it has applied, and the lease state names it at epoch \
             {stood_for:?}, which that copy stood for (the entry from before the arming: \
             {:?})",
            self.seed,
            NAMES[node],
            now.legacy
        );
        // A copy with no row can lose its stamp alone: every node has one from the
        // start, for a set that named it then.
        self.counts.add(What::CopiesEmptied, usize::from(rows > 0));
        self.counts.add(What::StampsCleared, usize::from(rows == 0));
    }

    /// `node` starts again: what its writer had queued and what the links had kept
    /// for it is gone with the process. With `lost`, on a store that has lost its
    /// rows. Where writes are gated that store has no fences and takes nothing,
    /// until the node's lease state is current and gives it its fences
    /// ([`apply`](Self::apply)); elsewhere it gets them at once, as in the first
    /// world. It has no stamp either way.
    fn restart(&mut self, node: usize, lost: bool) {
        if lost {
            let mut copy = ReplicaState::new();
            if self.gated {
                copy.count_rows();
                self.tally.barred.lock().unwrap().insert(node);
            } else {
                let group = self.cluster.group;
                let epoch = self.lease().map_or(0, |(_, epoch)| epoch);
                assert!(copy.fill_fences(|g| if g == group { epoch } else { 0 }));
            }
            *self.cluster.members[node].copy.lock().unwrap() = copy;
            if !self.gated {
                self.apply(node);
            }
            self.lost.insert(node);
            self.counts.add(What::StoresLost, 1);
        }
        for from in (0..NAMES.len()).filter(|from| *from != node) {
            if let Some(kept) = self.wires[&(from, node)].kept.lock().unwrap().as_mut() {
                kept.clear();
            }
        }
        self.lives[node] += 1;
        self.new_writer(node);
        self.stores[node] = self.store_for(node);
        self.counts.add(What::Restarts, 1);
    }

    /// One step of the schedule, and after it the seals an earlier read allowed.
    /// Then half of the nodes whose gate asked for their copy to be emptied empty
    /// it: a broker does that in a task of its own, after the refusal went out.
    async fn step(&mut self, rng: &mut Rng) {
        let owed = std::mem::take(&mut self.owed);
        self.act(rng).await;
        for epoch in owed {
            self.seal(epoch);
        }
        let asked: Vec<usize> = self.tally.asked.lock().unwrap().iter().copied().collect();
        for node in asked {
            if rng.below(2) == 0 {
                self.empty(node);
            }
        }
        self.the_outsider_holds();
        self.reap();
    }

    /// A task of the world that panicked fails the run: a link or a writer that
    /// died would otherwise pass for a node that refuses.
    fn reap(&mut self) {
        assert!(
            !self.tally.died.load(Ordering::Acquire),
            "seed {}: a task that answers a link's write panicked",
            self.seed
        );
        while let Some(ended) = self.tasks.try_join_next() {
            if let Err(fault) = ended {
                if fault.is_panic() {
                    std::panic::resume_unwind(fault.into_panic());
                }
            }
        }
    }

    /// What one step does: half of them are a client's, a quarter the lease
    /// group's, a quarter the links' and the nodes'.
    async fn act(&mut self, rng: &mut Rng) {
        let node = rng.below(NAMES.len());
        match rng.below(100) {
            0..=49 => self.client_step(rng, node).await,
            50..=74 => self.lease_step(rng, node).await,
            _ => self.link_step(rng, node),
        }
    }

    /// A client's step at `node`, or, half the time, at the holder as the lease
    /// group has it, which half of those times has applied the lease state first.
    async fn client_step(&mut self, rng: &mut Rng, node: usize) {
        let k = rng.below(self.keys.len());
        let (at_holder, applies) = (rng.below(2) == 0, rng.below(2) == 0);
        let node = match self.lease().filter(|_| at_holder) {
            Some((holder, _)) => {
                if applies {
                    self.apply(holder);
                }
                holder
            }
            None => node,
        };
        match rng.below(22) {
            0..=9 => self.append(node, k).await,
            10 => self.attempt(node, k).await,
            11..=14 => self.let_go(rng, node, k).await,
            15..=16 => {
                self.read_all(node).await;
            }
            17 => {
                let astray = rng.below(NAMES.len());
                self.stray(astray, k);
            }
            _ => self.carry(node).await,
        }
    }

    /// The lease group moves the group, `node` applies the lease state, reads the
    /// carries' records, or empties its copy where the lease state says so.
    async fn lease_step(&mut self, rng: &mut Rng, node: usize) {
        match rng.below(12) {
            0..=2 => {
                // A set of two; else one to three, or two to three once a store may
                // be lost.
                let least = if self.may_lose_a_store || self.pairs {
                    2
                } else {
                    1
                };
                let most = if self.pairs { 2 } else { 3 };
                let size = least + rng.below(most + 1 - least);
                let mut set = vec![node];
                while set.len() < size {
                    let more = rng.below(NAMES.len());
                    if !set.contains(&more) {
                        set.push(more);
                    }
                }
                // The node with rows from before the arming is not given the group
                // alone while the entry from before stands: it is held, so that
                // epoch could never be read, by it or by anybody after it, and with
                // nothing carried yet nothing could seal. No planner may propose
                // that; a schedule that drew it would hold the group for good.
                let held_alone = (self.before.as_ref())
                    .is_some_and(|before| set == [before.outsider])
                    && self.the_entry_from_before_stands();
                if held_alone {
                    return;
                }
                // Two in three of its members apply the state that names them at
                // once: a node that is behind takes no append of the new epoch.
                let prompt: Vec<usize> = (set.iter().copied())
                    .filter(|_| rng.below(3) != 0)
                    .collect();
                if self.place(&set) {
                    for member in prompt {
                        self.apply(member);
                    }
                }
            }
            3..=7 => self.apply(node),
            8..=9 => self.report(node).await,
            _ => self.empty(node),
        }
    }

    /// A link from `node` is cut, stalled after a few frames or joined, its links
    /// begin to keep their frames or hand them over, or `node` restarts, once
    /// without its store.
    fn link_step(&mut self, rng: &mut Rng, node: usize) {
        let other = (node + 1 + rng.below(NAMES.len() - 1)) % NAMES.len();
        match rng.below(30) {
            0..=5 => {
                let sender = &self.cluster.members[node];
                sender.transport.fail_node(&nid(NAMES[other]));
            }
            6..=10 => {
                let frames = u32::try_from(rng.below(6)).expect("a few frames");
                self.wires[&(node, other)]
                    .budget
                    .store(frames, Ordering::SeqCst);
            }
            11..=20 => self.join(node, other),
            21..=23 => self.keep(node),
            24..=25 => self.hand_over(node),
            26..=28 => self.restart(node, false),
            _ => {
                // Half the time it is the holder that loses its store.
                let holder = self.lease().filter(|_| rng.below(2) == 0);
                let node = holder.map_or(node, |(holder, _)| holder);
                // No store is lost while the entry from before the arming stands:
                // it is read by the copies that stand from before, and a schedule
                // that lost the one stamped copy would hold the group for good.
                let may = self.may_lose_a_store && !self.the_entry_from_before_stands();
                if may && self.lost.is_empty() {
                    self.restart(node, true);
                }
            }
        }
    }

    /// Every link is joined, every node applies the lease state and empties its copy
    /// where that state says so, and the holder reads every key. Whether it served
    /// them all. Where it does not and the entry from before an arming stands, the
    /// lease group takes the exit from that hold, and the new holder reads. A holder
    /// that serves then takes a write to every key, and serves that too.
    async fn heal_and_read(&mut self) -> bool {
        // The reads and writes from here on are in every seed: counted apart.
        self.phase = Phase::Healed;
        for from in 0..NAMES.len() {
            for to in 0..NAMES.len() {
                self.join(from, to);
            }
            self.apply(from);
        }
        for _ in 0..3 {
            // A copy that is named again is emptied before it takes a write, and
            // only a write that was refused asks for that: so again at every turn.
            for node in 0..NAMES.len() {
                self.empty(node);
            }
            // Past the moment a member that was slow to answer is left alone for.
            tokio::time::sleep(super::super::takeover::FENCE_RETRY).await;
            let Some((holder, _)) = self.lease() else {
                return false;
            };
            if self.read_all(holder).await {
                self.write_at_the_end(holder).await;
                return true;
            }
            self.exit_the_hold().await;
        }
        false
    }

    /// With every link joined and every node's lease state current, the holder that
    /// has just served every key takes an append to each, and serves it: a group
    /// that reads and takes no write is not healed.
    async fn write_at_the_end(&mut self, holder: usize) {
        for k in 0..self.keys.len() {
            self.appends += 1;
            let record = format!("s{}-{}-last", self.seed, self.appends).into_bytes();
            let name = self.keys[k].name.clone();
            match self.stores[holder].append(&name, record.clone()).await {
                Ok(offset) => self.acknowledged(holder, k, offset, record),
                Err(refused) => panic!(
                    "seed {}: with every link joined, {} served {name} and then answered \
                     an append to it with {refused:?}: {}",
                    self.seed,
                    NAMES[holder],
                    self.why_not_served()
                ),
            }
        }
        assert!(
            self.read_all(holder).await,
            "seed {}: {} wrote every key and then did not serve them",
            self.seed,
            NAMES[holder]
        );
    }

    /// The exit from the hold of a node with rows from before the arming, which the
    /// lease group named before the group's first seal: it gives the group back to
    /// the set from before the arming. Its holder reads the entry from before by the
    /// copies' stamps and carries the group, and the seal its record allows ends the
    /// hold. Nothing happens where no entry from before an arming stands.
    ///
    /// The lease state takes a set change under the same holder only while the
    /// chain holds fewer than sixteen sets, and none at all at thirty-two: a group
    /// that moved that often with nothing sealed is given to another member of that
    /// set, and where no move is taken any more it stays held.
    async fn exit_the_hold(&mut self) {
        let Some(before) = &self.before else {
            return;
        };
        let (mut set, outsider) = (before.set.clone(), before.outsider);
        // Only that hold: the node with rows from before holds the group, or is the
        // other one of a pair, whose holder then reaches no write quorum. Any other
        // refusal with every link joined is no hold of the design's, and stands.
        let group = self.cluster.group;
        let members = (self.state.view(group).agreed).map_or(Vec::new(), |agreed| agreed.set);
        let me = raft_id(&nid(NAMES[outsider]));
        let holds = self
            .state
            .get(group)
            .is_some_and(|lease| lease.holder == me);
        let held = holds || (members.len() == 2 && members.contains(&me));
        if !self.gated || !held || !self.the_entry_from_before_stands() {
            return;
        }
        for _ in 0..set.len() {
            if self.place(&set) {
                break;
            }
            set.rotate_left(1);
        }
        for node in 0..NAMES.len() {
            self.apply(node);
        }
        let Some((holder, _)) = self.lease() else {
            return;
        };
        self.carry(holder).await;
        // The reader is the next node in order, in the set or not: a lease leader
        // reads the records from wherever it is.
        self.report((holder + 1) % NAMES.len()).await;
        for epoch in std::mem::take(&mut self.owed) {
            self.seal(epoch);
        }
        for node in 0..NAMES.len() {
            self.apply(node);
        }
        // An exit is one that ended the hold: the entry from before is sealed off.
        if !self.the_entry_from_before_stands() {
            self.counts.add(What::Exits, 1);
        }
    }

    /// Why the holder does not serve: the refusals its store has recorded, the
    /// group's unsealed sets, and the node that holds rows from before an arming.
    fn why_not_served(&self) -> String {
        let Some((holder, epoch)) = self.lease() else {
            return "no lease".to_owned();
        };
        let why: Vec<&str> = (refusals(&self.stores[holder]).iter())
            .map(|(_, why)| why.as_str())
            .collect();
        let view = self.state.view(self.cluster.group);
        let name = |id: &u64| {
            let node = (0..NAMES.len()).find(|n| raft_id(&nid(NAMES[*n])) == *id);
            node.map_or("?", |node| NAMES[node])
        };
        let chain: Vec<String> = (view.agreed.iter())
            .flat_map(|agreed| &agreed.chain)
            .map(|link| {
                let set: Vec<&str> = link.set.iter().map(name).collect();
                format!("{}{:?}", link.epoch, set)
            })
            .collect();
        format!(
            "{} at epoch {epoch}: {why:?}; unsealed {chain:?}; rows from before on {:?}; \
             stores lost {:?}; gated {}",
            NAMES[holder],
            self.before.as_ref().map(|before| NAMES[before.outsider]),
            self.lost,
            self.gated
        )
    }

    /// For a run that ends unserved: why the holder's store refuses each key now,
    /// and what each node has applied, holds and is named at.
    async fn the_nodes_now(&self) -> String {
        let group = self.cluster.group;
        let mut said = Vec::new();
        if let Some((holder, _)) = self.lease() {
            for key in &self.keys {
                let found = self.stores[holder].log_and_grant(&key.name, false).await;
                said.push(format!("{}: {:?}", key.name, found.err().map(|no| no.why)));
            }
        }
        for (node, name) in NAMES.iter().enumerate() {
            let named = self.leases[node].naming(group, raft_id(&nid(name)));
            let copy = self.cluster.members[node].copy.lock().unwrap();
            said.push(format!(
                "{name} applied {} of {}, fence {}, start {}, filled {}, rows {}, named at \
                 {:?}, before {:?}",
                self.fed[node],
                self.requests.len(),
                copy.group_fence(group),
                copy.start_of(group),
                copy.filled(),
                copy.rows_held(group),
                named.named_at,
                named.legacy
            ));
        }
        said.join("; ")
    }

    /// What the gates counted, into the run's counts.
    fn count_the_gates(&mut self) {
        let refused = *self.tally.refused.lock().unwrap();
        let below = self.tally.below_tenure.load(Ordering::SeqCst);
        let whys = [
            What::GateAhead,
            What::GateBelowNaming,
            What::GateNotNamed,
            What::GateHeld,
            What::GateEmptiedFirst,
        ];
        for (what, n) in whys.into_iter().zip(refused) {
            self.counts.add(what, usize::try_from(n).expect("a count"));
        }
        // Rows are held until a first seal only in a world that began before the
        // arming: no other state holds an entry from before one.
        let held = self.counts.of(What::GateHeld);
        assert!(
            held == 0 || self.before.is_some(),
            "seed {}: {held}",
            self.seed
        );
        self.counts.add(
            What::GateBelowTenure,
            usize::try_from(below).expect("a count"),
        );
        let barred = self.tally.barred_writes.load(Ordering::SeqCst);
        self.counts
            .add(What::GateBarred, usize::try_from(barred).expect("a count"));
    }
}

/// A record the group acknowledged before the arming.
fn planted(seed: u64, key: &Key, offset: u64) -> ReplOp {
    ReplOp::Append {
        key: key.name.clone(),
        offset,
        seq: offset,
        record: format!("s{seed}-before-{offset}").into_bytes(),
    }
}

/// One direction of a link: `to` takes what `from` sends, through its writer where
/// writes are gated, and answers a read as a node does on a link of an armed
/// cluster: with what its copy is. A link that keeps its frames keeps the writes and
/// loses the rest.
async fn link(
    from: Arc<PeerReplicaTransport>,
    to: Gate,
    wire: Arc<Wire>,
    mut rx: mpsc::UnboundedReceiver<PeerMessage>,
) {
    while let Some(frame) = rx.recv().await {
        let left = wire
            .budget
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |b| b.checked_sub(1));
        if left.is_err() {
            wire.stalled.store(true, Ordering::SeqCst);
        }
        if wire.stalled.load(Ordering::SeqCst) {
            continue;
        }
        if let Some(kept) = wire.kept.lock().unwrap().as_mut() {
            if let PeerMessage::Replicate {
                req_id, epoch, op, ..
            } = frame
            {
                kept.push((req_id, epoch, op));
            }
            continue;
        }
        match frame {
            PeerMessage::Replicate {
                req_id, epoch, op, ..
            } if to.on => {
                // The writer answers when it has decided the write, with whatever
                // else was queued: the link goes on meanwhile. A writer that is gone
                // by then answers nothing, as a process that died.
                let (taken, from) = (to.enqueue(epoch, op), from.clone());
                let held = Tripwire(to.tally.clone());
                tokio::spawn(async move {
                    let _held = held;
                    if let Ok(taken) = taken.await {
                        from.complete_ack(req_id, taken);
                    }
                });
            }
            PeerMessage::Replicate {
                req_id, epoch, op, ..
            } => {
                let taken = to.take(&[(epoch, op)]);
                from.complete_ack(req_id, taken[0]);
            }
            PeerMessage::ReplicaReadVouched {
                req_id, key, after, ..
            } => {
                let page = vouched_page(&to.copy.lock().unwrap(), &key, after);
                from.complete_read_vouched(req_id, page);
            }
            PeerMessage::ReplicaGroupKeys {
                req_id,
                group,
                after,
                max_bytes,
            } => {
                let mut copy = to.copy.lock().unwrap();
                let page = listing_page(&mut copy, group, &after, max_bytes);
                from.complete_group_keys(req_id, page);
            }
            _ => {}
        }
    }
}

/// One seed's schedule. What it counted, and whether the holder served every key
/// once every link was back.
async fn run(seed: u64, steps: usize) -> (Counts, bool) {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut world = World::start(seed, &mut rng);
    for _ in 0..steps {
        world.step(&mut rng).await;
    }
    // What the last step's read allowed is sealed before the end: a seal that lands
    // right before the last read is held to the same as any other.
    for epoch in std::mem::take(&mut world.owed) {
        world.seal(epoch);
    }
    world.reap();
    let served = world.heal_and_read().await;
    // A task that answers a link's write and is ready to run gets its turn before
    // the last look. One that becomes ready later can still panic unseen: the look
    // at the end is as good as one turn makes it.
    tokio::task::yield_now().await;
    world.reap();
    if !served {
        println!(
            "seed {seed} not served at the end: {}; {}",
            world.why_not_served(),
            world.the_nodes_now().await
        );
    }
    world.count_the_gates();
    (world.counts, served)
}

/// How many seeds a run sweeps, from 1 up. `MQTTD_SIM_SEEDS=N` widens it, as for
/// the other seeded sweeps, and `MQTTD_SIM_FROM=M` begins it at seed M. To look at
/// one seed, set both to it.
const SEED_SWEEP: u64 = 500;

/// Across seeded schedules over three keys of one group, with acknowledgements,
/// removals, carries, seals and emptied copies among the lease moves, cuts, stalls,
/// late frames, restarts and one lost store: no offset is acknowledged twice, the
/// holder at the present epoch never serves a key without everything that was
/// acknowledged and not let go, nothing a counted truncation let go is served again,
/// a seal finds the group carried, and no copy is emptied that the lease state still
/// names for an epoch it stood for.
#[tokio::test(start_paused = true)]
async fn nothing_is_lost_or_served_again_across_seeded_schedules_over_several_keys() {
    let sweep = std::env::var("MQTTD_SIM_SEEDS")
        .ok()
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(SEED_SWEEP);
    let from = std::env::var("MQTTD_SIM_FROM")
        .ok()
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(1);
    assert!(
        (1..=sweep).contains(&from),
        "MQTTD_SIM_FROM={from} is not a seed of a sweep up to {sweep}: to look at one \
         seed, set MQTTD_SIM_SEEDS to it as well"
    );
    let mut total = Counts::default();
    let mut unserved = Vec::new();
    for seed in from..=sweep {
        let (counts, served) = run(seed, 200).await;
        if !served {
            unserved.push(seed);
        }
        total.take_in(&counts);
    }
    println!("seeds {from} to {sweep}: {total:?}");
    // With every link joined the holder serves every key and takes a write to each,
    // in every seed: each that does not is printed with its reason above.
    assert!(
        unserved.is_empty(),
        "the holder did not serve at the end of seeds {unserved:?}"
    );
    assert!(
        total.of(What::Moves) > 0 && total.of(What::Acknowledged) > 0,
        "{total:?}"
    );
    let n = usize::try_from(sweep + 1 - from).expect("a count of seeds");
    if n >= 100 {
        holds_the_floors(&total, n);
    }
}

/// The schedules do what they are meant to, per seed, so that a wider or a narrower
/// sweep is held to the same: each floor is about half of what a sweep of 5,000
/// counted. A handful of seeds is held only to having moved the group and
/// acknowledged something.
fn holds_the_floors(total: &Counts, n: usize) {
    // How many of each a seed makes at the least: a number, over a number of seeds.
    let floors = [
        // Within the schedule: the three writes after every heal are not in these.
        (What::Acknowledged, 7, 2),
        (What::AcknowledgedAlone, 3, 5),
        (What::AcknowledgedUngated, 2, 1),
        (What::Refused, 10, 1),
        (What::Attempts, 2, 5),
        // Within the schedule too: the reads of the heal are not in these.
        (What::Served, 10, 3),
        (What::RecordsServed, 5, 1),
        (What::Moves, 6, 1),
        // A seal is owed for a step, and read by a drawn node over links that may be
        // cut; some land after the group has moved on from the epoch they name.
        (What::Seals, 1, 2),
        (What::SealsBehind, 1, 4),
        // Shown by the copies that were asked alone.
        (What::RecordsSealed, 4, 3),
        (What::Restarts, 2, 1),
        (What::StoresLost, 1, 6),
        (What::TruncationsCounted, 2, 5),
        (What::TruncationsLazy, 1, 5),
        (What::Removals, 1, 4),
        (What::RemovalsCounted, 1, 12),
        (What::Carried, 1, 1),
        // A store that was lost, on a node that then holds the group with nothing
        // left to read.
        (What::Refilled, 1, 50),
        (What::NothingToCarry, 2, 5),
        (What::CarriesWaiting, 3, 1),
        (What::RecordsCarried, 6, 1),
        (What::LateWrites, 3, 4),
        (What::Strays, 3, 4),
        // One seed in five begins before an arming, and some of those end held.
        (What::Exits, 1, 60),
        (What::CopiesEmptied, 1, 6),
        (What::StampsCleared, 1, 12),
        // A copy no set names whose fence is at the group's present epoch: rare.
        (What::CopiesKept, 1, 150),
        (What::GateAhead, 4, 1),
        (What::GateNotNamed, 1, 6),
        (What::GateHeld, 1, 1),
        (What::GateEmptiedFirst, 1, 8),
        (What::GateBelowTenure, 1, 1),
        // A store that was lost and waits for its lease state.
        (What::GateBarred, 1, 17),
    ];
    for (what, over, per) in floors {
        // A floor says something where the sweep expects a count well above it:
        // twice eight or more. A rare one is held only by a wide sweep.
        if n * over < 8 * per {
            continue;
        }
        assert!(
            total.of(what) * per > over * n,
            "{what:?}: fewer than {over} in {per} seeds: {total:?}"
        );
    }
}
