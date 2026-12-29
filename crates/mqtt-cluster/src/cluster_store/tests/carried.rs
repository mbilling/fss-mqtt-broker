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
//! In two seeds of three every write passes the gate a broker's writer puts it to
//! (ADR 0094 D4, D5): a node takes a write by what the lease state it has applied
//! says of it, the holder's own writes too, and a copy that has to be emptied first
//! is emptied by a step of its own, which also runs the pass that finds the copies
//! nothing names. In the third seed the copies take whatever their fence lets
//! through, as in the first world: the takeover's own rules then stand alone.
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
//! every key; a node that answers that it carried the group at the present epoch
//! holds every such record on its own copy; when a seal of an epoch takes effect,
//! the copy of the node that held the group at that epoch holds every such record
//! acknowledged under an earlier epoch, tagged at that epoch or later, which is what
//! a seal says: nothing below it needs to be read again; and a copy is emptied only
//! where no epoch the lease state still names its node at is one the copy stood for.
//!
//! A key is removed only while the lease state its node has applied holds an unsealed
//! chain. A removal under a sealed chain leaves no mark, and what that costs when a
//! member of the set misses it is a limit the decision record names; a schedule that
//! drew it would lose records by the operator's choice, as with a set of one.
//!
//! The lease group here does not hold a group back while its old set cannot be read,
//! as a real leader would (D3): the store is what has to refuse.

use super::partition::{Cluster, LeaseGroup, NAMES};
use super::schedules::Rng;
use super::*;
use crate::cluster_log::DurableWrite;
use crate::cluster_store::{grant_from_view, read_carried, seals_for, Carry, LeaseGrant};
use crate::lease_raft::{LeaseMap, LeaseRequest, SetChange};
use crate::node_registry::raft_id;
use mqtt_storage::repl::{DurabilityTier, LogEntry, ReplError};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

/// The lease a node reads from its own copy of the lease state: the state the world
/// says the node has applied. It also says how that state names the node and what
/// the node holds by it, which a takeover and a carry ask.
struct Applied {
    /// The number of the state the node has applied.
    cell: Arc<Mutex<Option<u64>>>,
    me: u64,
    leases: Arc<Mutex<LeaseGroup>>,
}

impl Applied {
    fn state(&self) -> Option<LeaseMap> {
        let applied = (*self.cell.lock().unwrap())?;
        self.leases.lock().unwrap().at.get(&applied).cloned()
    }
}

#[async_trait]
impl LeaseSource for Applied {
    async fn epoch_for(&self, group: GroupId) -> Result<Epoch, ReplError> {
        self.grant_for(group).await.map(|grant| grant.epoch)
    }

    async fn grant_for(&self, group: GroupId) -> Result<LeaseGrant, ReplError> {
        let Some(state) = self.state() else {
            return Err(ReplError::NotOwner);
        };
        grant_from_view(&state.view(group), self.me)
    }

    /// Every state of this world holds agreed sets, the one before the first lease
    /// too: the store asks the lease state who holds a group, and not placement.
    fn armed(&self) -> bool {
        self.state().is_none_or(|state| state.is_armed())
    }

    fn naming(&self, group: GroupId) -> Option<crate::lease_raft::Naming> {
        let state = self.state().unwrap_or_default();
        Some(state.naming(group, self.me))
    }

    fn held(&self, group: GroupId) -> Option<crate::lease_raft::Held> {
        self.state()?.held(group, self.me)
    }
}

type Store = GroupRoutedLog<Applied, Arc<PeerReplicaTransport>>;

/// What the gates of a run counted, and whom they asked to be emptied.
#[derive(Default)]
struct Tally {
    /// Writes the custody rules refused, by why
    /// ([`Gated::WHY`](crate::cluster_log::Gated::WHY)).
    refused: Mutex<[u64; 5]>,
    /// Writes below the tenure start of their group (D5).
    below_tenure: AtomicU32,
    /// The nodes whose copy a refusal asked to have emptied.
    asked: Mutex<BTreeSet<usize>>,
}

/// How a node takes a write: as a broker's writer does, by what the lease state the
/// node has applied says of it, or, with the gate off, by its fence alone.
#[derive(Clone)]
struct Gate {
    on: bool,
    node: usize,
    me: u64,
    /// The number of the state the node has applied.
    cell: Arc<Mutex<Option<u64>>>,
    leases: Arc<Mutex<LeaseGroup>>,
    copy: Arc<Mutex<ReplicaState>>,
    tally: Arc<Tally>,
}

fn key_of(op: &ReplOp) -> &str {
    match op {
        ReplOp::Append { key, .. } | ReplOp::Truncate { key, .. } | ReplOp::Remove { key } => key,
    }
}

impl Gate {
    /// The lease state the node has applied: an empty one before the first.
    fn state(&self) -> LeaseMap {
        let applied = *self.cell.lock().unwrap();
        let leases = self.leases.lock().unwrap();
        (applied.and_then(|n| leases.at.get(&n).cloned())).unwrap_or_default()
    }

    /// Take a batch of writes. Whether each was taken.
    fn take(&self, batch: &[(Epoch, ReplOp)]) -> Vec<bool> {
        if !self.on {
            let mut copy = self.copy.lock().unwrap();
            return (batch.iter())
                .map(|(epoch, op)| copy.apply(*epoch, op))
                .collect();
        }
        let state = self.state();
        // A write below the tenure start of its group is refused before the batch
        // is put together (D5).
        let admitted = |(epoch, op): &&(Epoch, ReplOp)| {
            let tenure = state.tenure_start(crate::placement::group_of_key(key_of(op)));
            if *epoch < tenure {
                self.tally.below_tenure.fetch_add(1, Ordering::SeqCst);
            }
            *epoch >= tenure
        };
        let ops: Vec<(Epoch, ReplOp)> = batch.iter().filter(admitted).cloned().collect();
        let custody = |group: GroupId| state.naming(group, self.me);
        let gated = ReplicaState::apply_batch_gated(&self.copy, 0, &ops, Some(&custody));
        for (sum, refused) in (self.tally.refused.lock().unwrap().iter_mut()).zip(gated.refused) {
            *sum += refused;
        }
        if !gated.empty.is_empty() {
            self.tally.asked.lock().unwrap().insert(self.node);
        }
        let mut taken = gated.accepted.into_iter();
        (batch.iter())
            .map(|(epoch, op)| {
                let tenure = state.tenure_start(crate::placement::group_of_key(key_of(op)));
                *epoch >= tenure && taken.next().unwrap_or(false)
            })
            .collect()
    }

    /// The node's own writer: every write of the holder to its own copy.
    fn writer(self) -> mpsc::UnboundedSender<DurableWrite> {
        let (tx, mut queued) = mpsc::unbounded_channel::<DurableWrite>();
        tokio::spawn(async move {
            while let Some((epoch, op, reply)) = queued.recv().await {
                let (mut batch, mut replies) = (vec![(epoch, op)], vec![reply]);
                while let Ok((epoch, op, reply)) = queued.try_recv() {
                    batch.push((epoch, op));
                    replies.push(reply);
                }
                for (reply, taken) in replies.into_iter().zip(self.take(&batch)) {
                    reply.send(taken);
                }
            }
        });
        tx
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
/// applied state, and the top it removed up to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Removed {
    node: usize,
    life: u64,
    applied: Option<u64>,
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
    Acknowledged,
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
    Restarts,
    StoresLost,
    TruncationsCounted,
    TruncationsLazy,
    Removals,
    /// Removals the same store then wrote over: their mark was counted.
    RemovalsCounted,
    Carried,
    Refilled,
    CarriesWaiting,
    /// Records a node that carried was held to on its own copy.
    RecordsCarried,
    /// Writes a link handed over late.
    LateWrites,
    /// Appends that reached a node the lease state does not name at their epoch.
    Strays,
    /// Copies that were emptied.
    CopiesEmptied,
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
}

#[derive(Default, Debug)]
struct Counts(BTreeMap<What, usize>);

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
    /// How many states the lease group has committed: a node's cell holds the number
    /// of the one it has applied.
    committed: u64,
    /// The node that held the group at each epoch.
    holders: BTreeMap<Epoch, usize>,
    /// The epochs a read of the records allowed a seal at, which the lease group has
    /// not applied yet. They are applied after the next step, whatever that step did
    /// to the group.
    owed: Vec<Epoch>,
}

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
    fn start(seed: u64) -> Self {
        let pairs = seed.is_multiple_of(4);
        let cluster = Cluster::start(if pairs { 2 } else { 3 });
        cluster.leases.lock().unwrap().gives_on_demand = false;
        let keys = keys_of(cluster.group);
        let mut world = Self {
            seed,
            stores: Vec::new(),
            lives: vec![0; NAMES.len()],
            wires: BTreeMap::new(),
            keys,
            gated: !seed.is_multiple_of(3),
            tally: Arc::default(),
            pairs,
            may_lose_a_store: seed % 3 == 1 || seed.is_multiple_of(6),
            lost: BTreeSet::new(),
            counts: Counts::default(),
            appends: 0,
            committed: 0,
            holders: BTreeMap::new(),
            owed: Vec::new(),
            cluster,
        };
        if world.gated {
            // A guarded copy keeps count of its rows, which the gate asks for.
            for member in &world.cluster.members {
                member.copy.lock().unwrap().count_rows();
            }
        }
        world.stores = (0..NAMES.len()).map(|node| world.store_for(node)).collect();
        for from in 0..NAMES.len() {
            for to in 0..NAMES.len() {
                world.join(from, to);
            }
        }
        world
    }

    /// How `node` takes a write.
    fn gate(&self, node: usize) -> Gate {
        let member = &self.cluster.members[node];
        Gate {
            on: self.gated,
            node,
            me: raft_id(&member.id),
            cell: member.lease.clone(),
            leases: self.cluster.leases.clone(),
            copy: member.copy.clone(),
            tally: self.tally.clone(),
        }
    }

    /// A store for `node` over its copy, its links and the lease state it has
    /// applied: the one it starts with, or its next life after a restart. Where
    /// writes are gated, its own writes pass the node's writer, as a broker's do.
    fn store_for(&self, node: usize) -> Store {
        let member = &self.cluster.members[node];
        let source = Applied {
            cell: member.lease.clone(),
            me: raft_id(&member.id),
            leases: self.cluster.leases.clone(),
        };
        let store = GroupRoutedLog::new(
            member.id.clone(),
            member.placement.clone(),
            member.transport.clone(),
            source,
            member.copy.clone(),
        )
        .with_agreed_sets(true);
        if !self.gated {
            return store;
        }
        let writer = self.gate(node).writer();
        (store.with_owner_writer(Arc::new(vec![writer]))).with_top_alone(true)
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
        tokio::spawn(link(links, gate, wire.clone(), rx));
        self.wires.insert((from, to), wire);
    }

    /// Every link from `from` begins to keep its frames: the node is slow to send.
    fn keep(&mut self, from: usize) {
        for to in (0..NAMES.len()).filter(|to| *to != from) {
            let mut kept = self.wires[&(from, to)].kept.lock().unwrap();
            kept.get_or_insert_with(Vec::new);
        }
    }

    /// Every link from `from` hands over the writes it kept, late: each link's in the
    /// order they came and as one batch. The links carry on as before.
    fn hand_over(&mut self, from: usize) {
        for to in (0..NAMES.len()).filter(|to| *to != from) {
            let kept = self.wires[&(from, to)].kept.lock().unwrap().take();
            let Some(kept) = kept.filter(|kept| !kept.is_empty()) else {
                continue;
            };
            let batch: Vec<(Epoch, ReplOp)> = (kept.iter())
                .map(|(_, epoch, op)| (*epoch, op.clone()))
                .collect();
            let taken = self.gate(to).take(&batch);
            let links = &self.cluster.members[from].transport;
            for ((req_id, _, _), taken) in kept.iter().zip(taken) {
                links.complete_ack(*req_id, taken);
            }
            self.counts.add(What::LateWrites, kept.len());
        }
    }

    /// The lease as the lease group has it: its holder and its epoch.
    fn lease(&self) -> Option<(usize, Epoch)> {
        let leases = self.cluster.leases.lock().unwrap();
        let lease = leases.state.get(self.cluster.group)?;
        let holder = (0..NAMES.len()).find(|n| raft_id(&nid(NAMES[*n])) == lease.holder);
        Some((
            holder.expect("a lease held by one of the five"),
            lease.epoch,
        ))
    }

    /// The lease state `node` has applied.
    fn applied(&self, node: usize) -> Option<LeaseMap> {
        let applied = (*self.cluster.members[node].lease.lock().unwrap())?;
        self.cluster
            .leases
            .lock()
            .unwrap()
            .at
            .get(&applied)
            .cloned()
    }

    /// The epoch `node` holds or knows the group at, by the state it has applied.
    fn epoch_at(&self, node: usize) -> Epoch {
        let lease = (self.applied(node)).and_then(|state| state.get(self.cluster.group));
        lease.map_or(0, |lease| lease.epoch)
    }

    /// The lease group gives the group to `set`, its first node the holder. Whether
    /// it did: a set that changes nothing is no move.
    fn place(&mut self, set: &[usize]) -> bool {
        let group = self.cluster.group;
        let mut leases = self.cluster.leases.lock().unwrap();
        let expect = leases.state.get(group).map_or(0, |lease| lease.epoch);
        let placed = leases.state.apply(&LeaseRequest::Place {
            names: (NAMES.iter())
                .map(|n| (raft_id(&nid(n)), (*n).to_owned()))
                .collect(),
            changes: vec![SetChange {
                group,
                expect,
                set: set.iter().map(|n| raft_id(&nid(NAMES[*n]))).collect(),
            }],
        });
        let Some(lease) = placed.filter(|lease| lease.epoch > expect) else {
            return false;
        };
        self.committed += 1;
        let state = leases.state.clone();
        leases.at.insert(self.committed, state);
        self.holders.insert(lease.epoch, set[0]);
        self.counts.add(What::Moves, 1);
        true
    }

    /// The lease group seals the group at `epoch`: a record says its holder carried
    /// it there.
    fn seal(&mut self, epoch: Epoch) {
        let changed = {
            let mut leases = self.cluster.leases.lock().unwrap();
            let before = leases.state.clone();
            leases.state.apply(&LeaseRequest::Seal {
                seals: vec![(self.cluster.group, epoch)],
            });
            if leases.state == before {
                None
            } else {
                self.committed += 1;
                let state = leases.state.clone();
                leases.at.insert(self.committed, state);
                Some(before.get(self.cluster.group).map(|lease| lease.epoch))
            }
        };
        if let Some(present) = changed {
            self.counts.add(What::Seals, 1);
            let behind = present.is_some_and(|present| present != epoch);
            self.counts.add(What::SealsBehind, usize::from(behind));
            self.sealed_holds(epoch);
        }
    }

    /// A seal of `epoch` took effect: nothing below it is read again. So the copy of
    /// the node that held the group at that epoch holds every record acknowledged
    /// under an earlier epoch and not let go, tagged at that epoch or later: its
    /// carry took each of them over, and its record says so. A copy that was lost or
    /// emptied since is not asked: what it held, the others of its set hold.
    fn sealed_holds(&mut self, epoch: Epoch) {
        let Some(holder) = self.holders.get(&epoch).copied() else {
            return;
        };
        let copy = self.cluster.members[holder].copy.lock().unwrap();
        if self.lost.contains(&holder) || copy.start_of(self.cluster.group) >= epoch {
            return;
        }
        let mut held_to = 0;
        for key in &self.keys {
            let held: BTreeMap<u64, (Epoch, Vec<u8>)> = (copy.epoch_entries(&key.name))
                .into_iter()
                .map(|e| (e.offset, (e.epoch, e.record)))
                .collect();
            let live = key.acked.range(key.maybe_gone + 1..);
            for (offset, (record, at)) in live.filter(|(_, (_, at))| *at < epoch) {
                let on_copy = held.get(offset);
                assert!(
                    on_copy.is_some_and(|(tag, bytes)| *tag >= epoch && bytes == record),
                    "seed {}: the group is sealed at epoch {epoch}, and the copy of {}, which \
                     held it then, does not hold offset {offset} of {} from epoch {at} under \
                     a tag of that epoch or later: {on_copy:?}",
                    self.seed,
                    NAMES[holder],
                    key.name
                );
                held_to += 1;
            }
        }
        drop(copy);
        self.counts.add(What::RecordsSealed, held_to);
    }

    /// `node` applies the lease state as far as the lease group has got. Its
    /// placement is told nothing: the store asks the lease state who holds the group.
    fn apply(&self, node: usize) {
        if self.lease().is_none() {
            return;
        }
        let member = &self.cluster.members[node];
        *member.lease.lock().unwrap() = Some(self.committed);
    }

    /// Whether `node` holds the group at the lease's present epoch by the state it
    /// has applied. It may be behind on a seal.
    fn is_the_present_holder(&self, node: usize) -> bool {
        let group = self.cluster.group;
        let seen = self.applied(node).and_then(|state| state.get(group));
        let holds = seen.is_some_and(|lease| lease.holder == raft_id(&nid(NAMES[node])));
        holds && seen == self.cluster.leases.lock().unwrap().state.get(group)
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
        let tier = DurabilityTier::Quorum;
        drop(self.stores[node].submit_tiered(&name, record, tier).await);
        self.counts.add(What::Attempts, 1);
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
        let named = (self.cluster.leases.lock().unwrap().state).naming(group, gate.me);
        if named.named_at.contains(&epoch) {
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
            "seed {}: {} took an append of epoch {epoch}, at which the lease state does              not name it",
            self.seed,
            NAMES[node]
        );
        self.counts.add(What::Strays, 1);
    }

    /// `node` acknowledged an append to key `k` at `offset`.
    fn acknowledged(&mut self, node: usize, k: usize, offset: u64, record: Vec<u8>) {
        let (seed, epoch) = (self.seed, self.epoch_at(node));
        let as_now = |top| Removed {
            node,
            life: self.lives[node],
            applied: *self.cluster.members[node].lease.lock().unwrap(),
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
        self.counts.add(What::Acknowledged, 1);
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

    /// `node` acknowledges key `k` up to `up_to`: counted, or the lazy way.
    async fn truncate(&mut self, node: usize, k: usize, up_to: u64, counted: bool) {
        let present = self.is_the_present_holder(node);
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
            // The mark can stand on this node's own copy all the same.
            Err(ReplError::NoQuorum | ReplError::UnderReplicated { .. }) => {
                key.maybe_gone = key.maybe_gone.max(up_to);
            }
            // A node the group has left, whose log ends below that record.
            Err(ReplError::Backend(_)) if counted && !present => {}
            Err(other) => panic!("seed {}: a truncation answered {other:?}", self.seed),
        }
    }

    /// `node` removes key `k`, while the lease state it has applied holds an
    /// unsealed chain for the group: the removal then keeps a mark at the key's top.
    async fn remove(&mut self, node: usize, k: usize) {
        let group = self.cluster.group;
        let chained = (self.applied(node)).is_some_and(|state| state.chain_len(group) > 0);
        if !chained {
            return;
        }
        // What the node serves of the key is what its removal lets go.
        let Some(served) = self.read_key(node, k).await else {
            return;
        };
        let name = self.keys[k].name.clone();
        let mark = (self.cluster.members[node].copy.lock().unwrap()).watermark(&name);
        let top = served.last().map_or(mark, |entry| entry.offset.max(mark));
        let answer = self.stores[node].remove(&name).await;
        let removed = match answer {
            Ok(()) => Some(Removed {
                node,
                life: self.lives[node],
                applied: *self.cluster.members[node].lease.lock().unwrap(),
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
        self.counts.add(What::Served, 1);
        self.counts.add(What::RecordsServed, held_to);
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
            Carry::Waiting { .. } => return self.counts.add(What::CarriesWaiting, 1),
            Carry::NotHolder | Carry::Nothing | Carry::Moved => return,
        };
        let present = self.lease().is_some_and(|(_, present)| present == epoch);
        if !present || !self.is_the_present_holder(node) {
            return;
        }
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
        let state = self.cluster.leases.lock().unwrap().state.clone();
        let member = &self.cluster.members[reader];
        let (links, copy, me) = (&member.transport, &member.copy, &member.id);
        let read = read_carried(links, copy, me, &state, &[group]).await;
        let allowed = seals_for(&state, &read.reports);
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
    /// vouches for nothing at or below it.
    fn empty(&mut self, node: usize) {
        if !self.gated {
            return;
        }
        let (group, gate) = (self.cluster.group, self.gate(node));
        let state = gate.state();
        let custody = |group: GroupId| state.naming(group, gate.me);
        let facts = |copy: &ReplicaState| {
            let stamped = copy.caught_up_set(group).is_some_and(|set| !set.is_empty());
            (copy.start_of(group), copy.group_fence(group), stamped)
        };
        let before = facts(&gate.copy.lock().unwrap());
        self.tally.asked.lock().unwrap().remove(&node);
        let rows = crate::custody::purge(&gate.copy, &custody, group, &|| true);
        let after = facts(&gate.copy.lock().unwrap());
        let (start, fence, _) = before;
        let now = (self.cluster.leases.lock().unwrap())
            .state
            .naming(group, gate.me);
        if rows == 0 && after == before {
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
        self.counts.add(What::CopiesEmptied, 1);
    }

    /// `node` starts again. With `lost`, on a store that has lost its rows: it gets
    /// its fences from the lease state before it opens, and no stamp.
    fn restart(&mut self, node: usize, lost: bool) {
        if lost {
            let group = self.cluster.group;
            let epoch = self.lease().map_or(0, |(_, epoch)| epoch);
            let mut copy = ReplicaState::new();
            assert!(copy.fill_fences(|g| if g == group { epoch } else { 0 }));
            if self.gated {
                copy.count_rows();
            }
            *self.cluster.members[node].copy.lock().unwrap() = copy;
            self.apply(node);
            self.lost.insert(node);
            self.counts.add(What::StoresLost, 1);
        }
        self.lives[node] += 1;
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
                if self.may_lose_a_store && self.lost.is_empty() {
                    self.restart(node, true);
                }
            }
        }
    }

    /// Every link is joined, every node applies the lease state and empties its copy
    /// where that state says so, and the holder reads every key. Whether it served
    /// them all.
    async fn heal_and_read(&mut self) -> bool {
        for from in 0..NAMES.len() {
            for to in 0..NAMES.len() {
                self.join(from, to);
            }
            self.apply(from);
        }
        let Some((holder, _)) = self.lease() else {
            return false;
        };
        for _ in 0..3 {
            // A copy that is named again is emptied before it takes a write, and
            // only a write that was refused asks for that: so again at every turn.
            for node in 0..NAMES.len() {
                self.empty(node);
            }
            // Past the moment a member that was slow to answer is left alone for.
            tokio::time::sleep(super::super::takeover::FENCE_RETRY).await;
            if self.read_all(holder).await {
                return true;
            }
        }
        false
    }

    /// Why the holder does not serve, by the refusals its store has recorded.
    fn why_not_served(&self) -> String {
        let Some((holder, epoch)) = self.lease() else {
            return "no lease".to_owned();
        };
        let why: Vec<&str> = (refusals(&self.stores[holder]).iter())
            .map(|(_, why)| why.as_str())
            .collect();
        format!(
            "{} at epoch {epoch}: {why:?}, stores lost {:?}, gated {}",
            NAMES[holder], self.lost, self.gated
        )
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
        // No rows are held until a first seal here: no state of this world holds an
        // entry from before an arming.
        assert_eq!(self.counts.of(What::GateHeld), 0, "seed {}", self.seed);
        self.counts.add(
            What::GateBelowTenure,
            usize::try_from(below).expect("a count"),
        );
    }
}

/// One direction of a link: `to` takes what `from` sends as its gate has it, and
/// answers a read as a node does on a link of an armed cluster: with what its copy
/// is. A link that keeps its frames keeps the writes and loses the rest.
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
    let mut world = World::start(seed);
    for _ in 0..steps {
        world.step(&mut rng).await;
    }
    // What the last step's read allowed is sealed before the end: a seal that lands
    // right before the last read is held to the same as any other.
    for epoch in std::mem::take(&mut world.owed) {
        world.seal(epoch);
    }
    let served = world.heal_and_read().await;
    if !served {
        println!(
            "seed {seed} not served at the end: {}",
            world.why_not_served()
        );
    }
    world.count_the_gates();
    (world.counts, served)
}

/// How many seeds a run sweeps, from 1 up. `MQTTD_SIM_SEEDS=N` widens it, as for
/// the other seeded sweeps.
const SEED_SWEEP: u64 = 300;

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
    let mut total = Counts::default();
    let mut served_at_the_end = 0;
    for seed in 1..=sweep {
        let (counts, served) = run(seed, 200).await;
        served_at_the_end += usize::from(served);
        total.take_in(&counts);
    }
    println!("{sweep} seeds: {total:?}, {served_at_the_end} served at the end");
    assert!(
        total.of(What::Moves) > 0 && total.of(What::Acknowledged) > 0,
        "{total:?}"
    );
    let n = usize::try_from(sweep).expect("a count of seeds");
    if n >= 100 {
        holds_the_floors(&total, n);
        // With every link joined the holder serves every key, but for a run that
        // ends with a copy only a catch-up could mend, which these nodes do not run.
        // Each is printed with its reason above.
        assert!(
            served_at_the_end * 100 >= n * 97,
            "{served_at_the_end} of {n} served at the end"
        );
    }
}

/// The schedules do what they are meant to, per seed, so that a wider or a narrower
/// sweep is held to the same: each floor is about half of what a sweep of 2,500
/// counted. A handful of seeds is held only to having moved the group and
/// acknowledged something.
fn holds_the_floors(total: &Counts, n: usize) {
    // How many of each a seed makes at the least: a number, over a number of seeds.
    let floors = [
        (What::Acknowledged, 3, 1),
        (What::Refused, 10, 1),
        (What::Attempts, 2, 1),
        (What::Served, 4, 1),
        (What::RecordsServed, 3, 1),
        (What::Moves, 6, 1),
        // A seal is owed for a step, and read by a drawn node over links that may be
        // cut; some land after the group has moved on from the epoch they name.
        (What::Seals, 1, 2),
        (What::SealsBehind, 1, 4),
        (What::RecordsSealed, 1, 2),
        (What::Restarts, 2, 1),
        (What::StoresLost, 1, 5),
        (What::TruncationsCounted, 1, 3),
        (What::TruncationsLazy, 1, 6),
        (What::Removals, 2, 5),
        (What::RemovalsCounted, 1, 12),
        (What::Carried, 1, 1),
        // A store that was lost, on a node that then holds the group with nothing
        // left to read.
        (What::Refilled, 1, 50),
        (What::CarriesWaiting, 3, 1),
        (What::RecordsCarried, 3, 1),
        (What::LateWrites, 4, 5),
        (What::Strays, 3, 4),
        (What::CopiesEmptied, 1, 4),
        // A copy no set names whose fence is at the group's present epoch: rare.
        (What::CopiesKept, 1, 500),
        (What::GateAhead, 3, 1),
        (What::GateNotNamed, 1, 6),
        (What::GateEmptiedFirst, 1, 10),
        (What::GateBelowTenure, 1, 1),
    ];
    for (what, over, per) in floors {
        assert!(
            total.of(what) * per > over * n,
            "{what:?}: fewer than {over} in {per} seeds: {total:?}"
        );
    }
}
