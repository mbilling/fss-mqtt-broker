//! Seeded schedules over five real stores that read agreed replica sets (ADR 0094).
//!
//! Each seed draws a schedule of steps: the lease group gives the group to a node over
//! a set, also one no planner would propose, or seals it; a node applies the lease
//! state as far as the lease group has got, and until then is behind on a move or on
//! a seal alike; a node appends or reads; a link is cut, stalled after a few frames,
//! or joined; a node restarts, with its store or, once, without it. The lease group here
//! does not hold a group back while its old set cannot be read, as a real leader
//! would (D3): the store is what has to refuse.
//!
//! What is checked: no offset is acknowledged twice, and whenever the holder at the
//! lease state's present epoch serves the key, it serves every append that was ever
//! acknowledged, by any holder, at the offset it was acknowledged at.

use super::partition::{Cluster, Store, NAMES};
use super::*;
use crate::cluster_store::{read_carried, seals_for};
use crate::lease_raft::{LeaseRequest, SetChange};
use crate::node_registry::raft_id;
use mqtt_storage::repl::ReplError;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

pub(super) struct Rng(pub(super) u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    pub(super) fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() % (n as u64)).expect("below a usize")
    }
}

/// One direction of a link.
pub(super) struct Wire {
    /// It takes frames and does nothing with them.
    pub(super) stalled: AtomicBool,
    /// How many frames it still carries before it stalls.
    pub(super) budget: AtomicU32,
}

/// What a run counts, to show that the schedules do what they are meant to.
#[derive(Default, Debug)]
struct Counts {
    acknowledged: usize,
    refused: usize,
    served_by_the_present_holder: usize,
    moves: usize,
    seals: usize,
    /// Seals that took effect at an epoch the group had left by then.
    seals_behind: usize,
    restarts: usize,
    stores_lost: usize,
}

struct World {
    seed: u64,
    cluster: Cluster,
    /// Each node's store: replaced at a restart.
    stores: Vec<Store>,
    wires: BTreeMap<(usize, usize), Arc<Wire>>,
    /// Every append that was acknowledged: its offset and its record.
    acked: BTreeMap<u64, Vec<u8>>,
    /// A store has been lost in this run: sets of one are not placed, and no second
    /// store is lost. Either would lose what was acknowledged, by the operator's
    /// choice of a set that could not afford it.
    may_lose_a_store: bool,
    counts: Counts,
    appends: u64,
    /// How many states the lease group has committed: a node's cell holds the number
    /// of the one it has applied.
    committed: u64,
    /// The epochs a read of the records allowed a seal at, which the lease group has
    /// not applied yet. They are applied after the next step, whatever that step did
    /// to the group.
    owed: Vec<Epoch>,
}

impl World {
    fn start(seed: u64) -> Self {
        let cluster = Cluster::start(3);
        cluster.leases.lock().unwrap().gives_on_demand = false;
        let stores = cluster
            .members
            .iter()
            .map(|m| cluster.store_for(m))
            .collect();
        let mut world = Self {
            seed,
            cluster,
            stores,
            wires: BTreeMap::new(),
            acked: BTreeMap::new(),
            may_lose_a_store: seed.is_multiple_of(3),
            counts: Counts::default(),
            appends: 0,
            committed: 0,
            owed: Vec::new(),
        };
        for from in 0..NAMES.len() {
            for to in 0..NAMES.len() {
                world.join(from, to);
            }
        }
        world
    }

    /// The link from `from` to `to` is up and carries everything.
    fn join(&mut self, from: usize, to: usize) {
        if from == to {
            return;
        }
        let wire = Arc::new(Wire {
            stalled: AtomicBool::new(false),
            budget: AtomicU32::new(u32::MAX),
        });
        let (tx, rx) = mpsc::unbounded_channel();
        let (sender, receiver) = (&self.cluster.members[from], &self.cluster.members[to]);
        let proto = crate::peer::PROTO_AGREED_SETS;
        (sender.transport).register_with_proto(receiver.id.clone(), tx, proto);
        tokio::spawn(carry(
            sender.transport.clone(),
            receiver.copy.clone(),
            wire.clone(),
            rx,
        ));
        self.wires.insert((from, to), wire);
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

    /// The lease group gives the group to `set`, its first node the holder.
    fn place(&mut self, set: &[usize]) {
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
        if placed.is_some_and(|lease| lease.epoch > expect) {
            self.committed += 1;
            let state = leases.state.clone();
            leases.at.insert(self.committed, state);
            self.counts.moves += 1;
        }
    }

    /// The lease group seals the group at `epoch`: its holder has carried the key.
    fn seal(&mut self, epoch: Epoch) {
        let mut leases = self.cluster.leases.lock().unwrap();
        let before = leases.state.clone();
        leases.state.apply(&LeaseRequest::Seal {
            seals: vec![(self.cluster.group, epoch)],
        });
        if leases.state != before {
            self.committed += 1;
            let state = leases.state.clone();
            leases.at.insert(self.committed, state);
            self.counts.seals += 1;
            let present = before.get(self.cluster.group).map(|lease| lease.epoch);
            let behind = present.is_some_and(|present| present != epoch);
            self.counts.seals_behind += usize::from(behind);
        }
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
        let Some(applied) = *self.cluster.members[node].lease.lock().unwrap() else {
            return false;
        };
        let leases = self.cluster.leases.lock().unwrap();
        let group = self.cluster.group;
        let seen = leases.at.get(&applied).and_then(|state| state.get(group));
        let holds = seen.is_some_and(|lease| lease.holder == raft_id(&nid(NAMES[node])));
        holds && seen == leases.state.get(group)
    }

    async fn append(&mut self, node: usize) {
        self.appends += 1;
        let record = format!("s{}-{}", self.seed, self.appends).into_bytes();
        let key = self.cluster.key.clone();
        match self.stores[node].append(&key, record.clone()).await {
            Ok(offset) => {
                let twice = self.acked.insert(offset, record);
                assert!(
                    twice.is_none(),
                    "seed {}: offset {offset} was acknowledged twice, the second time by {}",
                    self.seed,
                    NAMES[node]
                );
                self.counts.acknowledged += 1;
                self.carried(node).await;
            }
            Err(ReplError::NoQuorum | ReplError::UnderReplicated { .. }) => {
                self.counts.refused += 1;
            }
            Err(ReplError::NotOwner) => {}
            Err(other) => panic!("seed {}: an append answered {other:?}", self.seed),
        }
    }

    /// Read the key at `node`. Whether it was served.
    async fn read(&mut self, node: usize) -> bool {
        let present = self.is_the_present_holder(node);
        let key = self.cluster.key.clone();
        let Ok(served) = self.stores[node].read(&key, 0, 100_000).await else {
            return false;
        };
        // A node that the lease state has moved on from may serve what it has: only
        // the present holder is held to everything that was acknowledged.
        if present {
            let served: BTreeMap<u64, &[u8]> = served
                .iter()
                .map(|e| (e.offset, e.record.as_slice()))
                .collect();
            for (offset, record) in &self.acked {
                assert_eq!(
                    served.get(offset).copied(),
                    Some(record.as_slice()),
                    "seed {}: {} holds the group at the present epoch and does not serve \
                     what was acknowledged at offset {offset}",
                    self.seed,
                    NAMES[node]
                );
            }
            self.counts.served_by_the_present_holder += 1;
            self.carried(node).await;
        }
        true
    }

    /// `node` has served the key. If it holds the group at the present epoch it
    /// carries the group. Then another node reads the records, as a lease leader that
    /// is not the holder does: its own copy directly and the others over its links as
    /// the schedule has them. What that allows is owed, and sealed after the next
    /// step: the group can have moved by then, and the seal names the epoch the
    /// record does.
    ///
    /// A carry whose record reached no quorum can still be followed by a seal: the
    /// record on a copy that was read is as true. One that wrote no record leaves
    /// only what earlier records allow. The world has one key, which the holder has
    /// just served, so the carry itself takes no client key over here: that a group's
    /// other keys are carried is the store tests' to show.
    async fn carried(&mut self, node: usize) {
        if !self.is_the_present_holder(node) || self.seed.is_multiple_of(2) {
            return;
        }
        let group = self.cluster.group;
        let _ = self.stores[node].carry_group(group).await;
        let state = self.cluster.leases.lock().unwrap().state.clone();
        let reader = &self.cluster.members[(node + 1) % NAMES.len()];
        let (links, copy, me) = (&reader.transport, &reader.copy, &reader.id);
        let read = read_carried(links, copy, me, &state, &[group]).await;
        let allowed = seals_for(&state, &read.reports);
        self.owed
            .extend(allowed.into_iter().map(|(_, epoch)| epoch));
    }

    /// `node` starts again. With `lost`, on a store that has lost its rows: it gets
    /// its fences from the lease state before it opens, and no stamp.
    fn restart(&mut self, node: usize, lost: bool) {
        if lost {
            let group = self.cluster.group;
            let epoch = self.lease().map_or(0, |(_, epoch)| epoch);
            let mut copy = ReplicaState::new();
            assert!(copy.fill_fences(|g| if g == group { epoch } else { 0 }));
            *self.cluster.members[node].copy.lock().unwrap() = copy;
            self.apply(node);
            self.counts.stores_lost += 1;
        }
        self.stores[node] = self.cluster.store_for(&self.cluster.members[node]);
        self.counts.restarts += 1;
    }

    /// One step of the schedule, and after it the seals an earlier read allowed.
    async fn step(&mut self, rng: &mut Rng) {
        let owed = std::mem::take(&mut self.owed);
        self.act(rng).await;
        for epoch in owed {
            self.seal(epoch);
        }
    }

    /// What one step does.
    async fn act(&mut self, rng: &mut Rng) {
        let node = rng.below(NAMES.len());
        let other = (node + 1 + rng.below(NAMES.len() - 1)) % NAMES.len();
        match rng.below(100) {
            0..=19 => self.append(node).await,
            // The holder as the lease group has it appends; half the time it has
            // applied the lease state first.
            20..=44 => {
                if let Some((holder, _)) = self.lease() {
                    if rng.below(2) == 0 {
                        self.apply(holder);
                    }
                    self.append(holder).await;
                }
            }
            45..=54 => {
                self.read(node).await;
            }
            55..=60 => {
                // A set of one to three, or two to three once a store may be lost.
                let least = if self.may_lose_a_store { 2 } else { 1 };
                let size = least + rng.below(4 - least);
                let mut set = vec![node];
                while set.len() < size {
                    let more = rng.below(NAMES.len());
                    if !set.contains(&more) {
                        set.push(more);
                    }
                }
                self.place(&set);
            }
            61..=74 => self.apply(node),
            75..=80 => {
                let sender = &self.cluster.members[node];
                sender.transport.fail_node(&nid(NAMES[other]));
            }
            81..=85 => {
                let frames = u32::try_from(rng.below(6)).expect("a few frames");
                self.wires[&(node, other)]
                    .budget
                    .store(frames, Ordering::SeqCst);
            }
            86..=95 => self.join(node, other),
            96..=98 => self.restart(node, false),
            _ => {
                if self.may_lose_a_store && self.counts.stores_lost == 0 {
                    self.restart(node, true);
                }
            }
        }
    }

    /// Every link is joined, every node applies the lease state, and the holder
    /// reads. Whether it served.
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
            // Past the moment a member that was slow to answer is left alone for.
            tokio::time::sleep(super::super::takeover::FENCE_RETRY).await;
            if self.read(holder).await {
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
            "{} at epoch {epoch}: {why:?}, stores lost {}",
            NAMES[holder], self.counts.stores_lost
        )
    }
}

/// One direction of a link: `to`'s copy takes what `from` sends, and answers a read
/// as a node does on a link of an armed cluster: with what its copy is.
async fn carry(
    from: Arc<PeerReplicaTransport>,
    to: Arc<Mutex<ReplicaState>>,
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
        match frame {
            PeerMessage::Replicate {
                req_id, epoch, op, ..
            } => {
                let accepted = to.lock().unwrap().apply(epoch, &op);
                from.complete_ack(req_id, accepted);
            }
            PeerMessage::ReplicaReadVouched {
                req_id, key, after, ..
            } => {
                let page = vouched_page(&to.lock().unwrap(), &key, after);
                from.complete_read_vouched(req_id, page);
            }
            PeerMessage::ReplicaGroupKeys {
                req_id,
                group,
                after,
                max_bytes,
            } => {
                let mut copy = to.lock().unwrap();
                let page = listing_page(&mut copy, group, &after, max_bytes);
                from.complete_group_keys(req_id, page);
            }
            _ => {}
        }
    }
}

/// One seed's schedule. What it counted, and whether the holder served the key once
/// every link was back.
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
    (world.counts, served)
}

/// How many seeds a run sweeps, from 1 up. `MQTTD_SIM_SEEDS=N` widens it, as for
/// the other seeded sweeps.
const SEED_SWEEP: u64 = 400;

/// Seeds whose schedule fails when one rule is taken out, each found by a sweep with
/// that rule removed. They are run whatever the sweep is: 1, no fence is sent to the
/// members; 21, the holder's own epoch is not read; 24, one other member is taken for
/// enough to read an epoch; 33, an own copy that does not vouch counts; 228, a peer that
/// does not vouch counts; 1551, a write that the holder's own copy refused goes to
/// the followers. A change to the steps a seed draws moves these, and they have to be
/// found again.
///
/// Checked again when the schedules began to carry for real (ADR 0094 T8, step 17),
/// with each rule taken out as it could be reconstructed: every rule but the last is
/// still caught by one of the six, though not always by the seed named for it (the
/// second by 33, the fifth by 21), and the last by no seed up to 2,500. That was so
/// before that change too. The last rule is held by unit tests of the log, which
/// fail with it taken out (`a_write_the_holders_copy_did_not_take_is_not_counted_
/// and_goes_to_nobody` among them). The list stands until each rule is taken out
/// again and its seed found anew (step 20 of that task).
const SEEDS_THAT_CAUGHT_A_RULE: [u64; 6] = [1, 21, 24, 33, 228, 1551];

/// Across seeded schedules of lease moves, cuts, stalls, restarts and one lost store:
/// no offset is acknowledged twice, and the holder at the present epoch never serves
/// the key without everything that was acknowledged.
///
/// Two rules this cannot show, because its steps run one after the other and nothing
/// is on its way between them: the fence on the holder's own copy, which the
/// takeover's own re-commit would raise before anything else reached the copy; and
/// that a member is read only after it answered the fence. The tests of the takeover
/// show those.
#[tokio::test(start_paused = true)]
async fn nothing_acknowledged_is_missing_across_seeded_schedules() {
    let sweep = std::env::var("MQTTD_SIM_SEEDS")
        .ok()
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(SEED_SWEEP);
    let seeds: std::collections::BTreeSet<u64> =
        (1..=sweep).chain(SEEDS_THAT_CAUGHT_A_RULE).collect();
    let mut total = Counts::default();
    let mut served_at_the_end = 0;
    for seed in &seeds {
        let (counts, served) = run(*seed, 120).await;
        served_at_the_end += usize::from(served);
        total.acknowledged += counts.acknowledged;
        total.refused += counts.refused;
        total.served_by_the_present_holder += counts.served_by_the_present_holder;
        total.moves += counts.moves;
        total.seals += counts.seals;
        total.seals_behind += counts.seals_behind;
        total.restarts += counts.restarts;
        total.stores_lost += counts.stores_lost;
    }
    println!(
        "{} seeds: {total:?}, {served_at_the_end} served at the end",
        seeds.len()
    );
    // The schedules do what they are meant to: holders are acknowledged and refused,
    // the group moves and is sealed, nodes restart and stores are lost. Per seed, so
    // that a wider or a narrower sweep is held to the same. A handful of seeds is
    // held only to having moved the group and acknowledged something.
    let n = seeds.len();
    assert!(total.moves > 0 && total.acknowledged > 0, "{total:?}");
    if n >= 100 {
        assert!(
            total.acknowledged > 12 * n && total.refused > 10 * n,
            "{total:?}"
        );
        assert!(2 * total.served_by_the_present_holder > 3 * n, "{total:?}");
        // A seal is owed for a step and read by a node that is not the holder, over
        // links that may be cut: fewer land than when the holder sealed on the spot.
        assert!(total.moves > 5 * n && 4 * total.seals > 3 * n, "{total:?}");
        // Some land after the group has moved on from the epoch they name.
        assert!(50 * total.seals_behind > n, "{total:?}");
        assert!(
            total.restarts > 3 * n && 5 * total.stores_lost > n,
            "{total:?}"
        );
        // With every link joined the holder serves, but for a run that ends with a
        // copy only a catch-up could mend, which these nodes do not run: a copy with a
        // hole from a re-commit that stalled, where an earlier set was that node
        // alone; or a store that was lost. Each is printed with its reason above.
        assert!(
            served_at_the_end * 100 >= n * 97,
            "{served_at_the_end} of {n} served at the end"
        );
    }
}
