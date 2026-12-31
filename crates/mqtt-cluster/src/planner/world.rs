//! A seeded world for the planner's rule alone (ADR 0094 D3). No store, no wire and
//! no clock: nodes that die and come back, stores that lose their fences and get
//! them again, nodes that leave, leaders that change, and requests that land late.
//!
//! The world keeps what is so: who lives, whose store has its fences, from which
//! epoch each copy stands, and which holder has carried its group. It tells the
//! planner what a lease leader would know of that, a little behind, plans one round
//! each tick, and applies what is planned to the one lease state. A carry is
//! modelled: where the store's read rule finds the group readable from the copies
//! as they truly are, the holder leaves its record a few ticks later.
//!
//! What it holds the planner to. No request is one the lease state refuses, and
//! every state keeps the lease state's invariants. A set the planner names could be
//! read from the true copies, unless a store changed that the leader had not heard
//! of yet. A node that newly enters a set could be named in truth. A seal names an
//! epoch whose carry finished. A dead holder's group moves or is held with a reason. And when everything has healed, every group whose
//! epochs can still be read ends at the set the ring wishes for, with an empty
//! chain and every copy vouching; a group that lost what only lost stores held
//! is held to the end, by name.

use super::rule::{plan, Hold, Mode, Plan, Round, Why};
use super::{Facts, Look};
use crate::cluster_log::CopyFacts;
use crate::cluster_store::{first_unread, Report, Said};
use crate::invariants::{check_agreed, check_lease_step};
use crate::lease::Epoch;
use crate::lease_raft::{Counted, GroupId, LeaseMap, LeaseRequest, LeaseVersion, RaftNodeId};
use crate::node_registry::raft_id;
use crate::NodeId;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

const NAMES: [&str; 7] = ["a", "b", "c", "d", "e", "f", "g"];

/// Ticks of a schedule, before everything heals.
const SCHEDULE_TICKS: u32 = 300;
/// Ticks the healed world is given to come to rest.
const HEAL_TICKS: u32 = 900;
/// Ticks without a request after which the healed world counts as at rest.
const REST_TICKS: u32 = 60;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() % (n as u64)).expect("below a usize")
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn ticks(&mut self, from: u32, to: u32) -> u32 {
        from + u32::try_from(self.below((to - from + 1) as usize)).expect("a few ticks")
    }
}

/// What a sweep counts, so that a kind of step that is never drawn fails the test.
#[derive(Debug, Default, Clone)]
struct Counts {
    whys: BTreeMap<Why, usize>,
    /// How often a group came to be held, by the kind of hold.
    holds: BTreeMap<&'static str, usize>,
    seals: usize,
    /// Changes checked against the true copies.
    read: usize,
    /// Changes not checked: a store had changed that the leader had not heard of.
    unheard: usize,
    leaders: usize,
    late_applied: usize,
    late_stale: usize,
    stores_lost: usize,
    /// Groups that ended at their wish.
    at_wish: usize,
    /// Groups that ended held, because an epoch could not be read any more.
    lost: usize,
    most_groups: usize,
}

impl Counts {
    fn add(&mut self, other: &Counts) {
        for (why, n) in &other.whys {
            *self.whys.entry(*why).or_default() += n;
        }
        for (hold, n) in &other.holds {
            *self.holds.entry(hold).or_default() += n;
        }
        self.seals += other.seals;
        self.read += other.read;
        self.unheard += other.unheard;
        self.leaders += other.leaders;
        self.late_applied += other.late_applied;
        self.late_stale += other.late_stale;
        self.stores_lost += other.stores_lost;
        self.at_wish += other.at_wish;
        self.lost += other.lost;
        self.most_groups = self.most_groups.max(other.most_groups);
    }
}

fn kind(hold: Hold) -> &'static str {
    match hold {
        Hold::Unread(_) => "unread",
        Hold::NoWriteQuorum => "no write quorum",
        Hold::BeforeFirstSeal => "before the first seal",
        Hold::ChainFull(_) => "chain full",
        Hold::CarryStuck => "carry stuck",
        Hold::NoSpare => "no spare",
        Hold::NotFilled => "not filled",
        Hold::NotFounded => "not founded",
        Hold::Due(_) => "due",
    }
}

/// What a lease leader knows, which is less than what is so and older.
#[derive(Default)]
struct Leader {
    facts: Facts,
    reports: Vec<Report>,
    changed: BTreeMap<RaftNodeId, u32>,
    unfilled: BTreeMap<RaftNodeId, u32>,
    stood: BTreeMap<GroupId, u32>,
    versions: BTreeMap<GroupId, LeaseVersion>,
    /// The nodes that lived at the tick before.
    lived: BTreeSet<RaftNodeId>,
    /// The holds of the round before, to count a hold once when it begins.
    held: BTreeMap<GroupId, &'static str>,
}

struct World {
    seed: u64,
    rng: Rng,
    tick: u32,
    nodes: BTreeMap<RaftNodeId, NodeId>,
    groups: GroupId,
    state: LeaseMap,
    /// The ring's order of every node for each group. The order a round is given
    /// is this without the dead.
    orders: BTreeMap<GroupId, Vec<RaftNodeId>>,
    // What is so.
    alive: BTreeSet<RaftNodeId>,
    filled: BTreeSet<RaftNodeId>,
    /// When a store without fences gets them.
    fences_at: BTreeMap<RaftNodeId, u32>,
    start: BTreeMap<(GroupId, RaftNodeId), Epoch>,
    stamp: BTreeMap<(GroupId, RaftNodeId), BTreeSet<NodeId>>,
    leaving: BTreeSet<RaftNodeId>,
    /// The carries under way: the epoch being carried and the tick it is done at.
    carries: BTreeMap<GroupId, (Epoch, u32)>,
    /// Every record a carry left, with the tick from which a reader finds it.
    records: Vec<(u32, Report)>,
    // What the leader has.
    leader: Leader,
    /// Nodes whose store changed since the leader last heard of them.
    unheard: BTreeSet<RaftNodeId>,
    /// Requests that were proposed and commit later.
    late: Vec<(u32, LeaseRequest)>,
    healed: bool,
    counts: Counts,
}

impl World {
    fn new(seed: u64) -> Self {
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let size = 3 + rng.below(5);
        let factor = 2 + rng.below(2);
        // Some seeds have more groups than the planner opens at a time.
        let groups = if rng.chance(25) { 24 } else { 8 };
        let nodes: BTreeMap<RaftNodeId, NodeId> = NAMES[..size]
            .iter()
            .map(|name| NodeId((*name).to_owned()))
            .map(|node| (raft_id(&node), node))
            .collect();
        let ids: Vec<RaftNodeId> = nodes.keys().copied().collect();
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::SetReplicas {
            r: u8::try_from(factor).expect("a factor"),
        });
        let mut orders = BTreeMap::new();
        let mut sets = Vec::new();
        for group in 0..groups {
            let mut order = ids.clone();
            for i in (1..order.len()).rev() {
                order.swap(i, rng.below(i + 1));
            }
            // The groups stand where the unarmed rules left them: mostly at the
            // ring's wish, some not.
            let mut set: Vec<RaftNodeId> = order.iter().copied().take(factor).collect();
            if rng.chance(30) {
                set.rotate_left(1);
            }
            state.apply(&LeaseRequest::Assign {
                group,
                node: set[0],
            });
            sets.push((group, set));
            orders.insert(group, order);
        }
        let names = nodes
            .iter()
            .map(|(id, node)| (*id, node.0.clone()))
            .collect();
        let arm = LeaseRequest::Arm {
            at: state.high_epoch(),
            names,
            sets: sets.clone(),
        };
        // An arming names only the nodes its sets mention.
        let mentioned: BTreeSet<RaftNodeId> =
            sets.iter().flat_map(|(_, set)| set.clone()).collect();
        let arm = match arm {
            LeaseRequest::Arm { at, names, sets } => LeaseRequest::Arm {
                at,
                names: (names.into_iter())
                    .filter(|(id, _): &(RaftNodeId, String)| mentioned.contains(id))
                    .collect(),
                sets,
            },
            other => other,
        };
        let mut start = BTreeMap::new();
        let mut stamp = BTreeMap::new();
        for (group, set) in &sets {
            // Every store was filled while the lease stood at the epoch from
            // before the arming, and the members' copies carry the stamp of
            // their set.
            let before = state.get(*group).expect("a lease").epoch;
            let members: BTreeSet<NodeId> = set.iter().map(|id| nodes[id].clone()).collect();
            for id in &ids {
                start.insert((*group, *id), before);
                if set.contains(id) {
                    stamp.insert((*group, *id), members.clone());
                }
            }
        }
        assert_eq!(state.refusal(&arm), None, "seed {seed}: the arming");
        state.apply(&arm);
        assert!(state.is_armed(), "seed {seed}");
        let counts = Counts {
            most_groups: usize::try_from(groups).expect("a few groups"),
            ..Counts::default()
        };
        Self {
            seed,
            rng,
            tick: 0,
            alive: ids.iter().copied().collect(),
            filled: ids.iter().copied().collect(),
            nodes,
            groups,
            state,
            orders,
            fences_at: BTreeMap::new(),
            start,
            stamp,
            leaving: BTreeSet::new(),
            carries: BTreeMap::new(),
            records: Vec::new(),
            leader: Leader::default(),
            unheard: BTreeSet::new(),
            late: Vec::new(),
            healed: false,
            counts,
        }
    }

    fn pick(&mut self, among: &BTreeSet<RaftNodeId>) -> Option<RaftNodeId> {
        if among.is_empty() {
            return None;
        }
        let at = self.rng.below(among.len());
        among.iter().nth(at).copied()
    }

    /// What `node`'s copy of `group` truly is, to the store's read rule.
    fn truly(&self, group: GroupId, node: &NodeId) -> Said {
        let id = raft_id(node);
        if !self.alive.contains(&id) {
            return Said::Silent;
        }
        Said::Facts(CopyFacts {
            filled: self.filled.contains(&id),
            start: self.start.get(&(group, id)).copied().unwrap_or(0),
            stamp: self.stamp.get(&(group, id)).cloned().unwrap_or_default(),
        })
    }

    /// The oldest epoch of `group` that no holder could read from the copies as
    /// they truly are.
    fn truly_unread(&self, group: GroupId) -> Option<Epoch> {
        first_unread(&self.state.view(group), &|node| self.truly(group, node))
    }

    /// The members of `group`'s set and of every set of its chain.
    fn members(&self, group: GroupId) -> BTreeSet<RaftNodeId> {
        (self.state.view(group).agreed).map_or_else(BTreeSet::new, |agreed| agreed.members())
    }

    /// A store loses its fences and everything it held, and gets its fences again
    /// some ticks later: mostly soon, sometimes not for a long while.
    fn lose_store(&mut self, node: RaftNodeId) {
        self.filled.remove(&node);
        let wait = if self.rng.chance(15) {
            self.rng.ticks(35, 70)
        } else {
            self.rng.ticks(1, 6)
        };
        self.fences_at.insert(node, self.tick + wait);
        for group in 0..self.groups {
            self.stamp.remove(&(group, node));
        }
        // A store is lost across a restart: the leader's link to the node dropped,
        // and what the node had said is forgotten.
        self.leader.facts.forget(node);
        self.leader.unfilled.remove(&node);
        self.unheard.insert(node);
        self.counts.stores_lost += 1;
    }

    /// A store gets its fences: every copy on it stands from the epoch its group
    /// has now.
    fn fence(&mut self, node: RaftNodeId) {
        self.filled.insert(node);
        self.fences_at.remove(&node);
        for group in 0..self.groups {
            if let Some(lease) = self.state.get(group) {
                self.start.insert((group, node), lease.epoch);
            }
        }
        self.unheard.insert(node);
    }

    fn events(&mut self) {
        if self.healed {
            return;
        }
        let all: BTreeSet<RaftNodeId> = self.nodes.keys().copied().collect();
        let dead: BTreeSet<RaftNodeId> = all.difference(&self.alive).copied().collect();
        if self.rng.chance(4) && self.alive.len() > 1 {
            if let Some(node) = self.pick(&self.alive.clone()) {
                self.alive.remove(&node);
                self.leader.facts.forget(node);
                self.leader.unfilled.remove(&node);
            }
        }
        if self.rng.chance(12) {
            if let Some(node) = self.pick(&dead) {
                self.alive.insert(node);
                self.unheard.insert(node);
            }
        }
        if self.rng.chance(1) {
            if let Some(node) = self.pick(&self.filled.clone()) {
                self.lose_store(node);
            }
        }
        if self.rng.chance(2) {
            if self.leaving.is_empty() {
                if let Some(node) = self.pick(&all) {
                    self.leaving.insert(node);
                }
            } else {
                self.leaving.clear();
            }
        }
        if self.rng.chance(2) {
            // A new leader knows nothing, and counts every node as just come.
            self.leader = Leader {
                changed: all.iter().map(|node| (*node, 0)).collect(),
                lived: self.alive.clone(),
                versions: (0..self.groups)
                    .map(|group| (group, self.state.version(group)))
                    .collect(),
                ..Leader::default()
            };
            self.unheard = all;
            self.counts.leaders += 1;
        }
    }

    /// Fences that come, carries that finish.
    fn stores(&mut self) {
        let due: Vec<RaftNodeId> = (self.fences_at.iter())
            .filter(|(_, at)| **at <= self.tick)
            .map(|(node, _)| *node)
            .collect();
        for node in due {
            self.fence(node);
        }
        for group in 0..self.groups {
            let view = self.state.view(group);
            let (Some(lease), Some(agreed)) = (view.lease, view.agreed) else {
                continue;
            };
            let holder = lease.holder;
            let serves =
                |node: &RaftNodeId| self.alive.contains(node) && self.filled.contains(node);
            let writers = agreed.set.iter().filter(|node| serves(node)).count();
            let before = (agreed.chain.iter())
                .find(|link| link.counted == Counted::Legacy)
                .is_none_or(|link| link.set.contains(&holder));
            let stands = self
                .start
                .get(&(group, holder))
                .is_some_and(|start| *start < lease.epoch);
            let can = !agreed.chain.is_empty()
                && serves(&holder)
                && stands
                && before
                && writers > agreed.set.len() / 2
                && self.truly_unread(group).is_none();
            match self.carries.get(&group).copied() {
                Some((epoch, _)) if epoch != lease.epoch || !can => {
                    self.carries.remove(&group);
                }
                Some((epoch, done)) if done <= self.tick => {
                    self.carries.remove(&group);
                    let found = self.tick + self.rng.ticks(0, 3);
                    let report = Report {
                        group,
                        epoch,
                        from: self.nodes[&holder].clone(),
                    };
                    self.records.push((found, report));
                }
                None if can => {
                    let done = self.tick + self.rng.ticks(1, 5);
                    self.carries.insert(group, (lease.epoch, done));
                }
                Some(_) | None => {}
            }
        }
    }

    /// What reaches the leader in this tick.
    fn hear(&mut self) {
        let all: Vec<RaftNodeId> = self.nodes.keys().copied().collect();
        for node in &all {
            let lives = self.alive.contains(node);
            if lives == self.leader.lived.contains(node) {
                if let Some(ago) = self.leader.changed.get_mut(node) {
                    *ago += 1;
                }
            } else {
                self.leader.changed.insert(*node, 0);
            }
        }
        self.leader.changed.retain(|_, ago| *ago <= 80);
        self.leader.lived = self.alive.clone();
        // A read of a live node comes back most ticks; healed, every tick.
        let mut heard = Vec::new();
        for node in &all {
            if self.alive.contains(node) && (self.healed || self.rng.chance(60)) {
                self.leader
                    .facts
                    .learn_filled(*node, self.filled.contains(node));
                self.unheard.remove(node);
                heard.push(*node);
            }
        }
        for group in 0..self.groups {
            let members = self.members(group);
            for node in heard.iter().filter(|node| members.contains(node)) {
                // A store without its fences answers too, as the real read has it:
                // a copy that takes nothing, from no epoch.
                let filled = self.filled.contains(node);
                let start = self.start.get(&(group, *node)).copied();
                let facts = CopyFacts {
                    filled,
                    start: start.filter(|_| filled).unwrap_or(0),
                    stamp: self.stamp.get(&(group, *node)).cloned().unwrap_or_default(),
                };
                self.leader.facts.learn(group, *node, facts);
            }
        }
        // For how long each store has been known to be without its fences.
        for node in &all {
            if self.leader.facts.filled(*node) == Some(false) {
                *self.leader.unfilled.entry(*node).or_insert(0) += 1;
            } else {
                self.leader.unfilled.remove(node);
            }
        }
        for (found, report) in &self.records {
            let read = self.healed || self.rng.chance(70);
            if *found <= self.tick && read && !self.leader.reports.contains(report) {
                self.leader.reports.push(report.clone());
            }
        }
        for group in 0..self.groups {
            let version = self.state.version(group);
            if self.leader.versions.get(&group) == Some(&version) {
                *self.leader.stood.entry(group).or_insert(0) += 1;
            } else {
                self.leader.versions.insert(group, version);
                self.leader.stood.insert(group, 0);
            }
        }
    }

    fn plan(&self) -> Plan {
        let alive: BTreeMap<RaftNodeId, NodeId> = (self.nodes.iter())
            .filter(|(id, _)| self.alive.contains(id))
            .map(|(id, node)| (*id, node.clone()))
            .collect();
        let fed: BTreeSet<RaftNodeId> = self.alive.clone();
        let order = |group: GroupId| -> Vec<RaftNodeId> {
            (self.orders[&group].iter())
                .copied()
                .filter(|node| self.alive.contains(node))
                .collect()
        };
        plan(&Round {
            look: Look {
                state: &self.state,
                alive: &alive,
                fed: &fed,
                facts: &self.leader.facts,
                leaving: &self.leaving,
            },
            groups: self.groups,
            reports: &self.leader.reports,
            order: &order,
            changed: &self.leader.changed,
            unfilled: &self.leader.unfilled,
            stood: &self.leader.stood,
            mode: Mode::Moving,
            founding: false,
        })
    }

    /// Apply `request`, and hold the state to its invariants.
    fn apply(&mut self, request: &LeaseRequest) {
        let before = self.state.clone();
        self.state.apply(request);
        let broken = [
            check_agreed(&self.state),
            check_lease_step(&before, request, &self.state),
        ]
        .concat();
        assert_eq!(
            broken,
            [],
            "seed {} tick {}: {request}",
            self.seed,
            self.tick
        );
    }

    /// Check what was planned against what is so, before it is applied.
    fn check(&mut self, plan: &Plan) {
        let (seed, tick) = (self.seed, self.tick);
        assert_eq!(plan.refused, [], "seed {seed} tick {tick}");
        match &plan.next {
            Some(LeaseRequest::Seal { seals }) => {
                for (group, epoch) in seals {
                    let carried = self
                        .records
                        .iter()
                        .any(|(_, report)| report.group == *group && report.epoch == *epoch);
                    assert!(
                        carried,
                        "seed {seed} tick {tick}: a seal of {group} at {epoch} with no carry"
                    );
                }
                self.counts.seals += 1;
            }
            Some(LeaseRequest::Place { changes, .. }) => {
                assert_eq!(changes.len(), plan.moves.len(), "seed {seed} tick {tick}");
                for (change, (group, why)) in changes.iter().zip(&plan.moves) {
                    assert_eq!(change.group, *group, "seed {seed} tick {tick}");
                    *self.counts.whys.entry(*why).or_default() += 1;
                    let view = self.state.view(*group);
                    let old = view
                        .agreed
                        .clone()
                        .map(|agreed| agreed.set)
                        .unwrap_or_default();
                    let before = view.agreed.as_ref().and_then(|agreed| {
                        (agreed.chain.iter()).find(|link| link.counted == Counted::Legacy)
                    });
                    // By its own wish the planner gives a group to a member only: a
                    // node enters as a follower.
                    let wished = matches!(
                        why,
                        Why::MemberLost
                            | Why::MemberDead
                            | Why::Leaving
                            | Why::Widen
                            | Why::Rebalance
                    );
                    assert!(
                        !wished || old.contains(&change.set[0]),
                        "seed {seed} tick {tick}: {why:?} gives {group} to a newcomer: {change:?}"
                    );
                    for node in change.set.iter().filter(|node| !old.contains(node)) {
                        if self.unheard.contains(node) {
                            continue;
                        }
                        let can = self.alive.contains(node)
                            && self.filled.contains(node)
                            && !self.leaving.contains(node)
                            && before.is_none_or(|link| link.set.contains(node));
                        assert!(
                            can,
                            "seed {seed} tick {tick}: {node} cannot enter {group}: {change:?}"
                        );
                    }
                    // What the leader had not heard of it could not plan by.
                    if self
                        .members(*group)
                        .iter()
                        .any(|node| self.unheard.contains(node))
                    {
                        self.counts.unheard += 1;
                    } else {
                        let unread = self.truly_unread(*group);
                        assert_eq!(
                            unread, None,
                            "seed {seed} tick {tick}: {why:?} of {group} to {:?}",
                            change.set
                        );
                        self.counts.read += 1;
                    }
                }
            }
            Some(other) => panic!("seed {seed} tick {tick}: the planner proposed {other}"),
            None => {}
        }
        // A dead holder's group is never passed over in silence: it moves, or it is
        // held and the hold says why.
        for group in 0..self.groups {
            let dead =
                (self.state.get(group)).is_some_and(|lease| !self.alive.contains(&lease.holder));
            let moves = plan.moves.iter().any(|(moved, _)| *moved == group);
            assert!(
                !dead || moves || plan.holds.contains_key(&group),
                "seed {seed} tick {tick}: group {group} has a dead holder and nothing is said of it"
            );
        }
        let held: BTreeMap<GroupId, &'static str> = plan
            .holds
            .iter()
            .map(|(group, hold)| (*group, kind(*hold)))
            .collect();
        for (group, hold) in &held {
            if self.leader.held.get(group) != Some(hold) {
                *self.counts.holds.entry(hold).or_default() += 1;
            }
        }
        self.leader.held = held;
    }

    /// One tick: what happens, what the leader hears, what it plans, what commits.
    fn step(&mut self) -> Plan {
        self.tick += 1;
        self.events();
        self.stores();
        let due: Vec<LeaseRequest> = {
            let tick = self.tick;
            let (now, later): (Vec<_>, Vec<_>) =
                self.late.drain(..).partition(|(at, _)| *at <= tick);
            self.late = later;
            now.into_iter().map(|(_, request)| request).collect()
        };
        for request in due {
            // A request that commits late changes what its epochs still fit, and
            // nothing else: the lease state judges it by the epoch it names.
            let before = self.state.clone();
            self.apply(&request);
            if self.state == before {
                self.counts.late_stale += 1;
            } else {
                self.counts.late_applied += 1;
            }
        }
        self.hear();
        let plan = self.plan();
        self.check(&plan);
        if let Some(request) = &plan.next {
            if !self.healed && self.rng.chance(6) {
                let at = self.tick + self.rng.ticks(1, 8);
                self.late.push((at, request.clone()));
            } else {
                self.apply(request);
            }
        }
        plan
    }

    /// Everything comes back: every node lives, every store has its fences, nobody
    /// leaves, and nothing more happens.
    fn heal(&mut self) {
        self.healed = true;
        self.alive = self.nodes.keys().copied().collect();
        self.leaving.clear();
        let unfenced: Vec<RaftNodeId> = self.fences_at.keys().copied().collect();
        for node in unfenced {
            self.fence(node);
        }
        self.unheard = self.alive.clone();
    }

    /// The end: every group that can still be read is at its wish with an empty
    /// chain and vouching copies, and nothing more is proposed; a group with an
    /// epoch nobody can read is held for an epoch by name.
    fn end(&mut self, last: &Plan) {
        let (seed, factor) = (self.seed, usize::from(self.state.replication().effective()));
        assert_eq!(last.next, None, "seed {seed}: not at rest: {last:?}");
        for group in 0..self.groups {
            let view = self.state.view(group);
            let (lease, agreed) = (
                view.lease.expect("a lease"),
                view.agreed.expect("an agreed group"),
            );
            if self.truly_unread(group).is_some() {
                let hold = last.holds.get(&group);
                assert!(
                    matches!(hold, Some(Hold::Unread(_))),
                    "seed {seed}: group {group} cannot be read and is not held for it: {hold:?}"
                );
                self.counts.lost += 1;
                continue;
            }
            let what = format!(
                "seed {seed}: group {group} ended at {agreed:?} (epoch {})",
                lease.epoch
            );
            assert_eq!(last.holds.get(&group), None, "{what}");
            assert!(agreed.chain.is_empty(), "{what}");
            let wish: Vec<RaftNodeId> = self.orders[&group].iter().copied().take(factor).collect();
            assert_eq!(agreed.set[0], wish[0], "{what}; wished {wish:?}");
            let (have, want): (BTreeSet<_>, BTreeSet<_>) =
                (agreed.set.iter().collect(), wish.iter().collect());
            assert_eq!(have, want, "{what}");
            for node in &agreed.set {
                let stands = self.start[&(group, *node)] < lease.epoch;
                assert!(
                    self.filled.contains(node) && stands,
                    "{what}: the copy on {node}"
                );
            }
            self.counts.at_wish += 1;
        }
    }
}

/// One seeded schedule and its end.
fn run(seed: u64) -> Counts {
    let mut world = World::new(seed);
    for _ in 0..SCHEDULE_TICKS {
        world.step();
    }
    world.heal();
    let mut rest = 0;
    let mut last = Plan::default();
    for _ in 0..HEAL_TICKS {
        last = world.step();
        rest = if last.next.is_none() && world.late.is_empty() {
            rest + 1
        } else {
            0
        };
        if rest >= REST_TICKS {
            break;
        }
    }
    assert!(
        rest >= REST_TICKS,
        "seed {seed}: no rest in {HEAL_TICKS} ticks after healing: {last:?}"
    );
    world.end(&last);
    world.counts
}

/// How many seeds a run sweeps, from 1 up. `MQTTD_SIM_SEEDS=N` widens it, as for
/// the other seeded sweeps, and `MQTTD_SIM_FROM=M` begins it at seed M. To look at
/// one seed, set both to it.
const SEED_SWEEP: u64 = 150;

/// The sweep, run once for the tests that read its counts.
fn sweep() -> &'static (Counts, u64) {
    static SWEEP: OnceLock<(Counts, u64)> = OnceLock::new();
    SWEEP.get_or_init(|| {
        let read = |name: &str| std::env::var(name).ok().and_then(|n| n.parse::<u64>().ok());
        let to = read("MQTTD_SIM_SEEDS").unwrap_or(SEED_SWEEP);
        let from = read("MQTTD_SIM_FROM").unwrap_or(1);
        assert!(
            (1..=to).contains(&from),
            "MQTTD_SIM_FROM={from} is not a seed of a sweep up to {to}: to look at one \
             seed, set MQTTD_SIM_SEEDS to it as well"
        );
        let mut total = Counts::default();
        for seed in from..=to {
            total.add(&run(seed));
        }
        (total, to - from + 1)
    })
}

/// Across seeded schedules: every request is one the lease state takes and keeps
/// its invariants under, every set the planner names could be read from the copies
/// as they truly were, every node that newly enters a set could be named, and
/// every seal names an epoch whose carry finished. The counts say that those
/// checks were made often enough; they are measured on the whole sweep.
#[test]
fn no_schedule_makes_the_planner_name_a_set_that_cannot_be_read() {
    let (counts, seeds) = sweep();
    println!("{seeds} seeds: {counts:?}");
    let floors = [
        ("changes checked against the true copies", counts.read, 9000),
        ("changes made on stale news", counts.unheard, 400),
        ("seals", counts.seals, 6000),
        ("stores lost", counts.stores_lost, 250),
        ("groups in the widest world", counts.most_groups, 24),
    ];
    for (what, drawn, floor) in floors {
        assert!(*seeds < SEED_SWEEP || drawn >= floor, "{what}: {drawn}");
    }
}

/// Every schedule ends, once everything has healed, with every group that can
/// still be read at the set the ring wishes for, its chain empty and every copy
/// vouching, and with nothing more proposed. A group with an epoch that only lost
/// stores held is held for it to the end. Every reason for a change and every
/// kind of hold is drawn.
#[test]
fn every_schedule_ends_at_the_wished_sets_with_empty_chains() {
    let (counts, seeds) = sweep();
    let whys = [
        Why::HolderDead,
        Why::HolderLost,
        Why::MemberLost,
        Why::MemberDead,
        Why::Leaving,
        Why::Widen,
        Why::Rebalance,
    ];
    let holds = [
        "unread",
        "no write quorum",
        "before the first seal",
        "carry stuck",
        "no spare",
        "not filled",
        "due",
    ];
    let mut floors = vec![
        ("groups at their wish".to_owned(), counts.at_wish, 900),
        (
            "groups that no holder could read".to_owned(),
            counts.lost,
            30,
        ),
    ];
    for why in whys {
        let drawn = counts.whys.get(&why).copied().unwrap_or(0);
        floors.push((format!("changes for {why:?}"), drawn, 50));
    }
    for hold in holds {
        let drawn = counts.holds.get(hold).copied().unwrap_or(0);
        floors.push((format!("holds for '{hold}'"), drawn, 15));
    }
    for (what, drawn, floor) in floors {
        assert!(*seeds < SEED_SWEEP || drawn >= floor, "{what}: {drawn}");
    }
}

/// A leader that changes knows nothing of the copies, of the records or of how
/// long anything has stood, and a request of the leader before it can commit
/// late. Neither loses a group or moves one twice: the same end holds, and a late
/// request changes what its epochs still fit and nothing else.
#[test]
fn a_change_of_leader_loses_no_group_and_doubles_no_change() {
    let (counts, seeds) = sweep();
    let floors = [
        ("leader changes", counts.leaders, 400),
        ("late requests that applied", counts.late_applied, 60),
        ("late requests that came too late", counts.late_stale, 300),
    ];
    for (what, drawn, floor) in floors {
        assert!(*seeds < SEED_SWEEP || drawn >= floor, "{what}: {drawn}");
    }
}
