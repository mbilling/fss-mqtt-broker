//! What ADR 0094 adds to the lease state (D1): for every placement group the replica
//! set its present epoch counts over, the earlier epochs whose acknowledged appends are
//! not yet shown to be carried forward (the chain), the epoch its present holder's
//! tenure began at, and the names of the nodes those sets mention.
//!
//! It is there only while the cluster is **armed**. Unarmed, the lease state is what it
//! was, byte for byte, and of the four requests here only a fitting [`Arm`] does
//! anything. Of the four, the planner's task proposes `Place` and `Seal`
//! (`planner::run`), and nothing proposes the arming or the disarming; no broker
//! starts that task yet.
//!
//! The rules, each of which a later part of the record leans on:
//!
//! - **A set changes only with its epoch.** One request changes a group's set,
//!   [`Place`]; it mints an epoch and puts what it replaces, epoch and set, at the end
//!   of the group's chain. A group moves once in one request, so every epoch on a
//!   chain is one a holder could have served at.
//! - **An entry leaves a chain only by a [`Seal`]** that names a later epoch of the same
//!   group: the epoch whose holder has carried everything below it forward. A seal is
//!   never the way to give an entry up.
//! - **A request says what it was decided against.** [`Arm`] and [`Disarm`] name the
//!   epoch counter, a set change names the group's epoch. Epochs are never minted
//!   twice, so a request that arrives late, or twice, or from a leader that looked at
//!   an older state, changes nothing.
//! - **Every request is total.** One whose condition does not hold does nothing, on
//!   every node alike ([`LeaseMap::refusal`] says why).
//!
//! [`Arm`]: LeaseRequest::Arm
//! [`Place`]: LeaseRequest::Place
//! [`Seal`]: LeaseRequest::Seal
//! [`Disarm`]: LeaseRequest::Disarm

use super::{mint, GroupId, LeaseMap, LeaseRecord, LeaseRequest, LeaseResponse, RaftNodeId};
use super::{ReplicationRecord, REPLICAS_MAX};
use crate::lease::Epoch;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

// The limits below are part of the armed format: what `apply` does depends on each of
// them, so two builds with different values would read one log differently. Each is a
// literal with a test of its own. Changing one takes a new request or a new format
// byte, behind the gate of ADR 0094 D7.

/// Groups a set may be given to: the placement groups.
pub const GROUPS_MAX: GroupId = 256;
/// Members of a set: the largest replication factor.
pub const SET_MAX: usize = 7;
/// A change that keeps the holder is skipped when the group's chain is this long.
pub const CHAIN_SAME_HOLDER_MAX: usize = 16;
/// Any change is skipped when the group's chain is this long. The higher limit for a
/// change of holder is the way out for a group whose members were replaced faster than
/// its holder could carry: a new holder can still be given it.
pub const CHAIN_MAX: usize = 32;
/// Names the state holds.
pub const NAMES_MAX: usize = 1024;
/// Bytes of one name.
pub const NAME_MAX_BYTES: usize = 255;
/// What an armed state's bytes begin with. A lease table begins with its length, a
/// varint, and no varint runs to ten bytes with the high bit set in each: a release
/// that knows nothing of this fails on the first thing it reads.
pub const ARMED_MAGIC: [u8; 10] = [0xff; 10];
/// The byte after the marker. Another value is a later format, and is refused.
pub const ARMED_FORMAT: u8 = 1;

const _: () = assert!(SET_MAX == REPLICAS_MAX as usize);

/// One group's set change, in a [`LeaseRequest::Place`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetChange {
    /// The group.
    pub group: GroupId,
    /// The group's lease epoch as the proposer read it; 0 when it had no lease. The
    /// change applies only to that epoch.
    pub expect: Epoch,
    /// The new set, holder first.
    pub set: Vec<RaftNodeId>,
}

/// An earlier epoch of a group that is not sealed yet, and the set it counted over,
/// holder first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainEntry {
    /// The epoch.
    pub epoch: Epoch,
    /// Its set, holder first.
    pub set: Vec<RaftNodeId>,
}

/// What an armed state holds for a leased group beside its lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct GroupSets {
    /// The present epoch's set, holder first.
    set: Vec<RaftNodeId>,
    /// The epoch the present holder's tenure began at.
    tenure: Epoch,
    /// The unsealed earlier epochs, oldest first.
    chain: Vec<ChainEntry>,
}

/// Everything ADR 0094 adds to the lease state. Present exactly while armed, and
/// written only by [`encode_state`](super::encode_state).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Agreed {
    /// The epoch counter when the state was armed. A chain entry at or below it is
    /// from before: its epoch ran by the unarmed rules.
    armed_at: Epoch,
    /// The leased groups: the same keys as the lease table.
    groups: BTreeMap<GroupId, GroupSets>,
    /// The name of every node a set or a chain entry mentions, and of no other.
    names: BTreeMap<RaftNodeId, String>,
}

impl Agreed {
    /// Whether this can stand beside `leases` at all: what the accessors and `apply`
    /// would otherwise trip over. The decoder asks no more than this. A check there
    /// that is stricter than what `apply` can write would keep a node from starting
    /// on its own state. So it does not ask that every node a set mentions has a
    /// name: on damaged bytes a view can hold a member that its names leave out, and
    /// whoever reads the names has to take such a member as one it cannot name.
    pub(super) fn fits(&self, leases: &BTreeMap<GroupId, LeaseRecord>) -> bool {
        self.groups.len() == leases.len()
            && self.groups.iter().all(|(group, sets)| {
                leases
                    .get(group)
                    .is_some_and(|lease| sets.set.first() == Some(&lease.holder))
                    && sets.chain.iter().all(|entry| !entry.set.is_empty())
            })
    }

    /// Every node a set or a chain entry mentions.
    fn mentioned(&self) -> BTreeSet<RaftNodeId> {
        self.groups
            .values()
            .flat_map(|sets| {
                sets.set
                    .iter()
                    .chain(sets.chain.iter().flat_map(|entry| &entry.set))
            })
            .copied()
            .collect()
    }
}

/// How an epoch of a chain counted its acknowledgements.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Counted {
    /// Over the agreed set the entry names.
    Agreed,
    /// By the unarmed rules: the epoch ran before the state was armed, and the set the
    /// entry names is only what the lease leader took the holder's set to be.
    Legacy,
}

/// One entry of a group's chain, as a reader gets it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainLink {
    /// The epoch.
    pub epoch: Epoch,
    /// Its set, holder first.
    pub set: Vec<RaftNodeId>,
    /// How its acknowledgements were counted.
    pub counted: Counted,
}

/// What the armed state holds for one leased group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgreedLease {
    /// The present epoch's set, holder first.
    pub set: Vec<RaftNodeId>,
    /// The epoch the present holder's tenure began at.
    pub tenure: Epoch,
    /// The unsealed earlier epochs, oldest first.
    pub chain: Vec<ChainLink>,
    /// The name of every node the set and the chain mention.
    pub names: BTreeMap<RaftNodeId, String>,
}

impl AgreedLease {
    /// The members of the group's own set and of every set in its chain.
    #[must_use]
    pub fn members(&self) -> BTreeSet<RaftNodeId> {
        self.set
            .iter()
            .chain(self.chain.iter().flat_map(|link| &link.set))
            .copied()
            .collect()
    }
}

/// What a group's [`LeaseView`] changes with ([`LeaseMap::version`]).
pub type LeaseVersion = (Option<LeaseRecord>, ReplicationRecord, Option<Epoch>, usize);

/// One group as the lease state has it, all of it from one state: the lease, the
/// replication record, whether the state is armed, and when it is, the group's set,
/// tenure and chain. A reader that asked for these one by one could have an arming or
/// a disarming fall in between, and count an agreed epoch by the other rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseView {
    /// The group's lease, if it has one.
    pub lease: Option<LeaseRecord>,
    /// The replication record.
    pub replication: ReplicationRecord,
    /// The epoch counter at arming; `None` when the state is not armed.
    pub armed_at: Option<Epoch>,
    /// The group's set, tenure and chain: when the state is armed and the group leased.
    pub agreed: Option<AgreedLease>,
}

/// A node's hold of a group under agreed sets ([`LeaseMap::held`]): what the task
/// that carries a holder's groups picks them by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Held {
    /// What the group's view changes with: it moves at every set change and at every
    /// seal that takes an entry off the chain, and never comes back to a value it had.
    pub version: LeaseVersion,
    /// The group's present epoch.
    pub epoch: Epoch,
    /// Whether the group has earlier sets that are not sealed.
    pub chained: bool,
}

/// What one state says of a node and a group ([`LeaseMap::naming`]): what a copy's
/// custody is judged by ([`crate::custody`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Naming {
    /// Whether the state is armed. In one that is not, only `high` says anything.
    pub armed: bool,
    /// The last epoch the state minted.
    pub high: Epoch,
    /// Whether the group has a lease.
    pub leased: bool,
    /// The group's present epoch; 0 without a lease.
    pub present: Epoch,
    /// While the group's chain holds the entry from before the arming: whether that
    /// entry's set names the node. `None` once it is sealed.
    pub legacy: Option<bool>,
    /// Every epoch, of the chain or the present one, whose set names the node,
    /// ascending.
    pub named_at: Vec<Epoch>,
}

/// Why a request would leave the state as it is ([`LeaseMap::refusal`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// The state is armed, and the request is for one that is not.
    Armed,
    /// The state is not armed.
    NotArmed,
    /// The request names another epoch counter than the state's.
    Counter {
        /// The counter the request names.
        at: Epoch,
        /// The state's.
        counter: Epoch,
    },
    /// A replication-factor change is open.
    FactorChangeOpen,
    /// An arming whose sets do not line up with the leases, at this group.
    Table(GroupId),
    /// A group at or above [`GROUPS_MAX`].
    Group(GroupId),
    /// A set that is empty, larger than [`SET_MAX`], or names a node twice.
    Set(GroupId),
    /// An arming whose set does not begin with the group's holder.
    Holder(GroupId),
    /// A member with no name, in the state or in the request.
    Unnamed(RaftNodeId),
    /// A name that is empty or too long, given twice, or against what the state holds:
    /// another name for this node, or this name for another node.
    Name(RaftNodeId),
    /// The state would hold more than [`NAMES_MAX`] names.
    NamesFull,
    /// A set change for another epoch than the group's.
    Epoch(GroupId),
    /// A set change to the set the group has.
    Unchanged(GroupId),
    /// The group's chain is at its limit.
    ChainFull(GroupId),
    /// A disarming while this group's chain is not empty.
    Chain(GroupId),
    /// A disarming of a state that holds no lease.
    NoLease,
    /// Nothing in the request would apply.
    Nothing,
}

/// A request's names, as carried.
type Names = [(RaftNodeId, String)];

/// Whether a set has the shape of one: 1 to [`SET_MAX`] nodes, none twice.
fn is_set(set: &[RaftNodeId]) -> bool {
    (1..=SET_MAX).contains(&set.len()) && set.iter().collect::<BTreeSet<_>>().len() == set.len()
}

/// The first fault in a request's own names: one that is empty or too long, a node
/// named twice, a name given to two nodes.
fn names_fault(names: &Names) -> Option<Refusal> {
    let mut ids = BTreeSet::new();
    let mut seen = BTreeSet::new();
    for (id, name) in names {
        let well_formed = (1..=NAME_MAX_BYTES).contains(&name.len());
        if !well_formed || !ids.insert(*id) || !seen.insert(name.as_str()) {
            return Some(Refusal::Name(*id));
        }
    }
    None
}

/// A request's names by node: built once for a request, so that what a request costs
/// to apply grows with its size and not with its changes times its names.
type Carried<'a> = BTreeMap<RaftNodeId, &'a str>;

/// The names `names` carries, by node.
fn by_node(names: &Names) -> Carried<'_> {
    names
        .iter()
        .map(|(id, name)| (*id, name.as_str()))
        .collect()
}

impl LeaseMap {
    /// Whether the state is armed: it holds an agreed set for every leased group.
    #[must_use]
    pub fn is_armed(&self) -> bool {
        self.agreed.is_some()
    }

    /// The epoch counter when the state was armed.
    #[must_use]
    pub fn armed_at(&self) -> Option<Epoch> {
        self.agreed.as_ref().map(|agreed| agreed.armed_at)
    }

    /// Every lease, in group order.
    pub fn leases(&self) -> impl Iterator<Item = (GroupId, LeaseRecord)> + '_ {
        self.leases.iter().map(|(group, lease)| (*group, *lease))
    }

    /// `group` as this state has it ([`LeaseView`]).
    #[must_use]
    pub fn view(&self, group: GroupId) -> LeaseView {
        let agreed = self.agreed.as_ref().and_then(|agreed| {
            let sets = agreed.groups.get(&group)?;
            let chain: Vec<ChainLink> = sets
                .chain
                .iter()
                .map(|entry| ChainLink {
                    epoch: entry.epoch,
                    set: entry.set.clone(),
                    counted: if entry.epoch <= agreed.armed_at {
                        Counted::Legacy
                    } else {
                        Counted::Agreed
                    },
                })
                .collect();
            let lease = AgreedLease {
                set: sets.set.clone(),
                tenure: sets.tenure,
                chain,
                names: BTreeMap::new(),
            };
            let names = lease
                .members()
                .into_iter()
                .filter_map(|id| Some((id, agreed.names.get(&id)?.clone())))
                .collect();
            Some(AgreedLease { names, ..lease })
        });
        LeaseView {
            lease: self.get(group),
            replication: self.replication,
            armed_at: self.armed_at(),
            agreed,
        }
    }

    /// The epoch `group`'s present tenure began at, as far as this state knows. For a
    /// tenure that began while the state was armed that is the first epoch of the
    /// holder's unbroken hold. For one from before the arming, and in a state that is
    /// not armed, it is the epoch the lease was last minted at before it was armed:
    /// that epoch or a later one. 0 without a lease.
    ///
    /// It never falls, whatever is applied: not at an arming, which keeps the epoch
    /// the lease had, nor at a disarming, which goes from the tenure to the lease's
    /// epoch.
    #[must_use]
    pub fn tenure_start(&self, group: GroupId) -> Epoch {
        self.agreed
            .as_ref()
            .and_then(|agreed| agreed.groups.get(&group))
            .map(|sets| sets.tenure)
            .or_else(|| self.get(group).map(|lease| lease.epoch))
            .unwrap_or(0)
    }

    /// Whether `node` has to keep its copy of `group`: whether the group's set or an
    /// entry of its chain names it. `None` when this state cannot say: it is not
    /// armed, the group has no lease, or its chain still holds an entry from before
    /// the arming, whose set is only the leader's reading.
    ///
    /// A copy is not to be deleted on anything but `Some(false)`, and `Some(false)` is
    /// this state's word and no more. A node whose applied state is behind can hold
    /// writes of a set that names it already; whoever deletes has to rule that out.
    #[must_use]
    pub fn copy_wanted(&self, group: GroupId, node: RaftNodeId) -> Option<bool> {
        let agreed = self.agreed.as_ref()?;
        let sets = agreed.groups.get(&group)?;
        if sets
            .chain
            .iter()
            .any(|entry| entry.epoch <= agreed.armed_at)
        {
            return None;
        }
        Some(sets.set.contains(&node) || sets.chain.iter().any(|entry| entry.set.contains(&node)))
    }

    /// The name the state holds for `node`.
    #[must_use]
    pub fn name_of(&self, node: RaftNodeId) -> Option<&str> {
        self.agreed.as_ref()?.names.get(&node).map(String::as_str)
    }

    /// Every name the state holds.
    pub fn names(&self) -> impl Iterator<Item = (RaftNodeId, &str)> + '_ {
        self.agreed
            .iter()
            .flat_map(|agreed| agreed.names.iter().map(|(id, name)| (*id, name.as_str())))
    }

    /// What [`view`](Self::view) of `group` changes with, and nothing is cloned for
    /// it: the group's lease, the replication record, whether and since when the state
    /// is armed, and how many entries the group's chain holds.
    ///
    /// Two states with one version give one view. A set changes only with its epoch,
    /// and so does what a chain gains; a seal only takes entries off a chain, oldest
    /// first; every node a set or a chain mentions has its name for as long as it is
    /// mentioned, and a name never changes; and an arming and a disarming move the
    /// armed epoch.
    #[must_use]
    pub fn version(&self, group: GroupId) -> LeaseVersion {
        (
            self.get(group),
            self.replication(),
            self.armed_at(),
            self.chain_len(group),
        )
    }

    /// `node`'s hold of `group` under agreed sets, all of it from the one state: where
    /// the state is armed and `node` holds the group's lease. A member of the set that
    /// is not its holder holds nothing by this, and nor does anybody in a state that
    /// is not armed.
    #[must_use]
    pub fn held(&self, group: GroupId, node: RaftNodeId) -> Option<Held> {
        let lease = self
            .leases
            .get(&group)
            .filter(|lease| lease.holder == node)?;
        let sets = self.agreed.as_ref()?.groups.get(&group)?;
        Some(Held {
            version: self.version(group),
            epoch: lease.epoch,
            chained: !sets.chain.is_empty(),
        })
    }

    /// What this state says of `node` in `group` ([`Naming`]), all of it from the one
    /// state.
    #[must_use]
    pub fn naming(&self, group: GroupId, node: RaftNodeId) -> Naming {
        let high = self.high_epoch();
        let Some(agreed) = &self.agreed else {
            return Naming {
                high,
                ..Naming::default()
            };
        };
        let lease = self.get(group);
        let present = lease.map_or(0, |lease| lease.epoch);
        let mut naming = Naming {
            armed: true,
            high,
            leased: lease.is_some(),
            present,
            ..Naming::default()
        };
        let Some(sets) = agreed.groups.get(&group) else {
            return naming;
        };
        let names = |set: &[RaftNodeId]| set.contains(&node);
        naming.legacy = (sets.chain.iter())
            .find(|entry| entry.epoch <= agreed.armed_at)
            .map(|entry| names(&entry.set));
        naming.named_at = (sets.chain.iter())
            .filter(|entry| names(&entry.set))
            .map(|entry| entry.epoch)
            .collect();
        if names(&sets.set) {
            naming.named_at.push(present);
        }
        // What reads this takes the first for the lowest: the chain is oldest first,
        // and every entry of it is below the present epoch.
        debug_assert!(sets
            .chain
            .windows(2)
            .all(|pair| pair[0].epoch < pair[1].epoch));
        debug_assert!(sets.chain.last().is_none_or(|last| last.epoch < present));
        naming
    }

    /// Every leased group with its lease and what the armed state holds for it, in
    /// group order; `None` when the state is not armed.
    #[must_use]
    pub fn agreed_groups(&self) -> Option<Vec<(GroupId, LeaseRecord, AgreedLease)>> {
        self.agreed.as_ref()?;
        let groups = self.leases();
        Some(
            groups
                .filter_map(|(group, lease)| Some((group, lease, self.view(group).agreed?)))
                .collect(),
        )
    }

    /// How many entries `group`'s chain holds.
    #[must_use]
    pub fn chain_len(&self, group: GroupId) -> usize {
        self.agreed
            .as_ref()
            .and_then(|agreed| agreed.groups.get(&group))
            .map_or(0, |sets| sets.chain.len())
    }

    /// Whether no group has a chain entry. True of a state that is not armed.
    #[must_use]
    pub fn chains_empty(&self) -> bool {
        self.agreed
            .as_ref()
            .is_none_or(|agreed| agreed.groups.values().all(|sets| sets.chain.is_empty()))
    }

    /// Why `req` would leave this state as it is; `None` if it would change it. For
    /// one of the five requests from before ADR 0094 it says only whether an armed
    /// state turns it away.
    ///
    /// A request that does nothing is still an entry in the log, and one of the new
    /// ones is an entry no older release can read: a proposer asks first.
    #[must_use]
    pub fn refusal(&self, req: &LeaseRequest) -> Option<Refusal> {
        match req {
            LeaseRequest::Arm { at, names, sets } => self.arm_refusal(*at, names, sets),
            LeaseRequest::Disarm { at } => self.disarm_refusal(*at),
            LeaseRequest::Place { names, .. } => self.place_refusal(names).or_else(|| {
                let mut tried = self.clone();
                tried.apply(req);
                (tried == *self).then_some(Refusal::Nothing)
            }),
            LeaseRequest::Seal { .. } => {
                if !self.is_armed() {
                    return Some(Refusal::NotArmed);
                }
                let mut tried = self.clone();
                tried.apply(req);
                (tried == *self).then_some(Refusal::Nothing)
            }
            LeaseRequest::SetReplicas { .. } => {
                (self.is_armed() && !self.leases.is_empty()).then_some(Refusal::Armed)
            }
            LeaseRequest::Assign { .. }
            | LeaseRequest::AssignMany { .. }
            | LeaseRequest::BeginReplicaChange { .. }
            | LeaseRequest::CommitReplicaChange { .. } => self.is_armed().then_some(Refusal::Armed),
        }
    }

    /// The seal that a record of `group`'s carry at the epoch `carried` allows: the
    /// pair itself, where a seal naming it would take an entry off the group's chain,
    /// and `None` where it would do nothing. That is where the state is armed,
    /// `carried` is the group's present epoch or the epoch of an entry of its chain,
    /// and an entry lies below it.
    ///
    /// A record names one epoch, the one of the log that carried, and it allows this
    /// seal and no other: not one at a later epoch the group has moved to since,
    /// whose holder has carried nothing yet.
    #[must_use]
    pub fn seal_for(&self, group: GroupId, carried: Epoch) -> Option<(GroupId, Epoch)> {
        let lease = self.leases.get(&group)?;
        let chain = &self.agreed.as_ref()?.groups.get(&group)?.chain;
        let named = lease.epoch == carried || chain.iter().any(|entry| entry.epoch == carried);
        let below = chain.iter().any(|entry| entry.epoch < carried);
        (named && below).then_some((group, carried))
    }

    /// Why an arming with these fields would do nothing.
    fn arm_refusal(
        &self,
        at: Epoch,
        names: &Names,
        sets: &[(GroupId, Vec<RaftNodeId>)],
    ) -> Option<Refusal> {
        if self.is_armed() {
            return Some(Refusal::Armed);
        }
        if at != self.next_epoch {
            return Some(Refusal::Counter {
                at,
                counter: self.next_epoch,
            });
        }
        if self.replication.change.is_some() {
            return Some(Refusal::FactorChangeOpen);
        }
        if let Some(fault) = names_fault(names) {
            return Some(fault);
        }
        // A set for every leased group and for no other, in group order.
        let carried = by_node(names);
        let mut given = sets.iter();
        for (group, lease) in &self.leases {
            let Some((_, set)) = given.next().filter(|(of, _)| of == group) else {
                return Some(Refusal::Table(*group));
            };
            if *group >= GROUPS_MAX {
                return Some(Refusal::Group(*group));
            }
            if !is_set(set) {
                return Some(Refusal::Set(*group));
            }
            if set[0] != lease.holder {
                return Some(Refusal::Holder(*group));
            }
            if let Some(unnamed) = set.iter().find(|id| !carried.contains_key(id)) {
                return Some(Refusal::Unnamed(*unnamed));
            }
        }
        if let Some((extra, _)) = given.next() {
            return Some(Refusal::Table(*extra));
        }
        let used: BTreeSet<RaftNodeId> = sets.iter().flat_map(|(_, set)| set).copied().collect();
        (used.len() > NAMES_MAX).then_some(Refusal::NamesFull)
    }

    /// Arm the state: every leased group gets the set the request gives it and a new
    /// epoch under its holder, and the lease it had goes onto its chain.
    ///
    /// That entry stands for everything the group acknowledged before. It is the one
    /// entry that is not an agreed one: its epoch ran by the unarmed rules, under
    /// which the holder forms its set by itself and its own copy is one vote among
    /// the others, and the set here is the leader's reading of it. Readers get it
    /// marked ([`Counted::Legacy`]).
    ///
    /// The tenure is the epoch the lease had: an arming changes no holder.
    pub(super) fn arm(
        &mut self,
        at: Epoch,
        names: &Names,
        sets: &[(GroupId, Vec<RaftNodeId>)],
    ) -> Option<LeaseResponse> {
        if self.arm_refusal(at, names, sets).is_some() {
            return None;
        }
        let mut agreed = Agreed {
            armed_at: at,
            ..Agreed::default()
        };
        let carried = by_node(names);
        let mut last = None;
        for (group, set) in sets {
            let before = self.leases[group];
            let minted = self.assign_one(*group, before.holder);
            agreed.groups.insert(
                *group,
                GroupSets {
                    set: set.clone(),
                    tenure: before.epoch,
                    chain: vec![ChainEntry {
                        epoch: before.epoch,
                        set: set.clone(),
                    }],
                },
            );
            for id in set {
                if let Some(name) = carried.get(id) {
                    agreed.names.insert(*id, (*name).to_owned());
                }
            }
            last = Some(minted);
        }
        self.agreed = Some(agreed);
        last
    }

    /// Apply a request to an armed state.
    pub(super) fn apply_armed(&mut self, req: &LeaseRequest) -> Option<LeaseResponse> {
        let applied = match req {
            LeaseRequest::Place { names, changes } => self.place(names, changes),
            LeaseRequest::Seal { seals } => {
                self.seal(seals);
                None
            }
            LeaseRequest::Disarm { at } => {
                if self.disarm_refusal(*at).is_none() {
                    self.agreed = None;
                }
                None
            }
            // Founding a factor, and only that: a factor that changed under leases
            // which have sets would be one no group was built for.
            LeaseRequest::SetReplicas { .. } => {
                if self.leases.is_empty() {
                    self.replication.apply(req);
                }
                None
            }
            // These name a holder and no set, or count over sets no node agreed on.
            // What a factor change is on agreed sets is not defined yet.
            LeaseRequest::Assign { .. }
            | LeaseRequest::AssignMany { .. }
            | LeaseRequest::BeginReplicaChange { .. }
            | LeaseRequest::CommitReplicaChange { .. }
            | LeaseRequest::Arm { .. } => None,
        };
        debug_assert!(self
            .agreed
            .as_ref()
            .is_none_or(|agreed| agreed.fits(&self.leases)));
        applied
    }

    /// Why a set-change request with these names would do nothing at all, whatever
    /// its changes: the state is not armed, or the names are at fault, or they go
    /// against the names the state holds. A node keeps the name it has, and a name the
    /// state holds belongs to its node.
    fn place_refusal(&self, names: &Names) -> Option<Refusal> {
        let Some(agreed) = &self.agreed else {
            return Some(Refusal::NotArmed);
        };
        if let Some(fault) = names_fault(names) {
            return Some(fault);
        }
        let taken: BTreeMap<&str, RaftNodeId> = agreed
            .names
            .iter()
            .map(|(id, name)| (name.as_str(), *id))
            .collect();
        names.iter().find_map(|(id, name)| {
            let renamed = agreed.names.get(id).is_some_and(|held| held != name);
            let of_another = taken.get(name.as_str()).is_some_and(|other| other != id);
            (renamed || of_another).then_some(Refusal::Name(*id))
        })
    }

    /// Why this one change of a set-change request would be skipped, given the
    /// request's names. Asked of the state the changes before it left, and of names
    /// that are not themselves at fault: a request whose names are does nothing at
    /// all ([`refusal`](Self::refusal) says so), whatever this answers. It does not
    /// know of the request's other changes either: a group moves once in a request.
    #[must_use]
    pub fn change_refusal(&self, change: &SetChange, names: &Names) -> Option<Refusal> {
        self.change_fault(change, &by_node(names))
    }

    /// [`change_refusal`](Self::change_refusal), over names already indexed.
    fn change_fault(&self, change: &SetChange, carried: &Carried<'_>) -> Option<Refusal> {
        let Some(agreed) = &self.agreed else {
            return Some(Refusal::NotArmed);
        };
        let group = change.group;
        if group >= GROUPS_MAX {
            return Some(Refusal::Group(group));
        }
        if !is_set(&change.set) {
            return Some(Refusal::Set(group));
        }
        let lease = self.get(group);
        if change.expect != lease.map_or(0, |lease| lease.epoch) {
            return Some(Refusal::Epoch(group));
        }
        if let (Some(lease), Some(sets)) = (lease, agreed.groups.get(&group)) {
            if sets.set == change.set {
                return Some(Refusal::Unchanged(group));
            }
            let limit = if change.set[0] == lease.holder {
                CHAIN_SAME_HOLDER_MAX
            } else {
                CHAIN_MAX
            };
            if sets.chain.len() >= limit {
                return Some(Refusal::ChainFull(group));
            }
        }
        // Every member comes with its name, one the state holds already too: that is
        // what sets the name beside the one the state has for that node.
        if let Some(unnamed) = change.set.iter().find(|id| !carried.contains_key(id)) {
            return Some(Refusal::Unnamed(*unnamed));
        }
        let added = change
            .set
            .iter()
            .filter(|id| !agreed.names.contains_key(id))
            .count();
        (agreed.names.len() + added > NAMES_MAX).then_some(Refusal::NamesFull)
    }

    /// Change the sets of groups, each change by itself and in order: a change that
    /// does not fit is skipped and the others go on. A change that applies mints an
    /// epoch; the lease it replaces, with its set, goes to the end of the group's
    /// chain; the tenure begins anew only when the holder changes.
    ///
    /// A group moves once in one request. A second change for a group the request has
    /// moved is skipped, whatever epoch it names: every epoch on a chain is then one
    /// that a holder could have learned of and served at.
    ///
    /// This one request is a takeover, the replacement of a member, a move, and the
    /// first lease of a group in an armed state.
    fn place(&mut self, names: &Names, changes: &[SetChange]) -> Option<LeaseResponse> {
        if self.place_refusal(names).is_some() {
            return None;
        }
        let carried = by_node(names);
        let mut moved = BTreeSet::new();
        let mut last = None;
        for change in changes {
            if moved.contains(&change.group) || self.change_fault(change, &carried).is_some() {
                continue;
            }
            let Some(agreed) = self.agreed.as_mut() else {
                break;
            };
            let before = self.leases.get(&change.group).copied();
            let minted = mint(
                &mut self.leases,
                &mut self.next_epoch,
                change.group,
                change.set[0],
            );
            let sets = agreed
                .groups
                .entry(change.group)
                .or_insert_with(|| GroupSets {
                    set: Vec::new(),
                    tenure: minted.epoch,
                    chain: Vec::new(),
                });
            if let Some(before) = before {
                let replaced = std::mem::take(&mut sets.set);
                sets.chain.push(ChainEntry {
                    epoch: before.epoch,
                    set: replaced,
                });
                if before.holder != minted.holder {
                    sets.tenure = minted.epoch;
                }
            }
            sets.set.clone_from(&change.set);
            for id in &change.set {
                if let (false, Some(name)) = (agreed.names.contains_key(id), carried.get(id)) {
                    agreed.names.insert(*id, (*name).to_owned());
                }
            }
            moved.insert(change.group);
            last = Some(minted);
        }
        last
    }

    /// Seal: for each `(group, carried)`, the holder of the group at epoch `carried`
    /// has carried forward everything the chain holds below that epoch, and those
    /// entries go. The entry at `carried`, if a later change has put it on the chain,
    /// and every newer one stay: a seal that lost the race with a set change removes
    /// what was carried and keeps what was not.
    ///
    /// A pair that names an epoch the group does not have, as its present one or on
    /// its chain, is skipped. The names nothing mentions any more go with the entries.
    fn seal(&mut self, seals: &[(GroupId, Epoch)]) {
        let Some(agreed) = self.agreed.as_mut() else {
            return;
        };
        let mut removed = false;
        for (group, carried) in seals {
            let (Some(lease), Some(sets)) = (self.leases.get(group), agreed.groups.get_mut(group))
            else {
                continue;
            };
            if lease.epoch != *carried && !sets.chain.iter().any(|e| e.epoch == *carried) {
                continue;
            }
            let before = sets.chain.len();
            sets.chain.retain(|entry| entry.epoch >= *carried);
            removed |= sets.chain.len() != before;
        }
        if removed {
            let mentioned = agreed.mentioned();
            agreed.names.retain(|id, _| mentioned.contains(id));
        }
    }

    /// Why a disarming that names this counter would do nothing.
    ///
    /// Empty chains are needed and are not enough. A disarming drops every set, and
    /// from then on each holder forms its set by itself again, at the epoch it has:
    /// whoever proposes one has first to bring every set to what that rule forms. The
    /// counter makes what the proposer looked at and what the request lands on the
    /// same state.
    ///
    /// A state with no lease cannot be disarmed. Neither an arming nor a disarming
    /// mints there, so the counter would not tell one armed period from the next.
    fn disarm_refusal(&self, at: Epoch) -> Option<Refusal> {
        let Some(agreed) = &self.agreed else {
            return Some(Refusal::NotArmed);
        };
        if at != self.next_epoch {
            return Some(Refusal::Counter {
                at,
                counter: self.next_epoch,
            });
        }
        if let Some((group, _)) = agreed
            .groups
            .iter()
            .find(|(_, sets)| !sets.chain.is_empty())
        {
            return Some(Refusal::Chain(*group));
        }
        if self.replication.change.is_some() {
            return Some(Refusal::FactorChangeOpen);
        }
        self.leases.is_empty().then_some(Refusal::NoLease)
    }
}

/// Whether stored bytes are an armed state: they begin with the marker.
#[must_use]
pub fn is_armed_bytes(bytes: &[u8]) -> bool {
    bytes.starts_with(&ARMED_MAGIC)
}

#[cfg(test)]
mod tests {
    use super::super::testing::{hex, unhex};
    use super::super::{decode_state, encode_state};
    use super::{
        is_armed_bytes, Agreed, ChainEntry, ChainLink, Counted, GroupSets, Refusal, SetChange,
        ARMED_FORMAT, ARMED_MAGIC, CHAIN_MAX, CHAIN_SAME_HOLDER_MAX, GROUPS_MAX, NAMES_MAX,
        NAME_MAX_BYTES, SET_MAX,
    };
    use crate::invariants::{check_agreed, check_lease_step, LeaseLog, Violation};
    use crate::lease::Epoch;
    use crate::lease_raft::{
        GroupId, LeaseMap, LeaseRecord, LeaseRequest, RaftNodeId, ReplicationRecord, REPLICAS_MAX,
    };
    use std::collections::BTreeMap;

    /// The lease table of the 1.3.0 goldens: groups 3, 9 and 200 held by nodes 2, 1
    /// and 7 at epochs 2, 1 and 3; the counter at 3.
    fn table() -> LeaseMap {
        let mut map = LeaseMap::new();
        map.apply(&LeaseRequest::Assign { group: 9, node: 1 });
        map.apply(&LeaseRequest::AssignMany {
            assignments: vec![(3, 2), (200, 7)],
        });
        map
    }

    fn named(pairs: &[(RaftNodeId, &str)]) -> Vec<(RaftNodeId, String)> {
        pairs
            .iter()
            .map(|(id, name)| (*id, (*name).to_owned()))
            .collect()
    }

    /// The arming of [`table`]: every group's set, holder first.
    fn arming() -> LeaseRequest {
        LeaseRequest::Arm {
            at: 3,
            names: named(&[(1, "a"), (2, "b"), (7, "g")]),
            sets: vec![(3, vec![2, 1]), (9, vec![1, 2]), (200, vec![7])],
        }
    }

    /// [`table`], armed: the leases are at epochs 4, 5 and 6 and the counter at 6.
    fn armed() -> LeaseMap {
        let mut map = table();
        assert_eq!(
            map.apply(&arming()).map(|l| (l.group, l.epoch)),
            Some((200, 6))
        );
        map
    }

    fn place(
        names: &[(RaftNodeId, &str)],
        changes: &[(GroupId, Epoch, &[RaftNodeId])],
    ) -> LeaseRequest {
        LeaseRequest::Place {
            names: named(names),
            changes: changes
                .iter()
                .map(|(group, expect, set)| SetChange {
                    group: *group,
                    expect: *expect,
                    set: set.to_vec(),
                })
                .collect(),
        }
    }

    /// A set change that carries the name of every member, as a request has to: the
    /// names [`NODES`] gives them.
    fn moved(changes: &[Change]) -> LeaseRequest {
        let members = changes.iter().flat_map(|(_, _, set)| set.iter());
        let names: Vec<(RaftNodeId, &str)> = NODES
            .into_iter()
            .filter(|(id, _)| members.clone().any(|member| member == id))
            .collect();
        place(&names, changes)
    }

    fn seal(seals: &[(GroupId, Epoch)]) -> LeaseRequest {
        LeaseRequest::Seal {
            seals: seals.to_vec(),
        }
    }

    fn bytes(map: &LeaseMap) -> String {
        hex(&encode_state(map).unwrap())
    }

    /// The chain of `group` as (epoch, set) pairs, oldest first.
    fn chain(map: &LeaseMap, group: GroupId) -> Vec<(Epoch, Vec<RaftNodeId>)> {
        let view = map.view(group).agreed.expect("an agreed group");
        view.chain.into_iter().map(|l| (l.epoch, l.set)).collect()
    }

    fn lease(map: &LeaseMap, group: GroupId) -> (RaftNodeId, Epoch) {
        let lease = map.get(group).expect("a lease");
        (lease.holder, lease.epoch)
    }

    /// Apply `req`, expecting it to change nothing, for the reason given.
    fn refused(map: &mut LeaseMap, req: &LeaseRequest, why: Refusal) {
        let before = map.clone();
        assert_eq!(map.refusal(req), Some(why), "{req}");
        assert_eq!(map.apply(req), None, "{req}");
        assert_eq!(*map, before, "{req} changed the state");
    }

    /// What a state says of a node in a group lists every epoch whose set names the
    /// node, of the chain and the present one, and whether the entry from before the
    /// arming does, while it stands: across an arming, a set change, a seal and a
    /// disarming. Every step is one the lease rules allow.
    #[test]
    fn naming_lists_every_epoch_that_names_a_node() {
        use super::Naming;
        let step = |map: &mut LeaseMap, req: &LeaseRequest| {
            let before = map.clone();
            map.apply(req);
            assert_ne!(*map, before, "{req} changed nothing");
            let faults = crate::invariants::check_lease_step(&before, req, map);
            assert!(faults.is_empty(), "{req}: {faults:?}");
        };
        let of = |map: &LeaseMap, group, node| {
            let naming = map.naming(group, node);
            (naming.legacy, naming.named_at)
        };
        let mut map = table();
        let unarmed = Naming {
            high: 3,
            ..Naming::default()
        };
        assert_eq!(
            map.naming(9, 1),
            unarmed,
            "a state that is not armed says nothing"
        );

        // Armed: group 9 ran under node 1 at epoch 1 and is minted again at 5.
        step(&mut map, &arming());
        assert_eq!(of(&map, 9, 1), (Some(true), vec![1, 5]));
        assert_eq!(of(&map, 9, 2), (Some(true), vec![1, 5]));
        assert_eq!(of(&map, 9, 7), (Some(false), vec![]));
        assert_eq!(of(&map, 200, 7), (Some(true), vec![3, 6]));
        // A group without a lease: armed, and nothing else.
        let unleased = map.naming(77, 1);
        assert!(unleased.armed && !unleased.leased && unleased.present == 0);
        assert_eq!((unleased.legacy, unleased.named_at), (None, vec![]));

        // The set changes: node 2 leaves and node 5 comes, at epoch 7.
        step(&mut map, &moved(&[(9, 5, &[1, 5])]));
        assert_eq!(of(&map, 9, 1), (Some(true), vec![1, 5, 7]));
        assert_eq!(
            of(&map, 9, 2),
            (Some(true), vec![1, 5]),
            "named by the chain only"
        );
        assert_eq!(of(&map, 9, 5), (Some(false), vec![7]), "a newcomer");
        assert_eq!(of(&map, 3, 5), (Some(false), vec![]), "another group");

        // The seal takes the chain, and with it the entry from before the arming.
        step(&mut map, &seal(&[(9, 7)]));
        assert_eq!(of(&map, 9, 1), (None, vec![7]));
        assert_eq!(of(&map, 9, 2), (None, vec![]));
        assert_eq!(of(&map, 9, 5), (None, vec![7]));
        assert_eq!(
            of(&map, 3, 2),
            (Some(true), vec![2, 4]),
            "an unsealed group stands"
        );

        // Another set change puts an agreed entry on the chain. It is not the entry
        // from before the arming, which stays gone.
        step(&mut map, &moved(&[(9, 7, &[1, 2])]));
        assert_eq!(of(&map, 9, 1), (None, vec![7, 8]));
        assert_eq!(of(&map, 9, 5), (None, vec![7]));
        assert_eq!(of(&map, 9, 2), (None, vec![8]));

        // Every chain has to be empty for a disarming.
        step(&mut map, &seal(&[(3, 4), (9, 8), (200, 6)]));
        let high = map.high_epoch();
        step(&mut map, &LeaseRequest::Disarm { at: high });
        let unarmed = Naming {
            high,
            ..Naming::default()
        };
        assert_eq!(map.naming(9, 1), unarmed);
    }

    /// The present epoch a state gives for a group is the group's lease epoch, not
    /// the counter: other groups mint epochs too. And the counter is the last epoch
    /// minted anywhere.
    #[test]
    fn naming_gives_the_groups_present_epoch() {
        let mut map = armed();
        let at = |map: &LeaseMap, group| {
            let naming = map.naming(group, 1);
            (naming.present, naming.high)
        };
        assert_eq!(
            (at(&map, 3), at(&map, 9), at(&map, 200)),
            ((4, 6), (5, 6), (6, 6))
        );
        map.apply(&moved(&[(9, 5, &[1, 5])]));
        assert_eq!((at(&map, 3), at(&map, 9)), ((4, 7), (7, 7)));
        // Every leased group, with what the armed state holds for it.
        let groups = map.agreed_groups().expect("armed");
        let listed: Vec<(GroupId, Epoch, Vec<RaftNodeId>, usize)> = groups
            .iter()
            .map(|(group, lease, agreed)| {
                (*group, lease.epoch, agreed.set.clone(), agreed.chain.len())
            })
            .collect();
        assert_eq!(
            listed,
            [
                (3, 4, vec![2, 1], 1),
                (9, 7, vec![1, 5], 2),
                (200, 6, vec![7], 1)
            ]
        );
        assert_eq!(table().agreed_groups(), None, "a state that is not armed");
    }

    /// The limits are part of the format: two builds that differ in one would apply
    /// one log differently.
    #[test]
    fn the_format_constants_are_pinned() {
        assert_eq!(GROUPS_MAX, 256);
        assert_eq!(GROUPS_MAX, crate::placement::NUM_GROUPS);
        assert_eq!(SET_MAX, 7);
        assert_eq!(SET_MAX, usize::from(REPLICAS_MAX));
        assert_eq!(CHAIN_SAME_HOLDER_MAX, 16);
        assert_eq!(CHAIN_MAX, 32);
        assert_eq!(NAMES_MAX, 1024);
        assert_eq!(NAME_MAX_BYTES, 255);
        assert_eq!(ARMED_MAGIC, [0xff; 10]);
        assert_eq!(ARMED_FORMAT, 1);
    }

    /// On a state that is not armed, of the four requests only a fitting arming does
    /// anything: the bytes stay 1.3.0's.
    #[test]
    fn the_new_requests_do_nothing_until_the_state_is_armed() {
        let mut bare = table();
        let mut factor = table();
        factor.apply(&LeaseRequest::SetReplicas { r: 2 });
        for map in [&mut bare, &mut factor] {
            let before = bytes(map);
            let stale = LeaseRequest::Arm {
                at: 2,
                names: named(&[(1, "a"), (2, "b"), (7, "g")]),
                sets: vec![(3, vec![2, 1]), (9, vec![1, 2]), (200, vec![7])],
            };
            for req in [
                place(&[(5, "e")], &[(9, 1, &[1, 5])]),
                seal(&[(9, 1)]),
                LeaseRequest::Disarm { at: 3 },
                stale,
            ] {
                assert_eq!(map.apply(&req), None, "{req}");
                assert!(map.refusal(&req).is_some(), "{req}");
                assert_eq!(bytes(map), before, "{req}");
            }
            assert!(!map.is_armed() && map.chains_empty());
            assert_eq!(map.view(9).agreed, None);
            assert_eq!(map.tenure_start(9), 1, "unarmed: the lease's epoch");
        }
    }

    /// An arming keeps every holder, mints every lease again in group order, and puts
    /// the lease each group had on its chain with the set it is given. That entry is
    /// the one that is not an agreed one. The tenure is the epoch the lease had.
    #[test]
    fn arming_keeps_every_holder_and_chains_the_lease_it_replaces() {
        let map = armed();
        assert_eq!(map.armed_at(), Some(3));
        assert_eq!(map.high_epoch(), 6);
        assert_eq!(
            [lease(&map, 3), lease(&map, 9), lease(&map, 200)],
            [(2, 4), (1, 5), (7, 6)]
        );
        let view = map.view(3);
        let agreed = view.agreed.unwrap();
        assert_eq!(view.armed_at, Some(3));
        assert_eq!(agreed.set, [2, 1]);
        assert_eq!(agreed.tenure, 2);
        assert_eq!(
            agreed.chain,
            [ChainLink {
                epoch: 2,
                set: vec![2, 1],
                counted: Counted::Legacy
            }]
        );
        assert_eq!(
            agreed.names,
            BTreeMap::from([(1, "a".to_owned()), (2, "b".to_owned())])
        );
        assert_eq!(agreed.members().into_iter().collect::<Vec<_>>(), [1, 2]);
        assert_eq!(chain(&map, 200), [(3, vec![7])]);
        // Group 200's lease was the last one minted: its entry is at the arming point
        // itself, and is from before like the others.
        let last = map.view(200).agreed.unwrap().chain;
        assert_eq!((last[0].epoch, last[0].counted), (3, Counted::Legacy));
        assert_eq!(
            [
                map.tenure_start(3),
                map.tenure_start(9),
                map.tenure_start(200)
            ],
            [2, 1, 3]
        );
        assert_eq!(
            map.names().collect::<Vec<_>>(),
            [(1, "a"), (2, "b"), (7, "g")]
        );

        // A name nothing uses is not stored.
        let mut spare = table();
        let LeaseRequest::Arm {
            at,
            mut names,
            sets,
        } = arming()
        else {
            unreachable!()
        };
        names.push((8, "h".to_owned()));
        spare.apply(&LeaseRequest::Arm { at, names, sets });
        assert_eq!(spare, map);
    }

    /// A change made to a state by hand.
    type Edit = Box<dyn Fn(&mut LeaseMap)>;

    /// One change of a set-change request: the group, the epoch it expects, the set.
    type Change<'a> = (GroupId, Epoch, &'a [RaftNodeId]);

    /// The parts of [`arming`], to change one of.
    struct Arming {
        at: Epoch,
        names: Vec<(RaftNodeId, String)>,
        sets: Vec<(GroupId, Vec<RaftNodeId>)>,
    }

    /// [`arming`] with one thing about it changed.
    fn arming_with(edit: impl Fn(&mut Arming)) -> LeaseRequest {
        let LeaseRequest::Arm { at, names, sets } = arming() else {
            unreachable!()
        };
        let mut parts = Arming { at, names, sets };
        edit(&mut parts);
        LeaseRequest::Arm {
            at: parts.at,
            names: parts.names,
            sets: parts.sets,
        }
    }

    /// An arming that does not fit the table does nothing, and says why.
    #[test]
    fn an_arming_that_does_not_fit_does_nothing() {
        let cases: Vec<(LeaseRequest, Refusal)> = vec![
            (
                arming_with(|a| a.at = 2),
                Refusal::Counter { at: 2, counter: 3 },
            ),
            (
                arming_with(|a| {
                    a.sets.remove(1);
                }),
                Refusal::Table(9),
            ),
            (
                arming_with(|a| a.sets.push((201, vec![7]))),
                Refusal::Table(201),
            ),
            (arming_with(|a| a.sets.swap(0, 1)), Refusal::Table(3)),
            (
                arming_with(|a| a.sets[0].1 = vec![1, 2]),
                Refusal::Holder(3),
            ),
            (arming_with(|a| a.sets[0].1 = vec![]), Refusal::Set(3)),
            (
                arming_with(|a| a.sets[0].1 = vec![2, 1, 2]),
                Refusal::Set(3),
            ),
            (
                arming_with(|a| a.sets[0].1 = vec![2, 1, 3, 4, 5, 6, 7, 8]),
                Refusal::Set(3),
            ),
            (
                arming_with(|a| a.sets[0].1 = vec![2, 5]),
                Refusal::Unnamed(5),
            ),
            (
                arming_with(|a| a.names[0].1 = String::new()),
                Refusal::Name(1),
            ),
            (
                arming_with(|a| a.names[0].1 = "x".repeat(256)),
                Refusal::Name(1),
            ),
            (
                arming_with(|a| a.names.push((1, "again".to_owned()))),
                Refusal::Name(1),
            ),
            (
                arming_with(|a| a.names.push((8, "a".to_owned()))),
                Refusal::Name(8),
            ),
        ];
        for (req, why) in cases {
            let mut map = table();
            let before = bytes(&map);
            refused(&mut map, &req, why);
            assert_eq!(bytes(&map), before);
        }
    }

    /// Nor does one that the state itself turns away: a lease for a group that is
    /// none, an open factor change, a state that is armed already, and more nodes
    /// than the state may name.
    #[test]
    fn an_arming_is_turned_away_by_what_the_state_holds() {
        let mut high = table();
        high.apply(&LeaseRequest::Assign {
            group: 256,
            node: 7,
        });
        let arm = arming_with(|a| {
            a.at = 4;
            a.sets.push((256, vec![7]));
        });
        refused(&mut high, &arm, Refusal::Group(256));

        let mut changing = table();
        changing.apply(&LeaseRequest::SetReplicas { r: 2 });
        changing.apply(&LeaseRequest::BeginReplicaChange { from: 2, to: 3 });
        let at = changing.high_epoch();
        let arm = arming_with(|a| a.at = at);
        refused(&mut changing, &arm, Refusal::FactorChangeOpen);

        let mut twice = armed();
        refused(&mut twice, &arming(), Refusal::Armed);

        // The state names 1024 nodes and no more: 146 groups over seven nodes each
        // and one over two are 1024, and with a third node in that one, 1025.
        for (last, fits) in [(2u64, true), (3, false)] {
            let mut wide = LeaseMap::new();
            let ids = |group: u64| (0..7).map(move |i| 1000 + group * 7 + i);
            let mut names = Vec::new();
            let mut sets = Vec::new();
            for group in 0..147 {
                let width = if group == 146 { last } else { 7 };
                let set: Vec<RaftNodeId> =
                    ids(group).take(usize::try_from(width).unwrap()).collect();
                wide.apply(&LeaseRequest::Assign {
                    group,
                    node: set[0],
                });
                names.extend(set.iter().map(|id| (*id, format!("n{id}"))));
                sets.push((group, set));
            }
            let arm = LeaseRequest::Arm {
                at: 147,
                names,
                sets,
            };
            if fits {
                assert_eq!(wide.refusal(&arm), None);
                assert!(wide.apply(&arm).is_some());
                assert_eq!(wide.names().count(), NAMES_MAX);
                assert_eq!(check_agreed(&wide), []);
            } else {
                refused(&mut wide, &arm, Refusal::NamesFull);
            }
        }
    }

    /// A table without a lease arms with nothing, founds its factor, and gets its
    /// groups from set changes that expect epoch 0: no entry from before, an empty
    /// chain, a tenure at the first epoch.
    #[test]
    fn an_empty_table_arms_and_founds_its_groups_from_epoch_zero() {
        let mut map = LeaseMap::new();
        let arm = LeaseRequest::Arm {
            at: 0,
            names: Vec::new(),
            sets: Vec::new(),
        };
        assert_eq!(map.refusal(&arm), None);
        assert_eq!(map.apply(&arm), None, "nothing to mint");
        assert!(map.is_armed());
        assert_eq!(map.armed_at(), Some(0));

        map.apply(&LeaseRequest::SetReplicas { r: 2 });
        assert_eq!(map.replication().replicas, Some(2), "the factor is founded");
        let found = place(
            &[(1, "a"), (2, "b")],
            &[(4, 0, &[1, 2]), (256, 0, &[1, 2]), (5, 1, &[1, 2])],
        );
        assert_eq!(
            map.apply(&found).map(|l| (l.group, l.holder, l.epoch)),
            Some((4, 1, 1))
        );
        assert_eq!(map.get(256), None, "a group that is none");
        assert_eq!(map.get(5), None, "a first lease expects epoch 0");
        assert_eq!(chain(&map, 4), []);
        assert_eq!(map.tenure_start(4), 1);
        assert_eq!(map.copy_wanted(4, 2), Some(true));

        let before = map.clone();
        map.apply(&LeaseRequest::SetReplicas { r: 3 });
        assert_eq!(map, before, "a factor that is founded is not founded again");
    }

    /// A set change mints an epoch and puts what it replaces at the end of the
    /// group's chain: for a new holder, for the same holder with another set, for the
    /// same nodes in another order, and for several groups in one request.
    #[test]
    fn a_set_change_mints_an_epoch_and_chains_what_it_replaces() {
        let mut map = armed();
        // Group 9, held by 1 over [1, 2] at epoch 5: the second copy is replaced.
        let last = map.apply(&moved(&[(9, 5, &[1, 5])])).unwrap();
        assert_eq!((last.group, last.holder, last.epoch), (9, 1, 7));
        assert_eq!(chain(&map, 9), [(1, vec![1, 2]), (5, vec![1, 2])]);
        assert_eq!(map.view(9).agreed.unwrap().set, [1, 5]);
        assert_eq!(map.name_of(5), Some("e"));
        let counted: Vec<Counted> = map
            .view(9)
            .agreed
            .unwrap()
            .chain
            .iter()
            .map(|l| l.counted)
            .collect();
        assert_eq!(counted, [Counted::Legacy, Counted::Agreed]);

        // Group 3 goes to another holder; group 200's set is turned around a new node.
        let last = map
            .apply(&moved(&[(3, 4, &[1, 2]), (200, 6, &[7, 5])]))
            .unwrap();
        assert_eq!((last.group, last.epoch), (200, 9));
        assert_eq!(lease(&map, 3), (1, 8));
        assert_eq!(chain(&map, 3), [(2, vec![2, 1]), (4, vec![2, 1])]);
        assert_eq!(chain(&map, 200), [(3, vec![7]), (6, vec![7])]);

        // The same nodes, the other first: a change of holder like any other.
        assert!(map.apply(&moved(&[(200, 9, &[5, 7])])).is_some());
        assert_eq!(lease(&map, 200), (5, 10));
        assert_eq!(map.high_epoch(), 10);
    }

    /// A change that names another epoch than the group's, or does not fit, is
    /// skipped and the rest of the request applies. Two leaders that propose one
    /// change mint once.
    #[test]
    fn a_set_change_that_does_not_fit_is_skipped_and_the_rest_applies() {
        let skipped: Vec<(Change, Refusal)> = vec![
            ((9, 4, &[1, 5]), Refusal::Epoch(9)),
            ((9, 0, &[1, 5]), Refusal::Epoch(9)),
            ((4, 1, &[1, 5]), Refusal::Epoch(4)),
            ((9, 5, &[1, 2]), Refusal::Unchanged(9)),
            ((9, 5, &[]), Refusal::Set(9)),
            ((9, 5, &[1, 1]), Refusal::Set(9)),
            ((9, 5, &[1, 2, 3, 4, 5, 6, 7, 8]), Refusal::Set(9)),
            ((9, 5, &[1, 6]), Refusal::Unnamed(6)),
            ((4, 0, &[6]), Refusal::Unnamed(6)),
            ((256, 0, &[1, 2]), Refusal::Group(256)),
        ];
        // The names of every node but 6 and 8.
        let names = [(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e"), (7, "g")];
        for (change, why) in skipped {
            let mut map = armed();
            let (group, expect, set) = change;
            let one = SetChange {
                group,
                expect,
                set: set.to_vec(),
            };
            assert_eq!(map.change_refusal(&one, &named(&names)), Some(why));
            // Alone it is nothing; with another change, that one applies.
            refused(&mut map, &place(&names, &[change]), Refusal::Nothing);
            let last = map.apply(&place(&names, &[change, (200, 6, &[7, 5])]));
            assert_eq!(last.map(|l| (l.group, l.epoch)), Some((200, 7)), "{why:?}");
        }

        // A member the state names already still comes with its name: without it the
        // change is skipped, which is what sets a name beside the one the state holds.
        let mut map = armed();
        refused(
            &mut map,
            &place(&[(5, "e")], &[(9, 5, &[1, 5])]),
            Refusal::Nothing,
        );

        // The request a second time changes nothing: its epoch is gone.
        let twice = place(&names, &[(9, 5, &[1, 5]), (9, 5, &[1, 7])]);
        assert_eq!(map.apply(&twice).map(|l| l.epoch), Some(7));
        assert_eq!(map.view(9).agreed.unwrap().set, [1, 5]);
        refused(&mut map, &twice, Refusal::Nothing);
    }

    /// A group moves once in one request, also when a second change names the epoch
    /// the first one mints: an epoch on a chain is one a holder could have served at,
    /// and no node learns of an epoch that came and went inside one entry.
    #[test]
    fn a_group_moves_once_in_one_request() {
        let mut map = armed();
        // Group 9 stands at 5 and the counter at 6: the first change mints 7.
        let both = moved(&[(9, 5, &[1, 5]), (9, 7, &[1, 2]), (200, 6, &[7, 1])]);
        assert_eq!(map.apply(&both).map(|l| (l.group, l.epoch)), Some((200, 8)));
        assert_eq!(lease(&map, 9), (1, 7));
        assert_eq!(map.view(9).agreed.unwrap().set, [1, 5]);
        assert_eq!(chain(&map, 9), [(1, vec![1, 2]), (5, vec![1, 2])]);
        assert_eq!(check_agreed(&map), []);
        assert_eq!(check_lease_step(&armed(), &both, &map), []);

        // A change that was skipped does not count: the next one for the group applies.
        let mut map = armed();
        let second = moved(&[(9, 4, &[1, 5]), (9, 5, &[1, 7])]);
        assert_eq!(map.apply(&second).map(|l| l.epoch), Some(7));
        assert_eq!(map.view(9).agreed.unwrap().set, [1, 7]);
        // A first lease moves once as well.
        let first = moved(&[(4, 0, &[1, 2]), (4, 8, &[2, 1])]);
        assert_eq!(map.apply(&first).map(|l| (l.holder, l.epoch)), Some((1, 8)));
        assert_eq!(chain(&map, 4), []);
    }

    /// The same members with the followers in another order are another set. The
    /// change applies and mints an epoch, the set it replaces goes onto the chain,
    /// and the tenure stays, since the holder does. The planner turns a set around
    /// in this way for a follower whose copy was lost (the choices of task T9, 2).
    /// The same order once more is no change.
    #[test]
    fn the_same_members_in_another_order_are_a_set_change_that_keeps_the_tenure() {
        let mut map = armed();
        map.apply(&moved(&[(9, 5, &[1, 2, 5])]));
        map.apply(&seal(&[(9, 7)]));
        let tenure = map.tenure_start(9);
        assert_eq!((lease(&map, 9), chain(&map, 9)), ((1, 7), vec![]));
        let turned = moved(&[(9, 7, &[1, 5, 2])]);
        assert_eq!(map.refusal(&turned), None);
        let before = map.clone();
        map.apply(&turned);
        assert_eq!(check_lease_step(&before, &turned, &map), []);
        assert_eq!(map.view(9).agreed.expect("an agreed group").set, [1, 5, 2]);
        assert_eq!(lease(&map, 9), (1, 8));
        assert_eq!(chain(&map, 9), [(7, vec![1, 2, 5])]);
        assert_eq!(map.tenure_start(9), tenure);
        let again = moved(&[(9, 8, &[1, 5, 2])]);
        assert_eq!(map.refusal(&again), Some(Refusal::Nothing));
    }

    /// The tenure begins with the holder and stays through the changes of its own
    /// set. A node that gets a group back begins a new one. And the start of the
    /// tenure, as a copy's floor reads it, never falls: not at an arming, and not at
    /// a disarming, where the state forgets it.
    #[test]
    fn the_tenure_begins_with_the_holder_and_its_start_never_falls() {
        let mut map = table();
        let mut starts = vec![map.tenure_start(9)];
        let mut step = |map: &mut LeaseMap, req: LeaseRequest| {
            map.apply(&req);
            starts.push(map.tenure_start(9));
        };
        step(&mut map, arming()); // 1 holds 9 at epoch 5; the tenure stays at 1
        assert_eq!(map.tenure_start(9), 1);
        step(&mut map, moved(&[(9, 5, &[1, 5])])); // the same holder: 7
        assert_eq!(map.tenure_start(9), 1);
        step(&mut map, seal(&[(9, 7)]));
        assert_eq!(map.tenure_start(9), 1);
        step(&mut map, moved(&[(9, 7, &[2, 1])])); // another holder: epoch 8
        assert_eq!(map.tenure_start(9), 8);
        step(&mut map, moved(&[(9, 8, &[1, 2])])); // and back: epoch 9
        assert_eq!(map.tenure_start(9), 9);
        step(&mut map, moved(&[(9, 9, &[1, 5])])); // its own change: epoch 10
        assert_eq!(map.tenure_start(9), 9);
        step(&mut map, seal(&[(3, 4), (9, 10), (200, 6)]));
        step(&mut map, LeaseRequest::Disarm { at: 10 });
        assert!(!map.is_armed());
        assert_eq!(map.tenure_start(9), 10, "unarmed: the lease's epoch");
        let again = LeaseRequest::Arm {
            at: 10,
            names: named(&[(1, "a"), (2, "b"), (5, "e"), (7, "g")]),
            sets: vec![(3, vec![2, 1]), (9, vec![1, 5]), (200, vec![7])],
        };
        step(&mut map, again);
        assert!(map.is_armed());
        assert_eq!(map.tenure_start(9), 10);
        assert!(starts.windows(2).all(|w| w[0] <= w[1]), "{starts:?}");
    }

    /// A seal removes what lies below the epoch it names and nothing at or above it.
    /// One that lost the race with a set change keeps the entry that change put on
    /// the chain, whichever of the two committed first.
    #[test]
    fn a_seal_drops_what_lies_below_it_and_nothing_at_or_above() {
        // No race: the holder at 5 carried, the seal names 5, the chain is empty.
        let mut plain = armed();
        plain.apply(&seal(&[(9, 5)]));
        assert_eq!(chain(&plain, 9), []);
        assert_eq!(chain(&plain, 3), [(2, vec![2, 1])], "another group's chain");

        // The race. The seal for epoch 5 and a change from 5 to 7, in both orders.
        let change = moved(&[(9, 5, &[1, 5])]);
        let mut change_first = armed();
        change_first.apply(&change);
        change_first.apply(&seal(&[(9, 5)]));
        let mut seal_first = armed();
        seal_first.apply(&seal(&[(9, 5)]));
        seal_first.apply(&change);
        assert_eq!(chain(&change_first, 9), [(5, vec![1, 2])]);
        assert_eq!(change_first, seal_first);

        // What names nothing the group has: another group's epoch, one sealed away,
        // none at all, a group without a lease. And the same seal again.
        let mut map = change_first;
        for nothing in [
            seal(&[(9, 4)]),
            seal(&[(9, 1)]),
            seal(&[(9, 0)]),
            seal(&[(9, u64::MAX)]),
            seal(&[(4, 5)]),
            seal(&[(9, 5)]),
            seal(&[]),
        ] {
            refused(&mut map, &nothing, Refusal::Nothing);
        }
        // The present epoch empties the chain.
        map.apply(&seal(&[(9, 7)]));
        assert_eq!(chain(&map, 9), []);
    }

    /// A node is told what it holds: nothing in a state that is not armed, nothing as
    /// a follower of a set or of a group without a lease; as the holder, the group's
    /// epoch and whether earlier sets are left. The version moves at a set change and
    /// at a seal that takes an entry away, and at no seal that takes none.
    #[test]
    fn a_node_is_told_what_it_holds() {
        assert_eq!(table().held(9, 1), None, "not armed");
        let mut map = armed();
        // Group 9 is held by node 1 at epoch 5 over [1, 2], with the entry from
        // before the arming on its chain.
        assert_eq!(lease(&map, 9), (1, 5));
        let first = map.held(9, 1).expect("the holder");
        assert_eq!((first.epoch, first.chained), (5, true));
        assert_eq!(first.version, map.version(9));
        assert_eq!(map.held(9, 2), None, "a follower");
        assert_eq!(map.held(4, 1), None, "no lease");

        map.apply(&seal(&[(9, 5)]));
        let sealed = map.held(9, 1).expect("the holder");
        assert_eq!((sealed.epoch, sealed.chained), (5, false));
        assert_ne!(sealed.version, first.version, "a seal moves the version");
        map.apply(&seal(&[(9, 5)]));
        assert_eq!(
            map.held(9, 1),
            Some(sealed.clone()),
            "a seal of nothing does not"
        );

        map.apply(&moved(&[(9, 5, &[1, 5])]));
        let changed = map.held(9, 1).expect("the holder");
        assert_eq!((changed.epoch, changed.chained), (7, true));
        assert_ne!(changed.version, sealed.version);
    }

    /// What a record allows: the one seal that names the record's epoch, and that only
    /// where it takes an entry off the chain. `seal_for` answers exactly where such a
    /// seal would change the state.
    #[test]
    fn a_seal_is_allowed_only_for_the_epoch_the_record_names() {
        // The holder of group 9 at epoch 5 carried. Read before any move, its record
        // allows the seal at 5.
        let mut map = armed();
        assert_eq!(map.seal_for(9, 5), Some((9, 5)));

        // The group moves on to epoch 7 first. The record of 5 still allows the seal at
        // 5, which keeps 5's own entry; nothing makes a seal at 7 of it.
        map.apply(&moved(&[(9, 5, &[1, 5])]));
        assert_eq!(map.seal_for(9, 5), Some((9, 5)));
        map.apply(&seal(&[(9, 5)]));
        assert_eq!(chain(&map, 9), [(5, vec![1, 2])]);

        // The same record read again; an epoch the group never had, one of another
        // group, one sealed away; a group without a lease.
        for epoch in [5, 0, 1, 4, 6, 8, u64::MAX] {
            assert_eq!(map.seal_for(9, epoch), None, "epoch {epoch}");
        }
        assert_eq!(map.seal_for(4, 5), None);
        // The record of the present epoch empties the chain.
        assert_eq!(map.seal_for(9, 7), Some((9, 7)));
        // A state that is not armed seals nothing.
        assert_eq!(table().seal_for(9, 5), None);

        // It answers where the seal would change the state, and nowhere else.
        for state in [armed(), map, table()] {
            for group in [3, 4, 9, 200] {
                for epoch in 0..=9 {
                    let allowed = state.seal_for(group, epoch).is_some();
                    let changes = state.refusal(&seal(&[(group, epoch)])).is_none();
                    assert_eq!(allowed, changes, "group {group}, epoch {epoch}");
                }
            }
        }
    }

    /// A chain takes sixteen entries from changes that keep the holder and thirty-two
    /// in all. At the first limit a change of holder still applies: that is the way
    /// out for a group whose members were replaced faster than its holder could
    /// carry. A seal makes room.
    #[test]
    fn a_chain_takes_sixteen_changes_that_keep_the_holder_and_thirty_two_in_all() {
        let mut map = armed();
        let epoch = |map: &LeaseMap| map.get(200).unwrap().epoch;
        // Node 7 holds group 200; its second copy goes back and forth.
        let mut second = [1, 2].into_iter().cycle();
        // Each step is one the checkers pass, at the limits too.
        let step = |map: &mut LeaseMap, req: &LeaseRequest| {
            let before = map.clone();
            let applied = map.apply(req).is_some();
            let broken = [check_agreed(map), check_lease_step(&before, req, map)].concat();
            assert_eq!(broken, [], "{req}");
            applied
        };
        while map.chain_len(200) < CHAIN_SAME_HOLDER_MAX {
            let set = [7, second.next().unwrap()];
            let change = moved(&[(200, epoch(&map), &set)]);
            assert!(step(&mut map, &change));
        }
        let same = moved(&[(200, epoch(&map), &[7, second.next().unwrap()])]);
        assert_eq!(map.refusal(&same), Some(Refusal::Nothing));
        let LeaseRequest::Place { changes, .. } = &same else {
            unreachable!()
        };
        assert_eq!(
            map.change_refusal(&changes[0], &[]),
            Some(Refusal::ChainFull(200))
        );

        // Another holder is still let in, up to the second limit.
        let mut holders = [[1, 7], [2, 7], [7, 1]].into_iter().cycle();
        while map.chain_len(200) < CHAIN_MAX {
            let set = holders.next().unwrap();
            let change = moved(&[(200, epoch(&map), &set)]);
            assert!(step(&mut map, &change));
        }
        let any = moved(&[(200, epoch(&map), &holders.next().unwrap())]);
        refused(&mut map, &any, Refusal::Nothing);
        assert!(!step(&mut map, &any));
        assert_eq!(map.chain_len(200), 32);

        map.apply(&seal(&[(200, epoch(&map))]));
        assert_eq!(map.chain_len(200), 0);
        assert!(map.apply(&any).is_some(), "a seal makes room");
    }

    /// Names come with the set that first uses a node and go with the seal that
    /// removes the last mention of it: the state names the nodes its sets and chains
    /// mention, and no other.
    #[test]
    fn names_come_with_the_sets_and_go_with_the_last_mention() {
        let ids = |map: &LeaseMap| map.names().map(|(id, _)| id).collect::<Vec<_>>();
        let mut map = armed();
        assert_eq!(ids(&map), [1, 2, 7]);
        // 5 replaces 2 in group 9; a name the change does not use is not kept.
        map.apply(&place(&[(1, "a"), (5, "e"), (6, "f")], &[(9, 5, &[1, 5])]));
        assert_eq!(ids(&map), [1, 2, 5, 7]);
        // Group 3 moves from [2, 1] to [1, 5]. 2 is still on two chains.
        map.apply(&moved(&[(3, 4, &[1, 5])]));
        map.apply(&seal(&[(9, 7)]));
        assert_eq!(ids(&map), [1, 2, 5, 7], "group 3's chain still names 2");
        map.apply(&seal(&[(3, 8)]));
        assert_eq!(ids(&map), [1, 5, 7], "the last mention of 2 is gone");
        assert_eq!(map.name_of(2), None);
        // Named again by a later set, under any name: it is a new mention.
        assert!(map
            .apply(&place(&[(1, "a"), (2, "b2")], &[(9, 7, &[1, 2])]))
            .is_some());
        assert_eq!(map.name_of(2), Some("b2"));
    }

    /// One name to a node and one node to a name. A request that goes against a name
    /// the state holds, or against itself, does nothing at all; a change that would
    /// take the names over their limit is skipped.
    #[test]
    fn a_name_belongs_to_one_node_and_a_node_has_one_name() {
        let change: Change = (9, 5, &[1, 5]);
        let cases: Vec<(Vec<(RaftNodeId, &str)>, Refusal)> = vec![
            (vec![(5, "e"), (1, "other")], Refusal::Name(1)),
            (vec![(5, "a")], Refusal::Name(5)),
            (vec![(5, "e"), (5, "e")], Refusal::Name(5)),
            (vec![(5, "e"), (6, "e")], Refusal::Name(6)),
            (vec![(5, "")], Refusal::Name(5)),
        ];
        for (names, why) in cases {
            let mut map = armed();
            refused(&mut map, &place(&names, &[change]), why);
        }
        let mut map = armed();
        let long = "x".repeat(256);
        refused(&mut map, &place(&[(5, &long)], &[change]), Refusal::Name(5));
        // The name the state holds, given again, is no fault.
        assert!(map
            .apply(&place(&[(1, "a"), (5, "e")], &[change]))
            .is_some());

        // At the limit.
        let mut full = armed();
        let agreed = full.agreed.as_mut().unwrap();
        for id in 100..100 + (NAMES_MAX as u64 - 3) {
            agreed.names.insert(id, format!("n{id}"));
        }
        assert_eq!(full.names().count(), NAMES_MAX);
        let one = SetChange {
            group: 9,
            expect: 5,
            set: vec![1, 5],
        };
        let names = named(&[(1, "a"), (5, "e")]);
        assert_eq!(full.change_refusal(&one, &names), Some(Refusal::NamesFull));
        // The last name the state may hold, and a name of the longest length, go in.
        full.agreed.as_mut().unwrap().names.remove(&100);
        assert_eq!(full.change_refusal(&one, &names), None);
        let longest = "x".repeat(NAME_MAX_BYTES);
        let mut map = armed();
        let named_long = place(&[(1, "a"), (5, &longest)], &[change]);
        assert!(map.apply(&named_long).is_some());
        assert_eq!(map.name_of(5), Some(longest.as_str()));
    }

    /// A disarming waits for every chain, names the counter, and needs a lease. It
    /// gives back the bytes of a state that was never armed.
    #[test]
    fn a_disarming_waits_for_every_chain_and_gives_back_the_old_bytes() {
        let mut map = armed();
        refused(&mut map, &LeaseRequest::Disarm { at: 6 }, Refusal::Chain(3));
        map.apply(&seal(&[(3, 4), (9, 5)]));
        refused(
            &mut map,
            &LeaseRequest::Disarm { at: 6 },
            Refusal::Chain(200),
        );
        map.apply(&seal(&[(200, 6)]));
        assert!(map.chains_empty());
        refused(
            &mut map,
            &LeaseRequest::Disarm { at: 5 },
            Refusal::Counter { at: 5, counter: 6 },
        );
        assert_eq!(map.refusal(&LeaseRequest::Disarm { at: 6 }), None);
        assert_eq!(map.apply(&LeaseRequest::Disarm { at: 6 }), None);
        assert!(!map.is_armed());
        // The table of the golden with its leases minted once more, as bare bytes.
        assert_eq!(bytes(&map), "03030204090105c801070606");
        assert_eq!(map.names().count(), 0);

        // With a factor recorded: the table and the record, as before ADR 0094.
        let mut factor = table();
        factor.apply(&LeaseRequest::SetReplicas { r: 2 });
        factor.apply(&arming());
        factor.apply(&seal(&[(3, 4), (9, 5), (200, 6)]));
        factor.apply(&LeaseRequest::Disarm { at: 6 });
        assert_eq!(bytes(&factor), "03030204090105c801070606010200");

        // What arrives late does nothing.
        for late in [
            moved(&[(9, 5, &[1, 5])]),
            seal(&[(9, 5)]),
            LeaseRequest::Disarm { at: 6 },
        ] {
            refused(&mut map, &late, Refusal::NotArmed);
        }

        // A state that somehow holds an open factor change is not disarmed.
        let mut open = armed();
        open.apply(&seal(&[(3, 4), (9, 5), (200, 6)]));
        open.replication.change = Some(crate::lease_raft::ReplicaChange {
            from: 3,
            to: 2,
            since: 6,
        });
        refused(
            &mut open,
            &LeaseRequest::Disarm { at: 6 },
            Refusal::FactorChangeOpen,
        );
    }

    /// A disarming lands on the state its proposer looked at or on none. A set change
    /// between the look and the request voids it, although a seal has emptied the
    /// chain again by then; neither an arming nor a disarming can be played a second
    /// time.
    #[test]
    fn an_arming_or_a_disarming_from_an_older_state_does_nothing() {
        let mut map = armed();
        map.apply(&seal(&[(3, 4), (9, 5), (200, 6)]));
        // The leader looks: every chain empty, the counter at 6. Then, before its
        // disarming, a change and its seal.
        map.apply(&moved(&[(9, 5, &[1, 5])]));
        map.apply(&seal(&[(9, 7)]));
        assert!(map.chains_empty());
        refused(
            &mut map,
            &LeaseRequest::Disarm { at: 6 },
            Refusal::Counter { at: 6, counter: 7 },
        );

        map.apply(&LeaseRequest::Disarm { at: 7 });
        assert!(!map.is_armed());
        // The arming of the first period, again.
        refused(&mut map, &arming(), Refusal::Counter { at: 3, counter: 7 });
        // A second period, and the first one's disarming.
        let again = LeaseRequest::Arm {
            at: 7,
            names: named(&[(1, "a"), (2, "b"), (5, "e"), (7, "g")]),
            sets: vec![(3, vec![2, 1]), (9, vec![1, 5]), (200, vec![7])],
        };
        assert!(map.apply(&again).is_some());
        assert_eq!(map.armed_at(), Some(7));
        map.apply(&seal(&[(3, 8), (9, 9), (200, 10)]));
        refused(
            &mut map,
            &LeaseRequest::Disarm { at: 7 },
            Refusal::Counter { at: 7, counter: 10 },
        );

        // A table without a lease: no request mints there, so it is not disarmed.
        let mut empty = LeaseMap::new();
        let arm = LeaseRequest::Arm {
            at: 0,
            names: Vec::new(),
            sets: Vec::new(),
        };
        empty.apply(&arm);
        refused(&mut empty, &arm, Refusal::Armed);
        refused(
            &mut empty,
            &LeaseRequest::Disarm { at: 0 },
            Refusal::NoLease,
        );
    }

    /// Once armed, the requests from before name a holder and no set, or count over
    /// sets nobody agreed on: they do nothing. A factor is founded, on a table without
    /// a lease, and does not change after.
    #[test]
    fn the_older_requests_do_nothing_to_an_armed_state() {
        let mut map = armed();
        map.apply(&seal(&[(3, 4), (9, 5), (200, 6)]));
        for req in [
            LeaseRequest::Assign { group: 9, node: 2 },
            LeaseRequest::Assign { group: 4, node: 2 },
            LeaseRequest::AssignMany {
                assignments: vec![(3, 1), (200, 1)],
            },
            LeaseRequest::SetReplicas { r: 2 },
            LeaseRequest::BeginReplicaChange { from: 3, to: 2 },
            LeaseRequest::CommitReplicaChange { to: 2 },
        ] {
            refused(&mut map, &req, Refusal::Armed);
        }
        assert_eq!(map.replication(), ReplicationRecord::default());
    }

    /// The bytes of an armed state: the marker, the format byte, the table, the
    /// record written whether set or not, and the agreed sets. By hand from postcard's
    /// layout first, then from a run; they are this release's and are not frozen
    /// before 1.4.0 is.
    #[test]
    fn an_armed_state_has_its_bytes() {
        let mut empty = LeaseMap::new();
        empty.apply(&LeaseRequest::Arm {
            at: 0,
            names: Vec::new(),
            sets: Vec::new(),
        });
        let smallest = "ffffffffffffffffffff01".to_owned() + "0000" + "0000" + "000000";
        assert_eq!(bytes(&empty), smallest);
        assert_eq!(decode_state(&unhex(&smallest)).unwrap(), empty);

        let golden = [
            "ffffffffffffffffffff01",   // the marker and the format
            "03030204090105c801070606", // the table: every lease minted again
            "0000",                     // the record, unset
            "03",                       // armed at 3
            "03",                       // three groups
            "03020201020102020201",     // 3: [2, 1], tenure 2, chain [(2, [2, 1])]
            "09020102010101020102",     // 9: [1, 2], tenure 1, chain [(1, [1, 2])]
            "c80101070301030107",       // 200: [7], tenure 3, chain [(3, [7])]
            "03010161020162070167",     // the names of 1, 2 and 7
        ]
        .concat();
        let map = armed();
        assert_eq!(bytes(&map), golden);
        assert_eq!(decode_state(&unhex(&golden)).unwrap(), map);

        // With a factor, the record's bytes are the ones 1.3.0 wrote for it.
        let mut factor = table();
        factor.apply(&LeaseRequest::SetReplicas { r: 2 });
        factor.apply(&arming());
        assert_eq!(bytes(&factor), golden.replacen("06060000", "0606010200", 1));
        assert_eq!(
            decode_state(&encode_state(&factor).unwrap()).unwrap(),
            factor
        );

        // After a set change and a seal: a chain of two, then of one; a name more.
        let mut changed = armed();
        changed.apply(&moved(&[(9, 5, &[1, 5])]));
        let read = decode_state(&encode_state(&changed).unwrap()).unwrap();
        assert_eq!(read, changed);
        assert_eq!(chain(&read, 9), [(1, vec![1, 2]), (5, vec![1, 2])]);
        assert!(is_armed_bytes(&encode_state(&changed).unwrap()));
        assert!(!is_armed_bytes(&encode_state(&table()).unwrap()));
    }

    /// 1.3.0's `decode_state`, word for word, over the two shapes it knows.
    fn decode_as_1_3(bytes: &[u8]) -> Result<(Old, ReplicationRecord), postcard::Error> {
        if let Ok(((map, replication), rest)) =
            postcard::take_from_bytes::<(Old, ReplicationRecord)>(bytes)
        {
            if rest.is_empty() {
                return Ok((map, replication));
            }
        }
        match postcard::take_from_bytes::<Old>(bytes)? {
            (map, []) => Ok((map, ReplicationRecord::default())),
            _ => Err(postcard::Error::DeserializeBadEncoding),
        }
    }

    /// The lease table as 1.3.0 has it.
    #[derive(Debug, PartialEq, Eq, serde::Deserialize)]
    struct Old {
        leases: BTreeMap<GroupId, LeaseRecord>,
        next_epoch: Epoch,
    }

    /// A release without ADR 0094 fails on an armed state, on the first thing it
    /// reads: it never takes one for a smaller state. It reads every state that is not
    /// armed, the one after a disarming among them.
    #[test]
    fn a_release_without_agreed_sets_fails_on_an_armed_state_and_reads_the_others() {
        let mut changed = armed();
        changed.apply(&moved(&[(9, 5, &[1, 5])]));
        let mut empty = LeaseMap::new();
        empty.apply(&LeaseRequest::Arm {
            at: 0,
            names: Vec::new(),
            sets: Vec::new(),
        });
        for state in [armed(), changed, empty] {
            let encoded = encode_state(&state).unwrap();
            for cut in 1..=encoded.len() {
                let read = decode_as_1_3(&encoded[..cut]);
                assert!(read.is_err(), "1.3.0 read {cut} bytes of an armed state");
            }
            assert_eq!(
                decode_as_1_3(&encoded),
                Err(postcard::Error::DeserializeBadVarint),
                "at the marker, not further in"
            );
        }

        let mut back = armed();
        back.apply(&seal(&[(3, 4), (9, 5), (200, 6)]));
        back.apply(&LeaseRequest::Disarm { at: 6 });
        let mut factor = table();
        factor.apply(&LeaseRequest::SetReplicas { r: 2 });
        for state in [table(), factor, back] {
            let (old, record) = decode_as_1_3(&encode_state(&state).unwrap()).unwrap();
            assert_eq!(old.next_epoch, state.high_epoch());
            assert_eq!(old.leases.get(&9).copied(), state.get(9));
            assert_eq!(record, state.replication());
        }
    }

    /// No bytes are both: a state that is not armed never begins with the marker, and
    /// bytes that begin with it are an armed state or an error. A cut one, a longer
    /// one, another format and one that contradicts itself are errors.
    #[test]
    fn armed_bytes_are_an_armed_state_or_an_error() {
        let mut factor = table();
        factor.apply(&LeaseRequest::SetReplicas { r: 2 });
        for state in [LeaseMap::new(), table(), factor] {
            let encoded = encode_state(&state).unwrap();
            assert!(!is_armed_bytes(&encoded));
            assert_eq!(decode_state(&encoded).unwrap(), state);
        }

        let encoded = encode_state(&armed()).unwrap();
        for cut in 0..encoded.len() {
            assert!(
                decode_state(&encoded[..cut]).is_err(),
                "{cut} bytes decoded"
            );
        }
        let mut longer = encoded.clone();
        longer.push(0);
        assert!(decode_state(&longer).is_err(), "a byte too many");
        let mut later = encoded.clone();
        later[ARMED_MAGIC.len()] = 2;
        assert!(decode_state(&later).is_err(), "another format");

        // States no request can make: a group with sets and no lease, a lease with no
        // sets, a set that does not begin with the holder, an empty set, an empty set
        // on a chain.
        let broken: Vec<Edit> = vec![
            Box::new(|m| {
                m.leases.remove(&9);
            }),
            Box::new(|m| {
                m.agreed.as_mut().unwrap().groups.remove(&9);
            }),
            Box::new(|m| m.agreed.as_mut().unwrap().groups.get_mut(&9).unwrap().set = vec![2, 1]),
            Box::new(|m| m.agreed.as_mut().unwrap().groups.get_mut(&9).unwrap().set = vec![]),
            Box::new(|m| {
                m.agreed.as_mut().unwrap().groups.get_mut(&9).unwrap().chain[0].set = vec![];
            }),
        ];
        for (i, edit) in broken.iter().enumerate() {
            let mut map = armed();
            edit(&mut map);
            let encoded = encode_state(&map).unwrap();
            assert!(decode_state(&encoded).is_err(), "broken state {i} decoded");
        }
    }

    /// One group as a reader gets it, from one state; and whether a node has to keep
    /// its copy, which the state cannot say while it is not armed, for a group
    /// without a lease, and while an entry from before the arming stands.
    #[test]
    fn a_view_is_of_one_state_and_says_when_it_cannot_tell() {
        let mut map = table();
        assert_eq!(map.view(9).armed_at, None);
        assert_eq!(map.copy_wanted(9, 1), None, "not armed");

        map.apply(&arming());
        assert_eq!(map.copy_wanted(9, 1), None, "the entry from before stands");
        assert_eq!(
            map.copy_wanted(200, 7),
            None,
            "and the one at the arming point"
        );
        assert_eq!(map.copy_wanted(4, 1), None, "no lease");
        map.apply(&moved(&[(9, 5, &[1, 5])]));
        assert_eq!(map.copy_wanted(9, 2), None, "it still stands");
        map.apply(&seal(&[(9, 5)]));
        // The set is [1, 5]; the chain holds (5, [1, 2]).
        assert_eq!(
            [1, 2, 5, 7].map(|node| map.copy_wanted(9, node)),
            [Some(true), Some(true), Some(true), Some(false)]
        );
        map.apply(&seal(&[(9, 7)]));
        assert_eq!(
            map.copy_wanted(9, 2),
            Some(false),
            "no set and no chain names it"
        );

        let view = map.view(9);
        assert_eq!(
            view.lease,
            Some(LeaseRecord {
                holder: 1,
                epoch: 7
            })
        );
        assert_eq!(view.replication, ReplicationRecord::default());
        assert_eq!(view.armed_at, Some(3));
        let agreed = view.agreed.unwrap();
        assert_eq!(
            (agreed.set.as_slice(), agreed.tenure, agreed.chain.len()),
            (&[1, 5][..], 1, 0)
        );
        assert_eq!(agreed.names.keys().copied().collect::<Vec<_>>(), [1, 5]);
        assert_eq!(map.view(4).agreed, None);

        map.apply(&seal(&[(3, 4), (200, 6)]));
        map.apply(&LeaseRequest::Disarm { at: 7 });
        assert_eq!(map.copy_wanted(9, 2), None, "not armed any more");
        assert_eq!(map.view(9).agreed, None);
    }

    /// A seeded xorshift, as the simulation's.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
        /// One of `of`.
        fn pick<T: Copy>(&mut self, of: &[T]) -> T {
            of[usize::try_from(self.below(of.len() as u64)).unwrap()]
        }
    }

    /// The nodes the seeded requests name.
    const NODES: [(RaftNodeId, &str); 7] = [
        (1, "a"),
        (2, "b"),
        (3, "c"),
        (4, "d"),
        (5, "e"),
        (6, "f"),
        (7, "g"),
    ];

    /// An epoch that may fit and may not.
    fn any_epoch(rng: &mut Rng, map: &LeaseMap) -> Epoch {
        match rng.below(4) {
            0 => map.high_epoch(),
            1 => rng.below(map.high_epoch() + 2),
            2 => u64::MAX,
            _ => 0,
        }
    }

    /// A set, well formed or not.
    fn any_set(rng: &mut Rng) -> Vec<RaftNodeId> {
        let len = rng.pick(&[1, 2, 2, 3, 0, 8]);
        (0..len).map(|_| 1 + rng.below(8)).collect()
    }

    /// The names a set change carries: those of some of the nodes, at times with a
    /// fault among them.
    fn any_names(rng: &mut Rng) -> Vec<(RaftNodeId, String)> {
        // Every member of a set has to come with its name: all of them half the time.
        let some = usize::try_from(rng.below(8))
            .unwrap()
            .max(7 * rng.pick(&[0, 1]));
        let mut names = named(&NODES[..some]);
        if rng.below(8) == 0 {
            names.push((8, rng.pick(&["", "a", "h"]).to_owned()));
        }
        names
    }

    /// A request of any kind: fitting, late, or malformed.
    fn any_request(rng: &mut Rng, map: &LeaseMap) -> LeaseRequest {
        let group = |rng: &mut Rng| rng.pick(&[3, 4, 9, 200, 256, 300]);
        // The epoch that fits, or once in `one_in` any other.
        let late = |rng: &mut Rng, fits: Epoch, one_in: u64| {
            if rng.below(one_in) == 0 {
                any_epoch(rng, map)
            } else {
                fits
            }
        };
        let present = |group: GroupId| map.get(group).map_or(0, |lease| lease.epoch);
        match rng.below(10) {
            0 => LeaseRequest::Assign {
                group: group(rng),
                node: 1 + rng.below(6),
            },
            1 => LeaseRequest::SetReplicas { r: 2 },
            2 => LeaseRequest::BeginReplicaChange { from: 2, to: 3 },
            3 => LeaseRequest::CommitReplicaChange { to: 3 },
            4 => {
                // An arming that fits more often than not.
                let fitting = map
                    .leases()
                    .map(|(g, l)| (g, vec![l.holder, 1 + (l.holder % 7)]));
                let mut sets: Vec<_> = fitting.collect();
                if rng.below(4) == 0 {
                    sets.push((group(rng), any_set(rng)));
                }
                LeaseRequest::Arm {
                    at: late(rng, map.high_epoch(), 4),
                    names: named(&NODES),
                    sets,
                }
            }
            5..=7 => LeaseRequest::Place {
                names: any_names(rng),
                changes: (0..rng.below(3))
                    .map(|_| {
                        let group = group(rng);
                        SetChange {
                            group,
                            expect: late(rng, present(group), 4),
                            set: any_set(rng),
                        }
                    })
                    .collect(),
            },
            8 => LeaseRequest::Seal {
                seals: (0..rng.below(3))
                    .map(|_| {
                        let group = group(rng);
                        (group, late(rng, present(group), 3))
                    })
                    .collect(),
            },
            _ => LeaseRequest::Disarm {
                at: late(rng, map.high_epoch(), 3),
            },
        }
    }

    /// Over the same seeded requests: whatever was applied in between, two states
    /// that give a group one version give it one view. The store keeps what it made
    /// of a view for as long as the version stands.
    #[test]
    fn one_version_of_a_group_is_one_view() {
        let (mut views, mut armed_views) = (0, 0);
        for seed in 1..=400u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let mut map = if seed % 2 == 0 {
                table()
            } else {
                LeaseMap::new()
            };
            let mut seen: Vec<(GroupId, super::LeaseVersion, super::LeaseView)> = Vec::new();
            for _ in 0..60 {
                let req = any_request(&mut rng, &map);
                map.apply(&req);
                for group in [3, 4, 9, 200] {
                    let (version, view) = (map.version(group), map.view(group));
                    let known = (seen.iter()).find(|(g, at, _)| *g == group && *at == version);
                    if let Some((_, _, before)) = known {
                        assert_eq!(*before, view, "seed {seed}: {req}, group {group}");
                    } else {
                        views += 1;
                        armed_views += usize::from(view.agreed.is_some());
                        seen.push((group, version, view));
                    }
                }
            }
        }
        assert!(
            views > 2_000 && armed_views > 500,
            "{views} views, {armed_views} armed"
        );
    }

    /// Over seeded requests of every kind, on armed and unarmed states: a request is
    /// refused exactly when it leaves the state as it was, nothing panics, the state
    /// survives its own bytes, and what a copy's floor reads never falls.
    #[test]
    fn a_refusal_is_given_exactly_when_a_request_changes_nothing() {
        let (mut set_changes, mut seals, mut disarmings) = (0, 0, 0);
        let mut armed_steps = 0;
        let mut changed = 0;
        for seed in 1..=400u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let mut map = if seed % 2 == 0 {
                table()
            } else {
                LeaseMap::new()
            };
            let mut log = LeaseLog::new();
            log.observe_step(&LeaseMap::new(), &map);
            for _ in 0..60 {
                let req = any_request(&mut rng, &map);
                let before = map.clone();
                let refusal = before.refusal(&req);
                map.apply(&req);
                if req.is_agreed_sets() {
                    assert_eq!(
                        refusal.is_some(),
                        map == before,
                        "seed {seed}: {req} ({refusal:?})"
                    );
                } else if refusal.is_some() {
                    assert_eq!(map, before, "seed {seed}: {req}");
                }
                let broken = [check_agreed(&map), check_lease_step(&before, &req, &map)].concat();
                assert!(broken.is_empty(), "seed {seed}: {req}: {broken:?}");
                log.observe_step(&before, &map);
                let minted = [log.verify(), log.verify_map(&map)].concat();
                assert!(minted.is_empty(), "seed {seed}: {req}: {minted:?}");
                for group in [3, 4, 9, 200] {
                    assert!(
                        before.tenure_start(group) <= map.tenure_start(group),
                        "seed {seed}: {req} lowered the start of group {group}'s tenure"
                    );
                }
                let encoded = encode_state(&map).unwrap();
                assert_eq!(decode_state(&encoded).unwrap(), map, "seed {seed}: {req}");
                assert_eq!(is_armed_bytes(&encoded), map.is_armed());
                assert_eq!(
                    decode_as_1_3(&encoded).is_ok(),
                    !map.is_armed(),
                    "seed {seed}"
                );
                armed_steps += usize::from(map.is_armed());
                changed += usize::from(map != before);
                let moved = map != before;
                set_changes += usize::from(moved && matches!(req, LeaseRequest::Place { .. }));
                seals += usize::from(moved && matches!(req, LeaseRequest::Seal { .. }));
                disarmings += usize::from(before.is_armed() && !map.is_armed());
            }
        }
        // The sweep is one of armed states that move, not of refusals alone.
        let counts = [armed_steps, changed, set_changes, seals, disarmings];
        assert!(
            armed_steps > 8000 && changed > 2000 && set_changes > 300 && seals > 100,
            "{counts:?}"
        );
        assert!(disarmings > 20, "{counts:?}");
    }

    /// The largest armed state apply can leave, with ids and epochs at their longest,
    /// is under a megabyte: a quarter of what a snapshot's body may be.
    #[test]
    fn the_largest_armed_state_fits_a_snapshot_four_times_over() {
        let id = |n: u64| u64::MAX - n;
        let mut map = LeaseMap::default();
        let mut agreed = Agreed {
            armed_at: u64::MAX,
            ..Agreed::default()
        };
        let set: Vec<RaftNodeId> = (0..SET_MAX as u64).map(id).collect();
        for group in 0..GROUPS_MAX {
            map.leases.insert(
                group,
                LeaseRecord {
                    holder: set[0],
                    epoch: u64::MAX,
                },
            );
            agreed.groups.insert(
                group,
                GroupSets {
                    set: set.clone(),
                    tenure: u64::MAX,
                    chain: vec![
                        ChainEntry {
                            epoch: u64::MAX,
                            set: set.clone(),
                        };
                        CHAIN_MAX
                    ],
                },
            );
        }
        for n in 0..NAMES_MAX as u64 {
            agreed.names.insert(id(n), "n".repeat(NAME_MAX_BYTES));
        }
        map.next_epoch = u64::MAX;
        map.agreed = Some(agreed);
        let encoded = encode_state(&map).unwrap();
        assert!(encoded.len() < 1 << 20, "{} bytes", encoded.len());
        assert!(encoded.len() * 4 <= crate::raft_mesh::MAX_RAFT_RPC);
        assert_eq!(decode_state(&encoded).unwrap(), map);
    }

    /// The group's sets in an armed state, to break by hand.
    fn sets(map: &mut LeaseMap, group: GroupId) -> &mut GroupSets {
        let agreed = map.agreed.as_mut().expect("an armed state");
        agreed.groups.get_mut(&group).expect("a leased group")
    }

    /// A change made to a state by hand.
    fn edit(change: impl Fn(&mut LeaseMap) + 'static) -> Edit {
        Box::new(change)
    }

    /// Whether `violations` hold one whose text has `words`.
    fn reports(violations: &[Violation], words: &str) -> bool {
        violations.iter().any(|v| v.detail.contains(words))
    }

    /// A state no request can make: what it is, the change that makes it, and words
    /// of the fault the checker has to report for it.
    type BrokenState = (&'static str, Edit, &'static str);

    /// The state the broken states start from. Armed at 3, the counter at 8. Group 9
    /// is held by 1 over [1, 5] at epoch 7, its tenure from 1, with (1, [1, 2]) and
    /// (5, [1, 2]) on its chain. Group 3 went from 2 to 1 at epoch 8, with (2, [2, 1])
    /// and (4, [2, 1]) on its chain. Group 200 is held by 7 at epoch 6, with (3, [7]).
    fn sound_sets() -> LeaseMap {
        let mut sound = armed();
        sound.apply(&moved(&[(9, 5, &[1, 5])]));
        sound.apply(&moved(&[(3, 4, &[1, 2])]));
        sound
    }

    /// States broken in a set or a chain.
    fn broken_sets() -> Vec<BrokenState> {
        vec![
            (
                "a lease without a set",
                edit(|m| {
                    m.agreed.as_mut().unwrap().groups.remove(&9);
                }),
                "a lease and no agreed set",
            ),
            (
                "a set that does not begin with the holder",
                edit(|m| sets(m, 9).set = vec![5, 1]),
                "does not begin with holder",
            ),
            (
                "a set that names a node twice",
                edit(|m| sets(m, 9).set = vec![1, 1]),
                "is not a set",
            ),
            (
                "a set of eight",
                edit(|m| sets(m, 9).set = vec![1, 2, 3, 4, 5, 6, 7, 8]),
                "is not a set",
            ),
            (
                "a chain that does not rise",
                edit(|m| sets(m, 9).chain.reverse()),
                "do not rise",
            ),
            (
                "a chain entry at the present epoch",
                edit(|m| sets(m, 9).chain[1].epoch = 7),
                "at or above the present epoch",
            ),
            (
                "a second entry from before the arming",
                edit(|m| sets(m, 9).chain[1].epoch = 2),
                "a second chain entry from before the arming",
            ),
            (
                "a chain entry that names a node twice",
                edit(|m| sets(m, 9).chain[0].set = vec![2, 2]),
                "a chain entry's set is not a set",
            ),
            (
                "a chain of thirty-three",
                edit(|m| {
                    m.next_epoch = 200;
                    m.leases.get_mut(&200).unwrap().epoch = 200;
                    sets(m, 200).tenure = 100;
                    let entry = |epoch| ChainEntry {
                        epoch,
                        set: vec![7],
                    };
                    sets(m, 200).chain = (100..133).map(entry).collect();
                }),
                "a chain of 33",
            ),
            (
                "a group that is none",
                edit(|m| {
                    m.next_epoch = 9;
                    m.leases.insert(
                        256,
                        LeaseRecord {
                            holder: 7,
                            epoch: 9,
                        },
                    );
                    let only = GroupSets {
                        set: vec![7],
                        tenure: 9,
                        chain: Vec::new(),
                    };
                    m.agreed.as_mut().unwrap().groups.insert(256, only);
                }),
                "beyond the placement groups",
            ),
        ]
    }

    /// States broken in a tenure or an epoch.
    fn broken_tenures_and_epochs() -> Vec<BrokenState> {
        vec![
            (
                "a tenure above the epoch",
                edit(|m| sets(m, 9).tenure = 8),
                "is above the epoch",
            ),
            (
                "a tenure that takes in another holder's entry",
                edit(|m| sets(m, 3).tenure = 2),
                "an entry of another holder within the tenure",
            ),
            (
                "a tenure that leaves the holder's own entry out",
                edit(|m| sets(m, 9).tenure = 6),
                "the tenure starts after an entry of its holder",
            ),
            (
                "an epoch two groups have",
                edit(|m| sets(m, 9).chain[1].epoch = 6),
                "epoch 6 is held twice",
            ),
            (
                "an epoch above the counter",
                edit(|m| m.next_epoch = 7),
                "epoch 8 is not one the counter gave",
            ),
            (
                "an epoch of zero",
                edit(|m| sets(m, 9).chain[0].epoch = 0),
                "epoch 0 is not one the counter gave",
            ),
            (
                "an epoch from before the arming",
                edit(|m| m.agreed.as_mut().unwrap().armed_at = 7),
                "epoch 7 is from before the arming",
            ),
            (
                "an open factor change",
                edit(|m| {
                    m.replication.change = Some(crate::lease_raft::ReplicaChange {
                        from: 3,
                        to: 2,
                        since: 6,
                    });
                }),
                "an open replication-factor change",
            ),
        ]
    }

    /// States broken in their names.
    fn broken_names() -> Vec<BrokenState> {
        let name = |id: RaftNodeId, name: String| {
            edit(move |m| {
                m.agreed.as_mut().unwrap().names.insert(id, name.clone());
            })
        };
        vec![
            (
                "a member without a name",
                edit(|m| {
                    m.agreed.as_mut().unwrap().names.remove(&5);
                }),
                "group 9: a member without a name",
            ),
            (
                "a mentioned node the names leave out",
                edit(|m| {
                    m.agreed.as_mut().unwrap().names.remove(&5);
                }),
                "the names are not those",
            ),
            (
                "a name nothing mentions",
                name(6, "f".to_owned()),
                "the names are not those",
            ),
            (
                "a name two nodes have",
                name(5, "a".to_owned()),
                "two nodes share a name",
            ),
            (
                "an empty name",
                name(5, String::new()),
                "a name is empty or too long",
            ),
            (
                "a name of 256 bytes",
                name(5, "x".repeat(256)),
                "a name is empty or too long",
            ),
            (
                "a name more than the state may hold",
                edit(|m| {
                    let names = &mut m.agreed.as_mut().unwrap().names;
                    names.extend((100..1121).map(|id| (id, format!("n{id}"))));
                }),
                "1025 names",
            ),
        ]
    }

    /// The checker the sweeps run on every state sees each of its rules broken: every
    /// one of these states is one no request can make, and the fault reported for it
    /// is the one of the rule it breaks.
    #[test]
    fn the_state_checker_sees_each_rule_broken() {
        let sound = sound_sets();
        assert_eq!(check_agreed(&sound), []);
        assert_eq!(check_agreed(&table()), []);
        let longest = "x".repeat(NAME_MAX_BYTES);
        let mut long_named = sound.clone();
        long_named.agreed.as_mut().unwrap().names.insert(5, longest);
        assert_eq!(
            check_agreed(&long_named),
            [],
            "a name of the longest length"
        );

        let broken = broken_sets()
            .into_iter()
            .chain(broken_tenures_and_epochs())
            .chain(broken_names());
        for (what, change, words) in broken {
            let mut map = sound.clone();
            change(&mut map);
            let seen = check_agreed(&map);
            assert!(
                reports(&seen, words),
                "{what}: {words:?} is not among {seen:?}"
            );
        }
    }

    /// An armed state for the broken steps to start from: armed at 3, the counter at
    /// 7; group 9 is held by 1 over [1, 5] at epoch 7, its tenure from 1, with
    /// (1, [1, 2]) and (5, [1, 2]) on its chain; groups 3 and 200 are as armed.
    fn sound_state() -> LeaseMap {
        let mut sound = armed();
        sound.apply(&moved(&[(9, 5, &[1, 5])]));
        sound
    }

    /// [`sound_state`] with every chain sealed: a disarming at 7 applies to it.
    fn sealed_state() -> LeaseMap {
        let mut sealed = sound_state();
        sealed.apply(&seal(&[(3, 4), (9, 7), (200, 6)]));
        sealed
    }

    /// A step to break: what it is, the state before, the request, what is then done
    /// to the result by hand, and words of the fault the checker has to report.
    type BrokenStep = (&'static str, LeaseMap, LeaseRequest, Edit, &'static str);

    /// Steps broken within one epoch of an armed state.
    fn broken_within_an_epoch() -> Vec<BrokenStep> {
        let sound = sound_state;
        let nothing = || seal(&[]);
        let emptied = || edit(|m| sets(m, 9).chain.clear());
        vec![
            (
                "the counter fell",
                sound(),
                nothing(),
                edit(|m| m.next_epoch -= 1),
                "the epoch counter fell",
            ),
            (
                "a set changed within its epoch",
                sound(),
                nothing(),
                edit(|m| sets(m, 9).set = vec![1, 2]),
                "its set changed within epoch 7",
            ),
            (
                "a tenure moved within its epoch",
                sound(),
                nothing(),
                edit(|m| sets(m, 9).tenure = 5),
                "its tenure moved within epoch 7",
            ),
            (
                "the start of a tenure fell",
                sound(),
                nothing(),
                edit(|m| sets(m, 9).tenure = 0),
                "the start of its tenure fell",
            ),
            (
                "an entry left its chain under a seal for another group",
                sound(),
                seal(&[(3, 5)]),
                edit(|m| {
                    sets(m, 9).chain.remove(0);
                }),
                "group 9: a chain entry left without its seal",
            ),
            (
                "a seal took the entry at the epoch it named",
                sound(),
                seal(&[(9, 5)]),
                emptied(),
                "group 9: a chain entry left without its seal",
            ),
            (
                "a seal for an epoch the group never had took entries",
                sound(),
                seal(&[(9, 6)]),
                emptied(),
                "group 9: a chain entry left without its seal",
            ),
            (
                "a seal changed an entry it kept",
                sound(),
                seal(&[(9, 5)]),
                edit(|m| sets(m, 9).chain[0].set = vec![1, 7]),
                "its chain changed other than at its oldest end",
            ),
            (
                "a node's name changed",
                sound(),
                nothing(),
                edit(|m| {
                    m.agreed.as_mut().unwrap().names.insert(5, "x".to_owned());
                }),
                "a node's name changed",
            ),
            (
                "the arming point moved",
                sound(),
                nothing(),
                edit(|m| m.agreed.as_mut().unwrap().armed_at = 2),
                "the arming point moved",
            ),
            (
                "a lease went away",
                sound(),
                nothing(),
                edit(|m| {
                    m.leases.remove(&9);
                    m.agreed.as_mut().unwrap().groups.remove(&9);
                }),
                "group 9: its lease is gone",
            ),
            (
                "a refused request changed the state",
                sound(),
                nothing(),
                edit(|m| m.next_epoch += 1),
                "refusal Some(Nothing), changed true",
            ),
        ]
    }

    /// Steps broken where an armed state takes a new epoch.
    fn broken_set_changes() -> Vec<BrokenStep> {
        let sound = sound_state;
        let same_holder = || moved(&[(9, 7, &[1, 7])]);
        let new_holder = || moved(&[(9, 7, &[5, 1])]);
        vec![
            (
                "what a set change replaced is not kept",
                sound(),
                same_holder(),
                edit(|m| {
                    sets(m, 9).chain.pop();
                }),
                "what epoch 8 replaced is not kept",
            ),
            (
                "a tenure began anew under the same holder",
                sound(),
                same_holder(),
                edit(|m| sets(m, 9).tenure = 8),
                "tenure 8 at epoch 8",
            ),
            (
                "a tenure went on under another holder",
                sound(),
                new_holder(),
                edit(|m| sets(m, 9).tenure = 1),
                "tenure 1 at epoch 8",
            ),
            (
                "a set change at an epoch that was used",
                sound(),
                same_holder(),
                edit(|m| m.leases.get_mut(&9).unwrap().epoch = 6),
                "a new lease at a used epoch 6",
            ),
            (
                "a set change that applied and left nothing",
                sound(),
                same_holder(),
                edit(|m| *m = sound_state()),
                "refusal None, changed false",
            ),
            (
                "a first lease with a chain",
                sound(),
                moved(&[(4, 0, &[1, 2])]),
                edit(|m| {
                    let past = ChainEntry {
                        epoch: 5,
                        set: vec![1, 2],
                    };
                    sets(m, 4).chain.push(past);
                }),
                "group 4: a first lease with a past",
            ),
            (
                "a new epoch that no set change gave",
                sound(),
                seal(&[]),
                edit(|m| {
                    m.next_epoch = 8;
                    m.leases.get_mut(&9).unwrap().epoch = 8;
                    let replaced = ChainEntry {
                        epoch: 7,
                        set: vec![1, 5],
                    };
                    sets(m, 9).chain.push(replaced);
                }),
                "group 9: a new epoch without a set change",
            ),
            (
                "a request from before changed an armed state",
                sound(),
                LeaseRequest::CommitReplicaChange { to: 2 },
                edit(|m| m.replication.replicas = Some(2)),
                "a request from before agreed sets changed an armed state",
            ),
            (
                "a request for an armed state changed one that is not",
                table(),
                LeaseRequest::Disarm { at: 3 },
                edit(|m| m.next_epoch += 1),
                "changed a state that is not armed",
            ),
        ]
    }

    /// Steps broken where a state is armed.
    fn broken_armings() -> Vec<BrokenStep> {
        vec![
            (
                "a state armed by another request",
                table(),
                seal(&[]),
                edit(|m| *m = armed()),
                "armed by something other than an arming at the counter",
            ),
            (
                "an arming that moved a holder",
                table(),
                arming(),
                edit(|m| {
                    m.leases.get_mut(&9).unwrap().holder = 2;
                    sets(m, 9).set = vec![2, 1];
                }),
                "group 9: an arming moved its holder",
            ),
            (
                "an arming that began a tenure",
                table(),
                arming(),
                edit(|m| sets(m, 9).tenure = 5),
                "group 9: its lease is not what the arming chained",
            ),
            (
                "an arming that minted out of turn",
                table(),
                arming(),
                edit(|m| {
                    m.leases.get_mut(&3).unwrap().epoch = 5;
                    m.leases.get_mut(&9).unwrap().epoch = 4;
                }),
                "group 9: not minted again in its turn",
            ),
            (
                "an arming that added a lease",
                table(),
                arming(),
                edit(|m| {
                    m.next_epoch = 7;
                    m.leases.insert(
                        4,
                        LeaseRecord {
                            holder: 1,
                            epoch: 7,
                        },
                    );
                    let only = GroupSets {
                        set: vec![1],
                        tenure: 7,
                        chain: Vec::new(),
                    };
                    m.agreed.as_mut().unwrap().groups.insert(4, only);
                }),
                "an arming added or removed a lease",
            ),
        ]
    }

    /// Steps broken where a state is disarmed.
    fn broken_disarmings() -> Vec<BrokenStep> {
        let disarmed = || edit(|m| m.agreed = None);
        let disarm = LeaseRequest::Disarm { at: 7 };
        let mut changing = sealed_state();
        changing.replication.change = Some(crate::lease_raft::ReplicaChange {
            from: 3,
            to: 2,
            since: 6,
        });
        let mut empty = LeaseMap::new();
        empty.apply(&LeaseRequest::Arm {
            at: 0,
            names: Vec::new(),
            sets: Vec::new(),
        });
        vec![
            (
                "disarmed with entries on a chain",
                sound_state(),
                disarm.clone(),
                disarmed(),
                "disarmed with an entry on a chain",
            ),
            (
                "disarmed by another request",
                sealed_state(),
                seal(&[]),
                disarmed(),
                "disarmed by something other than a disarming at the counter",
            ),
            (
                "disarmed at another counter",
                sealed_state(),
                LeaseRequest::Disarm { at: 6 },
                disarmed(),
                "disarmed by something other than a disarming at the counter",
            ),
            (
                "a disarming that moved a holder",
                sealed_state(),
                disarm.clone(),
                edit(|m| m.leases.get_mut(&9).unwrap().holder = 2),
                "a disarming changed a lease or the counter",
            ),
            (
                "a disarming that changed the record",
                sealed_state(),
                disarm.clone(),
                edit(|m| m.replication.replicas = Some(2)),
                "a disarming changed the replication record",
            ),
            (
                "disarmed with a factor change open",
                changing,
                disarm,
                disarmed(),
                "disarmed with a factor change open",
            ),
            (
                "disarmed without a lease",
                empty,
                LeaseRequest::Disarm { at: 0 },
                disarmed(),
                "disarmed without a lease",
            ),
        ]
    }

    /// And the checker of one applied request sees each of its rules broken: the
    /// request is applied, which the checker passes, the result is then changed by
    /// hand, and the fault reported is the one of the rule that change breaks.
    #[test]
    fn the_step_checker_sees_each_rule_broken() {
        let broken = broken_within_an_epoch()
            .into_iter()
            .chain(broken_set_changes())
            .chain(broken_armings())
            .chain(broken_disarmings());
        for (what, before, req, change, words) in broken {
            let mut after = before.clone();
            after.apply(&req);
            // A state built by hand with an open factor change is not one a request
            // makes, and the state checker is not asked about it here.
            assert_eq!(check_lease_step(&before, &req, &after), [], "{what}: {req}");
            change(&mut after);
            let seen = check_lease_step(&before, &req, &after);
            assert!(
                reports(&seen, words),
                "{what}: {words:?} is not among {seen:?}"
            );
        }
    }

    /// The mint history is fed from what a request changed, not from what it
    /// returned: an arming and the opening of a factor change mint for every group
    /// and return their last lease only.
    #[test]
    fn the_mint_history_is_fed_from_what_a_request_changed() {
        let mut map = LeaseMap::new();
        let mut log = LeaseLog::new();
        let mut returned = LeaseLog::new();
        let requests = [
            LeaseRequest::Assign { group: 9, node: 1 },
            LeaseRequest::Assign { group: 3, node: 2 },
            LeaseRequest::Assign {
                group: 200,
                node: 7,
            },
            LeaseRequest::SetReplicas { r: 2 },
            LeaseRequest::BeginReplicaChange { from: 2, to: 3 },
            LeaseRequest::CommitReplicaChange { to: 3 },
            LeaseRequest::Arm {
                at: 6,
                names: named(&[(1, "a"), (2, "b"), (7, "g")]),
                sets: vec![(3, vec![2, 1]), (9, vec![1, 2]), (200, vec![7])],
            },
            moved(&[(9, 8, &[2, 1]), (3, 7, &[1, 2])]),
        ];
        for req in requests {
            let before = map.clone();
            if let Some(last) = map.apply(&req) {
                returned.observe(last);
            }
            log.observe_step(&before, &map);
            assert_eq!([log.verify(), log.verify_map(&map)].concat(), [], "{req}");
        }
        assert!(map.is_armed());
        assert_eq!(map.high_epoch(), 11);
        // Fed the returns, the history still has groups 3 and 9 where they were
        // before the factor change minted them again.
        assert!(!returned.verify_map(&map).is_empty());
    }
}
