//! The planner's rule (ADR 0094 D3): from what the lease leader sees, the one request
//! it proposes next, and the groups it has to leave as they are, with the reason.
//!
//! One round looks at every group by itself and takes the first of these that fits.
//! A group without a lease gets its first set. A dead holder's group goes to a live
//! member. A holder the store holds off for good gives the group back. A live holder
//! whose copy was lost hands over. A live holder without a write quorum gets spares.
//! Those are the changes a group cannot wait for, and all of them go into the
//! request. The others wait for the group's chain to be empty and for a view that
//! has stood still, and only so many groups are opened at a time: a dead member of
//! a group that can still write, a follower whose copy was lost, and the move to
//! the set the ring wishes for.
//!
//! A seal goes before all of it and alone. A set change planned beside a seal that
//! then failed could name a node before the group's first seal, or lengthen a chain
//! that was about to be cut.
//!
//! Nothing here decides safety. The store fences and reads the earlier sets before
//! it serves (D4), whatever set it is given. The rule keeps the leader from changes
//! that cannot work, and says of every group it cannot help why not.

use super::{nameable, names_for, says, standing, Look, Standing};
use crate::cluster_store::{first_unread, seals_for, Report};
use crate::lease::Epoch;
use crate::lease_raft::{
    AgreedLease, Counted, GroupId, LeaseRecord, LeaseRequest, LeaseView, RaftNodeId, Refusal,
    SetChange, CHAIN_MAX, CHAIN_SAME_HOLDER_MAX, REPLICAS_MIN, SET_MAX,
};
use std::collections::BTreeMap;
use std::fmt;

/// Ticks a node has to have been as it is, alive or not, before a change that can
/// wait leans on it.
pub const SETTLED_TICKS: u32 = 10;
/// Groups with unsealed sets from which on the planner moves no group by its own
/// wish. It is what the carries get through: four groups a holder at a time, over
/// four holders.
pub const OPEN_CHAINS_MAX: usize = 16;
/// Groups with unsealed sets from which on it repairs none either. A repair has
/// room of its own above the wishes, so a drain does not keep a lost copy waiting.
pub const OPEN_REPAIRS_MAX: usize = 2 * OPEN_CHAINS_MAX;
/// Unsealed sets from which on a change keeps the holder no longer: it goes to
/// another holder, whose limit is higher.
pub const SAME_HOLDER_STOP: usize = 12;
/// Unsealed sets from which on a group whose holder is alive is left to its seal.
pub const HOLDER_STOP: usize = 24;
/// Unsealed sets from which on a dead holder's group is left as well.
pub const DEAD_HOLDER_STOP: usize = 31;
/// Unsealed sets from which on a change that cannot wait still waits, a tick longer
/// for each further set, for the nodes it leans on to have stood still: a node that
/// comes and goes does not run a chain to its limit.
pub const CHAIN_WARN: usize = 8;
/// Ticks after which the planner gives up waiting by itself: for a store to get its
/// fences, for a holder the store holds off to carry after all, for unsealed sets to
/// be carried, and for a wished node that cannot be named when a node is leaving.
pub const PATIENCE_TICKS: u32 = 30;
/// The fewest members a set is brought down to for a node that leaves.
pub const MEMBERS_MIN: usize = REPLICAS_MIN as usize;

// Each of the planner's stops lies below the one the lease state enforces, so the
// state refuses nothing the planner proposes for the length of a chain.
const _: () = assert!(CHAIN_WARN < SAME_HOLDER_STOP && SAME_HOLDER_STOP < CHAIN_SAME_HOLDER_MAX);
const _: () = assert!(HOLDER_STOP < DEAD_HOLDER_STOP && DEAD_HOLDER_STOP < CHAIN_MAX);

/// What the planner may do.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Mode {
    /// Everything.
    #[default]
    Moving,
    /// Seals, and no set change: before a disarming, which needs every chain empty
    /// and every set as it is.
    Still,
    /// Nothing: for whoever places and seals by hand.
    Off,
}

/// Why a group's set changes. The order is the one in which changes that can wait
/// are taken when not all of them can be.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Why {
    /// The group had no lease.
    FirstLease,
    /// Its holder is dead.
    HolderDead,
    /// Its holder is one the store holds off until a seal that cannot come: the set
    /// from before the arming does not name it.
    HolderHeld,
    /// Its holder cannot serve it: its copy stands from the present epoch or later,
    /// its store gets no fences, or it does not follow the lease log and has not
    /// carried what it was given.
    HolderLost,
    /// Too few members live to write, and the chain is too long for a change that
    /// keeps the holder.
    ChainLong,
    /// A follower's copy was lost.
    MemberLost,
    /// A member is dead, or its store gets no fences.
    MemberDead,
    /// A member is leaving the cluster.
    Leaving,
    /// The set is narrower than the replication factor.
    Widen,
    /// The ring wishes for another holder or other members.
    Rebalance,
}

/// Why a group is left as it is. Under [`NoSpare`](Self::NoSpare) the group serves,
/// and under [`CarryStuck`](Self::CarryStuck) it may; under every other one it does
/// not serve, or does not write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Hold {
    /// No holder could read this epoch from the copies that are there.
    Unread(Epoch),
    /// Too few members live for a write, and no change would give it enough.
    NoWriteQuorum,
    /// It needs a node the group cannot be given before its first seal.
    BeforeFirstSeal,
    /// Its chain holds this many unsealed sets, and only a seal helps.
    ChainFull(usize),
    /// Its unsealed sets have stood for [`PATIENCE_TICKS`] with no record of a carry.
    /// The holder may be slow at it, or may not know that it holds the group.
    CarryStuck,
    /// A node that is leaving stays a member: no node that can be named takes its
    /// place, or the set is at its fewest. The group serves.
    NoSpare,
    /// A store that would have to take it has no fences yet, or no node can be named
    /// for it at all.
    NotFilled,
    /// The cluster's replication factor is not founded yet.
    NotFounded,
    /// A change for this reason is due and is not made in this round: a seal goes
    /// first, the planner stands still, or a node the change leans on came or went
    /// too short a time ago.
    Due(Why),
}

/// What one round of planning comes to.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Plan {
    /// The request to propose; `None` when there is nothing to do.
    pub next: Option<LeaseRequest>,
    /// The groups `next` moves, in group order, each with the reason.
    pub moves: Vec<(GroupId, Why)>,
    /// The groups left as they are, each with the reason. A group that serves and
    /// whose change can wait is not here, whatever it waits for; the one exception
    /// is a leaving node that cannot leave ([`Hold::NoSpare`]).
    pub holds: BTreeMap<GroupId, Hold>,
    /// What the lease state would refuse of the planner's own making, with the
    /// group where it is one group's. That is a fault of the planner, not an
    /// outcome: it is logged and left out.
    pub refused: Vec<(Option<GroupId>, Refusal)>,
}

/// What one round of planning is given.
#[derive(Clone, Copy)]
pub struct Round<'a> {
    /// The lease state, the nodes and what is known of the copies.
    pub look: Look<'a>,
    /// How many placement groups there are.
    pub groups: GroupId,
    /// The records of carries found on the copies
    /// ([`read_carried`](crate::cluster_store::read_carried)).
    pub reports: &'a [Report],
    /// The order in which nodes are taken for a group's set
    /// ([`Placement::order_for_agreed_sets`](crate::placement::Placement::order_for_agreed_sets)),
    /// by their id in the lease group.
    pub order: &'a dyn Fn(GroupId) -> Vec<RaftNodeId>,
    /// For every node that came or went of late, how many ticks ago: 0 for one
    /// that differs from the tick before. A node that is not here has been as it
    /// is for longer than the planner asks.
    pub changed: &'a BTreeMap<RaftNodeId, u32>,
    /// For every node whose store is known to be without its fences, for how many
    /// ticks that has been known.
    pub unfilled: &'a BTreeMap<RaftNodeId, u32>,
    /// For how many ticks each group has been at its present lease, set and chain;
    /// 0 for one that is not here.
    pub stood: &'a BTreeMap<GroupId, u32>,
    /// What the planner may do.
    pub mode: Mode,
    /// Whether this cluster founds its replication factor: then a group gets no
    /// first set before it has.
    pub founding: bool,
}

impl fmt::Debug for Round<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Round")
            .field("alive", &self.look.alive)
            .field("groups", &self.groups)
            .field("reports", &self.reports.len())
            .field("changed", &self.changed)
            .field("unfilled", &self.unfilled)
            .field("mode", &self.mode)
            .field("founding", &self.founding)
            .finish_non_exhaustive()
    }
}

/// One leased group as a round sees it.
struct Seen {
    group: GroupId,
    view: LeaseView,
    lease: LeaseRecord,
    agreed: AgreedLease,
}

impl Seen {
    /// The group's present set, holder first.
    fn set(&self) -> &[RaftNodeId] {
        &self.agreed.set
    }

    /// How many unsealed sets its chain holds.
    fn chain(&self) -> usize {
        self.agreed.chain.len()
    }

    /// The epoch a copy has to stand from before to hold all of the group that is
    /// not sealed, as the store's read rule bounds it: the oldest entry's own epoch,
    /// and for the entry from before the arming the epoch after it, the first that
    /// was agreed. A copy filled while the lease stood at the epoch from before the
    /// arming stands from that epoch, and holds all of it.
    fn floor(&self) -> Epoch {
        let chain = &self.agreed.chain;
        let after = |index: usize| {
            chain
                .get(index + 1)
                .map_or(self.lease.epoch, |link| link.epoch)
        };
        match chain.first() {
            None => self.lease.epoch,
            Some(link) if link.counted == Counted::Legacy => after(0),
            Some(link) => link.epoch,
        }
    }

    /// The set from before the arming, while the chain holds it.
    fn before_arming(&self) -> Option<&[RaftNodeId]> {
        (self.agreed.chain.iter())
            .find(|link| link.counted == Counted::Legacy)
            .map(|link| link.set.as_slice())
    }
}

/// What the rule makes of one group.
#[derive(Debug, PartialEq, Eq)]
enum Step {
    /// It stays as it is, and there is nothing to say of it.
    Nothing,
    /// It stays as it is, for this reason.
    Hold(Hold),
    /// A change it cannot wait for.
    Forced(Vec<RaftNodeId>, Why),
    /// A change it can wait for.
    Capped(Vec<RaftNodeId>, Why),
}

fn alive(round: &Round<'_>, node: RaftNodeId) -> bool {
    round.look.alive.contains_key(&node)
}

/// For how many ticks `group` has been at its present lease, set and chain.
fn stood(round: &Round<'_>, group: GroupId) -> u32 {
    round.stood.get(&group).copied().unwrap_or(0)
}

/// Whether `node` can take a group's writes: it is alive, and its store has not been
/// without its fences for [`PATIENCE_TICKS`]. A store without fences takes nothing.
/// That passes within moments of a node's start; one that stays so is counted with
/// the dead, and its place goes to a spare.
fn serves(round: &Round<'_>, node: RaftNodeId) -> bool {
    let unfilled = round.unfilled.get(&node).copied();
    alive(round, node) && unfilled.is_none_or(|ticks| ticks < PATIENCE_TICKS)
}

/// The epoch no holder could read, for a hold that names one: what the store's read
/// rule says, or the present epoch where it finds every epoch readable and the group
/// is held all the same.
fn unread(round: &Round<'_>, seen: &Seen) -> Hold {
    let first = first_unread(&seen.view, &says(&round.look, seen.group));
    Hold::Unread(first.unwrap_or(seen.lease.epoch))
}

/// Whether each of `nodes` has been as it is, alive or not, for `ticks`.
fn quiet(round: &Round<'_>, nodes: impl IntoIterator<Item = RaftNodeId>, ticks: u32) -> bool {
    (nodes.into_iter()).all(|node| round.changed.get(&node).is_none_or(|ago| *ago >= ticks))
}

/// For how many ticks the nodes a change leans on have to have stood still when the
/// change cannot wait: one, so that a node that went and is back the next tick
/// moves nothing, and from [`CHAIN_WARN`] unsealed sets on one more for each.
pub(crate) fn patience(chain: usize) -> u32 {
    let over = chain.saturating_sub(CHAIN_WARN - 1);
    1 + u32::try_from(over).unwrap_or(u32::MAX - 1)
}

/// The replication factor in force, as a width.
fn factor(round: &Round<'_>) -> usize {
    usize::from(round.look.state.replication().effective()).clamp(1, SET_MAX)
}

/// The nodes that may newly enter `group`'s set, in the order they are taken, without
/// those of `taken`.
fn spares(round: &Round<'_>, group: GroupId, taken: &[RaftNodeId]) -> Vec<RaftNodeId> {
    let fits = |node: &RaftNodeId| !taken.contains(node) && nameable(&round.look, group, *node);
    (round.order)(group).into_iter().filter(fits).collect()
}

/// The group's set under `holder`: the holder, the other members that serve in the
/// order they stand in, spares up to the width, and the members that do not serve
/// where room is left. The width is the replication factor, or the set's own where
/// that is wider.
fn under(round: &Round<'_>, seen: &Seen, holder: RaftNodeId) -> Vec<RaftNodeId> {
    let width = factor(round).max(seen.set().len());
    let mut set = vec![holder];
    let living = |node: &&RaftNodeId| **node != holder && serves(round, **node);
    set.extend(seen.set().iter().filter(living));
    let taken: Vec<RaftNodeId> = seen.set().iter().copied().chain([holder]).collect();
    let room = width.saturating_sub(set.len());
    set.extend(spares(round, seen.group, &taken).into_iter().take(room));
    let room = width.saturating_sub(set.len());
    let dead: Vec<RaftNodeId> = (seen.set().iter().copied())
        .filter(|node| !set.contains(node))
        .take(room)
        .collect();
    set.extend(dead);
    set
}

/// The group's set under its holder with a spare in the place of each member that
/// does not serve, for as many as there are spares.
fn with_spares(round: &Round<'_>, seen: &Seen) -> Vec<RaftNodeId> {
    let mut spares = spares(round, seen.group, seen.set()).into_iter();
    (seen.set().iter())
        .map(|node| {
            if serves(round, *node) {
                *node
            } else {
                spares.next().unwrap_or(*node)
            }
        })
        .collect()
}

/// The live nodes of `among` a group can be handed to, best first: one that is not
/// known to have lost its copy before one that is, one that follows the lease log
/// before one that does not, one that stays before one that leaves; a store
/// without fences never. A node nobody heard from is not one that lost its copy.
/// With `fed`, only nodes that follow the lease log: one that does not would not
/// learn that the group is its own.
fn heirs(round: &Round<'_>, seen: &Seen, among: &[RaftNodeId], fed: bool) -> Vec<RaftNodeId> {
    let look = &round.look;
    let mut heirs: Vec<(bool, bool, bool, RaftNodeId)> = Vec::new();
    for node in among {
        let follows = look.fed.contains(node);
        if !alive(round, *node) || heirs.iter().any(|heir| heir.3 == *node) || (fed && !follows) {
            continue;
        }
        let lost = match standing(look, seen.group, *node, seen.floor()) {
            Standing::Unfilled => continue,
            Standing::DoesNot => true,
            Standing::Vouches | Standing::Unknown => false,
        };
        heirs.push((lost, !follows, look.leaving.contains(node), *node));
    }
    // Stable: among equals the order they stand in decides.
    heirs.sort_by_key(|(lost, unfed, leaving, _)| (*lost, *unfed, *leaving));
    heirs.into_iter().map(|heir| heir.3).collect()
}

/// The hold of a group that has nobody to go to among `among`: live nodes whose
/// stores are all without fences, or nobody alive.
fn heirless(round: &Round<'_>, seen: &Seen, among: &[RaftNodeId]) -> Step {
    if among.iter().any(|node| alive(round, *node)) {
        Step::Hold(Hold::NotFilled)
    } else {
        Step::Hold(unread(round, seen))
    }
}

/// A dead holder's group: to the first live member, in the order the set stands in,
/// that is not known to have lost its copy. A member that does not follow the lease
/// log is taken where no other is there: the group has no holder as it is. No node
/// outside the set is looked at: with no live member of the present set its epoch
/// cannot be read by anyone.
fn dead_holder(round: &Round<'_>, seen: &Seen) -> Step {
    match heirs(round, seen, seen.set(), false).first() {
        Some(heir) => Step::Forced(under(round, seen, *heir), Why::HolderDead),
        None => heirless(round, seen, seen.set()),
    }
}

/// A live holder that cannot serve the group: to the first live follower that
/// follows the lease log and is known to vouch for the present epoch. Whether the
/// older sets can be read is the read rule's to say ([`tested`]). A follower nobody
/// heard from is waited for: what the holder said is known, and the others were
/// asked with it.
fn lost_holder(round: &Round<'_>, seen: &Seen) -> Step {
    let look = &round.look;
    let vouches = |node: &RaftNodeId| {
        standing(look, seen.group, *node, seen.lease.epoch) == Standing::Vouches
    };
    let followers: Vec<RaftNodeId> = seen.set()[1..].iter().copied().filter(vouches).collect();
    match heirs(round, seen, &followers, true).first() {
        Some(heir) => Step::Forced(under(round, seen, *heir), Why::HolderLost),
        None => Step::Hold(unread(round, seen)),
    }
}

/// A live holder with too few members that serve to write: a spare for each that
/// does not, under the same holder. From [`SAME_HOLDER_STOP`] unsealed sets on the
/// group goes to another holder instead: a follower that follows the lease log, or
/// else a spare with the old holder second, whose copy then reads every epoch of
/// its tenure. A follower that does not follow the log is not taken: with no spare
/// the group has too few members for a write under any holder.
fn below_quorum(round: &Round<'_>, seen: &Seen) -> Step {
    let short = match seen.before_arming() {
        Some(_) => Hold::BeforeFirstSeal,
        None => Hold::NoWriteQuorum,
    };
    if seen.chain() >= SAME_HOLDER_STOP {
        let followers = &seen.set()[1..];
        let heir = (heirs(round, seen, followers, true).first().copied())
            .or_else(|| spares(round, seen.group, seen.set()).first().copied());
        return match heir {
            Some(heir) => Step::Forced(under(round, seen, heir), Why::ChainLong),
            None => Step::Hold(short),
        };
    }
    let set = with_spares(round, seen);
    if set == seen.set() {
        return Step::Hold(short);
    }
    Step::Forced(set, Why::MemberDead)
}

/// A holder the store holds off for good: while the chain holds the set from before
/// the arming, a node outside that set refuses every write, and the group's first
/// seal waits for a carry such a holder cannot make. The planner never names one.
/// Where it finds one, left by hand, it waits [`PATIENCE_TICKS`] for a record after
/// all, and then gives the group back to that set, under the member of it that a
/// dead holder's group would go to.
fn held_holder(round: &Round<'_>, seen: &Seen, before: &[RaftNodeId]) -> Step {
    if stood(round, seen.group) < PATIENCE_TICKS {
        return Step::Hold(Hold::BeforeFirstSeal);
    }
    let Some(heir) = heirs(round, seen, before, false).first().copied() else {
        return heirless(round, seen, before);
    };
    let mut set = vec![heir];
    set.extend(before.iter().copied().filter(|node| *node != heir));
    Step::Forced(set, Why::HolderHeld)
}

/// A follower whose copy stands from the present epoch or later: a new epoch makes
/// it vouch again. At three members and more the followers are turned around under
/// the same holder, which keeps the tenure. At two the follower is swapped for a
/// spare where one can be named, and only without one does the holder change: the
/// copy that was lost never becomes the holder's while another node can be had.
/// And it becomes the holder's only where its node follows the lease log: else the
/// group, which serves, would go to a node that does not learn of it.
fn lost_follower(round: &Round<'_>, seen: &Seen) -> Step {
    let set = seen.set();
    let (holder, followers) = (set[0], &set[1..]);
    let mut next = vec![holder];
    if let [follower] = followers {
        match spares(round, seen.group, set).first() {
            Some(spare) => next.push(*spare),
            None if round.look.fed.contains(follower) => next = vec![*follower, holder],
            None => return Step::Nothing,
        }
    } else {
        next.extend(followers.iter().rev());
    }
    Step::Capped(next, Why::MemberLost)
}

/// The set the ring wishes for: the first nodes of the group's order that are not
/// leaving, as many as the replication factor. A leaving member is dropped only
/// down to [`MEMBERS_MIN`] members: below that it stays.
///
/// The order holds every live node, also one that cannot be named. Such a node is
/// waited for, and the next of the order does not take its place. Only where a
/// member is leaving, or the set is narrower than the factor, and the group has
/// stood so for [`PATIENCE_TICKS`], are the nodes that cannot be named passed over:
/// a drain does not wait for good on a node that never gets its fences.
fn wish(round: &Round<'_>, seen: &Seen) -> Vec<RaftNodeId> {
    let (look, set) = (&round.look, seen.set());
    let pressed = set.iter().any(|node| look.leaving.contains(node)) || set.len() < factor(round);
    let pass_over = pressed && stood(round, seen.group) >= PATIENCE_TICKS;
    let takes = |node: &RaftNodeId| {
        let can_enter = set.contains(node) || nameable(look, seen.group, *node);
        !look.leaving.contains(node) && (can_enter || !pass_over)
    };
    let mut wish: Vec<RaftNodeId> = (round.order)(seen.group)
        .into_iter()
        .filter(takes)
        .take(factor(round))
        .collect();
    let least = MEMBERS_MIN.min(set.len());
    for member in set {
        if wish.len() >= least {
            break;
        }
        if !wish.contains(member) {
            wish.push(*member);
        }
    }
    wish
}

/// The next set on the way from `set` to `wish`, both holder first; `None` when the
/// group is at its wish: the wished holder holds it and the members are the wished
/// ones. The order of the followers is not compared, so a set that was turned
/// around for a lost copy is not turned back.
///
/// A node that is not a member enters as a follower and never as the holder: the
/// holder after a change is a member before it. So the wish is reached in two
/// changes at most. The wished holder holds after the first where it is a member.
/// Where it is not, the present holder stays for one change, wished or not, with
/// the wished holder among the newcomers; a holder that is not wished and has only
/// wished followers hands over to the first of them, and the newcomer takes its
/// place.
fn toward(set: &[RaftNodeId], wish: &[RaftNodeId]) -> Option<Vec<RaftNodeId>> {
    let (holder, wished) = (*set.first()?, *wish.first()?);
    let newcomers: Vec<RaftNodeId> = (wish.iter().copied())
        .filter(|node| !set.contains(node))
        .collect();
    if newcomers.is_empty() && set.len() == wish.len() && holder == wished {
        return None;
    }
    let unwished_follower = set[1..].iter().any(|node| !wish.contains(node));
    let next_holder = if set.contains(&wished) {
        wished
    } else if wish.contains(&holder) || unwished_follower {
        holder
    } else {
        set.get(1).copied().unwrap_or(holder)
    };
    // A holder that stays though it is not wished stands in for the last newcomer,
    // unless that is the wished holder, which has to become a member.
    let waits =
        (newcomers.last().copied()).filter(|last| !wish.contains(&next_holder) && *last != wished);
    let member = |node: &RaftNodeId| *node != next_holder && Some(*node) != waits;
    let mut next = vec![next_holder];
    next.extend(
        set.iter()
            .filter(|node| wish.contains(node) && member(node)),
    );
    next.extend(newcomers.iter().filter(|node| member(node)));
    debug_assert_ne!(next, set, "a step toward the wish that changes nothing");
    Some(next)
}

/// What is said of a group that stays as it is though it is not as wished: nothing,
/// since it serves, unless a member of it is leaving. Then the leaver cannot leave,
/// and that is said.
fn as_it_is(round: &Round<'_>, seen: &Seen) -> Step {
    if seen
        .set()
        .iter()
        .any(|node| round.look.leaving.contains(node))
    {
        Step::Hold(Hold::NoSpare)
    } else {
        Step::Nothing
    }
}

/// The move toward the wished set, for a group with an empty chain whose members
/// all serve. Every node that is to enter has to be nameable now: a wish with one
/// that is not is waited for. And a member that is to take the group has to follow
/// the lease log, or the group would go from a holder that serves it to one that
/// does not learn of it.
fn wished(round: &Round<'_>, seen: &Seen) -> Step {
    let (set, look) = (seen.set(), &round.look);
    let wish = wish(round, seen);
    let Some(next) = toward(set, &wish) else {
        return as_it_is(round, seen);
    };
    let enters = |node: &&RaftNodeId| !set.contains(node);
    let named = |node: &RaftNodeId| nameable(look, seen.group, *node);
    let learns = next[0] == set[0] || look.fed.contains(&next[0]);
    if !wish.iter().filter(enters).all(named) || !learns {
        return as_it_is(round, seen);
    }
    let why = if set.iter().any(|node| look.leaving.contains(node)) {
        Why::Leaving
    } else if next.len() > set.len() {
        Why::Widen
    } else {
        Why::Rebalance
    };
    Step::Capped(next, why)
}

/// A live holder's group whose unsealed sets wait for their carry. A chain no
/// holder could read does not get shorter by waiting, and that is said once the
/// group has stood long enough for a seal to have come: the read rule knows of no
/// record, and names an epoch that is carried and not sealed yet as well. After
/// [`PATIENCE_TICKS`] a holder that does not follow the lease log is taken not to
/// know of the group, and hands over; of any other it is said that the carry has
/// not come.
fn chained(round: &Round<'_>, seen: &Seen) -> Step {
    let stood = stood(round, seen.group);
    if stood < SETTLED_TICKS {
        return Step::Nothing;
    }
    if let Some(epoch) = first_unread(&seen.view, &says(&round.look, seen.group)) {
        return Step::Hold(Hold::Unread(epoch));
    }
    if stood < PATIENCE_TICKS {
        return Step::Nothing;
    }
    if round.look.fed.contains(&seen.lease.holder) {
        return Step::Hold(Hold::CarryStuck);
    }
    match lost_holder(round, seen) {
        Step::Hold(_) => Step::Hold(Hold::CarryStuck),
        hands_over => hands_over,
    }
}

/// What the rule makes of a leased group, before the tests every change has to pass
/// ([`tested`]).
fn decide(round: &Round<'_>, seen: &Seen) -> Step {
    let look = &round.look;
    let (group, holder, epoch) = (seen.group, seen.lease.holder, seen.lease.epoch);
    if !alive(round, holder) {
        return dead_holder(round, seen);
    }
    if let Some(before) = seen.before_arming().filter(|set| !set.contains(&holder)) {
        return held_holder(round, seen, before);
    }
    // The holder's copy. One that stands from the present epoch or later serves
    // nothing at it. A store without fences is waited for: its copy will stand from
    // the epoch the group has when the fences come, and an epoch minted before that
    // would have to be minted once more.
    match standing(look, group, holder, epoch) {
        Standing::DoesNot => return lost_holder(round, seen),
        Standing::Unfilled if !serves(round, holder) => return lost_holder(round, seen),
        Standing::Unfilled => return Step::Hold(Hold::NotFilled),
        Standing::Vouches | Standing::Unknown => {}
    }
    let set = seen.set();
    let living = set.iter().filter(|node| serves(round, **node)).count();
    if living < set.len() / 2 + 1 {
        return below_quorum(round, seen);
    }
    // Enough members are alive, and too few of their stores have their fences for a
    // write: that is waited for, and said meanwhile.
    let fenced =
        |node: &&RaftNodeId| alive(round, **node) && look.facts.filled(**node) != Some(false);
    if set.iter().filter(fenced).count() < set.len() / 2 + 1 {
        return Step::Hold(Hold::NotFilled);
    }
    // From here the group writes, and what is left can wait for its seal.
    if seen.chain() > 0 {
        return chained(round, seen);
    }
    if living < set.len() {
        let next = with_spares(round, seen);
        if next == set {
            return as_it_is(round, seen);
        }
        return Step::Capped(next, Why::MemberDead);
    }
    // What follows mints an epoch by choice, and waits until every member's store
    // is known to have its fences: a leader that has heard nothing yet moves nothing.
    let filled = |node: &RaftNodeId| look.facts.filled(*node) == Some(true);
    let lost = |node: &RaftNodeId| standing(look, group, *node, epoch) == Standing::DoesNot;
    if !set.iter().all(filled) {
        return Step::Nothing;
    }
    if set[1..].iter().any(lost) {
        return lost_follower(round, seen);
    }
    wished(round, seen)
}

/// The tests every change of a leased group passes, and the wait for the nodes it
/// leans on to have stood still: the present set and the new one. A change that
/// cannot wait and fails a test is a hold with the reason; one that only waits is
/// held as due. A change that can wait is dropped: the group serves as it is.
fn tested(round: &Round<'_>, seen: &Seen, step: Step) -> Step {
    let (next, why, forced) = match &step {
        Step::Forced(next, why) => (next, *why, true),
        Step::Capped(next, why) => (next, *why, false),
        Step::Nothing | Step::Hold(_) => return step,
    };
    let living = next.iter().filter(|node| serves(round, **node)).count();
    // A change that keeps the holder is made by its rule only below
    // [`SAME_HOLDER_STOP`], and a change that can wait only with no chain at all.
    let limit = if alive(round, seen.lease.holder) {
        HOLDER_STOP
    } else {
        DEAD_HOLDER_STOP
    };
    let failed = if let Some(epoch) = first_unread(&seen.view, &says(&round.look, seen.group)) {
        Some(Hold::Unread(epoch))
    } else if living < next.len() / 2 + 1 {
        Some(Hold::NoWriteQuorum)
    } else if seen.chain() >= limit {
        Some(Hold::ChainFull(seen.chain()))
    } else {
        None
    };
    let leans = seen.set().iter().chain(next.iter()).copied();
    let ticks = if forced {
        patience(seen.chain())
    } else {
        SETTLED_TICKS
    };
    match (failed, forced, quiet(round, leans, ticks)) {
        (None, _, true) => step,
        (Some(hold), true, _) => Step::Hold(hold),
        (None, true, false) => Step::Hold(Hold::Due(why)),
        (_, false, _) => Step::Nothing,
    }
}

/// The first set of a group without a lease: the first nodes of its order that can
/// be named, as many as the replication factor or as there are.
fn first_lease(round: &Round<'_>, group: GroupId) -> Step {
    if round.founding && round.look.state.replication().is_unset() {
        return Step::Hold(Hold::NotFounded);
    }
    let set: Vec<RaftNodeId> = (spares(round, group, &[]).into_iter())
        .take(factor(round))
        .collect();
    if set.is_empty() {
        Step::Hold(Hold::NotFilled)
    } else {
        Step::Forced(set, Why::FirstLease)
    }
}

/// Whether a change for this reason is a repair, which has room above the wishes.
fn repairs(why: Why) -> bool {
    matches!(why, Why::MemberLost | Why::MemberDead)
}

/// The request for `changes`, checked against the lease state change by change and
/// as a whole. What the state would refuse goes into `plan.refused` and is left
/// out; the groups that are left go into `plan.moves`.
fn propose(round: &Round<'_>, mut changes: BTreeMap<GroupId, (SetChange, Why)>, plan: &mut Plan) {
    let state = round.look.state;
    let named = names_for(
        &round.look,
        changes.values().map(|(change, _)| change.clone()).collect(),
    );
    for (group, node) in named.unnamed {
        plan.refused.push((Some(group), Refusal::Unnamed(node)));
        changes.remove(&group);
    }
    for change in &named.changes {
        if let Some(refusal) = state.change_refusal(change, &named.names) {
            plan.refused.push((Some(change.group), refusal));
            changes.remove(&change.group);
        }
    }
    if changes.is_empty() {
        return;
    }
    // The names once more, of the changes that are left: a name no change needs
    // could still stand against one the state holds, or be one name too many.
    let named = names_for(
        &round.look,
        changes.values().map(|(change, _)| change.clone()).collect(),
    );
    let request = LeaseRequest::Place {
        names: named.names,
        changes: named.changes,
    };
    if let Some(refusal) = state.refusal(&request) {
        plan.refused.push((None, refusal));
        return;
    }
    plan.moves = (changes.iter().map(|(group, (_, why))| (*group, *why))).collect();
    plan.next = Some(request);
}

/// One round of planning: the request the lease leader proposes next, and the
/// groups it leaves as they are.
///
/// On a state that is not armed, and in [`Mode::Off`], it comes to nothing. A seal
/// that the records allow is the whole request, and the changes that cannot wait
/// are held as due for that round, as they are for as long as the planner stands
/// still. Otherwise every change that cannot wait goes into one set-change
/// request, and of those that can wait as many as keep the groups with unsealed
/// sets below [`OPEN_REPAIRS_MAX`] for a repair and below [`OPEN_CHAINS_MAX`] for a
/// wish: repairs first, then leaving nodes, then wider sets, then the ring's wish,
/// by group number within each.
#[must_use]
pub fn plan(round: &Round<'_>) -> Plan {
    let state = round.look.state;
    let mut plan = Plan::default();
    if !state.is_armed() || round.mode == Mode::Off {
        return plan;
    }
    let mut forced: BTreeMap<GroupId, (SetChange, Why)> = BTreeMap::new();
    let mut capped: Vec<(Why, SetChange)> = Vec::new();
    // The groups with unsealed sets that are being carried. One that is held is not,
    // whatever holds it, a chain that has stood too long among them: sixteen of
    // those would otherwise stop every move for good.
    let mut open = 0;
    for group in 0..round.groups {
        let view = state.view(group);
        // A leased group of an armed state has a set that begins with its holder: the
        // lease state holds itself to that, and the rules below count on it. A group
        // without one is taken for a group without a lease; the lease state refuses
        // the first set it is given, and that is said.
        let seen = match (view.lease, view.agreed.clone()) {
            (Some(lease), Some(agreed)) if !agreed.set.is_empty() => Some(Seen {
                group,
                view,
                lease,
                agreed,
            }),
            _ => None,
        };
        let (step, expect) = match &seen {
            Some(seen) => (tested(round, seen, decide(round, seen)), seen.lease.epoch),
            None => (first_lease(round, group), 0),
        };
        let chained = seen.as_ref().is_some_and(|seen| seen.chain() > 0);
        let change = |set| SetChange { group, expect, set };
        match step {
            Step::Nothing => open += usize::from(chained),
            Step::Hold(hold) => {
                plan.holds.insert(group, hold);
            }
            Step::Forced(set, why) => {
                open += usize::from(seen.is_some());
                forced.insert(group, (change(set), why));
            }
            Step::Capped(set, why) => capped.push((why, change(set))),
        }
    }
    let seals = seals_for(state, round.reports);
    let sealing = !seals.is_empty();
    if sealing {
        let request = LeaseRequest::Seal { seals };
        match state.refusal(&request) {
            Some(refusal) => plan.refused.push((None, refusal)),
            None => plan.next = Some(request),
        }
    }
    if sealing || round.mode == Mode::Still {
        let due = forced
            .iter()
            .map(|(group, (_, why))| (*group, Hold::Due(*why)));
        plan.holds.extend(due);
        return plan;
    }
    capped.sort_by_key(|(why, change)| (*why, change.group));
    for (why, change) in capped {
        let room = if repairs(why) {
            OPEN_REPAIRS_MAX
        } else {
            OPEN_CHAINS_MAX
        };
        if open < room {
            open += 1;
            forced.insert(change.group, (change, why));
        }
    }
    propose(round, forced, &mut plan);
    plan
}

#[cfg(test)]
mod tests {
    use super::{patience, plan, toward, Hold, Mode, Plan, Round, Why};
    use super::{
        CHAIN_WARN, DEAD_HOLDER_STOP, HOLDER_STOP, OPEN_CHAINS_MAX, OPEN_REPAIRS_MAX,
        PATIENCE_TICKS, SAME_HOLDER_STOP, SETTLED_TICKS,
    };
    use crate::cluster_log::CopyFacts;
    use crate::cluster_store::Report;
    use crate::lease::Epoch;
    use crate::lease_raft::{GroupId, LeaseMap, LeaseRequest, RaftNodeId, Refusal, SetChange};
    use crate::node_registry::raft_id;
    use crate::planner::{Facts, Look};
    use crate::NodeId;
    use std::collections::{BTreeMap, BTreeSet};

    fn node(name: &str) -> NodeId {
        NodeId(name.to_owned())
    }

    fn id(name: &str) -> RaftNodeId {
        raft_id(&node(name))
    }

    fn ids(names: &[&str]) -> Vec<RaftNodeId> {
        names.iter().map(|name| id(name)).collect()
    }

    fn pairs(names: &[&str]) -> Vec<(RaftNodeId, String)> {
        let unique: BTreeSet<&str> = names.iter().copied().collect();
        (unique.into_iter().map(|name| (id(name), name.to_owned()))).collect()
    }

    fn group(index: usize) -> GroupId {
        GroupId::try_from(index).expect("a small group number")
    }

    /// A cluster as a round of planning sees it. Every node is alive, follows the
    /// lease log and has a filled store; nothing is known of any copy; no node came
    /// or went of late; one order holds for every group.
    struct Case {
        state: LeaseMap,
        alive: BTreeMap<RaftNodeId, NodeId>,
        fed: BTreeSet<RaftNodeId>,
        facts: Facts,
        leaving: BTreeSet<RaftNodeId>,
        reports: Vec<Report>,
        order: Vec<RaftNodeId>,
        /// The order of a group that has one of its own.
        orders: BTreeMap<GroupId, Vec<RaftNodeId>>,
        changed: BTreeMap<RaftNodeId, u32>,
        unfilled: BTreeMap<RaftNodeId, u32>,
        stood: BTreeMap<GroupId, u32>,
        mode: Mode,
        founding: bool,
        groups: GroupId,
    }

    impl Case {
        fn over(state: LeaseMap, nodes: &[&str], groups: usize) -> Self {
            let mut facts = Facts::default();
            for name in nodes {
                facts.learn_filled(id(name), true);
            }
            Self {
                state,
                alive: (nodes.iter().map(|name| (id(name), node(name)))).collect(),
                fed: ids(nodes).into_iter().collect(),
                facts,
                leaving: BTreeSet::new(),
                reports: Vec::new(),
                order: ids(nodes),
                orders: BTreeMap::new(),
                changed: BTreeMap::new(),
                unfilled: BTreeMap::new(),
                stood: BTreeMap::new(),
                mode: Mode::Moving,
                founding: false,
                groups: group(groups),
            }
        }

        /// `nodes` at `factor` with one group for each of `sets`, armed: each
        /// group's chain holds the set from before the arming.
        fn armed(factor: u8, nodes: &[&str], sets: &[&[&str]]) -> Self {
            let mut state = LeaseMap::new();
            state.apply(&LeaseRequest::SetReplicas { r: factor });
            for (index, set) in sets.iter().enumerate() {
                state.apply(&LeaseRequest::Assign {
                    group: group(index),
                    node: id(set[0]),
                });
            }
            let members: Vec<&str> = sets.iter().flat_map(|set| set.iter().copied()).collect();
            let arm = LeaseRequest::Arm {
                at: state.high_epoch(),
                names: pairs(&members),
                sets: (sets.iter().enumerate())
                    .map(|(index, set)| (group(index), ids(set)))
                    .collect(),
            };
            assert_eq!(state.refusal(&arm), None);
            state.apply(&arm);
            assert!(state.is_armed());
            Self::over(state, nodes, sets.len())
        }

        /// [`armed`](Self::armed), and every group sealed: no chain.
        fn sealed(factor: u8, nodes: &[&str], sets: &[&[&str]]) -> Self {
            let mut case = Self::armed(factor, nodes, sets);
            for index in 0..sets.len() {
                case.seal(group(index));
            }
            assert!(case.state.chains_empty());
            case
        }

        fn plan(&self) -> Plan {
            let order = |group: GroupId| (self.orders.get(&group)).unwrap_or(&self.order).clone();
            plan(&Round {
                look: Look {
                    state: &self.state,
                    alive: &self.alive,
                    fed: &self.fed,
                    facts: &self.facts,
                    leaving: &self.leaving,
                },
                groups: self.groups,
                reports: &self.reports,
                order: &order,
                changed: &self.changed,
                unfilled: &self.unfilled,
                stood: &self.stood,
                mode: self.mode,
                founding: self.founding,
            })
        }

        /// Plan, and apply what was planned.
        fn go(&mut self) -> Plan {
            let plan = self.plan();
            assert_eq!(plan.refused, [], "the planner made what the state refuses");
            if let Some(request) = &plan.next {
                assert_eq!(self.state.refusal(request), None);
                self.state.apply(request);
            }
            plan
        }

        fn kill(&mut self, name: &str) {
            self.alive.remove(&id(name));
            self.fed.remove(&id(name));
        }

        /// `name`'s store is known to have been without its fences for `ticks`.
        fn unfilled(&mut self, name: &str, ticks: u32) {
            self.facts.learn_filled(id(name), false);
            self.unfilled.insert(id(name), ticks);
        }

        fn epoch(&self, group: GroupId) -> Epoch {
            self.state.get(group).expect("a leased group").epoch
        }

        fn set(&self, group: GroupId) -> Vec<RaftNodeId> {
            self.state.view(group).agreed.expect("an agreed group").set
        }

        /// Change a group's set by hand.
        fn place(&mut self, group: GroupId, set: &[&str]) {
            let request = LeaseRequest::Place {
                names: pairs(set),
                changes: vec![SetChange {
                    group,
                    expect: self.epoch(group),
                    set: ids(set),
                }],
            };
            assert_eq!(self.state.refusal(&request), None);
            self.state.apply(&request);
        }

        /// Give a group `count` unsealed sets by going to and fro between two sets.
        fn chain(&mut self, group: GroupId, count: usize, one: &[&str], other: &[&str]) {
            for step in 0..count {
                self.place(group, if step % 2 == 0 { other } else { one });
            }
            assert_eq!(self.state.chain_len(group), count);
        }

        /// Seal a group at its present epoch, as the record of its carry allows.
        fn seal(&mut self, group: GroupId) {
            let seals = vec![(group, self.epoch(group))];
            self.state.apply(&LeaseRequest::Seal { seals });
            assert_eq!(self.state.chain_len(group), 0);
        }

        /// A record of `group`'s carry at `epoch`, found on a copy.
        fn record(&mut self, group: GroupId, epoch: Epoch) {
            self.reports.push(Report {
                group,
                epoch,
                from: node("a"),
            });
        }

        /// What `name`'s copy of `group` said: filled, and standing from `start`.
        fn copy(&mut self, group: GroupId, name: &str, start: Epoch) {
            self.stamped(group, name, start, &[]);
        }

        /// [`copy`](Self::copy), with a caught-up stamp for `stamp`: what a copy
        /// from before the arming vouches by.
        fn stamped(&mut self, group: GroupId, name: &str, start: Epoch, stamp: &[&str]) {
            let facts = CopyFacts {
                filled: true,
                start,
                stamp: stamp.iter().map(|name| node(name)).collect(),
            };
            self.facts.learn(group, id(name), facts);
        }
    }

    /// The one change of a plan: its group, why, and the new set.
    fn only(plan: &Plan) -> (GroupId, Why, Vec<RaftNodeId>) {
        let Some(LeaseRequest::Place { changes, .. }) = &plan.next else {
            panic!("no set change planned: {plan:?}");
        };
        let ([change], [(moved, why)]) = (changes.as_slice(), plan.moves.as_slice()) else {
            panic!("not one change: {plan:?}");
        };
        assert_eq!(change.group, *moved);
        (change.group, *why, change.set.clone())
    }

    /// A plan that proposes nothing and holds nothing.
    fn idle(plan: &Plan) -> bool {
        *plan == Plan::default()
    }

    /// A plan that proposes nothing and holds group 0 for `hold`.
    fn held(plan: &Plan, hold: Hold) -> bool {
        plan.next.is_none() && plan.holds == BTreeMap::from([(0, hold)]) && plan.refused.is_empty()
    }

    // ── The seal ────────────────────────────────────────────────────────────

    /// A record names one epoch, and the seal names that one: the present epoch
    /// where the record is the present holder's. A record of an epoch the group
    /// never had seals nothing.
    #[test]
    fn a_seal_is_proposed_only_for_the_epoch_the_record_names() {
        let mut case = Case::armed(2, &["a", "b"], &[&["a", "b"]]);
        let present = case.epoch(0);
        case.record(0, present + 7);
        assert!(idle(&case.plan()));
        case.record(0, present);
        let plan = case.go();
        let seals = vec![(0, present)];
        assert_eq!(plan.next, Some(LeaseRequest::Seal { seals }));
        assert_eq!(case.state.chain_len(0), 0);
    }

    /// The group has moved on since the carry that left the record. The seal still
    /// names the record's epoch: what lies below it goes, and the epoch itself stays
    /// for the holder after it to carry.
    #[test]
    fn a_record_of_an_epoch_left_behind_still_seals_what_lies_below_it() {
        let mut case = Case::armed(2, &["a", "b"], &[&["a", "b"]]);
        let carried = case.epoch(0);
        case.place(0, &["b", "a"]);
        assert_eq!(case.state.chain_len(0), 2);
        case.record(0, carried);
        let plan = case.go();
        let seals = vec![(0, carried)];
        assert_eq!(plan.next, Some(LeaseRequest::Seal { seals }));
        assert_eq!(case.state.chain_len(0), 1);
    }

    /// A seal is the whole request while one is due. The set change of another
    /// group comes with the round after it.
    #[test]
    fn a_seal_goes_before_any_set_change() {
        let sets: [&[&str]; 2] = [&["a", "b"], &["c", "d", "e"]];
        let mut case = Case::armed(2, &["a", "b", "c", "d", "e"], &sets);
        case.seal(1);
        case.kill("c");
        case.record(0, case.epoch(0));
        let plan = case.go();
        assert!(matches!(plan.next, Some(LeaseRequest::Seal { .. })));
        assert_eq!(plan.moves, []);
        let (moved, why, set) = only(&case.go());
        assert_eq!(
            (moved, why, set),
            (1, Why::HolderDead, ids(&["d", "e", "a"]))
        );
    }

    /// Standing still, the planner seals and changes no set; off, it does nothing.
    #[test]
    fn a_planner_standing_still_seals_and_moves_nothing() {
        let sets: [&[&str]; 2] = [&["a", "b"], &["c", "d", "e"]];
        let mut case = Case::armed(2, &["a", "b", "c", "d", "e"], &sets);
        case.seal(1);
        case.kill("c");
        case.mode = Mode::Off;
        case.record(0, case.epoch(0));
        assert!(idle(&case.plan()));
        case.mode = Mode::Still;
        let sealing = case.go();
        assert!(matches!(sealing.next, Some(LeaseRequest::Seal { .. })));
        // The dead holder's group is not moved, and is held as due: in the round of
        // the seal, and for as long as the planner stands still.
        let due = BTreeMap::from([(1, Hold::Due(Why::HolderDead))]);
        assert_eq!(sealing.holds, due);
        let plan = case.plan();
        assert_eq!((plan.next, plan.moves, plan.holds), (None, Vec::new(), due));
        case.mode = Mode::Moving;
        assert_eq!(only(&case.plan()).1, Why::HolderDead);
    }

    /// The assigner moves the groups of a state that is not armed. The planner
    /// proposes nothing there, whatever it sees.
    #[test]
    fn a_state_that_is_not_armed_gets_no_request() {
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::SetReplicas { r: 2 });
        state.apply(&LeaseRequest::Assign {
            group: 0,
            node: id("a"),
        });
        let mut case = Case::over(state, &["a", "b", "c"], 4);
        case.kill("a");
        assert!(idle(&case.plan()));
    }

    // ── A dead holder ───────────────────────────────────────────────────────

    /// The group goes to the first member, in the order the set stands in, that is
    /// alive. The dead members keep their places behind the living while no spare
    /// takes them.
    #[test]
    fn the_first_live_member_in_stored_order_takes_a_dead_holders_group() {
        let nodes = ["a", "b", "c", "d", "e"];
        let mut case = Case::sealed(5, &nodes, &[&nodes]);
        case.kill("a");
        case.kill("b");
        let before = case.epoch(0);
        let (_, why, set) = only(&case.go());
        assert_eq!(
            (why, set),
            (Why::HolderDead, ids(&["c", "d", "e", "a", "b"]))
        );
        assert!(case.epoch(0) > before);
    }

    /// A member whose copy stands from the present epoch has lost what it held, and
    /// the member after it takes the group.
    #[test]
    fn a_member_known_to_have_lost_its_copy_is_passed_over() {
        let nodes = ["a", "b", "c", "d", "e"];
        let mut case = Case::sealed(5, &nodes, &[&nodes]);
        case.copy(0, "b", case.epoch(0));
        case.kill("a");
        let (_, why, set) = only(&case.plan());
        assert_eq!(
            (why, set),
            (Why::HolderDead, ids(&["c", "b", "d", "e", "a"]))
        );
    }

    /// Nothing is known of the first live member's copy, and another member is known
    /// to vouch. The first one still takes the group: a copy is a lost one only once
    /// that is known.
    #[test]
    fn a_member_nobody_heard_from_is_not_passed_over() {
        let mut case = Case::sealed(3, &["a", "b", "c"], &[&["a", "b", "c"]]);
        case.copy(0, "c", 0);
        case.kill("a");
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::HolderDead, ids(&["b", "c", "a"])));
    }

    /// A member that does not follow the lease log would not learn that the group is
    /// its own. It is the last to be handed one, and still before a lost copy.
    #[test]
    fn a_member_that_does_not_follow_the_lease_log_is_handed_a_group_last() {
        let nodes = ["a", "b", "c", "d", "e"];
        let mut case = Case::sealed(5, &nodes, &[&nodes]);
        case.fed.remove(&id("b"));
        case.kill("a");
        assert_eq!(only(&case.plan()).2, ids(&["c", "b", "d", "e", "a"]));
        case.copy(0, "c", case.epoch(0));
        assert_eq!(only(&case.plan()).2, ids(&["d", "b", "c", "e", "a"]));
        for name in ["d", "e"] {
            case.fed.remove(&id(name));
        }
        assert_eq!(only(&case.plan()).2, ids(&["b", "c", "d", "e", "a"]));
    }

    /// Where every live member's store is without its fences nobody can take the
    /// group, and that is the reason given.
    #[test]
    fn a_dead_holders_group_waits_for_a_store_with_its_fences() {
        let mut case = Case::sealed(3, &["a", "b", "c"], &[&["a", "b", "c"]]);
        case.kill("a");
        case.facts.learn_filled(id("b"), false);
        case.facts.learn_filled(id("c"), false);
        assert!(held(&case.plan(), Hold::NotFilled));
    }

    /// The dead holder's place goes to a spare in the change that names the new
    /// holder.
    #[test]
    fn a_spare_enters_in_the_same_change_as_the_new_holder() {
        let mut case = Case::sealed(3, &["a", "b", "c", "d"], &[&["a", "b", "c"]]);
        case.kill("a");
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::HolderDead, ids(&["b", "c", "d"])));
    }

    /// With no spare the dead holder stays a member, last: the set keeps its width,
    /// and the node is one of the set again when it returns.
    #[test]
    fn without_a_spare_the_dead_member_stays_last_in_the_set() {
        let mut case = Case::sealed(3, &["a", "b", "c"], &[&["a", "b", "c"]]);
        case.kill("a");
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::HolderDead, ids(&["b", "c", "a"])));
    }

    /// Before the group's first seal a node outside the set from before the arming
    /// is no spare: the dead holder stays in the set though a fourth node is there.
    #[test]
    fn a_dead_holders_group_keeps_to_the_set_from_before_the_arming() {
        let mut case = Case::armed(3, &["x", "a", "c", "d"], &[&["x", "a", "c"]]);
        case.kill("x");
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::HolderDead, ids(&["a", "c", "x"])));
    }

    /// A node that went and is back with the next tick moves nothing: the round that
    /// first sees it gone proposes nothing for the groups it is in.
    #[test]
    fn a_node_that_is_gone_for_one_tick_moves_nothing() {
        let mut case = Case::sealed(3, &["a", "b", "c"], &[&["a", "b", "c"]]);
        case.kill("a");
        case.changed.insert(id("a"), 0);
        assert!(held(&case.plan(), Hold::Due(Why::HolderDead)));
        case.changed.insert(id("a"), 1);
        assert_eq!(only(&case.plan()).1, Why::HolderDead);
    }

    // ── The holds ───────────────────────────────────────────────────────────

    /// The holder and one follower of three are dead. The third alone cannot read
    /// the present epoch, and the group is held for that epoch by name.
    #[test]
    fn a_group_whose_earlier_set_cannot_be_read_is_held_and_named_with_the_epoch() {
        let mut case = Case::sealed(3, &["a", "b", "c", "d"], &[&["a", "b", "c"]]);
        case.kill("a");
        case.kill("b");
        assert!(held(&case.plan(), Hold::Unread(case.epoch(0))));
    }

    /// The holder of a pair is dead and there is no third node. Its follower could
    /// read the group and could not write it: nothing is proposed.
    #[test]
    fn a_group_that_would_have_no_live_write_quorum_is_held() {
        let mut case = Case::sealed(2, &["a", "b"], &[&["a", "b"]]);
        case.kill("a");
        assert!(held(&case.plan(), Hold::NoWriteQuorum));
    }

    /// A hold is no request, at the first round and at the hundredth.
    #[test]
    fn a_held_group_gets_no_request_however_often_it_is_asked() {
        let mut case = Case::sealed(2, &["a", "b"], &[&["a", "b"]]);
        case.kill("a");
        let before = case.state.clone();
        for round in 0..100 {
            case.stood.insert(0, round);
            assert!(held(&case.go(), Hold::NoWriteQuorum));
        }
        assert_eq!(case.state, before);
    }

    /// A live holder whose chain no holder could read: the copies it needs are
    /// gone. That is said once the group has stood long enough for a seal to have
    /// come, since a chain that is carried and not sealed yet reads the same.
    #[test]
    fn a_chain_no_holder_could_read_is_said_after_it_has_stood() {
        let mut case = Case::sealed(3, &["x", "a", "c", "d"], &[&["x", "a", "c"]]);
        let unread = case.epoch(0);
        case.kill("x");
        assert_eq!(only(&case.go()).2, ids(&["a", "c", "d"]));
        case.kill("c");
        assert!(idle(&case.plan()));
        case.stood.insert(0, SETTLED_TICKS);
        assert!(held(&case.plan(), Hold::Unread(unread)));
    }

    // ── A dead member ───────────────────────────────────────────────────────

    /// A pair whose follower is dead cannot write. The spare takes its place at
    /// once, under the same holder.
    #[test]
    fn a_dead_follower_of_a_pair_is_replaced_at_once_under_the_same_holder() {
        let mut case = Case::sealed(2, &["a", "b", "c"], &[&["a", "b"]]);
        case.kill("b");
        case.changed.insert(id("b"), 1);
        let tenure = case.state.tenure_start(0);
        let (_, why, set) = only(&case.go());
        assert_eq!((why, set), (Why::MemberDead, ids(&["a", "c"])));
        assert_eq!(case.state.tenure_start(0), tenure);
    }

    /// Three members with one dead still write. Its place is given to a spare only
    /// once the view has stood still and the group's chain is empty.
    #[test]
    fn a_dead_follower_of_three_waits_for_a_settled_view_and_an_empty_chain() {
        let mut case = Case::sealed(3, &["a", "b", "c", "d"], &[&["a", "b", "c"]]);
        case.kill("c");
        case.changed.insert(id("c"), SETTLED_TICKS - 1);
        assert!(idle(&case.plan()));
        case.changed.insert(id("c"), SETTLED_TICKS);
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::MemberDead, ids(&["a", "b", "d"])));
        // The same with a chain: nothing until it is sealed.
        case.place(0, &["a", "c", "b"]);
        assert!(idle(&case.plan()));
        case.seal(0);
        assert_eq!(only(&case.plan()).2, ids(&["a", "d", "b"]));
    }

    /// Two of three are dead: the group cannot write, and both places are filled in
    /// one change.
    #[test]
    fn both_dead_followers_of_three_are_replaced_in_one_change() {
        let mut case = Case::sealed(3, &["a", "b", "c", "d", "e"], &[&["a", "b", "c"]]);
        case.kill("b");
        case.kill("c");
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::MemberDead, ids(&["a", "d", "e"])));
    }

    /// Before the group's first seal a node outside the set from before the arming
    /// refuses every write, so it is no spare, and the hold says which wait it is.
    #[test]
    fn no_spare_is_named_before_the_groups_first_seal() {
        let mut case = Case::armed(2, &["a", "b", "c"], &[&["a", "b"]]);
        case.kill("b");
        assert!(held(&case.plan(), Hold::BeforeFirstSeal));
        case.record(0, case.epoch(0));
        case.go();
        assert_eq!(only(&case.plan()).2, ids(&["a", "c"]));
    }

    /// With no spare a dead follower of three changes nothing and holds nothing:
    /// the group writes. Of a pair it is a hold: the group does not.
    #[test]
    fn without_a_spare_a_dead_follower_changes_nothing() {
        let mut case = Case::sealed(3, &["a", "b", "c"], &[&["a", "b", "c"]]);
        case.kill("c");
        assert!(idle(&case.plan()));
        let mut pair = Case::sealed(2, &["a", "b"], &[&["a", "b"]]);
        pair.kill("b");
        assert!(held(&pair.plan(), Hold::NoWriteQuorum));
    }

    // ── The limits of a chain ───────────────────────────────────────────────

    /// From twelve unsealed sets on a group that cannot write is not given another
    /// set under the same holder. It goes to a live follower, with spares for the
    /// dead.
    #[test]
    fn at_twelve_unsealed_sets_an_urgent_change_goes_to_another_holder() {
        let nodes = ["a", "b", "c", "d", "e", "f", "g"];
        let (one, other) = (["a", "b", "c", "d", "e"], ["a", "b", "c", "d", "f"]);
        // One short of the stop: spares under the same holder still.
        let mut short = Case::sealed(5, &nodes, &[&one]);
        short.chain(0, SAME_HOLDER_STOP - 1, &one, &other);
        assert_eq!(short.set(0), ids(&other));
        for dead in ["c", "d", "f"] {
            short.kill(dead);
        }
        let (_, why, set) = only(&short.plan());
        assert_eq!(why, Why::MemberDead);
        assert_eq!(set, ids(&["a", "b", "e", "g", "f"]));
        // At the stop: to the live follower, the old holder second.
        let mut case = Case::sealed(5, &nodes, &[&one]);
        case.chain(0, SAME_HOLDER_STOP, &one, &other);
        assert_eq!(case.set(0), ids(&one));
        for dead in ["c", "d", "e"] {
            case.kill(dead);
        }
        let (_, why, set) = only(&case.plan());
        assert_eq!(why, Why::ChainLong);
        assert_eq!(set, ids(&["b", "a", "f", "g", "c"]));
    }

    /// The holder is the pair's only live member. The group goes to a spare, and
    /// the old holder stays second: its copy reads every epoch of its tenure.
    #[test]
    fn a_pairs_last_live_member_hands_over_to_a_spare_and_stays_second() {
        let mut case = Case::sealed(2, &["a", "b", "c"], &[&["a", "b"]]);
        case.chain(0, SAME_HOLDER_STOP, &["a", "b"], &["a", "c"]);
        assert_eq!(case.set(0), ids(&["a", "b"]));
        case.kill("b");
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::ChainLong, ids(&["c", "a"])));
    }

    /// From eight unsealed sets on a change that cannot wait waits all the same,
    /// one tick more for each further set, for the nodes it leans on to stand
    /// still.
    #[test]
    fn a_long_chain_makes_an_urgent_change_wait_for_a_view_that_stands() {
        assert_eq!(patience(0), 1);
        assert_eq!(patience(CHAIN_WARN - 1), 1);
        assert_eq!(patience(CHAIN_WARN), 2);
        assert_eq!(patience(DEAD_HOLDER_STOP), 25);
        let mut case = Case::sealed(2, &["a", "b", "c", "d"], &[&["a", "b"]]);
        case.chain(0, CHAIN_WARN, &["a", "b"], &["a", "c"]);
        case.kill("b");
        case.changed.insert(id("b"), 1);
        assert!(held(&case.plan(), Hold::Due(Why::MemberDead)));
        case.changed.insert(id("b"), 2);
        assert_eq!(only(&case.plan()).2, ids(&["a", "c"]));
    }

    /// At twenty-four unsealed sets a group whose holder lives is left to its seal;
    /// a dead holder's group still goes to another, up to thirty-one.
    #[test]
    fn at_twenty_four_unsealed_sets_only_a_seal_is_proposed() {
        let mut case = Case::sealed(2, &["a", "b", "c"], &[&["a", "b"]]);
        case.chain(0, HOLDER_STOP, &["a", "b"], &["b", "a"]);
        assert_eq!(case.set(0), ids(&["a", "b"]));
        let mut follower_dead = Case { ..case };
        follower_dead.kill("b");
        assert!(held(&follower_dead.plan(), Hold::ChainFull(HOLDER_STOP)));
        follower_dead.record(0, follower_dead.epoch(0));
        let sealed = follower_dead.go();
        assert!(matches!(sealed.next, Some(LeaseRequest::Seal { .. })));
        assert_eq!(only(&follower_dead.plan()).2, ids(&["a", "c"]));
    }

    /// The same chain under a dead holder: its follower takes the group, and at
    /// thirty-one sets that stops too.
    #[test]
    fn a_dead_holders_group_is_moved_up_to_thirty_one_unsealed_sets() {
        let mut case = Case::sealed(2, &["a", "b", "c"], &[&["a", "b"]]);
        case.chain(0, HOLDER_STOP, &["a", "b"], &["b", "a"]);
        case.kill("a");
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::HolderDead, ids(&["b", "c"])));
        let mut full = Case::sealed(2, &["a", "b", "c"], &[&["a", "b"]]);
        full.chain(0, DEAD_HOLDER_STOP, &["a", "b"], &["b", "a"]);
        let holder = if full.set(0) == ids(&["a", "b"]) {
            "a"
        } else {
            "b"
        };
        full.kill(holder);
        assert!(held(&full.plan(), Hold::ChainFull(DEAD_HOLDER_STOP)));
    }

    // ── A copy that was lost ────────────────────────────────────────────────

    /// A holder whose copy stands from the present epoch serves nothing at it. The
    /// group goes at once to the first follower that is known to vouch; while none
    /// is, it is held for the epoch.
    #[test]
    fn a_holder_that_lost_its_copy_hands_over_to_a_member_that_vouches() {
        let mut case = Case::sealed(3, &["a", "b", "c"], &[&["a", "b", "c"]]);
        case.copy(0, "a", case.epoch(0));
        assert!(held(&case.plan(), Hold::Unread(case.epoch(0))));
        case.copy(0, "c", 0);
        // One follower vouches and one is unknown: two others have to count, and
        // an unknown one does.
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::HolderLost, ids(&["c", "a", "b"])));
        case.copy(0, "b", 0);
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::HolderLost, ids(&["b", "a", "c"])));
        // Not to a follower that does not follow the lease log, while another does.
        case.fed.remove(&id("b"));
        assert_eq!(only(&case.plan()).2, ids(&["c", "a", "b"]));
        // And not to one that alone is known to vouch: it would not learn of the
        // group. The holder keeps it, and the hold names the epoch nobody serves.
        case.facts.forget(id("c"));
        case.facts.learn_filled(id("c"), true);
        assert!(held(&case.plan(), Hold::Unread(case.epoch(0))));
    }

    /// A follower of three whose copy stands from the present epoch: the followers
    /// are turned around under the same holder. That is one new epoch, and the
    /// tenure stays.
    #[test]
    fn a_follower_that_lost_its_copy_gets_the_group_a_new_epoch() {
        let mut case = Case::sealed(3, &["a", "b", "c", "d"], &[&["a", "b", "c"]]);
        let (before, tenure) = (case.epoch(0), case.state.tenure_start(0));
        case.copy(0, "c", before);
        let (_, why, set) = only(&case.go());
        assert_eq!((why, set), (Why::MemberLost, ids(&["a", "c", "b"])));
        assert!(case.epoch(0) > before);
        assert_eq!(case.state.tenure_start(0), tenure);
    }

    /// The copy's facts are the same after the new epoch, and now it vouches: the
    /// epoch it stands from lies below the present one. Nothing more is proposed.
    #[test]
    fn one_new_epoch_is_enough_for_a_copy_with_the_facts_unchanged() {
        let mut case = Case::sealed(3, &["a", "b", "c"], &[&["a", "b", "c"]]);
        case.copy(0, "c", case.epoch(0));
        assert_eq!(only(&case.go()).1, Why::MemberLost);
        case.seal(0);
        assert!(idle(&case.go()));
    }

    /// Of a pair the follower is swapped for a spare. Without a spare the holder
    /// changes: the follower takes the group and reads it from the holder.
    #[test]
    fn a_pairs_follower_that_lost_its_copy_is_swapped_for_a_spare() {
        let mut case = Case::sealed(2, &["a", "b", "c"], &[&["a", "b"]]);
        case.copy(0, "b", case.epoch(0));
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::MemberLost, ids(&["a", "c"])));
        let mut alone = Case::sealed(2, &["a", "b"], &[&["a", "b"]]);
        alone.copy(0, "b", alone.epoch(0));
        let (_, why, set) = only(&alone.plan());
        assert_eq!((why, set), (Why::MemberLost, ids(&["b", "a"])));
    }

    /// A store without its fences is waited for. Its copy will stand from the
    /// epoch the group has when the fences come, so an epoch minted before that
    /// would have to be minted again.
    #[test]
    fn a_copy_that_is_not_filled_yet_is_waited_for() {
        let mut case = Case::sealed(3, &["a", "b", "c", "d"], &[&["a", "b", "c"]]);
        case.order = ids(&["d", "a", "b", "c"]);
        case.facts.learn_filled(id("c"), false);
        assert!(idle(&case.plan()));
        case.facts.learn_filled(id("c"), true);
        assert_eq!(only(&case.plan()).1, Why::Rebalance);
    }

    /// A holder whose store has no fences holds the group up, and that is said.
    /// When the fences do not come the group goes to a follower that vouches, and
    /// the old holder stands behind the members that serve.
    #[test]
    fn a_holder_whose_store_gets_no_fences_hands_over_in_the_end() {
        let mut case = Case::sealed(3, &["a", "b", "c"], &[&["a", "b", "c"]]);
        // However long the group has stood: the wait is the store's own.
        case.stood.insert(0, 5000);
        case.copy(0, "b", 0);
        case.copy(0, "c", 0);
        case.unfilled("a", 0);
        assert!(held(&case.plan(), Hold::NotFilled));
        case.unfilled("a", PATIENCE_TICKS - 1);
        assert!(held(&case.plan(), Hold::NotFilled));
        case.unfilled("a", PATIENCE_TICKS);
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::HolderLost, ids(&["b", "c", "a"])));
    }

    /// A follower's store without its fences takes no write. Of a pair that is a
    /// group that cannot write: it is said, and waited for. A store that stays so
    /// for thirty ticks is counted with the dead, and the spare takes its place.
    #[test]
    fn a_follower_whose_store_gets_no_fences_is_replaced_in_the_end() {
        let mut case = Case::sealed(2, &["a", "b", "c"], &[&["a", "b"]]);
        case.stood.insert(0, 5000);
        case.unfilled("b", PATIENCE_TICKS - 1);
        assert!(held(&case.plan(), Hold::NotFilled));
        case.unfilled("b", PATIENCE_TICKS);
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::MemberDead, ids(&["a", "c"])));
        // Of three the group writes meanwhile, and nothing is said.
        let mut three = Case::sealed(3, &["a", "b", "c", "d"], &[&["a", "b", "c"]]);
        three.stood.insert(0, 5000);
        three.unfilled("c", PATIENCE_TICKS - 1);
        assert!(idle(&three.plan()));
        three.unfilled("c", PATIENCE_TICKS);
        let (_, why, set) = only(&three.plan());
        assert_eq!((why, set), (Why::MemberDead, ids(&["a", "b", "d"])));
    }

    /// Nothing is known of a copy: that is no lost copy, and brings no new epoch.
    #[test]
    fn a_copy_that_did_not_answer_brings_no_new_epoch() {
        let mut case = Case::sealed(3, &["a", "b", "c"], &[&["a", "b", "c"]]);
        case.copy(0, "a", 0);
        case.copy(0, "b", 0);
        assert!(idle(&case.plan()));
    }

    /// While the group's chain is not empty a follower's lost copy waits: the
    /// group writes, and another epoch would only lengthen the chain.
    #[test]
    fn a_lost_copy_waits_for_the_groups_seal() {
        let mut case = Case::sealed(3, &["a", "b", "c"], &[&["a", "b", "c"]]);
        case.place(0, &["a", "c", "b"]);
        case.copy(0, "b", case.epoch(0));
        assert!(idle(&case.plan()));
        case.seal(0);
        assert_eq!(only(&case.plan()).1, Why::MemberLost);
    }

    // ── A holder the store holds off ────────────────────────────────────────

    /// A holder outside the set from before the arming, while the chain holds that
    /// set: the store refuses its writes until a seal its carry cannot bring. The
    /// planner makes no such group. Left with one, it waits thirty ticks and gives
    /// the group back to that set.
    #[test]
    fn a_held_holder_gives_the_group_back_to_the_set_from_before_the_arming() {
        let mut case = Case::armed(2, &["a", "b", "c"], &[&["a", "b"]]);
        case.place(0, &["c", "a"]);
        case.stood.insert(0, PATIENCE_TICKS - 1);
        assert!(held(&case.plan(), Hold::BeforeFirstSeal));
        case.stood.insert(0, PATIENCE_TICKS);
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::HolderHeld, ids(&["a", "b"])));
    }

    /// Where such a holder has carried after all, the record is there and the seal
    /// goes first: the group is not taken from it.
    #[test]
    fn a_held_holders_group_is_sealed_first_where_a_record_is_found() {
        let mut case = Case::armed(2, &["a", "b", "c"], &[&["a", "b"]]);
        case.order = ids(&["c", "a", "b"]);
        case.place(0, &["c", "a"]);
        case.stood.insert(0, PATIENCE_TICKS);
        case.record(0, case.epoch(0));
        let plan = case.go();
        assert!(matches!(plan.next, Some(LeaseRequest::Seal { .. })));
        assert_eq!(case.set(0), ids(&["c", "a"]));
        assert!(idle(&case.plan()));
    }

    // ── First leases ────────────────────────────────────────────────────────

    /// An armed state with no lease: every group gets its first set in one request,
    /// the first nodes of its order, as many as the factor.
    #[test]
    fn every_group_gets_its_first_set_in_one_request_after_the_factor() {
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::SetReplicas { r: 3 });
        let arm = LeaseRequest::Arm {
            at: state.high_epoch(),
            names: Vec::new(),
            sets: Vec::new(),
        };
        state.apply(&arm);
        assert!(state.is_armed());
        let mut case = Case::over(state, &["a", "b", "c", "d"], 8);
        let plan = case.go();
        let Some(LeaseRequest::Place { changes, .. }) = &plan.next else {
            panic!("no first sets: {plan:?}");
        };
        assert_eq!(changes.len(), 8);
        assert!(changes.iter().all(|change| change.expect == 0));
        assert!(plan.moves.iter().all(|(_, why)| *why == Why::FirstLease));
        for index in 0..8 {
            assert_eq!(case.set(index), ids(&["a", "b", "c"]));
            assert_eq!(case.state.chain_len(index), 0);
        }
        assert!(idle(&case.plan()));
    }

    /// A cluster that founds its factor gets no first set before it has: a set of
    /// the width that happens to be the default would be one no factor was agreed
    /// for.
    #[test]
    fn no_first_set_before_the_factor_is_founded() {
        let mut state = LeaseMap::new();
        let arm = LeaseRequest::Arm {
            at: state.high_epoch(),
            names: Vec::new(),
            sets: Vec::new(),
        };
        state.apply(&arm);
        assert!(state.is_armed() && state.replication().is_unset());
        let mut case = Case::over(state, &["a", "b", "c", "d"], 2);
        case.founding = true;
        let plan = case.plan();
        let holds = BTreeMap::from([(0, Hold::NotFounded), (1, Hold::NotFounded)]);
        assert_eq!((plan.next, plan.holds), (None, holds));
        // Once it is founded the same cluster gets its first sets.
        let mut founded = Case::over(case.state.clone(), &["a", "b", "c", "d"], 2);
        founded.founding = true;
        founded.state.apply(&LeaseRequest::SetReplicas { r: 2 });
        assert_eq!(
            founded.plan().moves,
            [(0, Why::FirstLease), (1, Why::FirstLease)]
        );
        // A store whose every node is without its fences has nobody to name.
        case.founding = false;
        for name in ["a", "b", "c", "d"] {
            case.facts.learn_filled(id(name), false);
        }
        let holds = BTreeMap::from([(0, Hold::NotFilled), (1, Hold::NotFilled)]);
        assert_eq!(case.plan().holds, holds);
    }

    // ── The ring's wish ─────────────────────────────────────────────────────

    /// A group whose set is not the wished one moves only with an empty chain.
    #[test]
    fn a_move_waits_for_an_empty_chain() {
        let mut case = Case::sealed(2, &["a", "b", "c"], &[&["a", "b"]]);
        case.order = ids(&["a", "c", "b"]);
        case.place(0, &["b", "a"]);
        case.place(0, &["a", "b"]);
        assert!(idle(&case.plan()));
        case.seal(0);
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::Rebalance, ids(&["a", "c"])));
    }

    /// With a member dead the group is not moved toward its wish: the holder the
    /// ring wishes for does not take it while a place stands empty.
    #[test]
    fn a_move_waits_for_every_member_to_be_alive() {
        let mut case = Case::sealed(3, &["a", "b", "c"], &[&["a", "b", "c"]]);
        case.order = ids(&["b", "a", "c"]);
        case.kill("c");
        assert!(idle(&case.plan()));
        case.alive.insert(id("c"), node("c"));
        assert_eq!(only(&case.plan()).2, ids(&["b", "a", "c"]));
    }

    /// The wished node's store has no fences yet. The group waits for it, and is
    /// not given the next node of the order in its place.
    #[test]
    fn a_move_waits_for_a_wished_node_that_is_not_filled() {
        let mut case = Case::sealed(2, &["a", "b", "c", "d"], &[&["a", "b"]]);
        case.order = ids(&["a", "c", "d", "b"]);
        case.facts.learn_filled(id("c"), false);
        assert!(idle(&case.plan()));
        case.facts.learn_filled(id("c"), true);
        assert_eq!(only(&case.plan()).2, ids(&["a", "c"]));
    }

    /// The view has to have stood still for a move, for the nodes it leans on.
    #[test]
    fn a_move_waits_for_a_view_that_has_stood_still() {
        let mut case = Case::sealed(2, &["a", "b", "c"], &[&["a", "b"]]);
        case.order = ids(&["a", "c", "b"]);
        case.changed.insert(id("c"), SETTLED_TICKS - 1);
        assert!(idle(&case.plan()));
        // A node the move does not lean on may come and go.
        case.changed = BTreeMap::from([(id("z"), 0)]);
        assert_eq!(only(&case.plan()).2, ids(&["a", "c"]));
    }

    /// The wished holder is no member. It enters as a follower, and takes the
    /// group with the change after the seal.
    #[test]
    fn a_wished_owner_enters_as_a_follower_first() {
        let mut case = Case::sealed(2, &["a", "b", "c"], &[&["a", "b"]]);
        case.order = ids(&["c", "a", "b"]);
        let (_, why, set) = only(&case.go());
        assert_eq!((why, set), (Why::Rebalance, ids(&["a", "c"])));
        assert!(idle(&case.plan()));
        case.seal(0);
        let (_, why, set) = only(&case.go());
        assert_eq!((why, set), (Why::Rebalance, ids(&["c", "a"])));
        case.seal(0);
        assert!(idle(&case.plan()));
    }

    /// The followers stand in another order than the ring's. That is no difference
    /// from the wish, or a set turned around for a lost copy would be turned back.
    #[test]
    fn the_followers_order_alone_moves_nothing() {
        let mut case = Case::sealed(3, &["a", "b", "c"], &[&["a", "c", "b"]]);
        case.order = ids(&["a", "b", "c"]);
        assert!(idle(&case.plan()));
    }

    /// Every group at its wish, every copy vouching: no request, no hold.
    #[test]
    fn a_settled_cluster_gets_no_request() {
        let sets: [&[&str]; 3] = [&["a", "b", "c"], &["a", "b", "c"], &["a", "c", "b"]];
        let mut case = Case::sealed(3, &["a", "b", "c", "d"], &sets);
        for index in 0..3 {
            for name in ["a", "b", "c"] {
                case.copy(index, name, 0);
            }
        }
        assert!(idle(&case.plan()));
    }

    /// A set narrower than the factor is widened when a node can be named.
    #[test]
    fn a_set_narrower_than_the_factor_is_widened() {
        let mut case = Case::sealed(3, &["a", "b", "c"], &[&["a", "b"]]);
        let (_, why, set) = only(&case.go());
        assert_eq!((why, set), (Why::Widen, ids(&["a", "b", "c"])));
    }

    /// Forty groups wish to move. Sixteen are opened, and the others wait for
    /// seals: one more for each group that is sealed.
    #[test]
    fn at_most_sixteen_groups_are_open_by_the_planners_wish() {
        let sets: Vec<&[&str]> = vec![&["a", "b"]; 40];
        let mut case = Case::sealed(2, &["a", "b", "c"], &sets);
        case.order = ids(&["a", "c", "b"]);
        let plan = case.go();
        let moved: Vec<GroupId> = plan.moves.iter().map(|(moved, _)| *moved).collect();
        assert_eq!(moved, (0..16).collect::<Vec<GroupId>>());
        assert!(idle(&case.plan()));
        for index in 0..4 {
            case.seal(index);
        }
        let plan = case.go();
        let moved: Vec<GroupId> = plan.moves.iter().map(|(moved, _)| *moved).collect();
        assert_eq!(moved, [16, 17, 18, 19]);
        assert_eq!(OPEN_CHAINS_MAX, 16);
    }

    /// Sixteen groups with unsealed sets that are held, and four that wish to
    /// move: they move. A held group is not being carried, and counting it would
    /// stop every move for as long as it is held.
    #[test]
    fn held_groups_do_not_use_up_the_cap() {
        let mut sets: Vec<&[&str]> = vec![&["x", "y", "z"]; 16];
        sets.extend([&["a", "b"] as &[&str]; 4]);
        let mut case = Case::sealed(2, &["a", "b", "c", "x", "y", "z"], &sets);
        case.order = ids(&["a", "c", "b", "x", "y", "z"]);
        for index in 0..16 {
            case.place(index, &["y", "x", "z"]);
        }
        case.kill("x");
        case.kill("y");
        let plan = case.plan();
        assert_eq!(plan.holds.len(), 16);
        assert!(plan
            .holds
            .values()
            .all(|hold| matches!(hold, Hold::Unread(_))));
        let moved: Vec<GroupId> = plan.moves.iter().map(|(moved, _)| *moved).collect();
        assert_eq!(moved, [16, 17, 18, 19]);
    }

    /// A group that had to move in this round has unsealed sets after it, and
    /// counts: sixteen takeovers leave no room for a wish in the same request.
    #[test]
    fn a_group_that_had_to_move_counts_as_open() {
        let mut sets: Vec<&[&str]> = vec![&["x", "y", "z"]; 16];
        sets.extend([&["a", "b"] as &[&str]; 4]);
        let mut case = Case::sealed(2, &["a", "b", "c", "x", "y", "z"], &sets);
        case.order = ids(&["a", "c", "b", "x", "y", "z"]);
        case.kill("x");
        let plan = case.go();
        assert_eq!(plan.moves.len(), 16);
        assert!(plan.moves.iter().all(|(_, why)| *why == Why::HolderDead));
        // The four that wish to move wait, in that round and while the sixteen are
        // not sealed.
        assert!(idle(&case.plan()));
        case.seal(0);
        assert_eq!(case.plan().moves.len(), 1);
    }

    /// A group whose unsealed sets have stood for thirty ticks is not counted as
    /// open any more: whatever it waits for, it is not a carry that sixteen others
    /// would be in the way of.
    #[test]
    fn a_chain_that_has_stood_long_does_not_use_up_the_cap() {
        let sets: Vec<&[&str]> = vec![&["a", "b"]; 20];
        let mut case = Case::sealed(2, &["a", "b", "c"], &sets);
        case.order = ids(&["a", "c", "b"]);
        assert_eq!(case.go().moves.len(), 16);
        assert!(idle(&case.plan()));
        for index in 0..16 {
            case.stood.insert(index, PATIENCE_TICKS);
        }
        let plan = case.plan();
        assert_eq!(plan.moves.len(), 4);
        // And it is said of each that its carry has not come.
        assert_eq!(plan.holds.len(), 16);
        assert!(plan.holds.values().all(|hold| *hold == Hold::CarryStuck));
    }

    /// A repair has room above the wishes: with sixteen groups open by the
    /// planner's wish, a follower's lost copy still gets its new epoch.
    #[test]
    fn a_repair_has_room_above_the_wishes() {
        let sets: Vec<&[&str]> = vec![&["a", "b", "c"]; 20];
        let mut case = Case::sealed(3, &["a", "b", "c", "d"], &sets);
        case.order = ids(&["a", "b", "d", "c"]);
        assert_eq!(case.go().moves.len(), 16);
        case.copy(19, "c", case.epoch(19));
        let (moved, why, set) = only(&case.plan());
        assert_eq!(
            (moved, why, set),
            (19, Why::MemberLost, ids(&["a", "c", "b"]))
        );
    }

    // ── A leaving node ──────────────────────────────────────────────────────

    /// The holder leaves the cluster. Its group goes to a member, and the spare
    /// takes the leaver's place, in one change.
    #[test]
    fn a_leaving_holder_hands_over_and_leaves_in_one_change() {
        let mut case = Case::sealed(3, &["l", "b", "c", "s"], &[&["l", "b", "c"]]);
        case.leaving.insert(id("l"));
        let (_, why, set) = only(&case.go());
        assert_eq!((why, set), (Why::Leaving, ids(&["b", "c", "s"])));
        case.seal(0);
        assert!(idle(&case.plan()));
    }

    /// A leaving node is alive: its copy is read, and a group it is in can move.
    /// It is never given a place, and of the members it is the last to be handed a
    /// group.
    #[test]
    fn a_leaving_node_is_read_and_never_chosen() {
        let mut case = Case::sealed(2, &["a", "b", "s"], &[&["a", "b"]]);
        case.leaving.insert(id("s"));
        case.kill("b");
        assert!(held(&case.plan(), Hold::NoWriteQuorum));
        let mut three = Case::sealed(3, &["a", "l", "c"], &[&["a", "l", "c"]]);
        three.leaving.insert(id("l"));
        three.kill("a");
        let (_, why, set) = only(&three.plan());
        assert_eq!((why, set), (Why::HolderDead, ids(&["c", "l", "a"])));
    }

    /// With no node to take its place a leaver is dropped from a set of three, and
    /// stays in a pair: a set is not brought below two members. The pair's leaving
    /// holder hands the group over and stays as the follower, and the hold says
    /// that there is no spare.
    #[test]
    fn without_a_spare_a_leaver_is_dropped_only_down_to_two_and_the_write_floor() {
        let mut three = Case::sealed(3, &["l", "b", "c"], &[&["l", "b", "c"]]);
        three.leaving.insert(id("l"));
        let (_, why, set) = only(&three.plan());
        assert_eq!((why, set), (Why::Leaving, ids(&["b", "c"])));
        let mut pair = Case::sealed(2, &["l", "b"], &[&["l", "b"]]);
        pair.leaving.insert(id("l"));
        let (_, why, set) = only(&pair.go());
        assert_eq!((why, set), (Why::Leaving, ids(&["b", "l"])));
        pair.seal(0);
        assert!(held(&pair.plan(), Hold::NoSpare));
    }

    // ── The way to the wish ─────────────────────────────────────────────────

    /// Every ordered set of one to three nodes out of five, and every wish of one
    /// to three: the wish is reached in two changes at most, the holder after each
    /// change was a member before it, a node enters as a follower, and no change
    /// leaves the set as it was.
    #[test]
    fn the_wish_is_reached_in_two_changes_with_the_holder_always_a_member() {
        fn ordered(nodes: &[RaftNodeId], len: usize) -> Vec<Vec<RaftNodeId>> {
            if len == 0 {
                return vec![Vec::new()];
            }
            let mut sets = Vec::new();
            for rest in ordered(nodes, len - 1) {
                for node in nodes {
                    if !rest.contains(node) {
                        let mut set = rest.clone();
                        set.push(*node);
                        sets.push(set);
                    }
                }
            }
            sets
        }
        let nodes: Vec<RaftNodeId> = (1..=5).collect();
        let all: Vec<Vec<RaftNodeId>> = (1..=3).flat_map(|len| ordered(&nodes, len)).collect();
        assert_eq!(all.len(), 5 + 20 + 60);
        let at_wish = |set: &[RaftNodeId], wish: &[RaftNodeId]| {
            let (mut have, mut want) = (set.to_vec(), wish.to_vec());
            have.sort_unstable();
            want.sort_unstable();
            set[0] == wish[0] && have == want
        };
        let mut two = 0;
        for start in &all {
            for wish in &all {
                let mut set = start.clone();
                let mut changes = 0;
                while let Some(next) = toward(&set, wish) {
                    assert!(set.contains(&next[0]), "{set:?} -> {next:?} for {wish:?}");
                    assert_ne!(next, set);
                    let unique: BTreeSet<&RaftNodeId> = next.iter().collect();
                    assert_eq!(unique.len(), next.len(), "{set:?} -> {next:?}");
                    assert!(next.len() <= wish.len().max(set.len()).max(2));
                    set = next;
                    changes += 1;
                    assert!(changes <= 2, "{start:?} to {wish:?} takes more than two");
                }
                assert!(
                    at_wish(&set, wish),
                    "{start:?} to {wish:?} ended at {set:?}"
                );
                two += usize::from(changes == 2);
            }
        }
        // The two-change ways are drawn: a wished holder that is no member.
        assert!(two > 1000, "{two}");
    }

    // ── From the review of the rule ─────────────────────────────────────────

    /// A node of an older set that comes and goes is not one the change leans on:
    /// the present set and the new one are.
    #[test]
    fn a_node_of_an_older_set_that_comes_and_goes_holds_no_change_back() {
        let mut case = Case::sealed(2, &["a", "b", "c", "x"], &[&["a", "x"]]);
        case.place(0, &["a", "b"]);
        case.kill("a");
        case.changed.insert(id("x"), 0);
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::HolderDead, ids(&["b", "c"])));
        case.changed.insert(id("c"), 0);
        assert!(held(&case.plan(), Hold::Due(Why::HolderDead)));
    }

    /// Before the first seal the copies were filled while the lease stood at the
    /// epoch from before the arming, and stand from that epoch. The store reads
    /// that entry from them: its bound is the first agreed epoch. So a holder that
    /// cannot serve hands over to such a follower, and is not held for good.
    #[test]
    fn a_copy_from_the_epoch_before_the_arming_vouches_for_the_group() {
        let nodes = ["a", "b", "c"];
        let mut case = Case::armed(3, &nodes, &[&nodes]);
        let before = case.state.view(0).agreed.expect("an agreed group").chain[0].epoch;
        assert!(before < case.epoch(0));
        for name in ["b", "c"] {
            case.stamped(0, name, before, &nodes);
        }
        case.unfilled("a", PATIENCE_TICKS);
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::HolderLost, ids(&["b", "c", "a"])));
        // And a dead holder's group goes to the first of them, not past both.
        let mut dead = Case::armed(3, &nodes, &[&nodes]);
        dead.stamped(0, "b", before, &nodes);
        dead.stamped(0, "c", 0, &nodes);
        dead.kill("a");
        assert_eq!(only(&dead.plan()).2, ids(&["b", "c", "a"]));
    }

    /// A follower that joined since the oldest unsealed set does not hold that set,
    /// and vouches for the present epoch. A live holder that cannot serve hands
    /// over to it: the older set is read from the copies that hold it.
    #[test]
    fn a_holder_that_cannot_serve_hands_over_to_a_follower_that_joined_since() {
        let mut case = Case::sealed(2, &["a", "b", "c"], &[&["a", "b"]]);
        let joined_at = case.epoch(0);
        case.kill("b");
        assert_eq!(only(&case.go()).2, ids(&["a", "c"]));
        case.alive.insert(id("b"), node("b"));
        case.fed.insert(id("b"));
        case.copy(0, "b", 0);
        case.copy(0, "c", joined_at);
        case.unfilled("a", PATIENCE_TICKS);
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::HolderLost, ids(&["c", "b"])));
    }

    /// Unsealed sets that have stood for thirty ticks are said: the carry has not
    /// come. Where the holder follows the lease log it may only be slow. Where it
    /// does not, it is taken not to know of the group, and a follower that vouches
    /// takes it.
    #[test]
    fn unsealed_sets_that_stand_are_said_and_a_holder_that_cannot_know_hands_over() {
        let mut case = Case::sealed(2, &["a", "b", "c"], &[&["a", "b"]]);
        case.fed.remove(&id("b"));
        case.kill("a");
        // The only live member takes the group though it does not follow the log.
        assert_eq!(only(&case.go()).2, ids(&["b", "c"]));
        case.stood.insert(0, PATIENCE_TICKS - 1);
        assert!(idle(&case.plan()));
        case.stood.insert(0, PATIENCE_TICKS);
        // Nothing is known of the follower's copy: said, and no more.
        assert!(held(&case.plan(), Hold::CarryStuck));
        case.copy(0, "c", 0);
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::HolderLost, ids(&["c", "b"])));
        case.fed.insert(id("b"));
        assert!(held(&case.plan(), Hold::CarryStuck));
    }

    /// A group that serves is not handed, by a change that could wait, to a member
    /// that does not follow the lease log: that member would not learn of it, and
    /// the holder would learn that it holds the group no more.
    #[test]
    fn a_group_that_serves_is_not_handed_to_a_member_that_does_not_follow_the_log() {
        let mut case = Case::sealed(3, &["a", "b", "c"], &[&["a", "b", "c"]]);
        case.order = ids(&["b", "a", "c"]);
        case.fed.remove(&id("b"));
        assert!(idle(&case.plan()));
        case.fed.insert(id("b"));
        assert_eq!(only(&case.plan()).2, ids(&["b", "a", "c"]));
        // A pair's follower that lost its copy, with no spare: it takes the group
        // only where it follows the log.
        let mut pair = Case::sealed(2, &["a", "b"], &[&["a", "b"]]);
        pair.copy(0, "b", pair.epoch(0));
        pair.fed.remove(&id("b"));
        assert!(idle(&pair.plan()));
        pair.fed.insert(id("b"));
        assert_eq!(only(&pair.plan()).2, ids(&["b", "a"]));
    }

    /// At twelve unsealed sets a group that cannot write goes to another holder: a
    /// spare before a follower that does not follow the lease log. With no spare
    /// it stays where it is: too few members would be left to write under anyone.
    #[test]
    fn a_spare_takes_a_long_chain_before_a_follower_that_does_not_follow_the_log() {
        let nodes = ["a", "b", "c", "d", "e", "f"];
        let (one, other) = (["a", "b", "c", "d", "e"], ["a", "c", "b", "d", "e"]);
        let mut case = Case::sealed(5, &nodes, &[&one]);
        case.chain(0, SAME_HOLDER_STOP, &one, &other);
        for dead in ["c", "d", "e"] {
            case.kill(dead);
        }
        case.fed.remove(&id("b"));
        let (_, why, set) = only(&case.plan());
        assert_eq!(why, Why::ChainLong);
        assert_eq!(set[..3], ids(&["f", "a", "b"]));
        case.kill("f");
        assert!(held(&case.plan(), Hold::NoWriteQuorum));
    }

    /// A node that is leaving and cannot leave is said, whatever keeps it: the
    /// wished node cannot be named, or a member is dead and there is no spare.
    /// After thirty ticks the nodes that cannot be named are passed over, so a
    /// drain does not wait for good on a store that never gets its fences.
    #[test]
    fn a_leaver_that_cannot_leave_is_said_and_does_not_wait_for_good() {
        let mut case = Case::sealed(3, &["l", "b", "c", "s", "t"], &[&["l", "b", "c"]]);
        case.leaving.insert(id("l"));
        case.unfilled("s", 0);
        assert!(held(&case.plan(), Hold::NoSpare));
        case.stood.insert(0, PATIENCE_TICKS);
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::Leaving, ids(&["b", "c", "t"])));
        // A pair: the leaving holder hands over meanwhile, and stays the follower.
        let mut pair = Case::sealed(2, &["l", "b", "s"], &[&["l", "b"]]);
        pair.leaving.insert(id("l"));
        pair.unfilled("s", 0);
        assert!(held(&pair.plan(), Hold::NoSpare));
        pair.stood.insert(0, PATIENCE_TICKS);
        let (_, why, set) = only(&pair.plan());
        assert_eq!((why, set), (Why::Leaving, ids(&["b", "l"])));
        // A dead member and no spare.
        let mut short = Case::sealed(3, &["l", "b", "c"], &[&["l", "b", "c"]]);
        short.leaving.insert(id("l"));
        short.kill("c");
        assert!(held(&short.plan(), Hold::NoSpare));
    }

    /// A set narrower than the factor waits for the node the ring wishes for, and
    /// after thirty ticks takes the next that can be named.
    #[test]
    fn a_narrow_set_does_not_wait_for_good_on_a_node_that_cannot_be_named() {
        let mut case = Case::sealed(3, &["a", "b", "s", "t"], &[&["a", "b"]]);
        case.unfilled("s", 0);
        assert!(idle(&case.plan()));
        case.stood.insert(0, PATIENCE_TICKS);
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::Widen, ids(&["a", "b", "t"])));
        // A plain rebalance goes on waiting: the group is as wide as it should be.
        let mut full = Case::sealed(2, &["a", "b", "s", "t"], &[&["a", "b"]]);
        full.order = ids(&["a", "s", "t", "b"]);
        full.unfilled("s", 0);
        full.stood.insert(0, 5000);
        assert!(idle(&full.plan()));
    }

    /// The group of a holder the store holds off goes back to the set from before
    /// the arming under the member a dead holder's group would go to: not one
    /// whose store has no fences, and not a dead one. With nobody to take it, the
    /// hold says why.
    #[test]
    fn a_held_holders_group_goes_to_a_member_that_can_take_it() {
        let nodes = ["a", "b", "d", "c"];
        let held_by_c = || {
            let mut case = Case::armed(3, &nodes, &[&["a", "b", "d"]]);
            case.place(0, &["c", "b", "d"]);
            case.stood.insert(0, PATIENCE_TICKS);
            case
        };
        let mut case = held_by_c();
        case.unfilled("a", 0);
        let (_, why, set) = only(&case.plan());
        assert_eq!((why, set), (Why::HolderHeld, ids(&["b", "a", "d"])));
        case.unfilled("b", 0);
        case.unfilled("d", 0);
        assert!(held(&case.plan(), Hold::NotFilled));
        let mut dead = held_by_c();
        dead.kill("a");
        assert_eq!(only(&dead.plan()).2, ids(&["b", "a", "d"]));
        for name in ["b", "d"] {
            dead.kill(name);
        }
        assert!(matches!(dead.plan().holds.get(&0), Some(Hold::Unread(_))));
    }

    /// With no live member the group is held for the epoch nobody can read: the
    /// present one where its set is dead, though an older set's members live.
    #[test]
    fn a_group_with_no_live_member_is_held_for_the_epoch_nobody_can_read() {
        let mut case = Case::sealed(2, &["a", "b", "c", "d"], &[&["a", "b"]]);
        case.place(0, &["c", "d"]);
        let present = case.epoch(0);
        case.kill("c");
        case.kill("d");
        assert!(held(&case.plan(), Hold::Unread(present)));
    }

    /// Enough members live, and too few of their stores have their fences: one
    /// follower is dead and the other's store has just lost its fences. The group
    /// cannot write, and that is said while it is waited for.
    #[test]
    fn a_dead_follower_beside_a_store_without_fences_is_a_group_that_cannot_write() {
        let mut case = Case::sealed(3, &["a", "b", "c"], &[&["a", "b", "c"]]);
        case.kill("b");
        case.unfilled("c", 0);
        assert!(held(&case.plan(), Hold::NotFilled));
    }

    /// The write quorum of a new set is counted over the members that can take a
    /// write. A store that stays without its fences is alive and does not count.
    #[test]
    fn a_store_without_fences_is_no_part_of_a_new_sets_write_quorum() {
        let nodes = ["a", "b", "c", "d", "e", "f"];
        let mut case = Case::sealed(5, &nodes, &[&["a", "b", "c", "d", "e"]]);
        case.kill("d");
        case.kill("e");
        case.unfilled("b", PATIENCE_TICKS);
        case.unfilled("c", PATIENCE_TICKS);
        // The one spare gives two members that take writes, of five.
        assert!(held(&case.plan(), Hold::NoWriteQuorum));
    }

    /// A leader that has heard nothing of a member's store moves nothing by its own
    /// wish: a new epoch minted before the store's fences came would have to be
    /// minted again.
    #[test]
    fn a_move_waits_until_every_members_store_is_known() {
        let mut case = Case::sealed(2, &["a", "b", "c"], &[&["a", "b"]]);
        case.order = ids(&["a", "c", "b"]);
        case.facts.forget(id("b"));
        assert!(idle(&case.plan()));
        case.facts.learn_filled(id("b"), true);
        assert_eq!(only(&case.plan()).2, ids(&["a", "c"]));
    }

    /// Thirty-two groups are opened for repairs, and no more; a dead member of a
    /// group that writes is a repair as a lost copy is.
    #[test]
    fn thirty_two_groups_are_open_for_repairs() {
        let sets: Vec<&[&str]> = vec![&["a", "b", "c"]; 40];
        let mut case = Case::sealed(3, &["a", "b", "c", "d"], &sets);
        case.order = ids(&["a", "b", "c", "d"]);
        for index in 0..40 {
            case.copy(index, "c", case.epoch(index));
        }
        let plan = case.go();
        assert_eq!(plan.moves.len(), OPEN_REPAIRS_MAX);
        assert!(plan.moves.iter().all(|(_, why)| *why == Why::MemberLost));
        assert!(idle(&case.plan()));
        // A dead member, with sixteen groups open by wish.
        let mut dead = Case::sealed(
            3,
            &["a", "b", "c", "d"],
            &vec![&["a", "b", "c"] as &[&str]; 20],
        );
        dead.order = ids(&["a", "b", "d", "c"]);
        assert_eq!(dead.go().moves.len(), OPEN_CHAINS_MAX);
        dead.kill("c");
        let plan = dead.plan();
        assert_eq!(
            plan.moves,
            [
                (16, Why::MemberDead),
                (17, Why::MemberDead),
                (18, Why::MemberDead),
                (19, Why::MemberDead)
            ]
        );
    }

    /// Where not every change that can wait finds room, repairs go before wishes,
    /// whatever their group numbers.
    #[test]
    fn repairs_go_before_wishes_when_room_is_short() {
        let sets: Vec<&[&str]> = vec![&["a", "b", "c"]; 20];
        let mut case = Case::sealed(3, &["a", "b", "c", "d"], &sets);
        case.order = ids(&["a", "b", "d", "c"]);
        case.copy(19, "c", case.epoch(19));
        let plan = case.plan();
        let mut wanted: Vec<(GroupId, Why)> =
            (0..15).map(|index| (index, Why::Rebalance)).collect();
        wanted.push((19, Why::MemberLost));
        assert_eq!(plan.moves, wanted);
    }

    // ── The request ─────────────────────────────────────────────────────────

    /// A node the leader uses under an id that is not its name's cannot be named in
    /// a request. The change that needs it is left out and said, and the change of
    /// another group goes.
    #[test]
    fn a_change_with_a_node_that_cannot_be_named_is_left_out_and_said() {
        let sets: [&[&str]; 2] = [&["a", "b"], &["d", "e"]];
        let mut case = Case::sealed(2, &["a", "b", "c", "d", "e", "f"], &sets);
        case.alive.insert(id("c"), node("not-c"));
        case.kill("b");
        case.kill("e");
        case.orders.insert(0, ids(&["c"]));
        case.orders.insert(1, ids(&["f"]));
        let plan = case.plan();
        assert_eq!(plan.refused, [(Some(0), Refusal::Unnamed(id("c")))]);
        assert_eq!(plan.moves, [(1, Why::MemberDead)]);
        let Some(LeaseRequest::Place { names, changes }) = &plan.next else {
            panic!("no set change planned: {plan:?}");
        };
        assert_eq!(changes.len(), 1);
        assert_eq!(*names, pairs(&["d", "f"]));
        assert_eq!(
            case.state.refusal(&plan.next.clone().expect("a request")),
            None
        );
    }

    /// The state holds as many names as it takes. A change that needs one more is
    /// refused by the state, left out and said, and a change that needs none goes.
    #[test]
    fn a_change_that_needs_a_name_too_many_is_left_out_and_said() {
        let names: Vec<String> = (0..crate::lease_raft::NAMES_MAX)
            .map(|index| format!("n{index}"))
            .collect();
        let nodes: Vec<&str> = names.iter().map(String::as_str).chain(["z"]).collect();
        let sets: Vec<&[&str]> = nodes[..names.len()].chunks(4).collect();
        assert_eq!(sets.len(), 256);
        let mut case = Case::sealed(4, &nodes, &sets);
        assert_eq!(case.state.names().count(), crate::lease_raft::NAMES_MAX);
        // Group 0 loses a member, and the only spare is a node the state does not
        // name yet. Group 1 is wished under another of its own members.
        case.kill("n1");
        case.orders.insert(0, ids(&["z"]));
        case.orders.insert(1, ids(&["n5", "n4", "n6", "n7"]));
        for (index, set) in sets.iter().enumerate().skip(2) {
            case.orders.insert(group(index), ids(set));
        }
        let plan = case.plan();
        assert_eq!(plan.refused, [(Some(0), Refusal::NamesFull)]);
        assert_eq!(plan.moves, [(1, Why::Rebalance)]);
        assert_eq!(case.state.refusal(&plan.next.expect("a request")), None);
    }

    /// A set change over every group at seven members is a small entry of the
    /// lease log: under a hundredth of what the mesh carries in one request. With
    /// as many names as the state takes, each as long as a name may be, it stays
    /// under a quarter.
    #[test]
    fn a_place_over_every_group_at_seven_members_stays_a_hundredth_of_the_mesh_limit() {
        let nodes = ["a", "b", "c", "d", "e", "f", "g"];
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::SetReplicas { r: 7 });
        let arm = LeaseRequest::Arm {
            at: state.high_epoch(),
            names: Vec::new(),
            sets: Vec::new(),
        };
        state.apply(&arm);
        let case = Case::over(state, &nodes, 256);
        let plan = case.plan();
        let Some(LeaseRequest::Place { changes, .. }) = &plan.next else {
            panic!("no first sets: {plan:?}");
        };
        assert_eq!(changes.len(), 256);
        assert!(changes.iter().all(|change| change.set.len() == 7));
        let request = plan.next.expect("a request");
        let bytes = postcard::to_allocvec(&request).expect("encodes").len();
        assert!(bytes < crate::raft_mesh::MAX_RAFT_RPC / 100, "{bytes}");
        let LeaseRequest::Place { changes, .. } = request else {
            unreachable!()
        };
        let names: Vec<(RaftNodeId, String)> = (0..crate::lease_raft::NAMES_MAX as u64)
            .map(|index| (index, "n".repeat(crate::lease_raft::NAME_MAX_BYTES)))
            .collect();
        let widest = LeaseRequest::Place { names, changes };
        let bytes = postcard::to_allocvec(&widest).expect("encodes").len();
        assert!(bytes < crate::raft_mesh::MAX_RAFT_RPC / 4, "{bytes}");
    }
}
