//! The lease leader's planner (ADR 0094 D3): what it looks at, who may be named, and
//! its rule.
//!
//! Under agreed sets a group moves by a set change, and only the lease leader
//! proposes one. This module is the pure part of that: given what the leader sees,
//! what it may propose. Here is what the leader looks at: which nodes it may use at
//! all, who may newly enter a set, the names a request has to carry, and what is
//! known of a copy. The rule that makes the one next request of these is in
//! [`rule`], what is read for it in [`reads`], and the task that reads, plans and
//! proposes in [`run`]. No broker starts that task yet.
//!
//! The planner never decides safety. A set change it gets wrong is stopped by the
//! store, which fences and reads the earlier sets before it serves (D4). What these
//! rules keep the leader from is a change that cannot work: one whose new holder the
//! store would refuse after it had fenced the copies it reached.

use crate::cluster_log::CopyFacts;
use crate::cluster_store::Said;
use crate::custody;
use crate::lease::Epoch;
use crate::lease_raft::{Counted, GroupId, LeaseMap, RaftNodeId, SetChange, NAME_MAX_BYTES};
use crate::node_registry::{named, raft_id};
use crate::NodeId;
use std::collections::{BTreeMap, BTreeSet};

pub mod arm;
pub mod reads;
pub mod rule;
pub mod run;
#[cfg(test)]
mod world;

/// What the leader has learned of the members' copies: what each copy of a group
/// said it is, and whether a node's store has its fences, which is one fact for all
/// of its groups.
///
/// Nothing here grows old by itself. A copy's start only rises, so a copy that
/// vouched for an epoch goes on vouching for it, unless its store was lost; and a
/// store that was lost says so with its next answer, which is the reader's to bring.
/// Until that answer comes, what a node said before stands, and [`nameable`] goes by
/// it. So whoever keeps these has to [`forget`](Self::forget) a node whenever its
/// link drops or it starts again: a store can only be lost across one of those. The
/// store refuses what such a node cannot take either way; the rule keeps the leader
/// from a change that cannot work.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Facts {
    copies: BTreeMap<(GroupId, RaftNodeId), CopyFacts>,
    filled: BTreeMap<RaftNodeId, bool>,
}

impl Facts {
    /// What `node`'s copy of `group` said it is. With it, whether the node's store
    /// is filled.
    pub fn learn(&mut self, group: GroupId, node: RaftNodeId, facts: CopyFacts) {
        self.learn_filled(node, facts.filled);
        self.copies.insert((group, node), facts);
    }

    /// Whether `node`'s store has its fences, learned without a copy's facts.
    ///
    /// A store that has them now stands from the epochs its groups have now. What
    /// its copies said while it had none says nothing of them any more, and is
    /// forgotten: until they are asked again nothing is known of them, which is
    /// not the same as a copy that takes nothing.
    pub fn learn_filled(&mut self, node: RaftNodeId, filled: bool) {
        self.filled.insert(node, filled);
        if filled {
            (self.copies).retain(|(_, of), facts| *of != node || facts.filled);
        }
    }

    /// Forget everything about `node`: it left, or its link dropped and what it
    /// said may no longer hold.
    pub fn forget(&mut self, node: RaftNodeId) {
        self.filled.remove(&node);
        self.copies.retain(|(_, of), _| *of != node);
    }

    /// What `node`'s copy of `group` last said it is.
    #[must_use]
    pub fn copy(&self, group: GroupId, node: RaftNodeId) -> Option<&CopyFacts> {
        self.copies.get(&(group, node))
    }

    /// Whether `node`'s store has its fences, if that is known.
    #[must_use]
    pub fn filled(&self, node: RaftNodeId) -> Option<bool> {
        self.filled.get(&node).copied()
    }
}

/// What is known of one copy, for the epochs from some epoch on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Standing {
    /// It said what it is, and it vouches.
    Vouches,
    /// It said what it is, and it does not vouch: it stands from too late an epoch.
    DoesNot,
    /// Its store has no fences: it takes nothing and answers no fence.
    Unfilled,
    /// Nothing is known of it. That is not a copy that does not vouch.
    Unknown,
}

/// What the planner looks at.
#[derive(Debug, Clone, Copy)]
pub struct Look<'a> {
    /// The lease state as the leader has applied it.
    pub state: &'a LeaseMap,
    /// The nodes the leader may use, by their id in the lease group
    /// ([`live_nodes`]).
    pub alive: &'a BTreeMap<RaftNodeId, NodeId>,
    /// The nodes that follow the leader's lease log
    /// ([`RaftView::fed`](crate::lease_membership::RaftView::fed)): a node that does
    /// not would not learn that a set names it.
    pub fed: &'a BTreeSet<RaftNodeId>,
    /// What is known of the copies.
    pub facts: &'a Facts,
    /// The nodes that are leaving the cluster: none enters a set.
    pub leaving: &'a BTreeSet<RaftNodeId>,
}

/// The nodes of `members` the leader may use, by their id in the lease group, and
/// those it may not.
///
/// A node is known to the lease group by an id, which is the hash of its name, and
/// the lease state keeps a name beside every id it mentions. A node may not be used
/// when its name is empty or longer than the state takes, when the state holds its
/// id under another name, or when another member has the same id: then none of
/// them may, whichever of them the state names, since a set that names the id would
/// name them all. Each node that may not be used is given back once, in the order
/// of the names, and the caller says so once for each.
#[must_use]
pub fn live_nodes(
    members: &[NodeId],
    state: &LeaseMap,
) -> (BTreeMap<RaftNodeId, NodeId>, Vec<NodeId>) {
    live_nodes_by(members, state, raft_id)
}

/// [`live_nodes`] with the id of a node given by `id_of`: two names with one id
/// cannot be written down for a test otherwise.
fn live_nodes_by(
    members: &[NodeId],
    state: &LeaseMap,
    id_of: impl Fn(&NodeId) -> RaftNodeId,
) -> (BTreeMap<RaftNodeId, NodeId>, Vec<NodeId>) {
    // The members of each id first: what the state calls an id does not make one of
    // two nodes that share it usable.
    let mut by_id: BTreeMap<RaftNodeId, BTreeSet<&NodeId>> = BTreeMap::new();
    for node in members {
        by_id.entry(id_of(node)).or_default().insert(node);
    }
    let mut usable: BTreeMap<RaftNodeId, NodeId> = BTreeMap::new();
    let mut rejected: Vec<NodeId> = Vec::new();
    for (id, nodes) in by_id {
        let alone = (nodes.len() == 1).then(|| nodes.first().copied()).flatten();
        let takes = |node: &NodeId| {
            let well_formed = (1..=NAME_MAX_BYTES).contains(&node.0.len());
            let renamed = state.name_of(id).is_some_and(|name| name != node.0);
            well_formed && !renamed
        };
        match alone.filter(|node| takes(node)) {
            Some(node) => {
                usable.insert(id, node.clone());
            }
            None => rejected.extend(nodes.into_iter().cloned()),
        }
    }
    rejected.sort();
    (usable, rejected)
}

/// Whether `node` may newly enter a set of `group`. It is asked of every node a
/// change would bring in; a member of the present set may stay whatever this says.
///
/// The node is one the leader may use, it follows the lease log, its store is known
/// to have its fences, and it is not leaving. And while the group's chain holds the
/// entry from before the arming, the node is a member of that entry's set: a node
/// outside it can hold rows from an earlier time that nothing has emptied yet, and
/// would refuse every write until the group's first seal, so a set that leaned on it
/// would hold the group for good.
#[must_use]
pub fn nameable(look: &Look<'_>, group: GroupId, node: RaftNodeId) -> bool {
    let usable = look.alive.contains_key(&node) && look.fed.contains(&node);
    let filled = look.facts.filled(node) == Some(true);
    let before = (look.state.view(group).agreed).is_none_or(|agreed| {
        (agreed.chain.iter())
            .filter(|link| link.counted == Counted::Legacy)
            .all(|link| link.set.contains(&node))
    });
    usable && filled && !look.leaving.contains(&node) && before
}

/// What [`names_for`] gives.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Named {
    /// The names the request carries: one for every member of a change it carries.
    pub names: Vec<(RaftNodeId, String)>,
    /// The changes it can carry.
    pub changes: Vec<SetChange>,
    /// The groups whose change was left out, each with the first member that has no
    /// name.
    pub unnamed: Vec<(GroupId, RaftNodeId)>,
}

/// The names a request with `changes` has to carry, and the changes it can carry:
/// for every member of a change its name, the one the state holds for it or else
/// the one of the node the leader uses under that id. A change with a member that
/// has no name, or whose name is not that of its id, is left out, and so are the
/// names only it would have needed.
#[must_use]
pub fn names_for(look: &Look<'_>, changes: Vec<SetChange>) -> Named {
    let name_of = |id: RaftNodeId| -> Option<String> {
        let name =
            (look.state.name_of(id)).or_else(|| look.alive.get(&id).map(|node| node.0.as_str()))?;
        named(id, name).map(|node| node.0)
    };
    let mut names: BTreeMap<RaftNodeId, String> = BTreeMap::new();
    let mut out = Named::default();
    for change in changes {
        let found: Result<Vec<(RaftNodeId, String)>, RaftNodeId> = (change.set.iter())
            .map(|id| name_of(*id).map(|name| (*id, name)).ok_or(*id))
            .collect();
        match found {
            Ok(found) => {
                names.extend(found);
                out.changes.push(change);
            }
            Err(id) => out.unnamed.push((change.group, id)),
        }
    }
    out.names = names.into_iter().collect();
    out
}

/// What is known of `node`'s copy of `group`, for the epochs from `below` on. It is
/// what the copy said, whoever may use the node now: whether the node is there to
/// be read is [`says`]' to tell.
#[must_use]
pub fn standing(look: &Look<'_>, group: GroupId, node: RaftNodeId, below: Epoch) -> Standing {
    if look.facts.filled(node) == Some(false) {
        return Standing::Unfilled;
    }
    match look.facts.copy(group, node) {
        None => Standing::Unknown,
        Some(facts) if !facts.filled => Standing::Unfilled,
        Some(facts) if custody::vouches_for(facts, below) => Standing::Vouches,
        Some(_) => Standing::DoesNot,
    }
}

/// What the planner tells the store's read rule
/// ([`first_unread`](crate::cluster_store::first_unread)) of each member's copy of
/// `group`: a node the leader may not use is not there; one that is there says what
/// its copy said, or nothing where it has not been heard. A store known to have no
/// fences is told as such, whatever its copy said before.
pub fn says<'a>(look: &'a Look<'a>, group: GroupId) -> impl Fn(&NodeId) -> Said + 'a {
    move |node| {
        let id = raft_id(node);
        if look.alive.get(&id) != Some(node) {
            return Said::Silent;
        }
        let filled = look.facts.filled(id);
        match look.facts.copy(group, id) {
            Some(facts) => Said::Facts(CopyFacts {
                filled: facts.filled && filled != Some(false),
                ..facts.clone()
            }),
            None if filled == Some(false) => Said::Facts(CopyFacts {
                filled: false,
                start: 0,
                stamp: BTreeSet::new(),
            }),
            None => Said::Unknown,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{live_nodes, live_nodes_by, nameable, names_for, says, standing};
    use super::{Facts, Look, Standing};
    use crate::cluster_log::CopyFacts;
    use crate::cluster_store::{first_unread, Said};
    use crate::lease::Epoch;
    use crate::lease_raft::{
        GroupId, LeaseMap, LeaseRequest, RaftNodeId, SetChange, NAME_MAX_BYTES,
    };
    use crate::node_registry::raft_id;
    use crate::NodeId;
    use std::collections::{BTreeMap, BTreeSet};

    const GROUP: GroupId = 7;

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
        (names.iter().map(|name| (id(name), (*name).to_owned()))).collect()
    }

    /// A state in which `a` held [`GROUP`] over [a, b] before the arming, armed: the
    /// group's chain holds the entry from before the arming.
    fn armed() -> LeaseMap {
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::SetReplicas { r: 2 });
        state.apply(&LeaseRequest::Assign {
            group: GROUP,
            node: id("a"),
        });
        state.apply(&LeaseRequest::Arm {
            at: state.high_epoch(),
            names: pairs(&["a", "b"]),
            sets: vec![(GROUP, ids(&["a", "b"]))],
        });
        assert!(state.is_armed() && state.chain_len(GROUP) == 1);
        state
    }

    /// A filled copy that stands from `start`.
    fn copy(start: Epoch) -> CopyFacts {
        CopyFacts {
            filled: true,
            start,
            stamp: BTreeSet::new(),
        }
    }

    /// What a test's look is made of: every named node is usable, follows the log and
    /// has a filled store, and none is leaving.
    struct Seen {
        state: LeaseMap,
        alive: BTreeMap<RaftNodeId, NodeId>,
        fed: BTreeSet<RaftNodeId>,
        facts: Facts,
        leaving: BTreeSet<RaftNodeId>,
    }

    impl Seen {
        fn of(state: LeaseMap, names: &[&str]) -> Self {
            let mut facts = Facts::default();
            for name in names {
                facts.learn_filled(id(name), true);
            }
            Self {
                state,
                alive: (names.iter().map(|name| (id(name), node(name)))).collect(),
                fed: ids(names).into_iter().collect(),
                facts,
                leaving: BTreeSet::new(),
            }
        }

        fn look(&self) -> Look<'_> {
            Look {
                state: &self.state,
                alive: &self.alive,
                fed: &self.fed,
                facts: &self.facts,
                leaving: &self.leaving,
            }
        }
    }

    /// Two members with one id are both left out: a set that named the id would
    /// name both. A third node is used as ever, and a node listed twice is one node.
    #[test]
    fn a_node_whose_id_another_node_has_is_left_out_with_its_twin() {
        let members = [
            node("x"),
            node("twin-1"),
            node("x"),
            node("twin-2"),
            node("twin-3"),
        ];
        let id_of = |node: &NodeId| if node.0.starts_with("twin") { 99 } else { 1 };
        let (usable, rejected) = live_nodes_by(&members, &LeaseMap::new(), id_of);
        assert_eq!(usable, BTreeMap::from([(1, node("x"))]));
        assert_eq!(rejected, [node("twin-1"), node("twin-2"), node("twin-3")]);
    }

    /// Two members with one id are both left out also where the state names the id
    /// as one of them: the state's name does not make that one usable, since a set
    /// that named the id would still reach both. A node that is listed twice is
    /// given back once.
    #[test]
    fn a_twin_the_state_names_is_left_out_with_the_other() {
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::SetReplicas { r: 2 });
        state.apply(&LeaseRequest::Assign {
            group: GROUP,
            node: 99,
        });
        state.apply(&LeaseRequest::Arm {
            at: state.high_epoch(),
            names: vec![(99, "twin-1".to_owned())],
            sets: vec![(GROUP, vec![99])],
        });
        assert_eq!(state.name_of(99), Some("twin-1"));
        let members = [node("twin-2"), node("twin-1"), node("x"), node("twin-2")];
        let id_of = |node: &NodeId| if node.0.starts_with("twin") { 99 } else { 1 };
        let (usable, rejected) = live_nodes_by(&members, &state, id_of);
        assert_eq!(usable, BTreeMap::from([(1, node("x"))]));
        assert_eq!(rejected, [node("twin-1"), node("twin-2")]);
    }

    /// A store that got its fences: what its copies said while it had none is
    /// forgotten, for every group, and its copies are ones nobody has heard of
    /// until they are asked again. What a copy said with the fences stays.
    #[test]
    fn a_store_that_got_its_fences_forgets_what_its_copies_said_without_them() {
        let mut seen = Seen::of(armed(), &["a", "b"]);
        let without = CopyFacts {
            filled: false,
            ..copy(0)
        };
        seen.facts.learn(GROUP, id("a"), without.clone());
        seen.facts.learn(GROUP + 1, id("a"), without.clone());
        seen.facts.learn(GROUP, id("b"), without.clone());
        assert_eq!(
            standing(&seen.look(), GROUP, id("a"), 9),
            Standing::Unfilled
        );
        seen.facts.learn_filled(id("a"), true);
        assert_eq!(seen.facts.copy(GROUP, id("a")), None);
        assert_eq!(seen.facts.copy(GROUP + 1, id("a")), None);
        assert_eq!(standing(&seen.look(), GROUP, id("a"), 9), Standing::Unknown);
        // Another store's copies are as they were said.
        assert_eq!(seen.facts.copy(GROUP, id("b")), Some(&without));
        // What a copy said with the fences stays when the store is heard to have
        // them once more.
        seen.facts.learn(GROUP, id("a"), copy(5));
        seen.facts.learn_filled(id("a"), true);
        assert_eq!(seen.facts.copy(GROUP, id("a")), Some(&copy(5)));
        // The same by a copy's own answer for one group: the other is forgotten.
        seen.facts.learn_filled(id("a"), false);
        seen.facts.learn(GROUP + 1, id("a"), without);
        seen.facts.learn(GROUP, id("a"), copy(6));
        assert_eq!(seen.facts.copy(GROUP + 1, id("a")), None);
        assert_eq!(seen.facts.copy(GROUP, id("a")), Some(&copy(6)));
    }

    /// A node whose id the state holds under another name is left out: the state
    /// would go on sending what is meant for it to that other name.
    #[test]
    fn a_node_the_state_names_differently_is_left_out() {
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::SetReplicas { r: 2 });
        state.apply(&LeaseRequest::Assign {
            group: GROUP,
            node: id("x"),
        });
        // The state stores a pair as it is given: it keeps this id under a name
        // that is not the id's.
        state.apply(&LeaseRequest::Arm {
            at: state.high_epoch(),
            names: vec![(id("x"), "another".to_owned()), (id("y"), "y".to_owned())],
            sets: vec![(GROUP, ids(&["x", "y"]))],
        });
        assert_eq!(state.name_of(id("x")), Some("another"));
        let (usable, rejected) = live_nodes(&[node("x"), node("y"), node("z")], &state);
        assert_eq!(
            usable,
            BTreeMap::from([(id("y"), node("y")), (id("z"), node("z"))])
        );
        assert_eq!(rejected, [node("x")]);
    }

    /// A name the state does not take, empty or too long, is left out.
    #[test]
    fn a_name_the_state_does_not_take_is_left_out() {
        let longest = "n".repeat(NAME_MAX_BYTES);
        let too_long = "n".repeat(NAME_MAX_BYTES + 1);
        let members = [node(""), node(&longest), node(&too_long)];
        let (usable, rejected) = live_nodes(&members, &LeaseMap::new());
        assert_eq!(usable, BTreeMap::from([(id(&longest), node(&longest))]));
        assert_eq!(rejected, [node(""), node(&too_long)]);
    }

    /// A node whose store has no fences, or of which that is not known, enters no
    /// set: a store behind its barrier takes nothing.
    #[test]
    fn a_node_behind_its_barrier_is_not_nameable() {
        let mut seen = Seen::of(LeaseMap::new(), &["a", "b", "c"]);
        assert!(nameable(&seen.look(), GROUP, id("b")));
        seen.facts.learn_filled(id("b"), false);
        assert!(!nameable(&seen.look(), GROUP, id("b")));
        // A copy's facts say it as well.
        seen.facts.learn(
            3,
            id("c"),
            CopyFacts {
                filled: false,
                ..copy(0)
            },
        );
        assert!(!nameable(&seen.look(), GROUP, id("c")));
    }

    /// Nothing known of a node's store is not a store that is filled.
    #[test]
    fn a_node_nobody_heard_from_is_not_nameable() {
        let mut seen = Seen::of(LeaseMap::new(), &["a", "b"]);
        seen.facts.forget(id("b"));
        assert!(!nameable(&seen.look(), GROUP, id("b")));
        assert!(nameable(&seen.look(), GROUP, id("a")));
    }

    /// A node that does not follow the lease log, or that the leader may not use,
    /// enters no set: it would not learn that a set names it.
    #[test]
    fn a_node_outside_the_lease_group_is_not_nameable() {
        let mut seen = Seen::of(LeaseMap::new(), &["a", "b", "c"]);
        seen.fed.remove(&id("b"));
        seen.alive.remove(&id("c"));
        assert!(!nameable(&seen.look(), GROUP, id("b")));
        assert!(!nameable(&seen.look(), GROUP, id("c")));
        assert!(nameable(&seen.look(), GROUP, id("a")));
    }

    /// A node that is leaving enters no set.
    #[test]
    fn a_leaving_node_is_not_nameable() {
        let mut seen = Seen::of(LeaseMap::new(), &["a", "b"]);
        seen.leaving.insert(id("b"));
        assert!(!nameable(&seen.look(), GROUP, id("b")));
        assert!(nameable(&seen.look(), GROUP, id("a")));
    }

    /// While a group's chain holds the entry from before the arming, only that
    /// entry's members enter its sets. Another group, and the same group once that
    /// entry is sealed off, take any node.
    #[test]
    fn before_the_first_seal_only_the_set_from_before_the_arming_is_nameable() {
        let mut seen = Seen::of(armed(), &["a", "b", "c"]);
        assert!(nameable(&seen.look(), GROUP, id("b")));
        assert!(!nameable(&seen.look(), GROUP, id("c")));
        assert!(
            nameable(&seen.look(), GROUP + 1, id("c")),
            "a group without a lease"
        );
        let present = seen.state.get(GROUP).expect("a lease").epoch;
        seen.state.apply(&LeaseRequest::Seal {
            seals: vec![(GROUP, present)],
        });
        assert_eq!(seen.state.chain_len(GROUP), 0);
        assert!(nameable(&seen.look(), GROUP, id("c")));
    }

    /// A copy nothing is known of is unknown, which is not a copy that does not
    /// vouch; and a store known to have no fences is unfilled whatever its copy said.
    #[test]
    fn a_member_without_facts_is_unknown_and_not_without_a_copy() {
        let mut seen = Seen::of(LeaseMap::new(), &["a", "b"]);
        assert_eq!(standing(&seen.look(), GROUP, id("a"), 5), Standing::Unknown);
        seen.facts.learn(GROUP, id("a"), copy(4));
        assert_eq!(standing(&seen.look(), GROUP, id("a"), 5), Standing::Vouches);
        assert_eq!(standing(&seen.look(), GROUP, id("a"), 4), Standing::DoesNot);
        assert_eq!(
            standing(&seen.look(), GROUP + 1, id("a"), 5),
            Standing::Unknown
        );
        seen.facts.learn_filled(id("a"), false);
        assert_eq!(
            standing(&seen.look(), GROUP, id("a"), 5),
            Standing::Unfilled
        );
        seen.facts.learn(
            GROUP,
            id("b"),
            CopyFacts {
                filled: false,
                ..copy(0)
            },
        );
        assert_eq!(
            standing(&seen.look(), GROUP, id("b"), 5),
            Standing::Unfilled
        );
        // The store is heard to have its fences since: what its copy said was said
        // without them, and the copy is unknown until it is read again.
        seen.facts.learn_filled(id("b"), true);
        assert_eq!(standing(&seen.look(), GROUP, id("b"), 5), Standing::Unknown);
    }

    /// A request carries the names of the members of its changes and no other: the
    /// state's own name for a node it names already, the node's name otherwise. A
    /// change with a member that has no name, or a name that is not its id's, is
    /// left out with the names only it needed.
    #[test]
    fn the_names_are_those_of_the_changes_and_no_other() {
        let mut seen = Seen::of(armed(), &["a", "b", "c", "d"]);
        // A node the leader uses under an id that is not its name's.
        seen.alive.insert(1, node("not-one"));
        let change = |group: GroupId, set: Vec<RaftNodeId>| SetChange {
            group,
            expect: 0,
            set,
        };
        let changes = vec![
            change(1, ids(&["a", "c"])),
            change(2, vec![id("b"), id("gone")]),
            change(3, vec![id("d"), 1]),
            change(4, ids(&["c", "b"])),
        ];
        let named = names_for(&seen.look(), changes);
        let groups: Vec<GroupId> = named.changes.iter().map(|change| change.group).collect();
        assert_eq!(groups, [1, 4]);
        let mut wanted = pairs(&["a", "b", "c"]);
        wanted.sort();
        assert_eq!(named.names, wanted);
        assert_eq!(named.unnamed, [(2, id("gone")), (3, 1)]);
    }

    /// The state's own name for an id goes before the name of the node the leader
    /// uses under it. Where the two differ the pair is not one the id stands for, and
    /// the change is left out: the state would go on addressing the other name.
    #[test]
    fn a_change_with_a_member_the_state_names_differently_is_left_out() {
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::SetReplicas { r: 2 });
        state.apply(&LeaseRequest::Assign {
            group: GROUP,
            node: id("x"),
        });
        state.apply(&LeaseRequest::Arm {
            at: state.high_epoch(),
            names: vec![(id("x"), "another".to_owned()), (id("y"), "y".to_owned())],
            sets: vec![(GROUP, ids(&["x", "y"]))],
        });
        let seen = Seen::of(state, &["x", "y", "z"]);
        let change = |group: GroupId, set: Vec<RaftNodeId>| SetChange {
            group,
            expect: 0,
            set,
        };
        let changes = vec![change(1, ids(&["x", "z"])), change(2, ids(&["y", "z"]))];
        let named = names_for(&seen.look(), changes);
        assert_eq!(named.changes.len(), 1);
        assert_eq!(named.changes[0].group, 2);
        let mut wanted = pairs(&["y", "z"]);
        wanted.sort();
        assert_eq!(named.names, wanted);
        assert_eq!(named.unnamed, [(1, id("x"))]);
    }

    /// What the read rule is told of each member: a node the leader may not use is
    /// not there, one it has not heard of is unknown, and a store known to have no
    /// fences does not answer whatever its copy said before.
    #[test]
    fn what_is_known_of_a_copy_is_what_the_read_rule_is_told() {
        let mut seen = Seen::of(armed(), &["a", "b"]);
        seen.facts.learn(GROUP, id("a"), copy(0));
        {
            let look = seen.look();
            let told = says(&look, GROUP);
            assert_eq!(told(&node("a")), Said::Facts(copy(0)));
            assert_eq!(told(&node("b")), Said::Unknown);
            assert_eq!(told(&node("c")), Said::Silent);
        }
        seen.facts.learn_filled(id("a"), false);
        seen.facts.learn_filled(id("b"), false);
        let look = seen.look();
        let told = says(&look, GROUP);
        let barred = CopyFacts {
            filled: false,
            ..copy(0)
        };
        assert_eq!(told(&node("a")), Said::Facts(barred.clone()));
        assert_eq!(told(&node("b")), Said::Facts(barred));
        // And the rule reads it so: with both stores behind their barriers the
        // group's present epoch cannot be read.
        let view = look.state.view(GROUP);
        let present = view.lease.expect("a lease").epoch;
        let oldest = view.agreed.as_ref().map(|agreed| agreed.chain[0].epoch);
        assert!(oldest.is_some_and(|epoch| epoch < present));
        assert_eq!(first_unread(&view, &told), oldest);
    }
}
