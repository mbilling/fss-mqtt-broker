//! The arming and the disarming, as requests (ADR 0094 D7; the choices of task T9,
//! 7).
//!
//! Nothing in a broker calls these. The trigger, the checks over the wire, the
//! proposing and the way back are the gate's task (T11). What is here is the pure
//! part: from a lease state and the sets the unarmed rules form, the request that
//! arms the state, and the one that puts it back as it was.
//!
//! The way back in full is: let the planner move until [`disarm_request`] builds,
//! make it stand still ([`Mode::Still`](super::rule::Mode::Still)), ask again, and
//! propose. The set the ring wishes for under agreed sets is the set the unarmed
//! rules form with the ring's owner as holder, so the planner's own work leads
//! there, and the assigner moves nothing after the disarming.

use crate::lease_raft::{GroupId, LeaseMap, LeaseRequest, RaftNodeId, Refusal};
use crate::node_registry::raft_id;
use crate::NodeId;
use std::collections::{BTreeMap, BTreeSet};

/// Why an arming cannot be built.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArmFault {
    /// A leased group for which no set was given.
    NoSet(GroupId),
    /// The set given for this group does not begin with its holder.
    Holder(GroupId),
    /// A member of this group's set is not in the lease group, or does not follow
    /// its log: it would not learn that a set names it.
    NotFed(GroupId, NodeId),
    /// Two members have this one id.
    Twin(RaftNodeId),
    /// The lease state would leave the request undone, for this reason.
    Refused(Refusal),
}

/// The request that arms `state`: every leased group, in group order, with the set
/// given for it in `sets`, which is the set its holder counts over by the unarmed
/// rules, holder first. Every member has to follow the lease log (`fed`), and its
/// name goes with the request.
///
/// # Errors
///
/// [`ArmFault`], for the first group that cannot be armed so, or for what the
/// lease state says of the whole.
pub fn arm_request(
    state: &LeaseMap,
    sets: &BTreeMap<GroupId, Vec<NodeId>>,
    fed: &BTreeSet<RaftNodeId>,
) -> Result<LeaseRequest, ArmFault> {
    arm_request_by(state, sets, fed, raft_id)
}

/// [`arm_request`] with the id of a node given by `id_of`: two names with one id
/// cannot be written down for a test otherwise.
fn arm_request_by(
    state: &LeaseMap,
    sets: &BTreeMap<GroupId, Vec<NodeId>>,
    fed: &BTreeSet<RaftNodeId>,
    id_of: impl Fn(&NodeId) -> RaftNodeId,
) -> Result<LeaseRequest, ArmFault> {
    let mut names: BTreeMap<RaftNodeId, &NodeId> = BTreeMap::new();
    let mut armed = Vec::new();
    for (group, lease) in state.leases() {
        let set = sets.get(&group).ok_or(ArmFault::NoSet(group))?;
        let ids: Vec<RaftNodeId> = set.iter().map(&id_of).collect();
        if ids.first() != Some(&lease.holder) {
            return Err(ArmFault::Holder(group));
        }
        for (id, node) in ids.iter().zip(set) {
            if !fed.contains(id) {
                return Err(ArmFault::NotFed(group, node.clone()));
            }
            if *names.entry(*id).or_insert(node) != node {
                return Err(ArmFault::Twin(*id));
            }
        }
        armed.push((group, ids));
    }
    let request = LeaseRequest::Arm {
        at: state.high_epoch(),
        names: (names.into_iter())
            .map(|(id, node)| (id, node.0.clone()))
            .collect(),
        sets: armed,
    };
    match state.refusal(&request) {
        Some(refusal) => Err(ArmFault::Refused(refusal)),
        None => Ok(request),
    }
}

/// Why a disarming cannot be built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DisarmFault {
    /// The lease state would leave the request undone: it is not armed, or a
    /// group's chain is not empty.
    Refused(Refusal),
    /// This group's set is not the one the unarmed rules form: other members, or
    /// another holder. Disarmed so, its holder would count over a set its copies
    /// were not written to, and the assigner would move it.
    Differs(GroupId),
}

/// The request that puts `state` back as it is without agreed sets, where that
/// changes no group: every chain is empty, and every group's set has the members
/// and the holder of the set the unarmed rules form for it (`formed`, holder
/// first). The lease state does not see the second condition: it holds no ring.
///
/// # Errors
///
/// [`DisarmFault`], with the first group that stands otherwise.
pub fn disarm_request(
    state: &LeaseMap,
    formed: &dyn Fn(GroupId) -> Vec<RaftNodeId>,
) -> Result<LeaseRequest, DisarmFault> {
    let request = LeaseRequest::Disarm {
        at: state.high_epoch(),
    };
    if let Some(refusal) = state.refusal(&request) {
        return Err(DisarmFault::Refused(refusal));
    }
    for (group, lease, agreed) in state.agreed_groups().unwrap_or_default() {
        let formed = formed(group);
        let (have, want): (BTreeSet<_>, BTreeSet<_>) =
            (agreed.set.iter().collect(), formed.iter().collect());
        if formed.first() != Some(&lease.holder) || have != want {
            return Err(DisarmFault::Differs(group));
        }
    }
    Ok(request)
}

#[cfg(test)]
mod tests {
    use super::{arm_request, arm_request_by, disarm_request, ArmFault, DisarmFault};
    use crate::lease_raft::{GroupId, LeaseMap, LeaseRequest, RaftNodeId, Refusal};
    use crate::node_registry::raft_id;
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

    fn nodes(names: &[&str]) -> Vec<NodeId> {
        names.iter().map(|name| node(name)).collect()
    }

    /// Two groups as the assigner left them: `a` holds group 0 and `b` group 1.
    fn table() -> LeaseMap {
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::SetReplicas { r: 2 });
        state.apply(&LeaseRequest::Assign {
            group: 0,
            node: id("a"),
        });
        state.apply(&LeaseRequest::Assign {
            group: 1,
            node: id("b"),
        });
        state
    }

    fn sets(of: &[&[&str]]) -> BTreeMap<GroupId, Vec<NodeId>> {
        (of.iter().enumerate())
            .map(|(group, set)| (GroupId::try_from(group).expect("a group"), nodes(set)))
            .collect()
    }

    fn fed(names: &[&str]) -> BTreeSet<RaftNodeId> {
        ids(names).into_iter().collect()
    }

    /// The lease state knows a node by its id, and two members that come out as
    /// one id cannot both be named: no request is made.
    #[test]
    fn two_members_with_one_id_are_not_armed() {
        // `d` comes out as the id of `c`.
        let id_of = |node: &NodeId| match node.0.as_str() {
            "d" => id("c"),
            _ => raft_id(node),
        };
        let twins = sets(&[&["a", "c"], &["b", "d"]]);
        let request = arm_request_by(&table(), &twins, &fed(&["a", "b", "c"]), id_of);
        assert!(
            matches!(request, Err(ArmFault::Twin(twin)) if twin == id("c")),
            "{request:?}"
        );
        // One of the two alone is armed.
        let one = sets(&[&["a", "c"], &["b", "c"]]);
        assert!(arm_request_by(&table(), &one, &fed(&["a", "b", "c"]), id_of).is_ok());
    }

    /// The request names every leased group in order, its holder first, with the
    /// name of every member, at the state's epoch counter; and the state takes it.
    #[test]
    fn an_arming_names_every_leased_group_with_its_holder_first() {
        let mut state = table();
        let request = arm_request(
            &state,
            &sets(&[&["a", "b"], &["b", "c"]]),
            &fed(&["a", "b", "c"]),
        )
        .expect("an arming");
        let LeaseRequest::Arm { at, names, sets } = &request else {
            panic!("not an arming: {request}");
        };
        assert_eq!(*at, state.high_epoch());
        assert_eq!(*sets, [(0, ids(&["a", "b"])), (1, ids(&["b", "c"]))]);
        let mut wanted: Vec<(RaftNodeId, String)> = ["a", "b", "c"]
            .map(|name| (id(name), name.to_owned()))
            .to_vec();
        wanted.sort();
        assert_eq!(*names, wanted);
        state.apply(&request);
        assert!(state.is_armed());
        assert_eq!(
            state.view(1).agreed.expect("an agreed group").set,
            ids(&["b", "c"])
        );
    }

    /// A set that begins with another node than the group's holder is one the
    /// holder does not count over: no arming is built from it. Neither from a
    /// table with a leased group that has no set.
    #[test]
    fn an_arming_whose_set_begins_with_another_node_is_not_built() {
        let state = table();
        let all = fed(&["a", "b", "c"]);
        let wrong = arm_request(&state, &sets(&[&["a", "b"], &["c", "b"]]), &all);
        assert_eq!(wrong, Err(ArmFault::Holder(1)));
        let short = arm_request(&state, &sets(&[&["a", "b"]]), &all);
        assert_eq!(short, Err(ArmFault::NoSet(1)));
    }

    /// A member that is not in the lease group, or does not follow its log, would
    /// not learn that a set names it. No arming is built over it.
    #[test]
    fn an_arming_over_a_node_outside_the_lease_group_is_not_built() {
        let state = table();
        let given = sets(&[&["a", "b"], &["b", "c"]]);
        let built = arm_request(&state, &given, &fed(&["a", "b"]));
        assert_eq!(built, Err(ArmFault::NotFed(1, node("c"))));
    }

    /// What the lease state refuses of an arming is the builder's answer too: a
    /// state that is armed already is not armed again.
    #[test]
    fn an_arming_the_state_refuses_is_not_built() {
        let mut state = table();
        let given = sets(&[&["a", "b"], &["b", "c"]]);
        let all = fed(&["a", "b", "c"]);
        state.apply(&arm_request(&state, &given, &all).expect("an arming"));
        assert_eq!(
            arm_request(&state, &given, &all),
            Err(ArmFault::Refused(Refusal::Armed))
        );
    }

    /// A disarming is built only where it changes no group. The lease state
    /// refuses one while a chain is not empty. It does not know what the unarmed
    /// rules form, so a set with other members, or under another holder, is the
    /// builder's to find; the order of the followers is not compared.
    #[test]
    fn a_disarming_is_not_built_while_a_set_differs_from_the_one_gossip_forms() {
        let mut state = table();
        let given = sets(&[&["a", "b", "c"], &["b", "c", "a"]]);
        state.apply(&arm_request(&state, &given, &fed(&["a", "b", "c"])).expect("an arming"));
        let formed = |group: GroupId| match group {
            0 => ids(&["a", "c", "b"]),
            _ => ids(&["b", "c", "a"]),
        };
        // The chains from the arming stand.
        assert_eq!(
            disarm_request(&state, &formed),
            Err(DisarmFault::Refused(Refusal::Chain(0)))
        );
        for group in [0, 1] {
            let epoch = state.get(group).expect("a lease").epoch;
            state.apply(&LeaseRequest::Seal {
                seals: vec![(group, epoch)],
            });
        }
        let request = disarm_request(&state, &formed).expect("a disarming");
        assert_eq!(state.refusal(&request), None);
        // Another holder than the unarmed rules form, with the same members.
        let other_holder = |group: GroupId| match group {
            0 => ids(&["b", "a", "c"]),
            _ => ids(&["b", "c", "a"]),
        };
        assert_eq!(
            disarm_request(&state, &other_holder),
            Err(DisarmFault::Differs(0))
        );
        // Other members under the same holder. The state itself would take the
        // disarming: only the comparison stops it.
        let other_members = |group: GroupId| match group {
            0 => ids(&["a", "c", "b"]),
            _ => ids(&["b", "c", "d"]),
        };
        assert_eq!(
            disarm_request(&state, &other_members),
            Err(DisarmFault::Differs(1))
        );
        let mut disarmed = state.clone();
        disarmed.apply(&request);
        assert!(!disarmed.is_armed());
    }
}
