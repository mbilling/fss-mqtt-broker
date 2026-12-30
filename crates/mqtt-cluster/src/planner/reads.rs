//! The planner's reads (ADR 0094 D3): what the lease leader asks of the copies, and
//! when.
//!
//! The rule plans by what is known of the copies and by the records the carries
//! leave. Both are read here: the record of each group with what each member's copy
//! is ([`read_carried`]), and of a node that is no member of anything yet, whether
//! its store has its fences. The groups with unsealed sets are read every other
//! tick, since a seal waits for their record; every group once a minute, at the
//! start of a leadership, and when a link is gained, since a store can only be lost
//! across a link's drop.

use super::Facts;
use crate::cluster_log::{ReplicaState, ReplicaTransport};
use crate::cluster_store::{read_carried, read_filled, CopyReport, Report};
use crate::lease_raft::{GroupId, LeaseMap};
use crate::node_registry::raft_id;
use crate::NodeId;
use std::collections::BTreeSet;
use std::sync::Mutex;

/// Every how many ticks the groups with unsealed sets are read.
pub const RECORDS_EVERY: u32 = 2;
/// Every how many ticks every leased group is read.
pub const FACTS_EVERY: u32 = 60;

/// What one read asks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Ask {
    /// The groups whose record and copies are read.
    pub groups: Vec<GroupId>,
    /// The nodes that are asked whether their store has its fences.
    pub probe: Vec<NodeId>,
}

/// What one read brought.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Found {
    /// The groups that were read.
    pub groups: Vec<GroupId>,
    /// The records found on their copies.
    pub reports: Vec<Report>,
    /// What each member's copy of them is; no facts where a member gave no answer.
    pub copies: Vec<CopyReport>,
    /// Whether each probed node's store has its fences, for those that answered.
    pub filled: Vec<(NodeId, bool)>,
}

/// When to read what. One per leadership: a new leader has read nothing.
#[derive(Debug, Default)]
pub struct Schedule {
    /// The tick every group was last asked for.
    all_at: Option<u32>,
    /// The nodes that were linked when the schedule was last asked.
    linked: BTreeSet<NodeId>,
}

impl Schedule {
    /// What to read at `tick`, the planner's count of its own ticks, or `None` for
    /// nothing. `linked` is the nodes this node has a link to, itself among them.
    ///
    /// A node whose link has gone since the last call is forgotten in `facts`: its
    /// store may have been lost across the drop, and what it said holds no longer.
    /// Whoever calls this does so only when the read before has come back; a link
    /// that came and went in between is seen as it stands now.
    pub fn due(
        &mut self,
        tick: u32,
        state: &LeaseMap,
        groups: GroupId,
        linked: &BTreeSet<NodeId>,
        facts: &mut Facts,
    ) -> Option<Ask> {
        for gone in self.linked.difference(linked) {
            facts.forget(raft_id(gone));
        }
        let gained = linked.difference(&self.linked).next().is_some();
        self.linked.clone_from(linked);
        let all = gained
            || self
                .all_at
                .is_none_or(|at| tick.saturating_sub(at) >= FACTS_EVERY);
        let records = tick.is_multiple_of(RECORDS_EVERY);
        let leased = |group: &GroupId| state.get(*group).is_some();
        let chained = |group: &GroupId| state.chain_len(*group) > 0;
        let asked: Vec<GroupId> = if all {
            self.all_at = Some(tick);
            (0..groups).filter(leased).collect()
        } else if records {
            (0..groups).filter(chained).collect()
        } else {
            Vec::new()
        };
        // A node is asked for its fences until it has said that it has them: a
        // spare is no member of any group, and no group's read reaches it.
        let unknown = |node: &&NodeId| facts.filled(raft_id(node)) != Some(true);
        let probe: Vec<NodeId> = if all || records {
            linked.iter().filter(unknown).cloned().collect()
        } else {
            Vec::new()
        };
        (!asked.is_empty() || !probe.is_empty()).then_some(Ask {
            groups: asked,
            probe,
        })
    }
}

/// Read what `ask` asks: the record of each group from every copy `state` names
/// for it, with what the copy is, and from each probed node whether its store has
/// its fences. All of it side by side; a node that does not answer costs one wait.
pub async fn read<T: ReplicaTransport>(
    transport: &T,
    own: &Mutex<ReplicaState>,
    local: &NodeId,
    state: &LeaseMap,
    ask: &Ask,
) -> Found {
    let carried = read_carried(transport, own, local, state, &ask.groups);
    let probes = ask.probe.iter().map(|node| async move {
        let filled = read_filled(transport, own, local, node).await;
        filled.map(|filled| (node.clone(), filled))
    });
    let (carried, probes) = tokio::join!(carried, futures_util::future::join_all(probes));
    Found {
        groups: ask.groups.clone(),
        reports: carried.reports,
        copies: carried.copies,
        filled: probes.into_iter().flatten().collect(),
    }
}

impl Facts {
    /// Take what a read found. An answer replaces what was known. No answer leaves
    /// it: a copy known to be lost does not become one nobody heard of because its
    /// node was silent once.
    pub fn take(&mut self, found: &Found) {
        for copy in &found.copies {
            if let Some(facts) = &copy.facts {
                self.learn(copy.group, raft_id(&copy.from), facts.clone());
            }
        }
        for (node, filled) in &found.filled {
            self.learn_filled(raft_id(node), *filled);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{read, Ask, Found, Schedule, FACTS_EVERY, RECORDS_EVERY};
    use crate::cluster_log::{
        CopyFacts, ReplOp, ReplicaRead, ReplicaState, ReplicaTransport, VouchedRead,
    };
    use crate::cluster_store::CopyReport;
    use crate::lease::Epoch;
    use crate::lease_raft::{GroupId, LeaseMap, LeaseRequest, RaftNodeId, SetChange};
    use crate::node_registry::raft_id;
    use crate::planner::Facts;
    use crate::NodeId;
    use async_trait::async_trait;
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Mutex;

    fn node(name: &str) -> NodeId {
        NodeId(name.to_owned())
    }

    fn id(name: &str) -> RaftNodeId {
        raft_id(&node(name))
    }

    fn nodes(names: &[&str]) -> BTreeSet<NodeId> {
        names.iter().map(|name| node(name)).collect()
    }

    /// Four groups, armed: `a` holds each over [a, b]. Groups 1 and 3 are sealed,
    /// so 0 and 2 have unsealed sets.
    fn state() -> LeaseMap {
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::SetReplicas { r: 2 });
        for group in 0..4 {
            state.apply(&LeaseRequest::Assign {
                group,
                node: id("a"),
            });
        }
        state.apply(&LeaseRequest::Arm {
            at: state.high_epoch(),
            names: vec![(id("a"), "a".to_owned()), (id("b"), "b".to_owned())],
            sets: (0..4)
                .map(|group| (group, vec![id("a"), id("b")]))
                .collect(),
        });
        for group in [1, 3] {
            let epoch = state.get(group).expect("a lease").epoch;
            state.apply(&LeaseRequest::Seal {
                seals: vec![(group, epoch)],
            });
        }
        state
    }

    /// Facts in which every one of `names` is known to have its fences.
    fn filled(names: &[&str]) -> Facts {
        let mut facts = Facts::default();
        for name in names {
            facts.learn_filled(id(name), true);
        }
        facts
    }

    /// The groups with unsealed sets are read every other tick, and every group at
    /// the first tick and once a minute after it.
    #[test]
    fn chained_groups_are_read_every_other_tick_and_all_groups_once_a_minute() {
        let (state, linked) = (state(), nodes(&["a", "b"]));
        let mut facts = filled(&["a", "b"]);
        let mut schedule = Schedule::default();
        let mut asked = BTreeMap::new();
        for tick in 1..=2 * FACTS_EVERY + 1 {
            if let Some(ask) = schedule.due(tick, &state, 4, &linked, &mut facts) {
                assert_eq!(ask.probe, [], "tick {tick}");
                asked.insert(tick, ask.groups);
            }
        }
        let all: Vec<u32> = (asked.iter())
            .filter(|(_, groups)| **groups == [0, 1, 2, 3])
            .map(|(tick, _)| *tick)
            .collect();
        assert_eq!(all, [1, 1 + FACTS_EVERY, 1 + 2 * FACTS_EVERY]);
        for tick in 2..=FACTS_EVERY {
            let wanted = tick.is_multiple_of(RECORDS_EVERY).then(|| vec![0, 2]);
            assert_eq!(asked.get(&tick), wanted.as_ref(), "tick {tick}");
        }
    }

    /// A leader that has just begun knows nothing: its first read is of every
    /// group, and of every linked node's store.
    #[test]
    fn a_new_leader_begins_with_no_facts_and_reads_them_all() {
        let (state, linked) = (state(), nodes(&["a", "b", "c"]));
        let mut facts = Facts::default();
        let ask = Schedule::default().due(7, &state, 4, &linked, &mut facts);
        let wanted = Ask {
            groups: vec![0, 1, 2, 3],
            probe: vec![node("a"), node("b"), node("c")],
        };
        assert_eq!(ask, Some(wanted));
    }

    /// A link that is gained brings a read of every group at once: the node behind
    /// it may have been away with a store that was lost.
    #[test]
    fn a_gained_link_brings_a_read_of_every_group() {
        let state = state();
        let mut facts = filled(&["a", "b", "c"]);
        let mut schedule = Schedule::default();
        let first = schedule.due(1, &state, 4, &nodes(&["a", "b"]), &mut facts);
        assert_eq!(first.expect("a first read").groups, [0, 1, 2, 3]);
        assert_eq!(
            schedule.due(3, &state, 4, &nodes(&["a", "b"]), &mut facts),
            None
        );
        let gained = schedule.due(5, &state, 4, &nodes(&["a", "b", "c"]), &mut facts);
        assert_eq!(gained.expect("a read").groups, [0, 1, 2, 3]);
    }

    /// A node whose link is lost is forgotten: its store's fences are not known
    /// any more, so it is no spare until it has been asked again, and it is asked
    /// when its link is back.
    #[test]
    fn a_lost_link_makes_a_node_unknown_as_a_spare() {
        let state = state();
        let mut facts = filled(&["a", "b", "c"]);
        let mut schedule = Schedule::default();
        schedule.due(1, &state, 4, &nodes(&["a", "b", "c"]), &mut facts);
        assert_eq!(facts.filled(id("c")), Some(true));
        schedule.due(2, &state, 4, &nodes(&["a", "b"]), &mut facts);
        assert_eq!(facts.filled(id("c")), None);
        assert_eq!(facts.filled(id("b")), Some(true));
        let back = schedule.due(3, &state, 4, &nodes(&["a", "b", "c"]), &mut facts);
        assert_eq!(back.expect("a read").probe, [node("c")]);
    }

    /// A transport whose nodes answer a read with what the test says of their
    /// stores, or not at all.
    struct Scripted {
        filled: BTreeMap<NodeId, bool>,
        start: Epoch,
    }

    #[async_trait]
    impl ReplicaTransport for Scripted {
        async fn deliver(&self, _replica: &NodeId, _epoch: Epoch, _op: &ReplOp) -> bool {
            false
        }

        async fn read_vouched(&self, replica: &NodeId, _key: &str) -> Option<VouchedRead> {
            let filled = *self.filled.get(replica)?;
            Some(VouchedRead {
                read: ReplicaRead::default(),
                facts: CopyFacts {
                    filled,
                    start: self.start,
                    stamp: BTreeSet::new(),
                },
            })
        }
    }

    /// A spare is no member of any group, so no group's read reaches it. It is
    /// asked by itself whether its store has its fences, and a node that gives no
    /// answer stays unknown.
    #[tokio::test]
    async fn a_spare_is_asked_whether_its_store_is_filled() {
        let transport = Scripted {
            filled: BTreeMap::from([(node("c"), true), (node("d"), false)]),
            start: 0,
        };
        let own = Mutex::new(ReplicaState::new());
        let ask = Ask {
            groups: Vec::new(),
            probe: vec![node("c"), node("d"), node("e")],
        };
        let found = read(&transport, &own, &node("a"), &state(), &ask).await;
        assert_eq!(found.filled, [(node("c"), true), (node("d"), false)]);
        let mut facts = Facts::default();
        facts.take(&found);
        assert_eq!(facts.filled(id("c")), Some(true));
        assert_eq!(facts.filled(id("d")), Some(false));
        assert_eq!(facts.filled(id("e")), None);
    }

    /// The read of a group asks every member with one read, and what each copy is
    /// comes with the answer.
    #[tokio::test]
    async fn a_groups_read_brings_what_each_members_copy_is() {
        let state = state();
        let transport = Scripted {
            filled: BTreeMap::from([(node("b"), true)]),
            start: 3,
        };
        let own = Mutex::new(ReplicaState::new());
        let ask = Ask {
            groups: vec![0],
            probe: Vec::new(),
        };
        let found = read(&transport, &own, &node("a"), &state, &ask).await;
        assert_eq!(found.groups, [0]);
        let from: Vec<&NodeId> = found.copies.iter().map(|copy| &copy.from).collect();
        assert_eq!(from, [&node("a"), &node("b")]);
        let mut facts = Facts::default();
        facts.take(&found);
        assert_eq!(facts.copy(0, id("b")).map(|copy| copy.start), Some(3));
        assert_eq!(facts.filled(id("b")), Some(true));
    }

    /// A member that gave no answer leaves what was known of its copy as it was:
    /// a copy known to be lost does not become unknown again.
    #[test]
    fn a_silent_member_leaves_the_known_facts_as_they_were() {
        let mut facts = Facts::default();
        let lost = CopyFacts {
            filled: true,
            start: 9,
            stamp: BTreeSet::new(),
        };
        facts.learn(2, id("b"), lost.clone());
        let silent = Found {
            groups: vec![2],
            copies: vec![CopyReport {
                group: 2,
                from: node("b"),
                facts: None,
            }],
            ..Found::default()
        };
        facts.take(&silent);
        assert_eq!(facts.copy(2, id("b")), Some(&lost));
        let answered = Found {
            groups: vec![2],
            copies: vec![CopyReport {
                group: 2,
                from: node("b"),
                facts: Some(CopyFacts { start: 4, ..lost }),
            }],
            ..Found::default()
        };
        facts.take(&answered);
        assert_eq!(facts.copy(2, id("b")).map(|copy| copy.start), Some(4));
    }

    /// The schedule is the lease state's: a group that gets unsealed sets is read
    /// from the next even tick on.
    #[test]
    fn a_group_that_moved_is_read_for_its_record() {
        let mut state = state();
        let linked = nodes(&["a", "b"]);
        let mut facts = filled(&["a", "b"]);
        let mut schedule = Schedule::default();
        schedule.due(1, &state, 4, &linked, &mut facts);
        let change = SetChange {
            group: 1 as GroupId,
            expect: state.get(1).expect("a lease").epoch,
            set: vec![id("b"), id("a")],
        };
        state.apply(&LeaseRequest::Place {
            names: vec![(id("a"), "a".to_owned()), (id("b"), "b".to_owned())],
            changes: vec![change],
        });
        let ask = schedule.due(2, &state, 4, &linked, &mut facts);
        assert_eq!(ask.expect("a read").groups, [0, 1, 2]);
    }
}
