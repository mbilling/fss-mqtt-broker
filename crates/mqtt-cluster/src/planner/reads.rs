//! The planner's reads (ADR 0094 D3): what the lease leader asks of the copies, and
//! when.
//!
//! The rule plans by what is known of the copies and by the records the carries
//! leave. Both are read here: the record of each group with what each member's copy
//! is ([`read_carried`]), and of a node that is no member of anything yet, whether
//! its store has its fences. The groups with unsealed sets are read every other
//! tick, since a seal waits for their record; every group once a minute, at the
//! start of a leadership, when a link has come, since a store can only be lost
//! across a link's drop, and when a store has got its fences.

use super::Facts;
use crate::cluster_log::{ReplicaState, ReplicaTransport};
use crate::cluster_store::{read_carried, read_filled, CopyReport, Report};
use crate::lease_raft::RaftNodeId;
use crate::lease_raft::{GroupId, LeaseMap};
use crate::node_registry::raft_id;
use crate::NodeId;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

/// Every how many ticks the groups with unsealed sets are read.
pub const RECORDS_EVERY: u32 = 2;
/// Every how many ticks every leased group is read.
pub const FACTS_EVERY: u32 = 60;
/// Every how many ticks a node that gave no answer about its store is asked again:
/// a read waits for every answer, and a node that gives none costs it seconds.
pub const SILENT_EVERY: u32 = 10;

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
    /// The nodes that were asked for their store.
    pub probed: Vec<NodeId>,
    /// Whether each of those nodes' stores has its fences, for those that answered.
    pub filled: Vec<(NodeId, bool)>,
}

/// When to read what. One per leadership: a new leader has read nothing.
#[derive(Debug, Default)]
pub struct Schedule {
    /// The tick every group was last asked for.
    all_at: Option<u32>,
    /// The tick the groups with unsealed sets were last asked for.
    records_at: Option<u32>,
    /// The links as they were last seen: each linked node with the count its
    /// link's registration got.
    linked: BTreeMap<NodeId, u64>,
    /// Whether every group is owed a read: a link came, or a store got its fences.
    owed: bool,
    /// The linked nodes whose store was last known to be without its fences.
    unfenced: BTreeSet<RaftNodeId>,
    /// When a node that gave no answer about its store was last asked.
    silent: BTreeMap<NodeId, u32>,
}

impl Schedule {
    /// See the links as they stand: this node itself and every node it has a link
    /// to, each with the count its link's registration got
    /// ([`ReplicaTransport::link`]). Called at every tick, whether a read is under
    /// way or not.
    ///
    /// A node whose link is gone, has come, or was registered anew since the last
    /// look is forgotten in `facts`: a store can only be lost across a restart, a
    /// restart drops the link, and what the node said before holds no longer. Where
    /// its link stands now, every group is read with the next read. The nodes that
    /// were forgotten are given back: a read that was under way may bring answers
    /// of theirs from before, and whoever takes that read leaves those out.
    pub fn observe(
        &mut self,
        linked: &BTreeMap<NodeId, u64>,
        facts: &mut Facts,
    ) -> BTreeSet<NodeId> {
        let all = self.linked.keys().chain(linked.keys());
        let forgotten: BTreeSet<NodeId> = all
            .filter(|node| self.linked.get(*node) != linked.get(*node))
            .cloned()
            .collect();
        for node in &forgotten {
            facts.forget(raft_id(node));
            self.silent.remove(node);
            self.owed |= linked.contains_key(node);
        }
        self.linked.clone_from(linked);
        forgotten
    }

    /// What to read at `tick`, the planner's count of its own ticks, or `None` for
    /// nothing. Whoever calls this does so only when the read before has come back.
    ///
    /// The groups with unsealed sets every [`RECORDS_EVERY`] ticks. Every leased
    /// group at the first call, every [`FACTS_EVERY`] ticks, when a link has come
    /// ([`observe`](Self::observe)), and when a store that was without its fences
    /// has got them: its copies stand from now, and what they are has to be asked.
    /// A linked node is asked for its store until it has said that the store has
    /// its fences, and with every read of all groups where no set names it, since
    /// no group's read reaches it then. One that gave no answer is asked again
    /// after [`SILENT_EVERY`] ticks, or with the next read of all groups.
    pub fn due(
        &mut self,
        tick: u32,
        state: &LeaseMap,
        groups: GroupId,
        facts: &Facts,
    ) -> Option<Ask> {
        let fenced = |node: &RaftNodeId| facts.filled(*node) == Some(true);
        self.owed |= self.unfenced.iter().any(fenced);
        self.unfenced = (self.linked.keys().map(raft_id))
            .filter(|node| facts.filled(*node) == Some(false))
            .collect();
        let since =
            |at: Option<u32>, every: u32| at.is_none_or(|at| tick.saturating_sub(at) >= every);
        let all = self.owed || since(self.all_at, FACTS_EVERY);
        if !all && !since(self.records_at, RECORDS_EVERY) {
            return None;
        }
        let leased = |group: &GroupId| state.get(*group).is_some();
        let chained = |group: &GroupId| state.chain_len(*group) > 0;
        let asked: Vec<GroupId> = if all {
            (0..groups).filter(leased).collect()
        } else {
            (0..groups).filter(chained).collect()
        };
        let named: BTreeSet<RaftNodeId> = state.names().map(|(node, _)| node).collect();
        let wanted = |node: &&NodeId| {
            let id = raft_id(node);
            let unknown = !fenced(&id);
            let waited =
                (self.silent.get(*node)).is_none_or(|at| tick.saturating_sub(*at) >= SILENT_EVERY);
            if all {
                unknown || !named.contains(&id)
            } else {
                unknown && waited
            }
        };
        let probe: Vec<NodeId> = self.linked.keys().filter(wanted).cloned().collect();
        if all {
            self.all_at = Some(tick);
            self.owed = false;
        }
        self.records_at = Some(tick);
        (!asked.is_empty() || !probe.is_empty()).then_some(Ask {
            groups: asked,
            probe,
        })
    }

    /// Take note of which nodes answered a read begun at `tick` about their store,
    /// and which did not.
    pub fn answered(&mut self, tick: u32, found: &Found) {
        for node in &found.probed {
            if found.filled.iter().any(|(answered, _)| answered == node) {
                self.silent.remove(node);
            } else {
                self.silent.insert(node.clone(), tick);
            }
        }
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
        probed: ask.probe.clone(),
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
    use super::{read, Ask, Found, Schedule, FACTS_EVERY, RECORDS_EVERY, SILENT_EVERY};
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

    /// Links to `names`, each registered once.
    fn links(names: &[&str]) -> BTreeMap<NodeId, u64> {
        names.iter().map(|name| (node(name), 1)).collect()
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

    /// A schedule that has seen `names` linked and has read every group once, at
    /// tick 1, with every one of them known to have its fences.
    fn begun(names: &[&str]) -> (Schedule, Facts) {
        let mut facts = Facts::default();
        let mut schedule = Schedule::default();
        schedule.observe(&links(names), &mut facts);
        let first = schedule.due(1, &state(), 4, &facts).expect("a first read");
        assert_eq!(first.groups, [0, 1, 2, 3]);
        for name in names {
            facts.learn_filled(id(name), true);
        }
        (schedule, facts)
    }

    /// The groups with unsealed sets are read every other tick, and every group at
    /// the first tick and once a minute after it.
    #[test]
    fn chained_groups_are_read_every_other_tick_and_all_groups_once_a_minute() {
        let state = state();
        let (mut schedule, mut facts) = begun(&["a", "b"]);
        let mut asked = BTreeMap::from([(1, vec![0, 1, 2, 3])]);
        for tick in 2..=2 * FACTS_EVERY + 1 {
            schedule.observe(&links(&["a", "b"]), &mut facts);
            if let Some(ask) = schedule.due(tick, &state, 4, &facts) {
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
            let wanted = (tick % RECORDS_EVERY == 1).then(|| vec![0, 2]);
            assert_eq!(asked.get(&tick), wanted.as_ref(), "tick {tick}");
        }
    }

    /// The count is of the ticks since the last read, whatever ticks were passed
    /// over while a read was under way: a read that comes back at an odd tick is
    /// followed by the next one all the same.
    #[test]
    fn the_groups_with_unsealed_sets_are_read_whatever_ticks_were_passed_over() {
        let state = state();
        let (mut schedule, facts) = begun(&["a", "b"]);
        for tick in [4, 9, 12, 13 + RECORDS_EVERY] {
            let ask = schedule.due(tick, &state, 4, &facts);
            assert_eq!(ask.expect("a read").groups, [0, 2], "tick {tick}");
        }
        assert_eq!(schedule.due(14 + RECORDS_EVERY, &state, 4, &facts), None);
    }

    /// A leader that has just begun knows nothing: its first read is of every
    /// group, and of every linked node's store.
    #[test]
    fn a_new_leader_begins_with_no_facts_and_reads_them_all() {
        let mut facts = Facts::default();
        let mut schedule = Schedule::default();
        schedule.observe(&links(&["a", "b", "c"]), &mut facts);
        let ask = schedule.due(7, &state(), 4, &facts);
        let wanted = Ask {
            groups: vec![0, 1, 2, 3],
            probe: vec![node("a"), node("b"), node("c")],
        };
        assert_eq!(ask, Some(wanted));
    }

    /// A link that comes brings a read of every group at once: the node behind it
    /// may have been away with a store that was lost. What was known of the node is
    /// forgotten, and it is asked for its store.
    #[test]
    fn a_link_that_comes_brings_a_read_of_every_group() {
        let state = state();
        let (mut schedule, mut facts) = begun(&["a", "b"]);
        facts.learn_filled(id("c"), true);
        let forgotten = schedule.observe(&links(&["a", "b", "c"]), &mut facts);
        assert_eq!(forgotten, BTreeSet::from([node("c")]));
        assert_eq!(facts.filled(id("c")), None);
        let ask = schedule.due(2, &state, 4, &facts).expect("a read");
        assert_eq!((ask.groups, ask.probe), (vec![0, 1, 2, 3], vec![node("c")]));
        // Once, not at every tick after it.
        schedule.observe(&links(&["a", "b", "c"]), &mut facts);
        assert_eq!(schedule.due(3, &state, 4, &facts), None);
    }

    /// A node whose link is lost is forgotten: its store's fences are not known
    /// any more, so it is no spare until it has been asked again.
    #[test]
    fn a_lost_link_makes_a_node_unknown_as_a_spare() {
        let (mut schedule, mut facts) = begun(&["a", "b", "c"]);
        assert_eq!(facts.filled(id("c")), Some(true));
        let forgotten = schedule.observe(&links(&["a", "b"]), &mut facts);
        assert_eq!(forgotten, BTreeSet::from([node("c")]));
        assert_eq!(facts.filled(id("c")), None);
        assert_eq!(facts.filled(id("b")), Some(true));
        // A lost link alone brings no read of every group.
        assert_eq!(schedule.due(2, &state(), 4, &facts), None);
    }

    /// A link that was registered anew under the same name is one whose node may
    /// have started again in between, though no look ever found the link gone: the
    /// hub puts a new link in the old one's place. The node is forgotten, and
    /// every group is read.
    #[test]
    fn a_link_registered_anew_is_a_node_that_may_have_started_again() {
        let state = state();
        let (mut schedule, mut facts) = begun(&["a", "b", "c"]);
        let mut anew = links(&["a", "b", "c"]);
        anew.insert(node("c"), 2);
        let forgotten = schedule.observe(&anew, &mut facts);
        assert_eq!(forgotten, BTreeSet::from([node("c")]));
        assert_eq!(facts.filled(id("c")), None);
        assert_eq!(
            schedule.due(2, &state, 4, &facts).expect("a read").groups,
            [0, 1, 2, 3]
        );
    }

    /// The links are looked at every tick, also while a read is under way and the
    /// schedule is not asked: a link that went and came back in that time is not
    /// missed.
    #[test]
    fn a_link_that_went_and_came_while_a_read_was_out_is_not_missed() {
        let state = state();
        let (mut schedule, mut facts) = begun(&["a", "b", "c"]);
        schedule.observe(&links(&["a", "b"]), &mut facts);
        schedule.observe(&links(&["a", "b", "c"]), &mut facts);
        assert_eq!(facts.filled(id("c")), None);
        let ask = schedule.due(5, &state, 4, &facts).expect("a read");
        assert_eq!((ask.groups, ask.probe), (vec![0, 1, 2, 3], vec![node("c")]));
    }

    /// A store that was without its fences and has got them: its copies stand from
    /// now, and what they are is asked at once, with a read of every group.
    #[test]
    fn a_store_that_got_its_fences_brings_a_read_of_every_group() {
        let state = state();
        let (mut schedule, mut facts) = begun(&["a", "b"]);
        facts.learn_filled(id("b"), false);
        let asks = schedule.due(3, &state, 4, &facts).expect("a read");
        assert_eq!((asks.groups, asks.probe), (vec![0, 2], vec![node("b")]));
        facts.learn_filled(id("b"), true);
        let ask = schedule.due(4, &state, 4, &facts).expect("a read");
        assert_eq!((ask.groups, ask.probe), (vec![0, 1, 2, 3], vec![]));
        assert_eq!(schedule.due(5, &state, 4, &facts), None);
    }

    /// A node is asked for its store until it has said that the store has its
    /// fences: one that said it has none is asked again, since they come by
    /// themselves a moment later, and one that has them is asked no more.
    #[test]
    fn a_store_without_fences_is_asked_again_until_it_has_them() {
        let state = state();
        let (mut schedule, mut facts) = begun(&["a", "b", "c"]);
        facts.learn_filled(id("c"), false);
        for tick in [3, 5, 7] {
            let again = schedule.due(tick, &state, 4, &facts);
            assert_eq!(again.expect("a read").probe, [node("c")], "tick {tick}");
        }
    }

    /// A node that no set names is reached by no group's read. Whatever is known
    /// of its store, it is asked again with every read of all groups, so that a
    /// store lost behind a link nobody saw drop is found within the minute.
    #[test]
    fn a_node_no_set_names_is_asked_with_every_read_of_all_groups() {
        let state = state();
        let (mut schedule, facts) = begun(&["a", "b", "c"]);
        assert_eq!(
            schedule.due(3, &state, 4, &facts).expect("a read").probe,
            []
        );
        let all = schedule
            .due(1 + FACTS_EVERY, &state, 4, &facts)
            .expect("a read");
        assert_eq!((all.groups, all.probe), (vec![0, 1, 2, 3], vec![node("c")]));
    }

    /// A node that gave no answer about its store is not asked at every read: a
    /// read waits for every answer, and one that does not come costs it seconds.
    /// It is asked again after ten ticks, and at once when it has answered.
    #[test]
    fn a_node_that_gave_no_answer_is_asked_again_only_after_a_while() {
        let state = state();
        let (mut schedule, mut facts) = begun(&["a", "b", "c"]);
        facts.forget(id("c"));
        let ask = schedule.due(3, &state, 4, &facts).expect("a read");
        assert_eq!(ask.probe, [node("c")]);
        let silent = Found {
            probed: ask.probe,
            ..Found::default()
        };
        schedule.answered(3, &silent);
        for tick in [5, 7, 9, 11] {
            assert_eq!(
                schedule.due(tick, &state, 4, &facts).expect("a read").probe,
                [],
                "tick {tick}"
            );
        }
        let again = schedule
            .due(3 + SILENT_EVERY, &state, 4, &facts)
            .expect("a read");
        assert_eq!(again.probe, [node("c")]);
        let answered = Found {
            probed: vec![node("c")],
            filled: vec![(node("c"), false)],
            ..Found::default()
        };
        schedule.answered(3 + SILENT_EVERY, &answered);
        facts.learn_filled(id("c"), false);
        let next = schedule
            .due(5 + SILENT_EVERY, &state, 4, &facts)
            .expect("a read");
        assert_eq!(next.probe, [node("c")]);
    }

    /// The schedule is the lease state's: a group that gets unsealed sets is read
    /// with the next read of the groups that have them.
    #[test]
    fn a_group_that_moved_is_read_for_its_record() {
        let mut state = state();
        let (mut schedule, facts) = begun(&["a", "b"]);
        let change = SetChange {
            group: 1 as GroupId,
            expect: state.get(1).expect("a lease").epoch,
            set: vec![id("b"), id("a")],
        };
        state.apply(&LeaseRequest::Place {
            names: vec![(id("a"), "a".to_owned()), (id("b"), "b".to_owned())],
            changes: vec![change],
        });
        let ask = schedule.due(3, &state, 4, &facts);
        assert_eq!(ask.expect("a read").groups, [0, 1, 2]);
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
        assert_eq!(found.probed, ask.probe);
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
}
