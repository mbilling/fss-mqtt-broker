//! The planner's task (ADR 0094 D3). Once a second, on the lease leader of an armed
//! state: see who lives and for how long things have stood, read what is due, plan
//! one round ([`plan`]) and propose what was planned.
//!
//! The task runs beside the lease driver and is owned by it. On a state that is not
//! armed it does nothing, and nothing arms a state yet: a broker runs it only where
//! its copies are guarded, which no broker's are until the gate of ADR 0094 D7 is
//! built.

use super::reads::{read, Found, Schedule};
use super::rule::{plan, Hold, Mode, Plan, Round, Why, CHAIN_WARN, SETTLED_TICKS};
use super::{live_nodes, Facts, Look};
use crate::cluster_log::{ReplicaState, ReplicaTransport};
use crate::cluster_store::Report;
use crate::lease_group::{propose, LeaseRaft, LEASE_WAIT};
use crate::lease_membership::raft_view;
use crate::lease_raft::{GroupId, LeaseMap, LeaseRequest, LeaseVersion, RaftNodeId};
use crate::lease_store::LeaseStore;
use crate::node_registry::raft_id;
use crate::placement::{Placement, NUM_GROUPS};
use crate::NodeId;
use openraft::async_runtime::WatchReceiver;
use openraft::ServerState;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;
use tracing::{info, warn};

/// How often the planner looks.
pub const PLAN_TICK: Duration = Duration::from_secs(1);
/// How long a request is waited for. One that ran out may still commit; by the
/// epoch it names it then does what was meant, or nothing.
pub const PROPOSE_WAIT: Duration = Duration::from_secs(10);
/// For how many ticks a node's coming or going is kept: longer than any wait of the
/// rule for a view that stands.
const WATCH_TICKS: u32 = 64;
const _: () = assert!(WATCH_TICKS > SETTLED_TICKS);
/// How many groups a log line names.
const NAMED: usize = 8;

/// The nodes that are leaving the cluster, as whoever knows them says. A broker
/// knows of none yet: the operations task (T10) brings the signal.
pub type Leaving = Arc<dyn Fn() -> BTreeSet<NodeId> + Send + Sync>;

/// What the task works with.
pub struct Parts<T> {
    /// The lease group.
    pub raft: LeaseRaft,
    /// The lease state as this node has applied it.
    pub leases: LeaseStore,
    /// The ring.
    pub placement: Arc<RwLock<Placement>>,
    /// The way to the other nodes' copies.
    pub transport: T,
    /// This node's own copies.
    pub own: Arc<Mutex<ReplicaState>>,
    /// This node.
    pub local: NodeId,
    /// Whether this cluster founds its replication factor.
    pub founding: bool,
    /// The nodes that are leaving.
    pub leaving: Leaving,
    /// Where the task shows what it does.
    pub board: Arc<Board>,
}

impl<T> std::fmt::Debug for Parts<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Parts")
            .field("local", &self.local)
            .field("founding", &self.founding)
            .field("board", &self.board)
            .finish_non_exhaustive()
    }
}

/// What of the lease group decides whether a node plans.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lead {
    /// Whether the node leads the lease group.
    pub leads: bool,
    /// The term it stands in.
    pub term: u64,
    /// Whether it has applied an entry of its own term.
    pub current: bool,
    /// How long ago a quorum last acknowledged it.
    pub acked: Option<Duration>,
    /// Whether it is the group's only voter: its own quorum, which sends itself no
    /// acknowledgement.
    pub alone: bool,
}

/// Whether a node that stands so in the lease group plans. It leads. It has applied
/// an entry of its own term: the state it plans on then holds everything that was
/// committed before it led, and a leader that has only been elected would plan on
/// a state behind its log. That stays so for the term: an entry that is committed
/// and not applied yet makes the state no less the leader's own. And a quorum has
/// acknowledged it within the time a lease lasts, `within`: a leader that was cut
/// off goes on believing that it leads, and would fill its log with requests that
/// never commit.
#[must_use]
pub fn led_and_current(lead: &Lead, within: Duration) -> bool {
    let heard = lead.alone || lead.acked.is_some_and(|ago| ago < within);
    lead.leads && lead.current && heard
}

/// How `raft`'s node stands in the lease group.
fn lead_of(raft: &LeaseRaft, local: RaftNodeId) -> Lead {
    use openraft::Instant;
    let metrics = raft.metrics().borrow_watched().clone();
    // The last entry it applied was written under the leader it follows, and that
    // leader's vote is committed: on the leader, an entry of its own term.
    let current = metrics.last_applied.as_ref().is_some_and(|applied| {
        metrics.vote.is_committed() && applied.committed_leader_id() == metrics.vote.leader_id()
    });
    let mut voters = metrics.membership_config.membership().voter_ids();
    Lead {
        leads: metrics.state == ServerState::Leader,
        term: metrics.current_term,
        current,
        acked: metrics.last_quorum_acked.map(|at| at.elapsed()),
        alone: voters.next() == Some(local) && voters.next().is_none(),
    }
}

/// What the task shows of itself: to tests now, and to the operations task (T10).
#[derive(Debug, Default)]
pub struct Board(Mutex<Shown>);

/// What a [`Board`] shows.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Shown {
    /// What the planner may do.
    pub mode: Mode,
    /// Whether this node plans: it leads an armed state and its state is current.
    pub plans: bool,
    /// The groups the last round left as they are, each with the reason.
    pub holds: BTreeMap<GroupId, Hold>,
    /// The groups the last set change that committed moved, each with the reason.
    pub moves: Vec<(GroupId, Why)>,
    /// How many times the task has looked: once a tick, whether it plans or not.
    pub looks: u64,
    /// How many reads were begun.
    pub reads: u64,
    /// How many requests committed.
    pub proposed: u64,
    /// How many of them were made in a tick's second round: planned on the state a
    /// seal of the same tick had left.
    pub after_seal: u64,
    /// The most groups that one set change has moved off a dead holder.
    pub most_for_dead_holder: usize,
}

impl Board {
    fn with<R>(&self, f: impl FnOnce(&mut Shown) -> R) -> R {
        f(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// What the board shows now.
    #[must_use]
    pub fn shown(&self) -> Shown {
        self.with(|shown| shown.clone())
    }

    /// Say what the planner may do, from its next round on.
    pub fn set_mode(&self, mode: Mode) {
        self.with(|shown| shown.mode = mode);
    }

    fn mode(&self) -> Mode {
        self.with(|shown| shown.mode)
    }

    /// One round's plan.
    fn show(&self, plan: &Plan) {
        self.with(|shown| {
            shown.plans = true;
            shown.holds.clone_from(&plan.holds);
        });
    }

    /// A request of the planner's has committed, in a tick's `first` round or in
    /// the one after a seal; `moves` is what it moved.
    fn committed(&self, first: bool, moves: &[(GroupId, Why)]) {
        self.with(|shown| {
            shown.proposed += 1;
            shown.after_seal += u64::from(!first);
            let dead = |(_, why): &&(GroupId, Why)| *why == Why::HolderDead;
            let for_dead = moves.iter().filter(dead).count();
            shown.most_for_dead_holder = shown.most_for_dead_holder.max(for_dead);
            if !moves.is_empty() {
                shown.moves = moves.to_vec();
            }
        });
    }

    /// This node does not plan.
    fn rest(&self) {
        self.with(|shown| {
            shown.plans = false;
            shown.holds.clear();
        });
    }
}

/// For how long each node has been as it is, each store has been known to be
/// without its fences, and each group has stood at its present lease, set and
/// chain: the counts of ticks a round is given.
#[derive(Debug, Default)]
pub(crate) struct Watch {
    pub(crate) changed: BTreeMap<RaftNodeId, u32>,
    pub(crate) unfilled: BTreeMap<RaftNodeId, u32>,
    pub(crate) stood: BTreeMap<GroupId, u32>,
    /// The nodes that lived at the tick before; `None` at a leadership's first.
    lived: Option<BTreeSet<RaftNodeId>>,
    versions: BTreeMap<GroupId, LeaseVersion>,
}

impl Watch {
    /// One tick. At the first of a leadership every node counts as just come: a
    /// new leader does not know for how long anything has stood, and waits as long
    /// as for a node that had just come or gone.
    pub(crate) fn count(
        &mut self,
        state: &LeaseMap,
        groups: GroupId,
        alive: &BTreeSet<RaftNodeId>,
        facts: &Facts,
    ) {
        match &self.lived {
            None => {
                let named = state.names().map(|(node, _)| node);
                let all = alive.iter().copied().chain(named);
                self.changed = all.map(|node| (node, 0)).collect();
            }
            Some(lived) => {
                for ago in self.changed.values_mut() {
                    *ago += 1;
                }
                for node in lived.symmetric_difference(alive) {
                    self.changed.insert(*node, 0);
                }
                self.changed.retain(|_, ago| *ago <= WATCH_TICKS);
            }
        }
        self.lived = Some(alive.clone());
        (self.unfilled).retain(|node, _| facts.filled(*node) == Some(false));
        for node in alive {
            if facts.filled(*node) == Some(false) {
                *self.unfilled.entry(*node).or_insert(0) += 1;
            }
        }
        for group in 0..groups {
            let version = state.version(group);
            if self.versions.get(&group) == Some(&version) {
                *self.stood.entry(group).or_insert(0) += 1;
            } else {
                self.versions.insert(group, version);
                self.stood.insert(group, 0);
            }
        }
    }

    /// See `state` again within a tick, after a request of the planner's own has
    /// committed: a group it changed stands from now. No tick is counted.
    pub(crate) fn restand(&mut self, state: &LeaseMap, groups: GroupId) {
        for group in 0..groups {
            let version = state.version(group);
            if self.versions.get(&group) != Some(&version) {
                self.versions.insert(group, version);
                self.stood.insert(group, 0);
            }
        }
    }

    /// Whether `alive` is the living set the last tick was counted with.
    pub(crate) fn lives(&self, alive: &BTreeSet<RaftNodeId>) -> bool {
        self.lived.as_ref() == Some(alive)
    }
}

/// What the task has said, so that it says each thing once.
#[derive(Debug, Default)]
pub(crate) struct Talk {
    /// The holds of the round before: the tick each began at, and whether it was
    /// said.
    held: BTreeMap<GroupId, (Hold, u32, bool)>,
    /// The refusals of the round before.
    refused: BTreeSet<String>,
    /// The nodes that were said to be left out.
    left_out: BTreeSet<NodeId>,
    /// The groups whose long chain was said.
    long: BTreeSet<GroupId>,
}

/// One line for the log, and whether it is a warning.
pub(crate) type Line = (bool, String);

fn groups_of(groups: &[GroupId]) -> String {
    let named: Vec<String> = groups.iter().take(NAMED).map(ToString::to_string).collect();
    let more = groups.len().saturating_sub(NAMED);
    if more > 0 {
        format!("{} and {more} more", named.join(", "))
    } else {
        named.join(", ")
    }
}

impl Talk {
    /// The lines one round has to say, at the planner's tick `tick`. A request is
    /// said with what it does, as it is proposed. A hold is said once, when it
    /// stands at a tick after the one it began at: one that is over with the next
    /// tick, as a change that waits a tick for a node is, is not worth a line, and
    /// two rounds of one tick are one tick. Its end is said once too. A chain is
    /// said when it reaches [`CHAIN_WARN`] unsealed sets. A refusal by the lease
    /// state is a fault of the planner, and is said when it begins.
    pub(crate) fn say(&mut self, plan: &Plan, state: &LeaseMap, tick: u32) -> Vec<Line> {
        let mut lines = Vec::new();
        let mut refused = BTreeSet::new();
        for (group, refusal) in &plan.refused {
            let of = group.map_or_else(|| "a request".to_owned(), |group| format!("group {group}"));
            let line = format!("planner: the lease state would refuse {of}: {refusal:?}");
            if !self.refused.contains(&line) {
                lines.push((true, line.clone()));
            }
            refused.insert(line);
        }
        self.refused = refused;
        match &plan.next {
            Some(LeaseRequest::Seal { seals }) => {
                let groups: Vec<GroupId> = seals.iter().map(|(group, _)| *group).collect();
                lines.push((
                    false,
                    format!("planner: proposes to seal groups {}", groups_of(&groups)),
                ));
            }
            Some(_) => {
                let mut by_why: BTreeMap<Why, Vec<GroupId>> = BTreeMap::new();
                for (group, why) in &plan.moves {
                    by_why.entry(*why).or_default().push(*group);
                }
                for (why, groups) in by_why {
                    let n = groups.len();
                    let groups = groups_of(&groups);
                    lines.push((
                        false,
                        format!("planner: proposes to move {n} for {why:?}: groups {groups}"),
                    ));
                }
            }
            None => {}
        }
        // Holds that began at an earlier tick and were not said yet.
        let mut began: BTreeMap<Hold, Vec<GroupId>> = BTreeMap::new();
        let mut held = BTreeMap::new();
        for (group, hold) in &plan.holds {
            let before = self.held.get(group).filter(|(was, _, _)| was == hold);
            let (since, said) = before.map_or((tick, false), |(_, since, said)| (*since, *said));
            let stands = tick > since;
            if stands && !said {
                began.entry(*hold).or_default().push(*group);
            }
            held.insert(*group, (*hold, since, said || stands));
        }
        let gone =
            |group: &GroupId, was: &Hold| held.get(group).map(|(now, _, _)| now) != Some(was);
        let ended = (self.held.iter())
            .filter(|(group, (was, _, said))| *said && gone(group, was))
            .count();
        self.held = held;
        for (hold, groups) in began {
            let n = groups.len();
            lines.push((
                true,
                format!("planner: {n} held, {hold:?}: groups {}", groups_of(&groups)),
            ));
        }
        if ended > 0 {
            lines.push((
                false,
                format!("planner: {ended} groups are held no longer, or for another reason"),
            ));
        }
        for group in 0..NUM_GROUPS {
            let chain = state.chain_len(group);
            if chain < CHAIN_WARN {
                self.long.remove(&group);
            } else if self.long.insert(group) {
                lines.push((
                    true,
                    format!("planner: group {group} has {chain} unsealed sets"),
                ));
            }
        }
        lines
    }

    /// The lines for nodes the planner may not use, each node once.
    pub(crate) fn left_out(&mut self, rejected: &[NodeId]) -> Vec<Line> {
        let mut lines = Vec::new();
        for node in rejected {
            if self.left_out.insert(node.clone()) {
                let line = format!(
                    "planner: node {} is not used: its name, or its id in the lease group, \
                     is one another node has or the lease state holds otherwise",
                    node.0
                );
                lines.push((true, line));
            }
        }
        lines
    }
}

fn log(lines: Vec<Line>) {
    for (warning, line) in lines {
        if warning {
            warn!("{line}");
        } else {
            info!("{line}");
        }
    }
}

/// What a leadership has learned. Nothing of it outlives the lead: not a read
/// that is under way, and not one that has come back and was not taken yet.
#[derive(Default)]
struct Leading {
    /// The term of the lead.
    term: u64,
    tick: u32,
    facts: Facts,
    schedule: Schedule,
    watch: Watch,
    /// The records found, by group: those of a group are replaced when a read of
    /// the group comes back, and stay true when the group moves.
    reports: BTreeMap<GroupId, Vec<Report>>,
    talk: Talk,
    /// The read under way, at most one, begun at the tick beside it.
    reading: tokio::task::JoinSet<(u32, Found)>,
    /// The nodes that were forgotten while that read was out: what it brings of
    /// them was said before their link went or came.
    stale: BTreeSet<NodeId>,
}

impl Leading {
    /// Take what a read begun at `tick` found, without what it says of the nodes
    /// that were forgotten since it began. A record stays true whatever became of
    /// the node it was read from.
    fn take(&mut self, tick: u32, mut found: Found) {
        found.copies.retain(|copy| !self.stale.contains(&copy.from));
        found.filled.retain(|(node, _)| !self.stale.contains(node));
        found.probed.retain(|node| !self.stale.contains(node));
        self.facts.take(&found);
        self.schedule.answered(tick, &found);
        for group in &found.groups {
            self.reports.remove(group);
        }
        for report in found.reports {
            self.reports.entry(report.group).or_default().push(report);
        }
    }
}

/// Lets the board rest when the task ends, by a stop or by a panic.
struct Resting<'a>(&'a Board);

impl Drop for Resting<'_> {
    fn drop(&mut self) {
        self.0.rest();
    }
}

/// Plan once a second on the lease leader of an armed state, for as long as the
/// task lives. Whoever owns the task stops it by dropping it; a read under way
/// goes with it.
///
/// Each tick is one round, or two: the plan's request is proposed and waited for,
/// and after a seal that committed one more round is planned on the new state, so
/// a set change does not wait a tick for the seal before it. Each round asks anew
/// whether this node still plans, and looks at the ring once ([`look`]).
///
/// What happens within one tick, or while a read is out, is seen at the next: the
/// planner's view is as old as its last look, and the lease state and the store
/// hold whatever it gets wrong for that.
pub async fn run_planner<T>(parts: Parts<T>)
where
    T: ReplicaTransport + Clone + 'static,
{
    let local = raft_id(&parts.local);
    let mut every = tokio::time::interval(PLAN_TICK);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // However the task ends, the board does not go on showing a node that plans.
    let _resting = Resting(&parts.board);
    let mut leading: Option<Leading> = None;
    loop {
        every.tick().await;
        parts.board.with(|shown| shown.looks += 1);
        for first in [true, false] {
            let state = parts.leases.state();
            let stands = lead_of(&parts.raft, local);
            let plans = state.is_armed() && led_and_current(&stands, LEASE_WAIT);
            // A lead that was lost and won again between two looks is another lead.
            let same = (leading.as_ref()).is_some_and(|lead| lead.term == stands.term);
            if !(plans && same) && leading.take().is_some() {
                parts.board.rest();
            }
            if !plans {
                break;
            }
            let lead = leading.get_or_insert_with(|| Leading {
                term: stands.term,
                ..Leading::default()
            });
            let Some(planned) = look(&parts, lead, &state, first) else {
                break;
            };
            parts.board.show(&planned);
            log(lead.talk.say(&planned, &state, lead.tick));
            let Some(request) = planned.next else {
                break;
            };
            let seals = matches!(request, LeaseRequest::Seal { .. });
            match tokio::time::timeout(PROPOSE_WAIT, propose(&parts.raft, request)).await {
                Ok(Ok(_)) => parts.board.committed(first, &planned.moves),
                Ok(Err(error)) => {
                    warn!(%error, "planner: the lease group did not take a request");
                    break;
                }
                Err(_) => {
                    warn!("planner: a request has not committed in {PROPOSE_WAIT:?}");
                    break;
                }
            }
            if !seals {
                break;
            }
        }
    }
}

/// One round: look at the ring once, and plan by it. Who lives and the order in
/// which nodes are taken for a set come from one look, so that a node that left the
/// ring between two looks is not taken for a live member that the ring no longer
/// wishes for.
///
/// The `first` round of a tick counts the tick: it sees the links, takes the read
/// that came back, begins the one that is due, and counts for how long things have
/// stood. A second round counts nothing. It plans only where the same nodes live
/// as at the first, since a node that came or went in between has to be counted
/// by a tick before a change leans on it; then `None`.
fn look<T>(parts: &Parts<T>, lead: &mut Leading, state: &LeaseMap, first: bool) -> Option<Plan>
where
    T: ReplicaTransport + Clone + 'static,
{
    let ring = parts
        .placement
        .read()
        .unwrap_or_else(PoisonError::into_inner);
    let (alive, rejected) = live_nodes(&ring.members(), state);
    let living: BTreeSet<RaftNodeId> = alive.keys().copied().collect();
    if first {
        lead.tick += 1;
        log(lead.talk.left_out(&rejected));
        let link = |node: &NodeId| {
            if *node == parts.local {
                Some(0)
            } else {
                parts.transport.link(node)
            }
        };
        let linked: BTreeMap<NodeId, u64> = (alive.values())
            .filter_map(|node| link(node).map(|count| (node.clone(), count)))
            .collect();
        let forgotten = lead.schedule.observe(&linked, &mut lead.facts);
        lead.stale.extend(forgotten);
        while let Some(done) = lead.reading.try_join_next() {
            match done {
                Ok((tick, found)) => lead.take(tick, found),
                // The next read that is due asks again.
                Err(fault) => warn!(%fault, "planner: a read ended without what it found"),
            }
        }
        if lead.reading.is_empty() {
            // The next read begins after everything that was forgotten.
            lead.stale.clear();
            let tick = lead.tick;
            if let Some(ask) = lead.schedule.due(tick, state, NUM_GROUPS, &lead.facts) {
                let (transport, own) = (parts.transport.clone(), parts.own.clone());
                let (local, state) = (parts.local.clone(), state.clone());
                (lead.reading).spawn(async move {
                    (tick, read(&transport, &own, &local, &state, &ask).await)
                });
                parts.board.with(|shown| shown.reads += 1);
            }
        }
        lead.watch.count(state, NUM_GROUPS, &living, &lead.facts);
    } else if lead.watch.lives(&living) {
        lead.watch.restand(state, NUM_GROUPS);
    } else {
        return None;
    }
    let fed = raft_view(&parts.raft).fed;
    let leaving: BTreeSet<RaftNodeId> = (parts.leaving)().iter().map(raft_id).collect();
    let reports: Vec<Report> = lead.reports.values().flatten().cloned().collect();
    let order = |group: GroupId| -> Vec<RaftNodeId> {
        ring.order_for_agreed_sets(group)
            .iter()
            .map(raft_id)
            .collect()
    };
    Some(plan(&Round {
        look: Look {
            state,
            alive: &alive,
            fed: &fed,
            facts: &lead.facts,
            leaving: &leaving,
        },
        groups: NUM_GROUPS,
        reports: &reports,
        order: &order,
        changed: &lead.watch.changed,
        unfilled: &lead.watch.unfilled,
        stood: &lead.watch.stood,
        mode: parts.board.mode(),
        founding: parts.founding,
    }))
}

#[cfg(test)]
mod tests {
    use super::{led_and_current, Board, Lead, Leading, Talk, Watch, WATCH_TICKS};
    use crate::cluster_log::CopyFacts;
    use crate::cluster_store::{CopyReport, Report};
    use crate::lease_raft::{LeaseMap, LeaseRequest, RaftNodeId, Refusal, SetChange};
    use crate::node_registry::raft_id;
    use crate::planner::reads::Found;
    use crate::planner::rule::{
        patience, Hold, Plan, Why, CHAIN_WARN, DEAD_HOLDER_STOP, PATIENCE_TICKS, SETTLED_TICKS,
    };
    use crate::planner::Facts;
    use crate::NodeId;
    use std::collections::{BTreeMap, BTreeSet};
    use std::time::Duration;

    const LEASE: Duration = Duration::from_secs(3);

    fn leading() -> Lead {
        Lead {
            leads: true,
            term: 3,
            current: true,
            acked: Some(Duration::from_millis(200)),
            alone: false,
        }
    }

    /// A node plans where it leads, has applied an entry of its own term and was
    /// acknowledged by a quorum within a lease's time; each of the three alone
    /// keeps it from planning.
    #[test]
    fn a_node_plans_where_it_leads_a_current_state_and_is_heard() {
        assert!(led_and_current(&leading(), LEASE));
        let follows = Lead {
            leads: false,
            ..leading()
        };
        assert!(!led_and_current(&follows, LEASE));
        // Elected, and no entry of its own term applied yet: the state it has
        // applied may lie behind what the leader before it committed.
        let elected = Lead {
            current: false,
            ..leading()
        };
        assert!(!led_and_current(&elected, LEASE));
        // Cut off: it still believes that it leads.
        let cut = Lead {
            acked: Some(LEASE),
            ..leading()
        };
        assert!(!led_and_current(&cut, LEASE));
        let never = Lead {
            acked: None,
            ..leading()
        };
        assert!(!led_and_current(&never, LEASE));
    }

    /// A node that is its group's only voter is its own quorum and gets no
    /// acknowledgement: it plans without one. An entry of its own term it still
    /// needs.
    #[test]
    fn a_sole_voter_leads_without_an_acknowledgement() {
        let alone = Lead {
            acked: None,
            alone: true,
            ..leading()
        };
        assert!(led_and_current(&alone, LEASE));
        let elected = Lead {
            current: false,
            ..alone
        };
        assert!(!led_and_current(&elected, LEASE));
    }

    fn set(ids: &[RaftNodeId]) -> BTreeSet<RaftNodeId> {
        ids.iter().copied().collect()
    }

    /// One group, armed: 1 holds it over [1, 2].
    fn state() -> LeaseMap {
        let mut state = LeaseMap::new();
        state.apply(&LeaseRequest::Assign { group: 0, node: 1 });
        state.apply(&LeaseRequest::Arm {
            at: state.high_epoch(),
            names: vec![(1, "one".to_owned()), (2, "two".to_owned())],
            sets: vec![(0, vec![1, 2])],
        });
        state
    }

    /// A new leader does not know for how long anything has stood: at its first
    /// tick every node, the dead ones the state names too, counts as just come.
    /// From then on a node's count grows by one a tick, starts anew when the node
    /// comes or goes, and is let go of when no wait of the rule is as long.
    #[test]
    fn a_new_leader_counts_every_node_as_just_come() {
        let (state, facts) = (state(), Facts::default());
        let mut watch = Watch::default();
        // 2 is dead at the start; 3 lives and is named by nothing.
        watch.count(&state, 1, &set(&[1, 3]), &facts);
        assert_eq!(watch.changed, BTreeMap::from([(1, 0), (2, 0), (3, 0)]));
        for _ in 0..SETTLED_TICKS {
            watch.count(&state, 1, &set(&[1, 3]), &facts);
        }
        assert_eq!(watch.changed[&1], SETTLED_TICKS);
        watch.count(&state, 1, &set(&[1, 2, 3]), &facts);
        assert_eq!(
            (watch.changed[&2], watch.changed[&1]),
            (0, SETTLED_TICKS + 1)
        );
        watch.count(&state, 1, &set(&[1, 2]), &facts);
        assert_eq!((watch.changed[&3], watch.changed[&2]), (0, 1));
        for _ in 0..=WATCH_TICKS {
            watch.count(&state, 1, &set(&[1, 2]), &facts);
        }
        assert_eq!(watch.changed, BTreeMap::new());
    }

    /// A node's coming or going is kept for longer than any wait of the rule for a
    /// view that stands, or a node that changed would count as one that had not.
    #[test]
    fn a_change_is_kept_for_longer_than_the_rule_ever_waits() {
        assert!(WATCH_TICKS > patience(DEAD_HOLDER_STOP));
    }

    /// A store known to be without its fences is counted for as long as that is
    /// known, and the count is let go of when the fences are known to be there, or
    /// when nothing is known of the store any more.
    #[test]
    fn a_store_without_fences_is_counted_for_as_long_as_that_is_known() {
        let state = state();
        let mut facts = Facts::default();
        let mut watch = Watch::default();
        facts.learn_filled(2, false);
        for _ in 0..PATIENCE_TICKS {
            watch.count(&state, 1, &set(&[1, 2]), &facts);
        }
        assert_eq!(watch.unfilled, BTreeMap::from([(2, PATIENCE_TICKS)]));
        facts.learn_filled(2, true);
        watch.count(&state, 1, &set(&[1, 2]), &facts);
        assert_eq!(watch.unfilled, BTreeMap::new());
        facts.learn_filled(2, false);
        watch.count(&state, 1, &set(&[1, 2]), &facts);
        facts.forget(2);
        watch.count(&state, 1, &set(&[1, 2]), &facts);
        assert_eq!(watch.unfilled, BTreeMap::new());
    }

    /// A group's count is of the ticks it has stood at one lease, set and chain: a
    /// set change and a seal each start it anew. A second look within a tick, after
    /// a request of the planner's own, starts the count of a group that changed
    /// anew as well, and counts no tick for the others.
    #[test]
    fn a_group_is_counted_for_as_long_as_it_stands() {
        let mut state = state();
        let facts = Facts::default();
        let mut watch = Watch::default();
        for _ in 0..PATIENCE_TICKS + 5 {
            watch.count(&state, 2, &set(&[1, 2]), &facts);
        }
        assert_eq!(watch.stood[&0], PATIENCE_TICKS + 4);
        let epoch = state.get(0).expect("a lease").epoch;
        state.apply(&LeaseRequest::Seal {
            seals: vec![(0, epoch)],
        });
        // Within the tick: the sealed group stands from now, the other as it did.
        watch.restand(&state, 2);
        assert_eq!((watch.stood[&0], watch.stood[&1]), (0, PATIENCE_TICKS + 4));
        watch.count(&state, 2, &set(&[1, 2]), &facts);
        assert_eq!((watch.stood[&0], watch.stood[&1]), (1, PATIENCE_TICKS + 5));
        state.apply(&LeaseRequest::Place {
            names: vec![(1, "one".to_owned()), (2, "two".to_owned())],
            changes: vec![SetChange {
                group: 0,
                expect: epoch,
                set: vec![2, 1],
            }],
        });
        watch.count(&state, 2, &set(&[1, 2]), &facts);
        assert_eq!(watch.stood[&0], 0);
        assert!(watch.lives(&set(&[1, 2])) && !watch.lives(&set(&[1])));
    }

    fn held(holds: &[(u64, Hold)]) -> Plan {
        Plan {
            holds: holds.iter().copied().collect(),
            ..Plan::default()
        }
    }

    /// A hold is said once, when it stands at the tick after it began, with the
    /// groups it holds. One that is over with the next tick is never said, and two
    /// rounds of one tick are one tick. The end of a hold that was said is said
    /// once, also where the group is then held for another reason.
    #[test]
    fn a_hold_is_said_once_it_has_stood_and_once_when_it_ends() {
        let state = state();
        let mut talk = Talk::default();
        let unread = held(&[
            (0, Hold::Unread(7)),
            (1, Hold::Unread(7)),
            (2, Hold::Due(Why::HolderDead)),
        ]);
        assert_eq!(talk.say(&unread, &state, 1), []);
        // A second round of the same tick: nothing has stood yet.
        assert_eq!(talk.say(&unread, &state, 1), []);
        // The change that was due is made; the two others still stand.
        let stands = held(&[(0, Hold::Unread(7)), (1, Hold::Unread(7))]);
        let lines = talk.say(&stands, &state, 2);
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].0 && lines[0].1.contains("2 held, Unread(7): groups 0, 1"),
            "{lines:?}"
        );
        assert_eq!(talk.say(&stands, &state, 3), []);
        // One is held no longer, the other for another reason.
        let other = held(&[(1, Hold::NoWriteQuorum)]);
        let lines = talk.say(&other, &state, 4);
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            !lines[0].0 && lines[0].1.contains("2 groups are held no longer"),
            "{lines:?}"
        );
        let lines = talk.say(&other, &state, 5);
        assert!(
            lines.len() == 1 && lines[0].1.contains("1 held, NoWriteQuorum: groups 1"),
            "{lines:?}"
        );
        assert_eq!(talk.say(&Plan::default(), &state, 6).len(), 1);
        assert_eq!(talk.say(&Plan::default(), &state, 7), []);
    }

    /// A request is said with what it does, a refusal by the lease state when it
    /// begins and not at every tick it lasts, and a chain once when it reaches
    /// eight unsealed sets.
    #[test]
    fn a_request_a_refusal_and_a_long_chain_are_said() {
        let mut state = state();
        let mut talk = Talk::default();
        let moves = Plan {
            next: Some(LeaseRequest::Place {
                names: Vec::new(),
                changes: Vec::new(),
            }),
            moves: vec![
                (3, Why::HolderDead),
                (5, Why::Rebalance),
                (9, Why::HolderDead),
            ],
            refused: vec![(Some(4), Refusal::NamesFull)],
            ..Plan::default()
        };
        let lines: Vec<String> = talk
            .say(&moves, &state, 1)
            .into_iter()
            .map(|line| line.1)
            .collect();
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert!(
            lines[0].contains("would refuse group 4: NamesFull"),
            "{lines:?}"
        );
        assert!(
            lines[1].contains("move 2 for HolderDead: groups 3, 9"),
            "{lines:?}"
        );
        assert!(
            lines[2].contains("move 1 for Rebalance: groups 5"),
            "{lines:?}"
        );
        let refused = Plan {
            refused: vec![(Some(4), Refusal::NamesFull)],
            ..Plan::default()
        };
        assert_eq!(talk.say(&refused, &state, 2), []);
        assert_eq!(talk.say(&Plan::default(), &state, 3), []);
        assert_eq!(talk.say(&refused, &state, 4).len(), 1);
        let names = vec![(1, "one".to_owned()), (2, "two".to_owned())];
        while state.chain_len(0) < CHAIN_WARN {
            let (holder, epoch) = state
                .get(0)
                .map(|lease| (lease.holder, lease.epoch))
                .expect("a lease");
            let change = SetChange {
                group: 0,
                expect: epoch,
                set: vec![3 - holder, holder],
            };
            assert_eq!(talk.say(&Plan::default(), &state, 5), []);
            state.apply(&LeaseRequest::Place {
                names: names.clone(),
                changes: vec![change],
            });
        }
        let lines = talk.say(&Plan::default(), &state, 6);
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].0 && lines[0].1.contains("group 0 has 8 unsealed sets"),
            "{lines:?}"
        );
        assert_eq!(talk.say(&Plan::default(), &state, 7), []);
    }

    /// A node the planner may not use is said once.
    #[test]
    fn a_node_that_is_left_out_is_said_once() {
        let mut talk = Talk::default();
        let twins = [NodeId("x".to_owned()), NodeId("y".to_owned())];
        assert_eq!(talk.left_out(&twins).len(), 2);
        assert_eq!(talk.left_out(&twins), []);
    }

    fn node(name: &str) -> NodeId {
        NodeId(name.to_owned())
    }

    fn report(group: u64, epoch: u64) -> Report {
        Report {
            group,
            epoch,
            from: node("a"),
        }
    }

    /// The records of a group are those of its last read: a read of the group
    /// replaces them, with nothing where it found none, and the records of a
    /// group that was not read stay.
    #[tokio::test]
    async fn the_records_of_a_group_are_those_of_its_last_read() {
        let mut lead = Leading::default();
        let first = Found {
            groups: vec![1, 2],
            reports: vec![report(1, 5), report(2, 6)],
            ..Found::default()
        };
        lead.take(1, first);
        let second = Found {
            groups: vec![1],
            reports: vec![report(1, 9)],
            ..Found::default()
        };
        lead.take(3, second);
        assert_eq!(lead.reports[&1], [report(1, 9)]);
        assert_eq!(lead.reports[&2], [report(2, 6)]);
        let none = Found {
            groups: vec![2],
            ..Found::default()
        };
        lead.take(5, none);
        assert_eq!(lead.reports.get(&2), None);
    }

    /// A node that was forgotten while a read was out, because its link went or
    /// came, may have started again with another store. What the read brings of
    /// it was said before, and is not taken; the records it held are.
    #[tokio::test]
    async fn what_a_read_brings_of_a_node_forgotten_meanwhile_is_not_taken() {
        let mut lead = Leading::default();
        lead.stale.insert(node("b"));
        let facts = CopyFacts {
            filled: true,
            start: 2,
            stamp: BTreeSet::new(),
        };
        let found = Found {
            groups: vec![1],
            reports: vec![Report {
                group: 1,
                epoch: 5,
                from: node("b"),
            }],
            copies: ["a", "b"]
                .map(|name| CopyReport {
                    group: 1,
                    from: node(name),
                    facts: Some(facts.clone()),
                })
                .to_vec(),
            probed: vec![node("b")],
            filled: vec![(node("b"), true)],
        };
        lead.take(1, found);
        assert_eq!(lead.facts.copy(1, raft_id(&node("a"))), Some(&facts));
        assert_eq!(lead.facts.copy(1, raft_id(&node("b"))), None);
        assert_eq!(lead.facts.filled(raft_id(&node("b"))), None);
        assert_eq!(lead.reports[&1].len(), 1);
    }

    /// What the board counts of the requests that committed: each of them, those
    /// of a round after a seal, and the most groups that one of them moved off a
    /// dead holder. A move for another reason does not count there, a smaller
    /// change later does not lower it, and a request that moved nothing leaves the
    /// last moves as they were.
    #[test]
    fn the_board_counts_what_committed() {
        let board = Board::default();
        let dead = [(1, Why::HolderDead), (2, Why::HolderDead)];
        let mixed = [
            (3, Why::Rebalance),
            (4, Why::HolderDead),
            (5, Why::Widen),
            (6, Why::MemberDead),
        ];
        board.committed(true, &dead);
        board.committed(false, &mixed);
        board.committed(false, &[]);
        let shown = board.shown();
        assert_eq!((shown.proposed, shown.after_seal), (3, 2));
        assert_eq!(shown.most_for_dead_holder, 2);
        assert_eq!(shown.moves, mixed);
    }
}
