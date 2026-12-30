//! Reconciling SWIM membership into the lease group's openraft voter set
//! ([ADR 0007](../../../docs/adr/0007-durable-store-integration.md) §2, workstream
//! E step 4d).
//!
//! The lease consensus group needs an explicit voter set; SWIM gives a
//! weakly-consistent, churning membership. This module is the policy that drives one
//! from the other:
//!
//! - **Pure decision** ([`MembershipReconciler::decide`]): given the current raft
//!   view and the `eligible` member set (the `Alive`, admitted members, mapped to
//!   [`RaftNodeId`](crate::lease_raft::RaftNodeId)), return the [`MembershipAction`]
//!   to take. **The founder bootstraps** (with itself); the elected leader then grows
//!   membership. Only the **leader** reconciles afterwards, and only once a prior change
//!   has settled (no overlapping joint-consensus changes). A non-leader /
//!   not-yet-bootstrapped node does nothing — the leader pulls it in as a learner.
//! - **Executor** ([`apply_action`]): perform the action against the raft handle
//!   (`initialize` / `add_learner` + `change_membership`).
//! - **View** ([`raft_view`]): read the current state from the raft's metrics.
//!
//! **Bounded voters** ([ADR 0021](../../../docs/adr/0021-bounded-lease-voters.md)): the
//! voter set is capped at a small `N` ([`target_voters`], sticky vacancy-fill); every
//! other eligible member joins as a non-voting *learner* that still receives the committed
//! lease log and can own/serve placement groups. So consensus cost (quorum, election size)
//! stays fixed as the cluster grows, and cluster membership is decoupled from voting.
//!
//! The caller (the live driver, step 4f) computes the eligible set from SWIM, reads
//! [`raft_view`], calls [`decide`](MembershipReconciler::decide), and applies the
//! result — **debounced** so a flapping member does not churn the voter set. Keeping
//! `decide` pure makes the policy exhaustively unit-testable without a cluster.

use crate::lease_group::{leased, LeaseRaft};
use crate::lease_raft::{LeaseConfig, RaftNodeId};
use crate::lease_store::LeaseStore;
use openraft::async_runtime::WatchReceiver;
use openraft::{BasicNode, ChangeMembers, ServerState};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

/// What to do to bring the lease group toward the desired membership.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MembershipAction {
    /// Nothing to do.
    None,
    /// This node should bootstrap the group with `voters` (just itself).
    Initialize(BTreeSet<RaftNodeId>),
    /// This node (the leader) should drive the group toward `target_voters` (the
    /// bounded, sticky voter set, ADR 0021), first adding `add_as_learner` (eligible
    /// members not yet known to the group) as learners so the committed lease log reaches
    /// them and any filling a voter vacancy can be promoted. A voter dropped from the set
    /// is **retained as a learner** (it keeps the log), not removed.
    Reconcile {
        /// The bounded target voter set (≤ `N`).
        target_voters: BTreeSet<RaftNodeId>,
        /// Eligible members not yet in the group — added as learners first.
        add_as_learner: BTreeSet<RaftNodeId>,
    },
    /// This node (the leader) should remove `departed` members — nodes still in the group
    /// as learners that have left the cluster — from membership entirely.
    Drop(BTreeSet<RaftNodeId>),
    /// This node (the leader) should write the second entry of a change of voters
    /// that was left after its first, so that the group decides by these voters
    /// alone ([`RaftView::unfinished`]).
    Complete(BTreeSet<RaftNodeId>),
}

/// What `action` becomes while the lease state names the nodes of `named` (ADR
/// 0094, the choices of task T9, 3): a node that a set or an unsealed earlier set
/// still names is not removed from the lease group, though it has left the cluster.
/// It stays a learner, so the lease log reaches it when it is back. A node buried by
/// mistake, with its links up, would otherwise take no fence until it was taken in
/// again, and a holder that could not fence it could not serve. A voter among them
/// is demoted as before; only the removal waits, for the seal that takes away the
/// last set that names the node.
///
/// A state that is not armed names nobody, and every action is the one decided.
#[must_use]
pub fn keep_named(action: MembershipAction, named: &BTreeSet<RaftNodeId>) -> MembershipAction {
    let MembershipAction::Drop(departed) = action else {
        return action;
    };
    let departed: BTreeSet<RaftNodeId> = departed.difference(named).copied().collect();
    if departed.is_empty() {
        MembershipAction::None
    } else {
        MembershipAction::Drop(departed)
    }
}

/// What the driver does about the lease group's members in one tick ([`step`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Step {
    /// The action to apply.
    pub action: MembershipAction,
    /// The members whose lease log may start over ([`StartOver`]).
    pub start_over: BTreeSet<RaftNodeId>,
}

/// One tick's decision about the lease group's members: what the reconciler decides
/// for `view`, `desired` and `domains`, with the nodes that the lease state `leases`
/// names kept ([`keep_named`]).
///
/// With it, the members whose log may start over: on the leader, every non-voter
/// that the lease state names. Such a node stays a member while it is away. When it
/// comes back under its name with its lease log lost, it is the same member to the
/// leader, which holds an acknowledgement of it from before, and the library takes
/// a log that is shorter than what was acknowledged for a fault unless it was told
/// to allow it. Before a named node stayed, it left the group and came back as a
/// new member, and was fed from the first entry. A non-voter counts in no decision
/// of the group, so nothing that was decided leans on what it had acknowledged. A
/// voter is another matter and is not among these, and neither is a node that the
/// action decided here makes a voter: the leader keeps what it was told about a
/// member across the change that promotes it. Only a `Reconcile` makes a non-voter a
/// voter. A change that is being completed has made its new voters voters already,
/// in the view this goes by. An action that came to add voters in another way would
/// need the same care here.
#[must_use]
pub fn step(
    reconciler: &MembershipReconciler,
    view: &RaftView,
    desired: &BTreeSet<RaftNodeId>,
    domains: &BTreeMap<RaftNodeId, FailureDomain>,
    leases: &LeaseStore,
) -> Step {
    let named: BTreeSet<RaftNodeId> = leases.node_names().into_keys().collect();
    let action = keep_named(
        reconciler.decide_with_domains(view, desired, domains),
        &named,
    );
    let promoted = match &action {
        MembershipAction::Reconcile { target_voters, .. } => Some(target_voters),
        _ => None,
    };
    let stays = |node: &&RaftNodeId| {
        named.contains(node) && !promoted.is_some_and(|voters| voters.contains(node))
    };
    let learners = view.nodes.difference(&view.voters);
    let start_over = if view.is_leader {
        learners.filter(stays).copied().collect()
    } else {
        BTreeSet::new()
    };
    Step { action, start_over }
}

/// How long the driver waits for the lease group to take note of the members whose
/// log may start over.
pub const START_OVER_WAIT: Duration = Duration::from_secs(1);

// A step reads the group's voters once and then tells the lease group, within this
// wait ([`apply_step`]). No node is to lose the lead and win it again in that time,
// with a node made a voter between: one election alone takes longer.
const _: () = assert!(
    START_OVER_WAIT.as_millis() < crate::lease_group::ELECTION_TIMEOUT_MIN_MS as u128,
    "a step's tellings must end before an election can"
);

/// What the lease group answered when it was told whether a member's lease log may
/// start over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Told {
    /// It took note.
    Noted,
    /// It holds no such leave and can hold none: this node does not lead, or the
    /// node is no member.
    Nothing,
    /// No answer in time, or the lease group's task has ended: what it holds is not
    /// known.
    Unknown,
}

/// Which members' lease log this node's driver has let start over.
///
/// The leader keeps such a permission until a log that started over uses it up, and
/// keeps it across a change of the group's members. So the driver takes back, at
/// every tick, each one it gave that the tick's step no longer names: the node is a
/// voter now, or about to be made one, or the lease state names it no longer, or
/// this node does not lead. A leave whose taking back got no answer is taken back
/// again at the next tick, and until it is, no action that makes its node a voter is
/// applied ([`apply_step`]). A voter's log is never let start over by a permission
/// its node was given as a non-voter.
#[derive(Debug, Default)]
pub struct StartOver {
    given: BTreeSet<RaftNodeId>,
    /// For how many steps in a row the step's action has been held back.
    held_for: u32,
}

impl StartOver {
    /// Let the lease log of each of `nodes` start over, once, and take the
    /// permission back from every node that had it and is not among them. When a
    /// node that has it next answers with a log shorter than what this leader holds
    /// as acknowledged, the leader feeds it from where the node is, and the
    /// permission is used up; it is given again at the next tick. A call on a node
    /// that does not lead changes nothing, and a new leader holds no permission
    /// until its own driver has given one.
    ///
    /// Gives the nodes whose leave may still stand though it was to be taken back:
    /// the lease group did not answer within [`START_OVER_WAIT`], counted for the
    /// whole tick.
    #[must_use]
    pub async fn tick(
        &mut self,
        raft: &LeaseRaft,
        nodes: &BTreeSet<RaftNodeId>,
    ) -> BTreeSet<RaftNodeId> {
        let answers = self.tell(raft, nodes, START_OVER_WAIT).await;
        self.heard(nodes, &answers)
    }

    /// Tell the lease group what a tick that names `nodes` has to tell it
    /// ([`tellings`](Self::tellings)), and give each telling with its answer. All of
    /// it within `wait`: a telling that is not answered by then is not known to
    /// have been heard, and neither is any after it.
    async fn tell(
        &self,
        raft: &LeaseRaft,
        nodes: &BTreeSet<RaftNodeId>,
        wait: Duration,
    ) -> Vec<((RaftNodeId, bool), Told)> {
        let trigger = raft.trigger();
        let deadline = tokio::time::Instant::now() + wait;
        let mut answers = Vec::new();
        for (node, allow) in self.tellings(nodes) {
            let told = trigger.allow_next_revert(&node, allow);
            let answer = match tokio::time::timeout_at(deadline, told).await {
                Ok(Ok(Ok(()))) => Told::Noted,
                Ok(Ok(Err(refused))) => {
                    tracing::debug!(node, allow, %refused, "lease group: no leave to start over");
                    Told::Nothing
                }
                Ok(Err(_)) | Err(_) => {
                    tracing::debug!(node, allow, "lease group: no answer on a log's start");
                    Told::Unknown
                }
            };
            answers.push(((node, allow), answer));
        }
        answers
    }

    /// What the lease group is to be told in a tick that names `nodes`, in order:
    /// each leave to take back, then each to give, so that what little time a tick
    /// has goes to the taking back first.
    fn tellings(&self, nodes: &BTreeSet<RaftNodeId>) -> Vec<(RaftNodeId, bool)> {
        let taken = self.given.difference(nodes).map(|node| (*node, false));
        let given = nodes.iter().map(|node| (*node, true));
        taken.chain(given).collect()
    }

    /// Take note of the lease group's `answers` to a tick's tellings, and give the
    /// nodes whose leave may still stand though it was to be taken back. Those are
    /// kept, to be taken back again. A node that was to be given a leave is kept
    /// whatever the answer: a telling that got no answer may have been heard.
    fn heard(
        &mut self,
        nodes: &BTreeSet<RaftNodeId>,
        answers: &[((RaftNodeId, bool), Told)],
    ) -> BTreeSet<RaftNodeId> {
        let lost =
            |((_, allow), told): &&((RaftNodeId, bool), Told)| !allow && *told == Told::Unknown;
        let unsure: BTreeSet<RaftNodeId> = (answers.iter().filter(lost))
            .map(|((node, _), _)| *node)
            .collect();
        self.given = nodes.union(&unsure).copied().collect();
        unsure
    }
}

/// What became of one step of the driver ([`apply_step`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Applied {
    /// The step's action was applied.
    Done,
    /// The action was not applied in this tick: it makes one of these nodes a
    /// voter, and the leave each had for its log to start over may still stand.
    Held(BTreeSet<RaftNodeId>),
}

/// Do what one step of the driver says about the lease group's members: tell the
/// lease group whose log may start over, taking back the leaves that are due
/// ([`StartOver::tick`]), and then apply the step's action.
///
/// The action is not applied while a node it makes a voter may still hold a leave
/// ([`promotes`]): the taking back got no answer. Nothing of the action is applied
/// then, also not the part that concerns other nodes, and it is decided anew at the
/// next tick, when the leave is asked for again. That lasts for as long as the lease
/// group does not answer within [`START_OVER_WAIT`], which a group that works does.
/// The hold is said when it begins, as a warning every [`HOLD_WARN_EVERY`] steps
/// that it lasts, since a lease group too slow to answer for that long holds back
/// the removal of a dead voter as well, and once when a step is no longer held,
/// whatever that step then does.
///
/// # Errors
/// What [`apply_action`] gives for the step's action.
pub async fn apply_step(
    raft: &LeaseRaft,
    start_over: &mut StartOver,
    step: &Step,
) -> Result<Applied, MembershipError> {
    // A leave goes to no node that votes now. The step was decided on a view from
    // the top of the driver's tick, and the driver has waited since: had this node
    // lost the lead and won it again meanwhile, with the node made a voter under
    // the leader between, the step would name a voter, and the lease group gives a
    // leave to whoever it is asked for. What is left is the time of the tellings
    // themselves, a second at the most, in which no election ends: one takes a
    // second and a half at the least.
    let votes = raft_view(raft).voters;
    let may = step.start_over.difference(&votes).copied().collect();
    let unsure = start_over.tick(raft, &may).await;
    if !promotes(&step.action, &unsure, &raft_view(raft).voters) {
        let waited = std::mem::take(&mut start_over.held_for);
        if waited > 0 {
            tracing::info!(
                waited,
                ?unsure,
                action = ?step.action,
                "lease group: no change of voters is held back any more"
            );
        }
        return apply_action(raft, &step.action)
            .await
            .map(|()| Applied::Done);
    }
    start_over.held_for += 1;
    let waited = start_over.held_for;
    if waited == 1 {
        tracing::info!(
            ?unsure,
            "lease group: a change of voters waits while a leave for a member's log to \
             start over may stand; it goes on when the leave is taken back"
        );
    } else if waited.is_multiple_of(HOLD_WARN_EVERY) {
        tracing::warn!(
            ?unsure,
            waited,
            "lease group: a change of voters still waits for the lease group to answer \
             that a leave is taken back; no voter is added or removed meanwhile"
        );
    }
    Ok(Applied::Held(unsure))
}

/// Every how many steps a hold that lasts is said again, as a warning.
pub const HOLD_WARN_EVERY: u32 = 10;

/// Whether `action` makes one of `nodes` a voter that is not among `voters`, the
/// group's voters now: a change of voters to a set with such a node in it. A node
/// that votes already is made a voter by nothing, and the leave that may stand for
/// it by this driver's books is asked for again all the same. A change that is
/// being completed makes no voter either: the nodes it is on its way to vote since
/// its first entry, which went through this gate.
///
/// So a change of voters around an unsure node that votes is not held, a removal of
/// other voters neither, though the node weighs more among fewer. No leave stands
/// for it at the lease group: a leave is given to a node that does not vote
/// ([`apply_step`]), this driver makes a node a voter only after the group has
/// answered that the leave is taken back, and a leader that is elected holds none.
/// Such a node was made a voter under another leader, and the books are behind.
/// Holding the removal would keep a dead voter in the quorum for as long as the
/// group does not answer, and take no leave away.
#[must_use]
pub fn promotes(
    action: &MembershipAction,
    nodes: &BTreeSet<RaftNodeId>,
    voters: &BTreeSet<RaftNodeId>,
) -> bool {
    match action {
        MembershipAction::Reconcile { target_voters, .. } => {
            let made = |node: &&RaftNodeId| nodes.contains(node) && !voters.contains(node);
            target_voters.iter().any(|node| made(&node))
        }
        MembershipAction::None
        | MembershipAction::Initialize(_)
        | MembershipAction::Drop(_)
        | MembershipAction::Complete(_) => false,
    }
}

/// A snapshot of the local raft node's membership-relevant state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RaftView {
    /// Whether the group has been initialized (has a voter set).
    pub initialized: bool,
    /// Whether this node is the current leader (only the leader changes membership).
    pub is_leader: bool,
    /// Whether a membership change is still in flight: the group stands between two
    /// sets of voters, or the last membership that committed is such a one and the
    /// entry that settles it is written and not committed yet. The leader must not
    /// propose another change until it settles, or openraft rejects it ("already
    /// undergoing a configuration change") — see
    /// [ADR 0026](../../../docs/adr/0026-lease-timing-durable-storage.md) §2.
    pub changing: bool,
    /// The current voter set.
    pub voters: BTreeSet<RaftNodeId>,
    /// All nodes currently in the group — voters **and** learners. Lets the policy tell a
    /// new eligible member (add as learner) from a departed one (drop), since under ADR
    /// 0021 most members are non-voting learners.
    pub nodes: BTreeSet<RaftNodeId>,
    /// The voters a change of voters is on its way to, where the change has been left
    /// between its two entries: the first is committed and the second is not written.
    /// `None` for a settled group, and while the first entry has not committed yet.
    pub unfinished: Option<BTreeSet<RaftNodeId>>,
    /// The nodes this leader's replication has reached: this node, and
    /// every other whose acknowledgement covers the membership the group has now
    /// and is within the configured lag of the leader's last entry. Empty on a node
    /// that does not lead. A member of the group that is not among them is not made
    /// a voter. It is what this leader has recorded, and no proof of what a node
    /// holds now: the record of a node that lost its log under the same leader
    /// stands as it was.
    pub caught_up: BTreeSet<RaftNodeId>,
    /// The nodes that follow this leader's log: this node, and every other that has
    /// acknowledged an entry of it and is within the configured lag. Empty on a node
    /// that does not lead. A lease is given only to one of these. It asks less than
    /// [`caught_up`](Self::caught_up): right after a membership change the voters
    /// have acknowledged the new membership and most learners have not yet, and a
    /// learner that follows the log gets to a lease committed now as it gets to that
    /// membership. Held to the stricter rule, the groups of a failed node would wait
    /// a tick for their new holders. Like `caught_up` it is this leader's record of
    /// past acknowledgements and no proof that a node answers now: one that
    /// acknowledged and then went silent stays in it until the log has grown past
    /// the lag, and is given leases meanwhile, as every member was before.
    pub fed: BTreeSet<RaftNodeId>,
}

/// A node's **failure domain** — an operator-supplied rack / zone / availability-zone label
/// (ADR 0016 T4). Voter selection spreads the bounded set across distinct domains so losing a
/// whole domain cannot, on its own, take quorum. A node with no label is treated as its **own
/// singleton domain**, so an entirely unlabelled cluster behaves exactly as the id-ordered
/// vacancy-fill did before domains existed.
pub type FailureDomain = String;

/// How many members of `set` already share `id`'s failure domain. An unlabelled node is its own
/// singleton domain (load 0), which is what makes the unlabelled case fall straight back to the
/// lowest-id ordering.
fn domain_load(
    set: &BTreeSet<RaftNodeId>,
    id: RaftNodeId,
    domains: &BTreeMap<RaftNodeId, FailureDomain>,
) -> usize {
    match domains.get(&id) {
        None => 0,
        Some(d) => set.iter().filter(|m| domains.get(m) == Some(d)).count(),
    }
}

/// Greedily grow `seed` up to `cap` by repeatedly taking the pool candidate whose failure
/// domain is **least represented** in the set so far, breaking ties by lowest id. With no
/// domain labels every load is 0, so this reduces exactly to "take the lowest-id candidates".
fn pick_balanced(
    cap: usize,
    pool: &BTreeSet<RaftNodeId>,
    seed: &BTreeSet<RaftNodeId>,
    domains: &BTreeMap<RaftNodeId, FailureDomain>,
) -> BTreeSet<RaftNodeId> {
    let mut result: BTreeSet<RaftNodeId> = seed.clone();
    let mut remaining: BTreeSet<RaftNodeId> = pool.difference(&result).copied().collect();
    while result.len() < cap {
        let Some(next) = remaining
            .iter()
            .copied()
            .min_by_key(|id| (domain_load(&result, *id, domains), *id))
        else {
            break; // pool exhausted before the cap was reached
        };
        result.insert(next);
        remaining.remove(&next);
    }
    result
}

/// The bounded, sticky target voter set (ADR 0021 §1), spread across failure domains (ADR 0016
/// T4): keep every still-eligible current voter, then fill vacancies up to `cap` preferring the
/// **least-represented failure domain** (lowest-id tie-break) so one domain's loss never costs
/// quorum; on the upgrade path from an all-voters cluster, shrink an over-large live voter set
/// to `cap` the same domain-balanced way. A deterministic function of *(cap, eligible, current
/// voters, domains)* — every node and every successive leader computes the same target, so
/// reconcilers do not disagree (they must therefore see the same `domains`). With no domain
/// labels it is identical to the prior lowest-id behaviour. Effective voters =
/// `min(cap, eligible.len())`.
///
/// A member in `behind`, one of the group that the leader's replication has not
/// reached, fills no vacancy: a voter with nothing of the log counts against the
/// quorum, and of two voters with one silent nothing commits. The seat goes to the
/// next candidate, or stays empty. A current voter keeps its seat whatever it has
/// acknowledged. Which members are behind is the leader's own knowledge, so the
/// target is the same for every node only where none is.
#[must_use]
fn target_voters(
    cap: usize,
    eligible: &BTreeSet<RaftNodeId>,
    current: &BTreeSet<RaftNodeId>,
    behind: &BTreeSet<RaftNodeId>,
    domains: &BTreeMap<RaftNodeId, FailureDomain>,
) -> BTreeSet<RaftNodeId> {
    let cap = cap.max(1);
    // Still-eligible current voters are sticky — they never lose a seat to a join.
    let live: BTreeSet<RaftNodeId> = current.intersection(eligible).copied().collect();
    if live.len() >= cap {
        // Shrink (e.g. a pre-0021 all-voters cluster adopting the cap): keep a domain-balanced
        // `cap` of the live voters; the rest become learners via `change_membership(retain)`.
        return pick_balanced(cap, &live, &BTreeSet::new(), domains);
    }
    // Grow / vacancy-fill: keep all sticky live voters, then fill from the eligible non-voters
    // choosing domains under-represented among the voters already chosen.
    let candidates: BTreeSet<RaftNodeId> = (eligible.difference(&live))
        .filter(|node| !behind.contains(node))
        .copied()
        .collect();
    pick_balanced(cap, &candidates, &live, domains)
}

/// Errors from applying a [`MembershipAction`].
#[derive(Debug, thiserror::Error)]
pub enum MembershipError {
    /// A raft membership operation failed.
    #[error("membership change failed: {0}")]
    Raft(String),
}

/// The membership-reconciliation policy for one node.
#[derive(Debug, Clone, Copy)]
pub struct MembershipReconciler {
    local: RaftNodeId,
    can_bootstrap: bool,
    voter_cap: usize,
}

impl MembershipReconciler {
    /// A reconciler for the node with raft id `local`.
    ///
    /// `can_bootstrap` gates whether this node may *create* the lease group (a
    /// **founder** — a node started with no SWIM seeds), and is the **sole** guard
    /// against a split-brain bootstrap: exactly one founder per cluster, so exactly one
    /// node ever initializes. A non-founder never initializes; it waits to be added by
    /// the founder's elected leader. (An earlier min-id tiebreak was removed — it both
    /// failed to prevent the multi-founder race and broke a legitimate non-min founder;
    /// ADR 0026 T7.)
    ///
    /// `voter_cap` is the bounded voter-set size `N` (ADR 0021): at most `N` members vote;
    /// every other eligible member joins as a non-voting learner. Clamped to `≥ 1`.
    #[must_use]
    pub fn new(local: RaftNodeId, can_bootstrap: bool, voter_cap: usize) -> Self {
        Self {
            local,
            can_bootstrap,
            voter_cap: voter_cap.max(1),
        }
    }

    /// Decide the action to take given the current `view` and the `eligible` member set
    /// (alive, admitted members mapped to [`RaftNodeId`]). Pure — see the module docs and
    /// [ADR 0021](../../../docs/adr/0021-bounded-lease-voters.md) for the policy.
    ///
    /// Voter selection is failure-domain-unaware here (every node its own singleton domain);
    /// use [`decide_with_domains`](Self::decide_with_domains) to spread the voter set across
    /// failure domains (ADR 0016 T4).
    #[must_use]
    pub fn decide(&self, view: &RaftView, eligible: &BTreeSet<RaftNodeId>) -> MembershipAction {
        self.decide_with_domains(view, eligible, &BTreeMap::new())
    }

    /// Like [`decide`](Self::decide), but spreads the bounded voter set across failure domains
    /// (ADR 0016 T4): `domains` maps each eligible member to its rack/zone label, so vacancy
    /// fill (and the upgrade-path shrink) prefer under-represented domains. `domains` must be
    /// consistent across nodes — it is derived from the same replicated membership view — so
    /// every successive leader computes the same target and reconcilers do not disagree.
    #[must_use]
    pub fn decide_with_domains(
        &self,
        view: &RaftView,
        eligible: &BTreeSet<RaftNodeId>,
        domains: &BTreeMap<RaftNodeId, FailureDomain>,
    ) -> MembershipAction {
        if eligible.is_empty() {
            return MembershipAction::None;
        }
        if !view.initialized {
            // A founder bootstraps the group with itself; the elected leader grows it
            // from there. `can_bootstrap` is the *sole* guard — exactly one founder
            // per cluster (a node started with no SWIM seeds), so exactly one node
            // ever initializes. There is deliberately no min-id tiebreak: it failed to
            // prevent the multi-founder race it was meant to (each founder first sees
            // only itself, so each is trivially its own min and would still bootstrap)
            // while wrongly blocking a legitimate founder that was not the global min
            // id — so the durable group never formed at all (ADR 0026 T7). Non-founders
            // wait to be added by the leader.
            if self.can_bootstrap {
                let mut just_me = BTreeSet::new();
                just_me.insert(self.local);
                return MembershipAction::Initialize(just_me);
            }
            return MembershipAction::None;
        }
        // Initialized: only the leader reconciles membership.
        if !view.is_leader {
            return MembershipAction::None;
        }
        // A membership change is still settling (joint consensus): wait for it rather
        // than re-proposing, which openraft rejects as already in progress and which —
        // re-fired every driver tick under churn — amplifies the churn (ADR 0026 §2).
        //
        // That holds while the change's first entry has not committed. Once it has,
        // the second entry is the asker's to write, and the asker is this driver: a
        // change it finds between its two entries is one whose asker is gone (its
        // node died, it lost the lead, or its write gave up), and nothing in the
        // library finishes it. Left there, the group goes on deciding by a majority
        // of the old voters and of the new for good; grown from one voter, it could
        // never lose that one again. So the leader writes the second entry, and
        // reconciles toward what it wants now from the settled group.
        if view.changing {
            return match &view.unfinished {
                Some(voters) => MembershipAction::Complete(voters.clone()),
                None => MembershipAction::None,
            };
        }
        // Reshape the voter set first: bring every eligible member into the group (as a
        // learner) and drive the voters toward the bounded sticky target.
        // A member already in the group that this leader's replication has not reached
        // fills no vacancy. One added by this very action is waited for by the executor.
        let behind: BTreeSet<RaftNodeId> =
            view.nodes.difference(&view.caught_up).copied().collect();
        let target_voters = target_voters(self.voter_cap, eligible, &view.voters, &behind, domains);
        let add_as_learner: BTreeSet<RaftNodeId> =
            eligible.difference(&view.nodes).copied().collect();
        if target_voters != view.voters || !add_as_learner.is_empty() {
            return MembershipAction::Reconcile {
                target_voters,
                add_as_learner,
            };
        }
        // Voters are at target and every eligible member is in the group. Drop any member
        // that has left the cluster (now lingering as a learner) from membership entirely.
        let departed: BTreeSet<RaftNodeId> = view.nodes.difference(eligible).copied().collect();
        if !departed.is_empty() {
            return MembershipAction::Drop(departed);
        }
        MembershipAction::None
    }
}

/// The current [`RaftView`] of `raft`, read from its metrics.
#[must_use]
pub fn raft_view(raft: &LeaseRaft) -> RaftView {
    let metrics = raft.metrics().borrow_watched().clone();
    let membership = metrics.membership_config.membership();
    let voters: BTreeSet<RaftNodeId> = membership.voter_ids().collect();
    let nodes: BTreeSet<RaftNodeId> = membership.nodes().map(|(id, _)| *id).collect();
    let (caught_up, fed) = reached(&metrics, raft.config().replication_lag_threshold);
    // The first entry of a change is committed once the committed membership is the
    // one in force. Its last set of voters is the one the change is on its way to.
    let sets = membership.get_joint_config();
    let committed =
        metrics.committed_membership_config.log_id() == metrics.membership_config.log_id();
    let unfinished = (sets.len() > 1 && committed)
        .then(|| sets.last().cloned())
        .flatten();
    let last_committed = metrics.committed_membership_config.membership();
    let settling = last_committed.get_joint_config().len() > 1;
    RaftView {
        caught_up,
        fed,
        unfinished,
        initialized: !voters.is_empty(),
        is_leader: metrics.state == ServerState::Leader,
        // A joint (transitional) config carries >1 config set; a settled uniform one carries
        // exactly one. More than one means a membership change is still in flight. So
        // does a committed membership of more than one beside one in force that has
        // one: the second entry of the change is written, and whoever wrote it did
        // not wait for it to commit.
        changing: sets.len() > 1 || settling,
        voters,
        nodes,
    }
}

/// How long one reconcile that adds a member waits for the lease log to reach the
/// members it added and those it is about to make voters. A member that answers has
/// the log within a round trip or two, and the voter change then follows in the same
/// reconcile. One that does not answer is left a learner, and a later reconcile that
/// adds nobody does not wait for it.
pub const LEARNER_WAIT: Duration = Duration::from_secs(2);

/// How often that wait looks.
const LEARNER_POLL: Duration = Duration::from_millis(20);

/// How long the reconcile that completes a change waits for its entry to commit. With
/// a majority of the new voters answering that is a round trip. Without one the entry
/// cannot commit, or cannot even be written once this leader's own lease has run out,
/// and the reconcile comes back: the entry commits when they answer, and a later
/// reconcile finds the change in flight or unfinished, and waits or writes again. The
/// driver proposes no lease in a tick that finds a change in flight, since that
/// write would wait on the same voters, with no bound of its own.
pub const COMPLETE_WAIT: Duration = Duration::from_secs(2);

/// Whether a node that has acknowledged up to `matched` follows the log: it has
/// acknowledged an entry, and is within `lag` entries of the leader's `last` one.
fn follows(matched: Option<u64>, last: u64, lag: u64) -> bool {
    matched.is_some_and(|index| last.saturating_sub(index) <= lag)
}

/// Whether an acknowledgement up to `matched` has caught up: the node follows the
/// log ([`follows`]) and its acknowledgement covers the entry at `named_at`, which
/// holds the membership the group has now.
fn near(matched: Option<u64>, named_at: u64, last: u64, lag: u64) -> bool {
    follows(matched, last, lag) && matched.is_some_and(|index| index >= named_at)
}

/// The nodes a leader's replication has reached, by its metrics, and those that
/// follow its log ([`RaftView::caught_up`], [`RaftView::fed`]): itself in both, and
/// every other node by its acknowledgement ([`near`], [`follows`]). Both empty on a
/// node that does not lead.
fn reached(
    metrics: &openraft::RaftMetrics<LeaseConfig>,
    lag: u64,
) -> (BTreeSet<RaftNodeId>, BTreeSet<RaftNodeId>) {
    let Some(replication) = &metrics.replication else {
        return (BTreeSet::new(), BTreeSet::new());
    };
    let last = metrics.last_log_index.unwrap_or(0);
    let named_at = (metrics.membership_config.log_id().as_ref()).map_or(0, |id| id.index);
    let (mut caught_up, mut fed) = (BTreeSet::from([metrics.id]), BTreeSet::from([metrics.id]));
    for (node, matched) in replication {
        let matched = matched.as_ref().map(|id| id.index);
        if follows(matched, last, lag) {
            fed.insert(*node);
        }
        if near(matched, named_at, last, lag) {
            caught_up.insert(*node);
        }
    }
    (caught_up, fed)
}

/// Whether this node leads and its replication has reached every node of `nodes`.
fn caught_up(raft: &LeaseRaft, nodes: &BTreeSet<RaftNodeId>) -> bool {
    nodes.is_subset(&raft_view(raft).caught_up)
}

/// Wait up to [`LEARNER_WAIT`] for `added`, the nodes just taken into the group and
/// those to be made voters, to have caught up: the entry that adds a member is new
/// to every one of them. A node that does not lead any more has nothing to wait for.
async fn wait_for_added(raft: &LeaseRaft, added: &BTreeSet<RaftNodeId>) {
    let deadline = tokio::time::Instant::now() + LEARNER_WAIT;
    loop {
        let view = raft_view(raft);
        let done = !view.is_leader || added.is_subset(&view.caught_up);
        if done || tokio::time::Instant::now() >= deadline {
            return;
        }
        tokio::time::sleep(LEARNER_POLL).await;
    }
}

/// Apply a [`MembershipAction`] to `raft`.
///
/// - `Initialize` bootstraps the group.
/// - `Reconcile` adds each new eligible member as a learner and waits up to
///   [`LEARNER_WAIT`] for the lease log to reach it, and the members it is about to
///   make voters, to whom the entry that adds a member is new as well. Then, **only
///   if the voter set
///   actually differs**, it replaces the voters with `target_voters` using
///   `retain = true` — so any voter dropped from the set becomes a *learner* (it keeps
///   the log, ADR 0021 §3), not removed. A pure learner addition (target unchanged) thus
///   issues no voter change. A member is made a voter only once this leader's
///   replication has reached it ([`RaftView::caught_up`]): where one to be promoted has
///   not, the voter change is not made, and the next decision leaves that member out.
/// - `Drop` removes departed members (now learners) from the group entirely.
/// - `Complete` writes the second entry of a change of voters that was left after its
///   first.
///
/// The wait for an added member is bounded. With openraft 0.10 the library's own wait
/// for it has no timeout and asks for an acknowledgement of the entry that added the
/// member, so a node that gossip showed alive and that did not answer on the lease group
/// held the driver's tick, and with it every lease move of the cluster. A write of this
/// function still waits for its entry to commit, as before: a voter change that needs the
/// acknowledgement of a member that stopped answering after it had caught up does not
/// return until that member answers or leaves. `Complete` waits [`COMPLETE_WAIT`] and
/// no longer: a leader that finds a change half made while most of the new voters do
/// not answer goes on with its tick, where it used to pass a group in that state by.
///
/// # Errors
/// [`MembershipError::Raft`] if a raft membership operation fails.
pub async fn apply_action(
    raft: &LeaseRaft,
    action: &MembershipAction,
) -> Result<(), MembershipError> {
    match action {
        MembershipAction::None => Ok(()),
        MembershipAction::Initialize(voters) => {
            let members: BTreeMap<RaftNodeId, BasicNode> = voters
                .iter()
                .map(|id| (*id, BasicNode::default()))
                .collect();
            raft.initialize(members)
                .await
                .map_err(|e| MembershipError::Raft(e.to_string()))
        }
        MembershipAction::Reconcile {
            target_voters,
            add_as_learner,
        } => {
            for id in add_as_learner {
                leased(|| raft.add_learner(*id, BasicNode::default(), false))
                    .await
                    .map_err(|e| MembershipError::Raft(e.to_string()))?;
            }
            // Skip a no-op voter change (a pure learner join leaves the voter set at
            // target): openraft would otherwise propose a redundant joint config.
            let current: BTreeSet<RaftNodeId> = raft
                .metrics()
                .borrow_watched()
                .membership_config
                .membership()
                .voter_ids()
                .collect();
            let promoted: BTreeSet<RaftNodeId> =
                target_voters.difference(&current).copied().collect();
            if !add_as_learner.is_empty() {
                // The entry that added a member is new to those to be promoted too.
                let awaited = add_as_learner.union(&promoted).copied().collect();
                wait_for_added(raft, &awaited).await;
            }
            if &current != target_voters {
                if !promoted.is_empty() && !caught_up(raft, &promoted) {
                    tracing::info!(
                        ?promoted,
                        "a member to be made a lease voter has not caught up on the lease \
                         log: the voter change is not made in this pass"
                    );
                    return Ok(());
                }
                // retain = true: a voter dropped from the set is kept as a learner.
                leased(|| {
                    raft.change_membership(
                        ChangeMembers::ReplaceAllVoters(target_voters.clone()),
                        true,
                    )
                })
                .await
                .map_err(|e| MembershipError::Raft(e.to_string()))?;
            }
            Ok(())
        }
        MembershipAction::Complete(voters) => {
            // The same request as the one that began the change: from where the group
            // stands, between the old voters and these, the library goes to these
            // alone in one entry.
            let change = leased(|| {
                raft.change_membership(ChangeMembers::ReplaceAllVoters(voters.clone()), true)
            });
            let Ok(done) = tokio::time::timeout(COMPLETE_WAIT, change).await else {
                // Written and not committed, or not written at all: a leader whose
                // lease has run out is refused the write for as long as it is asked.
                let written = raft_view(raft).unfinished.is_none();
                tracing::info!(
                    ?voters,
                    written,
                    "lease group: the change of voters is not completed yet; a majority \
                     of them has to answer this leader"
                );
                return Ok(());
            };
            done.map_err(|e| MembershipError::Raft(e.to_string()))?;
            Ok(())
        }
        MembershipAction::Drop(departed) => {
            // The departed members are learners here (a still-voting member would have
            // been reshaped out first), so RemoveNodes is safe.
            leased(|| raft.change_membership(ChangeMembers::RemoveNodes(departed.clone()), false))
                .await
                .map_err(|e| MembershipError::Raft(e.to_string()))?;
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{apply_action, raft_view, MembershipAction, MembershipReconciler, RaftView};
    use super::{apply_step, keep_named, promotes, step, COMPLETE_WAIT};
    use super::{Applied, StartOver, Step, Told};
    use crate::cluster_log::ReplicaState;
    use crate::durable_plane::DurablePlane;
    use crate::lease_group::{config, LeaseRaft};
    use crate::lease_raft::{LeaseRecord, LeaseRequest, RaftNodeId};
    use crate::lease_store::LeaseStore;
    use crate::node_registry::raft_id;
    use crate::peer::{self, PeerMessage};
    use crate::raft_mesh::MeshRaftNetwork;
    use crate::repl_net::PeerReplicaTransport;
    use crate::testlink::read_frame;
    use crate::NodeId;
    use bytes::BytesMut;
    use openraft::async_runtime::WatchReceiver;
    use openraft::{BasicNode, ChangeMembers, Raft, ServerState};
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::{Arc, Mutex, RwLock};
    use std::time::Duration;
    use tokio::io::{AsyncWriteExt, DuplexStream};
    use tokio::sync::mpsc;

    fn n(s: &str) -> NodeId {
        NodeId(s.to_string())
    }

    fn set(ids: &[RaftNodeId]) -> BTreeSet<RaftNodeId> {
        ids.iter().copied().collect()
    }

    /// A fresh, uninitialized raft view (no group yet).
    fn uninit() -> RaftView {
        RaftView {
            initialized: false,
            is_leader: false,
            changing: false,
            voters: set(&[]),
            nodes: set(&[]),
            unfinished: None,
            caught_up: set(&[]),
            fed: set(&[]),
        }
    }

    /// A leader view with the given voter set and full node set (voters + learners),
    /// every one of which the leader's replication has reached.
    fn leader(voters: &[RaftNodeId], nodes: &[RaftNodeId]) -> RaftView {
        RaftView {
            initialized: true,
            is_leader: true,
            changing: false,
            voters: set(voters),
            nodes: set(nodes),
            unfinished: None,
            caught_up: set(nodes),
            fed: set(nodes),
        }
    }

    /// [`leader`], whose replication has not reached the members in `behind`.
    fn leader_without(
        voters: &[RaftNodeId],
        nodes: &[RaftNodeId],
        behind: &[RaftNodeId],
    ) -> RaftView {
        let mut view = leader(voters, nodes);
        view.caught_up.retain(|node| !behind.contains(node));
        view
    }

    // ---- pure policy (ADR 0021) ----

    #[test]
    fn empty_eligible_is_a_noop() {
        assert_eq!(
            MembershipReconciler::new(1, true, 5).decide(&uninit(), &set(&[])),
            MembershipAction::None,
        );
    }

    #[test]
    fn any_founder_bootstraps_with_itself_regardless_of_id_rank() {
        // The founder bootstraps with itself whether or not it is the smallest id —
        // `can_bootstrap` is the sole guard (ADR 0026 T7). Node 1 (the min):
        assert_eq!(
            MembershipReconciler::new(1, true, 5).decide(&uninit(), &set(&[1, 2, 3])),
            MembershipAction::Initialize(set(&[1])),
        );
        // ...and node 2 (NOT the min) — the case the old min-id tiebreak wrongly blocked,
        // leaving the durable group unformed.
        assert_eq!(
            MembershipReconciler::new(2, true, 5).decide(&uninit(), &set(&[1, 2, 3])),
            MembershipAction::Initialize(set(&[2])),
        );
    }

    #[test]
    fn a_non_founder_never_bootstraps() {
        // Not a founder (started with seeds) — it waits to be added rather than starting
        // a rival group, even though it is the smallest id.
        assert_eq!(
            MembershipReconciler::new(1, false, 5).decide(&uninit(), &set(&[1, 2, 3])),
            MembershipAction::None,
        );
    }

    #[test]
    fn only_the_leader_reconciles_membership() {
        let follower = RaftView {
            is_leader: false,
            ..leader(&[1], &[1])
        };
        assert_eq!(
            MembershipReconciler::new(2, true, 5).decide(&follower, &set(&[1, 2, 3])),
            MembershipAction::None,
        );
    }

    #[test]
    fn a_leader_does_not_re_propose_while_a_change_is_in_flight() {
        // Leader, voters {1} but eligible {1,2,3} — yet a change is already settling
        // (joint consensus). It must wait, not fire a second change (ADR 0026 §2).
        let changing = RaftView {
            changing: true,
            ..leader(&[1], &[1])
        };
        assert_eq!(
            MembershipReconciler::new(1, true, 5).decide(&changing, &set(&[1, 2, 3])),
            MembershipAction::None,
        );
        // Once it settles, the same gap is reconciled (grow toward the cap).
        assert_eq!(
            MembershipReconciler::new(1, true, 5).decide(&leader(&[1], &[1]), &set(&[1, 2, 3])),
            MembershipAction::Reconcile {
                target_voters: set(&[1, 2, 3]),
                add_as_learner: set(&[2, 3]),
            },
        );
    }

    /// A change found between its two entries is completed, whatever the leader
    /// would want next: it reconciles from the settled group afterwards. One whose
    /// first entry has not committed is waited for, as before.
    #[test]
    fn a_change_left_between_its_two_entries_is_completed_before_anything_else() {
        let r = MembershipReconciler::new(1, true, 5);
        let mut view = leader(&[1, 2, 3], &[1, 2, 3, 4]);
        view.changing = true;
        // Everything else the leader could want is there: a member to add, a voter
        // that left, a learner to promote.
        let eligible = set(&[1, 2, 4, 5]);
        assert_eq!(r.decide(&view, &eligible), MembershipAction::None);
        view.unfinished = Some(set(&[1, 2, 3]));
        assert_eq!(
            r.decide(&view, &eligible),
            MembershipAction::Complete(set(&[1, 2, 3]))
        );
        // Only the leader does.
        view.is_leader = false;
        assert_eq!(r.decide(&view, &eligible), MembershipAction::None);
    }

    #[test]
    fn more_than_n_members_yield_exactly_n_voters() {
        // cap 3, all five already learners; the founder is the sole voter. Fill the two
        // vacancies with the lowest-id learners → exactly 3 voters, no learners to add.
        let r = MembershipReconciler::new(1, true, 3);
        assert_eq!(
            r.decide(&leader(&[1], &[1, 2, 3, 4, 5]), &set(&[1, 2, 3, 4, 5])),
            MembershipAction::Reconcile {
                target_voters: set(&[1, 2, 3]),
                add_as_learner: set(&[]),
            },
        );
    }

    #[test]
    fn a_high_id_join_becomes_a_learner_without_changing_voters() {
        // cap 3, voters already full at {1,2,3}; nodes 4,5 join. They join as learners and
        // the voter set is unchanged (target == voters), so apply issues no voter change.
        let r = MembershipReconciler::new(1, true, 3);
        assert_eq!(
            r.decide(&leader(&[1, 2, 3], &[1, 2, 3]), &set(&[1, 2, 3, 4, 5])),
            MembershipAction::Reconcile {
                target_voters: set(&[1, 2, 3]),
                add_as_learner: set(&[4, 5]),
            },
        );
    }

    #[test]
    fn a_live_voter_is_never_demoted_just_because_a_node_joins() {
        // Sticky (ADR 0021 §1): voters {1,2,3} at the cap, node 4 joins. 4 becomes a
        // learner; no live voter is displaced.
        let r = MembershipReconciler::new(1, true, 3);
        assert_eq!(
            r.decide(&leader(&[1, 2, 3], &[1, 2, 3]), &set(&[1, 2, 3, 4])),
            MembershipAction::Reconcile {
                target_voters: set(&[1, 2, 3]),
                add_as_learner: set(&[4]),
            },
        );
    }

    #[test]
    fn a_dead_voter_is_replaced_by_the_lowest_id_learner() {
        // cap 3, voters {1,2,3}, learners {4,5}. Voter 2 dies (drops out of eligible).
        let r = MembershipReconciler::new(1, true, 3);
        // Step 1: 2 is reshaped out of the voter set and the lowest-id learner (4) fills
        // the vacancy — voter count restored to 3. (retain keeps 2 as a learner for now.)
        assert_eq!(
            r.decide(
                &leader(&[1, 2, 3], &[1, 2, 3, 4, 5]),
                &set(&[1, 3, 4, 5]), // 2 gone
            ),
            MembershipAction::Reconcile {
                target_voters: set(&[1, 3, 4]),
                add_as_learner: set(&[]),
            },
        );
        // Step 2: voters now {1,3,4}; the dead node 2 lingers as a learner and is dropped.
        assert_eq!(
            r.decide(&leader(&[1, 3, 4], &[1, 2, 3, 4, 5]), &set(&[1, 3, 4, 5]),),
            MembershipAction::Drop(set(&[2])),
        );
    }

    /// A learner the leader's replication has not reached fills no vacancy: the seat
    /// goes to the next candidate, which has the log, though its id is higher. The
    /// dead voter is then dropped as ever, with the silent learner still in the group.
    #[test]
    fn a_learner_that_has_not_caught_up_fills_no_vacancy() {
        // cap 3, voters {1,2,3}, learners 4 (silent) and 5. Voter 2 dies.
        let r = MembershipReconciler::new(1, true, 3);
        let eligible = set(&[1, 3, 4, 5]);
        assert_eq!(
            r.decide(
                &leader_without(&[1, 2, 3], &[1, 2, 3, 4, 5], &[4]),
                &eligible
            ),
            MembershipAction::Reconcile {
                target_voters: set(&[1, 3, 5]),
                add_as_learner: set(&[]),
            },
        );
        assert_eq!(
            r.decide(
                &leader_without(&[1, 3, 5], &[1, 2, 3, 4, 5], &[4]),
                &eligible
            ),
            MembershipAction::Drop(set(&[2])),
        );
    }

    /// With no candidate that has caught up, a dead voter is taken out and its seat
    /// stays empty, and the next decision drops it. The silent learner does not hold
    /// that back: a target that named it could never be reached, and the dead member
    /// would stay in the group, and on the roster, for as long as it kept silent.
    #[test]
    fn a_dead_voter_is_dropped_though_the_only_spare_is_silent() {
        let r = MembershipReconciler::new(1, true, 3);
        let eligible = set(&[1, 3, 4]);
        assert_eq!(
            r.decide(&leader_without(&[1, 2, 3], &[1, 2, 3, 4], &[4]), &eligible),
            MembershipAction::Reconcile {
                target_voters: set(&[1, 3]),
                add_as_learner: set(&[]),
            },
        );
        assert_eq!(
            r.decide(&leader_without(&[1, 3], &[1, 2, 3, 4], &[4]), &eligible),
            MembershipAction::Drop(set(&[2])),
        );
        // Nothing is left to do while the spare is silent, and it is promoted once
        // the leader's replication has reached it.
        assert_eq!(
            r.decide(&leader_without(&[1, 3], &[1, 3, 4], &[4]), &eligible),
            MembershipAction::None,
        );
        assert_eq!(
            r.decide(&leader(&[1, 3], &[1, 3, 4]), &eligible),
            MembershipAction::Reconcile {
                target_voters: set(&[1, 3, 4]),
                add_as_learner: set(&[]),
            },
        );
    }

    /// A voter keeps its seat whatever it has acknowledged: lag is no reason to
    /// change the voters, only a reason not to add one.
    #[test]
    fn a_voter_that_is_behind_keeps_its_seat() {
        let r = MembershipReconciler::new(1, true, 3);
        assert_eq!(
            r.decide(
                &leader_without(&[1, 2, 3], &[1, 2, 3, 4], &[2, 3]),
                &set(&[1, 2, 3, 4]),
            ),
            MembershipAction::None,
        );
    }

    /// What counts as caught up: an acknowledgement that covers the entry holding the
    /// present membership and is within the lag of the leader's last entry.
    #[test]
    fn caught_up_is_an_acknowledgement_of_the_present_membership_within_the_lag() {
        use super::near;
        // The membership is at entry 10, the leader's last entry is 20, the lag 5.
        assert!(!near(None, 10, 20, 5), "nothing acknowledged");
        assert!(!near(Some(9), 10, 12, 5), "below the membership's entry");
        assert!(!near(Some(14), 10, 20, 5), "one entry beyond the lag");
        assert!(near(Some(15), 10, 20, 5), "at the lag");
        assert!(near(Some(10), 10, 10, 5), "at the membership's entry");
        assert!(near(Some(20), 10, 20, 0));
    }

    /// Both sets from one leader's metrics. The leader is in both. A node that has
    /// acknowledged the present membership is in both. A node that follows the log
    /// and has not got to the present membership yet, as a learner right after a
    /// change of voters, is given leases and is not yet made a voter. One that has
    /// acknowledged nothing, or is beyond the lag, is in neither. A node that does
    /// not lead knows of none.
    #[test]
    fn a_learner_behind_on_the_membership_follows_the_log_and_has_not_caught_up() {
        use super::reached;
        use crate::lease_raft::testing::{log_id, membership};
        use crate::lease_raft::LeaseConfig;
        use openraft::{RaftMetrics, StoredMembership};
        let mut metrics = RaftMetrics::<LeaseConfig>::new_initial(1);
        assert_eq!(reached(&metrics, 5), (set(&[]), set(&[])), "no leader");
        // The membership is at entry 10 and the leader's last entry is 12.
        metrics.last_log_index = Some(12);
        metrics.membership_config =
            Arc::new(StoredMembership::new(Some(log_id(1, 1, 10)), membership()));
        metrics.replication = Some(BTreeMap::from([
            (2, Some(log_id(1, 1, 12))),
            (3, Some(log_id(1, 1, 9))),
            (4, None),
            (5, Some(log_id(1, 1, 6))),
        ]));
        let (caught_up, fed) = reached(&metrics, 5);
        assert_eq!(caught_up, set(&[1, 2]));
        assert_eq!(fed, set(&[1, 2, 3]));
    }

    /// What it takes to be given a lease is less: an acknowledgement of some entry,
    /// within the lag. Right after a membership change a learner has not acknowledged
    /// the new membership yet, and follows the log all the same.
    #[test]
    fn a_node_follows_the_log_once_it_has_acknowledged_some_of_it() {
        use super::{follows, near};
        assert!(!follows(None, 20, 5), "nothing acknowledged");
        assert!(!follows(Some(14), 20, 5), "one entry beyond the lag");
        assert!(follows(Some(15), 20, 5), "at the lag");
        // Below the membership's entry at 10: it follows, and has not caught up.
        assert!(follows(Some(9), 12, 5) && !near(Some(9), 10, 12, 5));
        assert!(follows(Some(0), 0, 0));
    }

    #[test]
    fn an_all_voters_cluster_shrinks_to_the_cap() {
        // Upgrade path (ADR 0021 §3): a pre-0021 cluster has every member voting. With
        // cap 3, keep the lowest-id 3 as voters; the rest are demoted to learners
        // (apply uses retain = true).
        let r = MembershipReconciler::new(1, true, 3);
        assert_eq!(
            r.decide(
                &leader(&[1, 2, 3, 4, 5], &[1, 2, 3, 4, 5]),
                &set(&[1, 2, 3, 4, 5]),
            ),
            MembershipAction::Reconcile {
                target_voters: set(&[1, 2, 3]),
                add_as_learner: set(&[]),
            },
        );
    }

    #[test]
    fn n_larger_than_the_cluster_makes_every_member_a_voter() {
        // cap 5 but only 3 members: all three vote (effective voters = min(N, cluster)).
        let r = MembershipReconciler::new(1, true, 5);
        assert_eq!(
            r.decide(&leader(&[1], &[1, 2, 3]), &set(&[1, 2, 3])),
            MembershipAction::Reconcile {
                target_voters: set(&[1, 2, 3]),
                add_as_learner: set(&[]),
            },
        );
    }

    #[test]
    fn n_equals_one_keeps_a_single_voter() {
        // cap 1: exactly one voter; every other member is a learner.
        let r = MembershipReconciler::new(1, true, 1);
        // Growth: members 2,3 join as learners, the voter set stays {1}.
        assert_eq!(
            r.decide(&leader(&[1], &[1]), &set(&[1, 2, 3])),
            MembershipAction::Reconcile {
                target_voters: set(&[1]),
                add_as_learner: set(&[2, 3]),
            },
        );
        // Steady state: one voter, the rest learners, nothing to do.
        assert_eq!(
            r.decide(&leader(&[1], &[1, 2, 3]), &set(&[1, 2, 3])),
            MembershipAction::None,
        );
    }

    #[test]
    fn a_zero_cap_is_clamped_to_a_single_voter() {
        // A degenerate `N = 0` must not yield a zero-voter (un-electable) group: it is
        // clamped to a single voter, the rest joining as learners.
        let r = MembershipReconciler::new(1, true, 0);
        assert_eq!(
            r.decide(&leader(&[1], &[1]), &set(&[1, 2, 3])),
            MembershipAction::Reconcile {
                target_voters: set(&[1]),
                add_as_learner: set(&[2, 3]),
            },
        );
    }

    #[test]
    fn a_departed_learner_is_dropped() {
        // cap 3, voters {1,2,3}, learner {4}. Node 4 leaves the cluster → dropped entirely.
        let r = MembershipReconciler::new(1, true, 3);
        assert_eq!(
            r.decide(&leader(&[1, 2, 3], &[1, 2, 3, 4]), &set(&[1, 2, 3])),
            MembershipAction::Drop(set(&[4])),
        );
    }

    #[test]
    fn a_steady_bounded_group_is_a_noop() {
        // cap 3: voters at target, every eligible member present, none departed → None.
        let r = MembershipReconciler::new(1, true, 3);
        assert_eq!(
            r.decide(
                &leader(&[1, 2, 3], &[1, 2, 3, 4, 5]),
                &set(&[1, 2, 3, 4, 5])
            ),
            MembershipAction::None,
        );
    }

    // ---- failure-domain-aware voter selection (ADR 0016 T4) ----

    /// Build a `RaftNodeId -> failure domain` map from `(id, domain)` pairs.
    fn dom(pairs: &[(RaftNodeId, &str)]) -> std::collections::BTreeMap<RaftNodeId, String> {
        pairs
            .iter()
            .map(|(id, d)| (*id, (*d).to_string()))
            .collect()
    }

    #[test]
    fn no_domains_matches_the_lowest_id_fill() {
        // An empty domain map must reproduce the prior id-ordered behaviour exactly — the
        // domain-aware path is a strict superset, so existing clusters are unaffected.
        let r = MembershipReconciler::new(1, true, 3);
        let eligible = set(&[1, 2, 3, 4, 5]);
        let view = leader(&[1], &[1, 2, 3, 4, 5]);
        assert_eq!(
            r.decide_with_domains(&view, &eligible, &dom(&[])),
            r.decide(&view, &eligible),
        );
    }

    #[test]
    fn vacancy_fill_spreads_across_failure_domains() {
        // cap 3, founder voter {1} in zone a; learners 2 (a), 3 (b), 4 (c). The id-ordered
        // fill would pick 2,3 → zones {a,a,b}; the domain-aware fill picks 3,4 → {a,b,c}, so no
        // single zone holds a quorum.
        let r = MembershipReconciler::new(1, true, 3);
        let domains = dom(&[(1, "a"), (2, "a"), (3, "b"), (4, "c")]);
        assert_eq!(
            r.decide_with_domains(&leader(&[1], &[1, 2, 3, 4]), &set(&[1, 2, 3, 4]), &domains,),
            MembershipAction::Reconcile {
                target_voters: set(&[1, 3, 4]),
                add_as_learner: set(&[]),
            },
        );
        // Contrast: without the labels the same view fills with the lowest ids (zones ignored).
        assert_eq!(
            r.decide(&leader(&[1], &[1, 2, 3, 4]), &set(&[1, 2, 3, 4])),
            MembershipAction::Reconcile {
                target_voters: set(&[1, 2, 3]),
                add_as_learner: set(&[]),
            },
        );
    }

    #[test]
    fn within_a_domain_ties_break_by_lowest_id() {
        // cap 2, voter {1} in zone a; learners 2 and 3 both in zone b. The vacancy prefers
        // zone b (under-represented), and ties within it go to the lowest id (2).
        let r = MembershipReconciler::new(1, true, 2);
        assert_eq!(
            r.decide_with_domains(
                &leader(&[1], &[1, 2, 3]),
                &set(&[1, 2, 3]),
                &dom(&[(1, "a"), (2, "b"), (3, "b")]),
            ),
            MembershipAction::Reconcile {
                target_voters: set(&[1, 2]),
                add_as_learner: set(&[]),
            },
        );
    }

    #[test]
    fn the_upgrade_shrink_is_also_domain_balanced() {
        // Upgrade path: an all-voters {1(a),2(a),3(b),4(c)} cluster adopts cap 3. The id-ordered
        // shrink keeps {1,2,3} (zones a,a,b); the domain-aware shrink keeps {1,3,4} (a,b,c).
        let r = MembershipReconciler::new(1, true, 3);
        assert_eq!(
            r.decide_with_domains(
                &leader(&[1, 2, 3, 4], &[1, 2, 3, 4]),
                &set(&[1, 2, 3, 4]),
                &dom(&[(1, "a"), (2, "a"), (3, "b"), (4, "c")]),
            ),
            MembershipAction::Reconcile {
                target_voters: set(&[1, 3, 4]),
                add_as_learner: set(&[]),
            },
        );
    }

    #[test]
    fn a_live_voter_stays_even_if_its_domain_is_over_represented() {
        // Stickiness (ADR 0021 §1) wins over spread: voters {1,2} are both zone a and at cap 2;
        // a new zone-b learner 3 does NOT displace a live voter — it joins as a learner.
        let r = MembershipReconciler::new(1, true, 2);
        assert_eq!(
            r.decide_with_domains(
                &leader(&[1, 2], &[1, 2]),
                &set(&[1, 2, 3]),
                &dom(&[(1, "a"), (2, "a"), (3, "b")]),
            ),
            MembershipAction::Reconcile {
                target_voters: set(&[1, 2]),
                add_as_learner: set(&[3]),
            },
        );
    }

    #[test]
    fn a_dead_voter_is_replaced_preferring_a_fresh_domain() {
        // cap 3, voters {1(a),2(a),3(b)}, learners {4(c),5(a)}. Voter 2 dies. The vacancy is
        // filled by zone c (4) over the lower-id zone-a learner 5 — restoring domain spread
        // rather than clustering two voters in zone a again.
        let r = MembershipReconciler::new(1, true, 3);
        assert_eq!(
            r.decide_with_domains(
                &leader(&[1, 2, 3], &[1, 2, 3, 4, 5]),
                &set(&[1, 3, 4, 5]), // 2 gone
                &dom(&[(1, "a"), (2, "a"), (3, "b"), (4, "c"), (5, "a")]),
            ),
            MembershipAction::Reconcile {
                target_voters: set(&[1, 3, 4]),
                add_as_learner: set(&[]),
            },
        );
    }

    // ---- live bring-up + grow ----

    async fn node(id: &str) -> (DurablePlane, LeaseStore) {
        let net = MeshRaftNetwork::new();
        let store = LeaseStore::new();
        let (ls, sm) = (store.clone(), store.clone());
        let raft: LeaseRaft = Raft::new(raft_id(&n(id)), config(), net.clone(), ls, sm)
            .await
            .unwrap();
        let plane = DurablePlane::new(
            raft,
            net,
            Arc::new(PeerReplicaTransport::new()),
            Arc::new(Mutex::new(ReplicaState::new())),
            Arc::new(std::sync::RwLock::new(crate::placement::Placement::new(
                n(id),
                crate::placement::DEFAULT_REPLICAS,
            ))),
        );
        (plane, store)
    }

    fn spawn_link(
        plane: DurablePlane,
        io: DuplexStream,
        out_tx: mpsc::UnboundedSender<PeerMessage>,
        mut out_rx: mpsc::UnboundedReceiver<PeerMessage>,
    ) {
        let (mut rh, mut wh) = tokio::io::split(io);
        tokio::spawn(async move {
            while let Some(msg) = out_rx.recv().await {
                let mut bytes = Vec::new();
                peer::encode(&msg, &mut bytes).unwrap();
                if wh.write_all(&bytes).await.is_err() {
                    break;
                }
            }
        });
        tokio::spawn(async move {
            let mut buf = BytesMut::new();
            while let Some(frame) = read_frame(&mut rh, &mut buf).await {
                if let Some(reply) = plane.handle(frame).await {
                    let _ = out_tx.send(reply);
                }
            }
        });
    }

    /// The reconciler bootstraps a node and then grows the group to a second node —
    /// over the wire — after which a committed lease replicates to the new voter.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reconciler_bootstraps_then_grows_the_group() {
        let (p1, s1) = node("m-node-1").await;
        let (p2, s2) = node("m-node-2").await;
        let r1 = raft_id(&n("m-node-1"));
        let r2 = raft_id(&n("m-node-2"));
        let desired = set(&[r1, r2]);

        // Wire the two planes together.
        let (io1, io2) = tokio::io::duplex(256 * 1024);
        let (out1_tx, out1_rx) = mpsc::unbounded_channel();
        let (out2_tx, out2_rx) = mpsc::unbounded_channel();
        p1.register(&n("m-node-2"), out1_tx.clone(), out1_tx.clone());
        p2.register(&n("m-node-1"), out2_tx.clone(), out2_tx.clone());
        spawn_link(p1.clone(), io1, out1_tx, out1_rx);
        spawn_link(p2.clone(), io2, out2_tx, out2_rx);

        // The bootstrap node is min(desired); run the reconciler there.
        let boot_is_1 = *desired.iter().min().unwrap() == r1;
        let (boot, boot_id, other_store) = if boot_is_1 {
            (&p1, r1, &s2)
        } else {
            (&p2, r2, &s1)
        };
        let recon = MembershipReconciler::new(boot_id, true, 5);

        // Step 1: bootstrap (Initialize with self), then it wins the election.
        let action = recon.decide(&raft_view(boot.raft()), &desired);
        assert!(matches!(action, MembershipAction::Initialize(_)));
        apply_action(boot.raft(), &action).await.unwrap();
        boot.raft()
            .wait(Some(Duration::from_secs(15)))
            .state(ServerState::Leader, "bootstrap node leads")
            .await
            .unwrap();

        // Step 2: as leader, grow membership to the full desired set (≤ cap, so both vote).
        let action = recon.decide(&raft_view(boot.raft()), &desired);
        assert!(matches!(action, MembershipAction::Reconcile { .. }));
        apply_action(boot.raft(), &action).await.unwrap();

        // Both nodes are now voters.
        boot.raft()
            .wait(Some(Duration::from_secs(15)))
            .metrics(
                |m| m.membership_config.voter_ids().count() == 2,
                "both nodes are voters",
            )
            .await
            .unwrap();

        // A committed lease replicates to the grown member.
        let resp = crate::lease_group::propose(
            boot.raft(),
            LeaseRequest::Assign {
                group: 1,
                node: boot_id,
            },
        )
        .await
        .unwrap();
        let epoch = resp.data.unwrap().epoch;
        // The non-bootstrap node applied it.
        let target = if boot_is_1 { &p2 } else { &p1 };
        target
            .raft()
            .wait(Some(Duration::from_secs(15)))
            .applied_index_at_least(Some(resp.log_id.index), "follower applied the lease")
            .await
            .unwrap();
        assert_eq!(
            other_store.current_lease(1),
            Some(LeaseRecord {
                holder: boot_id,
                epoch
            })
        );

        p1.raft().shutdown().await.unwrap();
        p2.raft().shutdown().await.unwrap();
    }

    /// A change of voters that the library cannot make in one step is two entries, and
    /// the second is written by the task that asked for the change. Here that task is
    /// dropped after the first, under a leader that stays; a node that died or lost
    /// the lead between the two leaves the same state behind, and is not played here.
    /// The first entry commits, and the group stands between the old voters and the
    /// new, where a decision takes a majority of each. Nothing in the library writes
    /// the second entry by itself, and the reconcile used to wait for a change in
    /// flight to settle, so the group stayed there for good. Grown from one voter that
    /// way, it could never lose its first node again. The leader's next reconcile now
    /// writes the second entry.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_change_of_voters_cut_between_its_two_entries_is_completed() {
        let cut = cut_between(["j-node-1", "j-node-2", "j-node-3"]).await;
        let (p1, all) = (&cut.planes[0], cut.all.clone());
        let completes = tick(&cut.recon, p1, &all, Duration::from_secs(20)).await;
        assert_eq!(completes, MembershipAction::Complete(all.clone()));
        let view = raft_view(p1.raft());
        assert!(!view.changing && view.voters == all, "{view:?}");
        assert_eq!(view.unfinished, None);
        for plane in &cut.planes {
            plane.raft().shutdown().await.unwrap();
        }
    }

    /// The same group, and the one new voter that answered answers no longer. The
    /// entry that completes the change is written and cannot commit. The reconcile
    /// that wrote it comes back after its wait, so the rest of the driver's tick is
    /// not held, and the next one sees a change in flight and waits. When the voter
    /// answers again the entry commits.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn completing_a_change_does_not_hold_the_tick_while_the_new_voters_are_silent() {
        let cut = cut_between(["k-node-1", "k-node-2", "k-node-3"]).await;
        let (p1, p2, all) = (&cut.planes[0], &cut.planes[1], cut.all.clone());
        let (silent, _taken) = mpsc::unbounded_channel();
        p1.register(&n("k-node-2"), silent.clone(), silent);
        let began = std::time::Instant::now();
        let completes = tick(&cut.recon, p1, &all, COMPLETE_WAIT * 3).await;
        assert_eq!(completes, MembershipAction::Complete(all.clone()));
        assert!(began.elapsed() >= COMPLETE_WAIT, "{:?}", began.elapsed());
        let view = raft_view(p1.raft());
        assert!(view.changing, "{view:?}");
        assert!(
            view.unfinished.is_none(),
            "the completing entry was never written: this leader's lease had run out \
             before the tick, which takes a stall of seconds in the test: {view:?}"
        );
        let waits = tick(&cut.recon, p1, &all, Duration::from_secs(5)).await;
        assert_eq!(waits, MembershipAction::None);

        link(p1, "k-node-1", p2, "k-node-2");
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while raft_view(p1.raft()).changing {
            assert!(
                std::time::Instant::now() < deadline,
                "the change never settled: {:?}",
                raft_view(p1.raft())
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(raft_view(p1.raft()).voters, all);
        for plane in &cut.planes {
            plane.raft().shutdown().await.unwrap();
        }
    }

    /// A lease group left between the two entries of a change ([`cut_between`]).
    struct Cut {
        /// The leader, and the one node that answers it.
        planes: [DurablePlane; 2],
        _stores: [LeaseStore; 2],
        /// The voters the change was on its way to: all three nodes.
        all: BTreeSet<RaftNodeId>,
        recon: MembershipReconciler,
        /// The far ends of the links that answer nothing.
        _silent: Vec<mpsc::UnboundedReceiver<PeerMessage>>,
    }

    /// Join `a` and `b` by a link that carries their frames both ways.
    fn link(a: &DurablePlane, a_name: &str, b: &DurablePlane, b_name: &str) {
        let (io_a, io_b) = tokio::io::duplex(256 * 1024);
        let (a_tx, a_rx) = mpsc::unbounded_channel();
        let (b_tx, b_rx) = mpsc::unbounded_channel();
        a.register(&n(b_name), a_tx.clone(), a_tx.clone());
        b.register(&n(a_name), b_tx.clone(), b_tx.clone());
        spawn_link(a.clone(), io_a, a_tx, a_rx);
        spawn_link(b.clone(), io_b, b_tx, b_rx);
    }

    /// Three nodes by `names`, of which the first leads alone and takes the other
    /// two in over links that answer nothing. A task asks for the three to be the
    /// voters and is gone after the first entry of that change. The second node
    /// then answers, the entry commits, and the group stands between its two sets
    /// of voters with nobody left to write the second entry but the reconcile.
    async fn cut_between(names: [&str; 3]) -> Cut {
        let (p1, s1) = node(names[0]).await;
        let (p2, s2) = node(names[1]).await;
        let ids = names.map(|name| raft_id(&n(name)));
        let recon = MembershipReconciler::new(ids[0], true, 5);
        let first = tick(&recon, &p1, &set(&ids[..1]), Duration::from_secs(15)).await;
        assert!(matches!(first, MembershipAction::Initialize(_)));
        p1.raft()
            .wait(Some(Duration::from_secs(15)))
            .state(ServerState::Leader, "the first node leads")
            .await
            .unwrap();

        // One voter to three is not a change the library makes in one entry. The
        // first entry is written and cannot commit: one of the new voters has to
        // acknowledge it.
        let mut kept = Vec::new();
        for (name, id) in [(names[1], ids[1]), (names[2], ids[2])] {
            let (silent, taken) = mpsc::unbounded_channel();
            p1.register(&n(name), silent.clone(), silent);
            kept.push(taken);
            let add = || p1.raft().add_learner(id, BasicNode::default(), false);
            crate::lease_group::leased(add).await.unwrap();
        }
        let all = set(&ids);
        let (raft, wanted) = (p1.raft().clone(), all.clone());
        let asked = tokio::spawn(async move {
            let change = ChangeMembers::ReplaceAllVoters(wanted);
            let _ = raft.change_membership(change, true).await;
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while raft_view(p1.raft()).voters != all {
            assert!(
                std::time::Instant::now() < deadline,
                "the change was never begun"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // The task that asked is gone before the second entry.
        asked.abort();
        let _ = asked.await;
        let view = raft_view(p1.raft());
        assert!(view.changing && view.unfinished.is_none(), "{view:?}");
        // While the first entry has not committed, the reconcile waits as before.
        let waits = tick(&recon, &p1, &all, Duration::from_secs(5)).await;
        assert_eq!(waits, MembershipAction::None);

        link(&p1, names[0], &p2, names[1]);
        while raft_view(p1.raft()).unfinished != Some(all.clone()) {
            assert!(
                std::time::Instant::now() < deadline,
                "the first entry of the change never committed: {:?}",
                raft_view(p1.raft())
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Cut {
            planes: [p1, p2],
            _stores: [s1, s2],
            all,
            recon,
            _silent: kept,
        }
    }

    /// Two nodes for the tests of a log that starts over: the first leads alone and
    /// the second is its learner, joined by a link.
    struct Pair {
        planes: [DurablePlane; 2],
        stores: [LeaseStore; 2],
        ids: [RaftNodeId; 2],
        recon: MembershipReconciler,
    }

    impl Pair {
        async fn start(names: [&str; 2]) -> Pair {
            let (p1, s1) = node(names[0]).await;
            let (p2, s2) = node(names[1]).await;
            let ids = names.map(|name| raft_id(&n(name)));
            let recon = MembershipReconciler::new(ids[0], true, 5);
            let first = tick(&recon, &p1, &set(&ids[..1]), Duration::from_secs(15)).await;
            assert!(matches!(first, MembershipAction::Initialize(_)));
            let wait = p1.raft().wait(Some(Duration::from_secs(15)));
            wait.state(ServerState::Leader, "it leads").await.unwrap();
            link(&p1, names[0], &p2, names[1]);
            let add = || p1.raft().add_learner(ids[1], BasicNode::default(), false);
            crate::lease_group::leased(add).await.unwrap();
            Pair {
                planes: [p1, p2],
                stores: [s1, s2],
                ids,
                recon,
            }
        }

        fn leader(&self) -> &LeaseRaft {
            self.planes[0].raft()
        }

        /// The driver's step on the leader, with `desired` wished for.
        fn step(&self, desired: &[RaftNodeId]) -> Step {
            let view = raft_view(self.leader());
            let (desired, leases) = (set(desired), &self.stores[0]);
            step(&self.recon, &view, &desired, &BTreeMap::new(), leases)
        }

        /// Arm the lease state over one group that names both nodes, and wait until
        /// the learner has applied it.
        async fn arm(&self, names: [&str; 2]) {
            let propose = |request| crate::lease_group::propose(self.leader(), request);
            propose(LeaseRequest::SetReplicas { r: 2 }).await.unwrap();
            let assign = LeaseRequest::Assign {
                group: 0,
                node: self.ids[0],
            };
            propose(assign).await.unwrap();
            let arm = LeaseRequest::Arm {
                at: self.stores[0].state().high_epoch(),
                names: vec![
                    (self.ids[0], names[0].to_owned()),
                    (self.ids[1], names[1].to_owned()),
                ],
                sets: vec![(0, self.ids.to_vec())],
            };
            propose(arm).await.unwrap();
            assert!(self.stores[0].is_armed());
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            // The learner has applied it, and the leader has its acknowledgement:
            // a step that makes the learner a voter goes by the leader's record.
            let fed = || {
                let acked = raft_view(self.leader()).caught_up.contains(&self.ids[1]);
                self.stores[1].is_armed() && acked
            };
            while !fed() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the learner was not fed"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }

    /// A node the lease state names stays a member while it is away, so when it
    /// comes back with its lease log lost it is the member the leader has an
    /// acknowledgement of. The driver's step says, on an armed state, that this
    /// node's log may start over, and the same leader then feeds it from the first
    /// entry. On a state that is not armed the step drops the node as before and
    /// lets no log start over.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_named_node_that_lost_its_lease_log_is_fed_again_by_the_same_leader() {
        let names = ["so1", "so2"];
        let pair = Pair::start(names).await;
        let ids = pair.ids;
        // The second node has left the cluster: only the first is wished for.
        let unarmed = Step {
            action: MembershipAction::Drop(set(&ids[1..])),
            start_over: set(&[]),
        };
        assert_eq!(pair.step(&ids[..1]), unarmed);
        pair.arm(names).await;
        let armed = Step {
            action: MembershipAction::None,
            start_over: set(&ids[1..]),
        };
        assert_eq!(pair.step(&ids[..1]), armed);
        // A node that does not lead lets no log start over.
        let follows = RaftView {
            is_leader: false,
            ..raft_view(pair.leader())
        };
        let (wished, leases) = (set(&ids[..1]), &pair.stores[0]);
        let follower = step(&pair.recon, &follows, &wished, &BTreeMap::new(), leases);
        assert_eq!(follower.start_over, set(&[]));

        // The second node loses its lease log and starts again under its name.
        pair.planes[1].raft().shutdown().await.unwrap();
        let (p3, s3) = node(names[1]).await;
        let mut start_over = StartOver::default();
        let given = ticked(&mut start_over, pair.leader(), &armed.start_over).await;
        assert_eq!(given, (vec![Told::Noted], set(&[])));
        link(&pair.planes[0], names[0], &p3, names[1]);
        // One entry more, from after the node was back: the seal of the one group.
        let leases = &pair.stores[0];
        assert!(!leases.state().chains_empty());
        let seal = LeaseRequest::Seal {
            seals: vec![(0, leases.state().get(0).expect("a lease").epoch)],
        };
        (crate::lease_group::propose(pair.leader(), seal).await).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !(s3.is_armed() && s3.state().chains_empty()) {
            assert!(
                std::time::Instant::now() < deadline,
                "the node that lost its log was not fed again: {:?}",
                raft_view(pair.leader())
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(raft_view(pair.leader()).is_leader);
        for raft in [pair.leader(), p3.raft()] {
            raft.shutdown().await.unwrap();
        }
    }

    /// The leader keeps what it was told about a member across a change of members.
    /// So when a named node is wished for again and the step makes it a voter, the
    /// step gives it no leave to start over, and the leave it had as a non-voter is
    /// taken back before the promotion. As a voter it then loses its lease log, and
    /// is fed nothing: a voter's log that went backwards is not for the leader to
    /// overlook, armed or not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_made_a_voter_again_keeps_no_leave_to_start_over() {
        let names = ["sv1", "sv2"];
        let pair = Pair::start(names).await;
        let ids = pair.ids;
        pair.arm(names).await;
        let mut start_over = StartOver::default();
        let learner = pair.step(&ids[..1]).start_over;
        let given = ticked(&mut start_over, pair.leader(), &learner).await;
        assert_eq!(given, (vec![Told::Noted], set(&[])));

        let both = set(&ids);
        let step = pair.step(&ids);
        let wanted = MembershipAction::Reconcile {
            target_voters: both.clone(),
            add_as_learner: set(&[]),
        };
        assert_eq!((&step.action, &step.start_over), (&wanted, &set(&[])));
        // The leave is taken back, and the lease group says that it took note:
        // nothing holds the promotion, and the driver's step applies it.
        let taken = ticked(&mut start_over, pair.leader(), &step.start_over).await;
        assert_eq!(taken, (vec![Told::Noted], set(&[])));
        let bound = Duration::from_secs(15);
        let change = apply_step(pair.leader(), &mut start_over, &step);
        let change = tokio::time::timeout(bound, change).await;
        assert_eq!(change.expect("the promotion ended").unwrap(), Applied::Done);
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let settled = || {
            let view = raft_view(pair.leader());
            view.voters == both && !view.changing
        };
        while !settled() {
            assert!(std::time::Instant::now() < deadline, "it was not promoted");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // As a voter it loses its lease log, and is not fed.
        let fed = fed_after_losing_its_log(&pair, names).await;
        assert!(!fed, "a voter's lost log was started over");
    }

    /// The second node of `pair` loses its lease log and comes back under its name,
    /// and the leader is given a second to feed it: whether it was fed. Both lease
    /// groups are stopped at the end.
    async fn fed_after_losing_its_log(pair: &Pair, names: [&str; 2]) -> bool {
        pair.planes[1].raft().shutdown().await.unwrap();
        let (p3, s3) = node(names[1]).await;
        link(&pair.planes[0], names[0], &p3, names[1]);
        // SETTLE(start-over-withdrawn): the claim of both callers is a negative, that
        // a leader that holds no leave feeds a voter whose log went backwards
        // nothing. With a leave the node is fed within a tenth of this second.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let fed = s3.is_armed();
        for raft in [pair.leader(), p3.raft()] {
            let _ = raft.shutdown().await;
        }
        fed
    }

    /// One tick of the keeper against a real lease group, which is given a long
    /// time to answer where the driver gives it a second: the answers in the order
    /// of the tellings, and the nodes the tick leaves unsure.
    async fn ticked(
        keeper: &mut StartOver,
        raft: &LeaseRaft,
        nodes: &BTreeSet<RaftNodeId>,
    ) -> (Vec<Told>, BTreeSet<RaftNodeId>) {
        let answers = keeper.tell(raft, nodes, Duration::from_secs(15)).await;
        let unsure = keeper.heard(nodes, &answers);
        (answers.into_iter().map(|(_, told)| told).collect(), unsure)
    }

    /// What the real lease group answers, read as it is. The leader takes note for a
    /// member, when a leave is given and when it is taken back. For a node that is
    /// no member it holds nothing, and a node that does not lead holds nothing for
    /// anyone: neither leaves a node unsure. A lease group whose task has ended
    /// gives no answer: the leave may stand, and is asked for again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_the_lease_group_answers_about_a_leave_is_read_as_it_is() {
        let pair = Pair::start(["sw1", "sw2"]).await;
        let (ids, none) = (pair.ids, set(&[]));
        let (member, stranger) = (set(&ids[1..]), set(&[99]));
        let mut leader = StartOver::default();
        let given = ticked(&mut leader, pair.leader(), &member).await;
        assert_eq!(given, (vec![Told::Noted], none.clone()));
        let taken = ticked(&mut leader, pair.leader(), &stranger).await;
        assert_eq!(taken, (vec![Told::Noted, Told::Nothing], none.clone()));
        let gone = ticked(&mut leader, pair.leader(), &none).await;
        assert_eq!(gone, (vec![Told::Nothing], none.clone()));

        let follower = pair.planes[1].raft();
        let mut other = StartOver::default();
        let given = ticked(&mut other, follower, &set(&ids[..1])).await;
        assert_eq!(given, (vec![Told::Nothing], none.clone()));
        let taken = ticked(&mut other, follower, &none).await;
        assert_eq!(taken, (vec![Told::Nothing], none.clone()));

        let mut ended = StartOver::default();
        let given = ticked(&mut ended, pair.leader(), &member).await;
        assert_eq!(given, (vec![Told::Noted], none.clone()));
        pair.leader().shutdown().await.unwrap();
        // The driver's own tick, with its one second: the answer comes at once.
        assert_eq!(ended.tick(pair.leader(), &none).await, member);
        // And the leave is asked for again at the next tick.
        let again = ticked(&mut ended, pair.leader(), &none).await;
        assert_eq!(again, (vec![Told::Unknown], member));
        follower.shutdown().await.unwrap();
    }

    /// The driver's step holds a change of voters back while the node it promotes
    /// may still hold a leave, and applies whatever promotes no such node. Here the
    /// lease group's task has ended, so the taking back gets no answer; had the
    /// change been applied all the same, the step would have ended in the error of a
    /// lease group that is gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_drivers_step_holds_a_promotion_back_while_a_leave_may_stand() {
        let names = ["sx1", "sx2"];
        let pair = Pair::start(names).await;
        let ids = pair.ids;
        pair.arm(names).await;
        let mut start_over = StartOver::default();
        // The learner is named and not wished for: it stays, with a leave.
        let kept = pair.step(&ids[..1]);
        let applied = apply_step(pair.leader(), &mut start_over, &kept).await;
        assert_eq!(applied.unwrap(), Applied::Done);
        assert_eq!(start_over.given, set(&ids[1..]));

        pair.leader().shutdown().await.unwrap();
        let promoting = Step {
            action: MembershipAction::Reconcile {
                target_voters: set(&ids),
                add_as_learner: set(&[]),
            },
            start_over: set(&[]),
        };
        for held_for in 1..=2 {
            let held = apply_step(pair.leader(), &mut start_over, &promoting).await;
            assert_eq!(held.unwrap(), Applied::Held(set(&ids[1..])));
            assert_eq!(start_over.held_for, held_for);
        }
        // What makes no unsure node a voter is not held.
        let other = Step {
            action: MembershipAction::None,
            start_over: set(&[]),
        };
        let applied = apply_step(pair.leader(), &mut start_over, &other).await;
        assert_eq!(applied.unwrap(), Applied::Done);
        assert_eq!(start_over.held_for, 0, "the hold is over");
        pair.planes[1].raft().shutdown().await.unwrap();
    }

    /// A node that votes already holds no change back, though by the driver's books
    /// a leave may stand for it: the step reads the group's voters, and no step
    /// makes such a node a voter. Here the lease group's task has ended, so the
    /// taking back gets no answer and the node is unsure; the step is not held all
    /// the same, and its action, to voters the group has already, asks nothing of
    /// the lease group that is gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_that_votes_already_holds_no_change_back() {
        let names = ["sw1", "sw2"];
        let pair = Pair::start(names).await;
        let ids = pair.ids;
        pair.arm(names).await;
        let mut start_over = StartOver::default();
        let both = Step {
            action: MembershipAction::Reconcile {
                target_voters: set(&ids),
                add_as_learner: set(&[]),
            },
            start_over: set(&[]),
        };
        let bound = Duration::from_secs(15);
        let change = apply_step(pair.leader(), &mut start_over, &both);
        let change = tokio::time::timeout(bound, change).await;
        assert_eq!(change.expect("the promotion ended").unwrap(), Applied::Done);
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let settled = || {
            let view = raft_view(pair.leader());
            view.voters == set(&ids) && !view.changing
        };
        while !settled() {
            assert!(std::time::Instant::now() < deadline, "it was not promoted");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // The books say that the second node was given a leave, and nobody answers.
        start_over.given = set(&ids[1..]);
        pair.leader().shutdown().await.unwrap();
        let unsure = ticked(&mut start_over, pair.leader(), &set(&[])).await;
        assert_eq!(unsure, (vec![Told::Unknown], set(&ids[1..])));
        let again = apply_step(pair.leader(), &mut start_over, &both).await;
        assert_eq!(again.unwrap(), Applied::Done);
        assert_eq!(start_over.held_for, 0);
        assert_eq!(start_over.given, set(&ids[1..]), "it is asked for again");
        pair.planes[1].raft().shutdown().await.unwrap();
    }

    /// A step that names a node that votes gives it no leave: the step reads the
    /// group's voters before it tells anything. Such a step comes of a view that is
    /// behind, where the node was made a voter under another leader meanwhile. The
    /// driver's books hold no leave after it, and neither does the lease group: the
    /// node then loses its lease log and is fed nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_that_votes_gets_no_leave_from_a_step_that_is_behind() {
        let names = ["sy1", "sy2"];
        let pair = Pair::start(names).await;
        let ids = pair.ids;
        pair.arm(names).await;
        let mut start_over = StartOver::default();
        let both = Step {
            action: MembershipAction::Reconcile {
                target_voters: set(&ids),
                add_as_learner: set(&[]),
            },
            start_over: set(&[]),
        };
        let bound = Duration::from_secs(15);
        let change = apply_step(pair.leader(), &mut start_over, &both);
        let change = tokio::time::timeout(bound, change).await;
        assert_eq!(change.expect("the promotion ended").unwrap(), Applied::Done);
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let settled = || {
            let view = raft_view(pair.leader());
            view.voters == set(&ids) && !view.changing
        };
        while !settled() {
            assert!(std::time::Instant::now() < deadline, "it was not promoted");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // The step of a view from before: the second node as a named non-voter.
        let behind = Step {
            action: MembershipAction::None,
            start_over: set(&ids[1..]),
        };
        let applied = apply_step(pair.leader(), &mut start_over, &behind).await;
        assert_eq!(applied.unwrap(), Applied::Done);
        assert_eq!(start_over.given, set(&[]), "a leave for a node that votes");

        // And the lease group itself holds none: the node loses its lease log, as a
        // voter, and is fed nothing.
        let fed = fed_after_losing_its_log(&pair, names).await;
        assert!(!fed, "a voter's lost log was started over");
    }

    /// What the lease group is told in one tick, by a script of its answers, and
    /// the nodes the tick gives back as unsure.
    fn told(
        keeper: &mut StartOver,
        nodes: &[RaftNodeId],
        answers: &[Told],
    ) -> (Vec<(RaftNodeId, bool)>, BTreeSet<RaftNodeId>) {
        let said = keeper.tellings(&set(nodes));
        assert_eq!(
            said.len(),
            answers.len(),
            "an answer for every telling: {said:?}"
        );
        let heard: Vec<_> = said.iter().copied().zip(answers.iter().copied()).collect();
        let unsure = keeper.heard(&set(nodes), &heard);
        (said, unsure)
    }

    /// A leave whose taking back got no answer may still stand. It is taken back
    /// again at every tick until the lease group says that it took note, or that it
    /// holds none, and the node is given back as unsure for as long.
    #[test]
    fn a_leave_whose_taking_back_got_no_answer_is_taken_back_again() {
        let mut keeper = StartOver::default();
        let given = told(&mut keeper, &[5, 6], &[Told::Noted, Told::Noted]);
        assert_eq!(given, (vec![(5, true), (6, true)], set(&[])));
        // Neither is named any more: 5's taking back gets no answer, 6's does.
        let first = told(&mut keeper, &[], &[Told::Unknown, Told::Noted]);
        assert_eq!(first, (vec![(5, false), (6, false)], set(&[5])));
        // Only 5 is taken back again, and again, until it is known.
        let again = told(&mut keeper, &[], &[Told::Unknown]);
        assert_eq!(again, (vec![(5, false)], set(&[5])));
        let noted = told(&mut keeper, &[], &[Told::Noted]);
        assert_eq!(noted, (vec![(5, false)], set(&[])));
        assert_eq!(told(&mut keeper, &[], &[]), (vec![], set(&[])));
        // A lease group that holds no leave, and can hold none, is not asked again.
        let _ = told(&mut keeper, &[7], &[Told::Noted]);
        let none = told(&mut keeper, &[], &[Told::Nothing]);
        assert_eq!(none, (vec![(7, false)], set(&[])));
        assert_eq!(told(&mut keeper, &[], &[]), (vec![], set(&[])));
    }

    /// The leaves are taken back before any is given, so that what little time a
    /// tick has goes to them first. A leave that was given with no answer may have
    /// been heard: it is remembered, and taken back when its node is named no more.
    #[test]
    fn a_leave_given_with_no_answer_is_remembered() {
        let mut keeper = StartOver::default();
        let given = told(&mut keeper, &[5], &[Told::Unknown]);
        assert_eq!(given, (vec![(5, true)], set(&[])));
        let both = told(&mut keeper, &[6], &[Told::Noted, Told::Noted]);
        assert_eq!(both, (vec![(5, false), (6, true)], set(&[])));
        // A node that is named again while its taking back is not known is given
        // the leave, and is unsure no longer.
        let lost = told(&mut keeper, &[], &[Told::Unknown]);
        assert_eq!(lost, (vec![(6, false)], set(&[6])));
        let back = told(&mut keeper, &[6], &[Told::Noted]);
        assert_eq!(back, (vec![(6, true)], set(&[])));
    }

    /// Which actions make a node a voter: a change of voters to a set with the node
    /// in it, where the node does not vote yet. Nothing else does, also not the
    /// completing of a change, whose nodes vote already. The hold that goes by this
    /// has its own test.
    #[test]
    fn an_action_that_makes_an_unsure_node_a_voter_is_seen() {
        let (unsure, voters) = (set(&[3]), set(&[1, 2]));
        let to = |target: &[RaftNodeId]| MembershipAction::Reconcile {
            target_voters: set(target),
            add_as_learner: set(&[3]),
        };
        assert!(promotes(&to(&[1, 2, 3]), &unsure, &voters));
        assert!(!promotes(&to(&[1, 2]), &unsure, &voters));
        assert!(!promotes(&to(&[1, 2, 3]), &set(&[]), &voters));
        // A node that votes already is made a voter by nothing.
        let voting = set(&[1, 2, 3]);
        assert!(!promotes(&to(&[1, 2, 3]), &unsure, &voting));
        for other in [
            MembershipAction::None,
            MembershipAction::Initialize(set(&[3])),
            MembershipAction::Drop(set(&[3])),
            MembershipAction::Complete(set(&[1, 3])),
        ] {
            assert!(!promotes(&other, &unsure, &voters), "{other:?}");
        }
    }

    /// A lease state that is not armed names no node, and with no names every
    /// action is the one that was decided: the driver of a broker without agreed
    /// sets does what it did.
    #[test]
    fn with_no_names_every_membership_action_is_the_one_decided() {
        let actions = [
            MembershipAction::None,
            MembershipAction::Initialize(set(&[1])),
            MembershipAction::Reconcile {
                target_voters: set(&[1, 2, 3]),
                add_as_learner: set(&[4]),
            },
            MembershipAction::Drop(set(&[5, 6])),
            MembershipAction::Complete(set(&[1, 2, 3])),
        ];
        assert_eq!(crate::lease_raft::LeaseMap::new().names().count(), 0);
        for action in actions {
            assert_eq!(keep_named(action.clone(), &BTreeSet::new()), action);
        }
    }

    /// A node that has left the cluster and that a set still names is not dropped
    /// from the lease group; the ones nobody names are. Where all of them are
    /// named there is nothing to do.
    #[test]
    fn a_buried_node_a_chain_names_is_not_dropped() {
        let named = set(&[5, 9]);
        let dropped = keep_named(MembershipAction::Drop(set(&[5, 6])), &named);
        assert_eq!(dropped, MembershipAction::Drop(set(&[6])));
        let kept = keep_named(MembershipAction::Drop(set(&[5, 9])), &named);
        assert_eq!(kept, MembershipAction::None);
    }

    /// The names are the lease state's own: every node a set or an unsealed earlier
    /// set mentions. The seal that takes away the last set naming a node takes its
    /// name too, and the node is dropped with the next reconcile.
    #[test]
    fn it_is_dropped_after_the_seal_that_removes_its_last_mention() {
        let mut state = crate::lease_raft::LeaseMap::new();
        state.apply(&LeaseRequest::Assign { group: 0, node: 7 });
        let pairs = |ids: &[RaftNodeId]| -> Vec<(RaftNodeId, String)> {
            ids.iter().map(|id| (*id, format!("node-{id}"))).collect()
        };
        state.apply(&LeaseRequest::Arm {
            at: state.high_epoch(),
            names: pairs(&[7, 8]),
            sets: vec![(0, vec![7, 8])],
        });
        // 7 is buried: its group goes to 8 with a new member, and the set from
        // before still names it.
        let moved = LeaseRequest::Place {
            names: pairs(&[8, 9]),
            changes: vec![crate::lease_raft::SetChange {
                group: 0,
                expect: state.get(0).expect("a lease").epoch,
                set: vec![8, 9],
            }],
        };
        state.apply(&moved);
        let mentioned = |state: &crate::lease_raft::LeaseMap| -> BTreeSet<RaftNodeId> {
            state.names().map(|(id, _)| id).collect()
        };
        assert_eq!(mentioned(&state), set(&[7, 8, 9]));
        let drop = MembershipAction::Drop(set(&[7]));
        assert_eq!(
            keep_named(drop.clone(), &mentioned(&state)),
            MembershipAction::None
        );
        let carried = state.get(0).expect("a lease").epoch;
        state.apply(&LeaseRequest::Seal {
            seals: vec![(0, carried)],
        });
        assert_eq!(mentioned(&state), set(&[8, 9]));
        assert_eq!(keep_named(drop.clone(), &mentioned(&state)), drop);
    }

    /// A buried voter is demoted though the lease state names it: the reconcile
    /// that reshapes the voters is passed through, and only the removal waits.
    #[test]
    fn a_buried_voter_is_demoted_though_it_is_named() {
        let recon = MembershipReconciler::new(1, true, 3);
        // 3 has left the cluster; 4 can take its seat.
        let view = leader(&[1, 2, 3], &[1, 2, 3, 4]);
        let decided = recon.decide(&view, &set(&[1, 2, 4]));
        let MembershipAction::Reconcile { target_voters, .. } = &decided else {
            panic!("not a reconcile: {decided:?}");
        };
        assert_eq!(*target_voters, set(&[1, 2, 4]));
        assert_eq!(keep_named(decided.clone(), &set(&[3])), decided);
        // Demoted, it is a learner nobody wants any more, and it stays for its name.
        let view = leader(&[1, 2, 4], &[1, 2, 3, 4]);
        let then = recon.decide(&view, &set(&[1, 2, 4]));
        assert_eq!(then, MembershipAction::Drop(set(&[3])));
        assert_eq!(keep_named(then, &set(&[3])), MembershipAction::None);
    }

    /// One decide and apply on `plane`, as a driver's tick does, within `bound`.
    async fn tick(
        recon: &MembershipReconciler,
        plane: &DurablePlane,
        desired: &BTreeSet<RaftNodeId>,
        bound: Duration,
    ) -> MembershipAction {
        let action = recon.decide(&raft_view(plane.raft()), desired);
        tokio::time::timeout(bound, apply_action(plane.raft(), &action))
            .await
            .expect("the reconcile waits for a member that does not answer")
            .unwrap();
        action
    }

    /// A member that gossip shows alive and that does not answer on the lease group
    /// does not hold the reconcile: it returns, the node is in the group as a learner
    /// and no voter, the next decision has nothing to do, and the leader still
    /// commits. With openraft 0.10 the reconcile waited without a bound for such a
    /// node to catch up, inside the driver's tick, so no lease moved in the whole
    /// cluster until the node answered or the leader changed. And a voter that has
    /// nothing of the lease log counts against the quorum: of two voters with one
    /// silent, nothing commits.
    ///
    /// Then the node's link is replaced by one it answers on, as the hub does it: the
    /// new link is registered and nothing fails what was sent on the old. The append
    /// that went into the silent link ends at its deadline, replication goes on over
    /// the new link, and a later tick makes the node a voter.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_member_that_does_not_answer_does_not_hold_the_reconcile() {
        let (p1, s1) = node("q-node-1").await;
        let (p2, s2) = node("q-node-2").await;
        let (r1, r2) = (raft_id(&n("q-node-1")), raft_id(&n("q-node-2")));
        let recon = MembershipReconciler::new(r1, true, 5);
        let alone = set(&[r1]);
        let first = tick(&recon, &p1, &alone, Duration::from_secs(15)).await;
        assert!(matches!(first, MembershipAction::Initialize(_)));
        p1.raft()
            .wait(Some(Duration::from_secs(15)))
            .state(ServerState::Leader, "the first node leads")
            .await
            .unwrap();

        // The second node's link takes every frame and answers none.
        let (silent, _kept) = mpsc::unbounded_channel();
        p1.register(&n("q-node-2"), silent.clone(), silent);
        let desired = set(&[r1, r2]);
        let grown = tick(&recon, &p1, &desired, Duration::from_secs(20)).await;
        assert!(matches!(grown, MembershipAction::Reconcile { .. }));
        let view = raft_view(p1.raft());
        assert!(view.nodes.contains(&r2), "it is in the group, as a learner");
        assert_eq!(
            view.voters, alone,
            "a member with nothing of the log is no voter"
        );
        assert_eq!(view.caught_up, alone, "the leader has reached itself alone");
        assert_eq!(view.fed, alone, "and no other node follows its log");
        // A learner that has acknowledged nothing is given no lease, though the ring
        // names it the owner of some groups: the others are assigned.
        let mut ring = crate::placement::Placement::new(n("q-node-1"), 2);
        ring.observe(&n("q-node-2"), crate::swim::MemberState::Alive, "q:2", None);
        let assigner = crate::lease_assign::LeaseAssigner::new(Arc::new(RwLock::new(ring)));
        let its = (assigner.pending(&s1).iter())
            .filter(|(_, node)| *node == r2)
            .count();
        let all = usize::try_from(crate::placement::NUM_GROUPS).unwrap();
        assert!(its > 0 && its < all, "{its} groups are the learner's");
        let made =
            tokio::time::timeout(Duration::from_secs(10), assigner.reconcile(p1.raft(), &s1))
                .await
                .expect("the leader lost its quorum to a silent member");
        assert_eq!(made.unwrap(), all - its);
        assert_eq!(assigner.pending(&s1).len(), its, "the learner's are held");
        // The next tick has nothing to do: the member is in the group, and it fills
        // no seat while the leader's replication has not reached it.
        let again = tick(&recon, &p1, &desired, Duration::from_secs(1)).await;
        assert_eq!(again, MembershipAction::None);
        assert_eq!(raft_view(p1.raft()).voters, alone);
        // The leader still commits.
        let mine = (0..crate::placement::NUM_GROUPS)
            .find(|group| {
                s1.current_lease(*group)
                    .is_some_and(|lease| lease.holder == r1)
            })
            .expect("a group of the leader's own");
        let assign = LeaseRequest::Assign {
            group: mine,
            node: r1,
        };
        let last = p1.raft().metrics().borrow_watched().last_log_index;
        let committed = tokio::time::timeout(
            Duration::from_secs(10),
            crate::lease_group::propose(p1.raft(), assign),
        )
        .await
        .expect("the leader lost its quorum to a silent voter")
        .unwrap();
        assert!(Some(committed.log_id.index) > last, "a new entry committed");
        assert_eq!(s1.current_lease(mine).map(|lease| lease.holder), Some(r1));

        // A new link replaces the silent one, and nothing fails what was sent on the
        // old: the node answers from here on, and a later tick makes it a voter.
        let (io1, io2) = tokio::io::duplex(256 * 1024);
        let (out1_tx, out1_rx) = mpsc::unbounded_channel();
        let (out2_tx, out2_rx) = mpsc::unbounded_channel();
        p1.register(&n("q-node-2"), out1_tx.clone(), out1_tx.clone());
        p2.register(&n("q-node-1"), out2_tx.clone(), out2_tx.clone());
        spawn_link(p1.clone(), io1, out1_tx, out1_rx);
        spawn_link(p2.clone(), io2, out2_tx, out2_rx);
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while raft_view(p1.raft()).voters != desired {
            assert!(
                std::time::Instant::now() < deadline,
                "the member answers and was never made a voter: {:?}",
                p1.raft().metrics().borrow_watched().replication
            );
            tick(&recon, &p1, &desired, Duration::from_secs(20)).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // It follows the log now, and gets the groups that were held for it, from
        // whichever of the two leads by then.
        while !assigner.pending(&s1).is_empty() {
            assert!(
                std::time::Instant::now() < deadline,
                "the member follows the log and its groups were never assigned"
            );
            for (plane, store) in [(&p1, &s1), (&p2, &s2)] {
                let pass = assigner.reconcile(plane.raft(), store);
                let _ = tokio::time::timeout(Duration::from_secs(10), pass).await;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let holders: BTreeSet<RaftNodeId> = (0..crate::placement::NUM_GROUPS)
            .filter_map(|group| s1.current_lease(group).map(|lease| lease.holder))
            .collect();
        assert_eq!(holders, desired, "both nodes hold groups");

        p1.raft().shutdown().await.unwrap();
        p2.raft().shutdown().await.unwrap();
    }
}
