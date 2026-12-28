//! The durable plane's invariant catalog, as executable checkers
//! ([ADR 0042](../../../docs/adr/0042-durable-plane-stress-harness.md) T1).
//!
//! One place states what the durable plane guarantees; scenario tests and the
//! harness layers (ADR 0042 T2/T3) choose *what to do* and assert through these
//! checkers, never re-deriving *what must hold*. Each checker either observes
//! events as they happen (the ledger types) or checks a state snapshot (the pure
//! functions); all of them report [`Violation`]s — empty means the invariant holds
//! — and [`assert_holds`] panics with every violation's detail for test use.
//!
//! The catalog:
//!
//! - **Acked durability** ([`AckLedger`], ADR 0006/0018): every quorum-acked
//!   append is present, byte identical, in any later recovery of that log until a
//!   truncation covering it is **issued** (a truncation is only issued for
//!   client-acked data, so issuing discharges the promise even under-replicated);
//!   nothing at or below a **quorum-acked** truncation ever resurrects.
//! - **Epoch fencing** ([`FenceLog`], ADR 0006 §1): once a replica acknowledges an
//!   op at epoch E for a group, it never accepts an op at an epoch `< E` for that
//!   group. Refusals are always allowed (a persist failure refuses a current
//!   epoch); *acceptance of a stale epoch* is the violation.
//! - **Lease monotonicity** ([`LeaseLog`], ADR 0006/0021): minted lease epochs are
//!   strictly increasing (one shared counter — this is what makes an epoch a fence
//!   token), and the [`LeaseMap`] agrees with the mint history: one holder per
//!   group, the latest assignment.
//! - **Retained token monotonicity + convergence** ([`TokenLog`],
//!   [`check_retained_convergence`], ADR 0037 §3): a retained cache applies
//!   strictly increasing `(epoch, offset)` tokens per topic — a stale value never
//!   overwrites a newer one, a cleared topic never resurrects — and after a heal
//!   every node's cache is identical.
//! - **Session singularity** ([`check_session_singularity`], ADR 0005/0031): one
//!   client id has at most one live session cluster-wide.
//! - **Recovery honesty** ([`check_recovery_honesty`], ADR 0017): an attach
//!   reports a session present only when the durable truth is present, absent only
//!   when it is absent, and refuses loudly (`Unavailable`) rather than guess —
//!   never a fabricated clean session over a recoverable one.
//! - **Bounded structures** ([`check_bound`], ADR 0041): a bounded queue, table,
//!   or map holds its bound through fault schedules, not only in steady state.

use crate::lease::Epoch;
use crate::lease_raft::{
    AgreedLease, GroupId, LeaseMap, LeaseRecord, LeaseRequest, LeaseResponse, LeaseView,
    RaftNodeId, CHAIN_MAX, GROUPS_MAX, NAMES_MAX, NAME_MAX_BYTES, SET_MAX,
};
use mqtt_storage::repl::LogEntry;
use mqtt_storage::Offset;
use std::collections::{BTreeMap, BTreeSet};

/// A retained convergence token: the `(epoch, offset)` a value committed at
/// (ADR 0037 §3). Ordered lexicographically, which is exactly the supersedes rule.
pub type Token = (u64, u64);

/// One invariant violation: which invariant, and what was observed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation {
    /// The invariant that failed (a stable, greppable name).
    pub invariant: &'static str,
    /// What was observed, with enough context to debug from.
    pub detail: String,
}

impl std::fmt::Display for Violation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}] {}", self.invariant, self.detail)
    }
}

/// Panic with every violation if any were reported. The test-side terminal for
/// every checker: `assert_holds(&ledger.verify_recovered(...))`.
///
/// # Panics
/// If `violations` is non-empty, listing each one.
pub fn assert_holds(violations: &[Violation]) {
    assert!(
        violations.is_empty(),
        "durable-plane invariant violations:\n{}",
        violations
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n")
    );
}

fn violation(invariant: &'static str, detail: String) -> Violation {
    Violation { invariant, detail }
}

// ---------------------------------------------------------------------------
// Acked durability
// ---------------------------------------------------------------------------

/// Per-key ledger state: what has been acknowledged for one log.
#[derive(Debug, Default, Clone)]
struct KeyAcks {
    /// Acked appends still under promise: offset → record bytes. A truncation
    /// *issue* prunes entries it covers (the promise is discharged).
    appends: BTreeMap<Offset, Vec<u8>>,
    /// The no-resurrection floor: the highest **quorum-acked** truncation
    /// (`up_to`, inclusive); 0 = none. Only a quorum-acked truncation is
    /// guaranteed visible to any later read quorum.
    floor: Offset,
}

/// The acked-durability ledger (ADR 0006/0018): record what the durable plane
/// *acknowledged* — the quorum-acked appends a PUBACK was released on, the acked
/// truncations — then verify a recovery (takeover merge, restart) against it.
///
/// The ledger is the caller's view: only record an append **after** it returned
/// `Ok(offset)`, a truncation after it returned `Ok`. Entries the plane committed
/// but never acknowledged may legitimately appear in a recovery (a below-quorum
/// write that reached one replica); the ledger does not flag them — the contract
/// is about what was *promised*, in both directions.
#[derive(Debug, Default, Clone)]
pub struct AckLedger {
    keys: BTreeMap<String, KeyAcks>,
}

impl AckLedger {
    /// An empty ledger.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Record that `key`'s append of `record` was acknowledged at `offset`.
    pub fn ack_append(&mut self, key: &str, offset: Offset, record: &[u8]) {
        self.keys
            .entry(key.to_string())
            .or_default()
            .appends
            .insert(offset, record.to_vec());
    }

    /// Record that `key`'s truncation up to `up_to` (inclusive) was **issued**.
    /// A truncation is only ever issued for data the caller has finished with
    /// (client-acked messages), so the durability promise for those offsets is
    /// discharged the moment it is issued — even if the truncation never reaches
    /// quorum. It does NOT set the no-resurrection floor: an under-replicated
    /// truncation can legally resurface its offsets on recovery (a duplicate
    /// replay, not data loss).
    pub fn note_truncate_issued(&mut self, key: &str, up_to: Offset) {
        let k = self.keys.entry(key.to_string()).or_default();
        let keep = k.appends.split_off(&(up_to + 1));
        k.appends = keep;
    }

    /// Record that `key`'s truncation up to `up_to` (inclusive) reached a
    /// **quorum**: promises discharged, and — because any later read quorum
    /// intersects the truncation's acceptors — offsets at or below it must never
    /// resurface (the no-resurrection floor).
    pub fn ack_truncate(&mut self, key: &str, up_to: Offset) {
        self.note_truncate_issued(key, up_to);
        let k = self.keys.entry(key.to_string()).or_default();
        k.floor = k.floor.max(up_to);
    }

    /// Record that `key`'s log removal was acknowledged: every promise made so far
    /// for the key is discharged (the caller asked for the data to go away).
    pub fn ack_remove(&mut self, key: &str) {
        self.keys.remove(key);
    }

    /// Verify a recovered copy of `key`'s log — a takeover's
    /// [`merge_replica_logs`](crate::cluster_log::merge_replica_logs) output, a
    /// reopened replica's entries — against everything acknowledged for it.
    ///
    /// Checks: recovered offsets strictly increase (well-formedness); every acked
    /// append above the acked truncation floor is present with identical bytes
    /// (durability); no recovered entry sits at or below the floor (resurrection);
    /// a recovered entry at an acked offset carries the acked bytes (integrity).
    #[must_use]
    pub fn verify_recovered(&self, key: &str, recovered: &[LogEntry]) -> Vec<Violation> {
        let mut out = Vec::new();
        let acks = self.keys.get(key).cloned().unwrap_or_default();

        let mut prev: Option<Offset> = None;
        for e in recovered {
            if let Some(p) = prev {
                if e.offset <= p {
                    out.push(violation(
                        "log-well-formed",
                        format!("{key}: offset {} follows {p} (not increasing)", e.offset),
                    ));
                }
            }
            prev = Some(e.offset);

            if e.offset <= acks.floor {
                out.push(violation(
                    "no-resurrection",
                    format!(
                        "{key}: offset {} resurfaced at or below the acked truncation {}",
                        e.offset, acks.floor
                    ),
                ));
            }
            if let Some(acked) = acks.appends.get(&e.offset) {
                if acked != &e.record {
                    out.push(violation(
                        "acked-integrity",
                        format!(
                            "{key}: offset {} recovered with different bytes than were acked",
                            e.offset
                        ),
                    ));
                }
            }
        }

        for offset in acks.appends.keys() {
            if !recovered.iter().any(|e| e.offset == *offset) {
                out.push(violation(
                    "acked-durability",
                    format!("{key}: acked offset {offset} missing from the recovered log"),
                ));
            }
        }
        out
    }
}

// ---------------------------------------------------------------------------
// Epoch fencing
// ---------------------------------------------------------------------------

/// The epoch-fencing observer (ADR 0006 §1): feed it every replica accept/refuse
/// decision **in the order the replica made them**, then [`verify`](Self::verify).
///
/// The invariant is one-directional: once an op at epoch E was *accepted* for a
/// group, accepting a later op at an epoch `< E` for that group is a violation
/// (a deposed holder wrote through the fence). Refusals are always legal — a
/// replica may refuse a current-epoch op (persist failure, unreachable).
#[derive(Debug, Default, Clone)]
pub struct FenceLog {
    /// `(group, epoch, accepted)` in decision order.
    decisions: Vec<(GroupId, Epoch, bool)>,
}

impl FenceLog {
    /// An empty fence log.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Record one replica decision: an op for `group` at `epoch` was `accepted`.
    pub fn observe(&mut self, group: GroupId, epoch: Epoch, accepted: bool) {
        self.decisions.push((group, epoch, accepted));
    }

    /// Verify the fencing invariant over every recorded decision.
    #[must_use]
    pub fn verify(&self) -> Vec<Violation> {
        let mut out = Vec::new();
        let mut high: BTreeMap<GroupId, Epoch> = BTreeMap::new();
        for (group, epoch, accepted) in &self.decisions {
            if !accepted {
                continue;
            }
            let fence = high.entry(*group).or_insert(0);
            if *epoch < *fence {
                out.push(violation(
                    "epoch-fencing",
                    format!(
                        "group {group}: accepted an op at stale epoch {epoch} after \
                         acknowledging epoch {fence}"
                    ),
                ));
            }
            *fence = (*fence).max(*epoch);
        }
        out
    }
}

// ---------------------------------------------------------------------------
// Lease monotonicity
// ---------------------------------------------------------------------------

/// The lease-mint observer (ADR 0006/0021): feed it every [`LeaseResponse`] in
/// commit order, then verify the epoch counter and (optionally) the live map.
#[derive(Debug, Default, Clone)]
pub struct LeaseLog {
    minted: Vec<LeaseResponse>,
}

impl LeaseLog {
    /// An empty lease log.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Record one committed lease assignment.
    pub fn observe(&mut self, response: LeaseResponse) {
        self.minted.push(response);
    }

    /// Record every lease one applied request minted: the leases `after` holds that
    /// `before` did not, in the order of their epochs. A request that mints for many
    /// groups returns its last lease only, so its return is not what to
    /// [`observe`](Self::observe).
    pub fn observe_step(&mut self, before: &LeaseMap, after: &LeaseMap) {
        let mut minted: Vec<LeaseResponse> = after
            .leases()
            .filter(|(group, lease)| before.get(*group) != Some(*lease))
            .map(|(group, lease)| LeaseResponse {
                group,
                holder: lease.holder,
                epoch: lease.epoch,
            })
            .collect();
        minted.sort_by_key(|lease| lease.epoch);
        self.minted.extend(minted);
    }

    /// Verify that minted epochs are **strictly increasing** across all groups —
    /// the one-shared-counter contract that makes an epoch usable as a fence token.
    #[must_use]
    pub fn verify(&self) -> Vec<Violation> {
        let mut out = Vec::new();
        let mut prev: Option<Epoch> = None;
        for r in &self.minted {
            if let Some(p) = prev {
                if r.epoch <= p {
                    out.push(violation(
                        "lease-epoch-monotonic",
                        format!(
                            "group {}: minted epoch {} does not exceed the previous mint {p}",
                            r.group, r.epoch
                        ),
                    ));
                }
            }
            prev = Some(r.epoch);
        }
        out
    }

    /// Verify `map` agrees with the mint history: each group's current lease is
    /// exactly the **last** assignment observed for it (one holder per group), and
    /// the map's high-water epoch is at least every minted epoch.
    #[must_use]
    pub fn verify_map(&self, map: &LeaseMap) -> Vec<Violation> {
        let mut out = Vec::new();
        let mut last: BTreeMap<GroupId, (RaftNodeId, Epoch)> = BTreeMap::new();
        for r in &self.minted {
            last.insert(r.group, (r.holder, r.epoch));
        }
        for (group, (holder, epoch)) in &last {
            match map.get(*group) {
                None => out.push(violation(
                    "lease-map-agreement",
                    format!("group {group}: assigned to node {holder} but the map has no lease"),
                )),
                Some(rec) if rec.holder != *holder || rec.epoch != *epoch => out.push(violation(
                    "lease-map-agreement",
                    format!(
                        "group {group}: map holds (node {}, epoch {}) but the last mint was \
                         (node {holder}, epoch {epoch})",
                        rec.holder, rec.epoch
                    ),
                )),
                Some(_) => {}
            }
        }
        if let Some(max) = self.minted.iter().map(|r| r.epoch).max() {
            if map.high_epoch() < max {
                out.push(violation(
                    "lease-map-agreement",
                    format!(
                        "map high epoch {} is behind the minted epoch {max}",
                        map.high_epoch()
                    ),
                ));
            }
        }
        out
    }
}

// ---------------------------------------------------------------------------
// Agreed replica sets (ADR 0094 D1)
// ---------------------------------------------------------------------------

/// Whether `set` has the shape of a replica set: 1 to [`SET_MAX`] nodes, none twice.
fn is_replica_set(set: &[RaftNodeId]) -> bool {
    (1..=SET_MAX).contains(&set.len()) && set.iter().collect::<BTreeSet<_>>().len() == set.len()
}

/// What one leased group of an armed state has wrong: its set, its chain and its
/// tenure, each by itself and against the others.
fn agreed_group_faults(
    armed_at: Epoch,
    group: GroupId,
    lease: LeaseRecord,
    agreed: &AgreedLease,
) -> Vec<String> {
    let mut faults = Vec::new();
    if group >= GROUPS_MAX {
        faults.push(format!("group {group}: beyond the placement groups"));
    }
    if !is_replica_set(&agreed.set) {
        faults.push(format!(
            "group {group}: the set {:?} is not a set",
            agreed.set
        ));
    }
    if agreed.set.first() != Some(&lease.holder) {
        faults.push(format!(
            "group {group}: the set does not begin with holder {}",
            lease.holder
        ));
    }
    if lease.epoch <= armed_at {
        faults.push(format!(
            "group {group}: epoch {} is from before the arming",
            lease.epoch
        ));
    }
    if agreed.chain.len() > CHAIN_MAX {
        faults.push(format!("group {group}: a chain of {}", agreed.chain.len()));
    }
    if !agreed.chain.windows(2).all(|w| w[0].epoch < w[1].epoch) {
        faults.push(format!("group {group}: the chain's epochs do not rise"));
    }
    if !agreed.chain.iter().all(|link| link.epoch < lease.epoch) {
        faults.push(format!(
            "group {group}: a chain entry at or above the present epoch"
        ));
    }
    if !agreed
        .chain
        .iter()
        .skip(1)
        .all(|link| link.epoch > armed_at)
    {
        faults.push(format!(
            "group {group}: a second chain entry from before the arming"
        ));
    }
    if !agreed.chain.iter().all(|link| is_replica_set(&link.set)) {
        faults.push(format!("group {group}: a chain entry's set is not a set"));
    }
    // The tenure: every entry from it on is the present holder's, and the newest one
    // before it, if it is still there, is another node's.
    let (before, within): (Vec<_>, Vec<_>) = agreed
        .chain
        .iter()
        .partition(|link| link.epoch < agreed.tenure);
    if agreed.tenure > lease.epoch {
        faults.push(format!(
            "group {group}: tenure {} is above the epoch",
            agreed.tenure
        ));
    }
    if !within
        .iter()
        .all(|link| link.set.first() == Some(&lease.holder))
    {
        faults.push(format!(
            "group {group}: an entry of another holder within the tenure"
        ));
    }
    if before
        .last()
        .is_some_and(|link| link.set.first() == Some(&lease.holder))
    {
        faults.push(format!(
            "group {group}: the tenure starts after an entry of its holder"
        ));
    }
    if agreed
        .members()
        .iter()
        .any(|id| !agreed.names.contains_key(id))
    {
        faults.push(format!("group {group}: a member without a name"));
    }
    faults
}

/// What the names of an armed state have wrong, given the nodes its sets and chains
/// mention.
fn agreed_name_faults(map: &LeaseMap, mentioned: &BTreeSet<RaftNodeId>) -> Vec<String> {
    let mut faults = Vec::new();
    let names: BTreeMap<RaftNodeId, &str> = map.names().collect();
    if names.keys().copied().collect::<BTreeSet<_>>() != *mentioned {
        faults.push("the names are not those of the nodes the sets and chains mention".into());
    }
    let distinct: BTreeSet<&str> = names.values().copied().collect();
    if distinct.len() != names.len() {
        faults.push("two nodes share a name".into());
    }
    if !names
        .values()
        .all(|name| (1..=NAME_MAX_BYTES).contains(&name.len()))
    {
        faults.push("a name is empty or too long".into());
    }
    if names.len() > NAMES_MAX {
        faults.push(format!("{} names", names.len()));
    }
    faults
}

/// The rules one lease state keeps when it holds agreed replica sets (ADR 0094 D1).
/// A state that is not armed holds none, by its type, and has nothing to check here:
/// that its bytes are the older ones is the encoder's tests' to show.
#[must_use]
pub fn check_agreed(map: &LeaseMap) -> Vec<Violation> {
    let mut faults = Vec::new();
    if let Some(armed_at) = map.armed_at() {
        let mut epochs = BTreeSet::new();
        let mut mentioned = BTreeSet::new();
        for (group, lease) in map.leases() {
            let Some(agreed) = map.view(group).agreed else {
                faults.push(format!("group {group}: a lease and no agreed set"));
                continue;
            };
            faults.extend(agreed_group_faults(armed_at, group, lease, &agreed));
            for epoch in agreed
                .chain
                .iter()
                .map(|link| link.epoch)
                .chain([lease.epoch])
            {
                if epoch == 0 || epoch > map.high_epoch() {
                    faults.push(format!(
                        "group {group}: epoch {epoch} is not one the counter gave"
                    ));
                }
                if !epochs.insert(epoch) {
                    faults.push(format!("group {group}: epoch {epoch} is held twice"));
                }
            }
            mentioned.extend(agreed.members());
        }
        faults.extend(agreed_name_faults(map, &mentioned));
        if map.replication().change.is_some() {
            faults.push("an armed state holds an open replication-factor change".into());
        }
    }
    let fail = |detail| violation("agreed-sets", detail);
    faults.into_iter().map(fail).collect()
}

/// A group's chain as (epoch, set) pairs.
fn chain_of(agreed: &AgreedLease) -> Vec<(Epoch, &[RaftNodeId])> {
    let links = agreed.chain.iter();
    links
        .map(|link| (link.epoch, link.set.as_slice()))
        .collect()
}

/// What an arming did wrong: `after` is armed and `before` was not.
fn arming_faults(before: &LeaseMap, req: &LeaseRequest, after: &LeaseMap) -> Vec<String> {
    let mut faults = Vec::new();
    if !matches!(req, LeaseRequest::Arm { .. }) || after.armed_at() != Some(before.high_epoch()) {
        faults.push("armed by something other than an arming at the counter".into());
    }
    let mut minted = before.high_epoch();
    for (group, was) in before.leases() {
        minted += 1;
        let kept = after.get(group).is_some_and(|l| l.holder == was.holder);
        let agreed = after.view(group).agreed;
        let chained = agreed.as_ref().is_some_and(|a| {
            chain_of(a) == [(was.epoch, a.set.as_slice())] && a.tenure == was.epoch
        });
        if !kept {
            faults.push(format!("group {group}: an arming moved its holder"));
        }
        if after.get(group).map(|l| l.epoch) != Some(minted) {
            faults.push(format!("group {group}: not minted again in its turn"));
        }
        if !chained {
            faults.push(format!(
                "group {group}: its lease is not what the arming chained"
            ));
        }
    }
    if after.leases().count() != before.leases().count() {
        faults.push("an arming added or removed a lease".into());
    }
    faults
}

/// What a step did wrong to one group of a state that is armed before and after.
fn armed_group_faults(
    group: GroupId,
    req: &LeaseRequest,
    was: &LeaseView,
    now: &LeaseView,
) -> Vec<String> {
    let mut faults = Vec::new();
    let (Some(lease), Some(agreed)) = (now.lease, &now.agreed) else {
        if was.lease.is_some() {
            faults.push(format!("group {group}: its lease is gone"));
        }
        return faults;
    };
    let (Some(old), Some(replaced)) = (was.lease, &was.agreed) else {
        // A first lease: nothing before it, and a tenure of its own.
        if !agreed.chain.is_empty() || agreed.tenure != lease.epoch {
            faults.push(format!("group {group}: a first lease with a past"));
        }
        return faults;
    };
    if old.epoch == lease.epoch {
        let suffix = chain_of(replaced).ends_with(&chain_of(agreed));
        let gone = replaced.chain.len().saturating_sub(agreed.chain.len());
        let removed = &replaced.chain[..gone];
        // A seal for this group that names an epoch the group had, above everything
        // that went.
        let by_seal = matches!(req, LeaseRequest::Seal { seals } if seals.iter().any(
            |(named, carried)| *named == group
                && removed.iter().all(|link| link.epoch < *carried)
                && (*carried == old.epoch
                    || replaced.chain.iter().any(|link| link.epoch == *carried))
        ));
        if old != lease || agreed.set != replaced.set {
            faults.push(format!(
                "group {group}: its set changed within epoch {}",
                old.epoch
            ));
        }
        if agreed.tenure != replaced.tenure {
            faults.push(format!(
                "group {group}: its tenure moved within epoch {}",
                old.epoch
            ));
        }
        if !suffix {
            faults.push(format!(
                "group {group}: its chain changed other than at its oldest end"
            ));
        }
        if gone > 0 && !by_seal {
            faults.push(format!(
                "group {group}: a chain entry left without its seal"
            ));
        }
    } else {
        let mut kept = chain_of(replaced);
        kept.push((old.epoch, replaced.set.as_slice()));
        let tenure = if old.holder == lease.holder {
            replaced.tenure
        } else {
            lease.epoch
        };
        if chain_of(agreed) != kept {
            faults.push(format!(
                "group {group}: what epoch {} replaced is not kept",
                lease.epoch
            ));
        }
        if agreed.tenure != tenure {
            faults.push(format!(
                "group {group}: tenure {} at epoch {}",
                agreed.tenure, lease.epoch
            ));
        }
        if !matches!(req, LeaseRequest::Place { .. }) {
            faults.push(format!("group {group}: a new epoch without a set change"));
        }
    }
    faults
}

/// What a disarming did wrong: `before` is armed and `after` is not.
fn disarming_faults(before: &LeaseMap, req: &LeaseRequest, after: &LeaseMap) -> Vec<String> {
    let mut faults = Vec::new();
    if !matches!(req, LeaseRequest::Disarm { at } if *at == before.high_epoch()) {
        faults.push("disarmed by something other than a disarming at the counter".into());
    }
    if !before.leases().eq(after.leases()) || before.high_epoch() != after.high_epoch() {
        faults.push("a disarming changed a lease or the counter".into());
    }
    if before.replication() != after.replication() {
        faults.push("a disarming changed the replication record".into());
    }
    if !before.chains_empty() {
        faults.push("disarmed with an entry on a chain".into());
    }
    if before.replication().change.is_some() {
        faults.push("disarmed with a factor change open".into());
    }
    if before.leases().next().is_none() {
        faults.push("disarmed without a lease".into());
    }
    faults
}

/// The rules one applied lease request keeps (ADR 0094 D1): `after` is `before` with
/// `req` applied.
///
/// - The epoch counter never falls, a new lease is above it, and the start of a
///   group's tenure never falls.
/// - A request for an armed state does nothing to one that is not, and the requests
///   from before do nothing to an armed one, but for a factor founded while no group
///   has a lease. A state is armed only by an arming and disarmed only by a disarming,
///   which leaves the leases as they are.
/// - **A set changes only with its epoch**, and what is replaced is kept: the chain
///   afterwards is the chain before with the replaced epoch and its set at the end.
/// - **An entry leaves a chain only by a seal** that names a later epoch of its group.
/// - A node keeps its name.
/// - For the four requests of ADR 0094, [`LeaseMap::refusal`] is given exactly when
///   the request changes nothing. For a set change and a seal that refusal is itself
///   read off what applying does, so this rule says nothing about whether they should
///   have applied; the tests of the requests, and the schedules' own count, do.
#[must_use]
pub fn check_lease_step(before: &LeaseMap, req: &LeaseRequest, after: &LeaseMap) -> Vec<Violation> {
    let mut faults = Vec::new();
    let changed = before != after;

    if after.high_epoch() < before.high_epoch() {
        faults.push("the epoch counter fell".into());
    }
    for (group, lease) in after.leases() {
        if before.get(group) != Some(lease) && lease.epoch <= before.high_epoch() {
            faults.push(format!(
                "group {group}: a new lease at a used epoch {}",
                lease.epoch
            ));
        }
    }
    let groups: BTreeSet<GroupId> = before
        .leases()
        .chain(after.leases())
        .map(|(g, _)| g)
        .collect();
    for group in &groups {
        if after.tenure_start(*group) < before.tenure_start(*group) {
            faults.push(format!("group {group}: the start of its tenure fell"));
        }
    }
    if req.is_agreed_sets() && before.refusal(req).is_some() == changed {
        faults.push(format!(
            "refusal {:?}, changed {changed}",
            before.refusal(req)
        ));
    }

    match (before.armed_at(), after.armed_at()) {
        (None, None) => {
            if req.is_agreed_sets() && changed {
                faults.push("changed a state that is not armed".into());
            }
        }
        (None, Some(_)) => faults.extend(arming_faults(before, req, after)),
        (Some(_), None) => faults.extend(disarming_faults(before, req, after)),
        (Some(armed_at), Some(still)) => {
            let founding = matches!(req, LeaseRequest::SetReplicas { .. });
            if !req.is_agreed_sets() && changed && !(founding && before.leases().next().is_none()) {
                faults.push("a request from before agreed sets changed an armed state".into());
            }
            if armed_at != still {
                faults.push("the arming point moved".into());
            }
            for group in &groups {
                let (was, now) = (before.view(*group), after.view(*group));
                faults.extend(armed_group_faults(*group, req, &was, &now));
            }
            let named: BTreeMap<RaftNodeId, &str> = before.names().collect();
            if after
                .names()
                .any(|(id, name)| named.get(&id).is_some_and(|was| *was != name))
            {
                faults.push("a node's name changed".into());
            }
        }
    }
    let fail = |detail| violation("agreed-step", format!("{req}: {detail}"));
    faults.into_iter().map(fail).collect()
}

// ---------------------------------------------------------------------------
// Retained token monotonicity + convergence
// ---------------------------------------------------------------------------

/// The retained-application observer (ADR 0037 §3): feed it every token a cache
/// **applied** (fan-out, back-fill, recovery — anything that changed the cache),
/// per topic, in application order. Verification is immediate: an application
/// whose token does not strictly exceed the topic's held token is the violation
/// (a stale value overwrote a newer one — the resurrection path).
#[derive(Debug, Default, Clone)]
pub struct TokenLog {
    applied: Vec<(String, Token)>,
}

impl TokenLog {
    /// An empty token log.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Record that a cache applied `token` for `topic`.
    pub fn observe_applied(&mut self, topic: &str, token: Token) {
        self.applied.push((topic.to_string(), token));
    }

    /// Verify per-topic strict monotonicity over every recorded application.
    #[must_use]
    pub fn verify(&self) -> Vec<Violation> {
        let mut out = Vec::new();
        let mut held: BTreeMap<&str, Token> = BTreeMap::new();
        for (topic, token) in &self.applied {
            if let Some(h) = held.get(topic.as_str()) {
                if token <= h {
                    out.push(violation(
                        "retained-token-monotonic",
                        format!("{topic}: applied token {token:?} at or below the held {h:?}"),
                    ));
                    continue; // the held token stays the high-water
                }
            }
            held.insert(topic.as_str(), *token);
        }
        out
    }
}

/// One node's retained cache snapshot for convergence checking: per topic, the
/// held token and payload bytes.
pub type RetainedSnapshot = BTreeMap<String, (Token, Vec<u8>)>;

/// Verify retained convergence (ADR 0037): after a heal + quiesce, every node's
/// cache must be identical — same topics, same tokens, same payloads. `caches` is
/// `(node label, snapshot)`; the first snapshot is the reference.
#[must_use]
pub fn check_retained_convergence(caches: &[(&str, RetainedSnapshot)]) -> Vec<Violation> {
    let mut out = Vec::new();
    let Some(((first_node, reference), rest)) = caches.split_first() else {
        return out;
    };
    for (node, cache) in rest {
        for (topic, held) in reference {
            match cache.get(topic) {
                None => out.push(violation(
                    "retained-convergence",
                    format!("{topic}: present on {first_node}, missing on {node}"),
                )),
                Some(other) if other != held => out.push(violation(
                    "retained-convergence",
                    format!(
                        "{topic}: {first_node} holds token {:?}, {node} holds {:?} \
                         (or differing payloads)",
                        held.0, other.0
                    ),
                )),
                Some(_) => {}
            }
        }
        for topic in cache.keys() {
            if !reference.contains_key(topic) {
                out.push(violation(
                    "retained-convergence",
                    format!("{topic}: present on {node}, missing on {first_node}"),
                ));
            }
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Session singularity
// ---------------------------------------------------------------------------

/// Verify session singularity (ADR 0005/0031): across `live` — one `(node label,
/// client id)` pair per **live** session — no client id appears more than once
/// (neither on two nodes nor twice on one).
#[must_use]
pub fn check_session_singularity(live: &[(&str, &str)]) -> Vec<Violation> {
    let mut out = Vec::new();
    let mut seen: BTreeMap<&str, &str> = BTreeMap::new();
    for (node, client) in live {
        if let Some(first) = seen.get(client) {
            out.push(violation(
                "session-singularity",
                format!("client {client:?} live on {first} and {node} at once"),
            ));
        } else {
            seen.insert(client, node);
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Recovery honesty
// ---------------------------------------------------------------------------

/// The durable truth about a session at the moment of an attach, as the scenario
/// knows it (it created the state, so it knows).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurableTruth {
    /// A recoverable session exists for the client.
    Present,
    /// No session exists for the client.
    Absent,
    /// The scenario cannot say (e.g. a fault window made the outcome racy).
    Unknown,
}

/// What the attach reported to the client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttachReport {
    /// CONNACK sent with this `session present` flag.
    SessionPresent(bool),
    /// The attach refused loudly (`Unavailable`) rather than answer.
    RefusedUnavailable,
}

/// Verify recovery honesty (ADR 0017): the attach never fabricates a clean
/// session over a recoverable one, never invents a session that does not exist,
/// and may always refuse loudly instead of guessing.
#[must_use]
pub fn check_recovery_honesty(
    client: &str,
    truth: DurableTruth,
    report: AttachReport,
) -> Vec<Violation> {
    match (truth, report) {
        (DurableTruth::Present, AttachReport::SessionPresent(false)) => vec![violation(
            "recovery-honesty",
            format!("client {client:?}: a recoverable session was answered `present = false` (fabricated clean session, ADR 0017)"),
        )],
        (DurableTruth::Absent, AttachReport::SessionPresent(true)) => vec![violation(
            "recovery-honesty",
            format!("client {client:?}: no session exists but the attach answered `present = true`"),
        )],
        // A loud refusal is always honest; Unknown truth constrains nothing.
        _ => Vec::new(),
    }
}

// ---------------------------------------------------------------------------
// Bounded structures
// ---------------------------------------------------------------------------

/// Verify a bounded structure holds its bound (ADR 0041): `len > bound` is the
/// violation. Named so a schedule-end sweep reads as a catalog check.
#[must_use]
pub fn check_bound(name: &str, len: usize, bound: usize) -> Vec<Violation> {
    if len > bound {
        vec![violation(
            "bounded-structures",
            format!("{name}: length {len} exceeds its bound {bound}"),
        )]
    } else {
        Vec::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lease_raft::LeaseRequest;

    fn entry(offset: Offset, record: &[u8]) -> LogEntry {
        LogEntry {
            offset,
            record: record.to_vec(),
        }
    }

    /// The ledger passes a faithful recovery — including unacked extras a
    /// below-quorum write may have left — and an acked-remove discharges promises.
    #[test]
    fn ack_ledger_accepts_a_faithful_recovery() {
        let mut ledger = AckLedger::new();
        ledger.ack_append("k", 1, b"a");
        ledger.ack_append("k", 2, b"b");
        ledger.ack_truncate("k", 1);
        // Offset 3 was committed but never acked: allowed to appear.
        let recovered = [entry(2, b"b"), entry(3, b"unacked")];
        assert_holds(&ledger.verify_recovered("k", &recovered));

        // An ISSUED (under-replicated) truncation discharges durability for 2 —
        // its absence is fine — but sets no floor: its reappearance is also fine
        // (a duplicate replay, not data loss).
        ledger.note_truncate_issued("k", 2);
        assert_holds(&ledger.verify_recovered("k", &[]));
        assert_holds(&ledger.verify_recovered("k", &[entry(2, b"b")]));
        // The quorum-acked truncation at 1 still floors resurrection there.
        assert!(ledger
            .verify_recovered("k", &[entry(1, b"a")])
            .iter()
            .any(|v| v.invariant == "no-resurrection"));

        ledger.ack_remove("k");
        assert_holds(&ledger.verify_recovered("k", &[]));
    }

    /// Each failure shape is caught and named: a lost acked entry, corrupted acked
    /// bytes, a resurrected truncated offset, and a non-increasing log.
    #[test]
    fn ack_ledger_catches_loss_corruption_resurrection_and_disorder() {
        let mut ledger = AckLedger::new();
        ledger.ack_append("k", 1, b"a");
        ledger.ack_append("k", 2, b"b");
        ledger.ack_truncate("k", 1);

        let lost = ledger.verify_recovered("k", &[]);
        assert_eq!(lost.len(), 1, "{lost:?}");
        assert_eq!(lost[0].invariant, "acked-durability");

        let corrupt = ledger.verify_recovered("k", &[entry(2, b"MANGLED")]);
        assert!(corrupt.iter().any(|v| v.invariant == "acked-integrity"));

        let resurrected = ledger.verify_recovered("k", &[entry(1, b"a"), entry(2, b"b")]);
        assert!(resurrected.iter().any(|v| v.invariant == "no-resurrection"));

        let disordered = ledger.verify_recovered("k", &[entry(2, b"b"), entry(2, b"b")]);
        assert!(disordered.iter().any(|v| v.invariant == "log-well-formed"));
    }

    /// Fencing allows monotone acceptance and any refusal, and catches exactly a
    /// stale-epoch acceptance — per group, not across groups.
    #[test]
    fn fence_log_catches_a_stale_acceptance_only() {
        let mut ok = FenceLog::new();
        ok.observe(1, 5, true);
        ok.observe(1, 5, true); // same epoch again: fine (>= fence)
        ok.observe(1, 3, false); // stale refused: exactly right
        ok.observe(2, 3, true); // another group at a lower epoch: independent
        ok.observe(1, 7, true);
        assert_holds(&ok.verify());

        let mut bad = FenceLog::new();
        bad.observe(1, 5, true);
        bad.observe(1, 3, true); // deposed holder wrote through the fence
        let violations = bad.verify();
        assert_eq!(violations.len(), 1, "{violations:?}");
        assert_eq!(violations[0].invariant, "epoch-fencing");
    }

    /// Lease epochs must strictly increase across groups (one shared counter), and
    /// the map must agree with the mint history; both directions are caught.
    #[test]
    fn lease_log_checks_the_counter_and_the_map() {
        let mut map = LeaseMap::new();
        let mut log = LeaseLog::new();
        for (group, node) in [(1u64, 10u64), (2, 11), (1, 12)] {
            log.observe(map.apply(&LeaseRequest::Assign { group, node }).unwrap());
        }
        assert_holds(&log.verify());
        assert_holds(&log.verify_map(&map));

        // A reused epoch (two mints at 3) violates the counter contract.
        let mut reused = LeaseLog::new();
        reused.observe(LeaseResponse {
            group: 1,
            holder: 10,
            epoch: 3,
        });
        reused.observe(LeaseResponse {
            group: 2,
            holder: 11,
            epoch: 3,
        });
        assert!(reused
            .verify()
            .iter()
            .any(|v| v.invariant == "lease-epoch-monotonic"));

        // A map that missed the last assignment disagrees with the history.
        let stale_map = LeaseMap::new();
        assert!(log
            .verify_map(&stale_map)
            .iter()
            .any(|v| v.invariant == "lease-map-agreement"));
    }

    /// Token applications must strictly increase per topic; equal or lower tokens
    /// are the ADR 0037 resurrection shape and are caught.
    #[test]
    fn token_log_catches_non_monotonic_application() {
        let mut ok = TokenLog::new();
        ok.observe_applied("t", (1, 1));
        ok.observe_applied("t", (1, 2));
        ok.observe_applied("u", (1, 1)); // per topic, not global
        ok.observe_applied("t", (5, 1)); // epoch beats offset lexicographically
        assert_holds(&ok.verify());

        let mut bad = TokenLog::new();
        bad.observe_applied("t", (2, 2));
        bad.observe_applied("t", (2, 2)); // idempotent re-apply must be skipped, not applied
        bad.observe_applied("t", (1, 9)); // stale epoch resurrection
        let violations = bad.verify();
        assert_eq!(violations.len(), 2, "{violations:?}");
        assert!(violations
            .iter()
            .all(|v| v.invariant == "retained-token-monotonic"));
    }

    /// Convergence compares topics, tokens, and payloads across every node, in
    /// both directions (missing on either side is caught).
    #[test]
    fn retained_convergence_catches_divergence_both_ways() {
        let snap = |pairs: &[(&str, Token, &[u8])]| -> RetainedSnapshot {
            pairs
                .iter()
                .map(|(t, tok, p)| ((*t).to_string(), (*tok, p.to_vec())))
                .collect()
        };
        let a = snap(&[("t", (2, 2), b"v2")]);
        let same = snap(&[("t", (2, 2), b"v2")]);
        assert_holds(&check_retained_convergence(&[
            ("a", a.clone()),
            ("b", same),
        ]));

        let stale = snap(&[("t", (1, 1), b"v1")]);
        let extra = snap(&[("t", (2, 2), b"v2"), ("ghost", (1, 3), b"boo")]);
        let empty = snap(&[]);
        for other in [stale, extra, empty] {
            let violations = check_retained_convergence(&[("a", a.clone()), ("b", other)]);
            assert!(
                violations
                    .iter()
                    .all(|v| v.invariant == "retained-convergence")
                    && !violations.is_empty(),
                "{violations:?}"
            );
        }
    }

    /// A client id live twice — on two nodes or twice on one — is caught.
    #[test]
    fn session_singularity_catches_a_doubled_client() {
        assert_holds(&check_session_singularity(&[
            ("a", "c1"),
            ("a", "c2"),
            ("b", "c3"),
        ]));
        let cross = check_session_singularity(&[("a", "c1"), ("b", "c1")]);
        assert_eq!(cross.len(), 1, "{cross:?}");
        assert_eq!(cross[0].invariant, "session-singularity");
        let same_node = check_session_singularity(&[("a", "c1"), ("a", "c1")]);
        assert_eq!(same_node.len(), 1, "{same_node:?}");
    }

    /// Honesty: fabrication and invention are violations; a loud refusal never is,
    /// and an unknown truth constrains nothing.
    #[test]
    fn recovery_honesty_allows_refusal_catches_fabrication() {
        use AttachReport::{RefusedUnavailable, SessionPresent};
        use DurableTruth::{Absent, Present, Unknown};

        assert_holds(&check_recovery_honesty("c", Present, SessionPresent(true)));
        assert_holds(&check_recovery_honesty("c", Absent, SessionPresent(false)));
        assert_holds(&check_recovery_honesty("c", Present, RefusedUnavailable));
        assert_holds(&check_recovery_honesty("c", Unknown, SessionPresent(false)));

        let fabricated = check_recovery_honesty("c", Present, SessionPresent(false));
        assert_eq!(fabricated.len(), 1, "{fabricated:?}");
        assert_eq!(fabricated[0].invariant, "recovery-honesty");
        let invented = check_recovery_honesty("c", Absent, SessionPresent(true));
        assert_eq!(invented.len(), 1, "{invented:?}");
    }

    /// The bound check is exact: at the bound holds, one past it is caught.
    #[test]
    fn bound_check_is_exact() {
        assert_holds(&check_bound("q", 100, 100));
        let over = check_bound("q", 101, 100);
        assert_eq!(over.len(), 1, "{over:?}");
        assert_eq!(over[0].invariant, "bounded-structures");
    }
}
