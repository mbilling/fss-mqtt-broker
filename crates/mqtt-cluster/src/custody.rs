//! What a node's copy of a group may take, keep and vouch for under agreed replica
//! sets (ADR 0094 D4 and D5): the rules, as functions of what the node's own lease
//! state says ([`Naming`]) and of what the copy is ([`CopyFacts`]). The rules take
//! no lock and do no I/O. [`purge`] takes the copy's lock and writes;
//! [`sweep_unwanted`] and [`wants_emptying`] take it and read.
//! The two rules of what a copy vouches for are what a takeover counts copies by
//! (`cluster_store/takeover.rs`). [`unwanted`] is what a copy is emptied by
//! ([`sweep_unwanted`], [`purge`]), and [`judge`] is what a node's replica writer
//! puts every write to before its copy takes it
//! ([`ReplicaState::apply_batch_gated`]).
//!
//! A copy has custody of a group at the epochs whose sets name its node. Between two
//! such epochs the node may have been named nowhere, and what became of the group
//! meanwhile is not on its copy: a key removed, a queue read to its end and begun
//! again. So a copy that is named again takes no write onto what it held before, and
//! one that nothing names is emptied, once the group has moved past everything it
//! took.
//!
//! All of it is judged by the node's OWN applied lease state, which can be behind.
//! That is why an epoch the state has not minted is its own case, and comes first:
//! the state cannot say whom that epoch names.
//!
//! A copy is kept, and written onto, while an entry of the group's chain at or below
//! its fence names its node, also when a later entry does not and the present set
//! does again: a hole inside the chain. It cannot be emptied there. Until the seal it
//! is a witness of the entry that names it, possibly the only one. What it missed in
//! the hole is covered otherwise: every write of a later epoch carries that epoch's
//! tag, and a takeover takes from a witness only what it took at its entry's epoch or
//! later; a takeover re-commits a key's truncation mark with its entries; and a key
//! removed under an unsealed chain keeps a mark its next life starts above. Not
//! covered, and a known limit: a key that was removed during the hole, whose removal
//! did not reach the node, stays on the copy after the seal as rows nothing reads.

use crate::cluster_log::{CopyFacts, ReplicaState};
use crate::lease::Epoch;
use crate::lease_raft::{GroupId, Naming};
use crate::NodeId;
use std::sync::Mutex;

/// What a copy's custody is judged by: what the node's lease state says of the node
/// in the group.
pub type Custody = Naming;

/// Why a write is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Why {
    /// It is of an epoch the node's lease state has not minted.
    Ahead,
    /// It is of an epoch below the first one that names the node, and the copy has
    /// not answered for that one yet.
    BelowNaming,
    /// It is an append at an epoch whose set does not name the node.
    NotNamedAt,
    /// The copy holds rows, the node is new to the group, and the group's entry from
    /// before the arming is not sealed: the copy may not be emptied before that.
    HeldUntilSeal,
}

/// What becomes of a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// The copy takes it.
    Admit,
    /// The copy refuses it.
    Refuse(Why),
    /// The copy has to be emptied of the group first, and refuses meanwhile.
    Empty,
}

/// What becomes of a write to this node's copy of a group: an op of `epoch`, an
/// `append` or not, onto a copy whose `fence` for the group was that before the batch
/// the op came in. `rows` says whether the copy holds a row of the group, and is asked
/// only where the answer decides. `pending`: an op of the group was accepted earlier
/// in the same batch at a lower epoch, so the copy may hold rows by now whatever
/// `rows` would say, and is taken to.
///
/// In this order, where `n` is the first epoch that names the node:
///
/// 1. An epoch the state has not minted. An append is refused, whatever the copy
///    holds: the state cannot say whether that epoch's set names the node. Anything
///    else is taken at an epoch the copy has answered for already, and onto a copy
///    that holds nothing of the group; onto rows it is refused.
/// 2. A state that is not armed, or a group without a lease: taken.
/// 3. Below `n`, while `n` is above the fence: refused. The copy has not been
///    emptied for `n` yet, and what is below `n` is not for it.
/// 4. An append at an epoch whose set does not name the node: refused, whatever the
///    fence.
/// 5. At or below the fence: taken. The copy answered for that epoch.
/// 6. The node is in the set of the entry from before the arming: taken. That entry
///    says nothing of a gap.
/// 7. `n` is at or below the fence: taken. The copy has answered for an epoch that
///    names the node, and the chain or the present set still names it: it is kept,
///    as a witness of that entry if nothing else (the module docs say what covers a
///    hole between two such epochs).
/// 8. Before the first seal, a node nothing names: taken. Nothing is emptied then.
/// 9. A copy without rows: taken.
/// 10. Before the first seal, a newcomer with rows: refused until the seal.
/// 11. Else the copy is emptied first.
pub fn judge(
    c: &Custody,
    epoch: Epoch,
    append: bool,
    fence: Epoch,
    rows: impl FnOnce() -> bool,
    pending: bool,
) -> Verdict {
    let first = c.named_at.first().copied();
    if epoch > c.high {
        if append {
            return Verdict::Refuse(Why::Ahead);
        }
        if epoch <= fence {
            return Verdict::Admit;
        }
        if pending || rows() {
            return Verdict::Refuse(Why::Ahead);
        }
        return Verdict::Admit;
    }
    if !c.armed || !c.leased {
        return Verdict::Admit;
    }
    if first.is_some_and(|n| n > fence && epoch < n) {
        return Verdict::Refuse(Why::BelowNaming);
    }
    if append && !c.named_at.contains(&epoch) {
        return Verdict::Refuse(Why::NotNamedAt);
    }
    if epoch <= fence {
        return Verdict::Admit;
    }
    if c.legacy == Some(true) {
        return Verdict::Admit;
    }
    if first.is_some_and(|n| n <= fence) {
        return Verdict::Admit;
    }
    if c.legacy == Some(false) && first.is_none() {
        return Verdict::Admit;
    }
    if !rows() {
        return Verdict::Admit;
    }
    if c.legacy == Some(false) {
        return Verdict::Refuse(Why::HeldUntilSeal);
    }
    Verdict::Empty
}

/// Whether a copy whose fence for the group is `fence` is to be emptied of it.
///
/// Only in an armed state, for a leased group whose entry from before the arming is
/// sealed. Then either the node is named only above the fence: named again after a
/// gap, and the copy holds what it held before. Or nothing names the node and the
/// fence is below the group's present epoch: the group has moved past everything the
/// copy took.
///
/// A copy nothing names whose fence stands AT the present epoch is kept. It answered
/// for that epoch, and a state that is a disarming behind cannot tell whether the
/// holder still counts it: a disarming changes who counts a copy and mints no epoch.
/// So is one whose fence is above the counter, an epoch this state has not reached.
#[must_use]
pub fn unwanted(c: &Custody, fence: Epoch) -> bool {
    if !c.armed || !c.leased || c.legacy.is_some() {
        return false;
    }
    match c.named_at.first() {
        None => fence < c.present,
        Some(n) => *n > fence,
    }
}

/// How many keys one section of a purge removes. The copy is held for a section, and
/// no write of any group of the store is decided meanwhile.
const PURGE_SECTION: usize = 1024;

/// Whether this node's copy of `group` is to be emptied: it is [`unwanted`] by what
/// `c` says of the node, and holds something that goes.
///
/// A key always goes. A caught-up stamp alone goes where nothing names the node: a
/// copy the group has moved past must not go on vouching for it. Where a set names
/// the node anew, above its fence, a copy without a key holds nothing from before
/// the gap, and the stamp on it can be the one the sweep has just laid for the very
/// set that names it. That one stays: taken, the sweep would lay it again, and the
/// two would undo each other for as long as nothing is written to the group.
///
/// An older stamp, laid before the gap and never cleared, stays as well. Under
/// agreed sets a stamp speaks only for the entry from before the arming, and for
/// that it also takes a copy that stands from before the arming; what was written
/// during the gap was written at agreed epochs, which no stamp vouches for. What a
/// disarming makes of such a stamp is the gate's to settle (ADR 0094 D7).
///
/// A store that was never filled is not emptied ([`ReplicaState::purge_group`]),
/// and none of its copies is to be: asking would find nothing to do every time.
fn to_empty(copy: &ReplicaState, group: GroupId, c: &Custody) -> bool {
    if !copy.filled() || !unwanted(c, copy.group_fence(group)) {
        return false;
    }
    let stamped = (copy.caught_up_set(group)).is_some_and(|set| !set.is_empty());
    copy.rows_held(group) || (stamped && c.named_at.is_empty())
}

/// The groups this node's copy is to be emptied of: those [`unwanted`] by what
/// `custody` says of the node, of which the copy holds something that goes
/// ([`to_empty`]).
///
/// One pass over the groups, under the copy's plain lock, a group at a time: its
/// fence, then the custody, and what the copy holds only for a group that is
/// unwanted. It reads a count ([`ReplicaState::rows_held`]) and builds nothing, so
/// a node whose copies are all wanted pays 256 fences and 256 readings of its lease
/// state. The copy's lock is taken first and the lease store's inside it, the order
/// the copy's own sections keep.
///
/// A mark of 0 alone, the row a fence leaves, is no key, and a copy that holds
/// nothing else of a group is not listed for it.
pub fn sweep_unwanted(
    state: &Mutex<ReplicaState>,
    custody: &dyn Fn(GroupId) -> Custody,
) -> Vec<GroupId> {
    let unwanted_here = |group: &GroupId| {
        let copy = state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        to_empty(&copy, *group, &custody(*group))
    };
    (0..crate::placement::NUM_GROUPS)
        .filter(unwanted_here)
        .collect()
}

/// Whether this node's copy of `group` is to be emptied as it stands
/// ([`to_empty`]), under the copy's plain lock. After a purge that was not stopped
/// it says whether the purge got to the end or could not write.
pub fn wants_emptying(
    state: &Mutex<ReplicaState>,
    custody: &dyn Fn(GroupId) -> Custody,
    group: GroupId,
) -> bool {
    let copy = state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    to_empty(&copy, group, &custody(group))
}

/// Empty this node's copy of `group`, if it is to be emptied still ([`to_empty`]).
/// Returns how many keys went. It blocks: call it off the async workers.
///
/// In sections of [`PURGE_SECTION`] keys, each with no batch of the shard writers
/// under way ([`ReplicaState::alone`]), so that a write decided before a section
/// lands before it or after it and never across it. Every section reads the fence
/// and the custody anew, the copy first and then the lease state: a write that
/// raised the fence to an epoch that names the node, or a lease state that has moved
/// on, ends the purge where it stands. What a section leaves is a copy that vouches
/// for nothing below its fence ([`ReplicaState::purge_group`]), so stopping between
/// two of them is safe, and the next pass goes on. A purge that began goes on to
/// the group's last row, the marks of 0 with it, for as long as the copy stays
/// unwanted.
///
/// A section that could not write stops it too: the next pass tries again. And it
/// stops between two sections when `go_on` says no, which is how the node's plane
/// ends a purge that is under way when the plane goes.
pub fn purge(
    state: &Mutex<ReplicaState>,
    custody: &dyn Fn(GroupId) -> Custody,
    group: GroupId,
    go_on: &dyn Fn() -> bool,
) -> usize {
    purge_by(state, custody, group, go_on, PURGE_SECTION)
}

/// [`purge`], in sections of `section` keys.
fn purge_by(
    state: &Mutex<ReplicaState>,
    custody: &dyn Fn(GroupId) -> Custody,
    group: GroupId,
    go_on: &dyn Fn() -> bool,
    section: usize,
) -> usize {
    let (mut removed, mut began) = (0, false);
    while go_on() {
        let (went, more) = ReplicaState::alone(state, |copy| {
            let c = custody(group);
            let goes = if began {
                unwanted(&c, copy.group_fence(group))
            } else {
                to_empty(copy, group, &c)
            };
            if !goes {
                return (0, false);
            }
            copy.purge_group(group, section)
        });
        began = true;
        removed += went;
        if !more || went == 0 {
            break;
        }
    }
    removed
}

/// Whether a copy vouches for the epochs from `below` on: its store is filled and
/// the copy stands from before `below`. Of the epoch it starts at it may hold a part.
#[must_use]
pub fn vouches_for(facts: &CopyFacts, below: Epoch) -> bool {
    facts.filled && facts.start < below
}

/// Whether a copy vouches for the entry from before the arming, whose set is `set`:
/// every member of the set is named, the copy's caught-up stamp holds each of them,
/// the copy stands from before `first_agreed`, the first epoch minted by the arming,
/// and the key is `gap_free` on it. A stamp is for the set the sweep saw, which can
/// be wider than the set the entry names.
#[must_use]
pub fn vouches_legacy(
    facts: &CopyFacts,
    set: &[Option<NodeId>],
    first_agreed: Epoch,
    gap_free: bool,
) -> bool {
    let named =
        |member: &Option<NodeId>| (member.as_ref()).is_some_and(|node| facts.stamp.contains(node));
    let stamped = !set.is_empty() && set.iter().all(named);
    stamped && vouches_for(facts, first_agreed) && gap_free
}

#[cfg(test)]
mod tests {
    use super::{judge, unwanted, vouches_for, vouches_legacy, Custody, Verdict, Why};
    use crate::cluster_log::CopyFacts;
    use crate::lease::Epoch;
    use crate::NodeId;

    /// An armed state that has minted up to 20, for a leased group at 20.
    fn armed(legacy: Option<bool>, named_at: &[Epoch]) -> Custody {
        Custody {
            armed: true,
            high: 20,
            leased: true,
            present: 20,
            legacy,
            named_at: named_at.to_vec(),
        }
    }

    fn unarmed() -> Custody {
        Custody {
            high: 20,
            ..Custody::default()
        }
    }

    const ADMIT: Verdict = Verdict::Admit;

    fn refuse(why: Why) -> Verdict {
        Verdict::Refuse(why)
    }

    /// `judge` where the question whether the copy holds rows must not be asked.
    fn unasked(c: &Custody, epoch: Epoch, append: bool, fence: Epoch) -> Verdict {
        let rows = || -> bool { panic!("asked for rows where they do not decide") };
        judge(c, epoch, append, fence, rows, false)
    }

    /// An append of an epoch the state has not minted is refused, on an empty copy
    /// and on one with rows, whatever the state: it cannot say whom the epoch names.
    #[test]
    fn an_append_ahead_of_the_state_is_refused_whatever_the_copy_holds() {
        let states = [
            unarmed(),
            armed(None, &[10, 20]),
            armed(Some(true), &[5, 20]),
            armed(Some(false), &[]),
        ];
        for c in &states {
            for fence in [0, 20, 21, 30] {
                assert_eq!(unasked(c, 21, true, fence), refuse(Why::Ahead), "{c:?}");
            }
        }
    }

    /// An op ahead of the state that is no append: taken at an epoch the copy has
    /// answered for, and onto a copy without rows; refused onto rows, and when an op
    /// of the group was accepted before it in the batch.
    #[test]
    fn an_op_ahead_that_is_no_append_is_taken_only_onto_an_empty_copy() {
        for c in &[unarmed(), armed(None, &[10, 20]), armed(Some(false), &[])] {
            assert_eq!(unasked(c, 21, false, 21), ADMIT, "the copy took it already");
            assert_eq!(unasked(c, 21, false, 25), ADMIT);
            assert_eq!(judge(c, 21, false, 20, || false, false), ADMIT);
            assert_eq!(judge(c, 21, false, 20, || true, false), refuse(Why::Ahead));
            let pending = judge(c, 21, false, 20, || panic!("asked"), true);
            assert_eq!(pending, refuse(Why::Ahead));
        }
    }

    /// A state that is not armed, and a group without a lease, take every op of an
    /// epoch the state has minted, and the copy is not asked what it holds.
    #[test]
    fn a_minted_epoch_is_taken_where_the_state_is_not_armed_or_the_group_not_leased() {
        let unleased = Custody {
            leased: false,
            present: 0,
            ..armed(None, &[])
        };
        for c in &[unarmed(), unleased] {
            for (epoch, fence) in [(3, 0), (3, 9), (20, 0)] {
                for append in [true, false] {
                    assert_eq!(unasked(c, epoch, append, fence), ADMIT, "{c:?}");
                }
            }
        }
    }

    /// Below the first epoch that names the node an op is refused while that epoch is
    /// above the fence, and taken once the copy has answered for it.
    #[test]
    fn below_the_first_naming_epoch_is_refused_until_the_copy_answered_for_it() {
        let c = armed(None, &[10, 20]);
        assert_eq!(unasked(&c, 7, false, 5), refuse(Why::BelowNaming));
        assert_eq!(unasked(&c, 7, true, 5), refuse(Why::BelowNaming));
        assert_eq!(unasked(&c, 9, false, 9), refuse(Why::BelowNaming));
        // The copy has answered for 10: a late op of 7 is below the fence, and taken
        // as any is, unless it is an append of an epoch that does not name the node.
        assert_eq!(unasked(&c, 7, false, 10), ADMIT);
        assert_eq!(unasked(&c, 7, true, 10), refuse(Why::NotNamedAt));
    }

    /// An append is taken only at an epoch whose set names the node, also where the
    /// fence stands at that epoch already; a fence or a removal there is taken.
    #[test]
    fn an_append_at_an_epoch_that_does_not_name_the_node_is_refused() {
        let c = armed(None, &[10, 20]);
        assert_eq!(unasked(&c, 15, true, 15), refuse(Why::NotNamedAt));
        assert_eq!(unasked(&c, 15, true, 12), refuse(Why::NotNamedAt));
        assert_eq!(unasked(&c, 15, false, 15), ADMIT);
        assert_eq!(unasked(&c, 10, true, 10), ADMIT);
        assert_eq!(unasked(&c, 20, true, 10), ADMIT);
        // A node nothing names takes no append at all.
        let nowhere = armed(None, &[]);
        assert_eq!(unasked(&nowhere, 20, true, 20), refuse(Why::NotNamedAt));
        assert_eq!(unasked(&nowhere, 20, false, 20), ADMIT);
    }

    /// Above the fence, three cases take the op without asking what the copy holds:
    /// the node is in the set from before the arming; the copy has answered for an
    /// epoch that names the node; and, before the first seal, nothing names the node.
    #[test]
    fn above_the_fence_three_cases_are_taken_without_asking_for_rows() {
        // In the set from before the arming, named again only above the fence.
        assert_eq!(unasked(&armed(Some(true), &[5, 20]), 20, true, 3), ADMIT);
        assert_eq!(unasked(&armed(Some(true), &[5]), 20, false, 3), ADMIT);
        // Named at or below the fence.
        assert_eq!(unasked(&armed(None, &[10, 20]), 20, true, 10), ADMIT);
        assert_eq!(unasked(&armed(None, &[10]), 20, false, 12), ADMIT);
        assert_eq!(unasked(&armed(Some(false), &[10, 20]), 20, true, 10), ADMIT);
        // Before the first seal, named nowhere.
        assert_eq!(unasked(&armed(Some(false), &[]), 20, false, 3), ADMIT);
    }

    /// Where the node is named only above the fence, or nowhere after the first seal,
    /// what the copy holds decides: nothing, and the op is taken; rows, and the copy
    /// is emptied first, or, before the first seal, refuses until the seal.
    #[test]
    fn a_copy_with_rows_from_before_a_gap_is_emptied_or_held_until_the_seal() {
        let again = armed(None, &[20]);
        assert_eq!(judge(&again, 20, true, 10, || false, false), ADMIT);
        assert_eq!(judge(&again, 20, true, 10, || true, false), Verdict::Empty);
        let nowhere = armed(None, &[]);
        assert_eq!(judge(&nowhere, 20, false, 10, || false, false), ADMIT);
        assert_eq!(
            judge(&nowhere, 20, false, 10, || true, false),
            Verdict::Empty
        );
        // Before the first seal nothing is emptied: a newcomer with rows waits.
        let newcomer = armed(Some(false), &[20]);
        assert_eq!(judge(&newcomer, 20, true, 10, || false, false), ADMIT);
        let held = judge(&newcomer, 20, true, 10, || true, false);
        assert_eq!(held, refuse(Why::HeldUntilSeal));
        for legacy in [Some(true), Some(false)] {
            for named_at in [&[][..], &[20], &[5, 20]] {
                for rows in [true, false] {
                    let c = armed(legacy, named_at);
                    let verdict = judge(&c, 20, false, 10, || rows, false);
                    assert_ne!(verdict, Verdict::Empty, "{c:?} emptied before the seal");
                }
            }
        }
    }

    /// The order the first repair of the design gave, for an epoch the state has
    /// minted. The present order asks for rows later and gives the same verdicts.
    fn earlier_order(c: &Custody, epoch: Epoch, append: bool, fence: Epoch, rows: bool) -> Verdict {
        let first = c.named_at.first().copied();
        let above = first.is_some_and(|n| n > fence);
        if !c.armed || !c.leased {
            return Verdict::Admit;
        }
        if above && first.is_some_and(|n| epoch < n) {
            return Verdict::Refuse(Why::BelowNaming);
        }
        if append && !c.named_at.contains(&epoch) {
            return Verdict::Refuse(Why::NotNamedAt);
        }
        if epoch <= fence || !rows {
            return Verdict::Admit;
        }
        // The entry from before the arming names the node: taken. It does not: held
        // until the seal where the node is named only above the fence. No such entry:
        // emptied where nothing names the node or it is named only above the fence.
        match c.legacy {
            Some(false) if above => Verdict::Refuse(Why::HeldUntilSeal),
            None if first.is_none() || above => Verdict::Empty,
            _ => Verdict::Admit,
        }
    }

    #[test]
    fn the_new_order_gives_the_earlier_orders_verdicts() {
        let epochs: [Epoch; 4] = [5, 10, 15, 20];
        let mut cases = 0;
        for bits in 0..16_u32 {
            let named_at: Vec<Epoch> = (epochs.iter().enumerate())
                .filter(|(i, _)| bits & (1 << i) != 0)
                .map(|(_, e)| *e)
                .collect();
            for legacy in [None, Some(true), Some(false)] {
                for (is_armed, leased) in [(true, true), (true, false), (false, false)] {
                    let c = Custody {
                        armed: is_armed,
                        leased,
                        ..armed(legacy, &named_at)
                    };
                    for epoch in [1, 5, 7, 10, 15, 20] {
                        for fence in [0, 4, 5, 9, 10, 14, 15, 20, 25] {
                            for (append, rows) in
                                [(true, true), (true, false), (false, true), (false, false)]
                            {
                                let new = judge(&c, epoch, append, fence, || rows, false);
                                let old = earlier_order(&c, epoch, append, fence, rows);
                                assert_eq!(
                                    new, old,
                                    "{c:?} epoch {epoch} fence {fence} append {append} rows {rows}"
                                );
                                cases += 1;
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(cases, 16 * 3 * 3 * 6 * 9 * 4);
    }

    /// A copy is to be emptied where the node is named only above its fence, and
    /// where nothing names the node and the group has moved past the copy's fence. It
    /// is kept at the group's present epoch, above the counter, before the first
    /// seal, in a state that is not armed, and for a group without a lease.
    #[test]
    fn a_copy_is_unwanted_only_once_the_group_has_moved_past_it() {
        let nowhere = armed(None, &[]);
        assert!(unwanted(&nowhere, 19), "below the present epoch");
        assert!(!unwanted(&nowhere, 20), "at the present epoch");
        assert!(!unwanted(&nowhere, 21), "above the counter");
        // The group's present epoch, not the counter: other groups mint epochs too.
        let behind = Custody {
            present: 12,
            ..armed(None, &[])
        };
        assert!(unwanted(&behind, 11));
        assert!(
            !unwanted(&behind, 12),
            "at the present epoch, below the counter"
        );
        // Named only above the fence, whatever the present epoch.
        assert!(unwanted(&armed(None, &[20]), 10));
        assert!(!unwanted(&armed(None, &[10, 20]), 10));
        assert!(!unwanted(&armed(None, &[10]), 15));
        // Nothing goes before the first seal, in an unarmed state, or without a lease.
        for legacy in [Some(true), Some(false)] {
            assert!(!unwanted(&armed(legacy, &[]), 3));
            assert!(!unwanted(&armed(legacy, &[20]), 3));
        }
        assert!(!unwanted(&unarmed(), 3));
        // Also an unarmed state that were to say the rest: only an armed one empties.
        let disarmed = Custody {
            armed: false,
            ..armed(None, &[])
        };
        assert!(!unwanted(&disarmed, 3));
        let unleased = Custody {
            leased: false,
            ..armed(None, &[])
        };
        assert!(!unwanted(&unleased, 3));
    }

    fn facts(filled: bool, start: Epoch, stamp: &[&str]) -> CopyFacts {
        CopyFacts {
            filled,
            start,
            stamp: stamp.iter().map(|n| NodeId((*n).to_owned())).collect(),
        }
    }

    /// A copy vouches for the epochs above its start, on a store that is filled. Of
    /// the epoch it starts at it does not: it may hold a part of it.
    #[test]
    fn a_copy_vouches_for_the_epochs_above_its_start() {
        assert!(!vouches_for(&facts(true, 7, &[]), 7));
        assert!(vouches_for(&facts(true, 7, &[]), 8));
        assert!(vouches_for(&facts(true, 0, &[]), 1));
        assert!(!vouches_for(&facts(true, 9, &[]), 8));
        assert!(
            !vouches_for(&facts(false, 0, &[]), 8),
            "a store never filled"
        );
    }

    /// For the entry from before the arming: a stamp that holds every member of the
    /// entry's set, each of them named; a start below the first agreed epoch; and a
    /// key without a gap.
    #[test]
    fn a_copy_vouches_for_the_entry_from_before_the_arming_by_its_stamp() {
        let set = |names: &[&str]| -> Vec<Option<NodeId>> {
            names
                .iter()
                .map(|n| Some(NodeId((*n).to_owned())))
                .collect()
        };
        let ab = set(&["a", "b"]);
        assert!(vouches_legacy(&facts(true, 3, &["a", "b"]), &ab, 9, true));
        assert!(
            vouches_legacy(&facts(true, 3, &["a", "b", "c"]), &ab, 9, true),
            "a wider stamp"
        );
        assert!(
            !vouches_legacy(&facts(true, 3, &["a", "c"]), &ab, 9, true),
            "another set"
        );
        assert!(
            !vouches_legacy(&facts(true, 3, &[]), &ab, 9, true),
            "no stamp"
        );
        assert!(
            !vouches_legacy(&facts(true, 3, &["a", "b"]), &ab, 9, false),
            "a gap"
        );
        assert!(
            !vouches_legacy(&facts(true, 9, &["a", "b"]), &ab, 9, true),
            "started at the arming"
        );
        assert!(
            !vouches_legacy(&facts(false, 3, &["a", "b"]), &ab, 9, true),
            "never filled"
        );
        let unnamed = vec![Some(NodeId("a".into())), None];
        assert!(!vouches_legacy(
            &facts(true, 3, &["a", "b"]),
            &unnamed,
            9,
            true
        ));
        let stamped = facts(true, 3, &["a", "b"]);
        assert!(!vouches_legacy(&stamped, &[], 9, true), "a set of nobody");
    }
    // ── A copy that is emptied: the rules above against a real lease state and a
    // real copy, in both storage engines.

    use crate::cluster_log::{ReplOp, ReplicaState, StoreBackend};
    use crate::lease_raft::{GroupId, LeaseRequest, SetChange};
    use crate::lease_store::LeaseStore;

    const G: GroupId = 7;

    fn raft(name: &str) -> crate::lease_raft::RaftNodeId {
        crate::node_registry::raft_id(&NodeId(name.into()))
    }

    /// Node "x": its applied lease state and its copy, with two keys of group `G`
    /// written at epoch 1, a caught-up stamp for it, and a key of another group.
    struct Kept {
        leases: LeaseStore,
        copy: std::sync::Mutex<ReplicaState>,
        keys: [String; 2],
        elsewhere: String,
        backend: StoreBackend,
        dir: tempfile::TempDir,
    }

    impl Kept {
        /// The group is leased to "a" at epoch 1, and no state is armed yet.
        fn open(backend: StoreBackend) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let mut copy = ReplicaState::open_store(dir.path(), 2, backend).unwrap();
            assert!(copy.fill_fences(|_| 0));
            copy.count_rows();
            let of = |group: GroupId, nth: usize| {
                let all = (0..1_000_000).map(|i| format!("q/k{i}"));
                let mut in_group = all.filter(|key| crate::placement::group_of_key(key) == group);
                in_group.nth(nth).unwrap()
            };
            let keys = [of(G, 0), of(G, 1)];
            let elsewhere = of(G + 1, 0);
            let leases = LeaseStore::new();
            leases.apply(&LeaseRequest::Assign {
                group: G,
                node: raft("a"),
            });
            let kept = Self {
                leases,
                copy: std::sync::Mutex::new(copy),
                keys,
                elsewhere,
                backend,
                dir,
            };
            for key in kept.keys.iter().chain([&kept.elsewhere]) {
                kept.take(1, &append(key, 1));
            }
            let stamp = vec![NodeId("a".into()), NodeId("x".into())];
            let mut copy = kept.copy.lock().unwrap();
            copy.mark_groups_current(&[(G, stamp.clone()), (G + 1, stamp)]);
            drop(copy);
            kept
        }

        fn names() -> Vec<(crate::lease_raft::RaftNodeId, String)> {
            (["a", "b", "c", "x"].iter())
                .map(|name| (raft(name), (*name).to_owned()))
                .collect()
        }

        /// The state is armed with `set` for the group: its epoch is 2 from here.
        fn arm(&self, set: &[&str]) {
            self.leases.apply(&LeaseRequest::Arm {
                at: 1,
                names: Self::names(),
                sets: vec![(G, set.iter().map(|name| raft(name)).collect())],
            });
            assert_eq!(self.custody().present, 2, "the arming mints one epoch");
        }

        /// One set change, to the next epoch.
        fn place(&self, set: &[&str]) {
            let expect = self.custody().present;
            self.leases.apply(&LeaseRequest::Place {
                names: Self::names(),
                changes: vec![SetChange {
                    group: G,
                    expect,
                    set: set.iter().map(|name| raft(name)).collect(),
                }],
            });
            assert_eq!(self.custody().present, expect + 1, "the change was refused");
        }

        /// The chain is sealed up to the group's present epoch.
        fn seal(&self) {
            let at = self.custody().present;
            self.leases.apply(&LeaseRequest::Seal {
                seals: vec![(G, at)],
            });
            assert_eq!(self.custody().legacy, None, "the seal was refused");
        }

        fn custody(&self) -> Custody {
            self.leases.naming(G, raft("x"))
        }

        /// The node goes down and comes back: its store is opened again.
        fn reopen(&self) {
            let mut copy = self.copy.lock().unwrap();
            drop(std::mem::take(&mut *copy));
            *copy = ReplicaState::open_store(self.dir.path(), 2, self.backend).unwrap();
            copy.count_rows();
        }

        /// The copy takes `op` at `epoch`.
        fn take(&self, epoch: Epoch, op: &ReplOp) {
            assert!(self.copy.lock().unwrap().apply(epoch, op), "{op:?}");
        }

        fn unwanted(&self) -> Vec<GroupId> {
            super::sweep_unwanted(&self.copy, &|group| self.leases.naming(group, raft("x")))
        }

        fn purge(&self) -> usize {
            let custody = |group| self.leases.naming(group, raft("x"));
            super::purge(&self.copy, &custody, G, &|| true)
        }

        /// The rows the copy holds of the group, its fence, its start, and whether
        /// it holds a stamp for it.
        fn held(&self) -> (Vec<String>, Epoch, Epoch, bool) {
            let mut copy = self.copy.lock().unwrap();
            let stamped = copy.caught_up_set(G).is_some_and(|set| !set.is_empty());
            let (fence, start) = (copy.group_fence(G), copy.start_of(G));
            (copy.rows_of_group(G), fence, start, stamped)
        }

        /// A pass and a purge that must leave the copy as it is.
        fn stays(&self, why: &str) {
            let before = self.held();
            assert_eq!(self.unwanted(), Vec::<GroupId>::new(), "{why}");
            assert_eq!(self.purge(), 0, "{why}");
            assert_eq!(self.held(), before, "{why}");
        }
    }

    fn append(key: &str, offset: u64) -> ReplOp {
        ReplOp::Append {
            key: key.to_owned(),
            offset,
            seq: offset,
            record: b"m".to_vec(),
        }
    }

    fn mark(key: &str, up_to: u64) -> ReplOp {
        ReplOp::Truncate {
            key: key.to_owned(),
            up_to,
        }
    }

    const BACKENDS: [StoreBackend; 2] = [StoreBackend::Redb, StoreBackend::Log];

    /// Nothing is emptied before a state is armed, and nothing while the entry
    /// from before the arming stands: until its seal a copy outside every set may
    /// be the only one that holds what an earlier holder acknowledged.
    #[test]
    fn no_copy_goes_while_the_entry_from_before_the_arming_stands() {
        for backend in BACKENDS {
            let kept = Kept::open(backend);
            kept.stays("no state is armed");
            kept.arm(&["a", "b"]);
            assert_eq!(kept.custody().legacy, Some(false));
            kept.stays("the entry from before the arming stands");
            kept.place(&["a", "c"]);
            kept.stays("it still stands after a set change");
        }
    }

    /// A copy that no set and no chain entry names, with a fence below the group's
    /// present epoch: the group has moved past everything it took. It goes with its
    /// marks and its stamp. Its fence stays where it was, its start is raised to it,
    /// the store is still filled, and another group's rows are untouched.
    #[test]
    fn a_copy_no_set_and_no_chain_names_is_deleted_with_its_marks_and_its_stamp() {
        for backend in BACKENDS {
            let kept = Kept::open(backend);
            kept.take(1, &mark(&kept.keys[1], 1));
            kept.arm(&["a", "b"]);
            kept.seal();
            assert_eq!(kept.custody().named_at, Vec::<Epoch>::new());
            assert_eq!(kept.held().0.len(), 2, "{backend:?}");

            assert_eq!(kept.unwanted(), vec![G], "{backend:?}");
            assert_eq!(kept.purge(), 2, "{backend:?}");
            assert_eq!(kept.held(), (Vec::new(), 1, 1, false), "{backend:?}");
            let copy = kept.copy.lock().unwrap();
            assert!(copy.filled());
            assert_eq!(copy.keys(), vec![kept.elsewhere.clone()]);
            assert!(copy.caught_up_set(G + 1).is_some_and(|set| !set.is_empty()));
            drop(copy);
            // Nothing more to do: the group is not listed again.
            assert_eq!(kept.unwanted(), Vec::<GroupId>::new());
            assert_eq!(kept.purge(), 0);
        }
    }

    /// A node no set names keeps what it took at the group's present epoch (choice
    /// 12): a state that is a disarming behind cannot tell whether the holder still
    /// counts it. It goes once the group has a newer epoch.
    #[test]
    fn a_node_no_set_names_keeps_a_truncation_it_took_at_the_present_epoch() {
        for backend in BACKENDS {
            let kept = Kept::open(backend);
            kept.arm(&["a", "b"]);
            kept.seal();
            kept.take(2, &mark(&kept.keys[0], 1));
            assert_eq!(kept.held().1, 2, "its fence is the present epoch");
            kept.stays("it answered for the present epoch");

            kept.place(&["a", "c"]);
            assert_eq!(kept.unwanted(), vec![G], "{backend:?}");
            assert_eq!(kept.purge(), 2, "{backend:?}");
            assert_eq!(kept.held(), (Vec::new(), 2, 2, false), "{backend:?}");
        }
    }

    /// A fence that came with no write delays the deletion and does not stop it: a
    /// copy that was about to go and is fenced at the present epoch is kept for that
    /// epoch, and goes at the next.
    #[test]
    fn a_fence_that_is_no_write_only_delays_the_deletion() {
        for backend in BACKENDS {
            let kept = Kept::open(backend);
            kept.arm(&["a", "b"]);
            kept.seal();
            assert_eq!(kept.unwanted(), vec![G]);
            // The fence a takeover sends: a mark of 0 at its epoch.
            kept.take(2, &mark(&kept.keys[0], 0));
            assert_eq!(kept.held().1, 2);
            kept.stays("fenced at the present epoch");

            kept.place(&["a", "c"]);
            assert_eq!(kept.unwanted(), vec![G], "{backend:?}");
            assert_eq!(kept.purge(), 2, "{backend:?}");
            assert_eq!(kept.held(), (Vec::new(), 2, 2, false), "{backend:?}");
        }
    }

    /// A node that is behind on the lease log and holds the writes of a set that
    /// names it keeps them: its fence is above everything its own state has minted,
    /// and such a copy is never one the group has moved past.
    #[test]
    fn a_node_behind_on_the_lease_log_keeps_the_writes_of_a_set_that_names_it() {
        for backend in BACKENDS {
            let kept = Kept::open(backend);
            kept.arm(&["a", "b"]);
            kept.seal();
            // The cluster has placed [a, x] at 3 and written there. This node's
            // state still shows the group at 2, with the node named nowhere.
            kept.take(3, &append(&kept.keys[0], 2));
            assert_eq!((kept.custody().present, kept.held().1), (2, 3));
            kept.stays("its fence is above its state's counter");
            // It catches up: named at its fence.
            kept.place(&["a", "x"]);
            assert_eq!(kept.custody().named_at, vec![3]);
            kept.stays("the present set names it at its fence");
        }
    }

    /// A copy that an unsealed chain entry names, at or below its fence, keeps its
    /// rows although the present set does not name the node: until the seal it is a
    /// witness of that entry.
    #[test]
    fn a_copy_a_chain_names_at_its_fence_keeps_its_rows() {
        for backend in BACKENDS {
            let kept = Kept::open(backend);
            kept.arm(&["a", "x"]);
            kept.take(2, &append(&kept.keys[0], 2));
            kept.place(&["a", "b"]);
            kept.seal();
            assert_eq!(kept.custody().named_at, Vec::<Epoch>::new());
            // Sealed at 3, the chain names it no more, and the group is past its
            // fence of 2.
            assert_eq!(kept.unwanted(), vec![G], "{backend:?}");
        }
        for backend in BACKENDS {
            let kept = Kept::open(backend);
            kept.arm(&["a", "x"]);
            kept.take(2, &append(&kept.keys[0], 2));
            kept.place(&["a", "b"]);
            kept.place(&["a", "c"]);
            // The entry of epoch 2 is on the chain, which is sealed only below it.
            kept.leases.apply(&LeaseRequest::Seal {
                seals: vec![(G, 2)],
            });
            let custody = kept.custody();
            assert_eq!((custody.legacy, custody.named_at), (None, vec![2]));
            kept.stays("the chain names it at its fence");
        }
    }

    /// A node that a set names again, after a time nothing named it: what the copy
    /// held before is not what the group holds now, a key removed meanwhile among
    /// it. The copy is emptied before it takes a write of the new epoch, and stands
    /// from its fence.
    #[test]
    fn a_copy_named_only_above_its_fence_is_emptied() {
        for backend in BACKENDS {
            let kept = Kept::open(backend);
            kept.arm(&["a", "b"]);
            kept.seal();
            kept.place(&["a", "x"]);
            assert_eq!((kept.custody().named_at, kept.held().1), (vec![3], 1));
            assert_eq!(kept.unwanted(), vec![G], "{backend:?}");
            assert_eq!(kept.purge(), 2, "{backend:?}");
            assert_eq!(kept.held(), (Vec::new(), 1, 1, false), "{backend:?}");
            // Its first write of the new epoch: named at its fence from here.
            kept.take(3, &append(&kept.keys[0], 1));
            kept.stays("named at its fence");
            assert_eq!(kept.held().0, vec![kept.keys[0].clone()]);
        }
    }

    /// A mark that reaches an emptied copy at an epoch below the group's present
    /// one, a late truncation of an earlier holder, is a row of a group that has
    /// moved past it: the next pass takes it.
    #[test]
    fn a_mark_planted_below_the_present_epoch_on_a_deleted_copy_goes_with_the_next_pass() {
        for backend in BACKENDS {
            let kept = Kept::open(backend);
            kept.arm(&["a", "b"]);
            kept.seal();
            assert_eq!(kept.purge(), 2);
            kept.take(1, &mark(&kept.keys[0], 5));
            assert_eq!(kept.held().0.len(), 1);
            assert_eq!(kept.unwanted(), vec![G], "{backend:?}");
            assert_eq!(kept.purge(), 1, "{backend:?}");
            assert_eq!(kept.held(), (Vec::new(), 1, 1, false), "{backend:?}");
        }
    }

    /// A purge that is cut short, here by the node going down between two sections,
    /// leaves a copy that vouches for nothing below its fence: the stamp is cleared
    /// and the start raised with the first section, whatever keys are still there.
    /// The next purge finishes it. Both backends, over a reopen.
    #[test]
    fn a_purge_cut_short_is_finished_by_the_next_one() {
        for backend in BACKENDS {
            let kept = Kept::open(backend);
            kept.arm(&["a", "b"]);
            kept.seal();
            let section = ReplicaState::alone(&kept.copy, |copy| copy.purge_group(G, 1));
            assert_eq!(section, (1, true), "{backend:?}");
            kept.reopen();
            let (rows, fence, start, stamped) = kept.held();
            assert_eq!(
                (rows.len(), fence, start, stamped),
                (1, 1, 1, false),
                "{backend:?}"
            );

            assert_eq!(kept.unwanted(), vec![G], "{backend:?}");
            assert_eq!(kept.purge(), 1, "{backend:?}");
            kept.reopen();
            assert_eq!(kept.held(), (Vec::new(), 1, 1, false), "{backend:?}");
            assert!(kept.copy.lock().unwrap().filled());
        }
    }

    /// A stamp is something to empty a copy of, also where no key is left: a copy
    /// nothing names must not go on vouching for the group.
    #[test]
    fn a_stamp_without_a_key_is_cleared_too() {
        let kept = Kept::open(StoreBackend::Redb);
        for key in &kept.keys {
            kept.take(1, &ReplOp::Remove { key: key.clone() });
        }
        kept.arm(&["a", "b"]);
        kept.seal();
        assert_eq!(kept.held(), (Vec::new(), 1, 0, true));
        assert_eq!(kept.unwanted(), vec![G]);
        assert_eq!(kept.purge(), 0, "no key went");
        assert_eq!(kept.held(), (Vec::new(), 1, 1, false), "the stamp did");
    }

    /// A purge asks before every section whether to go on, and stops when it is
    /// told not to: the node's plane is gone, and the store with it.
    #[test]
    fn a_purge_stops_when_it_is_told_to() {
        let kept = Kept::open(StoreBackend::Redb);
        kept.arm(&["a", "b"]);
        kept.seal();
        let custody = |group| kept.leases.naming(group, raft("x"));
        assert_eq!(super::purge(&kept.copy, &custody, G, &|| false), 0);
        assert_eq!(kept.held().0.len(), 2, "nothing went");
        assert_eq!(super::purge(&kept.copy, &custody, G, &|| true), 2);
    }

    /// A store that was never filled is not emptied, and none of its copies is
    /// listed or asked for: a purge of it would find nothing it may do, every time.
    #[test]
    fn a_store_that_is_not_filled_has_nothing_to_empty() {
        let dir = tempfile::tempdir().unwrap();
        let mut copy = ReplicaState::open_store(dir.path(), 2, StoreBackend::Redb).unwrap();
        let key = (0..1_000_000)
            .map(|i| format!("q/k{i}"))
            .find(|key| crate::placement::group_of_key(key) == G)
            .unwrap();
        assert!(copy.apply(1, &append(&key, 1)));
        let copy = std::sync::Mutex::new(copy);
        // The group is past this copy's fence, and nothing names the node.
        let gone = |_| Custody {
            armed: true,
            high: 5,
            leased: true,
            present: 5,
            legacy: None,
            named_at: Vec::new(),
        };
        assert_eq!(super::sweep_unwanted(&copy, &gone), Vec::<GroupId>::new());
        assert!(!super::wants_emptying(&copy, &gone, G));
        assert_eq!(super::purge(&copy, &gone, G, &|| true), 0);
        // Filled, the same copy is to go.
        assert!(copy.lock().unwrap().fill_fences(|_| 0));
        assert_eq!(super::sweep_unwanted(&copy, &gone), vec![G]);
        assert!(super::wants_emptying(&copy, &gone, G));
    }

    /// A pass over a node whose copies are all wanted reads counts and builds no
    /// index of the keys: it runs every few seconds on every node.
    #[test]
    fn a_pass_over_a_settled_node_builds_no_index() {
        let kept = Kept::open(StoreBackend::Redb);
        kept.arm(&["a", "x"]);
        assert_eq!(kept.unwanted(), Vec::<GroupId>::new());
        assert_eq!(kept.purge(), 0);
        assert!(!kept.copy.lock().unwrap().has_group_index());
        // Nor does one over a node with a copy to empty, until it is emptied.
        kept.place(&["a", "b"]);
        kept.place(&["a", "c"]);
        kept.seal();
        assert_eq!(kept.unwanted(), vec![G]);
        assert!(!kept.copy.lock().unwrap().has_group_index());
    }

    /// A copy is emptied in sections, and every section reads the fence and the
    /// lease state anew: a write that lands between two of them at an epoch that
    /// names the node ends the purge, and what is left is the copy of a node the
    /// group counts. With nothing in between, every section runs, down to a mark of
    /// 0 that is no key.
    #[test]
    fn a_purge_reads_the_custody_anew_at_every_section() {
        use std::cell::Cell;
        for interrupted in [true, false] {
            let kept = Kept::open(StoreBackend::Redb);
            // A third key of the group that is only the row a fence leaves: it sorts
            // after the two keys, and is no key.
            let fenced = (0..1_000_000)
                .map(|i| format!("q/z{i}"))
                .find(|key| crate::placement::group_of_key(key) == G)
                .unwrap();
            kept.take(1, &mark(&fenced, 0));
            kept.arm(&["a", "b"]);
            kept.seal();
            let custody = |group| kept.leases.naming(group, raft("x"));
            // Asked before each section: before the second, the node is named again
            // and takes a write of that epoch.
            let sections = Cell::new(0);
            let go_on = || {
                sections.set(sections.get() + 1);
                if interrupted && sections.get() == 2 {
                    kept.place(&["a", "x"]);
                    kept.take(3, &append(&kept.keys[0], 2));
                }
                true
            };
            let removed = super::purge_by(&kept.copy, &custody, G, &go_on, 1);
            let (rows, fence, _, stamped) = kept.held();
            if interrupted {
                assert_eq!((removed, sections.get()), (1, 2));
                assert_eq!(fence, 3);
                assert!(!rows.is_empty() && !stamped, "{rows:?}");
            } else {
                assert_eq!(removed, 3, "the two keys, and the row that is none");
                assert_eq!((rows, fence), (Vec::new(), 1), "every row went");
                assert_eq!(sections.get(), 3, "one section a row");
            }
        }
    }

    /// A node that a set names anew for a group of which its copy holds no key has
    /// nothing from before the gap. The stamp on such a copy can be the one the
    /// sweep has just laid for the very set that names the node: it stays. Taken, the
    /// sweep would lay it again and the two would undo each other for as long as
    /// nothing is written to the group. A copy nothing names loses a stamp it holds.
    #[test]
    fn a_node_named_anew_without_a_key_keeps_its_stamp() {
        let kept = Kept::open(StoreBackend::Redb);
        for key in &kept.keys {
            kept.take(1, &ReplOp::Remove { key: key.clone() });
        }
        kept.arm(&["a", "b"]);
        kept.seal();
        kept.place(&["a", "x"]);
        assert_eq!((kept.custody().named_at, kept.held().1), (vec![3], 1));
        let purges = kept.copy.lock().unwrap().purges();
        kept.stays("named above its fence, and empty");
        assert!(kept.held().3, "the stamp stands");
        assert_eq!(
            kept.copy.lock().unwrap().purges(),
            purges,
            "and no purge ran"
        );
    }
}
