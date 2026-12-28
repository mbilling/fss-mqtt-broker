//! What a node's copy of a group may take, keep and vouch for under agreed replica
//! sets (ADR 0094 D4 and D5): the rules, as functions of what the node's own lease
//! state says ([`Naming`]) and of what the copy is ([`CopyFacts`]). No lock, no I/O.
//! The two rules of what a copy vouches for are what a takeover counts copies by
//! (`cluster_store/takeover.rs`); [`judge`] and [`unwanted`] have no caller yet.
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

use crate::cluster_log::CopyFacts;
use crate::lease::Epoch;
use crate::lease_raft::Naming;
use crate::NodeId;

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
/// in the same batch at a lower epoch, so the copy holds rows by now whatever `rows`
/// would say.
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
}
