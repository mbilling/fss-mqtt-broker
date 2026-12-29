//! What a takeover has to read, and from whom (ADR 0094 D4 step 2), as functions of
//! who counts. Pure: no copy is read here and nothing is sent.
//!
//! Before a holder serves a key at its epoch it reads, for every earlier epoch of the
//! group that is not sealed, copies that between them hold everything that epoch
//! acknowledged. Which copies those are follows from when an epoch acknowledges
//! (D2): its holder's own copy holds the write, and a majority of its set does, the
//! holder among them. So:
//!
//! - **An agreed entry** is read from its holder; or, the holder not answering, from
//!   enough of the other members to meet every acknowledgement: all but as many as an
//!   acknowledgement needs beside the holder, less one. The other one of two, both
//!   others of three, three of four, four of six.
//! - **The holder's own epoch**, which it reads when an earlier life of it may have
//!   acknowledged there, is read from its own copy, or from every other member: the
//!   new log goes on from the tags that epoch reached, and has to know them all.
//! - **The entry from before the arming** ran by the rules from before: its holder's
//!   copy was one vote among the others. It is read from a majority of the set the
//!   lease state names for it, each copy counting, and its holder alone reads nothing.
//!   Or, when those that count are no majority, from every member of that set, once
//!   every one of them answered and at least one counts ([`readable`]).
//!
//! A member counts when it took the fence at the new epoch, was read after that, and
//! vouches for its copy. It answered when it took the fence and was read after that,
//! whatever its copy is. Both are the caller's to say.

use super::AgreedGrant;
use crate::cluster_log::CopyFacts;
use crate::custody;
use crate::lease::Epoch;
use crate::lease_raft::{Counted, LeaseView};
use crate::NodeId;

/// How an entry that has to be read counted its acknowledgements.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    /// An earlier epoch that ran over its agreed set.
    Agreed,
    /// The epoch from before the lease state was armed.
    Legacy,
    /// The reader's own epoch, from an earlier life of it.
    Own,
}

/// An epoch a takeover has to read, with the set it counted over, holder first. A
/// member the lease state could not name is `None`, and never counts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ReadEntry {
    pub(super) epoch: Epoch,
    pub(super) set: Vec<Option<NodeId>>,
    pub(super) kind: Kind,
    /// The epoch a copy has to stand from before, to vouch for the entry: the entry's
    /// own epoch. For the entry from before the arming it is the first agreed epoch,
    /// the one the arming minted: a copy that stands from before it has been there
    /// since the unarmed epochs ended.
    pub(super) below: Epoch,
}

/// The entries the holder at `epoch` has to read before it serves a key: every entry
/// of the chain, oldest first, and its own epoch when its own copy's fence for the
/// group was at `epoch` already before this life of it fenced the copy (`own_before`).
///
/// The own epoch is not read otherwise, and need not be. A holder writes the fence on
/// its own copy before it sends anything at its epoch, so a copy that was not yet
/// fenced there shows that no earlier life of this holder sent anything either.
pub(super) fn required(agreed: &AgreedGrant, epoch: Epoch, own_before: Epoch) -> Vec<ReadEntry> {
    // The entry from before the arming is the oldest of its chain, and the link
    // after it, or this log, is at the epoch the arming minted: an arming puts that
    // one entry on a chain and mints, a set change appends the epoch it replaces, and
    // a seal cuts from the old end. `below` for that entry rests on it. Further up a
    // chain the next epoch would be a later one, and a copy filled after the arming
    // would vouch for the time before it. [`bound`] holds such an entry to its own
    // epoch, which is the stricter bound: a copy filled at that epoch or later, any
    // one filled after the arming among them, does not vouch for it.
    debug_assert!(
        (agreed.chain.iter().skip(1)).all(|link| link.counted == Counted::Agreed),
        "an entry from before the arming that is not the oldest of its chain"
    );
    // The epoch after a chain link: the next link's, or this log's after the last.
    let next = |i: usize| agreed.chain.get(i + 1).map_or(epoch, |link| link.epoch);
    let mut entries: Vec<ReadEntry> = (agreed.chain.iter().enumerate())
        .map(|(i, link)| {
            let kind = match link.counted {
                Counted::Agreed => Kind::Agreed,
                Counted::Legacy => Kind::Legacy,
            };
            ReadEntry {
                epoch: link.epoch,
                set: link.set.clone(),
                kind,
                below: bound(kind, i, link.epoch, next(i)),
            }
        })
        .collect();
    if own_before >= epoch {
        entries.push(ReadEntry {
            epoch,
            set: agreed.set.iter().cloned().map(Some).collect(),
            kind: Kind::Own,
            below: epoch,
        });
    }
    entries
}

/// The epoch a copy has to stand from before, to vouch for a chain entry at `index`
/// with epoch `own`, when `next` is the epoch after it. An entry's own epoch; for the
/// entry from before the arming the first agreed epoch, which is the next one when
/// that entry is the oldest of its chain. One that is not is held to its own epoch,
/// as an agreed entry is. That is the stricter of the two: a copy filled at that
/// epoch or later does not vouch for it, so none that was filled after the arming
/// does. A copy that stands from before it still does; the entry is not refused
/// outright.
fn bound(kind: Kind, index: usize, own: Epoch, next: Epoch) -> Epoch {
    if kind == Kind::Legacy && index == 0 {
        next
    } else {
        own
    }
}

/// What a member said for the entry from before the arming, beside whether its copy
/// counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Answer {
    /// Nothing: it did not take the fence, or was not read after it.
    None,
    /// It answered, and its store is not filled or was filled at the first agreed
    /// epoch or later: it lost its rows after the arming, and holds nothing of what
    /// it was acknowledged for before.
    Lost,
    /// It answered, and its copy stands from before the first agreed epoch: what it
    /// was acknowledged for it holds, as far as a copy can tell.
    Stands,
}

/// The members of `entry` that are named, with whether each counts.
fn members<'a>(
    entry: &'a ReadEntry,
    counts: &'a impl Fn(&NodeId) -> bool,
) -> impl Iterator<Item = (usize, &'a NodeId, bool)> + 'a {
    let named = entry.set.iter().enumerate();
    named.filter_map(move |(i, node)| node.as_ref().map(|node| (i, node, counts(node))))
}

/// How many of the members other than the holder have to count when the holder does
/// not, for an entry over `n` members.
fn others_needed(kind: Kind, n: usize) -> usize {
    match kind {
        // An acknowledgement is the holder and n/2 of the n-1 others. A reader that
        // leaves fewer than n/2 others unread meets each.
        Kind::Agreed => n - n / 2,
        Kind::Own => n - 1,
        Kind::Legacy => unreachable!("an entry from before the arming has no holder's rule"),
    }
}

/// Whether the entry from before the arming can be read from all of its members:
/// every one has a name and answered, and those whose copies stand from before the
/// arming meet every majority of the set. An acknowledgement of that time lies on a
/// majority, so one of them holds it. Of two that is one copy, of three two, of five
/// three.
fn all_answered(entry: &ReadEntry, answered: &impl Fn(&NodeId) -> Answer) -> bool {
    let n = entry.set.len();
    let mut standing = 0;
    for node in &entry.set {
        match node.as_ref().map_or(Answer::None, answered) {
            Answer::None => return false,
            Answer::Lost => {}
            Answer::Stands => standing += 1,
        }
    }
    standing >= n - n / 2
}

/// Whether the members of `entry` that count are enough to read it.
///
/// The entry from before the arming has two ways. More than half of its set count:
/// any acknowledgement of that time needed a majority of the set its holder counted
/// over, and meets them. Or every member answered, at least one counts, and the
/// copies that stand from before the arming meet every majority ([`Answer`]): then
/// all of them are read, which is the recovery rule from before the arming with its
/// wait for every member made strict, and the one that counts rules out a set of
/// copies that all joined hollow. Without the second way one member that did not
/// vouch at the arming, hollow or unstamped, would hold a group of two for good: it
/// never makes up more than half, and nothing heals it while the group is refused.
/// A copy that lost its store after the arming answers, and brings its mark, and
/// is not one of those an acknowledgement is looked for on: at factor 3 two such
/// copies beside one that vouches are refused, because an append only those two took
/// is gone and nothing would say so. `answered` is asked for that entry only.
pub(super) fn readable(
    entry: &ReadEntry,
    counts: impl Fn(&NodeId) -> bool,
    answered: impl Fn(&NodeId) -> Answer,
) -> bool {
    let n = entry.set.len();
    let counting = members(entry, &counts).filter(|(_, _, counts)| *counts);
    if entry.kind == Kind::Legacy {
        let counting = counting.count();
        return counting > n / 2 || (counting > 0 && all_answered(entry, &answered));
    }
    let (mut holder, mut others) = (false, 0);
    for (i, _, _) in counting {
        if i == 0 {
            holder = true;
        } else {
            others += 1;
        }
    }
    holder || (n > 1 && others >= others_needed(entry.kind, n))
}

/// What is known of one member's copy of a group, to whoever asks ahead of a set
/// change whether the next holder could read the group's earlier sets
/// ([`first_unread`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Said {
    /// The member is not there to answer: it counts for nothing and answers nothing.
    Silent,
    /// The member is there and nothing is known of its copy. It is taken to count
    /// and to stand: a copy is one that does not vouch only once that is known.
    Unknown,
    /// What its copy said it is.
    Facts(CopyFacts),
}

/// The oldest epoch that the holder of the group's next epoch could not read from
/// the copies, by what `says` gives of each member's copy; `None` when it could
/// read them all. The epochs are those of `view`'s chain and its present one, which
/// a set change makes the newest entry of the chain
/// ([`chain_after`](super::grant::chain_after)).
///
/// It is the takeover's own rule, asked ahead of the takeover: the entries are those
/// of `required` and each is judged by `readable`, so nothing is counted here in
/// another way than there. Whether a key is free of gaps is a fact of a key and not
/// of a copy, and is taken as given. A copy that is not filled is taken not to
/// answer. The takeover counts a copy that was read and does not vouch as one that
/// answered and lost its rows; a store without its fences is not such a copy,
/// since it refuses the fence (ADR 0094 D5) and is therefore never read.
///
/// It errs to the careful side in one way the caller cannot see from here. A key
/// whose carry is recorded needs none of the chain read any more, and the takeover
/// leaves those entries out key by key; this knows of no key. So a chain that is
/// carried and not yet sealed can still be answered with an epoch, and the group
/// then stays where it is until the seal. That a takeover will work is decided by
/// the copies when they are fenced and read, and a `None` from here promises
/// nothing.
#[must_use]
pub fn first_unread(view: &LeaseView, says: &dyn Fn(&NodeId) -> Said) -> Option<Epoch> {
    // The epoch after the present one bounds no entry: the present epoch is the
    // newest entry of the chain and is held to itself.
    let next = view.lease.map_or(1, |lease| lease.epoch + 1);
    let grant = AgreedGrant {
        set: Vec::new(),
        chain: super::grant::chain_after(view),
    };
    let unread = |entry: &ReadEntry| {
        let counts = |node: &NodeId| match says(node) {
            Said::Silent => false,
            Said::Unknown => true,
            Said::Facts(facts) => match entry.kind {
                Kind::Agreed | Kind::Own => custody::vouches_for(&facts, entry.below),
                Kind::Legacy => custody::vouches_legacy(&facts, &entry.set, entry.below, true),
            },
        };
        let answered = |node: &NodeId| match says(node) {
            Said::Silent => Answer::None,
            Said::Unknown => Answer::Stands,
            Said::Facts(facts) if !facts.filled => Answer::None,
            Said::Facts(facts) if custody::vouches_for(&facts, entry.below) => Answer::Stands,
            Said::Facts(_) => Answer::Lost,
        };
        !readable(entry, counts, answered)
    };
    (required(&grant, next, 0).iter())
        .find(|entry| unread(entry))
        .map(|entry| entry.epoch)
}

/// The members to read `entry` from, and no more than it takes: its holder alone if
/// the holder counts and the entry lets a holder vouch; else members that count, this
/// node first, then members of the `present` set in its order, then the rest in the
/// entry's order, until they are enough. `None` when those that count are not enough.
///
/// Members of the present set first, because their copies are the ones the group goes
/// on with. And no more than it takes: a copy that is not needed is not merged, so a
/// mark or an entry that only it holds does not enter the new epoch by chance.
///
/// The one exception is the entry from before the arming when those that count are
/// not more than half of it and every member answered ([`readable`]): then it is
/// every member, those that do not count too. An append that two of three were
/// acknowledged for can lie on the two that do not count, and a truncation that was
/// counted can too: all of them are merged, entries and mark alike. What only such
/// a copy holds enters the new epoch with it, also an attempt nobody was
/// acknowledged for, as under the recovery from before the arming.
pub(super) fn chosen(
    entry: &ReadEntry,
    local: &NodeId,
    present: &[NodeId],
    counts: impl Fn(&NodeId) -> bool,
    answered: impl Fn(&NodeId) -> Answer,
) -> Option<Vec<NodeId>> {
    if !readable(entry, &counts, &answered) {
        return None;
    }
    let counting: Vec<(usize, &NodeId)> = members(entry, &counts)
        .filter(|(_, _, counts)| *counts)
        .map(|(i, node, _)| (i, node))
        .collect();
    if entry.kind == Kind::Legacy {
        if counting.len() <= entry.set.len() / 2 {
            return Some(entry.set.iter().flatten().cloned().collect());
        }
    } else if let Some((_, holder)) = counting.iter().find(|(i, _)| *i == 0) {
        return Some(vec![(*holder).clone()]);
    }
    // The order of preference among those that count.
    let rank = |node: &NodeId| {
        if node == local {
            0
        } else {
            1 + present
                .iter()
                .position(|p| p == node)
                .unwrap_or(present.len())
        }
    };
    let mut order = counting;
    order.sort_by_key(|(i, node)| (rank(node), *i));
    let mut picked: Vec<NodeId> = Vec::new();
    for (_, node) in order {
        picked.push(node.clone());
        if readable(
            entry,
            |candidate| picked.contains(candidate),
            |_| Answer::None,
        ) {
            return Some(picked);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::{bound, chosen, readable, required, Answer, Kind, ReadEntry};
    use crate::cluster_store::{AgreedGrant, ChainSet};
    use crate::lease_raft::Counted;
    use crate::NodeId;

    fn node(i: usize) -> NodeId {
        NodeId(format!("n{i}"))
    }

    /// An entry of `kind` over `n` members, n0 its holder.
    fn entry(kind: Kind, n: usize) -> ReadEntry {
        ReadEntry {
            epoch: 5,
            set: (0..n).map(|i| Some(node(i))).collect(),
            kind,
            below: 5,
        }
    }

    /// Whether `entry` is readable when exactly the members in `who` count, and
    /// nobody else answered.
    fn reads(entry: &ReadEntry, who: &[usize]) -> bool {
        reads_with(entry, who, who)
    }

    /// Whether `entry` is readable when exactly the members in `who` count and those
    /// in `answered` answered, each with a copy that stands from before the arming.
    fn reads_with(entry: &ReadEntry, who: &[usize], answered: &[usize]) -> bool {
        reads_lost(entry, who, answered, &[])
    }

    /// Whether `candidate` is one of the members numbered in `list`.
    fn among(list: &[usize], candidate: &NodeId) -> bool {
        list.iter().any(|i| node(*i) == *candidate)
    }

    /// What a member answered, when those in `stands` answered with a copy that
    /// stands from before the arming and those in `lost` with one that does not.
    fn answer(stands: &[usize], lost: &[usize], candidate: &NodeId) -> Answer {
        if among(lost, candidate) {
            Answer::Lost
        } else if among(stands, candidate) {
            Answer::Stands
        } else {
            Answer::None
        }
    }

    /// [`reads_with`], when the members in `lost` answered with a copy that lost its
    /// rows after the arming.
    fn reads_lost(entry: &ReadEntry, who: &[usize], stands: &[usize], lost: &[usize]) -> bool {
        readable(entry, |c| among(who, c), |c| answer(stands, lost, c))
    }

    /// The rule for an agreed entry: its holder, or enough of the others to meet
    /// every acknowledgement.
    #[test]
    fn an_agreed_entry_is_read_from_its_holder_or_enough_of_the_others() {
        let of = |n| entry(Kind::Agreed, n);
        assert!(reads(&of(1), &[0]));
        assert!(!reads(&of(1), &[]));
        // Two: the holder, or the other one.
        assert!(reads(&of(2), &[0]) && reads(&of(2), &[1]));
        // Three: the holder, or both others; one other is not enough.
        assert!(reads(&of(3), &[0]) && reads(&of(3), &[1, 2]));
        assert!(!reads(&of(3), &[1]) && !reads(&of(3), &[2]));
        // Five: three of the four others. Seven: four of the six.
        assert!(reads(&of(5), &[1, 2, 3]) && !reads(&of(5), &[1, 2]));
        assert!(reads(&of(7), &[1, 2, 3, 4]) && !reads(&of(7), &[1, 2, 3]));
        assert!(reads(&of(7), &[0]));
        // An even set acknowledges with the holder and half of the others or more,
        // so it is read from two of three others, and three of five.
        assert!(reads(&of(4), &[1, 2]) && !reads(&of(4), &[1]));
        assert!(reads(&of(6), &[1, 2, 3]) && !reads(&of(6), &[1, 2]));
        assert!(reads(&of(4), &[0]) && reads(&of(6), &[0]));
    }

    /// The holder's own epoch: its own copy, or every other member.
    #[test]
    fn the_own_epoch_is_read_from_the_own_copy_or_every_other_member() {
        let of = |n| entry(Kind::Own, n);
        assert!(reads(&of(1), &[0]) && !reads(&of(1), &[]));
        assert!(reads(&of(2), &[0]) && reads(&of(2), &[1]));
        assert!(reads(&of(3), &[0]) && reads(&of(3), &[1, 2]) && !reads(&of(3), &[2]));
        assert!(reads(&of(5), &[1, 2, 3, 4]) && !reads(&of(5), &[1, 2, 3]));
    }

    /// The entry from before the arming: a majority that counts, and the holder's
    /// copy is one vote among the others; or every member answered and one counts.
    #[test]
    fn the_entry_from_before_the_arming_is_read_from_a_majority_that_vouches_or_from_all_with_one()
    {
        let of = |n| entry(Kind::Legacy, n);
        // A majority that counts, whoever else answered.
        assert!(reads(&of(1), &[0]));
        assert!(reads(&of(2), &[0, 1]) && !reads(&of(2), &[0]) && !reads(&of(2), &[1]));
        assert!(reads(&of(3), &[0, 1]) && reads(&of(3), &[1, 2]) && !reads(&of(3), &[0]));
        assert!(reads(&of(5), &[1, 2, 3]) && !reads(&of(5), &[0, 1]));
        assert!(reads(&of(7), &[0, 1, 2, 3]) && !reads(&of(7), &[0, 1, 2]));
        // Fewer count: every member has to have answered, and one to count.
        for n in [1usize, 2, 3, 5] {
            let all: Vec<usize> = (0..n).collect();
            for one in 0..n {
                assert!(reads_with(&of(n), &[one], &all), "{n}: member {one} counts");
                // One member that did not answer, and those that count are no
                // majority: not readable, whoever it is.
                for silent in (0..n).filter(|silent| *silent != one) {
                    let rest: Vec<usize> = (0..n).filter(|i| *i != silent).collect();
                    let enough = 1 > n / 2;
                    assert_eq!(
                        reads_with(&of(n), &[one], &rest),
                        enough,
                        "{n}: {silent} silent"
                    );
                }
            }
            // Nobody counts: never, though all answered.
            assert!(!reads_with(&of(n), &[], &all), "{n}: nobody counts");
        }
        // A member without a name cannot have answered: only the majority is left.
        let mut unnamed = of(3);
        unnamed.set[2] = None;
        assert!(!reads_with(&unnamed, &[0], &[0, 1, 2]));
        assert!(reads_with(&unnamed, &[0, 1], &[0, 1]));
        // The copies that stand from before the arming have to meet every majority:
        // one of two, two of three, three of five. A copy that lost its rows since
        // answers, and is not one of them.
        assert!(reads_lost(&of(2), &[0], &[0], &[1]));
        assert!(reads_lost(&of(3), &[0], &[0, 1], &[2]));
        assert!(!reads_lost(&of(3), &[0], &[0], &[1, 2]));
        assert!(reads_lost(&of(5), &[0], &[0, 1, 2], &[3, 4]));
        assert!(!reads_lost(&of(5), &[0], &[0, 1], &[2, 3, 4]));
        assert!(reads_lost(&of(4), &[0], &[0, 1], &[2, 3]));
        assert!(!reads_lost(&of(4), &[0], &[0], &[1, 2, 3]));
    }

    /// The bound a copy's start is held to: an entry's own epoch, and for the entry
    /// from before the arming the epoch after it, when it is the oldest of its chain.
    /// Further up a chain it is held to its own epoch, in a release build too: the
    /// stricter bound, which no copy filled after the arming passes.
    #[test]
    fn the_entry_from_before_the_arming_is_held_to_the_next_epoch_only_as_the_oldest() {
        assert_eq!(bound(Kind::Legacy, 0, 3, 7), 7);
        assert_eq!(bound(Kind::Legacy, 1, 3, 7), 3);
        assert_eq!(bound(Kind::Agreed, 0, 3, 7), 3);
        assert_eq!(bound(Kind::Agreed, 2, 3, 7), 3);
        assert_eq!(bound(Kind::Own, 0, 9, 9), 9);
    }

    /// Read from all with one that counts, every member is chosen: those that do not
    /// count too, in the entry's order. With a majority that counts it is as before,
    /// the fewest that are enough.
    #[test]
    fn under_the_second_half_every_member_is_chosen() {
        let pick = |n: usize, who: &[usize], answered: &[usize]| {
            let entry = entry(Kind::Legacy, n);
            chosen(
                &entry,
                &node(1),
                &[node(1)],
                |c| among(who, c),
                |c| answer(answered, &[], c),
            )
            .map(|nodes| nodes.iter().map(|n| n.0.clone()).collect::<Vec<_>>())
        };
        let names = |list: &[usize]| Some(list.iter().map(|i| format!("n{i}")).collect::<Vec<_>>());
        assert_eq!(pick(2, &[0], &[0, 1]), names(&[0, 1]));
        assert_eq!(pick(3, &[2], &[0, 1, 2]), names(&[0, 1, 2]));
        assert_eq!(pick(5, &[0, 4], &[0, 1, 2, 3, 4]), names(&[0, 1, 2, 3, 4]));
        // A majority counts: this node first, and no more than it takes, though all
        // answered.
        assert_eq!(pick(3, &[0, 1], &[0, 1, 2]), names(&[1, 0]));
        assert_eq!(pick(3, &[0, 1, 2], &[0, 1, 2]), names(&[1, 0]));
        // One did not answer and one counts: nothing.
        assert_eq!(pick(3, &[2], &[0, 2]), None);
        assert_eq!(pick(2, &[], &[0, 1]), None);
    }

    /// What is merged for the entry from before the arming is safe, for every set of
    /// up to seven and whatever each member is: silent, back with a copy that lost
    /// its rows after the arming, standing from before it, or counting. The members
    /// chosen all answered, so each has a read to merge; and those of them whose
    /// copies stand from before the arming share a member with every majority, so
    /// whatever that time acknowledged is on a copy that still holds it. Read from
    /// all, that is because every member is chosen and enough of them stand.
    #[test]
    fn what_is_chosen_for_the_entry_from_before_meets_every_acknowledgement() {
        for n in 1..=7usize {
            let entry = entry(Kind::Legacy, n);
            let majorities: Vec<Vec<usize>> = (subsets(n).into_iter())
                .filter(|acks| acks.len() > n / 2)
                .collect();
            let (mut by_majority, mut by_all, mut refused_for_lost) = (0, 0, 0);
            // Each member in one of four states, as a number in base four.
            for states in 0..4usize.pow(u32::try_from(n).unwrap()) {
                let state = |member: usize| states / 4usize.pow(u32::try_from(member).unwrap()) % 4;
                let of = |wanted: &[usize]| -> Vec<usize> {
                    (0..n).filter(|m| wanted.contains(&state(*m))).collect()
                };
                let (lost, stands, counts) = (of(&[1]), of(&[2, 3]), of(&[3]));
                let picked = chosen(
                    &entry,
                    &node(0),
                    &[],
                    |c| among(&counts, c),
                    |c| answer(&stands, &lost, c),
                );
                let Some(picked) = picked else {
                    // Refused: those that count are no majority; and nobody counts,
                    // or somebody is silent, or too few stand.
                    assert!(counts.len() <= n / 2, "{n}: {counts:?} refused");
                    let silent = lost.len() + stands.len() < n;
                    let few = stands.len() < n - n / 2;
                    assert!(counts.is_empty() || silent || few, "{n}: state {states}");
                    refused_for_lost += usize::from(!counts.is_empty() && !silent);
                    continue;
                };
                let picked: Vec<usize> = (0..n).filter(|i| picked.contains(&node(*i))).collect();
                if counts.len() > n / 2 {
                    by_majority += 1;
                } else {
                    by_all += 1;
                    assert_eq!(picked.len(), n, "{n}: state {states}");
                }
                for member in &picked {
                    assert!(state(*member) != 0, "{n}: {member} did not answer");
                }
                for acks in &majorities {
                    let held = |member: &usize| picked.contains(member) && stands.contains(member);
                    assert!(
                        acks.iter().any(held),
                        "{n}: of {picked:?}, none that stands holds what {acks:?} acknowledged"
                    );
                }
            }
            assert!(by_majority > 0, "{n}: no majority read it");
            assert_eq!(by_all > 0, n > 1, "{n}: the read from all");
            assert_eq!(refused_for_lost > 0, n > 2, "{n}: refused for lost copies");
        }
    }

    /// Every subset of the first `n` members, as lists of their numbers.
    fn subsets(n: usize) -> Vec<Vec<usize>> {
        (0..1u32 << n)
            .map(|bits| (0..n).filter(|i| bits & (1 << i) != 0).collect())
            .collect()
    }

    /// The rule is safe, for every set of up to seven: whatever an epoch
    /// acknowledged was accepted by a set of members that every set of readers the
    /// rule admits shares a member with. An agreed epoch and the own epoch
    /// acknowledge with the holder and a majority, which is what a log over an
    /// agreed set counts by (`ClusterLog::with_holder_copy`); the epoch from before
    /// the arming with any majority. Here the readers are the members that count and
    /// nobody else answered; what is chosen when others answered too is the next test.
    #[test]
    fn the_read_rule_meets_every_acknowledgement() {
        for kind in [Kind::Agreed, Kind::Own, Kind::Legacy] {
            for n in 1..=7 {
                let entry = entry(kind, n);
                let acks: Vec<Vec<usize>> = subsets(n)
                    .into_iter()
                    .filter(|acks| {
                        acks.len() > n / 2 && (kind == Kind::Legacy || acks.contains(&0))
                    })
                    .collect();
                let mut admitted = 0;
                for readers in subsets(n) {
                    if !reads(&entry, &readers) {
                        continue;
                    }
                    admitted += 1;
                    for acks in &acks {
                        assert!(
                            acks.iter().any(|member| readers.contains(member)),
                            "{kind:?} over {n}: readers {readers:?} miss what {acks:?} acknowledged"
                        );
                    }
                }
                assert!(admitted > 0, "{kind:?} over {n}: nothing reads it");
            }
        }
    }

    /// And it asks for no more than safety takes, for an agreed entry: take one
    /// member away from a set of readers the rule just admits, and some
    /// acknowledgement is missed.
    #[test]
    fn an_agreed_entry_is_not_read_from_more_than_it_takes() {
        for n in 2..=7 {
            let entry = entry(Kind::Agreed, n);
            let needed = n - n / 2;
            // The holder not among them: `needed` others are admitted, one fewer not,
            // and one fewer leaves an acknowledgement unread: the holder and the
            // n/2 others outside the readers.
            let readers: Vec<usize> = (1..=needed).collect();
            assert!(reads(&entry, &readers));
            let fewer = &readers[1..];
            assert!(!reads(&entry, fewer));
            let unread: Vec<usize> = (0..n).filter(|i| !fewer.contains(i)).collect();
            assert!(
                unread.contains(&0) && unread.len() > n / 2,
                "{n}: {unread:?}"
            );
        }
    }

    /// A member the lease state could not name never counts, whoever is asked.
    #[test]
    fn a_member_without_a_name_never_counts() {
        let mut agreed = entry(Kind::Agreed, 3);
        agreed.set[0] = None;
        // The holder is unnamed: both others are needed, and are enough.
        assert!(reads(&agreed, &[1, 2]) && !reads(&agreed, &[0, 1]));
        // One of the others is unnamed: only the holder reads it.
        let mut agreed = entry(Kind::Agreed, 3);
        agreed.set[2] = None;
        assert!(reads(&agreed, &[0]) && !reads(&agreed, &[1, 2]));
        let mut legacy = entry(Kind::Legacy, 3);
        legacy.set[1] = None;
        assert!(reads(&legacy, &[0, 2]) && !reads(&legacy, &[0, 1]));
    }

    /// The members an entry is read from: the holder alone when it counts; else this
    /// node first, then members of the present set, then the rest, and no more than
    /// it takes.
    #[test]
    fn the_witness_is_the_holder_or_the_fewest_others_the_present_set_first() {
        let pick = |entry: &ReadEntry, local: usize, present: &[usize], who: &[usize]| {
            let present: Vec<NodeId> = present.iter().map(|i| node(*i)).collect();
            let counts = |candidate: &NodeId| who.iter().any(|i| node(*i) == *candidate);
            chosen(entry, &node(local), &present, counts, |c| {
                answer(who, &[], c)
            })
            .map(|nodes| nodes.iter().map(|n| n.0.clone()).collect::<Vec<_>>())
        };
        let agreed = entry(Kind::Agreed, 5);
        // The holder counts: it alone, whoever else does.
        assert_eq!(
            pick(&agreed, 3, &[3, 4], &[0, 1, 2, 3, 4]),
            Some(vec!["n0".into()])
        );
        // It does not: three of the others, this node (3) first, then the present
        // set's member (4), then the entry's order.
        assert_eq!(
            pick(&agreed, 3, &[3, 4], &[1, 2, 3, 4]),
            Some(vec!["n3".into(), "n4".into(), "n1".into()])
        );
        assert_eq!(pick(&agreed, 3, &[3, 4], &[1, 2]), None);

        // The entry from before the arming: a majority, in the same order, and the
        // holder is one of them like any other.
        let legacy = entry(Kind::Legacy, 3);
        assert_eq!(
            pick(&legacy, 2, &[2, 1], &[0, 1, 2]),
            Some(vec!["n2".into(), "n1".into()])
        );
        assert_eq!(pick(&legacy, 2, &[2, 1], &[0]), None);

        // The own epoch without the own copy: every other member.
        let own = entry(Kind::Own, 3);
        assert_eq!(
            pick(&own, 0, &[0, 1, 2], &[1, 2]),
            Some(vec!["n1".into(), "n2".into()])
        );
        assert_eq!(pick(&own, 0, &[0, 1, 2], &[0, 1]), Some(vec!["n0".into()]));
    }

    /// The entry from before the arming is the oldest of its chain. One further up
    /// is no chain a lease state builds, and is not read as if it were: the bound a
    /// copy's start is held to would then be a later epoch than the arming's.
    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "not the oldest of its chain")]
    fn an_entry_from_before_the_arming_further_up_a_chain_is_not_read() {
        let link = |epoch, counted| ChainSet {
            epoch,
            set: vec![Some(node(0))],
            counted,
        };
        let agreed = AgreedGrant {
            set: vec![node(0)],
            chain: vec![link(3, Counted::Agreed), link(7, Counted::Legacy)],
        };
        let _ = required(&agreed, 9, 0);
    }

    /// What has to be read is the chain, and the own epoch only when the own copy
    /// was fenced at it already: when an earlier life of this holder may have sent
    /// something there.
    #[test]
    fn the_own_epoch_is_read_only_when_the_own_fence_was_already_there() {
        let agreed = AgreedGrant {
            set: vec![node(0), node(1)],
            chain: vec![
                ChainSet {
                    epoch: 3,
                    set: vec![Some(node(0)), None],
                    counted: Counted::Legacy,
                },
                ChainSet {
                    epoch: 7,
                    set: vec![Some(node(2)), Some(node(0))],
                    counted: Counted::Agreed,
                },
            ],
        };
        let kinds = |own_before| -> Vec<(u64, Kind)> {
            let entries = required(&agreed, 9, own_before);
            entries.iter().map(|e| (e.epoch, e.kind)).collect()
        };
        assert_eq!(kinds(8), [(3, Kind::Legacy), (7, Kind::Agreed)]);
        assert_eq!(kinds(0), [(3, Kind::Legacy), (7, Kind::Agreed)]);
        assert_eq!(
            kinds(9),
            [(3, Kind::Legacy), (7, Kind::Agreed), (9, Kind::Own)]
        );
        let own = required(&agreed, 9, 9).pop().unwrap();
        assert_eq!(own.set, [Some(node(0)), Some(node(1))]);
        // The epoch a copy has to stand from before: an entry's own, and for the
        // entry from before the arming the first agreed epoch, the next on the chain.
        let below =
            |entries: Vec<ReadEntry>| -> Vec<u64> { entries.iter().map(|e| e.below).collect() };
        assert_eq!(below(required(&agreed, 9, 9)), [7, 7, 9]);
        // With nothing after it on the chain, that epoch is the log's own.
        let armed_only = AgreedGrant {
            set: vec![node(0), node(1)],
            chain: agreed.chain[..1].to_vec(),
        };
        assert_eq!(below(required(&armed_only, 9, 0)), [9]);
        assert_eq!(below(required(&armed_only, 9, 9)), [9, 9]);
        // A group's first lease: nothing to read.
        let first = AgreedGrant {
            set: vec![node(0)],
            chain: Vec::new(),
        };
        assert_eq!(required(&first, 1, 0), []);
    }
}
