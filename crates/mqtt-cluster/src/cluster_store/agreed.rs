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
//!   lease state names for it, and its holder alone reads nothing.
//!
//! A member counts when it took the fence at the new epoch, was read after that, and
//! vouches for its copy. That is the caller's to say.

use super::AgreedGrant;
use crate::lease::Epoch;
use crate::lease_raft::Counted;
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
                // The arming gives the entry from before it and the first armed
                // epoch one set, and that epoch is the next on the chain.
                below: if kind == Kind::Legacy {
                    next(i)
                } else {
                    link.epoch
                },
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

/// Whether the members of `entry` that count are enough to read it.
pub(super) fn readable(entry: &ReadEntry, counts: impl Fn(&NodeId) -> bool) -> bool {
    let n = entry.set.len();
    let counting = members(entry, &counts).filter(|(_, _, counts)| *counts);
    if entry.kind == Kind::Legacy {
        return counting.count() > n / 2;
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

/// The members to read `entry` from, and no more than it takes: its holder alone if
/// the holder counts and the entry lets a holder vouch; else members that count, this
/// node first, then members of the `present` set in its order, then the rest in the
/// entry's order, until they are enough. `None` when those that count are not enough.
///
/// Members of the present set first, because their copies are the ones the group goes
/// on with. And no more than it takes: a copy that is not needed is not merged, so a
/// mark or an entry that only it holds does not enter the new epoch by chance.
pub(super) fn chosen(
    entry: &ReadEntry,
    local: &NodeId,
    present: &[NodeId],
    counts: impl Fn(&NodeId) -> bool,
) -> Option<Vec<NodeId>> {
    if !readable(entry, &counts) {
        return None;
    }
    let counting: Vec<(usize, &NodeId)> = members(entry, &counts)
        .filter(|(_, _, counts)| *counts)
        .map(|(i, node, _)| (i, node))
        .collect();
    if entry.kind != Kind::Legacy {
        if let Some((_, holder)) = counting.iter().find(|(i, _)| *i == 0) {
            return Some(vec![(*holder).clone()]);
        }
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
        if readable(entry, |candidate| picked.contains(candidate)) {
            return Some(picked);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::{chosen, readable, required, Kind, ReadEntry};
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

    /// Whether `entry` is readable when exactly the members in `who` count.
    fn reads(entry: &ReadEntry, who: &[usize]) -> bool {
        readable(entry, |candidate| {
            who.iter().any(|i| node(*i) == *candidate)
        })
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

    /// The entry from before the arming: a majority, and the holder's copy is one
    /// vote among the others.
    #[test]
    fn the_entry_from_before_the_arming_needs_a_majority() {
        let of = |n| entry(Kind::Legacy, n);
        assert!(reads(&of(1), &[0]));
        assert!(reads(&of(2), &[0, 1]) && !reads(&of(2), &[0]) && !reads(&of(2), &[1]));
        assert!(reads(&of(3), &[0, 1]) && reads(&of(3), &[1, 2]) && !reads(&of(3), &[0]));
        assert!(reads(&of(5), &[1, 2, 3]) && !reads(&of(5), &[0, 1]));
        assert!(reads(&of(7), &[0, 1, 2, 3]) && !reads(&of(7), &[0, 1, 2]));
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
    /// the arming with any majority.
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
            chosen(entry, &node(local), &present, counts)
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
