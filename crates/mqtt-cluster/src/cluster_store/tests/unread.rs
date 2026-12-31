//! Which of a group's earlier sets the holder of a next epoch could read, asked
//! ahead of a set change ([`first_unread`]): the takeover's own rule, by what is
//! known of each member's copy.

use crate::cluster_log::CopyFacts;
use crate::cluster_store::{first_unread, Said};
use crate::lease::Epoch;
use crate::lease_raft::{
    AgreedLease, ChainLink, Counted, LeaseRecord, LeaseView, RaftNodeId, ReplicationRecord,
};
use crate::node_registry::raft_id;
use crate::NodeId;
use std::collections::{BTreeMap, BTreeSet};

const NODES: [&str; 5] = ["a", "b", "c", "d", "e"];

fn node(name: &str) -> NodeId {
    NodeId(name.to_owned())
}

fn id(name: &str) -> RaftNodeId {
    raft_id(&node(name))
}

fn ids(names: &[&str]) -> Vec<RaftNodeId> {
    names.iter().map(|name| id(name)).collect()
}

/// An armed view of a group at `epoch` over `set`, holder first, with `chain`
/// behind it: each entry an epoch, its set, and whether it is from before the arming.
fn view(epoch: Epoch, set: &[&str], chain: &[(Epoch, &[&str], bool)]) -> LeaseView {
    let links = (chain.iter()).map(|(epoch, set, before)| ChainLink {
        epoch: *epoch,
        set: ids(set),
        counted: if *before {
            Counted::Legacy
        } else {
            Counted::Agreed
        },
    });
    LeaseView {
        lease: Some(LeaseRecord {
            holder: id(set[0]),
            epoch,
        }),
        replication: ReplicationRecord::default(),
        armed_at: Some(1),
        agreed: Some(AgreedLease {
            set: ids(set),
            tenure: epoch,
            chain: links.collect(),
            names: (NODES.iter().map(|name| (id(name), (*name).to_owned()))).collect(),
        }),
    }
}

/// A filled copy that stands from `start`, with a stamp that names `stamp`.
fn copy(start: Epoch, stamp: &[&str]) -> Said {
    Said::Facts(CopyFacts {
        filled: true,
        start,
        stamp: stamp.iter().map(|name| node(name)).collect::<BTreeSet<_>>(),
    })
}

/// A copy whose store has no fences yet.
fn unfilled() -> Said {
    Said::Facts(CopyFacts {
        filled: false,
        start: 0,
        stamp: BTreeSet::new(),
    })
}

/// What each named node says; any other is silent.
fn says(known: &[(&str, Said)]) -> impl Fn(&NodeId) -> Said {
    let known: BTreeMap<NodeId, Said> = (known.iter())
        .map(|(name, said)| (node(name), said.clone()))
        .collect();
    move |node| known.get(node).cloned().unwrap_or(Said::Silent)
}

/// The present epoch has to be read like the chain: a set change makes it the
/// newest entry. A holder that lost its store, with its only follower silent, leaves
/// the present epoch unread though the chain is empty.
#[test]
fn the_present_epoch_has_to_be_read_like_the_chain() {
    let group = view(9, &["a", "b"], &[]);
    let lost = says(&[("a", copy(9, &[]))]);
    assert_eq!(first_unread(&group, &lost), Some(9));
    // With its copy standing from before the epoch, the holder reads it alone.
    let stands = says(&[("a", copy(8, &[]))]);
    assert_eq!(first_unread(&group, &stands), None);
    // And the follower alone is enough of the others of two.
    let follower = says(&[("b", copy(8, &[]))]);
    assert_eq!(first_unread(&group, &follower), None);
}

/// A holder that is there reads every epoch it held, alone: each acknowledgement of
/// such an epoch is on its copy.
#[test]
fn a_live_holder_reads_every_agreed_epoch_alone() {
    let group = view(9, &["a", "b", "c"], &[(7, &["a", "c", "d"], false)]);
    let holder = says(&[("a", copy(3, &[]))]);
    assert_eq!(first_unread(&group, &holder), None);
    // A copy that stands from the earlier epoch itself does not vouch for it, and
    // the oldest epoch that cannot be read is the one named.
    let later = says(&[("a", copy(7, &[]))]);
    assert_eq!(first_unread(&group, &later), Some(7));
    let latest = says(&[
        ("a", copy(9, &[])),
        ("c", copy(3, &[])),
        ("d", copy(3, &[])),
    ]);
    assert_eq!(first_unread(&group, &latest), Some(9));
}

/// The entry from before the arming is read from more than half of its set, each
/// copy stamped for the set and standing from before the first agreed epoch.
#[test]
fn two_of_three_from_before_the_arming_are_enough_and_one_is_not() {
    let all = ["a", "b", "c"];
    let group = view(5, &all, &[(3, &all, true)]);
    let two = says(&[("a", copy(0, &all)), ("b", copy(0, &all))]);
    assert_eq!(first_unread(&group, &two), None);
    let one = says(&[("a", copy(0, &all))]);
    assert_eq!(first_unread(&group, &one), Some(3));
    // A copy without the stamp for the whole set does not count.
    let unstamped = says(&[("a", copy(0, &all)), ("b", copy(0, &["a", "b"]))]);
    assert_eq!(first_unread(&group, &unstamped), Some(3));
}

/// Of two from before the arming, one that vouches is not more than half. It is
/// enough once the other has answered too, whatever its copy is.
#[test]
fn one_of_two_from_before_the_arming_is_not_enough() {
    let pair = ["a", "b"];
    let group = view(5, &pair, &[(3, &pair, true)]);
    let one = says(&[("a", copy(0, &pair))]);
    assert_eq!(first_unread(&group, &one), Some(3));
    let both = says(&[("a", copy(0, &pair)), ("b", copy(0, &[]))]);
    assert_eq!(first_unread(&group, &both), None);
}

/// A member that is there and whose copy nobody has heard of counts, and stands:
/// a copy is one that does not vouch only once that is known.
#[test]
fn a_copy_not_heard_from_counts_until_it_is_known_not_to() {
    let pair = ["a", "b"];
    let group = view(5, &pair, &[(3, &pair, true)]);
    let unknown = says(&[("a", Said::Unknown), ("b", Said::Unknown)]);
    assert_eq!(first_unread(&group, &unknown), None);
    let silent = says(&[("a", Said::Unknown)]);
    assert_eq!(first_unread(&group, &silent), Some(3));
    // Beside a member that answered and lost its rows, it is the one that stands.
    let beside = says(&[("a", Said::Unknown), ("b", copy(5, &[]))]);
    assert_eq!(first_unread(&group, &beside), None);
    // Known to have lost its store after the arming: it does not count for the
    // epoch it was the holder of.
    let known = says(&[("a", copy(5, &pair)), ("b", Said::Unknown)]);
    let alone = view(5, &["a"], &[]);
    assert_eq!(first_unread(&alone, &known), Some(5));
}

/// A copy whose store has no fences does not answer: such a store refuses the fence.
/// So it is no answer for the read from every member either, where a copy that
/// answered and lost its rows would be one.
#[test]
fn a_copy_that_is_not_filled_does_not_answer() {
    let pair = ["a", "b"];
    let group = view(5, &pair, &[(3, &pair, true)]);
    let lost = says(&[("a", copy(0, &pair)), ("b", copy(5, &[]))]);
    assert_eq!(first_unread(&group, &lost), None);
    let barred = says(&[("a", copy(0, &pair)), ("b", unfilled())]);
    assert_eq!(first_unread(&group, &barred), Some(3));
    // Nor does it count for an agreed epoch.
    let agreed = view(9, &pair, &[]);
    assert_eq!(first_unread(&agreed, &says(&[("a", unfilled())])), Some(9));
}

/// A group without an agreed set has nothing to read by this rule.
#[test]
fn a_group_without_an_agreed_set_has_nothing_unread() {
    let mut group = view(9, &["a", "b"], &[]);
    group.agreed = None;
    assert_eq!(first_unread(&group, &says(&[])), None);
}

/// The read from every member of the entry from before the arming, for every set of
/// two to five members: with one member that vouches and every other one answering
/// as a copy that lost its rows after the arming, it is read only where the copies
/// that stand meet every majority, which one copy does of two members alone. With
/// one member not there it is not read at any size.
#[test]
fn the_read_from_every_member_needs_the_copies_that_stand_to_meet_every_majority() {
    for n in 2..=NODES.len() {
        let set = &NODES[..n];
        let before = view(5, &["a"], &[(3, set, true)]);
        let mut known = vec![(set[0], copy(0, set))];
        known.extend(set[1..].iter().map(|name| (*name, copy(5, &[]))));
        let unread = first_unread(&before, &says(&known));
        assert_eq!(unread != Some(3), n == 2, "a set of {n}, one copy standing");
        // Two that stand meet every majority of up to four.
        known[1] = (set[1], copy(0, &[]));
        let unread = first_unread(&before, &says(&known));
        assert_eq!(
            unread != Some(3),
            n <= 4,
            "a set of {n}, two copies standing"
        );
        // One member not there: no read from every member, at any size.
        known.pop();
        let unread = first_unread(&before, &says(&known));
        assert_eq!(unread, Some(3), "a set of {n}, one member not there");
    }
}

/// For every set of one to five members and every part of it that is there, with
/// nothing known of a copy: an agreed epoch is read by its holder alone, or by as
/// many of the others as every write quorum of the set meets; the epoch from before
/// the arming by more than half.
#[test]
fn what_can_be_read_is_what_the_takeover_reads_for_every_part_of_a_set() {
    for n in 1..=NODES.len() {
        let set = &NODES[..n];
        for there in 0u32..(1 << n) {
            let known: Vec<(&str, Said)> = (0..n)
                .filter(|i| there & (1 << i) != 0)
                .map(|i| (set[i], Said::Unknown))
                .collect();
            let (count, holder) = (known.len(), there & 1 != 0);
            let others = count - usize::from(holder);

            let agreed = view(9, set, &[]);
            let reads = holder || (n > 1 && others >= n - n / 2);
            assert_eq!(
                first_unread(&agreed, &says(&known)).is_none(),
                reads,
                "an agreed set of {n}, there: {there:05b}"
            );

            let before = view(5, &["a"], &[(3, set, true)]);
            let reads = count > n / 2;
            let unread = first_unread(&before, &says(&known));
            assert_eq!(
                unread != Some(3),
                reads,
                "a set of {n} from before the arming, there: {there:05b}"
            );
        }
    }
}
