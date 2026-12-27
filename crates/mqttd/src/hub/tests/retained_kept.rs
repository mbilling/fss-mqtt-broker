//! The newest clears are kept although everybody has agreed on them: only the clear can
//! refuse the old value when a member that was away brings it back (ADR 0037 §4).

use super::retained_reap::Node;
use super::retained_return::{exported, remote_update, returning_node_offers};
use super::*;
use mqtt_cluster::peer::{CLEAR_NOT_KEPT, PROTO_RETAINED_FLOORS};
use std::sync::atomic::Ordering;

/// Longer than any clear is held for the sake of the members that are here.
const LONG: u32 = super::super::RETAINED_ANTIENTROPY_EVERY * 3;

/// Long enough for a member to count as one that runs an older release.
const KNOWN: u32 = super::super::OLDER_MEMBER_TICKS + 1;

impl Node {
    /// Retain a value on each of `topics` and clear it, one after the other.
    fn clear_all(&self, topics: &[&str]) {
        for topic in topics {
            self.retain(topic, b"v");
            self.retain(topic, b"");
        }
    }

    /// Gossip has seen a member `n`. Answers `count` topics that are `owner`'s.
    fn with_n_alive(&self, owner: &str, count: usize) -> Vec<String> {
        let mut placement = self.placement.write().unwrap();
        placement.observe(&NodeId("n".into()), MemberState::Alive, "n:7000", None);
        let names = (0..).map(|i| format!("k/{i:03}"));
        names
            .filter(|t| placement.owner(t).0 == owner)
            .take(count)
            .collect()
    }

    /// Member `n` is gone: its link, and what gossip knew of it.
    fn n_goes(&self, conn_id: u64) {
        let node = NodeId("n".into());
        let mut placement = self.placement.write().unwrap();
        placement.observe(&node, MemberState::Dead, "n:7000", None);
        self.tx
            .send(HubCommand::PeerDisconnected { node, conn_id })
            .unwrap();
    }

    /// The topics this node has a clear in the log of.
    async fn cleared(&self) -> Vec<String> {
        let mut topics = self.keyspace.log.topics().await.unwrap();
        topics.sort();
        topics
    }

    /// The topics this node tells a peer were cleared, as one that links up is told, and
    /// that has gone again when this returns.
    async fn tells(&self) -> Vec<String> {
        let mut peer = connect_peer(&self.tx, "asks", 77);
        let node = NodeId("asks".into());
        self.tx
            .send(HubCommand::RemoteRetainedRequest { node: node.clone() })
            .unwrap();
        let mut topics = Vec::new();
        while let Some(frame) = recv_peer(&mut peer).await {
            if let PeerMessage::RetainedSnapshot { messages } = frame {
                let clears = messages.into_iter().filter(|e| e.payload.is_empty());
                topics.extend(clears.map(|e| e.topic));
                break;
            }
        }
        self.tx
            .send(HubCommand::PeerDisconnected { node, conn_id: 77 })
            .unwrap();
        topics.sort();
        topics
    }
}

/// The bug this is about. A node went down with a retained value, the topic was cleared,
/// the node left the roster, and everybody else agreed. It comes back and offers the
/// value, under its old token or, after a restart, under none. The clear used to be gone
/// by then, and every node took the value and gave it to new subscribers.
#[tokio::test(start_paused = true)]
async fn a_cleared_topic_stays_cleared_however_long_a_node_was_away() {
    let node = Node::keeping(&["hub-test"], super::super::RETAINED_CLEARS_KEPT);
    for topic in ["kept/token", "kept/none"] {
        node.retain(topic, b"old");
    }
    node.pass(1).await;
    let old = node.record("kept/token").await.unwrap().token();
    for topic in ["kept/token", "kept/none"] {
        node.retain(topic, b"");
    }
    node.pass(LONG).await;

    returning_node_offers(&node.tx, "kept/token", b"old", old);
    returning_node_offers(&node.tx, "kept/none", b"old", (0, 0));
    for topic in ["kept/token", "kept/none"] {
        assert_eq!(retained_replay(&node.tx, "fresh", topic).await, None);
        assert!(node.record(topic).await.is_some_and(|e| e.tombstone));
    }
    assert_eq!(
        node.tells().await,
        ["kept/none", "kept/token"],
        "and the node that came back is told"
    );
}

/// Beyond the number kept the oldest clears go, and only they.
#[tokio::test(start_paused = true)]
async fn only_the_oldest_clears_beyond_the_number_kept_go() {
    let node = Node::keeping(&["hub-test"], 4);
    node.clear_all(&["k/0", "k/1", "k/2", "k/3"]);
    node.pass(LONG).await;
    assert_eq!(node.cleared().await, ["k/0", "k/1", "k/2", "k/3"]);

    // Cleared again, a topic is among the newest.
    node.clear_all(&["k/4", "k/0", "k/5"]);
    node.pass(LONG).await;
    assert_eq!(node.cleared().await, ["k/0", "k/3", "k/4", "k/5"]);
    assert_eq!(node.tells().await, ["k/0", "k/3", "k/4", "k/5"]);
}

/// Two retained sets that change all the time are seldom the same at the moment they are
/// compared. Up to twice the number kept, a clear waits until every member's latest digest
/// matches. Beyond that one match is enough, whatever the next digest says: the clears
/// would otherwise grow for as long as the traffic lasts. This node has to see the match a
/// full period after it came to hold the clear, though. One seen sooner may have been on
/// its way when the topic was cleared, sent by a member that had neither the value nor the
/// clear yet.
#[tokio::test(start_paused = true)]
async fn clears_far_beyond_the_number_kept_go_on_one_match() {
    let node = Node::keeping(&["hub-test", "n"], 2);
    let _link = connect_peer(&node.tx, "n", 1);
    let all = ["k/0", "k/1", "k/2", "k/3", "k/4", "k/5"];
    node.clear_all(&all);
    node.pass(2).await;

    // The member matches at once, and its next digest differs.
    node.n_holds(0);
    node.n_holds(1);
    node.pass(LONG).await;
    assert_eq!(
        node.cleared().await,
        all,
        "a match this soon after the clears does not count"
    );

    // It matches again, a period and more after the clears, and differs again.
    node.n_holds(0);
    node.n_holds(1);
    node.pass(5).await;
    assert_eq!(
        node.cleared().await,
        ["k/2", "k/3", "k/4", "k/5"],
        "those beyond twice the number went on the one match; the others wait"
    );

    node.n_holds(0);
    node.pass(5).await;
    assert_eq!(node.cleared().await, ["k/4", "k/5"]);
}

/// A member on 1.3.0 lets go of every clear and then starts the topic at offset 1: a node
/// that kept the clear would refuse the new value. So while one is known to be there, no
/// clear is kept. One that has not said what it runs is not taken for such a member.
#[tokio::test(start_paused = true)]
async fn no_clear_is_kept_while_a_member_is_known_to_run_an_older_release() {
    let node = Node::keeping(&["hub-test"], 4);
    let mine = node.with_n_alive("hub-test", 2);
    node.clear_all(&[&mine[0], &mine[1]]);
    node.pass(LONG).await;
    assert_eq!(node.cleared().await, mine, "not known: kept");

    let _link = connect_peer_at_proto(&node.tx, "n", 1, PROTO_RETAINED_FLOORS - 1);
    node.pass(KNOWN).await;
    assert_eq!(
        node.cleared().await,
        mine,
        "but it is not on the roster yet"
    );

    // It may be the node that was away: it has to have agreed as well.
    set_roster_on(&node.placement, &["hub-test", "n"], 0);
    node.pass(5).await;
    assert_eq!(node.cleared().await, mine, "nor has it agreed");
    node.n_holds(0);
    node.pass(5).await;
    assert!(node.cleared().await.is_empty(), "known to be older: gone");
}

/// The topics an older member owns are the exception: it lets go of a clear as soon as the
/// roster has agreed, and what it retains next would be refused where the clear is held
/// for a node that is not on the roster.
#[tokio::test(start_paused = true)]
async fn an_older_owners_clears_go_when_the_roster_has_agreed() {
    let node = Node::keeping(&["hub-test", "n"], 4);
    let theirs = node.with_n_alive("n", 1);
    let _link = connect_peer_at_proto(&node.tx, "n", 1, PROTO_RETAINED_FLOORS - 1);
    let _off_roster = connect_peer(&node.tx, "new", 2);
    remote_update(&node.tx, &theirs[0], b"", 9, 7);
    node.pass(1).await;
    node.n_holds(0);
    node.pass(LONG).await;
    remote_update(&node.tx, &theirs[0], b"next", 9, 1);
    assert_eq!(
        retained_replay(&node.tx, "fresh", &theirs[0])
            .await
            .as_deref(),
        Some(b"next".as_slice())
    );
}

/// A clear from the time of such a member is not kept after it has gone either. The
/// topic's owner may have removed its record already and started the topic over: the next
/// value came at offset 1, and one node that still held the clear refused it and took it
/// from the others too. A clear from after that time is kept.
#[tokio::test(start_paused = true)]
async fn a_clear_from_the_time_of_an_older_member_goes_when_that_member_has_gone() {
    let node = Node::keeping(&["hub-test", "n"], 4);
    let theirs = node.with_n_alive("n", 2);
    let _link = connect_peer_at_proto(&node.tx, "n", 1, PROTO_RETAINED_FLOORS - 1);
    node.pass(KNOWN).await;
    remote_update(&node.tx, &theirs[0], b"", 9, 7);
    node.pass(1).await;
    // The second one in the last moment, with no tick between.
    remote_update(&node.tx, &theirs[1], b"", 9, 7);
    node.n_goes(1);
    set_roster_on(&node.placement, &["hub-test"], 0);
    // Right after, and not only from the next tick on.
    remote_update(&node.tx, "after", b"", 9, 7);
    assert_eq!(node.tells().await, ["after", &theirs[0], &theirs[1]]);

    node.pass(LONG).await;
    for topic in &theirs {
        remote_update(&node.tx, topic, b"next", 9, 1);
        assert_eq!(
            retained_replay(&node.tx, topic, topic).await.as_deref(),
            Some(b"next".as_slice())
        );
    }
    assert_eq!(node.tells().await, ["after"]);
}

/// What such a member tells of its clears itself can be as old as it lets them get, and it
/// does not say so. A node that has just started, and does not count it as older yet, takes
/// them for what they are.
#[tokio::test(start_paused = true)]
async fn a_clear_heard_of_from_an_older_member_is_not_kept() {
    let node = Node::keeping(&["hub-test", "n"], 4);
    let theirs = node.with_n_alive("n", 1);
    let _link = connect_peer_at_proto(&node.tx, "n", 1, PROTO_RETAINED_FLOORS - 1);
    node.tx
        .send(HubCommand::RemoteRetainedSnapshot {
            node: NodeId("n".into()),
            messages: vec![RetainedWireEntry {
                topic: theirs[0].clone(),
                epoch: 9,
                offset: 7,
                ..Default::default()
            }],
        })
        .unwrap();
    node.pass(2).await;
    node.n_goes(1);
    set_roster_on(&node.placement, &["hub-test"], 0);
    node.pass(LONG).await;
    remote_update(&node.tx, &theirs[0], b"next", 9, 1);
    assert_eq!(
        retained_replay(&node.tx, "fresh", &theirs[0])
            .await
            .as_deref(),
        Some(b"next".as_slice())
    );
}

/// Such a member is there for as long as gossip knows it, also where it has no link to
/// this node: it owns its topics all the same.
#[tokio::test(start_paused = true)]
async fn an_older_member_counts_while_gossip_knows_it() {
    let node = Node::keeping(&["hub-test"], 4);
    let theirs = node.with_n_alive("n", 1);
    let _link = connect_peer_at_proto(&node.tx, "n", 1, PROTO_RETAINED_FLOORS - 1);
    node.pass(1).await;
    node.tx
        .send(HubCommand::PeerDisconnected {
            node: NodeId("n".into()),
            conn_id: 1,
        })
        .unwrap();
    node.pass(KNOWN).await;
    remote_update(&node.tx, &theirs[0], b"", 9, 7);
    node.pass(LONG).await;
    remote_update(&node.tx, &theirs[0], b"next", 9, 1);
    assert_eq!(
        retained_replay(&node.tx, "fresh", &theirs[0])
            .await
            .as_deref(),
        Some(b"next".as_slice())
    );
}

/// Whoever hears of such a clear from another node is told that it is one. A node that was
/// cut off while the last older member went still holds it, and brings it to nodes that
/// have never seen that member.
#[tokio::test(start_paused = true)]
async fn a_clear_that_is_not_kept_is_not_kept_by_those_who_hear_of_it() {
    let node = Node::keeping(&["hub-test"], 4);
    node.retain("t", b"next");
    node.pass(1).await;
    node.tx
        .send(HubCommand::RemoteRetainedSnapshot {
            node: NodeId("back".into()),
            messages: vec![RetainedWireEntry {
                topic: "t".into(),
                qos: CLEAR_NOT_KEPT,
                offset: 7,
                ..Default::default()
            }],
        })
        .unwrap();
    assert_eq!(retained_replay(&node.tx, "first", "t").await, None);
    let mut peer = connect_peer(&node.tx, "asks", 5);
    let asks = NodeId("asks".into());
    node.tx
        .send(HubCommand::RemoteRetainedRequest { node: asks.clone() })
        .unwrap();
    let told = loop {
        if let Some(PeerMessage::RetainedSnapshot { messages }) = recv_peer(&mut peer).await {
            break messages;
        }
    };
    assert_eq!((told[0].qos, told[0].offset), (CLEAR_NOT_KEPT, 7));
    node.tx
        .send(HubCommand::PeerDisconnected {
            node: asks,
            conn_id: 5,
        })
        .unwrap();

    // It goes once everybody has agreed, and the log still has the value.
    node.pass(LONG).await;
    assert_eq!(
        retained_replay(&node.tx, "fresh", "t").await.as_deref(),
        Some(b"next".as_slice())
    );
}

/// A node that comes back upgraded is known by its old release until the first handshake.
/// The clears made while it was down are the ones it needs, and they are kept.
#[tokio::test(start_paused = true)]
async fn a_node_that_returns_upgraded_does_not_cost_the_clears() {
    let node = Node::keeping(&["hub-test", "n"], 4);
    let mine = node.with_n_alive("hub-test", 1);
    let link = connect_peer_at_proto(&node.tx, "n", 1, PROTO_RETAINED_FLOORS - 1);
    node.pass(KNOWN).await;
    node.n_goes(1);
    drop(link);
    // Two ticks: the hub may take the first one after what this test does next.
    node.pass(2).await;
    node.clear_all(&[&mine[0]]);
    node.pass(1).await;

    node.with_n_alive("hub-test", 1);
    node.pass(3).await;
    let _link = connect_peer_at_proto(&node.tx, "n", 2, PROTO_RETAINED_FLOORS);
    node.n_holds(0);
    node.pass(LONG).await;
    assert_eq!(node.cleared().await, mine);
}

/// The lease leader takes a few ticks to drop a member that has gone. Its release is on
/// the roster until then, and a clear removed as that release needs it would leave the
/// topic to start over with nobody there who does the same.
#[tokio::test(start_paused = true)]
async fn a_clear_waits_for_the_roster_to_forget_an_older_member_that_has_gone() {
    let node = Node::keeping(&["hub-test", "n"], 4);
    let mine = node.with_n_alive("hub-test", 1);
    let _link = connect_peer_at_proto(&node.tx, "n", 1, PROTO_RETAINED_FLOORS - 1);
    node.pass(KNOWN).await;
    node.clear_all(&[&mine[0]]);
    node.pass(1).await;
    node.n_holds(0);
    node.pass(1).await;
    node.n_goes(1);
    node.pass(LONG).await;
    assert_eq!(node.cleared().await, mine);

    set_roster_on(&node.placement, &["hub-test"], 0);
    node.pass(5).await;
    assert!(node.cleared().await.is_empty());
    assert_eq!(node.keyspace.for_good.load(Ordering::SeqCst), 1);
}

/// A member that only gossip knows holds the clears like one that is linked, and one that
/// has not said what it runs is not taken for an older one, at any number of clears.
#[tokio::test(start_paused = true)]
async fn a_member_that_only_gossip_knows_holds_the_clears_up_to_the_limit() {
    let node = Node::keeping(&["hub-test"], 1);
    let mine = node.with_n_alive("hub-test", 3);
    node.clear_all(&[&mine[0], &mine[1]]);
    node.pass(LONG).await;
    assert_eq!(node.cleared().await, mine[..2]);
    node.clear_all(&[&mine[2]]);
    node.pass(LONG).await;
    assert_eq!(node.cleared().await, mine[2..]);
}

/// A node that is here but not on the durable roster may be the one that was away. Until
/// it is on the roster nothing asks its log what it still holds, so no clear goes, not
/// even one it has agreed on. A node that never gets there cannot hold them for ever: at
/// twice the number kept the roster alone decides.
#[tokio::test(start_paused = true)]
async fn a_node_that_is_not_on_the_roster_yet_holds_the_clears_up_to_a_limit() {
    let node = Node::keeping(&["hub-test"], 2);
    let _link = connect_peer(&node.tx, "n", 1);
    node.clear_all(&["k/0", "k/1", "k/2", "k/3"]);
    node.pass(1).await;
    node.n_holds(0);
    node.pass(LONG).await;
    assert_eq!(node.cleared().await.len(), 4, "twice the number kept");

    node.clear_all(&["k/4"]);
    node.pass(LONG).await;
    assert_eq!(node.cleared().await, ["k/3", "k/4"]);

    // On the roster it counts as any other member: its word is needed, and enough. It has
    // agreed on `k/3` and not yet on `k/4`.
    set_roster_on(&node.placement, &["hub-test", "n"], 0);
    node.clear_all(&["k/5", "k/6"]);
    node.pass(LONG).await;
    assert_eq!(node.cleared().await, ["k/4", "k/5", "k/6"]);
    node.n_holds(0);
    node.pass(5).await;
    assert_eq!(node.cleared().await, ["k/5", "k/6"]);
}

/// Two nodes never hold quite the same clears, and at each digest that differs they tell
/// each other theirs. What a node hears of in that way is older than what it saw
/// committed, whenever it hears of it, and goes first.
#[tokio::test(start_paused = true)]
async fn a_clear_heard_of_later_goes_before_one_seen_committed() {
    let node = Node::keeping(&["hub-test"], 3);
    remote_update(&node.tx, "seen/0", b"", 9, 1);
    for topic in ["heard/0", "heard/1"] {
        returning_node_offers(&node.tx, topic, b"", (9, 1));
    }
    assert_eq!(node.tells().await, ["heard/0", "heard/1", "seen/0"]);

    for (update, left) in [
        ("seen/1", ["heard/0", "seen/0", "seen/1"]),
        ("seen/2", ["seen/0", "seen/1", "seen/2"]),
        ("seen/3", ["seen/1", "seen/2", "seen/3"]),
    ] {
        remote_update(&node.tx, update, b"", 9, 1);
        node.pass(LONG).await;
        assert_eq!(node.tells().await, left);
    }
}

/// The same for the clears a node reads back from the log.
#[tokio::test(start_paused = true)]
async fn a_clear_read_from_the_log_goes_before_one_seen_committed() {
    let node = Node::keeping(&["hub-test"], 2);
    remote_update(&node.tx, "seen/0", b"", 9, 1);
    node.pass(1).await;
    node.keyspace.log.clear("log/0").await.unwrap();
    assert_eq!(node.tells().await, ["log/0", "seen/0"]);
    remote_update(&node.tx, "seen/1", b"", 9, 1);
    node.pass(LONG).await;
    assert_eq!(node.tells().await, ["seen/0", "seen/1"]);
}

/// A node that keeps all the clears it keeps is not told of one it knows nothing of: it
/// had held it and let go of it, and would have to do so again after each digest that
/// differs. A clear that takes a value away here is taken, at any number. So is a newer one
/// of a topic it holds the clear of. Both are news, and not the first to go again.
#[tokio::test(start_paused = true)]
async fn a_full_node_takes_a_peers_clear_only_for_a_value_it_holds() {
    let node = Node::keeping(&["hub-test"], 2);
    for topic in ["seen/0", "seen/1"] {
        remote_update(&node.tx, topic, b"", 9, 1);
    }
    // One value with its token, and one without, as a cache holds it after a restart.
    remote_update(&node.tx, "held/0", b"v", 9, 1);
    returning_node_offers(&node.tx, "held/1", b"v", (0, 0));
    for topic in ["heard/0", "held/0", "held/1", "seen/1"] {
        returning_node_offers(&node.tx, topic, b"", (9, 2));
    }
    assert_eq!(exported(&node.tx, "heard/0").await, None);
    for topic in ["held/0", "held/1"] {
        assert_eq!(exported(&node.tx, topic).await, Some((Vec::new(), (9, 2))));
        assert_eq!(retained_replay(&node.tx, topic, topic).await, None);
    }
    let newer = Some((Vec::new(), (9, 2)));
    assert_eq!(exported(&node.tx, "seen/1").await, newer);
    node.pass(LONG).await;
    assert_eq!(node.tells().await, ["held/1", "seen/1"]);
}

/// A node that keeps none is never full: while an older member is there it takes every
/// clear, as that release does.
#[tokio::test(start_paused = true)]
async fn a_node_that_keeps_no_clears_takes_every_one() {
    let node = Node::keeping(&["hub-test", "n"], 1);
    let _link = connect_peer_at_proto(&node.tx, "n", 1, PROTO_RETAINED_FLOORS - 1);
    node.pass(KNOWN).await;
    for topic in ["heard/0", "heard/1"] {
        returning_node_offers(&node.tx, topic, b"", (9, 2));
    }
    assert_eq!(node.tells().await, ["heard/0", "heard/1"]);
}
