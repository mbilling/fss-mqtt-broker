//! A cleared retained topic's record leaves the log without leaving a way back: the
//! topic's offsets do not start over, and no member that could answer a later read
//! still holds a value from before the clear (ADR 0037 §4).

use super::*;
use crate::cluster_store::floor_key;
use mqtt_storage::app_props::AppProps;
use mqtt_storage::retained_log::RetainedEntry;
use mqtt_storage::StorageError;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::Notify;

type Token = (u64, u64);

/// An owner and two followers whose links the test cuts and joins. The store is reached
/// through an `Arc`, as the node reaches it.
struct Cluster {
    retained: ReplicatedRetained<Arc<GroupRoutedLog<BumpableLease, Arc<PeerReplicaTransport>>>>,
    log: Arc<GroupRoutedLog<BumpableLease, Arc<PeerReplicaTransport>>>,
    epoch: Arc<AtomicU64>,
    placement: Arc<RwLock<Placement>>,
    transport: Arc<PeerReplicaTransport>,
    owner: Arc<Mutex<ReplicaState>>,
    f1: Arc<Mutex<ReplicaState>>,
    f2: Arc<Mutex<ReplicaState>>,
    topic: String,
}

impl Cluster {
    fn start() -> Self {
        let mut p = Placement::new(nid("owner"), DEFAULT_REPLICAS);
        p.observe(&nid("f1"), MemberState::Alive, "f1:7000", None);
        p.observe(&nid("f2"), MemberState::Alive, "f2:7000", None);
        let topic = owned_group_and_client(&p).1 .0.to_string();
        let states = || Arc::new(Mutex::new(ReplicaState::new()));
        let (owner, f1, f2) = (states(), states(), states());
        for state in [&owner, &f1, &f2] {
            stamp_current(state, &p);
        }
        let placement = Arc::new(RwLock::new(p));
        let transport = Arc::new(PeerReplicaTransport::with_timeout(
            std::time::Duration::from_millis(200),
        ));
        let epoch = Arc::new(AtomicU64::new(1));
        let log = Arc::new(GroupRoutedLog::new(
            nid("owner"),
            placement.clone(),
            transport.clone(),
            BumpableLease(epoch.clone()),
            owner.clone(),
        ));
        let cluster = Self {
            retained: ReplicatedRetained::new(log.clone()),
            log,
            epoch,
            placement,
            transport,
            owner,
            f1,
            f2,
            topic,
        };
        cluster.join("f1");
        cluster.join("f2");
        cluster.roster(&["owner", "f1", "f2"]);
        cluster
    }

    fn join(&self, name: &str) {
        let state = if name == "f1" { &self.f1 } else { &self.f2 };
        let (tx, rx) = mpsc::unbounded_channel();
        self.transport.register(nid(name), tx);
        spawn_follower(self.transport.clone(), state.clone(), rx);
    }

    /// [`join`](Self::join) `f2` on a link that loses every removal.
    fn join_f2_losing_removals(&self) {
        let (tx, mut rx) = mpsc::unbounded_channel();
        self.transport.register(nid("f2"), tx);
        let (kept, frames) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                let removal = matches!(
                    &frame,
                    PeerMessage::Replicate {
                        op: ReplOp::Remove { .. },
                        ..
                    }
                );
                if !removal && kept.send(frame).is_err() {
                    break;
                }
            }
        });
        spawn_follower(self.transport.clone(), self.f2.clone(), frames);
    }

    /// [`join`](Self::join) `f2` on a link that holds back every truncation until
    /// `release` is notified, and notifies `held` when it does.
    fn join_f2_holding_truncations(&self, held: &Arc<Notify>, release: &Arc<Notify>) {
        let (tx, mut rx) = mpsc::unbounded_channel();
        self.transport.register(nid("f2"), tx);
        let (on, frames) = mpsc::unbounded_channel();
        let (held, release) = (held.clone(), release.clone());
        tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                if matches!(
                    &frame,
                    PeerMessage::Replicate {
                        op: ReplOp::Truncate { .. },
                        ..
                    }
                ) {
                    held.notify_one();
                    release.notified().await;
                }
                if on.send(frame).is_err() {
                    break;
                }
            }
        });
        spawn_follower(self.transport.clone(), self.f2.clone(), frames);
    }

    fn cut(&self, name: &str) {
        self.transport.fail_node(&nid(name));
    }

    fn roster(&self, names: &[&str]) {
        let known: BTreeSet<NodeId> = names.iter().map(|n| nid(n)).collect();
        self.placement.write().unwrap().set_durable_roster(known, 0);
    }

    /// Gossip buries `name`, or sees it alive again. The nodes that stayed are caught up
    /// for the set this leaves.
    fn gossip(&self, name: &str, state: MemberState, stayed: &[&Arc<Mutex<ReplicaState>>]) {
        let mut p = self.placement.write().unwrap();
        p.observe(&nid(name), state, &format!("{name}:7000"), None);
        for replicas in stayed {
            stamp_current(replicas, &p);
        }
    }

    /// The group's lease is granted anew: the log is rebuilt and its keys recovered.
    fn regrant(&self) {
        self.epoch.fetch_add(1, Ordering::Relaxed);
    }

    async fn set(&self, value: &[u8]) -> Result<Token, StorageError> {
        self.set_on(&self.topic, value).await
    }

    async fn set_on(&self, topic: &str, value: &[u8]) -> Result<Token, StorageError> {
        self.retained
            .set(topic, value, 1, &AppProps::default(), None)
            .await
    }

    async fn clear(&self) -> Token {
        self.retained.clear(&self.topic).await.unwrap()
    }

    async fn reap(&self, token: Token) -> Result<(), StorageError> {
        self.retained.reap(&self.topic, token, true).await
    }

    /// Raise the floor of the topic's group.
    async fn raise(&self, least: u64) {
        let group = group_of(&self.topic);
        self.log.raise_floor(group, least).await.unwrap();
    }

    async fn held(&self) -> Option<RetainedEntry> {
        self.retained.get(&self.topic).await.unwrap()
    }

    fn key(&self) -> String {
        format!("r/{}", self.topic)
    }

    /// Every follower holds what the owner holds of the topic. An append is done once a
    /// quorum has it, and these followers answer so fast that the delivery to the third
    /// copy can be dropped before it is sent. A test that needs a follower to hold the
    /// topic's record says so here.
    fn level(&self) {
        let key = self.key();
        let (entries, watermark) = {
            let owner = self.owner.lock().unwrap();
            (owner.epoch_entries(&key), owner.watermark(&key))
        };
        let epoch = self.epoch.load(Ordering::SeqCst);
        for follower in [&self.f1, &self.f2] {
            let mut copy = follower.lock().unwrap();
            let held: BTreeSet<u64> = copy.epoch_entries(&key).iter().map(|e| e.offset).collect();
            for e in entries.iter().filter(|e| !held.contains(&e.offset)) {
                let op = ReplOp::Append {
                    key: key.clone(),
                    offset: e.offset,
                    seq: e.seq,
                    record: e.record.clone(),
                };
                assert!(copy.apply(e.epoch, &op));
            }
            if copy.watermark(&key) < watermark {
                let op = ReplOp::Truncate {
                    key: key.clone(),
                    up_to: watermark,
                };
                assert!(copy.apply(epoch, &op));
            }
        }
    }

    /// Another topic of the same group.
    fn sibling(&self, n: usize) -> String {
        let group = group_of(&self.topic);
        (0..100_000)
            .map(|i| format!("sibling-{i}"))
            .filter(|t| group_of(t) == group)
            .nth(n)
            .unwrap()
    }
}

/// A topic retained again after its clear was let go of gets a token above every token
/// it had before. Its offsets used to start over within the lease epoch, so a node that
/// had missed the clear held a token above the new value's and refused it for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_topic_retained_again_after_its_reap_gets_a_higher_token() {
    let c = Cluster::start();
    for n in 0..5 {
        c.set(format!("v{n}").as_bytes()).await.unwrap();
    }
    let clear = c.clear().await;
    c.reap(clear).await.unwrap();
    assert_eq!(c.held().await, None, "the record is gone");
    assert!(c.f1.lock().unwrap().entries(&c.key()).is_empty());

    let again = c.set(b"again").await.unwrap();
    assert!(again > clear, "{again:?} must beat the clear at {clear:?}");
    assert_eq!(c.held().await.unwrap().payload, b"again");

    // And once more, with the lease granted anew in between.
    let clear = c.clear().await;
    c.reap(clear).await.unwrap();
    c.regrant();
    assert_eq!(c.held().await, None);
    let again = c.set(b"once more").await.unwrap();
    assert!(again > clear, "{again:?} must beat the clear at {clear:?}");
}

/// A first write that failed can leave the start of the offsets on the owner's copy alone,
/// and a recovery takes it from there. It has to reach a quorum before the next try is
/// written above it: copies with the value and no start read as copies with a hole, and
/// with the owner gone nobody could tell that nothing is missing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_that_only_the_owner_has_is_not_taken_as_given() {
    let c = Cluster::start();
    c.set(b"v").await.unwrap();
    let clear = c.clear().await;
    c.reap(clear).await.unwrap();
    c.cut("f1");
    c.cut("f2");
    assert!(c.set(b"alone").await.is_err());
    c.join("f1");
    c.join("f2");
    c.regrant();
    // The append alone, without the truncation that follows a retained value and which
    // may be lost.
    let record = c.log.append(&c.key(), b"record".to_vec()).await;
    assert!(record.is_ok());
    let whole = [&c.f1, &c.f2]
        .iter()
        .filter(|copy| copy.lock().unwrap().complete(&c.key()))
        .count();
    assert!(
        whole >= 1,
        "a quorum of copies is whole, the owner's included"
    );
}

/// The group's log is replaced when its replica set changes, and a first write waits for
/// other nodes before it is given an offset. The offset has to come from the log in use:
/// from the replaced one, the next write was given the same offset, hence the same token,
/// and every node took it for a duplicate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_set_that_changes_during_a_first_write_does_not_repeat_a_token() {
    let c = Arc::new(Cluster::start());
    let turn = c.log.floor_turn(group_of(&c.topic)).lock().await;
    let first = tokio::spawn({
        let c = c.clone();
        async move { c.set(b"v1").await }
    });
    // SETTLE(first-write-at-the-turn): the write has to be past its first look at the log
    // and waiting for the turn held here. Being early only makes the test pass trivially.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    c.gossip("f2", MemberState::Dead, &[&c.owner, &c.f1]);
    assert!(c.held().await.is_none(), "read through the new log");
    drop(turn);
    let first = first.await.unwrap().unwrap();
    let second = c.set(b"v2").await.unwrap();
    assert!(second > first, "{second:?} after {first:?}");
    assert_eq!(c.held().await.unwrap().payload, b"v2");
}

/// The same while a clear is let go of: the record leaves the log in use, not only the
/// one it was found in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_set_that_changes_while_a_clear_goes_does_not_keep_the_clear() {
    let c = Arc::new(Cluster::start());
    c.set(b"v").await.unwrap();
    let clear = c.clear().await;
    let turn = c.log.floor_turn(group_of(&c.topic)).lock().await;
    let reap = tokio::spawn({
        let c = c.clone();
        async move { c.reap(clear).await }
    });
    // SETTLE(reap-at-the-turn): the reap has to be past its first look at the log and
    // waiting for the turn held here. Being early only makes the test pass trivially.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    c.gossip("f2", MemberState::Dead, &[&c.owner, &c.f1]);
    c.roster(&["owner", "f1"]);
    assert!(c.held().await.is_some_and(|e| e.tombstone));
    drop(turn);
    reap.await.unwrap().unwrap();
    assert_eq!(c.held().await, None);
    assert!(c.set(b"v2").await.unwrap() > clear);
}

/// And while the members confirm: the log that is in use by then has the clear as well,
/// so the removal is given up and the clear stays for the next try.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_set_that_changes_while_the_members_confirm_keeps_the_clear() {
    let c = Arc::new(Cluster::start());
    // The floor is up already, so that the first truncation is the one for the members.
    let sibling = c.sibling(0);
    c.set_on(&sibling, b"v").await.unwrap();
    let other = c.retained.clear(&sibling).await.unwrap();
    c.retained.reap(&sibling, other, true).await.unwrap();
    c.set(b"v").await.unwrap();
    let clear = c.clear().await;
    c.raise(clear.1 + 1).await;

    let (held, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    c.join_f2_holding_truncations(&held, &release);
    let reap = tokio::spawn({
        let c = c.clone();
        async move { c.reap(clear).await }
    });
    held.notified().await;
    c.gossip("f2", MemberState::Dead, &[&c.owner, &c.f1]);
    assert!(c.held().await.is_some_and(|e| e.tombstone));
    release.notify_one();
    assert!(reap.await.unwrap().is_err());
    assert_eq!(c.held().await.map(|e| e.token().1), Some(clear.1));
}

/// A member that comes back with its copy from before the clear does not cost the topic
/// the value retained since. The recovery drops everything at or below the highest
/// truncation mark of any copy, and a newer value at offset 1 was below the old copy's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_returning_old_copy_does_not_erase_the_value_retained_since() {
    let c = Cluster::start();
    for n in 0..5 {
        c.set(format!("old{n}").as_bytes()).await.unwrap();
    }
    c.level();
    assert!(!c.f2.lock().unwrap().entries(&c.key()).is_empty());
    c.cut("f2");
    c.gossip("f2", MemberState::Dead, &[&c.owner, &c.f1]);
    let clear = c.clear().await;
    c.roster(&["owner", "f1"]);
    c.reap(clear).await.unwrap();
    let new = c.set(b"new").await.unwrap();

    c.join("f2");
    c.gossip("f2", MemberState::Alive, &[&c.owner, &c.f1]);
    for _ in 0..3 {
        c.regrant();
        let held = c.held().await.expect("the new value is still there");
        assert_eq!(
            (held.payload.as_slice(), held.token()),
            (b"new".as_slice(), new)
        );
    }
}

/// The record stays while a member that still counts has not let go of what came before
/// the clear, and that member is not left with an old value once it has gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_that_does_not_answer_keeps_the_record() {
    let c = Cluster::start();
    c.set(b"v1").await.unwrap();
    c.set(b"old").await.unwrap();
    c.cut("f2");
    let clear = c.clear().await;
    assert!(
        c.reap(clear).await.is_err(),
        "f2 has not let go of the value"
    );
    assert_eq!(c.held().await.unwrap().token(), clear, "the clear stays");

    c.join("f2");
    c.reap(clear).await.unwrap();
    assert_eq!(c.held().await, None);
    assert!(c.f2.lock().unwrap().entries(&c.key()).is_empty());
    c.regrant();
    assert_eq!(c.held().await, None, "and nothing brings it back");
}

/// A member that confirmed and then missed the removal itself holds nothing from before
/// the clear, so it has no old value to bring into a later recovery.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_removal_leaves_no_older_value_behind() {
    let c = Cluster::start();
    c.set(b"v1").await.unwrap();
    c.set(b"old").await.unwrap();
    c.level();
    c.cut("f2"); // before the clear, so f2 still holds the value
    let clear = c.clear().await;
    c.join_f2_losing_removals();
    assert!(!c.f2.lock().unwrap().entries(&c.key()).is_empty());
    c.reap(clear).await.unwrap();
    for state in [&c.owner, &c.f1, &c.f2] {
        let state = state.lock().unwrap();
        assert!(state.entries(&c.key()).iter().all(|e| e.offset == clear.1));
    }
    c.regrant();
    assert!(c.held().await.is_none_or(|e| e.tombstone));
}

/// A roster member outside the topic's replica set is asked too: a sweep of the whole
/// roster reads it, and a later change of the set can put it back in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_outside_the_replica_set_lets_go_too() {
    let c = Cluster::start();
    c.set(b"v1").await.unwrap();
    c.set(b"old").await.unwrap();
    c.level();
    assert!(!c.f2.lock().unwrap().entries(&c.key()).is_empty());
    // f2 leaves the placement (and so the set), not the lease group.
    c.gossip("f2", MemberState::Dead, &[&c.owner, &c.f1]);
    let clear = c.clear().await;
    assert!(
        !c.f2.lock().unwrap().entries(&c.key()).is_empty(),
        "f2 is out of the set and was not told of the clear"
    );
    c.reap(clear).await.unwrap();
    assert!(c.f2.lock().unwrap().entries(&c.key()).is_empty());
}

/// The roster is what says who still counts, so without it, or with a member in it that
/// cannot be named, nothing is let go of.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unnameable_member_keeps_the_record() {
    let c = Cluster::start();
    c.set(b"old").await.unwrap();
    let clear = c.clear().await;
    let known = BTreeSet::from([nid("owner"), nid("f1"), nid("f2")]);
    c.placement.write().unwrap().set_durable_roster(known, 1);
    assert!(c.reap(clear).await.is_err());
    assert_eq!(c.held().await.unwrap().token(), clear);
}

/// Only the clear that was named goes: a value committed after it, or a later clear, is
/// not what the caller saw every member converge past.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_the_named_clear_is_let_go_of() {
    let c = Cluster::start();
    c.set(b"old").await.unwrap();
    let first = c.clear().await;
    let second = c.clear().await;
    c.reap(first).await.unwrap();
    assert_eq!(c.held().await.unwrap().token(), second);

    let value = c.set(b"new").await.unwrap();
    c.reap(second).await.unwrap();
    c.reap(value).await.unwrap();
    let held = c.held().await.unwrap();
    assert_eq!((held.token(), held.tombstone), (value, false));
}

/// A member that missed the removal itself keeps the clear, or only its truncation
/// mark. Neither hides a value retained since, also when the replica set changes and the
/// keys are recovered at the same lease epoch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leftover_of_the_clear_does_not_hide_a_later_value() {
    for with_record in [true, false] {
        let c = Cluster::start();
        for n in 0..4 {
            c.set(format!("old{n}").as_bytes()).await.unwrap();
        }
        let clear = c.clear().await;
        c.level();
        let leftover = c.f2.lock().unwrap().epoch_entries(&c.key());
        c.reap(clear).await.unwrap();
        {
            let mut f2 = c.f2.lock().unwrap();
            for e in leftover.iter().filter(|_| with_record) {
                assert!(f2.apply(
                    e.epoch,
                    &ReplOp::Append {
                        key: c.key(),
                        offset: e.offset,
                        seq: e.seq,
                        record: e.record.clone(),
                    }
                ));
            }
            assert!(f2.apply(
                1,
                &ReplOp::Truncate {
                    key: c.key(),
                    up_to: clear.1 - 1
                }
            ));
        }
        c.cut("f2");
        let new = c.set(b"new").await.unwrap();
        c.join("f2");
        // f1 leaves and the set is owner and f2, under the same lease.
        c.gossip("f1", MemberState::Dead, &[&c.owner, &c.f2]);
        let held = c.held().await.expect("the new value is still there");
        assert_eq!(held.token(), new);
    }
}

/// Reading a topic that was never retained changes no copy, and writing it costs the
/// group's floor only where the group has let go of something.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_floor_applies_to_writes_of_topics_without_a_record_only() {
    let c = Cluster::start();
    let (kept, unread, fresh) = (c.sibling(0), c.sibling(1), c.sibling(2));
    let kept_at = c.set_on(&kept, b"kept").await.unwrap();
    assert_eq!(
        kept_at,
        (1, 1),
        "nothing was let go of yet: offsets start at 1"
    );

    c.set(b"old").await.unwrap();
    let clear = c.clear().await;
    c.reap(clear).await.unwrap();

    assert_eq!(c.retained.get(&unread).await.unwrap(), None);
    for state in [&c.owner, &c.f1, &c.f2] {
        assert_eq!(state.lock().unwrap().watermark(&format!("r/{unread}")), 0);
    }
    assert_eq!(
        c.set_on(&kept, b"kept on").await.unwrap(),
        (1, 2),
        "a topic with a record goes on from it"
    );
    let first = c.set_on(&fresh, b"first").await.unwrap();
    assert!(
        first > clear,
        "a new topic starts above the floor: {first:?}"
    );
    assert_eq!(c.set_on(&fresh, b"second").await.unwrap(), (1, first.1 + 1));
    c.regrant();
    assert_eq!(
        c.retained.get(&kept).await.unwrap().unwrap().payload,
        b"kept on",
        "a value below the floor is still a value"
    );
}

/// The floor is one record for each group, and one write of it covers every topic that
/// started below it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_floor_is_written_once_for_many_topics() {
    let c = Cluster::start();
    let floor = floor_key(group_of(&c.topic)).to_string();
    for era in 1..=2 {
        let mut clears = Vec::new();
        for n in 0..40 {
            let topic = c.sibling(n);
            c.set_on(&topic, b"v").await.unwrap();
            let clear = c.retained.clear(&topic).await.unwrap();
            clears.push((topic, clear));
        }
        for (topic, clear) in clears {
            c.retained.reap(&topic, clear, true).await.unwrap();
        }
        assert_eq!(
            c.log.live_range(&floor).await.unwrap(),
            Some((era, era)),
            "one write of the floor for the 40 of them"
        );
    }
    // The owner's copy has every write. A follower can have missed the floor's, which is
    // done once a quorum has it, but one of the two has it. Neither holds a topic: a
    // reap is not done on a quorum but once every member of the roster has confirmed
    // that the topic's record is gone from its copy, so no follower can have missed it.
    let keys = |copy: &Arc<Mutex<ReplicaState>>| copy.lock().unwrap().keys();
    assert_eq!(
        keys(&c.owner),
        std::slice::from_ref(&floor),
        "and it is all that is left of them"
    );
    let followers = [keys(&c.f1), keys(&c.f2)];
    assert!(
        followers
            .iter()
            .all(|held| held.iter().all(|k| *k == floor)),
        "a follower still holds a topic: {followers:?}"
    );
    assert!(
        followers.iter().any(|held| !held.is_empty()),
        "a quorum holds the floor, so one follower does"
    );
}

/// A write that cannot learn the floor is refused, not given an offset the topic may
/// have used before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_write_without_a_quorum_does_not_start_the_offsets_over() {
    let c = Cluster::start();
    for n in 0..5 {
        c.set(format!("v{n}").as_bytes()).await.unwrap();
    }
    let clear = c.clear().await;
    c.reap(clear).await.unwrap();
    c.cut("f1");
    c.cut("f2");
    assert!(c.set(b"alone").await.is_err());
    c.join("f1");
    let again = c.set(b"again").await.unwrap();
    assert!(again > clear, "{again:?} must beat the clear at {clear:?}");
}

/// Every group's carry record is written under a key of that group, one for each
/// group and none of them another group's floor key: the group's own lease and
/// replicas hold it, and the keys are part of the stored format and may not move.
#[test]
fn every_carried_key_is_in_its_own_group() {
    use crate::cluster_store::carry::carried_key;
    let mut seen = BTreeSet::new();
    for group in 0..NUM_GROUPS {
        let key = carried_key(group);
        assert_eq!(crate::placement::group_of_key(key), group, "{key}");
        assert!(
            key.starts_with("c/") && seen.insert(key.to_string()),
            "{key}"
        );
        assert_eq!(key[2..], floor_key(group)[2..], "the floor key's number");
    }
    // The keys themselves, for three groups: were the hash or the search for a
    // group's number to change, every stored record and floor would be under a key
    // nobody looks at, and all of the above would still hold.
    let keys = |group| (carried_key(group), floor_key(group));
    assert_eq!(keys(0), ("c/462", "f/462"));
    assert_eq!(keys(1), ("c/60", "f/60"));
    assert_eq!(keys(255), ("c/38", "f/38"));
}

/// Every group's floor key is in that group, so the group's own lease and replicas
/// carry it; the keys are part of the stored format and may not move.
#[test]
fn every_floor_key_is_in_its_own_group() {
    let mut seen = BTreeSet::new();
    for group in 0..NUM_GROUPS {
        let key = floor_key(group);
        assert_eq!(crate::placement::group_of_key(key), group, "{key}");
        assert!(
            key.starts_with("f/") && seen.insert(key.to_string()),
            "{key}"
        );
    }
}
