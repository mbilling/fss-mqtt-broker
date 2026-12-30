//! When a clear's record leaves the durable log (issue #229): never beside a commit for
//! the same topic, only after a digest match that came after the clear, and not in a
//! tight loop while a member does not answer.

use super::retained_return::{exported, remote_update};
use super::*;
use mqtt_storage::retained_log::{DurableRetained, RetainedEntry};
use mqtt_storage::StorageError;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// A durable keyspace whose answers can be held back, whose removals can be made to
/// fail, and which notices a commit made while a removal is out.
#[derive(Debug)]
pub(super) struct Keyspace {
    pub(super) log: TestDurableRetained,
    /// While closed, a `set` that has committed does not answer yet, and nor does a
    /// `reap` that has removed the record.
    answers: tokio::sync::watch::Receiver<bool>,
    reaps_out: AtomicUsize,
    overlaps: AtomicUsize,
    reaps_fail: AtomicBool,
    reaps: AtomicUsize,
    /// How many of the reaps were for good.
    pub(super) for_good: AtomicUsize,
}

/// A clear of a topic that starts with this can never be removed.
const STUCK: &str = "stuck/";

#[async_trait::async_trait]
impl DurableRetained for Keyspace {
    async fn set(
        &self,
        topic: &str,
        payload: &[u8],
        qos: u8,
        props: &AppProps,
        expires_at: Option<u64>,
    ) -> Result<(u64, u64), StorageError> {
        self.overlaps
            .fetch_add(self.reaps_out.load(Ordering::SeqCst), Ordering::SeqCst);
        let token = self.log.set(topic, payload, qos, props, expires_at).await;
        let _ = self.answers.clone().wait_for(|open| *open).await;
        token
    }

    async fn clear(&self, topic: &str) -> Result<(u64, u64), StorageError> {
        self.log.clear(topic).await
    }

    async fn get(&self, topic: &str) -> Result<Option<RetainedEntry>, StorageError> {
        self.log.get(topic).await
    }

    async fn topics(&self) -> Result<Vec<String>, StorageError> {
        self.log.topics().await
    }

    async fn reap(
        &self,
        topic: &str,
        token: (u64, u64),
        for_good: bool,
    ) -> Result<(), StorageError> {
        self.reaps.fetch_add(1, Ordering::SeqCst);
        self.for_good
            .fetch_add(usize::from(for_good), Ordering::SeqCst);
        if self.reaps_fail.load(Ordering::SeqCst) || topic.starts_with(STUCK) {
            let _ = self.answers.clone().wait_for(|open| *open).await;
            return Err(StorageError::NoQuorum);
        }
        self.reaps_out.fetch_add(1, Ordering::SeqCst);
        let result = self.log.reap(topic, token, for_good).await;
        let _ = self.answers.clone().wait_for(|open| *open).await;
        self.reaps_out.fetch_sub(1, Ordering::SeqCst);
        result
    }
}

/// A node that owns every topic, over a [`Keyspace`], on a clock the test moves.
pub(super) struct Node {
    pub(super) tx: HubTx,
    pub(super) placement: Arc<RwLock<Placement>>,
    pub(super) keyspace: Arc<Keyspace>,
    clock: TestClock,
    answers: tokio::sync::watch::Sender<bool>,
    cache: FailingRetainedStore,
}

impl Node {
    /// One that keeps no clear longer than it has to.
    fn start(roster: &[&str]) -> Self {
        Self::keeping(roster, 0)
    }

    /// One that keeps the newest `clears`.
    pub(super) fn keeping(roster: &[&str], clears: usize) -> Self {
        let clock = TestClock::new(1_000_000);
        let local = NodeId("hub-test".into());
        let placement = Arc::new(RwLock::new(Placement::new(local.clone(), DEFAULT_REPLICAS)));
        set_roster_on(&placement, roster, 0);
        let (answers, gate) = tokio::sync::watch::channel(true);
        let keyspace = Arc::new(Keyspace {
            log: Arc::new(mqtt_storage::retained_log::ReplicatedRetained::new(
                InMemoryReplicatedLog::new(),
            )),
            answers: gate,
            reaps_out: AtomicUsize::new(0),
            overlaps: AtomicUsize::new(0),
            reaps_fail: AtomicBool::new(false),
            reaps: AtomicUsize::new(0),
            for_good: AtomicUsize::new(0),
        });
        let (mut hub, tx) = Hub::with_config_and_placement(
            local,
            Arc::new(MemorySessionStore::new()),
            Some(placement.clone()),
        );
        hub.retained_clears_kept = clears;
        let cache = FailingRetainedStore::new();
        hub.attach_retained_store(Arc::new(cache.clone()));
        hub.attach_durable_retained(keyspace.clone());
        hub.attach_clock(Arc::new(clock.clone()));
        tokio::spawn(hub.run());
        Self {
            tx,
            placement,
            keyspace,
            clock,
            answers,
            cache,
        }
    }

    /// Retain `payload` on `topic`; an empty one clears it.
    pub(super) fn retain(&self, topic: &str, payload: &'static [u8]) {
        publish_retained_with_expiry(&self.tx, topic, payload, None);
    }

    /// Let `ticks` sweep ticks and as many seconds pass.
    pub(super) async fn pass(&self, ticks: u32) {
        for _ in 0..ticks {
            self.clock.advance(1);
            // SETTLE(retained-reap-ticks): virtual time (`start_paused`). The number of
            // sweep ticks is the input of these tests: that nothing was removed or
            // retried within so many ticks is what they check, and has no state to await.
            tokio::time::sleep(super::super::SESSION_SWEEP_INTERVAL).await;
        }
    }

    /// Peer `n` says it holds exactly what this node holds.
    async fn matches(&self, peer: &mut mpsc::UnboundedReceiver<PeerMessage>) {
        let (count, hash, value_hash) = latest_digest(peer).await;
        self.tx
            .send(HubCommand::RemoteRetainedDigest {
                node: NodeId("n".into()),
                count,
                hash,
                value_hash,
            })
            .unwrap();
    }

    /// Peer `n` says how many topics it holds: none, as this node after a clear, or one
    /// that this node does not know.
    pub(super) fn n_holds(&self, topics: u64) {
        self.tx
            .send(HubCommand::RemoteRetainedDigest {
                node: NodeId("n".into()),
                count: topics,
                hash: topics,
                value_hash: topics,
            })
            .unwrap();
    }

    pub(super) async fn record(&self, topic: &str) -> Option<RetainedEntry> {
        self.keyspace.log.get(topic).await.unwrap()
    }
}

/// A value that has committed but whose commit has not been answered yet survives its
/// topic's older clear coming due. The removal used to run beside the commit, and the
/// clear was still the newest thing the hub knew of, so it deleted the value.
#[tokio::test(start_paused = true)]
async fn a_due_clear_does_not_delete_a_value_whose_commit_is_not_answered_yet() {
    let node = Node::start(&["hub-test"]);
    node.retain("reap/t", b"v1");
    node.retain("reap/t", b"");
    node.pass(2).await;
    assert!(node.record("reap/t").await.is_some_and(|e| e.tombstone));

    node.answers.send(false).unwrap();
    node.retain("reap/t", b"v2");
    node.pass(super::super::RETAINED_ANTIENTROPY_EVERY + 5)
        .await;
    assert_eq!(
        node.record("reap/t").await.map(|e| e.payload).as_deref(),
        Some(b"v2".as_slice()),
        "the committed value is still in the log while its answer is out"
    );

    node.answers.send(true).unwrap();
    node.pass(super::super::RETAINED_ANTIENTROPY_EVERY + 5)
        .await;
    assert_eq!(
        node.record("reap/t").await.map(|e| e.payload).as_deref(),
        Some(b"v2".as_slice())
    );
}

/// A value that committed but could not be stored in this node's cache leaves the older
/// clear as the newest thing the hub holds. Discharging that clear used to delete the
/// value from the log, the only place that had it. Now it stays, and the next warm
/// brings it into the cache.
#[tokio::test(start_paused = true)]
async fn a_due_clear_does_not_delete_a_value_the_cache_could_not_take() {
    let node = Node::start(&["hub-test"]);
    node.retain("reap/t", b"v1");
    node.retain("reap/t", b"");
    node.pass(1).await;
    node.cache.fail_writes();
    node.retain("reap/t", b"v2");
    node.pass(1).await;
    node.cache.heal();

    node.pass(super::super::RETAINED_ANTIENTROPY_EVERY * 2 + 5)
        .await;
    assert_eq!(
        node.record("reap/t").await.map(|e| e.payload).as_deref(),
        Some(b"v2".as_slice()),
        "the committed value is still in the log"
    );
    assert_eq!(
        node.cache.held("reap/t").await[0].payload.as_ref(),
        b"v2",
        "and the node serves it again"
    );
}

/// A removal that is out holds the slot: no commit starts beside it. The log leaves it to
/// its caller to keep the two apart.
#[tokio::test(start_paused = true)]
async fn no_commit_starts_while_a_removal_is_out() {
    let node = Node::start(&["hub-test"]);
    node.retain("reap/t", b"v1");
    node.retain("reap/t", b"");
    node.pass(1).await;
    node.answers.send(false).unwrap();
    node.pass(super::super::RETAINED_ANTIENTROPY_EVERY + 1)
        .await;
    assert_eq!(node.keyspace.reaps_out.load(Ordering::SeqCst), 1);
    node.retain("reap/t", b"v2");
    node.pass(2).await;
    assert_eq!(node.record("reap/t").await, None, "v2 waits for the slot");

    node.answers.send(true).unwrap();
    node.pass(1).await;
    assert!(node.record("reap/t").await.is_some_and(|e| !e.tombstone));
    assert_eq!(node.keyspace.overlaps.load(Ordering::SeqCst), 0);
}

/// A value another node committed, arriving while this node's removal of the older clear
/// is out, keeps its token: what is let go of afterwards is the clear, not the topic.
#[tokio::test(start_paused = true)]
async fn a_value_that_arrives_during_a_removal_keeps_its_token() {
    let node = Node::start(&["hub-test"]);
    node.retain("reap/t", b"v1");
    node.retain("reap/t", b"");
    node.pass(1).await;
    node.answers.send(false).unwrap();
    node.pass(super::super::RETAINED_ANTIENTROPY_EVERY + 1)
        .await;
    assert_eq!(node.keyspace.reaps_out.load(Ordering::SeqCst), 1);
    remote_update(&node.tx, "reap/t", b"v2", 5, 1);
    node.answers.send(true).unwrap();
    node.pass(1).await;
    assert_eq!(
        exported(&node.tx, "reap/t").await,
        Some((b"v2".to_vec(), (5, 1)))
    );
}

/// A match seen before the clear says nothing about the clear, whatever the clock said
/// at the time. The two were ordered by wall-clock seconds, so a clock that stepped back
/// between them made the match look like the later one.
#[tokio::test(start_paused = true)]
async fn a_match_from_before_the_clear_does_not_discharge_it() {
    let node = Node::start(&["hub-test", "n"]);
    node.retain("reap/kept", b"v");
    node.pass(1).await;
    let mut peer = connect_peer(&node.tx, "n", 1);
    node.matches(&mut peer).await;
    node.pass(1).await;

    node.clock
        .0
        .fetch_sub(600, std::sync::atomic::Ordering::Relaxed);
    node.retain("reap/t", b"v");
    node.retain("reap/t", b"");
    node.pass(super::super::RETAINED_ANTIENTROPY_EVERY + 5)
        .await;
    assert!(
        node.record("reap/t").await.is_some_and(|e| e.tombstone),
        "nothing has matched since the clear"
    );

    node.matches(&mut peer).await;
    node.pass(super::super::RETAINED_ANTIENTROPY_EVERY + 5)
        .await;
    assert!(
        node.record("reap/t").await.is_none(),
        "the member has matched since: the clear goes"
    );
}

/// A clear whose record could not be removed stays, and the next try waits: each try
/// holds the slot every retained commit of this node needs.
#[tokio::test(start_paused = true)]
async fn a_removal_that_fails_keeps_the_clear_and_backs_off() {
    let node = Node::start(&["hub-test"]);
    node.keyspace.reaps_fail.store(true, Ordering::SeqCst);
    node.retain("reap/t", b"v");
    node.retain("reap/t", b"");
    let every = super::super::RETAINED_ANTIENTROPY_EVERY;
    node.pass(every + 5).await;
    assert_eq!(node.keyspace.reaps.load(Ordering::SeqCst), 1, "tried once");
    node.pass(every * 2).await;
    assert_eq!(
        node.keyspace.reaps.load(Ordering::SeqCst),
        3,
        "tried again once a period, not once a tick"
    );
    assert!(node.record("reap/t").await.is_some_and(|e| e.tombstone));

    // Commits go on meanwhile, and the removal gets through once it can.
    node.retain("reap/other", b"v");
    node.pass(1).await;
    assert!(node.record("reap/other").await.is_some());
    node.keyspace.reaps_fail.store(false, Ordering::SeqCst);
    node.pass(every + 1).await;
    assert!(node.record("reap/t").await.is_none());
}

/// A removal that takes longer than a tick before it fails, as one does that waits for a
/// silent member, is not tried again at once: the ticks that passed had found the same
/// clear due, and that went into the slot ahead of the commits that waited for it.
#[tokio::test(start_paused = true)]
async fn a_removal_that_fails_slowly_backs_off_too() {
    let node = Node::start(&["hub-test"]);
    node.keyspace.reaps_fail.store(true, Ordering::SeqCst);
    node.retain("reap/t", b"v");
    node.retain("reap/t", b"");
    node.pass(1).await;
    node.answers.send(false).unwrap();
    node.pass(super::super::RETAINED_ANTIENTROPY_EVERY + 5)
        .await;
    assert_eq!(node.keyspace.reaps.load(Ordering::SeqCst), 1);

    node.answers.send(true).unwrap();
    node.pass(5).await;
    assert_eq!(
        node.keyspace.reaps.load(Ordering::SeqCst),
        1,
        "one try a period, however long it took"
    );
}

/// Clears that cannot be removed do not keep back the ones that can. A job stops at the
/// first failure, and the next used to begin at the same clears again.
#[tokio::test(start_paused = true)]
async fn clears_that_cannot_be_removed_do_not_hold_up_the_others() {
    let node = Node::start(&["hub-test"]);
    let stuck = super::super::RETAINED_REAPS_AT_ONCE + 4;
    let mut topics: Vec<String> = (0..stuck).map(|n| format!("{STUCK}{n:02}")).collect();
    topics.extend((0..40).map(|n| format!("reap/{n}")));
    for topic in &topics {
        node.retain(topic, b"v");
        node.retain(topic, b"");
    }
    node.pass(super::super::RETAINED_ANTIENTROPY_EVERY * 6)
        .await;
    let mut left = node.keyspace.log.topics().await.unwrap();
    left.sort();
    assert_eq!(left, topics[..stuck]);
}

/// A match stands until the peer's digest says otherwise. One it sent before a value and
/// a clear can arrive after them and match, when the peer still holds the value.
#[tokio::test(start_paused = true)]
async fn a_digest_that_differs_takes_back_an_earlier_match() {
    let node = Node::start(&["hub-test", "n"]);
    let _peer = connect_peer(&node.tx, "n", 1);
    node.retain("reap/t", b"v");
    node.retain("reap/t", b"");
    node.pass(1).await;
    node.n_holds(0);
    node.n_holds(1);
    let every = super::super::RETAINED_ANTIENTROPY_EVERY;
    node.pass(every + 5).await;
    assert!(node.record("reap/t").await.is_some_and(|e| e.tombstone));

    node.n_holds(0);
    node.pass(every).await;
    assert_eq!(node.record("reap/t").await, None);
}

/// While a member runs a release from before the floors, a clear's record is removed as
/// that release removes it.
#[tokio::test(start_paused = true)]
async fn a_clear_goes_for_good_only_where_every_member_knows_the_floors() {
    let every = super::super::RETAINED_ANTIENTROPY_EVERY;
    let floors = mqtt_cluster::peer::PROTO_RETAINED_FLOORS;
    for (proto, for_good) in [(floors, 1), (floors - 1, 0)] {
        let node = Node::start(&["hub-test", "n"]);
        let _peer = connect_peer_at_proto(&node.tx, "n", 1, proto);
        node.retain("reap/t", b"v");
        node.retain("reap/t", b"");
        node.pass(1).await;
        node.n_holds(0);
        node.pass(every + 5).await;
        assert_eq!(node.record("reap/t").await, None, "proto {proto}");
        assert_eq!(node.keyspace.for_good.load(Ordering::SeqCst), for_good);
    }
}

/// Retained commits that never pause do not keep a due clear waiting for the slot.
#[tokio::test(start_paused = true)]
async fn a_due_clear_gets_the_slot_between_back_to_back_commits() {
    let node = Node::start(&["hub-test"]);
    node.retain("reap/t", b"v");
    node.retain("reap/t", b"");
    node.pass(super::super::RETAINED_ANTIENTROPY_EVERY - 5)
        .await;

    // The slot is taken and more commits wait behind it when the clear comes due.
    node.answers.send(false).unwrap();
    for _ in 0..3 {
        node.retain("reap/busy", b"v");
    }
    node.pass(10).await;
    assert!(node.record("reap/t").await.is_some_and(|e| e.tombstone));
    node.answers.send(true).unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(
        node.record("reap/t").await.is_none(),
        "the clear went when the slot came free, without waiting for a tick"
    );
}
