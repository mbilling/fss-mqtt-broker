//! When a clear's record leaves the durable log (issue #229): never beside a commit for
//! the same topic, only after a digest match that came after the clear, and not in a
//! tight loop while a member does not answer.

use super::*;
use mqtt_storage::retained_log::{DurableRetained, RetainedEntry};
use mqtt_storage::StorageError;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// A durable keyspace whose answers can be held back and whose removals can be made to
/// fail.
#[derive(Debug)]
struct Keyspace {
    log: TestDurableRetained,
    /// While closed, a `set` that has committed does not answer yet.
    answers: tokio::sync::watch::Receiver<bool>,
    reaps_fail: AtomicBool,
    reaps: AtomicUsize,
}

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

    async fn reap(&self, topic: &str) -> Result<(), StorageError> {
        self.reaps.fetch_add(1, Ordering::SeqCst);
        if self.reaps_fail.load(Ordering::SeqCst) {
            return Err(StorageError::NoQuorum);
        }
        self.log.reap(topic).await
    }
}

/// A node that owns every topic, over a [`Keyspace`], on a clock the test moves.
struct Node {
    tx: HubTx,
    keyspace: Arc<Keyspace>,
    clock: TestClock,
    answers: tokio::sync::watch::Sender<bool>,
}

impl Node {
    fn start(roster: &[&str]) -> Self {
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
            reaps_fail: AtomicBool::new(false),
            reaps: AtomicUsize::new(0),
        });
        let (mut hub, tx) = Hub::with_config_and_placement(
            local,
            Arc::new(MemorySessionStore::new()),
            Some(placement),
        );
        hub.attach_durable_retained(keyspace.clone());
        hub.attach_clock(Arc::new(clock.clone()));
        tokio::spawn(hub.run());
        Self {
            tx,
            keyspace,
            clock,
            answers,
        }
    }

    /// Retain `payload` on `topic`; an empty one clears it.
    fn retain(&self, topic: &str, payload: &'static [u8]) {
        publish_retained_with_expiry(&self.tx, topic, payload, None);
    }

    /// Let `ticks` sweep ticks and as many seconds pass.
    async fn pass(&self, ticks: u32) {
        for _ in 0..ticks {
            self.clock.advance(1);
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

    async fn record(&self, topic: &str) -> Option<RetainedEntry> {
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
