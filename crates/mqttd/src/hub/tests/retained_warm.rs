//! What a node asks the durable retained log after a restart, when it holds no token yet:
//! many topics at once, and without writing to its cache what the cache already says.

use super::*;
use mqtt_storage::retained_log::{DurableRetained, RetainedEntry};
use mqtt_storage::StorageError;
use std::sync::atomic::{AtomicUsize, Ordering};

const TOPICS: usize = 100;
const READ: Duration = Duration::from_millis(100);
/// The one topic of [`Remote`] that cannot be read.
const UNREADABLE: &str = "warm/7";

/// A durable keyspace that answers a read after [`READ`], as one that asks its replicas.
#[derive(Debug)]
struct Remote {
    log: TestDurableRetained,
    reads: AtomicUsize,
    most_reads: AtomicUsize,
}

impl Remote {
    async fn with_values(payload: &[u8]) -> Arc<Self> {
        let log: TestDurableRetained = Arc::new(
            mqtt_storage::retained_log::ReplicatedRetained::new(InMemoryReplicatedLog::new()),
        );
        for n in 0..TOPICS {
            let none = AppProps::default();
            log.set(&format!("warm/{n}"), payload, 0, &none, None)
                .await
                .unwrap();
        }
        Arc::new(Self {
            log,
            reads: AtomicUsize::new(0),
            most_reads: AtomicUsize::new(0),
        })
    }

    /// Run a hub over it that has just started.
    fn start(self: &Arc<Self>, cache: &FailingRetainedStore) -> HubTx {
        let (mut hub, tx) = Hub::with_config_and_placement(
            NodeId("hub-test".into()),
            Arc::new(MemorySessionStore::new()),
            None,
        );
        hub.attach_retained_store(Arc::new(cache.clone()));
        hub.attach_durable_retained(self.clone());
        tokio::spawn(hub.run());
        tx
    }
}

#[async_trait::async_trait]
impl DurableRetained for Remote {
    async fn set(
        &self,
        topic: &str,
        payload: &[u8],
        qos: u8,
        props: &AppProps,
        expires_at: Option<u64>,
    ) -> Result<(u64, u64), StorageError> {
        self.log.set(topic, payload, qos, props, expires_at).await
    }

    async fn clear(&self, topic: &str) -> Result<(u64, u64), StorageError> {
        self.log.clear(topic).await
    }

    async fn get(&self, topic: &str) -> Result<Option<RetainedEntry>, StorageError> {
        let reads = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
        self.most_reads.fetch_max(reads, Ordering::SeqCst);
        // SETTLE(retained-log-read): virtual time (`start_paused`). The delay is the
        // modeled cost of a read that asks the replicas, not a wait for a state.
        tokio::time::sleep(READ).await;
        self.reads.fetch_sub(1, Ordering::SeqCst);
        if topic == UNREADABLE {
            return Err(StorageError::NoQuorum);
        }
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
        self.log.reap(topic, token, for_good).await
    }
}

/// The first snapshot after a restart, and how long the hub took over it.
async fn first_snapshot(tx: &HubTx) -> (Vec<RetainedWireEntry>, Duration) {
    let mut peer = connect_peer(tx, "reader", 1);
    let asked = tokio::time::Instant::now();
    tx.send(HubCommand::RemoteRetainedRequest {
        node: NodeId("reader".into()),
    })
    .unwrap();
    while let Some(frame) = recv_peer(&mut peer).await {
        if let PeerMessage::RetainedSnapshot { messages } = frame {
            return (messages, asked.elapsed());
        }
    }
    panic!("no snapshot after {:?}", asked.elapsed());
}

/// The hub loop waits while the log is read, so the reads go out together, a bounded
/// number of them at once, and one that fails costs the others nothing.
#[tokio::test(start_paused = true)]
async fn a_restarted_node_reads_the_log_for_many_topics_at_once() {
    let remote = Remote::with_values(b"v").await;
    let tx = remote.start(&FailingRetainedStore::new());
    let (messages, took) = first_snapshot(&tx).await;
    assert_eq!(messages.len(), TOPICS - 1);
    assert!(messages.iter().all(|e| e.topic != UNREADABLE));
    assert!(messages.iter().all(|e| (e.epoch, e.offset) == (0, 1)));
    assert!(took < READ * 10, "{TOPICS} topics took {took:?}");
    let most = remote.most_reads.load(Ordering::SeqCst);
    assert!((2..=super::super::RETAINED_READS_AT_ONCE).contains(&most));
}

/// A client that has just subscribed is sent what reached the cache right after it did.
/// The clears a node reads back from the log are old, and not among that. One that takes a
/// value away which this client was given is.
#[tokio::test(start_paused = true)]
async fn a_new_subscriber_is_told_only_of_a_clear_that_changes_what_it_was_given() {
    let remote = Remote::with_values(b"v").await;
    for n in 0..TOPICS {
        remote.log.clear(&format!("warm/{n}")).await.unwrap();
    }
    let cache = FailingRetainedStore::new();
    let given = Message::new(
        "warm/2".into(),
        Bytes::from_static(b"v"),
        QoS::AtMostOnce,
        true,
    );
    mqtt_storage::RetainedStore::set(&cache, &given)
        .await
        .unwrap();
    let tx = remote.start(&cache);
    let (mut client, _) = attach(&tx, "new", 1, true).await;
    subscribe(&tx, "new", "warm/#");
    first_snapshot(&tx).await;
    let mut told = Vec::new();
    while let Some(Packet::Publish(p)) = recv_packet(&mut client).await {
        told.push((p.topic, p.payload.to_vec()));
    }
    let of = |payload: &[u8]| ("warm/2".to_string(), payload.to_vec());
    assert_eq!(told, [of(b"v"), of(b"")]);
}

/// The same for a snapshot that arrives before this node has read anything: each entry
/// is held against the log, and the older ones are refused.
#[tokio::test(start_paused = true)]
async fn a_snapshot_is_held_against_the_log_for_many_topics_at_once() {
    let remote = Remote::with_values(b"old").await;
    for n in 0..TOPICS {
        remote.log.clear(&format!("warm/{n}")).await.unwrap();
    }
    let cache = FailingRetainedStore::new();
    let tx = remote.start(&cache);
    let asked = tokio::time::Instant::now();
    tx.send(HubCommand::RemoteRetainedSnapshot {
        node: NodeId("back".into()),
        messages: (0..TOPICS)
            .map(|n| RetainedWireEntry {
                topic: format!("warm/{n}"),
                payload: b"old".to_vec(),
                epoch: 0,
                offset: 1,
                ..Default::default()
            })
            .collect(),
    })
    .unwrap();
    let (messages, _) = first_snapshot(&tx).await;
    let took = asked.elapsed();
    assert!(took < READ * 15, "both snapshots took {took:?}");
    let clears = messages.iter().filter(|e| e.payload.is_empty()).count();
    assert_eq!(clears, TOPICS - 1, "the clears in the log are newer");
    let held: Vec<String> = cache
        .held("warm/#")
        .await
        .into_iter()
        .map(|m| m.topic)
        .collect();
    assert_eq!(
        held,
        [UNREADABLE],
        "what the log cannot be asked about is kept"
    );
}

/// A clear in the log of a topic the cache does not hold is learnt without a write to the
/// cache. For one the cache still holds the write is needed, and until it has worked the
/// clear is not taken as applied: the next look at the log tries again.
#[tokio::test(start_paused = true)]
async fn a_clear_is_written_to_the_cache_only_if_the_cache_has_the_topic() {
    let remote = Remote::with_values(b"old").await;
    let cache = FailingRetainedStore::new();
    for topic in ["warm/1", "warm/2"] {
        remote.log.clear(topic).await.unwrap();
    }
    let old = Message::new(
        "warm/2".into(),
        Bytes::from_static(b"old"),
        QoS::AtMostOnce,
        true,
    );
    mqtt_storage::RetainedStore::set(&cache, &old)
        .await
        .unwrap();
    cache.fail_writes();
    let tx = remote.start(&cache);

    let (messages, _) = first_snapshot(&tx).await;
    assert!(
        messages
            .iter()
            .any(|e| e.topic == "warm/1" && e.payload.is_empty()),
        "learnt although the cache takes no writes"
    );
    assert_eq!(cache.held("warm/2").await.len(), 1);

    cache.heal();
    first_snapshot(&tx).await;
    assert!(
        cache.held("warm/2").await.is_empty(),
        "and this one once it does"
    );
}
