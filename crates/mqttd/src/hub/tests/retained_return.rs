//! A node that was away offers what it still holds when it returns, and a cleared or
//! older retained value must not come back with it (ADR 0037 §4).
//!
//! What an entry in a returning node's snapshot looks like depends on where its value
//! came from: a value it applied in this process carries its commit token; a value its
//! reopened cache holds, for a topic whose log it cannot read, carries `(0, 0)`.

use super::*;
use mqtt_storage::retained_log::{DurableRetained, RetainedEntry};
use mqtt_storage::StorageError;
use std::sync::atomic::{AtomicBool, Ordering};

/// A durable keyspace this node can lose sight of: while unreadable it answers
/// `NotOwner`, as the log does on every node but the topic's group owner.
#[derive(Debug)]
struct OwnedElsewhere {
    log: TestDurableRetained,
    readable: AtomicBool,
}

impl OwnedElsewhere {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            log: Arc::new(mqtt_storage::retained_log::ReplicatedRetained::new(
                InMemoryReplicatedLog::new(),
            )),
            readable: AtomicBool::new(false),
        })
    }

    fn check(&self) -> Result<(), StorageError> {
        if self.readable.load(Ordering::SeqCst) {
            Ok(())
        } else {
            Err(StorageError::NotOwner)
        }
    }
}

#[async_trait::async_trait]
impl DurableRetained for OwnedElsewhere {
    async fn set(
        &self,
        topic: &str,
        payload: &[u8],
        qos: u8,
        props: &AppProps,
        expires_at: Option<u64>,
    ) -> Result<(u64, u64), StorageError> {
        self.check()?;
        self.log.set(topic, payload, qos, props, expires_at).await
    }

    async fn clear(&self, topic: &str) -> Result<(u64, u64), StorageError> {
        self.check()?;
        self.log.clear(topic).await
    }

    async fn get(&self, topic: &str) -> Result<Option<RetainedEntry>, StorageError> {
        self.check()?;
        self.log.get(topic).await
    }

    /// Every node lists the keys; only the owner reads them.
    async fn topics(&self) -> Result<Vec<String>, StorageError> {
        self.log.topics().await
    }

    async fn reap(
        &self,
        topic: &str,
        token: (u64, u64),
        for_good: bool,
    ) -> Result<(), StorageError> {
        self.check()?;
        self.log.reap(topic, token, for_good).await
    }
}

fn start_over(durable: Arc<OwnedElsewhere>) -> HubTx {
    let (mut hub, tx) = Hub::with_config_and_placement(
        NodeId("hub-test".into()),
        Arc::new(MemorySessionStore::new()),
        None,
    );
    hub.attach_durable_retained(durable);
    tokio::spawn(hub.run());
    tx
}

pub(super) fn remote_update(
    tx: &HubTx,
    topic: &str,
    payload: &'static [u8],
    epoch: u64,
    offset: u64,
) {
    tx.send(HubCommand::RemoteRetainedUpdate {
        topic: topic.into(),
        payload: Bytes::from_static(payload),
        qos: 0,
        epoch,
        offset,
        app: AppProperties::default(),
        expires_at: None,
    })
    .unwrap();
}

/// One entry of the returning node's snapshot.
pub(super) fn returning_node_offers(tx: &HubTx, topic: &str, payload: &[u8], token: (u64, u64)) {
    tx.send(HubCommand::RemoteRetainedSnapshot {
        node: NodeId("back".into()),
        messages: vec![RetainedWireEntry {
            topic: topic.into(),
            payload: payload.to_vec(),
            epoch: token.0,
            offset: token.1,
            ..Default::default()
        }],
    })
    .unwrap();
}

/// What this node's snapshot says of `topic`: `(payload, token)`.
pub(super) async fn exported(tx: &HubTx, topic: &str) -> Option<(Vec<u8>, (u64, u64))> {
    static LINKS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let link = LINKS.fetch_add(1, Ordering::SeqCst);
    let name = format!("reader-{link}");
    let mut peer = connect_peer(tx, &name, link);
    let node = NodeId(name);
    tx.send(HubCommand::RemoteRetainedRequest { node: node.clone() })
        .unwrap();
    let mut said = None;
    while let Some(frame) = recv_peer(&mut peer).await {
        if let PeerMessage::RetainedSnapshot { messages } = frame {
            said = messages
                .into_iter()
                .find(|e| e.topic == topic)
                .map(|e| (e.payload, (e.epoch, e.offset)));
            break;
        }
    }
    tx.send(HubCommand::PeerDisconnected {
        node,
        conn_id: link,
    })
    .unwrap();
    said
}

/// A node that holds a clear refuses an untokened value for that topic, also where it
/// cannot read the topic's log. The value used to be taken, and its `(0, 0)` replaced
/// the clear's token, so this node then handed the cleared value on.
#[tokio::test]
async fn a_held_clear_refuses_an_untokened_value() {
    let tx = start_over(OwnedElsewhere::new());
    remote_update(&tx, "back/t", b"old", 3, 6);
    remote_update(&tx, "back/t", b"", 3, 7);

    returning_node_offers(&tx, "back/t", b"old", (0, 0));

    assert_eq!(
        retained_replay(&tx, "fresh", "back/t").await,
        None,
        "the cleared value must not come back"
    );
    assert_eq!(
        exported(&tx, "back/t").await,
        Some((Vec::new(), (3, 7))),
        "the clear is still held, under its own token"
    );
}

/// A value taken from a peer while the topic's log could not be read is held against the
/// log once it can be, also when it came with a token. The warm used to skip it for that
/// token, and when every node that knew the clear had restarted, nobody asked the log.
#[tokio::test]
async fn a_tokened_value_yields_to_the_clear_in_the_log_once_it_is_readable() {
    let durable = OwnedElsewhere::new();
    let old = durable
        .log
        .set("back/t", b"old", 0, &AppProps::default(), None)
        .await
        .unwrap();
    let clear = durable.log.clear("back/t").await.unwrap();
    let tx = start_over(durable.clone());

    returning_node_offers(&tx, "back/t", b"old", old);
    assert_eq!(
        exported(&tx, "back/t").await,
        Some((b"old".to_vec(), old)),
        "nothing readable here says the topic was cleared"
    );

    durable.readable.store(true, Ordering::SeqCst);
    assert_eq!(exported(&tx, "back/t").await, Some((Vec::new(), clear)));
    assert_eq!(retained_replay(&tx, "after", "back/t").await, None);
}

/// An untokened value taken while the topic's log could not be read is settled by the
/// log once it can be. It used to be recorded as held at `(0, 0)`, and the warm skips
/// every topic with a recorded token, so the value outlived the clear in the log.
#[tokio::test]
async fn an_untokened_value_yields_to_the_clear_in_the_log_once_it_is_readable() {
    let durable = OwnedElsewhere::new();
    durable
        .log
        .set("back/t", b"old", 0, &AppProps::default(), None)
        .await
        .unwrap();
    let clear = durable.log.clear("back/t").await.unwrap();
    let tx = start_over(durable.clone());

    returning_node_offers(&tx, "back/t", b"old", (0, 0));
    assert_eq!(
        retained_replay(&tx, "before", "back/t").await.as_deref(),
        Some(b"old".as_slice()),
        "nothing readable here says the topic was cleared"
    );

    durable.readable.store(true, Ordering::SeqCst);
    assert_eq!(
        exported(&tx, "back/t").await,
        Some((Vec::new(), clear)),
        "the log's clear replaces the untokened value"
    );
    assert_eq!(retained_replay(&tx, "after", "back/t").await, None);
}

/// The log has the last word also on a second offer. The first one was taken while the log
/// could not be read; the next, higher one used to be held against the first alone, and
/// from then on counted as settled.
#[tokio::test]
async fn a_second_offer_yields_to_the_log_as_soon_as_it_is_readable() {
    let durable = OwnedElsewhere::new();
    let mut offers = Vec::new();
    for value in [b"old".as_slice(), b"newer"] {
        let none = AppProps::default();
        let token = durable.log.set("back/t", value, 0, &none, None).await;
        offers.push((value, token.unwrap()));
    }
    let clear = durable.log.clear("back/t").await.unwrap();
    let tx = start_over(durable.clone());

    let (value, token) = offers[0];
    returning_node_offers(&tx, "back/t", value, token);
    assert_eq!(
        retained_replay(&tx, "before", "back/t").await.as_deref(),
        Some(value)
    );
    durable.readable.store(true, Ordering::SeqCst);
    let (value, token) = offers[1];
    returning_node_offers(&tx, "back/t", value, token);
    assert_eq!(retained_replay(&tx, "after", "back/t").await, None);
    assert_eq!(exported(&tx, "back/t").await, Some((Vec::new(), clear)));
}

/// A node with nothing retained says so. The others need its word before they let go of a
/// clear, and it used to fall silent when it had let go of its last one before them.
#[tokio::test(start_paused = true)]
async fn a_node_with_nothing_retained_still_offers_its_digest() {
    let tx = start_over(OwnedElsewhere::new());
    let mut peer = connect_peer(&tx, "n", 1);
    for _ in 0..2 {
        // SETTLE(retained-empty-digest): virtual time (`start_paused`). One period, after
        // which the node has to have spoken again without being asked.
        tokio::time::sleep(super::super::SESSION_SWEEP_INTERVAL * 31).await;
        assert_eq!(latest_digest(&mut peer).await.0, 0);
    }
}
