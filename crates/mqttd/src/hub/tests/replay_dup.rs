//! A queued `QoS` 1 entry that another process or node may already have sent goes out
//! with `DUP` when a hub with no memory of that send delivers it (issue #1058).
//!
//! ADR 0057 records no `QoS` 1 packet ids, so a redelivery after a restart, a takeover or
//! an ownership move uses a fresh id. It used to carry `DUP = 0` too, so the subscriber
//! was told it was getting a message for the first time when it might be getting it again
//! [MQTT-3.3.1-1]. The hub now knows which entries it can vouch for. Those are entries it
//! appended itself as first deliveries, and every entry of a session it created. Anything
//! older, a takeover re-delivery, or anything from before the session's group was last
//! assigned, it marks.
//!
//! A second hub over the same store stands in for the restarted process or the new owner:
//! it shares the durable queue and none of the first hub's memory.

use super::*;

/// The payload and `DUP` flag of the next packet, which must be a PUBLISH.
async fn next_publish(rx: &mut crate::hub::OutboundRx, step: &str) -> (Vec<u8>, bool, u16) {
    match recv_packet(rx).await {
        Some(Packet::Publish(p)) => (p.payload.to_vec(), p.dup, p.pkid.expect("QoS 1")),
        other => panic!("{step}: expected a PUBLISH, got {other:?}"),
    }
}

/// One gated `QoS` 1 publish on `t`, answered `Accepted`: its durable copy has landed.
async fn publish_accepted(tx: &HubTx, payload: &'static [u8]) {
    let done = publish_gated(tx, "t", payload, QoS::AtLeastOnce, false);
    assert!(
        matches!(
            timeout(Duration::from_secs(5), done).await,
            Ok(Ok(PublishOutcome::Accepted))
        ),
        "the publish of {payload:?} was not accepted"
    );
}

/// A persistent session `c` on `t` at `QoS` 1, delivered `payloads` live on a first hub
/// that it never acknowledges, so each stays queued. Returns the store, for the second
/// hub, and the first hub's handles, which the caller keeps alive.
async fn delivered_unacked_on_a_first_hub(
    payloads: &[&'static [u8]],
) -> (
    std::sync::Arc<dyn mqtt_storage::SessionStore>,
    HubTx,
    crate::hub::OutboundRx,
) {
    let store: std::sync::Arc<dyn mqtt_storage::SessionStore> =
        std::sync::Arc::new(MemorySessionStore::new());
    let first = start_hub_with_arc(store.clone());
    let (mut rx, _) = attach(&first, "c", 1, false).await;
    subscribe_qos(&first, "c", "t", QoS::AtLeastOnce);
    flush(&first).await;
    for payload in payloads {
        publish_accepted(&first, payload).await;
        let (got, dup, _) = next_publish(&mut rx, "first hub").await;
        assert_eq!(&got[..], *payload);
        assert!(!dup, "the first hub's live delivery is a first attempt");
    }
    (store, first, rx)
}

/// The defect itself: the first hub sent the message and the subscriber never
/// acknowledged it. A hub that shares only the queue (the restarted process, the new
/// owner) re-sends it. Its id is fresh, since none was recorded at `QoS` 1, but it must
/// carry `DUP`. Before the fix it went out with `DUP = 0`, a first attempt it was not.
#[tokio::test]
async fn a_queued_entry_a_hub_with_no_memory_of_it_replays_carries_dup() {
    let (store, _first, _first_rx) = delivered_unacked_on_a_first_hub(&[b"m1"]).await;
    let second = start_hub_with_arc(store);
    let (mut rx, present) = attach(&second, "c", 2, false).await;
    assert!(present, "the session survives in the shared store");
    let (got, dup, _) = next_publish(&mut rx, "the replay").await;
    assert_eq!(&got[..], b"m1");
    assert!(
        dup,
        "a redelivery another process may already have made carries DUP [MQTT-3.3.1-1]"
    );
}

/// What the hub appends itself it vouches for: after replaying with `DUP`, its own next
/// delivery is a first attempt. Without the bound coming down at the hub's own append,
/// every delivery after a restart would be marked.
#[tokio::test]
async fn after_that_replay_the_hubs_own_live_delivery_is_a_first_attempt() {
    let (store, _first, _first_rx) = delivered_unacked_on_a_first_hub(&[b"m1"]).await;
    let second = start_hub_with_arc(store);
    let (mut rx, _) = attach(&second, "c", 2, false).await;
    let (_, dup, _) = next_publish(&mut rx, "the replay").await;
    assert!(dup);
    publish_accepted(&second, b"m2").await;
    let (got, dup, _) = next_publish(&mut rx, "the live delivery").await;
    assert_eq!(&got[..], b"m2");
    assert!(
        !dup,
        "the second hub appended and sent m2 itself: a first attempt"
    );
}

/// The precision this keeps: on the hub that queued it, a message that arrived while
/// the session was offline was never sent, so it replays as a first attempt. Marking it
/// would be legal ("might be a re-delivery") but would tell the subscriber nothing.
#[tokio::test]
async fn an_entry_the_same_hub_queued_offline_replays_as_a_first_attempt() {
    let tx = start_hub();
    let (_rx, _) = attach(&tx, "c", 1, false).await;
    subscribe_qos(&tx, "c", "t", QoS::AtLeastOnce);
    detach(&tx, "c", 1);
    publish_accepted(&tx, b"queued").await;
    let (mut rx, present) = attach(&tx, "c", 2, false).await;
    assert!(present);
    let (got, dup, _) = next_publish(&mut rx, "the replay").await;
    assert_eq!(&got[..], b"queued");
    assert!(!dup, "never sent, so not a re-delivery");
}

/// What the hub cannot vouch for stays unvouched across its own detach. The second hub
/// replays m1 and parks m2 behind a Receive Maximum of one. The connection then ends. m2
/// never left the second hub, but the first hub sent it, so the next attach still marks
/// it. m1 comes back from the in-flight table with `DUP`, as any unacked send does.
#[tokio::test]
async fn an_entry_a_new_hub_left_in_its_backlog_still_carries_dup_after_a_detach() {
    let (store, _first, _first_rx) = delivered_unacked_on_a_first_hub(&[b"m1", b"m2"]).await;
    let second = start_hub_with_arc(store);
    let (mut rx, _) = attach_full(&second, "c", 2, false, u32::MAX, 1).await;
    let (got, dup, _) = next_publish(&mut rx, "the replay's first entry").await;
    assert_eq!(&got[..], b"m1");
    assert!(dup);
    assert!(
        recv_packet(&mut rx).await.is_none(),
        "m2 waits for quota in the backlog"
    );
    detach(&second, "c", 2);
    let (mut rx, _) = attach(&second, "c", 3, false).await;
    let mut seen = Vec::new();
    for step in ["resume", "replay"] {
        let (got, dup, _) = next_publish(&mut rx, step).await;
        seen.push((got, dup));
    }
    seen.sort();
    assert_eq!(
        seen,
        vec![(b"m1".to_vec(), true), (b"m2".to_vec(), true)],
        "both may have been sent before this hub's memory began"
    );
}

/// A placement for this hub alone, and the hub over a memory store: enough for the
/// session's group lease epoch to be read at each attach.
fn hub_with_a_placement() -> (HubTx, Arc<RwLock<Placement>>) {
    let local = NodeId("dup-local".into());
    let placement = Arc::new(RwLock::new(Placement::new(local.clone(), DEFAULT_REPLICAS)));
    let (hub, tx) = Hub::with_config_and_placement(
        local,
        std::sync::Arc::new(MemorySessionStore::new()),
        Some(placement.clone()),
    );
    tokio::spawn(hub.run());
    (tx, placement)
}

/// The committed lease epoch of each named client's group, as the durable driver pushes
/// them (`set_lease_epochs`).
fn lease_epochs(placement: &Arc<RwLock<Placement>>, epochs: &[(&str, u64)]) {
    placement.write().unwrap().set_lease_epochs(
        epochs
            .iter()
            .map(|(client, epoch)| (mqtt_cluster::placement::group_of(client), *epoch))
            .collect(),
    );
}

/// A client id whose group is not `c`'s.
fn another_group() -> String {
    let c = mqtt_cluster::placement::group_of("c");
    (0..1_000)
        .map(|i| format!("other-{i}"))
        .find(|id| mqtt_cluster::placement::group_of(id) != c)
        .expect("one of a thousand ids lands in another group")
}

/// The session's group was assigned again while the session was offline: to another
/// node and back, say. That owner may have served the session in between, and nothing
/// it sent is in this hub's memory. So the hub vouches for nothing older than the
/// attach, even an entry it queued itself.
#[tokio::test]
async fn a_resume_after_the_sessions_group_was_assigned_again_marks_what_the_hub_cannot_vouch_for()
{
    let (tx, placement) = hub_with_a_placement();
    lease_epochs(&placement, &[("c", 1)]);
    let (_rx, _) = attach(&tx, "c", 1, false).await;
    subscribe_qos(&tx, "c", "t", QoS::AtLeastOnce);
    detach(&tx, "c", 1);
    publish_accepted(&tx, b"queued").await;
    // Assigned away (epoch 2) and back (epoch 3) before this hub dispatched anything:
    // its memory never saw the interval, only the lease's epoch did.
    lease_epochs(&placement, &[("c", 3)]);
    let (mut rx, present) = attach(&tx, "c", 2, false).await;
    assert!(present);
    let (got, dup, _) = next_publish(&mut rx, "the replay").await;
    assert_eq!(&got[..], b"queued");
    assert!(
        dup,
        "with the group assigned again the hub cannot say the entry was never sent"
    );
}

/// Only the session's own group counts. Another group's lease moving, which bumps the
/// cluster's ownership epoch (rolling another node does that), says nothing about who
/// served this session. A message queued while the session was offline still replays
/// as the first attempt it is.
#[tokio::test]
async fn a_lease_moving_in_another_group_leaves_an_offline_entry_a_first_attempt() {
    let (tx, placement) = hub_with_a_placement();
    let other = another_group();
    lease_epochs(&placement, &[("c", 1), (&other, 1)]);
    let (_rx, _) = attach(&tx, "c", 1, false).await;
    subscribe_qos(&tx, "c", "t", QoS::AtLeastOnce);
    detach(&tx, "c", 1);
    publish_accepted(&tx, b"queued").await;
    let before = placement.read().unwrap().ownership_epoch();
    commit_lease(&placement, &other, Some(&NodeId("dup-elsewhere".into())));
    lease_epochs(&placement, &[("c", 1), (&other, 2)]);
    assert_ne!(
        placement.read().unwrap().ownership_epoch(),
        before,
        "fixture: the cluster-wide ownership epoch moved"
    );
    let (mut rx, present) = attach(&tx, "c", 2, false).await;
    assert!(present);
    let (got, dup, _) = next_publish(&mut rx, "the replay").await;
    assert_eq!(&got[..], b"queued");
    assert!(
        !dup,
        "nothing moved this session's group: never sent, not marked"
    );
}

/// A takeover re-delivery (#784) is a copy of a publish another node may already have
/// handed to the client before it died. The hub appends it itself, but it cannot vouch
/// that it is a first attempt, so it goes out with `DUP`. The hub's next first delivery
/// is not marked.
#[tokio::test]
async fn a_takeover_re_delivery_the_hub_appends_carries_dup() {
    let tx = start_hub();
    let (mut rx, _) = attach(&tx, "c", 1, false).await;
    subscribe_qos(&tx, "c", "t", QoS::AtLeastOnce);
    publish_accepted(&tx, b"first").await;
    let (_, dup, pkid) = next_publish(&mut rx, "the first delivery").await;
    assert!(!dup);
    pub_ack(&tx, "c", pkid);
    let _peer = connect_peer(&tx, "p", 9);
    tx.send(HubCommand::RemotePublishAcked {
        node: NodeId("p".into()),
        seq: 1,
        topic: "t".into(),
        payload: Bytes::from_static(b"again"),
        qos: QoS::AtLeastOnce,
        retain: false,
        message_expiry: None,
        app: AppProperties::default(),
        origin: Some(70),
        replay: true,
    })
    .unwrap();
    let (got, dup, pkid) = next_publish(&mut rx, "the re-delivery").await;
    assert_eq!(&got[..], b"again");
    assert!(
        dup,
        "a takeover re-delivery may already have reached the client"
    );
    pub_ack(&tx, "c", pkid);
    publish_accepted(&tx, b"next").await;
    let (got, dup, _) = next_publish(&mut rx, "the next first delivery").await;
    assert_eq!(&got[..], b"next");
    assert!(
        !dup,
        "the hub's own first delivery after it is a first attempt"
    );
}
