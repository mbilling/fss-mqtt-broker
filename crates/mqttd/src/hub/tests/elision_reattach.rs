//! A write-elision fallback that lands while its session reattaches (issue #1275).
//!
//! A `QoS` 1 delivery under write elision (ADR 0089) goes out before anything is written,
//! and its in-flight entry has no log offset until the fallback write's completion links
//! one. A detach flushes the held delivery into that fallback write. If the write lands
//! in the store before the reattach reads its first replay page, and the hub has not yet
//! handled its completion, the page holds an entry the attach cannot match to the
//! in-flight one. It used to go out a third time, under a fresh packet id, with DUP 0.

use super::*;

/// The subscriber gets the message once more after it reconnects, under its original
/// packet id with DUP, and not a third time under a new id as a new message.
#[tokio::test]
async fn a_fallback_write_landing_during_a_reattach_is_not_replayed_as_a_new_message() {
    let store = ParkingStore::new();
    let client = ClientId("e".into());
    let (mut hub, tx) = Hub::with_config(NodeId("hub-test".into()), store.clone());
    // A window far longer than the test, so only the detach ends the hold.
    hub.set_write_elision_ms(60_000);
    tokio::spawn(hub.run());

    let (mut rx, _) = attach_full(&tx, "e", 1, false, u32::MAX, 16).await;
    subscribe_qos(&tx, "e", "t", QoS::AtLeastOnce);
    let _ = attach(&tx, "barrier", 99, true).await;
    warm_packet_ids(&tx, &mut rx, "e").await;

    // Held under elision: on the wire, unwritten, unacknowledged.
    let release = store.park_after_write("e");
    let _accepted = publish_gated(&tx, "t", b"1", QoS::AtLeastOnce, false);
    let first = recv_packet(&mut rx).await.expect("the elided delivery");
    let Packet::Publish(first) = first else {
        panic!("expected a PUBLISH, got {first:?}");
    };
    assert!(!first.dup);
    let original = first.pkid.expect("QoS 1");

    // The detach writes it; the write lands, and its completion waits in the store.
    detach(&tx, "e", 1);
    let deadline = Instant::now() + Duration::from_secs(5);
    while store.pending(&client, 0, 10).await.unwrap().is_empty() {
        assert!(Instant::now() < deadline, "the fallback write never landed");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let (mut rx, present) = attach_full(&tx, "e", 2, false, u32::MAX, 16).await;
    assert!(present);
    release.send(true).unwrap();

    let mut copies = Vec::new();
    while let Some(packet) = recv_packet(&mut rx).await {
        if let Packet::Publish(p) = &packet {
            copies.push((
                String::from_utf8_lossy(&p.payload).into_owned(),
                p.pkid,
                p.dup,
            ));
            if let Some(pkid) = p.pkid {
                pub_ack(&tx, "e", pkid);
            }
        }
    }
    assert_eq!(
        copies,
        [("1".to_string(), Some(original), true)],
        "one copy, under the original packet id, with DUP"
    );
}
