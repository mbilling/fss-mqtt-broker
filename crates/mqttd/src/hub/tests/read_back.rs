//! A persistent session past its backlog bound reads back from its log (0041-T19).
//!
//! On a store that keeps a persistent session's log, the flow-control backlog is a window
//! over that log. An entry with an offset that does not fit is not evicted, and does not
//! evict an older one: it stays in the log and a cursor reads it back as the window frees,
//! by the resume replay's rules (0041-T18). Before, the oldest entry was evicted and its
//! offset released, so the log truncated it: a slow durable subscriber lost acknowledged
//! messages at `MQTTD_MAX_BACKLOG_MESSAGES` or `MQTTD_MAX_BACKLOG_BYTES`.
//!
//! The hubs here run over the in-memory store with read-back switched on, which is what
//! the durable and data-directory arms do; the in-memory arm leaves it off (the last test).

use super::*;
use crate::hub::replay::Qos0Mode;

/// A hub with metrics, the given bounds and read-back on, over `store`.
fn read_back_hub(
    limits: SubscriberLimits,
    store: Arc<dyn SessionStore>,
) -> (HubTx, Arc<mqtt_observability::metrics::Metrics>) {
    let metrics = Arc::new(mqtt_observability::metrics::Metrics::new("t"));
    let (mut hub, tx) = Hub::with_config(NodeId("hub-test".into()), store);
    hub.attach_metrics(metrics.clone());
    hub.set_subscriber_limits(limits);
    hub.set_backlog_read_back(true);
    tokio::spawn(hub.run());
    (tx, metrics)
}

/// A backlog that holds `n` messages.
fn bound(n: usize) -> SubscriberLimits {
    SubscriberLimits {
        max_backlog_messages: n,
        ..SubscriberLimits::default()
    }
}

/// How many read-backs started, out of the rendered exposition.
fn read_backs(metrics: &mqtt_observability::metrics::Metrics) -> u64 {
    metrics
        .render()
        .lines()
        .find_map(|l| l.strip_prefix("mqttd_backlog_read_back_total "))
        .and_then(|n| n.trim().parse().ok())
        .unwrap_or(0)
}

/// Wait until `n` read-backs have started: the hub counts one when the backlog refuses a
/// delivery, on its own loop.
async fn until_read_backs(metrics: &mqtt_observability::metrics::Metrics, n: u64) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if read_backs(metrics) >= n {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "no read-back started: {}",
            metrics.render()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// One delivery first and acknowledged: a session's first `QoS` > 0 send waits for its
/// packet-id block (issue #242 finding A), which would put it in the backlog.
async fn warm_up(tx: &HubTx, client: &str, topic: &str, rx: &mut crate::hub::OutboundRx) {
    publish_numbered(tx, topic, 9_999, QoS::AtLeastOnce);
    let warm = recv_packet(rx).await.expect("the warm-up delivery");
    assert_eq!(payload_of(&warm), b"9999");
    pub_ack(tx, client, pkid_of(&warm));
}

/// Receive until the stream goes quiet, acknowledging each `QoS` 1 PUBLISH. The numbered
/// payloads in arrival order, each with its `DUP` flag.
async fn receive_with_dup(
    tx: &HubTx,
    client: &str,
    rx: &mut crate::hub::OutboundRx,
) -> Vec<(usize, bool)> {
    let mut seen = Vec::new();
    while let Some(packet) = recv_packet(rx).await {
        if let Packet::Publish(p) = &packet {
            seen.push((
                String::from_utf8_lossy(&p.payload)
                    .parse::<usize>()
                    .unwrap(),
                p.dup,
            ));
            if let Some(pkid) = p.pkid {
                pub_ack(tx, client, pkid);
            }
        }
    }
    seen
}

/// Take `n` deliveries and acknowledge them; their numbers in arrival order.
async fn take_and_ack(
    tx: &HubTx,
    client: &str,
    rx: &mut crate::hub::OutboundRx,
    n: usize,
) -> Vec<usize> {
    let mut seen = Vec::new();
    while seen.len() < n {
        let packet = recv_packet(rx).await.expect("a delivery");
        if let Packet::Publish(p) = &packet {
            seen.push(
                String::from_utf8_lossy(&p.payload)
                    .parse::<usize>()
                    .unwrap(),
            );
            pub_ack(tx, client, p.pkid.expect("QoS 1"));
        }
    }
    seen
}

/// The core case: a subscriber with a window of one and a backlog of four is sent twenty
/// messages. Every one arrives, in order, once, as a first delivery, and nothing is
/// counted dropped. Before, sixteen of the twenty went through a four-entry backlog and
/// eleven were evicted at its bound, released and truncated.
#[tokio::test]
async fn a_persistent_subscriber_past_its_backlog_bound_reads_back_from_its_log() {
    let (tx, metrics) = read_back_hub(bound(4), Arc::new(MemorySessionStore::new()));
    let (mut rx, _) = attach_full(&tx, "slow", 1, false, u32::MAX, 1).await;
    subscribe_qos(&tx, "slow", "n/#", QoS::AtLeastOnce);
    warm_up(&tx, "slow", "n/x", &mut rx).await;

    for n in 0..20 {
        publish_numbered(&tx, "n/x", n, QoS::AtLeastOnce);
    }
    let seen = receive_with_dup(&tx, "slow", &mut rx).await;
    assert_eq!(
        seen,
        (0..20).map(|n| (n, false)).collect::<Vec<_>>(),
        "every message, in order, once, with DUP = 0"
    );
    assert_eq!(
        dropped_for(&metrics, "backlog-overflow"),
        0,
        "nothing was evicted at the bound: {}",
        metrics.render()
    );
    assert!(read_backs(&metrics) >= 1, "a read-back started");

    // All acknowledged and nothing left behind: a reconnect replays nothing.
    detach(&tx, "slow", 1);
    let (mut rx, _) = attach(&tx, "slow", 2, false).await;
    assert!(receive_with_dup(&tx, "slow", &mut rx).await.is_empty());
}

/// The byte bound reads back the same way. The clean-session test of this bound
/// (`the_backlog_byte_bound_sheds_acked_entries_and_counts_them`) still sheds b, c and d:
/// a clean session has nothing to read back from.
#[tokio::test]
async fn the_byte_bound_on_a_durable_session_reads_back_instead_of_shedding() {
    let (tx, metrics) = read_back_hub(
        SubscriberLimits {
            max_backlog_bytes: Some(4096),
            ..SubscriberLimits::default()
        },
        Arc::new(MemorySessionStore::new()),
    );
    let (mut rx, _) = attach_full(&tx, "slow", 1, false, u32::MAX, 1).await;
    subscribe_qos(&tx, "slow", "t/1", QoS::AtLeastOnce);
    publish_sized(&tx, "t/1", QoS::AtLeastOnce, 1024, b'W');
    let warm = recv_packet(&mut rx).await.expect("the warm-up delivery");
    pub_ack(&tx, "slow", pkid_of(&warm));

    for i in 0..8u8 {
        publish_sized(&tx, "t/1", QoS::AtLeastOnce, 1024, b'a' + i);
    }
    let mut delivered = Vec::new();
    while let Some(packet) = recv_packet(&mut rx).await {
        delivered.push(payload_of(&packet)[0]);
        pub_ack(&tx, "slow", pkid_of(&packet));
    }
    assert_eq!(delivered, b"abcdefgh".to_vec(), "every message, in order");
    assert_eq!(dropped_for(&metrics, "backlog-overflow"), 0);
}

/// A page is cut at the entry the backlog refuses, even when a smaller entry after it
/// would fit. Here three 1,200-byte entries fill a 4,096-byte backlog, the fourth does not
/// fit, and the 300-byte one after it would. Without the cut it went out ahead of the
/// fourth, and the cursor moved past the fourth, which the log then truncated.
#[tokio::test]
async fn a_smaller_entry_after_a_refused_one_waits_behind_it() {
    let (tx, metrics) = read_back_hub(
        SubscriberLimits {
            max_backlog_bytes: Some(4096),
            ..SubscriberLimits::default()
        },
        Arc::new(MemorySessionStore::new()),
    );
    let (mut rx, _) = attach_full(&tx, "slow", 1, false, u32::MAX, 1).await;
    subscribe_qos(&tx, "slow", "t/1", QoS::AtLeastOnce);
    publish_sized(&tx, "t/1", QoS::AtLeastOnce, 1200, b'W');
    let warm = recv_packet(&mut rx).await.expect("the warm-up delivery");
    pub_ack(&tx, "slow", pkid_of(&warm));

    // a goes out, b, c and d fill the backlog, and e starts the read-back. The page read
    // when the backlog has drained is e, f, g, h and z: e, f and g fill it again, h is
    // refused, and z would fit.
    for i in 0..8u8 {
        publish_sized(&tx, "t/1", QoS::AtLeastOnce, 1200, b'a' + i);
    }
    publish_sized(&tx, "t/1", QoS::AtLeastOnce, 300, b'z');
    until_read_backs(&metrics, 1).await;

    let mut delivered = Vec::new();
    while let Some(packet) = recv_packet(&mut rx).await {
        delivered.push(payload_of(&packet)[0]);
        pub_ack(&tx, "slow", pkid_of(&packet));
    }
    assert_eq!(delivered, b"abcdefghz".to_vec(), "every message, in order");
    assert_eq!(dropped_for(&metrics, "backlog-overflow"), 0);
}

/// A resume replay's page is wider than a small backlog. Each page is cut at the entry
/// the backlog refuses and the next starts there. Before, the attach's page went into the
/// backlog whole, evicted all but the newest four of its own entries, and the ceiling it
/// then raised let the log truncate them (a 0041-T18 loss).
#[tokio::test]
async fn a_replay_page_wider_than_the_backlog_bound_loses_nothing() {
    let (tx, metrics) = read_back_hub(bound(4), Arc::new(MemorySessionStore::new()));
    let (_rx, _) = attach(&tx, "p", 1, false).await;
    subscribe_qos(&tx, "p", "q/#", QoS::AtLeastOnce);
    detach(&tx, "p", 1);
    let queued = REPLAY_PAGE + 20;
    for n in 0..queued {
        publish_numbered(&tx, "q/x", n, QoS::AtLeastOnce);
    }

    let (mut rx, _) = attach_full(&tx, "p", 2, false, u32::MAX, 2).await;
    let seen = receive_numbered(&tx, "p", &mut rx).await;
    assert_eq!(
        seen,
        (0..queued).collect::<Vec<_>>(),
        "the whole queue, in order, once"
    );
    assert_eq!(dropped_for(&metrics, "backlog-overflow"), 0);
}

/// Live traffic published after a read-back has started waits behind it: it is written,
/// and the cursor reaches it in the log's order.
#[tokio::test]
async fn live_traffic_after_a_read_back_starts_waits_behind_it() {
    let (tx, _metrics) = read_back_hub(bound(4), Arc::new(MemorySessionStore::new()));
    let (mut rx, _) = attach_full(&tx, "s", 1, false, u32::MAX, 1).await;
    subscribe_qos(&tx, "s", "n/#", QoS::AtLeastOnce);
    warm_up(&tx, "s", "n/x", &mut rx).await;

    for n in 0..10 {
        publish_numbered(&tx, "n/x", n, QoS::AtLeastOnce);
    }
    let mut seen = take_and_ack(&tx, "s", &mut rx, 3).await;
    for n in 10..20 {
        publish_numbered(&tx, "n/x", n, QoS::AtLeastOnce);
    }
    seen.extend(receive_numbered(&tx, "s", &mut rx).await);
    assert_eq!(seen, (0..20).collect::<Vec<_>>(), "in order, once each");
}

/// A connection that ends while it reads back leaves nothing behind. Its next
/// connection gets the rest, and what was published meanwhile, and nothing it
/// acknowledged comes back.
#[tokio::test]
async fn a_connection_lost_while_reading_back_loses_nothing() {
    let (tx, _metrics) = read_back_hub(bound(4), Arc::new(MemorySessionStore::new()));
    let (mut rx, _) = attach_full(&tx, "m", 1, false, u32::MAX, 2).await;
    subscribe_qos(&tx, "m", "n/#", QoS::AtLeastOnce);
    warm_up(&tx, "m", "n/x", &mut rx).await;

    for n in 0..30 {
        publish_numbered(&tx, "n/x", n, QoS::AtLeastOnce);
    }
    let acked = take_and_ack(&tx, "m", &mut rx, 5).await;
    detach(&tx, "m", 1);
    for n in 30..35 {
        publish_numbered(&tx, "n/x", n, QoS::AtLeastOnce);
    }
    let (mut rx, _) = attach(&tx, "m", 2, false).await;
    let rest = receive_numbered(&tx, "m", &mut rx).await;

    let mut all: Vec<usize> = acked.iter().chain(rest.iter()).copied().collect();
    all.sort_unstable();
    all.dedup();
    assert_eq!(all, (0..35).collect::<Vec<_>>(), "nothing lost");
    assert!(
        rest.iter().all(|n| !acked.contains(n)),
        "nothing acknowledged comes back: acked {acked:?}, then {rest:?}"
    );
}

/// The refusal sets the truncation ceiling below the entry left in the log, in the same
/// dispatch, so nothing that raises the high-water meanwhile can truncate it: here a
/// write-elision fallback linked and acknowledged above it. A lower refusal lowers the
/// ceiling and the cursor; a higher one does not raise them.
#[tokio::test]
async fn a_read_back_caps_truncation_below_the_entry_left_in_the_log() {
    let (mut hub, _tx) = Hub::with_config(
        NodeId("hub-test".into()),
        Arc::new(MemorySessionStore::new()),
    );
    let (_watched, _meter, _) =
        settle_gate::attach_watched(&mut hub, "c", false, u32::MAX, 1, "t/#").await;
    let c = ClientId("c".into());

    hub.read_back_from(&c, 7);
    assert_eq!(hub.replays[&c].after, 6);
    assert_eq!(hub.replays[&c].qos0, Qos0Mode::Live);
    assert!(!hub.replays[&c].reading);
    let inf = hub.inflight.get_mut(&c).unwrap();
    assert_eq!(inf.replay_ceiling, Some(6));
    inf.track(9);
    inf.release(9);
    assert_eq!(
        inf.safe_ack(),
        6,
        "the entry left in the log is not settled"
    );

    // As while that cursor's page is applied.
    hub.replays.get_mut(&c).unwrap().reading = true;
    hub.read_back_from(&c, 5);
    assert_eq!(
        (hub.replays[&c].after, hub.inflight[&c].replay_ceiling),
        (4, Some(4))
    );
    hub.read_back_from(&c, 8);
    assert_eq!(
        (hub.replays[&c].after, hub.inflight[&c].replay_ceiling),
        (4, Some(4))
    );
}

/// A read-back reads pages sized to the window, not a resume replay's thousand: the free
/// in-flight quota, the backlog bound (and its byte bound at one envelope per entry), and
/// one more. With the defaults, or with read-back off, it is the thousand.
#[tokio::test]
async fn a_read_back_page_is_sized_to_the_window() {
    let (mut hub, _tx) = Hub::with_config(
        NodeId("hub-test".into()),
        Arc::new(MemorySessionStore::new()),
    );
    let (_watched, _meter, _) =
        settle_gate::attach_watched(&mut hub, "c", false, u32::MAX, 1, "t/#").await;
    let c = ClientId("c".into());
    hub.inflight.get_mut(&c).unwrap().receive_maximum = 2;

    assert_eq!(hub.page_limit(&c), REPLAY_PAGE, "read-back off");
    hub.set_backlog_read_back(true);
    assert_eq!(hub.page_limit(&c), REPLAY_PAGE, "the default bounds");
    hub.set_subscriber_limits(bound(4));
    assert_eq!(hub.page_limit(&c), 2 + 4 + 1);
    hub.set_subscriber_limits(SubscriberLimits {
        max_backlog_bytes: Some(16 * crate::backpressure::ENTRY_OVERHEAD),
        ..SubscriberLimits::default()
    });
    assert_eq!(hub.page_limit(&c), 2 + 16 + 1);
}

/// Past the store's own queue cap, the log drops its oldest (counted `queue-overflow`)
/// and the read-back reads past the gap. A refused entry is not owed, so one the cap
/// dropped does not hold truncation back for good: once everything delivered is
/// acknowledged, the log empties.
#[tokio::test]
async fn past_the_queue_cap_the_log_drops_its_oldest_and_the_read_back_reads_past_the_gap() {
    let store = Arc::new(MemorySessionStore::with_limits(QueueLimits {
        max_messages: 10,
        overflow: OverflowPolicy::DropOldest,
    }));
    let (tx, metrics) = read_back_hub(bound(2), store.clone());
    let (mut rx, _) = attach_full(&tx, "cap", 1, false, u32::MAX, 1).await;
    subscribe_qos(&tx, "cap", "n/#", QoS::AtLeastOnce);
    warm_up(&tx, "cap", "n/x", &mut rx).await;

    for n in 0..40 {
        publish_numbered(&tx, "n/x", n, QoS::AtLeastOnce);
    }
    let seen = receive_numbered(&tx, "cap", &mut rx).await;
    assert!(
        seen.windows(2).all(|w| w[0] < w[1]),
        "in order, none twice: {seen:?}"
    );
    assert_eq!(seen.last(), Some(&39), "the newest arrives");
    assert!(dropped_for(&metrics, "queue-overflow") > 0);
    assert_eq!(dropped_for(&metrics, "backlog-overflow"), 0);

    let client = ClientId("cap".into());
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let left = store.pending(&client, 0, 100).await.unwrap();
        if left.is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the log still holds {} entries after everything delivered was acknowledged",
            left.len()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A clean-start attach that takes over a session mid read-back ends the old cursor.
/// Left in place it carried the old connection's id: every stored delivery to the new
/// connection was held for a cursor that would never read again.
#[tokio::test]
async fn a_clean_start_takeover_ends_the_read_back_cursor() {
    let (tx, _metrics) = read_back_hub(bound(2), Arc::new(MemorySessionStore::new()));
    let (mut rx, _) = attach_full(&tx, "k", 1, false, u32::MAX, 1).await;
    subscribe_qos(&tx, "k", "n/#", QoS::AtLeastOnce);
    warm_up(&tx, "k", "n/x", &mut rx).await;
    for n in 0..6 {
        publish_numbered(&tx, "n/x", n, QoS::AtLeastOnce);
    }
    assert_eq!(
        take_and_ack(&tx, "k", &mut rx, 1).await,
        [0],
        "the read-back is under way"
    );

    let (mut rx2, present) = attach_full(&tx, "k", 2, true, u32::MAX, 10).await;
    assert!(!present, "a clean start");
    subscribe_qos(&tx, "k", "n/#", QoS::AtLeastOnce);
    publish_numbered(&tx, "n/x", 100, QoS::AtLeastOnce);
    assert_eq!(
        receive_numbered(&tx, "k", &mut rx2).await,
        [100],
        "the new session's delivery goes out"
    );
}

/// An attach that replaces a connection without its detach finds that connection's
/// backlog still in memory. Its entries are in the log, and the new connection's replay
/// reads them; kept as well, they went out twice, the second time without DUP. This
/// holds with read-back off too.
#[tokio::test]
async fn a_takeover_without_detach_does_not_send_the_old_backlog_twice() {
    let (tx, _metrics) = start_hub_with_limits(SubscriberLimits::default());
    let (mut rx, _) = attach_full(&tx, "t", 1, false, u32::MAX, 1).await;
    subscribe_qos(&tx, "t", "n/#", QoS::AtLeastOnce);
    warm_up(&tx, "t", "n/x", &mut rx).await;
    for n in 0..3 {
        publish_numbered(&tx, "n/x", n, QoS::AtLeastOnce);
    }
    let first = recv_packet(&mut rx).await.expect("0 is on the wire");
    assert_eq!(payload_of(&first), b"0");

    let (mut rx2, present) = attach_full(&tx, "t", 2, false, u32::MAX, 10).await;
    assert!(present);
    let seen = receive_with_dup(&tx, "t", &mut rx2).await;
    assert_eq!(
        seen,
        [(0, true), (1, false), (2, false)],
        "0 resumed with DUP, then 1 and 2, once each"
    );
}

/// A resume replay cut by the backlog bound sheds live `QoS` 0 until it ends: its unread
/// tail can hold `QoS` 0 written while the session was offline, which a live one must
/// not overtake, and writing more fills the log with what may be dropped.
#[tokio::test]
async fn a_resume_replay_cut_by_the_bound_sheds_live_qos0() {
    let (tx, metrics) = read_back_hub(bound(2), Arc::new(MemorySessionStore::new()));
    let (_rx, _) = attach(&tx, "z", 1, false).await;
    subscribe_qos(&tx, "z", "q/#", QoS::AtLeastOnce);
    subscribe_qos(&tx, "z", "z/#", QoS::AtMostOnce);
    detach(&tx, "z", 1);
    for n in 0..10 {
        publish_numbered(&tx, "q/x", n, QoS::AtLeastOnce);
    }

    let (mut rx, _) = attach_full(&tx, "z", 2, false, u32::MAX, 1).await;
    for n in 100..105 {
        publish_numbered(&tx, "z/x", n, QoS::AtMostOnce);
    }
    let seen = receive_numbered(&tx, "z", &mut rx).await;
    assert_eq!(
        seen,
        (0..10).collect::<Vec<_>>(),
        "the queue in order, and no live QoS 0"
    );
    assert_eq!(dropped_for(&metrics, "backlog-overflow"), 5);
}

/// While a read-back that a live delivery started is under way, live `QoS` 0 takes the
/// path it takes with no cursor: that read-back's unread tail holds no `QoS` 0, and a
/// `QoS` 0 may overtake `QoS` 1. It goes out, or, parked for order behind a backlog full
/// of messages the log holds, is shed rather than evict one. It is never written, so it
/// cannot push queued `QoS` 1 out of a capped log, as written `QoS` 0 (0041-T18's rule
/// for a resume replay) would.
#[tokio::test]
async fn qos0_during_a_read_back_is_not_written_and_never_evicts_queued_qos1() {
    let store = Arc::new(MemorySessionStore::with_limits(QueueLimits {
        max_messages: 10,
        overflow: OverflowPolicy::DropOldest,
    }));
    let (tx, metrics) = read_back_hub(bound(2), store);
    let (mut rx, _) = attach_full(&tx, "o", 1, false, u32::MAX, 1).await;
    subscribe_qos(&tx, "o", "t/1", QoS::AtLeastOnce);
    subscribe_qos(&tx, "o", "t/0", QoS::AtMostOnce);
    warm_up(&tx, "o", "t/1", &mut rx).await;
    for n in 0..5 {
        publish_numbered(&tx, "t/1", n, QoS::AtLeastOnce);
    }
    for n in 100..130 {
        publish_numbered(&tx, "t/0", n, QoS::AtMostOnce);
    }

    let mut qos1 = Vec::new();
    let mut qos0 = Vec::new();
    while let Some(packet) = recv_packet(&mut rx).await {
        if let Packet::Publish(p) = &packet {
            let n: usize = String::from_utf8_lossy(&p.payload).parse().unwrap();
            match p.pkid {
                Some(pkid) => {
                    qos1.push(n);
                    pub_ack(&tx, "o", pkid);
                }
                None => qos0.push(n),
            }
        }
    }
    assert_eq!(
        qos1,
        (0..5).collect::<Vec<_>>(),
        "every queued QoS 1, in order"
    );
    assert!(
        qos0.windows(2).all(|w| w[0] < w[1]),
        "QoS 0 in order: {qos0:?}"
    );
    assert_eq!(
        u64::try_from(qos0.len()).unwrap() + dropped_for(&metrics, "backlog-overflow"),
        30,
        "each QoS 0 went out live or was shed"
    );
    assert_eq!(
        dropped_for(&metrics, "queue-overflow"),
        0,
        "nothing pushed out of the log"
    );
}

/// A delivery the store refuses to queue (its cap, reject-newest) has no copy in the log.
/// While a read-back is under way it is not sent ahead of the unread tail, which would
/// put it before older messages on its topic; it is dropped and reported. Here the lane
/// is parked so the refusal lands with the quota free and the backlog empty, the one
/// moment it could have gone straight to the wire.
#[tokio::test]
async fn a_store_rejected_delivery_is_not_sent_ahead_of_the_unread_log() {
    let store = ParkingStore::new();
    let (tx, metrics) = read_back_hub(bound(1), store.clone());
    let (mut rx, _) = attach_full(&tx, "r", 1, false, u32::MAX, 1).await;
    subscribe_qos(&tx, "r", "n/#", QoS::AtLeastOnce);
    warm_up(&tx, "r", "n/x", &mut rx).await;
    // 0 on the wire, 1 in the backlog, 2 refused by it: a read-back from 2.
    for n in 0..3 {
        publish_numbered(&tx, "n/x", n, QoS::AtLeastOnce);
    }
    until_read_backs(&metrics, 1).await;
    let release = store.park("r");
    store.reject_next_enqueue("r", 1);
    publish_numbered(&tx, "n/x", 3, QoS::AtLeastOnce);
    // 0, then 1 from the backlog; the read-back's first page waits behind 3's append.
    let mut seen = take_and_ack(&tx, "r", &mut rx, 2).await;
    release.send(true).unwrap();
    seen.extend(receive_numbered(&tx, "r", &mut rx).await);
    assert_eq!(
        seen,
        [0, 1, 2],
        "the rejected delivery is not sent ahead of 2, which the log holds"
    );
}

/// Every PUBLISH until the stream goes quiet, acknowledging each `QoS` 1 one: the
/// payloads as text, in arrival order.
async fn receive_payloads(
    tx: &HubTx,
    client: &str,
    rx: &mut crate::hub::OutboundRx,
) -> Vec<String> {
    let mut seen = Vec::new();
    while let Some(packet) = recv_packet(rx).await {
        if let Packet::Publish(p) = &packet {
            seen.push(String::from_utf8_lossy(&p.payload).into_owned());
            if let Some(pkid) = p.pkid {
                pub_ack(tx, client, pkid);
            }
        }
    }
    seen
}

/// A `QoS` 1 Will on `n/will`, which the subscribers here match.
fn will_on_n() -> Message {
    Message {
        topic: "n/will".into(),
        payload: Bytes::from_static(b"will"),
        qos: QoS::AtLeastOnce,
        retain: false,
        app: mqtt_core::AppProperties::default(),
        expires_at: None,
    }
}

/// End `client`'s connection without a DISCONNECT while brownout refuses every durable
/// append, so its Will reaches a persistent subscriber with no copy in the log and no
/// publisher to refuse.
fn fire_will_under_brownout(tx: &HubTx, client: &str, conn_id: u64) {
    tx.send(HubCommand::SetBrownout {
        axis: BrownoutAxis::Disk,
        on: true,
    })
    .unwrap();
    tx.send(HubCommand::Detach {
        client: ClientId(client.into()),
        conn_id,
        graceful: false,
        session_expiry_override: None,
    })
    .unwrap();
    tx.send(HubCommand::SetBrownout {
        axis: BrownoutAxis::Disk,
        on: false,
    })
    .unwrap();
}

/// A message that has no copy in the log and nobody to refuse, here a Will under
/// brownout, is not sent ahead of a replay's unread tail, which would put it before
/// older messages. It is dropped; brownout has already counted the lost copy. The
/// backlog has room for it, so without that rule it went out between 4 and 5.
#[tokio::test]
async fn an_unanswerable_refusal_is_not_sent_ahead_of_the_unread_log() {
    let (tx, _metrics) = read_back_hub(bound(4), Arc::new(MemorySessionStore::new()));
    let (_rx, _) = attach(&tx, "p", 1, false).await;
    subscribe_qos(&tx, "p", "n/#", QoS::AtLeastOnce);
    detach(&tx, "p", 1);
    for n in 0..20 {
        publish_numbered(&tx, "n/x", n, QoS::AtLeastOnce);
    }
    let (_dev_rx, _) = attach_with_will(&tx, "dev", 2, true, will_on_n()).await;

    // A window of one and a backlog of four: the attach's page puts 0 on the wire and 1
    // to 4 in the backlog, and is cut at 5. Acknowledging 0 sends 1, which leaves the
    // backlog room for one more.
    let (mut rx, _) = attach_full(&tx, "p", 3, false, u32::MAX, 1).await;
    let mut seen = take_and_ack(&tx, "p", &mut rx, 1).await;
    let one = recv_packet(&mut rx).await.expect("1, from the backlog");
    seen.push(String::from_utf8_lossy(payload_of(&one)).parse().unwrap());
    fire_will_under_brownout(&tx, "dev", 2);
    pub_ack(&tx, "p", pkid_of(&one));

    let mut all: Vec<String> = seen.iter().map(ToString::to_string).collect();
    all.extend(receive_payloads(&tx, "p", &mut rx).await);
    assert_eq!(
        all,
        (0..20).map(|n| n.to_string()).collect::<Vec<_>>(),
        "the queue in order, and the Will not ahead of any of it"
    );
}

/// The same Will, submitted while earlier appends for the session were still in its
/// lane, rides the lane behind them as a passthrough. A read-back that starts in front
/// of it in the lane drops it when it comes out, rather than sending it ahead of the
/// unread tail or shedding it at the backlog bound.
#[tokio::test]
async fn an_unanswerable_refusal_queued_before_a_read_back_starts_is_not_sent_ahead_of_it() {
    let store = ParkingStore::new();
    let (tx, metrics) = read_back_hub(bound(2), store.clone());
    let (mut rx, _) = attach_full(&tx, "s", 1, false, u32::MAX, 1).await;
    subscribe_qos(&tx, "s", "n/#", QoS::AtLeastOnce);
    warm_up(&tx, "s", "n/x", &mut rx).await;
    let (_dev_rx, _) = attach_with_will(&tx, "dev", 2, true, will_on_n()).await;

    // 0 to 5 wait in the lane, and the Will behind them. Released, 0 goes out, 1 and 2
    // fill the backlog, 3 starts a read-back, and 4, 5 and the Will come out under it.
    let release = store.park("s");
    for n in 0..6 {
        publish_numbered(&tx, "n/x", n, QoS::AtLeastOnce);
    }
    fire_will_under_brownout(&tx, "dev", 2);
    release.send(true).unwrap();
    until_read_backs(&metrics, 1).await;

    assert_eq!(
        receive_payloads(&tx, "s", &mut rx).await,
        (0..6).map(|n| n.to_string()).collect::<Vec<_>>(),
        "the six in order, and the Will not ahead of any of them"
    );
    assert_eq!(
        dropped_for(&metrics, "backlog-overflow"),
        0,
        "the Will was not shed at the bound either: {}",
        metrics.render()
    );
}

/// A durable `QoS` 2 identity that matches nothing in the log holds a slot of the
/// in-flight quota from the attach. When the replay's first page is cut, every entry it
/// read lies above that identity, so it is an orphan, and it is retired there and then.
/// Left for the end of the replay, it held the only slot of a window of one, nothing
/// left the backlog, the replay never read another page, and nothing was delivered.
#[tokio::test]
async fn an_orphaned_qos2_identity_does_not_stall_a_cut_replay() {
    let store = Arc::new(MemorySessionStore::new());
    let (tx, _metrics) = read_back_hub(bound(4), store.clone());
    let client = ClientId("o".into());
    let (_rx, _) = attach(&tx, "o", 1, false).await;
    subscribe_qos(&tx, "o", "n/#", QoS::ExactlyOnce);
    detach(&tx, "o", 1);

    // An outbound `QoS` 2 record in its unreleased phase whose entry the log no longer
    // holds, as a restart can leave one.
    publish_numbered(&tx, "n/x", 9_999, QoS::ExactlyOnce);
    let deadline = Instant::now() + Duration::from_secs(5);
    let orphan = loop {
        if let Some(q) = store.pending(&client, 0, 1).await.unwrap().first() {
            break q.offset;
        }
        assert!(
            Instant::now() < deadline,
            "the first publish was never queued"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    store.record_outbound(&client, 4, orphan).await.unwrap();
    store.ack_durable(&client, orphan).await.unwrap();
    for n in 0..20 {
        publish_numbered(&tx, "n/x", n, QoS::AtLeastOnce);
    }

    // A window of one, which the orphan fills: the first page puts 0 to 3 in the backlog
    // and is cut at 4.
    let (mut rx, _) = attach_full(&tx, "o", 2, false, u32::MAX, 1).await;
    assert_eq!(
        receive_numbered(&tx, "o", &mut rx).await,
        (0..20).collect::<Vec<_>>(),
        "the whole queue, in order"
    );
    assert!(
        store.outbound(&client).await.unwrap().is_empty(),
        "the orphan was retired"
    );
}

/// The in-memory arm keeps read-back off: its queue is RAM that the backlog bound is
/// there to limit (ADR 0041 decision 2). A persistent session there still drops its
/// oldest at the bound.
#[tokio::test]
async fn with_read_back_off_a_persistent_session_still_drops_its_oldest() {
    let (tx, metrics) = start_hub_with_limits(bound(4));
    let (mut rx, _) = attach_full(&tx, "mem", 1, false, u32::MAX, 1).await;
    subscribe_qos(&tx, "mem", "n/#", QoS::AtLeastOnce);
    warm_up(&tx, "mem", "n/x", &mut rx).await;
    for n in 0..10 {
        publish_numbered(&tx, "n/x", n, QoS::AtLeastOnce);
    }
    let seen = receive_numbered(&tx, "mem", &mut rx).await;
    assert_eq!(
        seen,
        [0, 6, 7, 8, 9],
        "the four newest held messages survive"
    );
    assert_eq!(dropped_for(&metrics, "backlog-overflow"), 5);
    assert_eq!(read_backs(&metrics), 0);
}
