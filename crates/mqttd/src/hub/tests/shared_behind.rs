//! A `$share` member that cannot keep up passes its turn (ADR 0041, 0041-T22).
//!
//! The deal is a rotation, and before this it read nothing about how far behind a
//! member was. Since 0041-T19 a slow persistent member past its backlog bound keeps
//! what it is dealt in its log and reads it back as it catches up, so it kept its full
//! share: each new message waited in its queue while the group's other members could
//! be idle. A member is now behind ([`Hub::share_member_behind`]) while it is reading
//! its queue back from its log, while its backlog is at its bound, or while it holds
//! [`SHARE_BEHIND_UNACKED`] unacknowledged messages for a `QoS` ≥ 1 delivery. The deal
//! passes a behind member's turn to one that keeps up and leaves it with the member
//! when no other can, so the rotation goes on as before. Under prefer-local, falling
//! behind does not move a turn to another node. A target that also cannot take the
//! message at all gives it to any member that can, behind or not.
//!
//! A member whose backlog fills passes its turns before it ever starts a read-back, so
//! a test that needs a member reading back fills it while nobody else can take its
//! turns, and adds the others after.
//!
//! Each hub runs over the in-memory store with read-back on, as the durable and
//! data-directory arms do, with a backlog of two unless a test says otherwise, and is
//! driven without its actor: each command is dispatched and the hub brought to rest.

use super::settle_gate::quiesce;
use super::*;
use crate::hub::delivery::SHARE_BEHIND_UNACKED;
use mqtt_cluster::peer::{PROTO_MAX, REFUSAL_SHARED_LANE_FULL};

const GROUP_FILTER: &str = "$share/g/t";

/// One hub without its actor, as described above.
struct Solo {
    hub: Hub,
    metrics: Arc<mqtt_observability::metrics::Metrics>,
    conns: u64,
    /// Each session's current connection id, by client id.
    conn_ids: std::collections::HashMap<String, u64>,
    /// Peer control channels, kept open.
    ctl: Vec<mpsc::UnboundedReceiver<PeerMessage>>,
}

fn solo(prefer_local: bool) -> Solo {
    solo_with(prefer_local, 2)
}

fn solo_with(prefer_local: bool, max_backlog_messages: usize) -> Solo {
    let (mut hub, _) =
        Hub::with_config(NodeId("behind".into()), Arc::new(MemorySessionStore::new()));
    hub.set_write_elision_ms(0);
    hub.set_shared_prefer_local(prefer_local);
    hub.set_backlog_read_back(true);
    hub.set_subscriber_limits(SubscriberLimits {
        max_backlog_messages,
        ..SubscriberLimits::default()
    });
    let metrics = Arc::new(mqtt_observability::metrics::Metrics::new("behind"));
    hub.attach_metrics(metrics.clone());
    Solo {
        hub,
        metrics,
        conns: 0,
        conn_ids: std::collections::HashMap::new(),
        ctl: Vec::new(),
    }
}

/// The sequence number and packet id of each PUBLISH `rx` has been handed so far.
fn received(rx: &mut crate::hub::OutboundRx) -> Vec<(usize, Option<u16>)> {
    std::iter::from_fn(|| rx.try_recv().ok())
        .filter_map(|out| match out.into_packet() {
            Some(Packet::Publish(p)) => {
                Some((String::from_utf8_lossy(&p.payload).parse().unwrap(), p.pkid))
            }
            _ => None,
        })
        .collect()
}

fn numbers(got: &[(usize, Option<u16>)]) -> Vec<usize> {
    got.iter().map(|(n, _)| *n).collect()
}

impl Solo {
    /// Dispatch `cmd` and let the hub come to rest.
    async fn run(&mut self, cmd: HubCommand) {
        self.hub.dispatch(cmd).await;
        quiesce(&mut self.hub).await;
    }

    /// Connect `name` with `receive_maximum`; whether its session was present.
    async fn attach(
        &mut self,
        name: &str,
        clean_start: bool,
        receive_maximum: u16,
    ) -> (crate::hub::OutboundRx, bool) {
        self.conns += 1;
        let conn_id = self.conns;
        self.conn_ids.insert(name.into(), conn_id);
        let (out_tx, out_rx) = {
            let (t, r) = mpsc::unbounded_channel();
            (Outbound::new(t).0, r)
        };
        let (reply, wait) = oneshot::channel();
        self.run(HubCommand::Attach {
            client: ClientId(name.into()),
            admission: Box::new(admission(name)),
            conn_id,
            clean_start,
            session_expiry: if clean_start { 0 } else { u32::MAX },
            receive_maximum,
            will: None,
            outbound: out_tx,
            reply,
        })
        .await;
        let present = match wait.await {
            Ok(AttachOutcome::Present(p)) => p,
            other => panic!("fixture: {name} attached, got {other:?}"),
        };
        (out_rx, present)
    }

    /// A connected member of the group at `QoS` 1: persistent unless `clean`.
    async fn member(
        &mut self,
        name: &str,
        clean: bool,
        receive_maximum: u16,
    ) -> crate::hub::OutboundRx {
        let (rx, _) = self.attach(name, clean, receive_maximum).await;
        self.run(HubCommand::Subscribe {
            client: ClientId(name.into()),
            filters: vec![(GROUP_FILTER.into(), QoS::AtLeastOnce)],
            sub_id: None,
            no_local_filters: Vec::new(),
            rap_filters: Vec::new(),
            retain_handling: Vec::new(),
            reply: None,
        })
        .await;
        rx
    }

    /// `name`'s connection ends; its session stays.
    async fn disconnect(&mut self, name: &str) {
        let conn_id = self.conn_ids[name];
        self.run(HubCommand::Detach {
            client: ClientId(name.into()),
            conn_id,
            graceful: true,
            session_expiry_override: None,
        })
        .await;
    }

    async fn ack(&mut self, name: &str, pkid: u16) {
        self.run(HubCommand::PubAck {
            client: ClientId(name.into()),
            pkid,
            received: tokio::time::Instant::now(),
        })
        .await;
    }

    /// Publish `seq` on the group's topic at `qos`, the hub at rest after. A `QoS` 1
    /// publish is gated; whether it was acknowledged.
    async fn send(&mut self, seq: usize, qos: QoS) -> bool {
        let (done, mut outcome) = if qos == QoS::AtMostOnce {
            (None, None)
        } else {
            let (tx, rx) = oneshot::channel();
            (Some(tx), Some(rx))
        };
        self.run(HubCommand::Publish {
            topic: "t".into(),
            payload: Bytes::from(seq.to_string().into_bytes()),
            qos,
            retain: false,
            message_expiry: None,
            app: AppProperties::default(),
            done,
            v5: true,
            publisher: None,
            credit: None,
        })
        .await;
        outcome
            .as_mut()
            .is_none_or(|o| matches!(o.try_recv(), Ok(PublishOutcome::Accepted)))
    }

    /// Publish `seq` at `QoS` 1 with its number padded to `len` bytes; whether it was
    /// acknowledged.
    async fn send_padded(&mut self, seq: usize, len: usize) -> bool {
        let (tx, mut done) = oneshot::channel();
        self.run(HubCommand::Publish {
            topic: "t".into(),
            payload: Bytes::from(format!("{seq:0>len$}").into_bytes()),
            qos: QoS::AtLeastOnce,
            retain: false,
            message_expiry: None,
            app: AppProperties::default(),
            done: Some(tx),
            v5: true,
            publisher: None,
            credit: None,
        })
        .await;
        matches!(done.try_recv(), Ok(PublishOutcome::Accepted))
    }

    /// Publish `range` at `QoS` 1, asserting each one acknowledged.
    async fn send_all(&mut self, range: std::ops::Range<usize>) {
        for seq in range {
            assert!(
                self.send(seq, QoS::AtLeastOnce).await,
                "publish {seq} acked"
            );
        }
    }

    fn reading_back(&self, name: &str) -> bool {
        self.hub.replays.contains_key(&ClientId(name.into()))
    }

    /// Publish to the group from `from` until `name`, which acknowledges nothing, is
    /// reading back from its log: its window of one and backlog of two are full and a
    /// delivery it was dealt stayed in its log. The next sequence number.
    async fn until_reading_back(&mut self, name: &str, from: usize) -> usize {
        let mut seq = from;
        while !self.reading_back(name) {
            assert!(
                self.send(seq, QoS::AtLeastOnce).await,
                "publish {seq} acked"
            );
            seq += 1;
            assert!(seq < from + 40, "fixture: {name} never started a read-back");
        }
        seq
    }

    /// Acknowledge everything `name` is sent until it is sent nothing more; the
    /// numbers it was sent, in order.
    async fn catch_up(&mut self, name: &str, rx: &mut crate::hub::OutboundRx) -> Vec<usize> {
        let mut seen = Vec::new();
        loop {
            let got = received(rx);
            if got.is_empty() {
                return seen;
            }
            for (n, pkid) in got {
                seen.push(n);
                if let Some(pkid) = pkid {
                    self.ack(name, pkid).await;
                }
            }
        }
    }

    /// A linked peer at the newest protocol, home to `members` of the group.
    fn peer(&mut self, name: &str, members: &[&str]) -> mpsc::UnboundedReceiver<PeerMessage> {
        let node = NodeId(name.into());
        let (tx, rx) = mpsc::unbounded_channel();
        let (ctl, ctl_rx) = mpsc::unbounded_channel();
        self.hub
            .peer_connected(&node, 1, tx, ctl, None, PROTO_MAX, Arc::default());
        self.hub.peer_announced_interest(&node, Vec::new());
        self.hub.peer_announced_shared(
            &node,
            vec![RemoteSharedGroup {
                group: "g".into(),
                filter: "t".into(),
                members: members
                    .iter()
                    .map(|m| (ClientId((*m).into()), QoS::AtLeastOnce, true))
                    .collect(),
            }],
        );
        self.ctl.push(ctl_rx);
        rx
    }

    /// How many `$share` deliveries, answered or not, `link` carries.
    fn dealt_to_peer(link: &mut mpsc::UnboundedReceiver<PeerMessage>) -> usize {
        std::iter::from_fn(|| link.try_recv().ok())
            .filter(|f| {
                matches!(
                    f,
                    PeerMessage::SharedDeliver { .. } | PeerMessage::SharedDeliverAcked { .. }
                )
            })
            .count()
    }

    /// Unacknowledged messages `name` holds: in flight, and in its backlog.
    fn unacked(&self, name: &str) -> (usize, usize) {
        let inf = &self.hub.inflight[&ClientId(name.into())];
        (inf.pending.len(), inf.backlog.len())
    }

    /// Publish `seq` at `QoS` 1; each delivery dealt to `node`'s member is answered
    /// with `verdict`, as that node would. Whether the publish was acknowledged, and
    /// how many deliveries the peer was dealt.
    async fn publish_answered(
        &mut self,
        seq: usize,
        node: &str,
        link: &mut mpsc::UnboundedReceiver<PeerMessage>,
        verdict: ForwardVerdict,
    ) -> (bool, usize) {
        let (tx, mut done) = oneshot::channel();
        self.run(HubCommand::Publish {
            topic: "t".into(),
            payload: Bytes::from(seq.to_string().into_bytes()),
            qos: QoS::AtLeastOnce,
            retain: false,
            message_expiry: None,
            app: AppProperties::default(),
            done: Some(tx),
            v5: true,
            publisher: None,
            credit: None,
        })
        .await;
        let mut dealt = 0;
        while let Ok(frame) = link.try_recv() {
            if let PeerMessage::SharedDeliverAcked { seq, .. } = frame {
                self.hub
                    .forward_answered(&NodeId(node.into()), seq, verdict);
                quiesce(&mut self.hub).await;
                dealt += 1;
            }
        }
        (
            matches!(done.try_recv(), Ok(PublishOutcome::Accepted)),
            dealt,
        )
    }
}

/// The core case. A member with a window of one stops acknowledging, fills its
/// backlog, and starts reading back from its log; from then every publish, `QoS` 1 and
/// `QoS` 0, goes to the member that keeps up. Before, the rotation went on giving it
/// every other one, to wait in its log. Once it has caught up, losing nothing and in
/// order, it takes its turns again.
#[tokio::test]
async fn a_member_reading_back_its_log_passes_its_turns_to_one_that_can_send_now() {
    let mut s = solo(true);
    let mut slow = s.member("slow", false, 1).await;
    let next = s.until_reading_back("slow", 0).await;
    let mut fast = s.member("fast", false, u16::MAX).await;

    s.send_all(next..next + 10).await;
    assert_eq!(
        numbers(&received(&mut fast)),
        (next..next + 10).collect::<Vec<_>>(),
        "every QoS 1 publish went to the member that keeps up"
    );
    for seq in next + 10..next + 14 {
        assert!(s.send(seq, QoS::AtMostOnce).await);
    }
    assert_eq!(
        numbers(&received(&mut fast)),
        (next + 10..next + 14).collect::<Vec<_>>(),
        "and every QoS 0 one"
    );

    assert_eq!(
        s.catch_up("slow", &mut slow).await,
        (0..next).collect::<Vec<_>>(),
        "the slow member lost nothing, in order, and was dealt nothing after it started"
    );
    assert!(!s.reading_back("slow"), "its read-back ended");
    assert_eq!(dropped_for(&s.metrics, "backlog-overflow"), 0);

    s.send_all(next + 14..next + 18).await;
    assert!(
        !received(&mut slow).is_empty(),
        "caught up, it is dealt its turns again"
    );
}

/// With every member behind, nobody can take a message now, so the rotation goes on as
/// before: each member keeps its share in its log, and every message arrives, once and
/// in order.
#[tokio::test]
async fn when_every_member_is_behind_the_rotation_goes_on_and_loses_nothing() {
    let mut s = solo(true);
    let mut a = s.member("a", false, 1).await;
    let mut b = s.member("b", false, 1).await;
    let mut seq = 0;
    while !(s.reading_back("a") && s.reading_back("b")) {
        assert!(s.send(seq, QoS::AtLeastOnce).await);
        seq += 1;
        assert!(seq < 40, "fixture: both members started a read-back");
    }
    s.send_all(seq..seq + 10).await;

    let got_a = s.catch_up("a", &mut a).await;
    let got_b = s.catch_up("b", &mut b).await;
    for got in [&got_a, &got_b] {
        assert!(got.windows(2).all(|w| w[0] < w[1]), "in order: {got:?}");
        assert!(
            got.iter().any(|n| *n >= seq),
            "each took a share of the last ten: {got:?}"
        );
    }
    let mut all: Vec<usize> = got_a.iter().chain(&got_b).copied().collect();
    all.sort_unstable();
    assert_eq!(all, (0..seq + 10).collect::<Vec<_>>());
    assert_eq!(dropped_for(&s.metrics, "backlog-overflow"), 0);
}

/// A member with nothing to read back from (a clean session) is behind once it holds
/// [`SHARE_BEHIND_UNACKED`] unacknowledged messages, whatever its Receive Maximum. Below
/// that it is busy, not behind, and keeps its turns.
#[tokio::test]
async fn a_member_holding_a_thousand_unacknowledged_messages_passes_its_turns() {
    let mut s = solo(true);
    let mut slow = s.member("slow", true, u16::MAX).await;
    let mut fast = s.member("fast", true, u16::MAX).await;
    let total = 2 * SHARE_BEHIND_UNACKED + 10;
    for seq in 0..total {
        assert!(s.send(seq, QoS::AtLeastOnce).await);
        for (_, pkid) in received(&mut fast) {
            s.ack("fast", pkid.expect("QoS 1")).await;
        }
    }
    let to_slow = received(&mut slow);
    assert_eq!(
        to_slow.len(),
        SHARE_BEHIND_UNACKED,
        "the member that acknowledges nothing was dealt every other publish until it \
         held {SHARE_BEHIND_UNACKED}, and none after"
    );
    assert_eq!(
        numbers(&to_slow),
        (0..SHARE_BEHIND_UNACKED).map(|i| 2 * i).collect::<Vec<_>>(),
        "below the threshold the rotation was unchanged"
    );

    // A `QoS` 0 message does not wait behind the window, so the count does not make
    // the member behind for it.
    for seq in total..total + 4 {
        assert!(s.send(seq, QoS::AtMostOnce).await);
    }
    assert_eq!(
        received(&mut slow).len(),
        2,
        "it still takes its QoS 0 turns"
    );
}

/// The turn goes to a member that can take the message now, past every member that is
/// behind, not merely to the next one in the rotation.
#[tokio::test]
async fn a_behind_members_turn_skips_every_member_that_is_behind() {
    let mut s = solo(true);
    let mut a = s.member("a", false, 1).await;
    let mut b = s.member("b", false, 1).await;
    let mut seq = 0;
    while !(s.reading_back("a") && s.reading_back("b")) {
        assert!(s.send(seq, QoS::AtLeastOnce).await);
        seq += 1;
        assert!(seq < 60, "fixture: both slow members started a read-back");
    }
    let mut c = s.member("c", false, u16::MAX).await;
    s.send_all(seq..seq + 12).await;
    assert_eq!(
        numbers(&received(&mut c)),
        (seq..seq + 12).collect::<Vec<_>>(),
        "every publish went to the one member that keeps up"
    );
    for (name, rx) in [("a", &mut a), ("b", &mut b)] {
        assert!(s.catch_up(name, rx).await.iter().all(|n| *n < seq));
    }
}

/// A behind member is never traded for queueing at an offline one: with nobody else
/// online it keeps its turns, and the offline member is queued nothing.
#[tokio::test]
async fn a_behind_member_keeps_its_turns_when_the_other_member_is_offline() {
    let mut s = solo(true);
    let mut slow = s.member("slow", false, 1).await;
    let _ = s.member("away", false, u16::MAX).await;
    s.disconnect("away").await;
    let next = s.until_reading_back("slow", 0).await;
    s.send_all(next..next + 5).await;

    assert_eq!(
        s.catch_up("slow", &mut slow).await,
        (0..next + 5).collect::<Vec<_>>(),
        "every publish, in order"
    );
    let (mut away, present) = s.attach("away", false, u16::MAX).await;
    assert!(present);
    assert!(received(&mut away).is_empty(), "nothing was queued for it");
}

/// Under prefer-local, a member here that is behind keeps its turns rather than send
/// them to another node: it keeps the message, where a full lane would lose it.
#[tokio::test]
async fn under_prefer_local_a_behind_member_keeps_its_turns_rather_than_send_them_to_a_peer() {
    let mut s = solo(true);
    let mut slow = s.member("slow", false, 1).await;
    let mut link = s.peer("p", &["r"]);
    let next = s.until_reading_back("slow", 0).await;
    let mut to_peer = 0;
    for seq in next..next + 6 {
        let (acked, dealt) = s
            .publish_answered(seq, "p", &mut link, ForwardVerdict::Stored)
            .await;
        assert!(acked, "publish {seq}");
        to_peer += dealt;
    }
    assert_eq!(to_peer, 0, "nothing went to the other node");
    assert_eq!(
        s.catch_up("slow", &mut slow).await,
        (0..next + 6).collect::<Vec<_>>()
    );
}

/// Without prefer-local the other node's member is in the rotation anyway, and a
/// behind member here passes its turns to it.
#[tokio::test]
async fn without_prefer_local_a_behind_members_turns_go_to_a_member_on_another_node() {
    let mut s = solo(false);
    let mut slow = s.member("slow", false, 1).await;
    let seq = s.until_reading_back("slow", 0).await;
    let mut link = s.peer("p", &["r"]);
    let mut to_peer = 0;
    for seq in seq..seq + 6 {
        let (acked, dealt) = s
            .publish_answered(seq, "p", &mut link, ForwardVerdict::Stored)
            .await;
        assert!(acked, "publish {seq}");
        to_peer += dealt;
    }
    assert_eq!(to_peer, 6, "every turn went to the other node's member");
    assert!(s.catch_up("slow", &mut slow).await.iter().all(|n| *n < seq));
}

/// A delivery a peer refused for a full lane moves to the member here that keeps up,
/// not to the one that is behind.
#[tokio::test]
async fn a_delivery_a_peer_refused_moves_to_a_member_that_keeps_up_not_one_behind() {
    let mut s = solo(false);
    let mut slow = s.member("slow", false, 1).await;
    let seq = s.until_reading_back("slow", 0).await;
    let mut fast = s.member("fast", false, u16::MAX).await;
    let mut link = s.peer("p", &["r"]);
    let lane_full = ForwardVerdict::Refused {
        code: REFUSAL_SHARED_LANE_FULL,
    };

    let mut refused = 0;
    for seq in seq..seq + 20 {
        let (acked, dealt) = s.publish_answered(seq, "p", &mut link, lane_full).await;
        assert!(acked, "publish {seq}");
        refused += dealt;
    }
    assert!(
        refused >= 5,
        "fixture: the rotation reached the peer's member ({refused} times)"
    );
    assert_eq!(
        numbers(&received(&mut fast)),
        (seq..seq + 20).collect::<Vec<_>>(),
        "every one, refused or not, went to the member that keeps up"
    );
    assert!(s.catch_up("slow", &mut slow).await.iter().all(|n| *n < seq));
}

/// A member whose backlog is full is behind before it needs a read-back: a delivery now
/// would only be left in its log. It passes its turns from then, so with a member that
/// keeps up it never reads back at all, and loses nothing.
#[tokio::test]
async fn a_member_whose_backlog_fills_passes_its_turns_before_it_reads_back() {
    let mut s = solo(true);
    let mut slow = s.member("slow", false, 1).await;
    let mut fast = s.member("fast", false, u16::MAX).await;
    let mut to_fast = 0;
    for seq in 0..20 {
        assert!(s.send(seq, QoS::AtLeastOnce).await);
        for (_, pkid) in received(&mut fast) {
            to_fast += 1;
            s.ack("fast", pkid.expect("QoS 1")).await;
        }
    }
    assert_eq!(
        s.unacked("slow"),
        (1, 2),
        "its window of one and its backlog of two are full"
    );
    assert!(!s.reading_back("slow"), "it never had to read back");
    assert_eq!(to_fast, 17);
    assert_eq!(
        s.catch_up("slow", &mut slow).await,
        vec![0, 2, 4],
        "every other publish until its backlog was full, then none"
    );
    assert_eq!(dropped_for(&s.metrics, "backlog-overflow"), 0);
}

/// A clean member at its backlog bound is behind too: its next delivery would evict its
/// oldest. With the persistent member reading back, both are behind and the rotation
/// goes on as before — the persistent member keeps every other message in its log
/// rather than the clean one being handed them all to evict.
#[tokio::test]
async fn a_clean_member_at_its_backlog_bound_is_behind_and_the_rotation_goes_on() {
    let mut s = solo(true);
    let mut p = s.member("p", false, 1).await;
    let next = s.until_reading_back("p", 0).await;
    let _c = s.member("c", true, 1).await;
    s.send_all(next..next + 3).await;
    assert_eq!(
        s.unacked("c"),
        (1, 2),
        "fixture: the clean member took the turns until its backlog was full"
    );
    let evicted = dropped_for(&s.metrics, "backlog-overflow");

    s.send_all(next + 3..next + 13).await;
    let kept = s
        .catch_up("p", &mut p)
        .await
        .into_iter()
        .filter(|n| *n >= next)
        .collect::<Vec<_>>();
    assert_eq!(
        kept.len(),
        5,
        "the persistent member kept every other one in its log: {kept:?}"
    );
    assert_eq!(
        dropped_for(&s.metrics, "backlog-overflow") - evicted,
        5,
        "and the clean member lost the oldest of its own share, as before"
    );
}

/// The count of unacknowledged messages includes the backlog: a member with a small
/// Receive Maximum reaches [`SHARE_BEHIND_UNACKED`] with most of them waiting there,
/// under the default backlog bound, and passes its turns from then.
#[tokio::test]
async fn a_member_with_a_small_window_is_behind_once_its_backlog_makes_up_the_thousand() {
    let mut s = solo_with(true, crate::backpressure::DEFAULT_MAX_BACKLOG_MESSAGES);
    let mut slow = s.member("slow", true, 10).await;
    let mut fast = s.member("fast", true, u16::MAX).await;
    let total = 2 * SHARE_BEHIND_UNACKED + 10;
    let mut to_fast = 0;
    for seq in 0..total {
        assert!(s.send(seq, QoS::AtLeastOnce).await);
        for (_, pkid) in received(&mut fast) {
            to_fast += 1;
            s.ack("fast", pkid.expect("QoS 1")).await;
        }
    }
    assert_eq!(
        s.unacked("slow"),
        (10, SHARE_BEHIND_UNACKED - 10),
        "ten in flight and the rest in its backlog, and no more"
    );
    assert_eq!(to_fast, total - SHARE_BEHIND_UNACKED);
    assert_eq!(received(&mut slow).len(), 10, "only its window was sent");
}

/// The same after a peer refuses: a delivery the peer refused for a full lane stays with
/// the behind member here, never queued at the offline one.
#[tokio::test]
async fn a_refused_delivery_stays_with_a_behind_member_rather_than_queue_at_an_offline_one() {
    let mut s = solo(false);
    let mut slow = s.member("slow", false, 1).await;
    let next = s.until_reading_back("slow", 0).await;
    let _ = s.member("away", false, u16::MAX).await;
    s.disconnect("away").await;
    let mut link = s.peer("p", &["r"]);
    let lane_full = ForwardVerdict::Refused {
        code: REFUSAL_SHARED_LANE_FULL,
    };
    let mut refused = 0;
    for seq in next..next + 6 {
        let (acked, dealt) = s.publish_answered(seq, "p", &mut link, lane_full).await;
        assert!(acked, "publish {seq}");
        refused += dealt;
    }
    assert_eq!(
        refused, 6,
        "fixture: each publish went to the peer's member first"
    );
    assert_eq!(
        s.catch_up("slow", &mut slow).await,
        (0..next + 6).collect::<Vec<_>>(),
        "each refused delivery moved to the behind member, in order"
    );
    let (mut away, present) = s.attach("away", false, u16::MAX).await;
    assert!(present);
    assert!(received(&mut away).is_empty(), "nothing was queued for it");
}

/// Under prefer-local, re-selection keeps a turn on this node as the first deal does: a
/// delivery dealt to another node while nobody here was online, and refused there for a
/// full lane after a member here came back behind, goes to that member, not to a third
/// node.
#[tokio::test]
async fn under_prefer_local_a_refused_delivery_goes_to_a_behind_member_here_not_another_node() {
    let mut s = solo(true);
    let first_connection = s.member("slow", false, 1).await;
    let next = s.until_reading_back("slow", 0).await;
    s.disconnect("slow").await;
    drop(first_connection);
    let mut links = [("p", s.peer("p", &["r1"])), ("q", s.peer("q", &["r2"]))];

    let (tx, mut done) = oneshot::channel();
    s.run(HubCommand::Publish {
        topic: "t".into(),
        payload: Bytes::from(next.to_string().into_bytes()),
        qos: QoS::AtLeastOnce,
        retain: false,
        message_expiry: None,
        app: AppProperties::default(),
        done: Some(tx),
        v5: true,
        publisher: None,
        credit: None,
    })
    .await;
    let mut dealt = Vec::new();
    for (i, (_, link)) in links.iter_mut().enumerate() {
        while let Ok(frame) = link.try_recv() {
            if let PeerMessage::SharedDeliverAcked { seq, .. } = frame {
                dealt.push((i, seq));
            }
        }
    }
    let [(first, fseq)] = dealt[..] else {
        panic!("fixture: one other node's member was dealt it, got {dealt:?}");
    };

    let (mut slow, present) = s.attach("slow", false, 1).await;
    assert!(present);
    assert!(s.reading_back("slow"), "fixture: its resume replay was cut");
    s.hub.forward_answered(
        &NodeId(links[first].0.into()),
        fseq,
        ForwardVerdict::Refused {
            code: REFUSAL_SHARED_LANE_FULL,
        },
    );
    quiesce(&mut s.hub).await;

    assert_eq!(
        Solo::dealt_to_peer(&mut links[1 - first].1),
        0,
        "nothing went to the third node"
    );
    assert!(matches!(done.try_recv(), Ok(PublishOutcome::Accepted)));
    assert_eq!(
        s.catch_up("slow", &mut slow).await,
        (0..=next).collect::<Vec<_>>(),
        "the refused delivery went to the member here, after its queue"
    );
}

/// A behind member whose outbound queue has no room for a `QoS` 0 delivery would shed
/// it, so even under prefer-local the delivery goes to a member that can take it, on
/// another node if need be (#482): falling behind keeps a turn on this node only when
/// keeping it loses nothing.
#[tokio::test]
async fn a_behind_member_that_would_shed_a_qos0_delivery_passes_it_to_another_node() {
    let mut s = solo(true);
    let _slow = s.member("slow", false, 1).await;
    let next = s.until_reading_back("slow", 0).await;
    let mut link = s.peer("p", &["r"]);
    s.hub.set_subscriber_limits(SubscriberLimits {
        max_backlog_messages: 2,
        max_outbound_bytes: Some(1),
        ..SubscriberLimits::default()
    });
    for seq in next..next + 4 {
        assert!(s.send(seq, QoS::AtMostOnce).await);
    }
    assert_eq!(
        Solo::dealt_to_peer(&mut link),
        4,
        "every QoS 0 publish went to the other node's member"
    );
    assert_eq!(dropped_for(&s.metrics, "outbound-full"), 0, "none was shed");
}

/// With a fractional `MQTTD_SHARED_LOCAL_BIAS`, a behind member here keeps the turns the
/// bias gives this node and passes the others to the other node's member, so over a
/// thousand messages the other node is dealt exactly its share: passing a turn moves
/// the bias phase by one message, as every other deal does.
#[tokio::test]
async fn with_a_fractional_bias_a_behind_member_passes_exactly_the_other_nodes_share() {
    let mut s = solo(true);
    s.hub.set_shared_local_bias_permille(500);
    let mut slow = s.member("slow", false, 1).await;
    let next = s.until_reading_back("slow", 0).await;
    let mut link = s.peer("p", &["r"]);
    let mut to_peer = 0;
    for seq in next..next + 1000 {
        let (acked, dealt) = s
            .publish_answered(seq, "p", &mut link, ForwardVerdict::Stored)
            .await;
        assert!(acked, "publish {seq}");
        to_peer += dealt;
    }
    assert_eq!(to_peer, 500, "half went to the other node");
    let kept = s
        .catch_up("slow", &mut slow)
        .await
        .into_iter()
        .filter(|n| *n >= next)
        .count();
    assert_eq!(kept, 500, "and half stayed with the behind member here");
}

/// When members that cannot take turns sit apart in the rotation, the members that can
/// share their turns evenly: the deal walks the rotation from the member whose turn it
/// is. Choosing by rank among the members with room stored a cursor the deal reads by
/// position, and here gave one member every message from then on and the other none.
#[tokio::test]
async fn members_that_keep_up_share_the_turns_of_members_behind_evenly() {
    let mut s = solo(true);
    let _m0 = s.member("m0", false, 1).await;
    let mut m1 = s.member("m1", false, u16::MAX).await;
    let mut m2 = s.member("m2", false, u16::MAX).await;
    let _m3 = s.member("m3", false, 1).await;
    let mut counts = [0usize; 2];
    for seq in 0..60 {
        assert!(s.send(seq, QoS::AtLeastOnce).await);
        for (i, (name, rx)) in [("m1", &mut m1), ("m2", &mut m2)].into_iter().enumerate() {
            for (_, pkid) in received(rx) {
                counts[i] += 1;
                s.ack(name, pkid.expect("QoS 1")).await;
            }
        }
    }
    for name in ["m0", "m3"] {
        assert_eq!(
            s.unacked(name),
            (1, 2),
            "fixture: {name} took three turns, then its backlog was full"
        );
    }
    assert_eq!(counts, [27, 27], "the other two took the rest in turn");
}

/// Under a brownout a publish that owes an append is refused before anything is done for
/// it. Whether it owes one is read from the deal before it is made, and that read
/// passes turns exactly as the deal does: a turn of a clean member that is behind goes
/// to a persistent member, so the publish is refused at once — not after it has reached
/// the topic's other subscribers.
#[tokio::test]
async fn under_brownout_a_turn_passed_to_a_member_owed_an_append_is_refused_before_any_delivery() {
    let mut s = solo(true);
    let _clean = s.member("clean", true, 1).await;
    s.send_all(0..3).await;
    assert_eq!(
        s.unacked("clean"),
        (1, 2),
        "fixture: its backlog is full, so it is behind"
    );
    let mut persistent = s.member("persistent", false, u16::MAX).await;
    let mut watcher = s.attach("watcher", true, u16::MAX).await.0;
    s.run(HubCommand::Subscribe {
        client: ClientId("watcher".into()),
        filters: vec![("t".into(), QoS::AtLeastOnce)],
        sub_id: None,
        no_local_filters: Vec::new(),
        rap_filters: Vec::new(),
        retain_handling: Vec::new(),
        reply: None,
    })
    .await;
    s.run(HubCommand::SetBrownout {
        axis: BrownoutAxis::Disk,
        on: true,
    })
    .await;

    let (tx, mut done) = oneshot::channel();
    s.run(HubCommand::Publish {
        topic: "t".into(),
        payload: Bytes::from_static(b"3"),
        qos: QoS::AtLeastOnce,
        retain: false,
        message_expiry: None,
        app: AppProperties::default(),
        done: Some(tx),
        v5: true,
        publisher: None,
        credit: None,
    })
    .await;
    assert!(
        matches!(done.try_recv(), Ok(PublishOutcome::Refused(_))),
        "refused"
    );
    assert!(received(&mut watcher).is_empty(), "before reaching anyone");
    assert!(received(&mut persistent).is_empty());
}

/// A member reading back is behind even while its backlog has room for a small message:
/// its read-back waits on an entry too large for the room left, and a delivery now would
/// wait in its log behind that entry.
#[tokio::test]
async fn a_member_reading_back_is_behind_though_its_backlog_has_room_for_a_small_message() {
    let mut s = solo(true);
    let limits = SubscriberLimits {
        max_backlog_messages: crate::backpressure::DEFAULT_MAX_BACKLOG_MESSAGES,
        max_backlog_bytes: Some(4096),
        ..SubscriberLimits::default()
    };
    s.hub.set_subscriber_limits(limits);
    let mut slow = s.member("slow", false, 1).await;
    for seq in 0..3 {
        assert!(s.send_padded(seq, 3000).await, "publish {seq} acked");
    }
    assert!(
        s.reading_back("slow"),
        "fixture: the third did not fit its backlog"
    );
    assert!(
        !s.hub.inflight[&ClientId("slow".into())]
            .backlog
            .at_bound(&limits),
        "fixture: though a small message would"
    );
    let mut fast = s.member("fast", false, u16::MAX).await;
    s.send_all(3..9).await;
    assert_eq!(
        numbers(&received(&mut fast)),
        (3..9).collect::<Vec<_>>(),
        "every publish went to the member that keeps up"
    );
    assert_eq!(s.catch_up("slow", &mut slow).await, vec![0, 1, 2]);
}
