//! A `$share` member whose append lane is full passes its turn on (issue #1219).
//!
//! A durable session's appends run in its own lane, at most
//! [`LANE_QUEUE_CAP`](crate::hub::LANE_QUEUE_CAP) jobs deep. While a node joins, the
//! sessions whose groups move to it stall in their appends — no quorum, or no longer
//! the owner — until they are re-homed, and their lanes fill. Every further delivery
//! the deal gave such a member was rejected at submit, counted
//! `publish_dropped{reason="append-backlog-full"}`, and failed its publish closed,
//! though its group had members with room: 5,918 in one burst on four brokers in the
//! 8 → 12 join of run `h3-20261106T194402Z`. The deal now checks the member's lane
//! before anything is enqueued, as it checked a `QoS` 0 member's outbound queue
//! (#482), and only a group with no member that can take the message fails it.
//!
//! A parked store call stands in for the stalled append: the member's lane worker
//! holds one job in it and the lane fills behind it, with nothing timed.
//!
//! That check reads the dealing node's own lanes. A member on a peer is dealt to
//! without it, and its node rejected the delivery the same way. Since peer protocol
//! 15 the member's node refuses instead, before doing anything for the delivery
//! ([`REFUSAL_SHARED_LANE_FULL`]), and the dealing node moves it to another member:
//! the second half of this file.

use super::settle_gate::quiesce;
use super::*;
use crate::hub::{DurableOutcome, LANE_QUEUE_CAP};
use mqtt_cluster::peer::{
    PROTO_MAX, PROTO_SHARED_LANE_FULL, REFUSAL_SHARED_LANE_FULL, REFUSAL_SHARED_MEMBER_GONE,
};

const GROUP_FILTER: &str = "$share/g/t";

/// A hub over `store`, writing every durable delivery (no elision window, so each one
/// takes a lane job), with `$share` locality as given and its metrics kept.
fn start(
    store: &Arc<ParkingStore>,
    prefer_local: bool,
) -> (HubTx, Arc<mqtt_observability::metrics::Metrics>) {
    let (mut hub, tx) = Hub::with_config(NodeId("lanes".into()), store.clone());
    hub.set_write_elision_ms(0);
    hub.set_shared_prefer_local(prefer_local);
    let metrics = Arc::new(mqtt_observability::metrics::Metrics::new("lanes"));
    hub.attach_metrics(metrics.clone());
    tokio::spawn(hub.run());
    (tx, metrics)
}

/// A persistent, connected member of the test's group at `QoS` 1.
async fn member(tx: &HubTx, name: &str) -> crate::hub::OutboundRx {
    let (rx, _) = attach(tx, name, 1, false).await;
    subscribe_qos(tx, name, GROUP_FILTER, QoS::AtLeastOnce);
    rx
}

fn payload(seq: usize) -> String {
    format!("m{seq:05}")
}

/// Publish `seq` to the group's topic at `qos`; a `QoS` ≥ 1 publish is gated and its
/// outcome returned.
fn publish(tx: &HubTx, seq: usize, qos: QoS) -> Option<oneshot::Receiver<PublishOutcome>> {
    let (done, outcome) = if qos == QoS::AtMostOnce {
        (None, None)
    } else {
        let (tx, rx) = oneshot::channel();
        (Some(tx), Some(rx))
    };
    tx.send(HubCommand::Publish {
        topic: "t".into(),
        payload: Bytes::from(payload(seq).into_bytes()),
        qos,
        retain: false,
        message_expiry: None,
        app: AppProperties::default(),
        done,
        v5: true,
        publisher: None,
        credit: None,
    })
    .unwrap();
    outcome
}

/// Publish `range` at `QoS` 1 and return each publish's outcome, in order.
fn publish_qos1(
    tx: &HubTx,
    range: std::ops::Range<usize>,
) -> Vec<oneshot::Receiver<PublishOutcome>> {
    range
        .map(|seq| publish(tx, seq, QoS::AtLeastOnce).expect("gated"))
        .collect()
}

/// Every outcome, awaited: `Some` with the answer, `None` for a publish whose ack was
/// withheld (its sender dropped unanswered).
async fn outcomes(dones: Vec<oneshot::Receiver<PublishOutcome>>) -> Vec<Option<PublishOutcome>> {
    let mut out = Vec::with_capacity(dones.len());
    for done in dones {
        out.push(
            timeout(Duration::from_secs(5), done)
                .await
                .expect("every publish is answered or withheld")
                .ok(),
        );
    }
    out
}

/// The payloads `rx` has been handed so far, in order.
fn received(rx: &mut crate::hub::OutboundRx) -> Vec<String> {
    std::iter::from_fn(|| rx.try_recv().ok())
        .filter_map(|out| match out.into_packet() {
            Some(Packet::Publish(p)) => Some(String::from_utf8(p.payload.to_vec()).unwrap()),
            _ => None,
        })
        .collect()
}

/// The issue's shape: one member's appends stall, its lane fills, and the publishes
/// keep coming. Its turns pass to the member with room once its lane is full, so no
/// delivery is rejected and every publish is acknowledged — the stalled member's own
/// once its appends land, in order.
#[tokio::test]
async fn a_share_member_whose_append_lane_is_full_passes_its_turn_to_one_with_room() {
    let store = ParkingStore::new();
    let release = store.park("stuck");
    let (tx, metrics) = start(&store, true);
    let mut stuck = member(&tx, "stuck").await;
    let mut free = member(&tx, "free").await;

    // Half the turns are the stalled member's: more than its lane holds.
    let total = 2 * LANE_QUEUE_CAP + 100;
    let dones = publish_qos1(&tx, 0..total);
    ping(&tx).await;
    assert_eq!(
        dropped_for(&metrics, "append-backlog-full"),
        0,
        "no delivery was dealt to the full lane"
    );

    release.send(true).unwrap();
    for (seq, outcome) in outcomes(dones).await.into_iter().enumerate() {
        assert!(
            matches!(outcome, Some(PublishOutcome::Accepted)),
            "publish {seq} is acknowledged, not failed closed: {outcome:?}"
        );
    }
    ping(&tx).await;
    let to_stuck = received(&mut stuck);
    let to_free = received(&mut free);
    // Its lane's worker holds one job in the parked store call: the lane took its
    // cap of jobs behind it, or the cap alone if the worker had not run yet.
    assert!(
        [LANE_QUEUE_CAP, LANE_QUEUE_CAP + 1].contains(&to_stuck.len()),
        "the stalled member took its turns until its lane was full: {}",
        to_stuck.len()
    );
    let mut ordered = to_stuck.clone();
    ordered.sort();
    assert_eq!(to_stuck, ordered, "its lane kept publish order");
    let mut all: Vec<String> = to_stuck.into_iter().chain(to_free).collect();
    all.sort();
    assert_eq!(
        all,
        (0..total).map(payload).collect::<Vec<_>>(),
        "every message reached exactly one member"
    );
    assert_eq!(dropped_for(&metrics, "append-backlog-full"), 0);
}

/// With no member that can take it, a publish still fails closed, as before: the full
/// lane rejects the delivery, the rejection is counted, and the publisher's ack is
/// withheld so it sends again. Never acknowledged, and nothing else lost.
#[tokio::test]
async fn a_share_group_whose_every_member_lane_is_full_still_fails_the_publish_closed() {
    let store = ParkingStore::new();
    let release_a = store.park("a");
    let release_b = store.park("b");
    let (tx, metrics) = start(&store, true);
    let mut a = member(&tx, "a").await;
    let mut b = member(&tx, "b").await;

    let total = 2 * (LANE_QUEUE_CAP + 1) + 40;
    let dones = publish_qos1(&tx, 0..total);
    ping(&tx).await;
    let rejected = dropped_for(&metrics, "append-backlog-full");
    assert!(
        rejected > 0,
        "both lanes full: the overflow is rejected, and counted"
    );

    release_a.send(true).unwrap();
    release_b.send(true).unwrap();
    let outcomes = outcomes(dones).await;
    let accepted = outcomes
        .iter()
        .filter(|o| matches!(o, Some(PublishOutcome::Accepted)))
        .count();
    let withheld = outcomes.iter().filter(|o| o.is_none()).count();
    assert_eq!(accepted + withheld, total, "nothing refused: {outcomes:?}");
    assert_eq!(
        u64::try_from(withheld).unwrap(),
        rejected,
        "each rejected delivery withheld its publish's ack"
    );
    ping(&tx).await;
    assert_eq!(
        received(&mut a).len() + received(&mut b).len(),
        accepted,
        "exactly the acknowledged publishes were delivered"
    );
}

/// A `QoS` 0 delivery to a member with appends in flight rides its lane, to keep the
/// member's order, and a full lane sheds it. Its turn passes on as a durable one does.
#[tokio::test]
async fn a_qos0_share_delivery_passes_over_a_member_whose_append_lane_is_full() {
    let store = ParkingStore::new();
    let release = store.park("stuck");
    let (tx, metrics) = start(&store, true);
    let mut stuck = member(&tx, "stuck").await;
    let mut free = member(&tx, "free").await;

    // Fill the stalled member's lane with its durable turns.
    let durable = 2 * LANE_QUEUE_CAP + 20;
    let dones = publish_qos1(&tx, 0..durable);
    ping(&tx).await;
    let at_most_once = durable..durable + 40;
    for seq in at_most_once.clone() {
        assert!(publish(&tx, seq, QoS::AtMostOnce).is_none());
    }
    ping(&tx).await;
    assert_eq!(dropped_for(&metrics, "append-backlog-full"), 0);
    let qos0: Vec<String> = at_most_once.map(payload).collect();
    let to_free = received(&mut free);
    assert_eq!(
        to_free
            .iter()
            .filter(|p| qos0.contains(p))
            .cloned()
            .collect::<Vec<_>>(),
        qos0,
        "every QoS 0 message went to the member with room, in order"
    );

    release.send(true).unwrap();
    assert!(outcomes(dones)
        .await
        .iter()
        .all(|o| matches!(o, Some(PublishOutcome::Accepted))));
    ping(&tx).await;
    assert!(
        received(&mut stuck).iter().all(|p| !qos0.contains(p)),
        "nothing at QoS 0 was queued behind the stalled appends"
    );
}

/// A `$share` delivery a peer refuses is placed again with another member (0041-T12).
/// The re-selection passes over a member here whose lane is full, as a first placement
/// does, instead of handing it a delivery the lane rejects — which withheld a publish
/// the group's other member could take.
#[tokio::test]
async fn a_share_delivery_a_peer_refused_is_not_moved_onto_a_member_whose_lane_is_full() {
    a_delivery_a_peer_refuses_goes_to_the_member_here_with_room(
        PublishRefusal::Brownout.wire_code(),
    )
    .await;
}

/// The same when the peer refuses because ITS member's lane is full (issue #1219):
/// the delivery moves to the member here with room, never onto the one here whose
/// lane is full too, and the publish is acknowledged with nothing counted lost.
#[tokio::test]
async fn a_peer_refusing_for_a_full_lane_moves_the_delivery_to_the_member_here_with_room() {
    a_delivery_a_peer_refuses_goes_to_the_member_here_with_room(REFUSAL_SHARED_LANE_FULL).await;
}

/// Two members here, one stalled with a full lane and one with room, and a third on
/// a peer that refuses every delivery dealt to it with `code`.
async fn a_delivery_a_peer_refuses_goes_to_the_member_here_with_room(code: u16) {
    let store = ParkingStore::new();
    let release = store.park("stuck");
    // Global rotation, so the deal reaches the peer's member as well as this node's.
    let (tx, metrics) = start(&store, false);
    let mut stuck = member(&tx, "stuck").await;
    let mut free = member(&tx, "free").await;

    // Fill the stalled member's lane before the peer is linked.
    let fill = 2 * LANE_QUEUE_CAP + 20;
    let fill_dones = publish_qos1(&tx, 0..fill);
    ping(&tx).await;

    let mut peer = connect_peer(&tx, "p", 1);
    remote_shared_interest_qos(&tx, "p", "g", "t", &[("r", QoS::AtLeastOnce)]);
    ping(&tx).await;
    let mut refused = 0;
    let mut dones = Vec::new();
    for seq in fill..fill + 30 {
        dones.push(publish(&tx, seq, QoS::AtLeastOnce).expect("gated"));
        ping(&tx).await;
        while let Ok(frame) = peer.try_recv() {
            if let PeerMessage::SharedDeliverAcked { seq, .. } = frame {
                tx.send(HubCommand::RemotePublishVerdict {
                    node: NodeId("p".into()),
                    seq,
                    verdict: ForwardVerdict::Refused { code },
                })
                .unwrap();
                refused += 1;
            }
        }
        ping(&tx).await;
    }
    assert!(
        refused >= 4,
        "fixture: the rotation reached the peer's member ({refused} times)"
    );
    for (i, outcome) in outcomes(dones).await.into_iter().enumerate() {
        assert!(
            matches!(outcome, Some(PublishOutcome::Accepted)),
            "publish {} placed again with the member that has room: {outcome:?}",
            fill + i
        );
    }
    assert_eq!(dropped_for(&metrics, "append-backlog-full"), 0);

    release.send(true).unwrap();
    assert!(outcomes(fill_dones)
        .await
        .iter()
        .all(|o| matches!(o, Some(PublishOutcome::Accepted))));
    ping(&tx).await;
    let late: Vec<String> = (fill..fill + 30).map(payload).collect();
    assert!(
        received(&mut stuck).iter().all(|p| !late.contains(p)),
        "nothing published after its lane filled was given to the stalled member"
    );
    assert_eq!(
        received(&mut free)
            .iter()
            .filter(|p| late.contains(p))
            .count(),
        late.len(),
        "the member with room took every later publish, refused ones included"
    );
}

// ---- a member on a peer: its node refuses, the dealing node moves the delivery ----

/// A `QoS` 1 `$share` delivery `node` dealt to `member` here, as its link delivers it.
fn dealt_by_peer(node: &str, seq: u64, member: &str, payload: &'static str) -> HubCommand {
    HubCommand::RemoteSharedDeliverAcked {
        node: NodeId(node.into()),
        seq,
        client: ClientId(member.into()),
        topic: "t".into(),
        payload: Bytes::from_static(payload.as_bytes()),
        qos: QoS::AtLeastOnce,
        message_expiry: None,
        app: AppProperties::default(),
    }
}

/// The member's node. A peer dealt a delivery to a member here whose lane is full.
/// Submitting it would be rejected, counted as a loss and answered `Failed`, and the
/// peer would withhold its publisher's ack. Nothing has been done for the delivery
/// yet, so the peer is told that instead, and a repeat is told the same: nothing is
/// counted here, because nothing is lost unless the peer finds no other member. A
/// member with room still takes what a peer deals it.
///
/// MIXED VERSIONS. Only a peer that moves the delivery on the refusal is sent it: a
/// link that negotiated 15. v1.3.0 speaks 14 and would withhold on a code it does not
/// know, with the loss counted on neither node; it gets what it always got — the
/// delivery rejected, counted here, `Failed`.
#[tokio::test]
async fn a_share_delivery_a_peer_dealt_to_a_member_whose_lane_is_full_is_refused_and_not_counted() {
    let store = ParkingStore::new();
    let release = store.park("stuck");
    let (tx, metrics) = start(&store, true);
    let mut stuck = member(&tx, "stuck").await;
    let mut free = member(&tx, "free").await;
    let total = 2 * LANE_QUEUE_CAP + 100;
    let dones = publish_qos1(&tx, 0..total);
    ping(&tx).await;
    assert_eq!(
        dropped_for(&metrics, "append-backlog-full"),
        0,
        "fixture: the stalled member's lane is full and nothing was rejected"
    );

    let lane_full = ForwardVerdict::Refused {
        code: REFUSAL_SHARED_LANE_FULL,
    };
    for (node, proto) in [("at-max", PROTO_MAX), ("at-15", PROTO_SHARED_LANE_FULL)] {
        let mut peer = connect_peer_at_proto(&tx, node, 1, proto);
        for _ in 0..2 {
            tx.send(dealt_by_peer(node, 1, "stuck", "from-a-peer"))
                .unwrap();
            assert_eq!(
                next_verdict(&mut peer, 1).await,
                lane_full,
                "proto {proto}: refused before anything is done, and again for the repeat"
            );
        }
        tx.send(dealt_by_peer(node, 2, "free", "for-free")).unwrap();
        assert_eq!(
            next_verdict(&mut peer, 2).await,
            ForwardVerdict::Stored,
            "proto {proto}: the member with room takes it"
        );
    }
    assert_eq!(
        dropped_for(&metrics, "append-backlog-full"),
        0,
        "a refused delivery is not a lost one"
    );

    let mut old = connect_peer_at_proto(&tx, "v1-3-0", 1, PROTO_SHARED_LANE_FULL - 1);
    tx.send(dealt_by_peer("v1-3-0", 1, "stuck", "from-a-peer"))
        .unwrap();
    assert_eq!(
        next_verdict(&mut old, 1).await,
        ForwardVerdict::Failed,
        "a peer that does not know the code is answered as before"
    );
    assert_eq!(
        dropped_for(&metrics, "append-backlog-full"),
        1,
        "and the rejection is counted here, as before"
    );

    release.send(true).unwrap();
    assert!(outcomes(dones)
        .await
        .iter()
        .all(|o| matches!(o, Some(PublishOutcome::Accepted))));
    ping(&tx).await;
    let to_stuck = received(&mut stuck);
    assert!(
        !to_stuck.iter().any(|p| p == "from-a-peer"),
        "the stalled member was handed nothing a peer dealt it"
    );
    let mut ordered = to_stuck.clone();
    ordered.sort();
    assert_eq!(to_stuck, ordered, "and its lane kept publish order");
    assert_eq!(
        received(&mut free)
            .iter()
            .filter(|p| *p == "for-free")
            .count(),
        2,
        "the member with room got each peer's delivery"
    );
}

/// Two real hubs with the frames carried between them by hand: the node that deals
/// (no member of its own) and the node the group's members are on.
struct TwoNodes {
    dealer: Hub,
    dealer_metrics: Arc<mqtt_observability::metrics::Metrics>,
    /// What the dealer wrote on its link to the members' node.
    to_home: mpsc::UnboundedReceiver<PeerMessage>,
    home: Hub,
    home_metrics: Arc<mqtt_observability::metrics::Metrics>,
    /// What the members' node wrote on its link to the dealer.
    to_dealer: mpsc::UnboundedReceiver<PeerMessage>,
    _ctl: mpsc::UnboundedReceiver<PeerMessage>,
}

fn dealer_id() -> NodeId {
    NodeId("lanes-dealer".into())
}

fn home_id() -> NodeId {
    NodeId("lanes-home".into())
}

impl TwoNodes {
    /// Linked at `proto`; the members' node is over `store`, writing every durable
    /// delivery.
    async fn new(store: &Arc<ParkingStore>, proto: u32) -> Self {
        let (mut dealer, _) = Hub::with_config(dealer_id(), Arc::new(MemorySessionStore::new()));
        let dealer_metrics = Arc::new(mqtt_observability::metrics::Metrics::new("lanes-dealer"));
        dealer.attach_metrics(dealer_metrics.clone());
        let (tx, to_home) = mpsc::unbounded_channel();
        let (ctl, ctl_rx) = mpsc::unbounded_channel();
        dealer.peer_connected(&home_id(), 1, tx, ctl, None, proto, Arc::default());
        dealer.peer_announced_interest(&home_id(), Vec::new());

        let (mut home, _) = Hub::with_config(home_id(), store.clone());
        home.set_write_elision_ms(0);
        let home_metrics = Arc::new(mqtt_observability::metrics::Metrics::new("lanes-home"));
        home.attach_metrics(home_metrics.clone());
        let (peer_tx, to_dealer): (PeerOutbound, _) = mpsc::unbounded_channel();
        home.dispatch(HubCommand::PeerConnected {
            node: dealer_id(),
            conn_id: 1,
            ctl: peer_tx.clone(),
            tx: peer_tx,
            cert_serial: None,
            cert_ends: crate::hub::LinkCertEnds::default(),
            proto,
            depth: Arc::default(),
        })
        .await;
        quiesce(&mut home).await;
        Self {
            dealer,
            dealer_metrics,
            to_home,
            home,
            home_metrics,
            to_dealer,
            _ctl: ctl_rx,
        }
    }

    /// A persistent, connected member of the group on the members' node, announced
    /// to the dealer with the others.
    async fn member(&mut self, name: &str, conn_id: u64, all: &[&str]) -> crate::hub::OutboundRx {
        let (out_tx, out_rx) = {
            let (t, r) = mpsc::unbounded_channel();
            (Outbound::new(t).0, r)
        };
        let (reply, wait) = oneshot::channel();
        self.home
            .dispatch(HubCommand::Attach {
                client: ClientId(name.into()),
                admission: Box::new(admission(name)),
                conn_id,
                clean_start: false,
                session_expiry: u32::MAX,
                receive_maximum: u16::MAX,
                will: None,
                outbound: out_tx,
                reply,
            })
            .await;
        quiesce(&mut self.home).await;
        assert!(matches!(wait.await, Ok(AttachOutcome::Present(false))));
        self.home
            .dispatch(HubCommand::Subscribe {
                client: ClientId(name.into()),
                filters: vec![(GROUP_FILTER.into(), QoS::AtLeastOnce)],
                sub_id: None,
                no_local_filters: Vec::new(),
                rap_filters: Vec::new(),
                retain_handling: Vec::new(),
                reply: None,
            })
            .await;
        quiesce(&mut self.home).await;
        self.dealer.peer_announced_shared(
            &home_id(),
            vec![RemoteSharedGroup {
                group: "g".into(),
                filter: "t".into(),
                members: all
                    .iter()
                    .map(|m| (ClientId((*m).into()), QoS::AtLeastOnce, true))
                    .collect(),
            }],
        );
        out_rx
    }

    /// A gated `QoS` 1 publish at the dealer, dealt to one member.
    fn publish(&mut self, seq: usize) -> oneshot::Receiver<PublishOutcome> {
        let body = Bytes::from(payload(seq).into_bytes());
        let app = AppProperties::default();
        let (tx, rx) = oneshot::channel();
        let id = self
            .dealer
            .register_pending(tx, "t", &body, QoS::AtLeastOnce, false, None, &app);
        let (durable, placed) =
            self.dealer
                .deliver_shared("t", &body, QoS::AtLeastOnce, None, &app, Some(id), false);
        assert!(
            matches!(durable, DurableOutcome::Ok) && placed,
            "fixture: the group placed publish {seq}"
        );
        self.dealer.pending_local_done(id);
        rx
    }

    /// Carry what each node wrote to the other across, as the link would, until
    /// neither has anything more to say.
    async fn carry(&mut self) {
        loop {
            let mut carried = false;
            while let Ok(frame) = self.to_home.try_recv() {
                let PeerMessage::SharedDeliverAcked {
                    seq,
                    client,
                    topic,
                    payload,
                    qos,
                    message_expiry,
                    app,
                } = frame
                else {
                    continue;
                };
                self.home
                    .dispatch(HubCommand::RemoteSharedDeliverAcked {
                        node: dealer_id(),
                        seq,
                        client: ClientId(client.into()),
                        topic,
                        payload: payload.into(),
                        qos: QoS::from_u8(qos).unwrap(),
                        message_expiry,
                        app: crate::hub::app_from_wire(app),
                    })
                    .await;
                carried = true;
            }
            quiesce(&mut self.home).await;
            while let Ok(frame) = self.to_dealer.try_recv() {
                if let PeerMessage::PublishVerdict { seq, verdict } = frame {
                    self.dealer.forward_answered(&home_id(), seq, verdict);
                    carried = true;
                }
            }
            if !carried {
                return;
            }
        }
    }
}

/// Publishes made at the dealer and how each ended, read without waiting:
/// `Some(true)` acknowledged, `Some(false)` withheld, `None` still owed.
#[derive(Default)]
struct Publishes {
    dones: Vec<oneshot::Receiver<PublishOutcome>>,
    ended: Vec<Option<bool>>,
}

impl Publishes {
    fn push(&mut self, done: oneshot::Receiver<PublishOutcome>) {
        self.dones.push(done);
        self.ended.push(None);
    }

    /// Each publish's state now. An answer is read once and kept.
    fn settled(&mut self) -> &[Option<bool>] {
        for (done, ended) in self.dones.iter_mut().zip(&mut self.ended) {
            if ended.is_none() {
                *ended = match done.try_recv() {
                    Ok(PublishOutcome::Accepted) => Some(true),
                    Ok(other) => panic!("a publish was refused: {other:?}"),
                    Err(oneshot::error::TryRecvError::Closed) => Some(false),
                    Err(oneshot::error::TryRecvError::Empty) => None,
                };
            }
        }
        &self.ended
    }

    fn count(&mut self, state: Option<bool>) -> usize {
        self.settled().iter().filter(|s| **s == state).count()
    }
}

/// A burst like issue #1219's when the deal crosses nodes, with both nodes' real
/// hubs. (Whether any of the measured burst was dealt by a peer is not known: with
/// the default locality a node deals to its own members first.) The dealing node
/// has no member of its own; the group's two members are on the other node and one
/// of them is stalled. The dealer cannot see that lane, so it
/// keeps dealing the stalled member its turns. Once the lane is full the members'
/// node refuses each further one and the dealer moves it to the member with room:
/// every publish is acknowledged, nothing is counted lost on either node, the
/// stalled member's own deliveries arrive in publish order when its appends land,
/// and every message reaches exactly one member.
#[tokio::test]
async fn a_burst_a_peer_deals_to_a_stalled_member_is_taken_by_the_groups_other_member() {
    let store = ParkingStore::new();
    let release = store.park("stuck");
    let mut n = TwoNodes::new(&store, PROTO_MAX).await;
    let mut stuck = n.member("stuck", 1, &["stuck"]).await;
    let mut free = n.member("free", 2, &["stuck", "free"]).await;

    let total = 2 * LANE_QUEUE_CAP + 100;
    let mut publishes = Publishes::default();
    for seq in 0..total {
        publishes.push(n.publish(seq));
        n.carry().await;
    }
    assert_eq!(
        publishes.count(Some(false)),
        0,
        "no publish was failed closed while the group had a member with room"
    );
    let owed = publishes.count(None);
    assert!(
        [LANE_QUEUE_CAP, LANE_QUEUE_CAP + 1].contains(&owed),
        "what is still owed is what the stalled member's lane holds: {owed}"
    );

    release.send(true).unwrap();
    n.carry().await;
    assert_eq!(
        publishes.count(Some(true)),
        total,
        "every publish is acknowledged once the stalled appends land"
    );
    for (node, metrics) in [("dealer", &n.dealer_metrics), ("home", &n.home_metrics)] {
        assert_eq!(
            dropped_for(metrics, "append-backlog-full"),
            0,
            "nothing counted lost on the {node}"
        );
    }
    let to_stuck = received(&mut stuck);
    assert_eq!(
        to_stuck.len(),
        owed,
        "the stalled member got its lane's worth"
    );
    let mut ordered = to_stuck.clone();
    ordered.sort();
    assert_eq!(to_stuck, ordered, "in publish order");
    let mut all: Vec<String> = to_stuck.into_iter().chain(received(&mut free)).collect();
    all.sort();
    assert_eq!(
        all,
        (0..total).map(payload).collect::<Vec<_>>(),
        "every message reached exactly one member"
    );
}

/// A lane outlives its session: it is reaped once idle, and a session that ended
/// while its appends were stalled leaves a full one behind. A delivery a peer deals
/// to that member is not refused for the lane. The member is gone, and the peer is
/// told that (ADR 0087), which lets it place the delivery as a first placement and
/// acknowledge a group that has nobody left.
#[tokio::test]
async fn a_member_that_is_gone_is_called_gone_though_its_lane_is_still_full() {
    let store = ParkingStore::new();
    let _parked = store.park("stuck");
    let mut n = TwoNodes::new(&store, PROTO_MAX).await;
    let _stuck = n.member("stuck", 1, &["stuck"]).await;
    let mut publishes = Publishes::default();
    for seq in 0..LANE_QUEUE_CAP + 20 {
        publishes.push(n.publish(seq));
        n.carry().await;
    }
    assert!(
        publishes.count(Some(false)) > 0,
        "fixture: the member's lane is full, and the group has nobody else"
    );

    // The connection ends and takes the session with it (Session Expiry Interval 0).
    n.home
        .dispatch(HubCommand::Detach {
            client: ClientId("stuck".into()),
            conn_id: 1,
            graceful: true,
            session_expiry_override: Some(0),
        })
        .await;
    quiesce(&mut n.home).await;
    while n.to_dealer.try_recv().is_ok() {}

    let late = 1_000_000;
    n.home
        .dispatch(dealt_by_peer("lanes-dealer", late, "stuck", "late"))
        .await;
    quiesce(&mut n.home).await;
    let answer = std::iter::from_fn(|| n.to_dealer.try_recv().ok()).find_map(|f| match f {
        PeerMessage::PublishVerdict { seq, verdict } if seq == late => Some(verdict),
        _ => None,
    });
    assert_eq!(
        answer,
        Some(ForwardVerdict::Refused {
            code: REFUSAL_SHARED_MEMBER_GONE,
        }),
        "gone, not busy"
    );
}

/// The same burst over a link to a node that does not know the refusal (v1.3.0
/// speaks 14): what happened before this change, unchanged. The members' node
/// rejects each delivery past the full lane, counts it and answers `Failed`, and
/// the dealer withholds that publish's ack. One count per withheld publish, on the
/// members' node; none on the dealer.
#[tokio::test]
async fn over_a_link_below_proto_15_a_full_lane_still_fails_the_publish_closed() {
    let store = ParkingStore::new();
    let release = store.park("stuck");
    let mut n = TwoNodes::new(&store, PROTO_SHARED_LANE_FULL - 1).await;
    let _stuck = n.member("stuck", 1, &["stuck"]).await;
    let _free = n.member("free", 2, &["stuck", "free"]).await;

    let total = 2 * LANE_QUEUE_CAP + 100;
    let mut publishes = Publishes::default();
    for seq in 0..total {
        publishes.push(n.publish(seq));
        n.carry().await;
    }
    release.send(true).unwrap();
    n.carry().await;
    let withheld = publishes.count(Some(false));
    assert!(withheld > 0, "the overflow past the full lane was withheld");
    assert_eq!(
        publishes.count(Some(true)) + withheld,
        total,
        "every publish is acknowledged or withheld"
    );
    assert_eq!(
        dropped_for(&n.home_metrics, "append-backlog-full"),
        u64::try_from(withheld).unwrap(),
        "each counted once, where the lane is"
    );
    assert_eq!(dropped_for(&n.dealer_metrics, "append-backlog-full"), 0);
}
