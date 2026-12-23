//! A `$share` member whose appends are failing passes its turn on (issue #1219).
//!
//! While a node joins, the node a session is still connected to cannot store for it
//! once the session's group has started to move: its appends fail — not the owner
//! any more, or no quorum — until the session is re-homed. Each failed append
//! withholds its publisher's ack and closes the publisher's connection so it sends
//! again. The `$share` deal kept no memory of a failure and went on giving such a
//! member its turns, one failed publish each, while its group had members whose
//! appends land: 3,255 `not-owner` on one broker and about 9,300 `no-quorum` on
//! another in the 8 → 12 join of run `h3-20261106T194402Z`.
//!
//! The member's lane now remembers a failed write for [`LANE_FAILING_TICKS`]
//! sweeps. For a delivery that owes an append the deal passes that member's turn to
//! one that can take the message, before anything is enqueued: every turn for the
//! first [`LANE_FAILING_HOLD_TICKS`] sweeps, then every turn while anything is
//! outstanding on its lane, so one delivery at a time probes the store. A full lane
//! already had the rule (`shared_lanes`). With nobody else, the member keeps the
//! delivery and the store answers, as before.
//!
//! The store double fails one client's appends with `NoQuorum`. The hub cannot tell
//! one store failure from another, so one cause stands for all of them. Each hub is
//! driven without its actor: a test runs the sweep's pass over the lanes itself,
//! and nothing is timed.

use super::settle_gate::quiesce;
use super::*;
use crate::hub::lanes::{LANE_FAILING_HOLD_TICKS, LANE_FAILING_TICKS};
use crate::hub::LANE_QUEUE_CAP;
use mqtt_cluster::peer::{PROTO_MAX, REFUSAL_SHARED_LANE_FULL, REFUSAL_SHARED_MEMBER_GONE};

const GROUP_FILTER: &str = "$share/g/t";

/// How a gated publish stands once the hub has come to rest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ended {
    /// Acknowledged.
    Acked,
    /// The acknowledgement was withheld: the publisher sends the message again.
    Withheld,
    /// The publisher was told a refusal.
    Refused,
    /// Still owed an answer: an append has not landed.
    Owed,
}

fn ended(done: &mut oneshot::Receiver<PublishOutcome>) -> Ended {
    match done.try_recv() {
        Ok(PublishOutcome::Accepted) => Ended::Acked,
        Ok(_) => Ended::Refused,
        Err(oneshot::error::TryRecvError::Closed) => Ended::Withheld,
        Err(oneshot::error::TryRecvError::Empty) => Ended::Owed,
    }
}

fn count(all: &[Ended], state: Ended) -> usize {
    all.iter().filter(|e| **e == state).count()
}

fn payload(seq: usize) -> String {
    format!("m{seq:05}")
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

/// One hub without its actor, over a store whose appends a test can fail or park
/// per client, writing every durable delivery (no elision window, so each one takes
/// a lane job).
struct Solo {
    hub: Hub,
    store: Arc<ParkingStore>,
    metrics: Arc<mqtt_observability::metrics::Metrics>,
    conns: u64,
    /// Each session's current connection id, by client id.
    conn_ids: std::collections::HashMap<String, u64>,
    /// Peer control channels, kept open.
    ctl: Vec<mpsc::UnboundedReceiver<PeerMessage>>,
}

fn solo(prefer_local: bool) -> Solo {
    let store = ParkingStore::new();
    let (mut hub, _) = Hub::with_config(NodeId("failing-lanes".into()), store.clone());
    hub.set_write_elision_ms(0);
    hub.set_shared_prefer_local(prefer_local);
    let metrics = Arc::new(mqtt_observability::metrics::Metrics::new("failing-lanes"));
    hub.attach_metrics(metrics.clone());
    Solo {
        hub,
        store,
        metrics,
        conns: 0,
        conn_ids: std::collections::HashMap::new(),
        ctl: Vec::new(),
    }
}

impl Solo {
    /// Dispatch `cmd` and let the hub come to rest: every lane job it led to has
    /// been answered or is parked in the store.
    async fn run(&mut self, cmd: HubCommand) {
        self.hub.dispatch(cmd).await;
        quiesce(&mut self.hub).await;
    }

    /// A persistent, connected session.
    async fn session(&mut self, name: &str) -> crate::hub::OutboundRx {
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
            clean_start: false,
            session_expiry: u32::MAX,
            receive_maximum: u16::MAX,
            will: None,
            outbound: out_tx,
            reply,
        })
        .await;
        assert!(matches!(wait.await, Ok(AttachOutcome::Present(false))));
        out_rx
    }

    async fn subscribe(&mut self, name: &str, filter: &str) {
        self.subscribe_at(name, filter, QoS::AtLeastOnce).await;
    }

    async fn subscribe_at(&mut self, name: &str, filter: &str, qos: QoS) {
        self.run(HubCommand::Subscribe {
            client: ClientId(name.into()),
            filters: vec![(filter.into(), qos)],
            sub_id: None,
            no_local_filters: Vec::new(),
            rap_filters: Vec::new(),
            retain_handling: Vec::new(),
            reply: None,
        })
        .await;
    }

    /// A persistent, connected member of the test's group at `QoS` 1.
    async fn member(&mut self, name: &str) -> crate::hub::OutboundRx {
        let rx = self.session(name).await;
        self.subscribe(name, GROUP_FILTER).await;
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
        assert!(
            !self.hub.online.contains_key(&ClientId(name.into())),
            "fixture: {name} is offline"
        );
    }

    /// Whether `name` has an append lane: the mark lives on it.
    fn lane_kept(&self, name: &str) -> bool {
        self.hub.append_lanes.contains_key(&ClientId(name.into()))
    }

    /// Publish `seq` on `topic` at `qos` and let the hub come to rest. A `QoS` ≥ 1
    /// publish is gated and its outcome returned.
    async fn send(
        &mut self,
        topic: &str,
        seq: usize,
        qos: QoS,
    ) -> Option<oneshot::Receiver<PublishOutcome>> {
        let (done, outcome) = if qos == QoS::AtMostOnce {
            (None, None)
        } else {
            let (tx, rx) = oneshot::channel();
            (Some(tx), Some(rx))
        };
        self.run(HubCommand::Publish {
            topic: topic.into(),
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
        .await;
        outcome
    }

    /// Publish `range` to the group at `QoS` 1, one at a time, the hub at rest after
    /// each; how each one stands then.
    async fn publish_each(&mut self, range: std::ops::Range<usize>) -> Vec<Ended> {
        let mut all = Vec::with_capacity(range.len());
        for seq in range {
            let mut done = self.send("t", seq, QoS::AtLeastOnce).await.expect("gated");
            all.push(ended(&mut done));
        }
        all
    }

    /// The sweep's pass over the append lanes, `ticks` times.
    fn sweeps(&mut self, ticks: u8) {
        for _ in 0..ticks {
            self.hub.sweep_append_lanes();
        }
    }

    /// Durable appends the store failed, as the lane worker counted them.
    fn append_failures(&self) -> u64 {
        let needle = "mqttd_durable_append_failures_total{reason=\"no-quorum\"} ";
        self.metrics
            .render()
            .lines()
            .find_map(|l| l.strip_prefix(needle))
            .and_then(|n| n.trim().parse().ok())
            .unwrap_or(0)
    }

    /// Deliveries rejected by a full lane, or given up on for one.
    fn backlog_full(&self) -> u64 {
        dropped_for(&self.metrics, "append-backlog-full")
    }

    /// Members `failing` and `sound`, with one append of `failing`'s failed: the
    /// first two publishes took one turn each, and its turn withheld its publish.
    async fn marked_pair(&mut self) -> (crate::hub::OutboundRx, crate::hub::OutboundRx) {
        let failing = self.member("failing").await;
        let sound = self.member("sound").await;
        self.store.fail_appends("failing");
        let first = self.publish_each(0..2).await;
        assert_eq!(
            (count(&first, Ended::Withheld), count(&first, Ended::Acked)),
            (1, 1),
            "fixture: each member took one turn, and the failing member's withheld \
             its publish: {first:?}"
        );
        assert_eq!(self.append_failures(), 1);
        (failing, sound)
    }

    /// Mark `name`'s lane with one failed append, through a subscription of its own
    /// outside the group.
    async fn mark(&mut self, name: &str) {
        self.subscribe(name, "own").await;
        self.store.fail_appends(name);
        let before = self.append_failures();
        let mut own = self
            .send("own", 900, QoS::AtLeastOnce)
            .await
            .expect("gated");
        assert_eq!(
            ended(&mut own),
            Ended::Withheld,
            "fixture: its append failed"
        );
        assert_eq!(self.append_failures(), before + 1);
    }

    /// A linked peer at the newest protocol, home to `members` of the group. What
    /// this node writes on the link is returned.
    fn peer(&mut self, name: &str, members: &[&str]) -> mpsc::UnboundedReceiver<PeerMessage> {
        let node = NodeId(name.into());
        let (tx, rx) = mpsc::unbounded_channel();
        let (ctl, ctl_rx) = mpsc::unbounded_channel();
        self.hub
            .peer_connected(&node, 1, tx, ctl, None, PROTO_MAX, Arc::default());
        self.hub.peer_announced_interest(&node, Vec::new());
        if !members.is_empty() {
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
        }
        self.ctl.push(ctl_rx);
        rx
    }

    /// Publish `seq` to the group at `QoS` 1; each delivery this node deals to
    /// `node`'s member is answered with `verdict`, as that node would. Returns how
    /// the publish stands and how many deliveries the peer was dealt.
    async fn publish_answered(
        &mut self,
        seq: usize,
        node: &str,
        link: &mut mpsc::UnboundedReceiver<PeerMessage>,
        verdict: ForwardVerdict,
    ) -> (Ended, usize) {
        let mut done = self.send("t", seq, QoS::AtLeastOnce).await.expect("gated");
        let mut dealt = 0;
        while let Ok(frame) = link.try_recv() {
            if let PeerMessage::SharedDeliverAcked { seq, .. } = frame {
                self.hub
                    .forward_answered(&NodeId(node.into()), seq, verdict);
                quiesce(&mut self.hub).await;
                dealt += 1;
            }
        }
        (ended(&mut done), dealt)
    }
}

/// The issue's shape, for a member whose appends fail fast: the first delivery it is
/// dealt fails and withholds its publish, as it must. After that its turns pass to
/// the member whose appends land, so the store is not asked again and no further
/// publish is failed for it. Before, every second publish was.
#[tokio::test]
async fn a_share_member_whose_append_failed_passes_its_turns_to_one_whose_appends_land() {
    let mut s = solo(true);
    let (mut failing, mut sound) = s.marked_pair().await;

    let later = s.publish_each(2..40).await;
    assert!(
        later.iter().all(|e| *e == Ended::Acked),
        "every later publish is acknowledged: {later:?}"
    );
    assert_eq!(
        s.append_failures(),
        1,
        "the store was asked once for the failing member, not once a turn"
    );
    assert_eq!(s.backlog_full(), 0);
    assert!(
        received(&mut failing).is_empty(),
        "nothing was handed to the member whose appends fail"
    );
    let to_sound = received(&mut sound);
    let mut ordered = to_sound.clone();
    ordered.sort();
    assert_eq!(
        to_sound, ordered,
        "the other member got them in publish order"
    );
    assert_eq!(to_sound.len(), 39, "every acknowledged publish, once");
}

/// A member that is behind (0041-T22) still takes the turn of one whose appends are
/// failing: the message waits in its queue, where keeping the turn would fail the
/// publish. Falling behind only ranks a member after those that keep up.
#[tokio::test]
async fn a_failing_members_turn_goes_to_a_member_that_is_behind_rather_than_fail_the_publish() {
    use crate::hub::delivery::SHARE_BEHIND_UNACKED;
    let mut s = solo(true);
    let mut behind = s.member("behind").await;
    let filled = s.publish_each(0..SHARE_BEHIND_UNACKED).await;
    assert!(filled.iter().all(|e| *e == Ended::Acked));
    assert!(
        s.hub
            .share_member_behind(&ClientId("behind".into()), QoS::AtLeastOnce),
        "fixture: it holds a thousand unacknowledged messages"
    );
    let mut failing = s.member("failing").await;
    s.mark("failing").await;
    let failures = s.append_failures();

    let later = s
        .publish_each(SHARE_BEHIND_UNACKED..SHARE_BEHIND_UNACKED + 6)
        .await;
    assert!(
        later.iter().all(|e| *e == Ended::Acked),
        "every publish is acknowledged: {later:?}"
    );
    assert_eq!(
        s.append_failures(),
        failures,
        "the store was not asked for the failing member"
    );
    assert!(received(&mut failing).is_empty());
    assert_eq!(received(&mut behind).len(), SHARE_BEHIND_UNACKED + 6);
}

/// With no member that can take it, a publish goes to the store as before and the
/// store's answer stands: every one is withheld, each counted as the store's failure
/// and none as a full backlog. Never acknowledged, never dropped unasked. And no
/// publish is held back once the store recovers: with nobody to pass a turn to, the
/// next publish is stored, which ends its member's mark, and that member then takes
/// the turns of the one still marked.
#[tokio::test]
async fn a_share_group_whose_every_member_is_failing_still_sends_each_publish_to_the_store() {
    let mut s = solo(true);
    let mut a = s.member("a").await;
    let mut b = s.member("b").await;
    s.store.fail_appends("a");
    s.store.fail_appends("b");

    let all = s.publish_each(0..20).await;
    assert!(
        all.iter().all(|e| *e == Ended::Withheld),
        "every publish fails closed: {all:?}"
    );
    assert_eq!(s.append_failures(), 20, "each one was the store's answer");
    assert_eq!(s.backlog_full(), 0);

    s.store.heal_appends("a");
    s.store.heal_appends("b");
    let healed = s.publish_each(20..24).await;
    assert!(
        healed.iter().all(|e| *e == Ended::Acked),
        "the store has recovered, and no hold delays the group: {healed:?}"
    );
    let split = (received(&mut a).len(), received(&mut b).len());
    assert!(
        matches!(split, (4, 0) | (0, 4)),
        "the member first stored for takes the other's turns while it is marked: {split:?}"
    );
}

/// The mark is a hold, not a verdict. One sweep short of it the member's turns still
/// pass on, though the store has recovered: that is the stated cost. When the hold
/// ends the member is dealt to again: its next turn probes the store, and a stored
/// probe ends the mark. Its lane was kept until then, because the mark lives on it;
/// the hub's own sweep reaps it once it is idle and unmarked.
#[tokio::test]
async fn a_failing_share_member_takes_its_turns_again_when_the_hold_ends() {
    let mut s = solo(true);
    let (mut failing, _sound) = s.marked_pair().await;
    s.store.heal_appends("failing");

    s.sweeps(LANE_FAILING_HOLD_TICKS - 1);
    assert!(s.lane_kept("failing"), "an idle lane is kept for its mark");
    let held = s.publish_each(2..12).await;
    assert!(held.iter().all(|e| *e == Ended::Acked), "{held:?}");
    assert!(
        received(&mut failing).is_empty(),
        "one sweep short of the hold its turns still pass on"
    );

    s.sweeps(1);
    let after = s.publish_each(12..22).await;
    assert!(after.iter().all(|e| *e == Ended::Acked), "{after:?}");
    assert_eq!(
        received(&mut failing).len(),
        5,
        "the hold over, its turns are its own again"
    );
    assert_eq!(s.append_failures(), 1);

    assert!(s.lane_kept("failing"));
    s.hub.run_sweep().await;
    assert!(
        !s.lane_kept("failing"),
        "the stored probe ended the mark: the hub's sweep reaps the idle lane"
    );
}

/// A stored append ends the mark at once: the store has answered for this session,
/// and nothing waits for a sweep.
#[tokio::test]
async fn a_stored_append_ends_a_members_failing_mark_without_waiting_for_the_hold() {
    let mut s = solo(true);
    let (mut failing, _sound) = s.marked_pair().await;
    s.subscribe("failing", "own").await;
    s.store.heal_appends("failing");

    let mut own = s.send("own", 100, QoS::AtLeastOnce).await.expect("gated");
    assert_eq!(
        ended(&mut own),
        Ended::Acked,
        "its own subscription's delivery is stored"
    );
    let after = s.publish_each(2..12).await;
    assert!(after.iter().all(|e| *e == Ended::Acked), "{after:?}");
    assert_eq!(
        received(&mut failing).len(),
        1 + 5,
        "its own message, and its share of the group's again"
    );
}

/// The mark runs out on a lane that is never idle. Past the hold, a marked member is
/// dealt a probe only while nothing is outstanding on its lane, so other work that
/// keeps the lane occupied keeps it passed over; nothing answers for it there. Only
/// the count of sweeps can end the mark, and it does.
#[tokio::test]
async fn a_failing_mark_ends_on_a_lane_that_other_work_keeps_busy() {
    let mut s = solo(true);
    let (mut failing, _sound) = s.marked_pair().await;
    s.subscribe("failing", "own").await;
    s.store.heal_appends("failing");
    // One append of its own, parked in the store: the lane is busy at every sweep.
    let release = s.store.park("failing");
    let mut parked = s.send("own", 100, QoS::AtLeastOnce).await.expect("gated");
    assert_eq!(
        ended(&mut parked),
        Ended::Owed,
        "fixture: an append in flight"
    );

    s.sweeps(LANE_FAILING_HOLD_TICKS);
    let probation = s.publish_each(2..12).await;
    assert!(
        probation.iter().all(|e| *e == Ended::Acked),
        "past the hold, a busy lane still takes no probe: {probation:?}"
    );
    s.sweeps(LANE_FAILING_TICKS - LANE_FAILING_HOLD_TICKS - 1);
    let still = s.publish_each(12..14).await;
    assert!(still.iter().all(|e| *e == Ended::Acked), "{still:?}");

    s.sweeps(1);
    let after = s.publish_each(14..24).await;
    assert_eq!(
        (count(&after, Ended::Owed), count(&after, Ended::Acked)),
        (5, 5),
        "the mark over, the member takes its turns again, and they wait in its lane: \
         {after:?}"
    );

    release.send(true).unwrap();
    quiesce(&mut s.hub).await;
    assert_eq!(ended(&mut parked), Ended::Acked);
    assert_eq!(received(&mut failing).len(), 1 + 5);
    assert_eq!(s.append_failures(), 1);
}

/// One member's appends stall and its lane fills; the only other member's appends
/// fail. A turn that lands on the full lane would be rejected there and counted
/// `append-backlog-full`, the counter that says a delivery was lost to a backlog.
/// It goes to the failing member instead, whose lane has room: the store answers,
/// and the failure is counted as the store's. The publisher's outcome is the same,
/// withheld; what the operator reads is not.
#[tokio::test]
async fn a_full_lane_passes_its_turn_to_a_failing_member_and_the_store_answers() {
    let mut s = solo(true);
    let mut stuck = s.member("stuck").await;
    let _failing = s.member("failing").await;
    let release = s.store.park("stuck");
    s.store.fail_appends("failing");

    let total = LANE_QUEUE_CAP + 1 + 31;
    let all = s.publish_each(0..total).await;
    // The stalled member's worker holds one job in the parked store call and its
    // lane its cap of jobs behind it.
    let stalled = count(&all, Ended::Owed);
    assert_eq!(
        stalled,
        LANE_QUEUE_CAP + 1,
        "fixture: the stalled member's lane is full"
    );
    assert_eq!(count(&all, Ended::Withheld), total - stalled, "{all:?}");
    assert_eq!(
        s.append_failures(),
        u64::try_from(total - stalled).unwrap(),
        "each withheld publish was the store's answer"
    );
    assert_eq!(
        s.backlog_full(),
        0,
        "and none was rejected by the full lane"
    );

    release.send(true).unwrap();
    quiesce(&mut s.hub).await;
    assert_eq!(
        received(&mut stuck).len(),
        stalled,
        "the stalled appends landed and were delivered"
    );
}

/// A group with nobody online is dealt as before. An offline member's delivery is
/// queued for it by an append, and the deal does not look for another member when
/// the one it chose is offline: every turn of the member whose appends fail still
/// fails its publish. The rule is for a member that is connected.
#[tokio::test]
async fn a_group_with_nobody_online_is_still_dealt_to_a_member_whose_appends_fail() {
    let mut s = solo(true);
    let _failing = s.member("failing").await;
    let _sound = s.member("sound").await;
    s.disconnect("failing").await;
    s.disconnect("sound").await;
    s.store.fail_appends("failing");

    let all = s.publish_each(0..10).await;
    assert_eq!(
        (count(&all, Ended::Withheld), count(&all, Ended::Acked)),
        (5, 5),
        "each member keeps its turns: {all:?}"
    );
    assert_eq!(s.append_failures(), 5);
}

/// A `QoS` 0 publish owes no append, so a failing mark does not concern it: the
/// marked member keeps its turns and is sent the message.
#[tokio::test]
async fn a_qos0_publish_is_still_dealt_to_a_member_whose_appends_are_failing() {
    let mut s = solo(true);
    let (mut failing, mut sound) = s.marked_pair().await;
    let _ = received(&mut sound);

    for seq in 2..12 {
        assert!(s.send("t", seq, QoS::AtMostOnce).await.is_none());
    }
    assert_eq!(
        (received(&mut failing).len(), received(&mut sound).len()),
        (5, 5),
        "each member took its turns"
    );
    assert_eq!(s.append_failures(), 1, "and the store was not asked");
}

/// What a PEER dealt to a member here whose appends are failing is still appended,
/// and the peer hears the store's answer. The refusal a full lane gets
/// (`REFUSAL_SHARED_LANE_FULL`) is for a full lane only: it would have the peer
/// count a full backlog where there is none.
#[tokio::test]
async fn a_delivery_a_peer_dealt_to_a_failing_member_is_appended_and_answered_failed() {
    let mut s = solo(true);
    let (_failing, _sound) = s.marked_pair().await;
    let mut link = s.peer("p", &[]);

    s.run(HubCommand::RemoteSharedDeliverAcked {
        node: NodeId("p".into()),
        seq: 7,
        client: ClientId("failing".into()),
        topic: "t".into(),
        payload: Bytes::from_static(b"from-a-peer"),
        qos: QoS::AtLeastOnce,
        message_expiry: None,
        app: AppProperties::default(),
    })
    .await;
    let verdicts: Vec<ForwardVerdict> = std::iter::from_fn(|| link.try_recv().ok())
        .filter_map(|frame| match frame {
            PeerMessage::PublishVerdict { seq: 7, verdict } => Some(verdict),
            _ => None,
        })
        .collect();
    assert_eq!(
        verdicts,
        vec![ForwardVerdict::Failed],
        "answered with the store's failure, not refused as a full lane"
    );
    assert_eq!(s.append_failures(), 2, "the store was asked");
    assert_eq!(s.backlog_full(), 0);
}

/// A delivery a peer refused goes to a marked member here when nobody else can take
/// it, refusal or not: the mark is a prediction, and its store may have recovered.
/// This one has, so the delivery is stored and the publish acknowledged, where
/// refusing it would have closed a v3.1.1 publisher all the same, for every publish
/// of the hold.
#[tokio::test]
async fn a_share_delivery_a_peer_refused_reaches_a_marked_member_whose_store_has_recovered() {
    // Global rotation, so the deal reaches the peer's member as well as this node's.
    let mut s = solo(false);
    let mut failing = s.member("failing").await;
    let mut link = s.peer("p", &["r"]);
    s.store.fail_appends("failing");
    // Mark the member here: the first turn that lands on it fails its publish.
    let brownout = ForwardVerdict::Refused {
        code: PublishRefusal::Brownout.wire_code(),
    };
    let mut seq = 0;
    while s.append_failures() == 0 {
        let _ = s.publish_answered(seq, "p", &mut link, brownout).await;
        seq += 1;
        assert!(seq < 8, "fixture: the rotation reached the member here");
    }
    s.store.heal_appends("failing");
    let _ = received(&mut failing);

    let mut refused_by_peer = 0;
    for seq in seq..seq + 10 {
        let (end, dealt) = s.publish_answered(seq, "p", &mut link, brownout).await;
        assert_eq!(
            end,
            Ended::Acked,
            "publish {seq}: stored by the member here"
        );
        refused_by_peer += dealt;
    }
    assert!(
        refused_by_peer >= 1,
        "fixture: the peer's member was dealt to and refused"
    );
    assert_eq!(received(&mut failing).len(), 10, "each one, once");
    assert_eq!(s.append_failures(), 1);
}

/// With nobody else and nothing to tell the publisher, the failing member keeps the
/// delivery. A peer refused it for its member's full lane; passing over the member
/// here could only withhold the publish and count a full backlog. The store is
/// asked instead: its failure is what is counted, and once it has recovered the
/// delivery is stored and the publish acknowledged.
#[tokio::test]
async fn a_delivery_refused_for_a_full_lane_goes_to_a_failing_member_when_nobody_else_can_take_it()
{
    let mut s = solo(false);
    let mut failing = s.member("failing").await;
    let mut link = s.peer("p", &["r"]);
    s.store.fail_appends("failing");
    let lane_full = ForwardVerdict::Refused {
        code: REFUSAL_SHARED_LANE_FULL,
    };

    let mut refused_by_peer = 0;
    for seq in 0..10 {
        let (end, dealt) = s.publish_answered(seq, "p", &mut link, lane_full).await;
        assert_eq!(end, Ended::Withheld, "publish {seq}: the store's failure");
        refused_by_peer += dealt;
    }
    assert!(
        refused_by_peer >= 9,
        "fixture: every publish after the one that marked the member went through the \
         peer first ({refused_by_peer} times)"
    );
    assert_eq!(s.append_failures(), 10, "the store answered each one");
    assert_eq!(
        s.backlog_full(),
        0,
        "none was given up on as a full backlog"
    );

    s.store.heal_appends("failing");
    let mut refused_by_peer = 0;
    for seq in 10..20 {
        let (end, dealt) = s.publish_answered(seq, "p", &mut link, lane_full).await;
        assert_eq!(end, Ended::Acked, "publish {seq}: stored once it can be");
        refused_by_peer += dealt;
    }
    assert!(
        refused_by_peer >= 1,
        "fixture: the peer's member was dealt to and refused"
    );
    assert_eq!(received(&mut failing).len(), 10);
}

/// A delivery a peer refused for a full lane moves to the member here whose appends
/// land, never to the one here whose appends are failing.
#[tokio::test]
async fn a_delivery_refused_for_a_full_lane_passes_over_a_failing_member_for_a_sound_one() {
    let mut s = solo(false);
    let mut failing = s.member("failing").await;
    let mut sound = s.member("sound").await;
    let mut link = s.peer("p", &["r"]);
    s.store.fail_appends("failing");
    let lane_full = ForwardVerdict::Refused {
        code: REFUSAL_SHARED_LANE_FULL,
    };
    let mut seq = 0;
    while s.append_failures() == 0 {
        let _ = s.publish_answered(seq, "p", &mut link, lane_full).await;
        seq += 1;
        assert!(seq < 8, "fixture: the rotation reached the failing member");
    }
    let _ = received(&mut sound);

    let mut refused_by_peer = 0;
    for seq in seq..seq + 30 {
        let (end, dealt) = s.publish_answered(seq, "p", &mut link, lane_full).await;
        assert_eq!(end, Ended::Acked, "publish {seq}");
        refused_by_peer += dealt;
    }
    assert!(
        refused_by_peer >= 8,
        "fixture: the rotation reached the peer's member ({refused_by_peer} times)"
    );
    assert_eq!(s.append_failures(), 1, "the store was not asked again");
    assert!(received(&mut failing).is_empty());
    assert_eq!(
        received(&mut sound).len(),
        30,
        "the sound member took every one"
    );
}

/// A message that rides the lane only to keep the session's order (a `QoS` 0
/// delivery behind appends in flight) says nothing about the store. One that lands
/// right after a failed append leaves that failure's mark in place.
#[tokio::test]
async fn a_qos0_message_behind_a_failed_append_leaves_the_mark_in_place() {
    let mut s = solo(true);
    let _failing = s.member("failing").await;
    let mut sound = s.member("sound").await;
    s.subscribe("failing", "own").await;
    // An append of its own, parked, then a `QoS` 0 message queued behind it.
    let release = s.store.park("failing");
    let mut parked = s.send("own", 100, QoS::AtLeastOnce).await.expect("gated");
    assert!(s.send("own", 101, QoS::AtMostOnce).await.is_none());
    s.store.fail_appends("failing");
    release.send(true).unwrap();
    quiesce(&mut s.hub).await;
    assert_eq!(
        ended(&mut parked),
        Ended::Withheld,
        "fixture: the append failed"
    );
    assert_eq!(s.append_failures(), 1);

    let after = s.publish_each(0..10).await;
    assert!(after.iter().all(|e| *e == Ended::Acked), "{after:?}");
    assert_eq!(
        received(&mut sound).len(),
        10,
        "every turn went to the member whose appends land"
    );
    assert_eq!(
        s.append_failures(),
        1,
        "the failing member was not dealt to"
    );
}

/// The mark concerns a delivery that owes an append, not a publish's `QoS`. A member
/// granted `QoS` 0 is sent a `QoS` 1 publish at `QoS` 0, with no append, so its turns
/// stay its own while its lane carries a mark from a subscription of its own.
#[tokio::test]
async fn a_marked_member_granted_qos0_keeps_its_turns_for_a_qos1_publish() {
    let mut s = solo(true);
    let mut granted0 = s.session("granted0").await;
    s.subscribe_at("granted0", GROUP_FILTER, QoS::AtMostOnce)
        .await;
    let mut sound = s.member("sound").await;
    s.mark("granted0").await;

    let all = s.publish_each(0..10).await;
    assert!(all.iter().all(|e| *e == Ended::Acked), "{all:?}");
    assert_eq!(
        (received(&mut granted0).len(), received(&mut sound).len()),
        (5, 5),
        "each member took its turns"
    );
    assert_eq!(s.append_failures(), 1, "and no append was owed for its own");
}

/// Under brownout a publish is refused before anything is done for it when the
/// member it would be dealt to owes an append (#238): the peek and the deal must
/// pick the same member. The peek sees a member granted `QoS` 0, which owes nothing,
/// so the publish goes ahead; the deal must not then move the turn, for the mark of
/// a subscription of that member's own, onto a member whose delivery is refused
/// after the publish has reached its other subscribers. A refused publish takes no
/// turn, so the rotation is first brought round to the member granted `QoS` 0.
#[tokio::test]
async fn under_brownout_a_marked_member_granted_qos0_is_still_dealt_its_turn() {
    let mut s = solo(true);
    let mut granted0 = s.session("granted0").await;
    s.subscribe_at("granted0", GROUP_FILTER, QoS::AtMostOnce)
        .await;
    let mut sound = s.member("sound").await;
    s.mark("granted0").await;
    // Until the member that owes appends has just had its turn.
    let mut seq = 0;
    loop {
        let mut done = s.send("t", seq, QoS::AtLeastOnce).await.expect("gated");
        assert_eq!(ended(&mut done), Ended::Acked);
        seq += 1;
        if !received(&mut sound).is_empty() {
            break;
        }
        assert!(seq < 3, "fixture: the rotation reached the other member");
    }
    let _ = received(&mut granted0);
    s.run(HubCommand::SetBrownout {
        axis: BrownoutAxis::Disk,
        on: true,
    })
    .await;

    let ends = s.publish_each(seq..seq + 2).await;
    assert_eq!(
        ends,
        vec![Ended::Acked, Ended::Refused],
        "the turn of the member granted QoS 0 is acknowledged; the next, which owes \
         an append, is refused before any side effect"
    );
    assert_eq!(received(&mut granted0), vec![payload(seq)]);
}

/// A clean session owes no append either: its client id's lane may still carry the
/// mark of an earlier persistent session, and that does not cost the clean one its
/// turns.
#[tokio::test]
async fn a_clean_session_keeps_its_turns_though_its_ids_lane_is_marked() {
    let mut s = solo(true);
    let (_old, mut sound) = s.marked_pair().await;
    let _ = received(&mut sound);
    // The same client id comes back on a clean, non-persistent session.
    s.conns += 1;
    let (out_tx, mut clean) = {
        let (t, r) = mpsc::unbounded_channel();
        (Outbound::new(t).0, r)
    };
    let (reply, wait) = oneshot::channel();
    s.run(HubCommand::Attach {
        client: ClientId("failing".into()),
        admission: Box::new(admission("failing")),
        conn_id: s.conns,
        clean_start: true,
        session_expiry: 0,
        receive_maximum: u16::MAX,
        will: None,
        outbound: out_tx,
        reply,
    })
    .await;
    assert!(matches!(wait.await, Ok(AttachOutcome::Present(false))));
    s.subscribe("failing", GROUP_FILTER).await;

    let all = s.publish_each(2..12).await;
    assert!(all.iter().all(|e| *e == Ended::Acked), "{all:?}");
    assert_eq!(
        (received(&mut clean).len(), received(&mut sound).len()),
        (5, 5),
        "the clean session took its turns"
    );
}

/// Re-selection passes over a marked member only for one that is online, the deal's
/// own rule. Here the only other member here is offline, so a delivery a peer could
/// not place comes back to the marked member, whose store has recovered, and is
/// stored for it; it is not queued for a member who is not there to take it.
#[tokio::test]
async fn re_selection_does_not_pass_a_marked_online_member_over_for_an_offline_one() {
    let mut s = solo(false);
    let mut failing = s.member("failing").await;
    let _away = s.member("away").await;
    let mut link = s.peer("p", &["r"]);
    s.disconnect("away").await;
    s.store.fail_appends("failing");
    let gone = ForwardVerdict::Refused {
        code: REFUSAL_SHARED_MEMBER_GONE,
    };
    let mut seq = 0;
    while s.append_failures() == 0 {
        let _ = s.publish_answered(seq, "p", &mut link, gone).await;
        seq += 1;
        assert!(seq < 8, "fixture: the rotation reached the member here");
    }
    s.store.heal_appends("failing");
    let _ = received(&mut failing);

    let (end, dealt) = s.publish_answered(seq, "p", &mut link, gone).await;
    assert_eq!(end, Ended::Acked);
    assert_eq!(
        dealt, 1,
        "fixture: the deal passed the marked member's turn to the peer"
    );
    assert_eq!(
        received(&mut failing),
        vec![payload(seq)],
        "the delivery came back to the online member, not to the offline one"
    );
}

/// Past the hold, a member whose writes stall before they fail is dealt one probe at
/// a time: while the probe is in the store, its later turns pass on. Without that,
/// every turn of the stall, up to its lane's cap, would wait and then fail a
/// publish. When the probe fails the hold starts again.
#[tokio::test]
async fn past_the_hold_a_member_whose_writes_stall_is_dealt_one_probe_at_a_time() {
    let mut s = solo(true);
    let (mut failing, _sound) = s.marked_pair().await;
    s.sweeps(LANE_FAILING_HOLD_TICKS);
    // The store now stalls this member's appends, and fails them when they go on.
    let release = s.store.park("failing");

    let stalled = s.publish_each(2..22).await;
    assert_eq!(
        (count(&stalled, Ended::Owed), count(&stalled, Ended::Acked)),
        (1, 19),
        "one probe waits in the store; every other turn went on: {stalled:?}"
    );
    release.send(true).unwrap();
    quiesce(&mut s.hub).await;
    assert_eq!(s.append_failures(), 2, "the probe failed");

    let held = s.publish_each(22..32).await;
    assert!(held.iter().all(|e| *e == Ended::Acked), "{held:?}");
    assert_eq!(s.append_failures(), 2, "the hold started again");
    assert!(received(&mut failing).is_empty());
}

/// Past the hold, a member whose appends still fail fast is dealt one probe. It fails
/// one publish and renews the mark, and the next hold starts: one failed publish a
/// hold, where there was one a turn.
#[tokio::test]
async fn past_the_hold_a_member_whose_appends_still_fail_is_dealt_one_probe_a_hold() {
    let mut s = solo(true);
    let (mut failing, _sound) = s.marked_pair().await;
    let mut seq = 2;
    for round in 1..=3u64 {
        s.sweeps(LANE_FAILING_HOLD_TICKS);
        let ends = s.publish_each(seq..seq + 10).await;
        seq += 10;
        assert_eq!(
            (count(&ends, Ended::Withheld), count(&ends, Ended::Acked)),
            (1, 9),
            "round {round}: one probe failed its publish; the rest went on: {ends:?}"
        );
        assert_eq!(s.append_failures(), 1 + round);
    }
    assert!(received(&mut failing).is_empty());
}

/// The first failure is not prevented, and that is the stated cost: nothing marks a
/// member until its first failed write is answered. A write that stalls before it
/// fails keeps every turn dealt to the member meanwhile, and each one fails its
/// publish when the store answers. Then the mark holds.
#[tokio::test]
async fn until_the_store_first_answers_every_turn_of_a_stalled_failing_member_fails() {
    let mut s = solo(true);
    let mut failing = s.member("failing").await;
    let _sound = s.member("sound").await;
    s.store.fail_appends("failing");
    let release = s.store.park("failing");

    let mut done = Vec::new();
    for seq in 0..10 {
        done.push(s.send("t", seq, QoS::AtLeastOnce).await.expect("gated"));
    }
    let stalled: Vec<Ended> = done.iter_mut().map(ended).collect();
    assert_eq!(
        (count(&stalled, Ended::Owed), count(&stalled, Ended::Acked)),
        (5, 5),
        "unmarked, the member takes its turns, and they wait in the store: {stalled:?}"
    );
    release.send(true).unwrap();
    quiesce(&mut s.hub).await;
    let answered: Vec<Ended> = done
        .iter_mut()
        .zip(&stalled)
        .filter(|(_, e)| **e == Ended::Owed)
        .map(|(d, _)| ended(d))
        .collect();
    assert_eq!(
        answered,
        vec![Ended::Withheld; 5],
        "each stalled turn failed its publish"
    );
    assert_eq!(s.append_failures(), 5);

    let held = s.publish_each(10..20).await;
    assert!(held.iter().all(|e| *e == Ended::Acked), "{held:?}");
    assert_eq!(s.append_failures(), 5, "then the mark held");
    assert!(received(&mut failing).is_empty());
}

/// A write the store refused for the session's queue cap is still a write the store
/// took: it says the store answers for this session, and ends the mark as a stored
/// one does.
#[tokio::test]
async fn a_queue_cap_rejection_ends_a_members_failing_mark() {
    let mut s = solo(true);
    let (mut failing, _sound) = s.marked_pair().await;
    s.subscribe("failing", "own").await;
    s.store.heal_appends("failing");
    s.store.reject_next_enqueue("failing", 1);

    let mut own = s.send("own", 100, QoS::AtLeastOnce).await.expect("gated");
    assert_ne!(ended(&mut own), Ended::Owed, "fixture: the store answered");
    let _ = received(&mut failing);
    let after = s.publish_each(2..12).await;
    assert!(after.iter().all(|e| *e == Ended::Acked), "{after:?}");
    assert_eq!(
        received(&mut failing).len(),
        5,
        "its share of the group's again, without a sweep"
    );
}

/// The outbound-id record a `QoS` 2 delivery takes after its append (ADR 0057) is a
/// write on the lane too. When it fails the member is marked, as a failed append
/// marks it.
#[tokio::test]
async fn a_failed_qos2_id_record_marks_a_share_member_as_failing() {
    let mut s = solo(true);
    let mut failing = s.member("failing").await;
    let mut sound = s.member("sound").await;
    s.subscribe_at("failing", "own", QoS::ExactlyOnce).await;
    s.store.fail_records("failing");
    let mut own = s.send("own", 900, QoS::ExactlyOnce).await.expect("gated");
    assert_eq!(
        ended(&mut own),
        Ended::Acked,
        "fixture: the append itself was stored"
    );
    assert!(
        received(&mut failing).is_empty(),
        "fixture: its id record failed, so it was not sent"
    );

    let all = s.publish_each(0..10).await;
    assert!(all.iter().all(|e| *e == Ended::Acked), "{all:?}");
    assert_eq!(
        received(&mut sound).len(),
        10,
        "every turn went to the other member"
    );
    assert!(received(&mut failing).is_empty());
    assert_eq!(s.append_failures(), 0, "no append failed");
}

/// Re-selection passes over a marked member only for one that can take the delivery
/// now. A member on a node with no link cannot, whatever its node last said of it:
/// here that node's last snapshot, which arrived after its link was lost, still has
/// it online. The delivery comes back to the marked member, whose store has
/// recovered.
#[tokio::test]
async fn re_selection_does_not_pass_a_marked_member_over_for_one_whose_node_has_no_link() {
    let mut s = solo(true);
    let mut failing = s.member("failing").await;
    let mut link = s.peer("p", &["r"]);
    let _unlinked = s.peer("q", &["r2"]);
    let q = NodeId("q".into());
    s.hub.peer_disconnected(&q, 1);
    s.hub.peer_announced_shared(
        &q,
        vec![RemoteSharedGroup {
            group: "g".into(),
            filter: "t".into(),
            members: vec![(ClientId("r2".into()), QoS::AtLeastOnce, true)],
        }],
    );
    s.store.fail_appends("failing");
    let mut first = s.send("t", 0, QoS::AtLeastOnce).await.expect("gated");
    assert_eq!(
        ended(&mut first),
        Ended::Withheld,
        "fixture: dealt here, and its append failed"
    );
    s.store.heal_appends("failing");
    let _ = received(&mut failing);

    let gone = ForwardVerdict::Refused {
        code: REFUSAL_SHARED_MEMBER_GONE,
    };
    let (end, dealt) = s.publish_answered(1, "p", &mut link, gone).await;
    assert_eq!(
        dealt, 1,
        "fixture: the deal passed the marked member's turn to the linked peer"
    );
    assert_eq!(end, Ended::Acked, "stored by the member here");
    assert_eq!(received(&mut failing), vec![payload(1)]);
}

/// A replay that finds its publish already queued for the session (#784) is a read
/// that writes nothing. It says nothing of whether writes land, so a mark it lands
/// behind stays in place.
#[tokio::test]
async fn a_replay_already_held_by_the_session_leaves_the_mark_in_place() {
    let mut s = solo(true);
    let _failing = s.member("failing").await;
    let mut sound = s.member("sound").await;
    let mut link = s.peer("p", &[]);
    s.mark("failing").await;
    s.store.heal_appends("failing");
    s.store.hold_replays("failing");

    s.run(HubCommand::RemotePublishAcked {
        node: NodeId("p".into()),
        seq: 7,
        topic: "own".into(),
        payload: Bytes::from_static(b"a-replay"),
        qos: QoS::AtLeastOnce,
        retain: false,
        message_expiry: None,
        app: AppProperties::default(),
        origin: Some(70),
        replay: true,
    })
    .await;
    let verdicts: Vec<ForwardVerdict> = std::iter::from_fn(|| link.try_recv().ok())
        .filter_map(|frame| match frame {
            PeerMessage::PublishVerdict { seq: 7, verdict } => Some(verdict),
            _ => None,
        })
        .collect();
    assert_eq!(
        verdicts,
        vec![ForwardVerdict::Reached],
        "fixture: the replay was answered from the queue it found"
    );

    let after = s.publish_each(0..10).await;
    assert!(after.iter().all(|e| *e == Ended::Acked), "{after:?}");
    assert_eq!(
        received(&mut sound).len(),
        10,
        "the marked member's turns still passed on"
    );
    assert_eq!(
        s.append_failures(),
        1,
        "the store was asked to write nothing more"
    );
}

/// Re-selection reads the mark by what the delivery owes, as the deal does. A member
/// granted `QoS` 0 owes no append, so a delivery a peer refused can still be
/// re-selected onto it while its lane is marked: it is not dropped from the
/// candidates for a member whose writes land.
#[tokio::test]
async fn re_selection_keeps_a_marked_member_that_owes_no_append_among_its_candidates() {
    // Global rotation, so the deal reaches the peer's member.
    let mut s = solo(false);
    let mut granted0 = s.session("granted0").await;
    s.subscribe_at("granted0", GROUP_FILTER, QoS::AtMostOnce)
        .await;
    let mut sound = s.member("sound").await;
    let mut link = s.peer("p", &["r"]);
    s.mark("granted0").await;
    let brownout = ForwardVerdict::Refused {
        code: PublishRefusal::Brownout.wire_code(),
    };

    let mut refused = Vec::new();
    for seq in 0..12 {
        let (end, dealt) = s.publish_answered(seq, "p", &mut link, brownout).await;
        assert_eq!(end, Ended::Acked, "publish {seq}");
        if dealt > 0 {
            refused.push(payload(seq));
        }
    }
    let to_granted0 = received(&mut granted0);
    assert_eq!(
        to_granted0.len() + received(&mut sound).len(),
        12,
        "each publish once"
    );
    assert!(
        refused.len() >= 3,
        "fixture: the rotation reached the peer's member: {refused:?}"
    );
    assert!(
        refused.iter().any(|m| to_granted0.contains(m)),
        "a publish the peer refused was re-selected onto the member granted QoS 0: \
         refused {refused:?}, granted0 got {to_granted0:?}"
    );
    assert_eq!(s.append_failures(), 1);
}
