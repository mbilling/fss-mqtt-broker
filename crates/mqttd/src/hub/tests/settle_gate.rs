//! Behavioural proofs for issue #613 wave A: the settle gate (item 2.1, AS
//! REDESIGNED under CORRECTION 1), the durable-plane gate on the periodic
//! inherited-session scan (item 2.2), and the interest-authoritative liveness
//! backstop's own constant (item 2.6).
//!
//! **Why these are in-crate and not under `crates/mqttd/tests/`.** Item 2.1's
//! whole claim is that the ACK and the settle work set stopped being one fact:
//! a publish may be answered and STILL owe the settle pass a re-delivery and a
//! re-route. The only honest observables for that are `PendingPublish`'s two
//! flags (`awaiting_settle`, `ack_awaits_settle`) and `ack_released()`, all
//! `pub(super)`, plus `Hub::routing_unsettled()`, which is private. An
//! integration test links the library built WITHOUT `cfg(test)` and can see
//! none of them; it could only assert "the ack arrived", which is exactly the
//! half that the original (unsound) spec also produced — while silently
//! deleting the replay. A test that cannot tell those two apart is the
//! non-fix-certifying test this wave was warned about.
//!
//! **No clock anywhere in this file.** The hub is driven WITHOUT its actor (the
//! `tests/qos2_retirement.rs` precedent): commands go through `Hub::dispatch`
//! directly, the hub's own self-queue is pumped to quiescence by [`quiesce`],
//! and the sweep is called as the plain `async fn` it is. Nothing sleeps,
//! nothing polls a deadline, and no assertion is a duration — every one is a
//! state read or a count taken at a point where no work is left to do.

use super::*;
use crate::hub::{EXPIRY_RECONCILE_EVERY, INTEREST_AUTHORITATIVE_BACKSTOP_TICKS};
use mqtt_core::Subscription;

/// Item 2.6's other half, enforced at COMPILE time rather than in a test body:
/// the backstop is a degraded-node DEADLINE, and the whole point of giving it
/// its own constant was that it stopped being the reconcile CADENCE. Setting it
/// back to 30 would make the item a rename, and this refuses to build.
const _: () = assert!(
    INTEREST_AUTHORITATIVE_BACKSTOP_TICKS < EXPIRY_RECONCILE_EVERY,
    "INTEREST_AUTHORITATIVE_BACKSTOP_TICKS must stay strictly shorter than the \
     reconcile cadence it used to borrow (issue #613 item 2.6)"
);

/// The hub under test plus the store it was built on, so a test can read what
/// actually landed in an offline session's durable queue.
struct Fix {
    hub: Hub,
    store: Arc<MemorySessionStore>,
    /// Outbound meters for the attached clients. Held for the fixture's life:
    /// dropping a meter is how a connection reports itself gone, and
    /// `reap_closed_outbounds` would then take the subscriber out from under
    /// the very fan-out being measured.
    meters: Vec<crate::hub::OutboundMeter>,
}

/// A CLUSTERED hub with NO placement.
///
/// That combination is deliberate and is what makes every assertion below a
/// statement about the settle gate rather than about the mesh cache:
///   * `clustered()` is true via `cluster_configured`, so `routing_unsettled()`
///     is not short-circuited to `false` (hub/mod.rs, `clustered`);
///   * `mesh_fingerprint()` is `None`, so `mesh_whole()`/`mesh_settled()` are
///     unconditionally true — the mesh terms of `routing_unsettled()` are held
///     OUT of these tests, and the only live terms are the ones item 2.1 is
///     about (`takeover_reconcile_ticks`, `interest_authoritative`,
///     `last_scan_complete`);
///   * `owns_session` answers `true` for every client, so an inherited session
///     really is materialised by `inherit_sessions` rather than skipped as
///     another node's.
fn clustered_fixture() -> Fix {
    let store = Arc::new(MemorySessionStore::new());
    let (mut hub, _tx) = Hub::with_config(
        NodeId("settle-gate".into()),
        store.clone() as Arc<dyn SessionStore>,
    );
    hub.set_cluster_configured();
    Fix {
        hub,
        store,
        meters: Vec::new(),
    }
}

/// A clustered hub whose mesh can never be WHOLE: one membership-alive peer
/// that has no link and never will.
///
/// Used only by the item 2.6 test, and for one reason: `inherit_sessions` flips
/// `interest_authoritative` on the first COMPLETE scan over a WHOLE mesh, and
/// `MemorySessionStore::all_sessions` always answers complete. Holding the mesh
/// broken is the clock-free way to keep that door shut, so the backstop is the
/// only thing left that can open it — which is what the test is measuring.
fn partitioned_fixture() -> Fix {
    let store = Arc::new(MemorySessionStore::new());
    let mut placement = Placement::new(NodeId("settle-gate".into()), DEFAULT_REPLICAS);
    placement.observe(
        &NodeId("unreachable".into()),
        MemberState::Alive,
        "127.0.0.1:7100",
        None,
    );
    let (hub, _tx) = Hub::with_config_and_placement(
        NodeId("settle-gate".into()),
        store.clone() as Arc<dyn SessionStore>,
        Some(Arc::new(RwLock::new(placement))),
    );
    Fix {
        hub,
        store,
        meters: Vec::new(),
    }
}

/// Drive the hub to a QUIESCENT point without its actor.
///
/// `Hub::dispatch` is the only thing `run()`'s command arm does, but several
/// handlers finish off-loop and report back through the hub's own `self_tx`:
/// session recovery (`SessionRecovered`), the append lanes (`AppendDone`) and
/// the inherited-session scan (`InheritedSessions`). Pumping `hub.rx` here is
/// what `run()` would have done, minus the sweep timer — so the tests keep
/// direct access to hub state while still exercising the real handlers.
///
/// Bounded and yield-driven, never timed: each round drains everything queued
/// and then yields so the spawned tasks can produce more. It returns once
/// `IDLE_ROUNDS` consecutive rounds have produced nothing — more than one,
/// because an off-loop completion takes several polls to travel (the lane
/// worker is woken, its store future resolves, then it sends), and returning on
/// the first quiet round would be a race dressed up as a quiescence check.
pub(in crate::hub) async fn quiesce(hub: &mut Hub) {
    const IDLE_ROUNDS: u32 = 8;
    let mut idle = 0;
    for _ in 0..256 {
        let mut progressed = false;
        while let Ok(cmd) = hub.rx.try_recv() {
            hub.dispatch(cmd).await;
            progressed = true;
        }
        tokio::task::yield_now().await;
        idle = if progressed || !hub.rx.is_empty() {
            0
        } else {
            idle + 1
        };
        if idle >= IDLE_ROUNDS {
            return;
        }
    }
    panic!("hub did not quiesce: its self-queue kept producing work for 256 rounds");
}

impl Fix {
    async fn dispatch(&mut self, cmd: HubCommand) {
        self.hub.dispatch(cmd).await;
        quiesce(&mut self.hub).await;
    }

    /// Attach an ONLINE, CLEAN-session subscriber and subscribe it to `filter`.
    ///
    /// Clean-session on purpose: `is_persistent` is then false, so
    /// `deliver_to_client` takes the direct-send branch instead of the off-loop
    /// append lane, `appends_outstanding` stays 0, and the only thing that can
    /// still be holding this publish's ack is the settle gate. That is what
    /// makes "the ack resolved" a statement about item 2.1 and nothing else.
    async fn subscriber(&mut self, client: &str, filter: &str, conn_id: u64) {
        let (otx, _orx) = mpsc::unbounded_channel::<Box<crate::hub::Outgoing>>();
        let (outbound, meter) = Outbound::new(otx);
        self.meters.push(meter);
        let (reply, wait) = oneshot::channel();
        self.dispatch(HubCommand::Attach {
            client: ClientId(client.into()),
            admission: Box::new(admission(client)),
            conn_id,
            clean_start: true,
            session_expiry: 0,
            receive_maximum: u16::MAX,
            will: None,
            outbound,
            reply,
        })
        .await;
        assert!(
            matches!(wait.await, Ok(AttachOutcome::Present(false))),
            "the fixture's subscriber must attach cleanly"
        );
        let (reply, wait) = oneshot::channel();
        self.dispatch(HubCommand::Subscribe {
            client: ClientId(client.into()),
            filters: vec![(filter.into(), QoS::AtLeastOnce)],
            no_local_filters: Vec::new(),
            sub_id: None,
            rap_filters: Vec::new(),
            retain_handling: vec![0],
            reply: Some(reply),
        })
        .await;
        assert_eq!(wait.await.unwrap(), vec![true], "the subscribe must grant");
    }

    /// A GATED `QoS` 1 publish: `done` is `Some`, so `register_pending` runs and
    /// the returned receiver IS the publisher's acknowledgement.
    async fn publish_gated(&mut self, topic: &str) -> oneshot::Receiver<PublishOutcome> {
        let (done, wait) = oneshot::channel();
        self.dispatch(HubCommand::Publish {
            topic: topic.into(),
            payload: Bytes::from_static(b"settle-gate"),
            qos: QoS::AtLeastOnce,
            retain: false,
            message_expiry: None,
            app: AppProperties::default(),
            done: Some(done),
            v5: true,
            publisher: None,
            credit: None,
        })
        .await;
        wait
    }

    /// The one pending publish's id. Every test here registers exactly one.
    fn only_pending(&self) -> u64 {
        let ids: Vec<u64> = self.hub.pending_publishes.keys().copied().collect();
        assert!(
            !ids.is_empty(),
            "the pending-publish ledger is EMPTY: this publish's entry was \
             retired together with its acknowledgement, so \
             `settle_pending_publishes` can never re-deliver or re-route it. \
             Every delivery to a session the takeover scan materialises during \
             this window is then silently lost — no compile error, no other \
             failing test (#613 CORRECTION 1)"
        );
        assert_eq!(ids.len(), 1, "fixture invariant: one pending publish");
        ids[0]
    }

    /// Put a durable session into the STORE only — never through the hub — so
    /// the hub learns about it exclusively from an inherited-session scan. This
    /// is the session that exists in exhibit ⑥: handed over by a takeover, with
    /// subscriptions this node has not yet materialised.
    async fn store_only_session(&self, client: &str, filter: &str) {
        let c = ClientId(client.into());
        self.store.ensure_session(&c).await.unwrap();
        self.store
            .set_subscriptions(
                &c,
                &[Subscription {
                    filter: filter.into(),
                    max_qos: QoS::AtLeastOnce,
                    no_local: false,
                    sub_id: None,
                }],
            )
            .await
            .unwrap();
    }

    /// Deliver the result of an inherited-session scan, exactly as the real scan
    /// task does (`spawn_inherited_session_scan` -> `HubCommand::InheritedSessions`).
    /// `inherit_sessions` is `settle_pending_publishes`'s only caller in the tree,
    /// and this command is the only way to reach it — which is why every replay
    /// and re-route assertion below is taken after one of these and never after a
    /// `RemoteInterest` or a sweep.
    async fn scan_lands(&mut self, clients: &[&str], complete: bool) {
        let mut sessions = Vec::new();
        for c in clients {
            let id = ClientId((*c).into());
            let subs = self.store.subscriptions(&id).await.unwrap();
            sessions.push(mqtt_storage::ScannedSession::new(id, subs, None));
        }
        self.dispatch(HubCommand::InheritedSessions {
            sessions,
            complete,
            unread: Vec::new(),
            unread_total: 0,
            enumerated: true,
        })
        .await;
    }

    async fn queued(&self, client: &str) -> Vec<mqtt_storage::QueuedMessage> {
        self.store
            .pending(&ClientId(client.into()), 0, 10)
            .await
            .unwrap()
    }
}

/// `Err(Empty)` is the only honest reading of "the ack is still held": the
/// sender is alive inside `pending_publishes`, so the answer is neither given
/// nor withheld. `Err(Closed)` means the entry was DROPPED, which is a withhold
/// — a different outcome that must never be allowed to pass as a hold.
fn held(rx: &mut oneshot::Receiver<PublishOutcome>) -> bool {
    matches!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty))
}

// ---------------------------------------------------------------------------
// Item 2.1 — the settle gate, as redesigned under CORRECTION 1.
// ---------------------------------------------------------------------------

/// **(a) The item's own claim.** A gated `QoS` 1 publish that REACHED a local
/// subscriber is acknowledged even though this node's routing view is
/// admittedly unsettled. Evidence releases the ack; the window does not have to
/// close first.
///
/// Fails before item 2.1: `register_pending` sets `awaiting_settle` from
/// `routing_unsettled()` alone, before the fan-out has run, and the completion
/// test contained `!p.awaiting_settle` — so this ack was held until the window
/// closed, whatever the fan-out found.
#[tokio::test]
async fn an_unsettled_view_releases_the_ack_of_a_publish_that_reached_a_subscriber() {
    let mut fix = clustered_fixture();
    fix.subscriber("live", "settle/matched", 1).await;
    assert!(
        fix.hub.routing_unsettled(),
        "fixture invariant: the routing view must be unsettled, or this test \
         asserts nothing"
    );

    let mut ack = fix.publish_gated("settle/matched").await;

    assert_eq!(
        ack.try_recv(),
        Ok(PublishOutcome::Accepted),
        "a gated QoS 1 publish that matched a local subscriber is still being \
         held by the settle gate: the ack is being decided at registration, \
         before the fan-out, instead of against what the fan-out found (#613 \
         item 2.1)"
    );
}

/// **(b) The guard that the relaxation was not implemented by deleting the
/// gate.** A fan-out that reached NOBODY, on a view this node admits is
/// incomplete, is still held — and released, as `Accepted`, only once the
/// window closes.
///
/// This one passes both before and after by design, and it is not offered as
/// the proof of 2.1. It is the discriminator against the wrong fix: any
/// implementation that clears `ack_awaits_settle` unconditionally rather than
/// against evidence trips its first assertion, and any implementation that
/// forgets to clear it at `window_over` trips its last.
#[tokio::test]
async fn a_zero_match_publish_still_holds_its_ack_on_an_unsettled_view() {
    let mut fix = clustered_fixture();
    assert!(fix.hub.routing_unsettled());

    let mut ack = fix.publish_gated("settle/nobody").await;
    let id = fix.only_pending();

    assert!(
        held(&mut ack),
        "a ZERO-match gated publish was acked while the routing view was \
         unsettled: an Accepted released against no recorded evidence (ADR \
         0042 T9 exhibit ⑥)"
    );
    let p = &fix.hub.pending_publishes[&id];
    assert!(
        p.ack_awaits_settle,
        "the ack hold must be the thing holding it"
    );
    assert!(p.awaiting_settle, "and it is still in the settle work set");
    assert!(!p.ack_released());

    // Close the window: a complete scan over a whole mesh makes interest
    // authoritative, and nothing else is left unsettled once the boot window's
    // ticks are spent.
    fix.hub.takeover_reconcile_ticks = 0;
    fix.scan_lands(&[], true).await;
    assert!(
        !fix.hub.routing_unsettled(),
        "fixture invariant: the window must actually be closed"
    );

    assert_eq!(
        ack.try_recv(),
        Ok(PublishOutcome::Accepted),
        "the window closed and the held ack was never released: `window_over` \
         must clear BOTH holds, or a zero-evidence publish is never answered \
         at all"
    );
    assert!(
        !fix.hub.pending_publishes.contains_key(id),
        "with both holds clear and no obligation outstanding the entry retires"
    );
}

/// **THE CORRECTION-1 REGRESSION TEST.** The ack leaves early; the REPLAY
/// OBLIGATION does not.
///
/// One already-attached local subscriber makes the fan-out evidence-bearing, so
/// the publisher is answered inside the same dispatch. A second session exists
/// only in the store, subscribed to the same topic, and is materialised on this
/// node exclusively by the inherited-session scan — the exhibit ⑥ session. The
/// test asserts that after the early ack the entry is STILL in
/// `settle_pending_publishes`'s work set, and that when the scan lands the
/// message really is enqueued for that session.
///
/// Fails against the ORIGINAL (cancelled) 2.1 spec, which set
/// `awaiting_settle: false` at registration and re-armed it only for a
/// zero-match fan-out: `pending_local_done -> try_complete_pending` would then
/// remove the entry on the same dispatch, `settle_pending_publishes` would
/// never see it, and the inherited session's queue would be empty here — with
/// no compile error and no other failing test to say so. Fails against today's
/// pre-#613 code on its first assertion, where the ack is held for the whole
/// window.
#[tokio::test]
async fn an_early_acked_publish_still_replays_to_a_session_the_scan_materialises() {
    let mut fix = clustered_fixture();
    fix.subscriber("live", "settle/x", 1).await;
    fix.store_only_session("inherited", "settle/x").await;
    assert!(
        fix.hub.routing_unsettled(),
        "fixture invariant: the takeover window must be open"
    );
    assert!(
        !fix.hub.has_materialized_subs(&ClientId("inherited".into())),
        "fixture invariant: the inherited session must be unknown to the hub \
         until the scan lands — otherwise the original fan-out reaches it and \
         the replay proves nothing"
    );

    let mut ack = fix.publish_gated("settle/x").await;
    let id = fix.only_pending();

    // Half one: item 2.1's win.
    assert_eq!(
        ack.try_recv(),
        Ok(PublishOutcome::Accepted),
        "the matched fan-out is evidence; the ack must not wait for the window"
    );
    assert!(
        fix.queued("inherited").await.is_empty(),
        "fixture invariant: the ORIGINAL fan-out cannot have reached a session \
         this node does not yet route"
    );

    // Half two: CORRECTION 1. The entry survives its own acknowledgement,
    // because the settle pass still owes this publish a re-delivery.
    let p = fix.hub.pending_publishes.get(id).expect(
        "the ledger entry must OUTLIVE its ack: releasing the ack must \
                 not remove the publish from settle_pending_publishes's work \
                 set, or every delivery to a session materialised during this \
                 window is silently lost (#613 CORRECTION 1)",
    );
    assert!(
        p.awaiting_settle,
        "the replay obligation must be untouched by the ack release"
    );
    assert!(
        !p.ack_awaits_settle,
        "only the ACK hold may be cleared by fan-out evidence"
    );
    assert!(p.ack_released(), "and it was cleared by answering, once");

    // The scan lands and materialises the session. `complete: false` keeps the
    // window open, so this asserts the REPLAY alone, with the entry's retirement
    // still pending.
    fix.scan_lands(&["inherited"], false).await;

    let queued = fix.queued("inherited").await;
    assert_eq!(
        queued.len(),
        1,
        "the settle pass did not re-deliver to the session it had just \
         materialised: the acknowledged publish was dropped from the settle \
         work set (#613 CORRECTION 1). Queue: {queued:?}"
    );
    assert_eq!(queued[0].message.topic, "settle/x");
    assert_eq!(&queued[0].message.payload[..], b"settle-gate");

    // And the publisher is answered exactly once: the replay is a broker-side
    // obligation with nobody left waiting on it.
    assert_eq!(
        ack.try_recv(),
        Err(oneshot::error::TryRecvError::Closed),
        "nothing further may be sent to a publisher already answered"
    );

    // Finally, the window closes and the entry retires.
    fix.hub.takeover_reconcile_ticks = 0;
    fix.scan_lands(&["inherited"], true).await;
    assert!(
        !fix.hub.pending_publishes.contains_key(id),
        "at window close an answered entry with no outstanding obligation retires"
    );
}

/// The RE-ROUTE half of the same work set. A publish acked early against a
/// local match still re-routes to a peer that advertises matching interest
/// AFTER its fan-out — the takeover successor re-gossiping the filters it just
/// inherited (exhibit ⑤).
///
/// Fails against the original 2.1 spec for a structural reason worth stating:
/// the entry would already be gone, `reroute_candidates(id)` returns
/// `Vec::new()` for an absent id, and `register_forward` bails at its
/// `get_mut(&id)` guard — so the forward is silently never sent, with no error
/// anywhere. Note that a `HubCommand::RemoteInterest` on a link the peer has
/// already announced on re-routes nothing itself: `settle_pending_publishes` is
/// the only path that does, which is what makes this a statement about the work
/// set. (The FIRST snapshot on a link does re-route, since ADR 0087 — what is
/// held goes out in publish order as the link opens — so the successor here has
/// announced once before the publish.)
#[tokio::test]
async fn an_early_acked_publish_still_re_routes_to_a_peer_that_advertises_interest_later() {
    let mut fix = clustered_fixture();
    fix.subscriber("live", "settle/r", 1).await;

    let (peer_tx, mut peer_rx): (PeerOutbound, _) = mpsc::unbounded_channel();
    fix.dispatch(HubCommand::PeerConnected {
        node: NodeId("successor".into()),
        conn_id: 1,
        ctl: peer_tx.clone(),
        tx: peer_tx,
        cert_serial: None,
        cert_ends: crate::hub::LinkCertEnds::default(),
        proto: mqtt_cluster::peer::PROTO_MAX,
        depth: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    })
    .await;
    // The successor says what it routes, first thing on its link: nothing yet.
    fix.dispatch(HubCommand::RemoteInterest {
        node: NodeId("successor".into()),
        conn_id: Some(1),
        filters: Vec::new(),
        complete: true,
    })
    .await;

    let mut ack = fix.publish_gated("settle/r").await;
    let id = fix.only_pending();
    assert_eq!(ack.try_recv(), Ok(PublishOutcome::Accepted));
    assert!(
        fix.hub.pending_publishes[&id].awaiting.is_empty(),
        "fixture invariant: no peer advertised interest at fan-out time"
    );
    while peer_rx.try_recv().is_ok() {} // drop the link-up gossip

    // The successor materialises the inherited subscriber and re-advertises.
    fix.dispatch(HubCommand::RemoteInterest {
        node: NodeId("successor".into()),
        conn_id: None,
        filters: vec!["settle/r".into()],
        complete: true,
    })
    .await;
    assert!(
        fix.hub.pending_publishes[&id].awaiting.is_empty(),
        "fixture invariant: a later RemoteInterest alone must not re-route — only \
         the settle pass does, which is what this test is about"
    );

    fix.scan_lands(&[], false).await;

    let entry = fix
        .hub
        .pending_publishes
        .get(id)
        .expect("the entry must still be here to be re-routed at all (#613 CORRECTION 1)");
    assert_eq!(
        entry.awaiting.len(),
        1,
        "the settle pass did not re-route an already-acked publish to the peer \
         that advertised interest after its fan-out"
    );
    assert_eq!(
        entry.awaiting.values().next().unwrap().node,
        NodeId("successor".into())
    );
    let mut acked_forwards = 0;
    while let Ok(frame) = peer_rx.try_recv() {
        match frame {
            PeerMessage::PublishAcked { .. } => acked_forwards += 1,
            // A re-route is marked as one on a proto-12 link (#784), so the
            // successor skips a session that already holds this publish.
            PeerMessage::PublishAckedTagged { replay, .. } => {
                assert!(replay, "a settle-pass re-route must carry replay = true");
                acked_forwards += 1;
            }
            _ => {}
        }
    }
    assert_eq!(
        acked_forwards, 1,
        "the obligation was recorded but no frame reached the peer"
    );
}

// ---------------------------------------------------------------------------
// Item 2.2 — the periodic inherited-session scan is gated on a durable plane.
// ---------------------------------------------------------------------------

/// Drive one sweep and let the scan it may have spawned complete, so the next
/// sweep is not suppressed by `inherited_scan_inflight`. `complete` decides
/// whether the landing scan is allowed to settle `interest_authoritative`.
async fn sweep_once(fix: &mut Fix, complete: bool) {
    fix.hub.sweep_expired_sessions().await;
    quiesce(&mut fix.hub).await;
    if fix.hub.inherited_scan_inflight {
        // The scan task's result reaches the hub through `self_tx`; the fixture
        // stands in for it so that "a scan ran" is counted once per tick rather
        // than once per test.
        fix.dispatch(HubCommand::InheritedSessions {
            sessions: Vec::new(),
            complete,
            unread: Vec::new(),
            unread_total: 0,
            enumerated: true,
        })
        .await;
    }
}

fn scans(fix: &Fix) -> usize {
    fix.hub
        .probe
        .scans_started
        .load(std::sync::atomic::Ordering::Relaxed)
}

/// With the durable plane OFF, the inherited-session scan runs for the takeover
/// window and then NEVER AGAIN — in particular not on the slow
/// `EXPIRY_RECONCILE_EVERY` cadence. Without a durable plane the store is local,
/// so its contents cannot have been inherited from anywhere and the scan can
/// only ever re-enumerate what this process already holds.
///
/// Fails before item 2.2: the periodic arm had no `durable_plane.is_some()`
/// gate, so sweep 30 spawned a full `all_sessions()` enumeration and the count
/// at 40 ticks is one higher than the count at 12.
#[tokio::test]
async fn no_periodic_inherited_scan_runs_without_a_durable_plane() {
    let mut fix = clustered_fixture();
    assert!(
        fix.hub.durable_plane.is_none(),
        "fixture invariant: no durable plane"
    );

    // The boot takeover window. The arm that spends it is deliberately NOT
    // gated — arming it at all already means something moved — so it must still
    // scan on each of its ticks. Read from the hub rather than written as a
    // literal, so retuning the window is not a spurious failure here.
    let window = usize::from(fix.hub.takeover_reconcile_ticks);
    assert!(window > 0, "fixture invariant: a boot window to spend");
    for _ in 0..(window + 4) {
        sweep_once(&mut fix, true).await;
    }
    let after_window = scans(&fix);
    assert_eq!(
        after_window, window,
        "the takeover window must still scan on each of its ticks, and exactly once each"
    );

    // Past sweep 30, where `expiry_reconcile_tick % EXPIRY_RECONCILE_EVERY == 0`.
    for _ in (window + 4)..(EXPIRY_RECONCILE_EVERY as usize + 10) {
        sweep_once(&mut fix, true).await;
    }
    assert_eq!(
        scans(&fix),
        after_window,
        "a periodic inherited-session scan ran with the durable plane OFF: the \
         reconcile-cadence arm is not gated the way rehome_misplaced_sessions \
         already is (#613 item 2.2)"
    );
}

// ---------------------------------------------------------------------------
// Item 2.6 — the interest-authoritative backstop has its own constant.
// ---------------------------------------------------------------------------

/// A node whose session scans never complete must not hide its live clients
/// from the cluster forever. The backstop that forces its interest gossip
/// authoritative fires at `INTEREST_AUTHORITATIVE_BACKSTOP_TICKS` — its own
/// deadline, not the reconcile CADENCE it used to borrow.
///
/// Fails before item 2.6: the comparison read `EXPIRY_RECONCILE_EVERY` (30), so
/// at tick `INTEREST_AUTHORITATIVE_BACKSTOP_TICKS` (10) nothing had fired and
/// the second assertion trips. The `<` assertion is the guard against the
/// constant being quietly set back to the cadence's value, which would make the
/// item a rename.
#[tokio::test]
async fn the_interest_authoritative_backstop_fires_on_its_own_constant() {
    let mut fix = partitioned_fixture();
    assert!(
        !fix.hub.mesh_whole(),
        "fixture invariant: the mesh must stay broken, or a completing scan \
         settles the flag and the backstop is never the thing under test"
    );
    for tick in 1..INTEREST_AUTHORITATIVE_BACKSTOP_TICKS {
        sweep_once(&mut fix, false).await;
        assert!(
            !fix.hub.interest_authoritative,
            "the backstop fired early, on tick {tick} of \
             {INTEREST_AUTHORITATIVE_BACKSTOP_TICKS}"
        );
    }

    sweep_once(&mut fix, false).await;
    assert!(
        fix.hub.interest_authoritative,
        "the interest-authoritative backstop did not fire at \
         INTEREST_AUTHORITATIVE_BACKSTOP_TICKS ({INTEREST_AUTHORITATIVE_BACKSTOP_TICKS}): \
         it is still counting against the reconcile cadence (#613 item 2.6)"
    );
}

// ---------------------------------------------------------------------------
// Item 2.2 follow-up — the two liveness holes gating the periodic scan opened.
//
// `settle_pending_publishes` had exactly one production caller (the tail of
// `inherit_sessions`), and `last_scan_complete` has exactly one writer (the
// same function). Both therefore depended on a scan LANDING. Item 2.2 gated the
// only periodic arm that spawns one on `durable_plane.is_some()`, which on a
// clustered NON-DURABLE node (scale-rig lanes B/C; any cluster on clean
// sessions) leaves a held PUBACK with nothing to release it — for the life of
// the process, not for 30 seconds.
// ---------------------------------------------------------------------------

/// A held ack must retire on the SWEEP once the window closes, even though no
/// scan ever lands again.
///
/// The publish is registered while the view is unsettled, so it carries
/// `ack_awaits_settle`. The window is then closed by hand — every term of
/// `routing_unsettled()` cleared — without a scan, which is reachable in
/// production: the item 2.6 backstop forces `interest_authoritative` true on
/// its own deadline and neither spawns a scan nor arms the takeover window.
///
/// Fails before this fix: `sweep_expired_sessions` never called
/// `settle_pending_publishes`, so with no durable plane and the takeover window
/// spent there was no caller left at all and `try_recv` still reads `Empty`.
#[tokio::test]
async fn a_held_ack_retires_on_the_sweep_when_the_window_closes_without_a_scan() {
    let mut fix = clustered_fixture();
    assert!(
        fix.hub.durable_plane.is_none(),
        "fixture invariant: no durable plane, so the periodic scan arm is gated"
    );
    assert!(fix.hub.routing_unsettled());

    let mut ack = fix.publish_gated("settle/nobody").await;
    let id = fix.only_pending();
    assert!(
        held(&mut ack) && fix.hub.pending_publishes[&id].ack_awaits_settle,
        "fixture invariant: a zero-match publish must start out held"
    );

    // Close every term of `routing_unsettled()` WITHOUT landing a scan.
    fix.hub.takeover_reconcile_ticks = 0;
    fix.hub.interest_authoritative = true;
    fix.hub.last_scan_complete = true;
    assert!(
        !fix.hub.routing_unsettled(),
        "fixture invariant: the window must actually be closed"
    );

    let before = scans(&fix);
    sweep_once(&mut fix, true).await;
    assert_eq!(
        scans(&fix),
        before,
        "fixture invariant: this test is about the sweep releasing the hold, so \
         no scan may run — if one did, it would release the ack for the wrong \
         reason and the assertion below would not discriminate"
    );

    assert_eq!(
        ack.try_recv(),
        Ok(PublishOutcome::Accepted),
        "the routing view settled and a full sweep tick ran, but the held ack \
         was never released: `settle_pending_publishes` has no driver other \
         than a landing scan, and item 2.2 gated the only periodic one off on a \
         node with no durable plane (#613 item 2.2 follow-up)"
    );
    assert!(
        !fix.hub.pending_publishes.contains_key(id),
        "both holds clear and no obligation outstanding: the entry retires"
    );
}

/// An INCOMPLETE scan must still be retried on a node with no durable plane.
///
/// `last_scan_complete` is seeded `false`, is a term of `routing_unsettled()`,
/// and is written only when a scan lands. So a boot scan that lands incomplete
/// (a store enumeration that errored, a quorum read that timed out) can only be
/// repaired by another scan. Item 2.2 removed the retry; the liveness half of
/// its gate puts it back without paying for it on a healthy node.
///
/// Fails before this fix: past the takeover window the periodic arm reads
/// `self.durable_plane.is_some()` alone, so the count never moves again and the
/// node routes with a permanently unsettled view.
#[tokio::test]
async fn an_incomplete_scan_is_retried_on_a_node_with_no_durable_plane() {
    let mut fix = clustered_fixture();
    assert!(fix.hub.durable_plane.is_none());

    // Spend the takeover window.
    let window = usize::from(fix.hub.takeover_reconcile_ticks);
    assert!(window > 0, "fixture invariant: a boot window to spend");
    for _ in 0..window {
        sweep_once(&mut fix, true).await;
    }
    let after_window = scans(&fix);

    // Now put the hub in the state a scan that landed INCOMPLETE leaves behind.
    // Set directly rather than driven: `inherit_sessions` writes exactly this
    // one field from its `complete` argument (hub/mod.rs, `last_scan_complete`),
    // and this fixture's `MemorySessionStore::all_sessions` can never answer
    // anything but complete — so driving it would mean substituting a failing
    // store, which tests the store, not the gate.
    fix.hub.last_scan_complete = false;
    assert!(
        fix.hub.routing_unsettled(),
        "fixture invariant: an incomplete scan leaves the view unsettled with \
         no other term able to clear it"
    );

    // Past the reconcile cadence, with the window spent.
    for _ in window..(EXPIRY_RECONCILE_EVERY as usize + 10) {
        sweep_once(&mut fix, false).await;
    }
    assert!(
        scans(&fix) > after_window,
        "a clustered node whose scan landed INCOMPLETE never retried it: \
         `last_scan_complete` is written only by a landing scan and is a term \
         of `routing_unsettled()`, so every zero-match gated publish is held \
         for the life of the process (#613 item 2.2 follow-up)"
    );

    // And the retry is what repairs the view.
    sweep_once(&mut fix, true).await;
    assert!(
        fix.hub.last_scan_complete && !fix.hub.routing_unsettled(),
        "a scan that lands COMPLETE must settle the view again"
    );
}

/// The healthy case item 2.2 was actually about is unchanged: a settled,
/// non-durable node still never pays for `all_sessions()`.
///
/// This is the control for the test above — without it, the liveness condition
/// could be widened to "always" and nothing would notice.
#[tokio::test]
async fn a_settled_node_with_no_durable_plane_still_skips_the_periodic_scan() {
    let mut fix = clustered_fixture();
    fix.hub.takeover_reconcile_ticks = 0;
    fix.hub.interest_authoritative = true;
    fix.hub.last_scan_complete = true;
    assert!(!fix.hub.routing_unsettled());

    let before = scans(&fix);
    for _ in 0..(EXPIRY_RECONCILE_EVERY as usize + 10) {
        sweep_once(&mut fix, true).await;
    }
    assert_eq!(
        scans(&fix),
        before,
        "item 2.2's saving was given back: a SETTLED node with no durable plane \
         paid for a periodic `all_sessions()` enumeration that cannot find \
         anything it does not already hold"
    );
}

// ---------------------------------------------------------------------------
// The retire step can never withhold (found by the merge with main, 3571682).
//
// Item 2.1 split one settle flag into two, and `try_complete_pending` retired an
// entry as soon as `awaiting_settle` was false, trusting that `ack_awaits_settle`
// could only be true when `awaiting_settle` was too. The retained RESTORE path
// cleared `awaiting_settle` alone, so every restore on an unsettled clustered
// node retired its entry with the ack still held: the sender was dropped unsent
// and `a_live_cluster_export_restores_sessions_retained_and_acked_facts` failed
// deterministically with "never answered by the hub".
// ---------------------------------------------------------------------------

/// Register one gated publish directly, as the restore path does — no fan-out,
/// so `publish()` never gets to clear the ack hold on evidence.
fn register_direct(fix: &mut Fix, topic: &str) -> (u64, oneshot::Receiver<PublishOutcome>) {
    let (done, rx) = oneshot::channel();
    let id = fix.hub.register_pending(
        done,
        topic,
        &Bytes::from_static(b"restored"),
        QoS::AtLeastOnce,
        true,
        None,
        &AppProperties::default(),
    );
    (id, rx)
}

/// The structural guard: an entry whose ack is still held is never retired,
/// whatever cleared its replay flag. It stays visible instead — in the ledger,
/// and to the cap — rather than vanishing as a silent withhold.
///
/// Fails without `&& p.ack_released()` in `try_complete_pending`'s retire step:
/// the entry is removed and the publisher's receiver reads `Closed`.
#[tokio::test]
async fn an_entry_whose_ack_is_still_held_is_never_retired() {
    let mut fix = clustered_fixture();
    assert!(
        fix.hub.routing_unsettled(),
        "fixture: the ack hold must engage"
    );
    let (id, mut rx) = register_direct(&mut fix, "restore/guard");
    {
        let p = fix.hub.pending_publishes.get_mut(id).unwrap();
        assert!(p.ack_awaits_settle, "fixture: registered while unsettled");
        p.local_done = true;
        // The defect's exact shape: ONE flag cleared, by hand.
        p.awaiting_settle = false;
    }
    fix.hub.try_complete_pending(id);
    assert!(
        fix.hub.pending_publishes.get(id).is_some(),
        "an entry was retired with its ack still held"
    );
    assert!(
        held(&mut rx),
        "the publisher's sender was dropped unsent: a SILENT withhold"
    );
}

/// The restore's own sequence, through the method that clears both holds: its
/// answer must arrive, on an unsettled node, without waiting for a settle that
/// no publish will ever trigger.
///
/// Fails if `leave_settle_window` ever clears only one flag: the guard above
/// keeps the entry, and the receiver stays `Empty` instead of `Accepted`.
#[tokio::test]
async fn leaving_the_settle_window_answers_a_restore_shaped_entry() {
    let mut fix = clustered_fixture();
    assert!(fix.hub.routing_unsettled());
    let (id, mut rx) = register_direct(&mut fix, "restore/answer");
    {
        let p = fix.hub.pending_publishes.get_mut(id).unwrap();
        p.local_done = true;
        p.leave_settle_window();
    }
    fix.hub.try_complete_pending(id);
    assert_eq!(rx.try_recv(), Ok(PublishOutcome::Accepted));
    assert!(
        fix.hub.pending_publishes.get(id).is_none(),
        "answered, and nothing left to settle: the entry retires"
    );
}

// ---------------------------------------------------------------------------
// The settle pass hands each session at most ONE copy of a held publish.
// ---------------------------------------------------------------------------

/// **The re-delivery is once per session, not once per pass.** The settle pass
/// runs on every sweep tick while the window is open (item 2.2 follow-up), and
/// its target filter — "offline, or attached after the publish" — still admits
/// a session an EARLIER pass already re-delivered to. Each pass therefore
/// appended one more copy to the inherited session's durable queue, and every
/// copy replays on resume as a first delivery with DUP = 0 [MQTT-4.4.0-1]:
/// the nightly seed sweep's 416 `[redelivery-marked]` violations were ~25
/// copies each of an 8-message burst held open behind a severed link.
///
/// Fails before the fix: the queue reads 1, 2, 3, 4 after the scan and each
/// sweep that follows it.
#[tokio::test]
async fn a_held_publish_is_re_delivered_to_a_materialised_session_once_not_per_pass() {
    let mut fix = clustered_fixture();
    fix.subscriber("live", "settle/once", 1).await;
    fix.store_only_session("inherited", "settle/once").await;
    let mut ack = fix.publish_gated("settle/once").await;
    let id = fix.only_pending();
    assert_eq!(ack.try_recv(), Ok(PublishOutcome::Accepted));

    // The scan materialises the session and the settle pass owes it the
    // publish: exactly one copy (the CORRECTION-1 test above proves this half).
    fix.scan_lands(&["inherited"], false).await;
    assert_eq!(fix.queued("inherited").await.len(), 1);

    // The window stays open: every later sweep runs the settle pass again.
    for tick in 1..=3 {
        sweep_once(&mut fix, false).await;
        assert!(
            fix.hub.pending_publishes.contains_key(id),
            "fixture invariant: the entry must still be in the settle work set, \
             or the pass has nothing to re-deliver and this asserts nothing"
        );
        let queued = fix.queued("inherited").await;
        assert_eq!(
            queued.len(),
            1,
            "sweep {tick} of an open settle window appended ANOTHER copy of a \
             publish this session already holds; it replays as a new message \
             with DUP = 0 [MQTT-4.4.0-1]. Queue: {queued:?}"
        );
    }
}

/// **A session the ORIGINAL fan-out reached is not re-delivered to at all.**
/// An offline persistent session known before the publish gets its copy from
/// the fan-out's enqueue. It then passes the re-delivery filter on every pass
/// (it is offline), so before the fix the very first pass already doubled it —
/// and a session that re-attaches during the window (attached after the
/// publish) was sent the doubled copy live as well.
///
/// Fails before the fix: the queue reads 2 after the first pass.
#[tokio::test]
async fn a_session_the_original_fan_out_reached_is_not_re_delivered_to() {
    let mut fix = clustered_fixture();
    fix.store_only_session("known", "settle/known").await;
    // Materialised BEFORE the publish, window left open.
    fix.scan_lands(&["known"], false).await;
    assert!(fix.hub.routing_unsettled());
    assert!(
        fix.hub.has_materialized_subs(&ClientId("known".into())),
        "fixture invariant: the original fan-out must be able to reach the session"
    );

    let _ack = fix.publish_gated("settle/known").await;
    let id = fix.only_pending();
    assert_eq!(
        fix.queued("known").await.len(),
        1,
        "fixture invariant: the original fan-out enqueued exactly one copy"
    );
    assert!(fix.hub.pending_publishes[&id].awaiting_settle);

    fix.scan_lands(&["known"], false).await;
    sweep_once(&mut fix, false).await;
    let queued = fix.queued("known").await;
    assert_eq!(
        queued.len(),
        1,
        "the settle pass re-delivered to a session the ORIGINAL fan-out already \
         enqueued to: it did not miss the publish, and the second copy replays \
         with DUP = 0 [MQTT-4.4.0-1]. Queue: {queued:?}"
    );
}

// ---------------------------------------------------------------------------
// Issue #784 — a replay must not store a publish twice in a session that
// already holds it.
// ---------------------------------------------------------------------------

/// Plant a copy of `topic` in `client`'s queue as the node that died had stored it
/// there: tagged with this publish's cluster-wide identity.
async fn plant_held_copy(fix: &Fix, client: &str, topic: &str, origin_node: &str, id: u64) {
    fix.store
        .enqueue_tagged(
            &ClientId(client.into()),
            &mqtt_core::Message::new(
                topic.into(),
                Bytes::from_static(b"settle-gate"),
                QoS::AtLeastOnce,
                false,
            ),
            None,
            Some(&mqtt_storage::PublishOrigin {
                node: origin_node.into(),
                id,
            }),
        )
        .await
        .unwrap();
}

/// **#784, the local re-delivery.** This node took three `QoS` 1 publishes during a
/// takeover window and forwarded them to the owner of `keeper`'s session, which
/// stored them and then died. The session moves here with its replicated queue —
/// three copies, each tagged with this node's id for its publish — and the scan
/// materialises it. The settle pass re-delivers the held publishes to it.
///
/// Before #784 that re-delivery appended all three again: `reached` counts only
/// LOCAL recipients, so a copy stored by the dead owner looked like a miss, and
/// the session held six (scenario 06: `queued: 6`, each delivered twice). Now the
/// replay skips a session whose queue already holds the publish — and a session
/// that does NOT hold it (`fresh`) still receives all three, so nothing that was
/// owed is lost.
#[tokio::test]
async fn a_settle_window_replay_skips_a_session_that_already_holds_the_publish() {
    let mut fix = clustered_fixture();
    fix.store_only_session("keeper", "q/#").await;
    fix.store_only_session("fresh", "q/#").await;
    assert!(
        fix.hub.routing_unsettled(),
        "fixture invariant: the takeover window must be open"
    );
    let mut acks = Vec::new();
    for n in 1..=3 {
        acks.push(fix.publish_gated(&format!("q/{n}")).await);
    }
    let ids: Vec<u64> = fix.hub.pending_publishes.keys().copied().collect();
    assert_eq!(ids.len(), 3, "fixture invariant: three held publishes");
    let me = fix.hub.node_id.0.clone();
    for (n, id) in (1..=3).zip(&ids) {
        plant_held_copy(&fix, "keeper", &format!("q/{n}"), &me, *id).await;
    }
    assert_eq!(fix.queued("keeper").await.len(), 3);
    assert!(fix.queued("fresh").await.is_empty());

    fix.scan_lands(&["keeper", "fresh"], false).await;

    let keeper = fix.queued("keeper").await;
    assert_eq!(
        keeper.len(),
        3,
        "the settle pass stored a publish a second time in a session that \
         already held it (#784): each copy replays as a new message with DUP = 0. \
         Queue: {keeper:?}"
    );
    let fresh = fix.queued("fresh").await;
    assert_eq!(
        fresh.len(),
        3,
        "a session that did not hold the publishes must still receive every one \
         of them: the dedupe may skip only a copy that exists. Queue: {fresh:?}"
    );
    // And the replayed copies carry the publish's identity in turn, so a LATER
    // replay (another takeover) recognises them too.
    for (q, id) in fresh.iter().zip(&ids) {
        assert_eq!(
            q.origin,
            Some(mqtt_storage::PublishOrigin {
                node: me.clone(),
                id: *id
            })
        );
    }
}

/// **#784, the re-route.** A takeover re-route arrives at the node the session
/// moved to, marked as a replay and carrying the publish's identity (proto 12).
/// The receiver skips a session whose queue already holds that publish, and
/// stores a different publish as usual. A FIRST delivery (`replay: false`) never
/// pays for the check, whatever it carries.
#[tokio::test]
async fn a_rerouted_forward_skips_a_session_that_already_holds_the_publish() {
    let mut fix = clustered_fixture();
    fix.store_only_session("keeper", "q/#").await;
    fix.scan_lands(&["keeper"], false).await;
    plant_held_copy(&fix, "keeper", "q/1", "origin-node", 41).await;

    let forward =
        |seq: u64, topic: &str, origin: u64, replay: bool| HubCommand::RemotePublishAcked {
            node: NodeId("origin-node".into()),
            seq,
            topic: topic.into(),
            payload: Bytes::from_static(b"settle-gate"),
            qos: QoS::AtLeastOnce,
            retain: false,
            message_expiry: None,
            app: AppProperties::default(),
            origin: Some(origin),
            replay,
        };
    // The re-route of the publish the dead owner already stored: skipped.
    fix.dispatch(forward(1, "q/1", 41, true)).await;
    assert_eq!(
        fix.queued("keeper").await.len(),
        1,
        "a re-routed publish was stored again in a session that already held it (#784)"
    );
    // The re-route of a publish the session does NOT hold: stored, tagged.
    fix.dispatch(forward(2, "q/2", 42, true)).await;
    let queued = fix.queued("keeper").await;
    assert_eq!(
        queued.len(),
        2,
        "a publish the session lacks must be stored"
    );
    assert_eq!(
        queued[1].origin,
        Some(mqtt_storage::PublishOrigin {
            node: "origin-node".into(),
            id: 42
        })
    );
    // A first delivery is never checked: even a repeat of an id is stored (the
    // receiver's repeat window, not the queue, is what recognises a retransmit).
    fix.dispatch(forward(3, "q/3", 41, false)).await;
    assert_eq!(fix.queued("keeper").await.len(), 3);
}

/// **#784, mixed versions.** A proto-11 peer cannot carry the publish's identity, so
/// it is sent the untagged `PublishAcked`, and an untagged forward arriving here is
/// stored as before — no check, no tag. The upgrade window therefore keeps today's
/// behaviour on old links (a re-route can duplicate, legal at `QoS` 1) and never
/// drops a message.
#[tokio::test]
async fn a_proto_11_peer_gets_the_untagged_forward_and_an_untagged_replay_still_delivers() {
    let mut fix = clustered_fixture();
    let (peer_tx, mut peer_rx): (PeerOutbound, _) = mpsc::unbounded_channel();
    fix.dispatch(HubCommand::PeerConnected {
        node: NodeId("old-peer".into()),
        conn_id: 1,
        ctl: peer_tx.clone(),
        tx: peer_tx,
        cert_serial: None,
        cert_ends: crate::hub::LinkCertEnds::default(),
        proto: mqtt_cluster::peer::PROTO_FORWARD_REACHED,
        depth: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    })
    .await;
    fix.dispatch(HubCommand::RemoteInterest {
        node: NodeId("old-peer".into()),
        conn_id: None,
        filters: vec!["q/#".into()],
        complete: true,
    })
    .await;
    let _ack = fix.publish_gated("q/1").await;
    let mut untagged = 0;
    while let Ok(frame) = peer_rx.try_recv() {
        match frame {
            PeerMessage::PublishAcked { .. } => untagged += 1,
            PeerMessage::PublishAckedTagged { .. } => {
                panic!("a proto-11 peer was sent a proto-12 frame it cannot decode")
            }
            _ => {}
        }
    }
    assert_eq!(untagged, 1, "the proto-11 peer must get its acked forward");

    // The receiving side, on a node of its own: an untagged forward (from an old
    // sender) to a session that already holds a copy of the same message is stored
    // again — the old behaviour, a QoS 1 duplicate, never a loss.
    let mut fix = clustered_fixture();
    fix.store_only_session("keeper", "q/#").await;
    fix.scan_lands(&["keeper"], false).await;
    plant_held_copy(&fix, "keeper", "q/9", "old-peer", 7).await;
    fix.dispatch(HubCommand::RemotePublishAcked {
        node: NodeId("old-peer".into()),
        seq: 1,
        topic: "q/9".into(),
        payload: Bytes::from_static(b"settle-gate"),
        qos: QoS::AtLeastOnce,
        retain: false,
        message_expiry: None,
        app: AppProperties::default(),
        origin: None,
        replay: false,
    })
    .await;
    let queued = fix.queued("keeper").await;
    assert_eq!(
        queued.len(),
        2,
        "an untagged forward must be stored as before"
    );
    assert_eq!(queued[1].origin, None);
}

// ---------------------------------------------------------------------------
// Issue #1031 — a forward that matches a subscriber during an open takeover is
// answered only once the scan has landed, and covers what the scan brought.
// ---------------------------------------------------------------------------

/// A peer link to `origin`, at the current protocol, for the #1031 tests: returns the
/// receiver of every frame this hub sends that peer.
async fn link_origin(fix: &mut Fix) -> mpsc::UnboundedReceiver<PeerMessage> {
    let (peer_tx, peer_rx): (PeerOutbound, _) = mpsc::unbounded_channel();
    fix.dispatch(HubCommand::PeerConnected {
        node: NodeId("origin".into()),
        conn_id: 1,
        ctl: peer_tx.clone(),
        tx: peer_tx,
        cert_serial: None,
        cert_ends: crate::hub::LinkCertEnds::default(),
        proto: mqtt_cluster::peer::PROTO_MAX,
        depth: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    })
    .await;
    peer_rx
}

/// Acked forward `seq` from `origin` on `tw/1`.
fn tw_forward(seq: u64) -> HubCommand {
    HubCommand::RemotePublishAcked {
        node: NodeId("origin".into()),
        seq,
        topic: "tw/1".into(),
        payload: Bytes::from_static(b"settle-gate"),
        qos: QoS::AtLeastOnce,
        retain: false,
        message_expiry: None,
        app: AppProperties::default(),
        origin: Some(30 + seq),
        replay: false,
    }
}

/// The verdicts this hub has sent `origin` so far.
fn tw_verdicts(
    rx: &mut mpsc::UnboundedReceiver<PeerMessage>,
) -> Vec<(u64, mqtt_cluster::peer::ForwardVerdict)> {
    let mut v = Vec::new();
    while let Ok(frame) = rx.try_recv() {
        match frame {
            PeerMessage::PublishVerdict { seq, verdict } => v.push((seq, verdict)),
            PeerMessage::PublishAck { seq, ok } => panic!("a bare ack {seq} {ok}"),
            _ => {}
        }
    }
    v
}

/// A durable-capable clustered fixture with a live subscriber on `tw/#` and an
/// offline session on `tw/#` in the store, the takeover not yet open.
async fn takeover_fixture() -> (Fix, mpsc::UnboundedReceiver<PeerMessage>, Watched) {
    let mut fix = clustered_fixture();
    fix.hub
        .probe
        .sessions_move
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let peer_rx = link_origin(&mut fix).await;
    let (live, meter, _) = attach_watched(&mut fix.hub, "live", true, 0, 7, "tw/#").await;
    fix.meters.push(meter);
    fix.store_only_session("moved", "tw/#").await;
    fix.hub.takeover_reconcile_ticks = 0;
    fix.hub.inherited_scan_inflight = false;
    (fix, peer_rx, live)
}

/// A live subscriber on `tw/#` is here; an offline session on `tw/#` is in the store
/// and about to be materialised by this node's takeover. An acked forward on `tw/1`
/// arrives while the takeover is open: the live subscriber is delivered at once, but
/// the origin is NOT answered — `Reached` would release its ack with the moved
/// session handed nothing. A retransmit meanwhile is absorbed. When a scan started
/// after the hold lands, the moved session's queue holds the publish, and the origin
/// gets one `Reached`.
#[tokio::test]
async fn a_forward_matched_during_an_open_takeover_waits_for_the_scan_and_covers_the_moved_session()
{
    let (mut fix, mut peer_rx, mut live) = takeover_fixture().await;
    fix.hub.takeover_reconcile_ticks = 3;
    assert!(fix.hub.takeover_open());

    fix.dispatch(tw_forward(1)).await;
    assert_eq!(
        published_topics(&mut live),
        vec!["tw/1".to_string()],
        "the live subscriber is delivered at once"
    );
    assert_eq!(
        tw_verdicts(&mut peer_rx),
        Vec::new(),
        "answered while the takeover was open: the origin releases its ack with the \
         moved session handed nothing (#1031)"
    );
    assert_eq!(fix.hub.held_forwards.len(), 1);
    // A retransmit of the held forward is absorbed: no second copy, no answer.
    fix.dispatch(tw_forward(1)).await;
    assert_eq!(published_topics(&mut live), Vec::<String>::new());
    assert_eq!(tw_verdicts(&mut peer_rx), Vec::new());

    // A scan starts after the hold, and lands complete, bringing the moved session.
    fix.hub.begin_scan();
    fix.scan_lands(&["moved"], true).await;
    assert!(fix.hub.held_forwards.is_empty());
    let queued = fix.queued("moved").await;
    assert_eq!(
        queued.len(),
        1,
        "the session the takeover materialised must be handed the publish (#1031)"
    );
    assert_eq!(queued[0].message.topic, "tw/1");
    assert_eq!(
        tw_verdicts(&mut peer_rx),
        vec![(1, mqtt_cluster::peer::ForwardVerdict::Reached)],
        "one answer, after the scan, and it says Reached"
    );
    assert_eq!(
        published_topics(&mut live),
        Vec::<String>::new(),
        "the live subscriber is not handed a second copy"
    );
}

/// A scan already in flight when the forward is held may have read the store before
/// the session's group was this node's: its landing must not release the hold. A
/// scan started after the hold does.
#[tokio::test]
async fn a_scan_in_flight_before_the_hold_does_not_release_it() {
    let (mut fix, mut peer_rx, _live) = takeover_fixture().await;
    fix.hub.begin_scan();
    assert!(fix.hub.takeover_open());
    fix.dispatch(tw_forward(1)).await;
    assert_eq!(fix.hub.held_forwards.len(), 1);

    // The earlier scan lands complete, without the session: still held, and the
    // takeover is open again (the eager window), as it is while a lease is landing.
    fix.hub.takeover_reconcile_ticks = 3;
    fix.scan_lands(&[], true).await;
    assert_eq!(
        fix.hub.held_forwards.len(),
        1,
        "released by a scan that started before the hold (#1031 review)"
    );
    assert_eq!(tw_verdicts(&mut peer_rx), Vec::new());

    fix.hub.begin_scan();
    fix.scan_lands(&["moved"], true).await;
    assert!(fix.hub.held_forwards.is_empty());
    assert_eq!(fix.queued("moved").await.len(), 1);
    assert_eq!(
        tw_verdicts(&mut peer_rx),
        vec![(1, mqtt_cluster::peer::ForwardVerdict::Reached)]
    );
}

/// Routing unsettled for a reason that is not a takeover — the last scan incomplete
/// (#1049), interest not yet authoritative — moves no session here, so a matched
/// forward is answered at once, as before #1031's fix.
#[tokio::test]
async fn a_forward_is_not_held_when_routing_is_unsettled_without_a_takeover() {
    let (mut fix, mut peer_rx, mut live) = takeover_fixture().await;
    fix.hub.last_scan_complete = false;
    fix.hub.interest_authoritative = false;
    assert!(fix.hub.routing_unsettled());
    assert!(!fix.hub.takeover_open());

    fix.dispatch(tw_forward(1)).await;
    assert_eq!(published_topics(&mut live), vec!["tw/1".to_string()]);
    assert!(fix.hub.held_forwards.is_empty());
    assert_eq!(
        tw_verdicts(&mut peer_rx),
        vec![(1, mqtt_cluster::peer::ForwardVerdict::Reached)],
        "no takeover is open, so nothing is coming that the forward could be owed to"
    );
}

/// A takeover that stays open past [`HELD_FORWARD_MAX_TICKS`] settle passes answers
/// its held forwards `Failed` ("cannot say, retry"): the publisher retries.
#[tokio::test]
async fn a_takeover_that_stays_open_answers_held_forwards_failed() {
    let (mut fix, mut peer_rx, _live) = takeover_fixture().await;
    fix.hub.inherited_scan_inflight = true;
    fix.dispatch(tw_forward(1)).await;
    assert_eq!(fix.hub.held_forwards.len(), 1);
    for _ in 1..crate::hub::forwarding::HELD_FORWARD_MAX_TICKS {
        fix.hub.settle_held_forwards();
    }
    assert_eq!(tw_verdicts(&mut peer_rx), Vec::new(), "held until the cap");
    fix.hub.settle_held_forwards();
    quiesce(&mut fix.hub).await;
    assert!(fix.hub.held_forwards.is_empty());
    assert_eq!(
        tw_verdicts(&mut peer_rx),
        vec![(1, mqtt_cluster::peer::ForwardVerdict::Failed)]
    );
}

// ---------------------------------------------------------------------------
// Issue #1011 — the settle-window re-delivery is owed to sessions that existed
// when the publish was made, not to one created since.
// ---------------------------------------------------------------------------

/// The hub's outbound receiver for one watched connection.
pub(in crate::hub) type Watched = mpsc::UnboundedReceiver<Box<crate::hub::Outgoing>>;

/// Attach `client` to `hub` and subscribe it to `filter`, keeping its outbound
/// receiver so a test can read what the hub actually wrote to it. Returns the
/// receiver, the meter (hold it: dropping it reports the connection gone) and
/// `session_present`.
pub(in crate::hub) async fn attach_watched(
    hub: &mut Hub,
    client: &str,
    clean_start: bool,
    session_expiry: u32,
    conn_id: u64,
    filter: &str,
) -> (Watched, crate::hub::OutboundMeter, bool) {
    let (otx, orx) = mpsc::unbounded_channel::<Box<crate::hub::Outgoing>>();
    let (outbound, meter) = Outbound::new(otx);
    let (reply, wait) = oneshot::channel();
    hub.dispatch(HubCommand::Attach {
        client: ClientId(client.into()),
        admission: Box::new(admission(client)),
        conn_id,
        clean_start,
        session_expiry,
        receive_maximum: u16::MAX,
        will: None,
        outbound,
        reply,
    })
    .await;
    quiesce(hub).await;
    let Ok(AttachOutcome::Present(present)) = wait.await else {
        panic!("{client} must attach");
    };
    let (reply, wait) = oneshot::channel();
    hub.dispatch(HubCommand::Subscribe {
        client: ClientId(client.into()),
        filters: vec![(filter.into(), QoS::AtLeastOnce)],
        no_local_filters: Vec::new(),
        sub_id: None,
        rap_filters: Vec::new(),
        retain_handling: vec![0],
        reply: Some(reply),
    })
    .await;
    quiesce(hub).await;
    assert_eq!(wait.await.unwrap(), vec![true], "the subscribe must grant");
    (orx, meter, present)
}

/// The PUBLISH topics written to one connection so far.
pub(in crate::hub) fn published_topics(orx: &mut Watched) -> Vec<String> {
    let mut topics = Vec::new();
    while let Ok(out) = orx.try_recv() {
        if let Some(Packet::Publish(p)) = out.packet() {
            topics.push(p.topic.clone());
        }
    }
    topics
}

/// A clean session that connects and subscribes AFTER a publish is not handed
/// that publish by the settle window's re-delivery; a session that RESUMES in
/// the same window still is.
///
/// The production shape (#1011): on a freshly formed two-node cluster the
/// routing view stays unsettled for several seconds after `/readyz` (the
/// membership change arms the takeover window), so a `QoS` 1 publish made then
/// stays in the settle work set after its subscriber on the other node has
/// it. A brand-new clean `mosquitto_sub` on the publishing node, a few seconds
/// later, was delivered that old non-retained message.
///
/// Fails before the fix: the re-delivery's filter was "offline, or attached
/// after the publish", and a session created after the publish is attached
/// after it.
#[tokio::test]
async fn a_session_created_after_a_held_publish_is_not_handed_it() {
    let mut fix = clustered_fixture();
    // The positive control: a persistent session that existed before the publish
    // (in the store, subscribed, not attached anywhere on this node).
    fix.store_only_session("returning", "settle/early").await;
    assert!(
        fix.hub.routing_unsettled(),
        "fixture invariant: the takeover window must be open"
    );

    let _ack = fix.publish_gated("settle/early").await;
    let id = fix.only_pending();
    assert!(
        fix.hub.pending_publishes[&id].awaiting_settle,
        "fixture invariant: the publish is in the settle work set"
    );

    // A brand-new clean session, created after the publish, subscribes to it.
    let (mut fresh, m1, present) =
        attach_watched(&mut fix.hub, "fresh", true, 0, 1, "settle/#").await;
    assert!(!present, "fixture invariant: a clean start resumes nothing");
    // The session that existed before the publish comes back in the same window
    // (its stored subscription is restored; the extra one changes nothing).
    let (mut returning, m2, present) =
        attach_watched(&mut fix.hub, "returning", false, 3600, 2, "settle/early").await;
    assert!(present, "fixture invariant: the stored session is resumed");
    fix.meters.extend([m1, m2]);

    // A settle pass, with the window still open.
    fix.scan_lands(&[], false).await;

    assert_eq!(
        published_topics(&mut fresh),
        Vec::<String>::new(),
        "a clean session created AFTER the publish was handed it by the settle \
         window's re-delivery: a non-retained message from before it existed \
         (#1011)"
    );
    let reached = fix.hub.pending_publishes[&id]
        .reached
        .as_deref()
        .cloned()
        .unwrap_or_default();
    assert!(
        reached.contains(&ClientId("returning".into())),
        "the session that existed before the publish and resumed in the window \
         is still owed it (ADR 0042 T9 exhibit ⑥); reached: {reached:?}"
    );
    assert_eq!(
        published_topics(&mut returning),
        vec!["settle/early".to_string()],
        "the resumed session must be written the re-delivered PUBLISH"
    );
}

/// The same for a NEW PERSISTENT session: `clean_session = 0` with nothing
/// stored under that id is answered `session_present = 0`. It was created after
/// the publish, subscribed after it, and is owed nothing published before it —
/// the persistence it asked for begins at its CONNECT (#1011).
#[tokio::test]
async fn a_new_persistent_session_created_after_a_held_publish_is_not_handed_it() {
    let mut fix = clustered_fixture();
    let _ack = fix.publish_gated("settle/early").await;
    let id = fix.only_pending();
    assert!(fix.hub.pending_publishes[&id].awaiting_settle);

    let (mut fresh, meter, present) =
        attach_watched(&mut fix.hub, "fresh-persistent", false, 3600, 1, "settle/#").await;
    fix.meters.push(meter);
    assert!(
        !present,
        "fixture invariant: nothing is stored under this id, so the session is new"
    );

    fix.scan_lands(&[], false).await;

    assert_eq!(
        published_topics(&mut fresh),
        Vec::<String>::new(),
        "a NEW persistent session created after the publish was handed it by the \
         settle window's re-delivery (#1011)"
    );
    assert!(
        fix.queued("fresh-persistent").await.is_empty(),
        "nor was it queued for that session"
    );
}

/// End `client`'s connection `conn_id` ungracefully, leaving a persistent session offline.
async fn drop_connection(fix: &mut Fix, client: &str, conn_id: u64) {
    fix.dispatch(HubCommand::Detach {
        client: ClientId(client.into()),
        conn_id,
        graceful: false,
        session_expiry_override: None,
    })
    .await;
}

/// Issue #1014 — a new persistent session created after a held publish is owed nothing
/// published before it, also once its connection has ended or been replaced. #1011
/// read the session's age off the CONNECTION (`resumed`, `attached_at`): a session born
/// after the publish that then reconnects is "resumed", and one that has gone offline
/// has no connection to read, so both used to be handed the old message by the settle
/// pass. The session's birth on this node is recorded now and compared instead. A
/// session that existed before the publish is still owed it (the control).
#[tokio::test]
async fn a_persistent_session_born_after_a_held_publish_is_not_handed_it_once_it_reconnects_or_leaves(
) {
    let mut fix = clustered_fixture();
    fix.store_only_session("returning", "settle/early").await;
    let _ack = fix.publish_gated("settle/early").await;
    let id = fix.only_pending();
    assert!(fix.hub.pending_publishes[&id].awaiting_settle);

    // Born after the publish, then reconnected: `session_present = 1` on its second
    // connection.
    let (_first, m1, present) =
        attach_watched(&mut fix.hub, "reborn", false, 3600, 1, "settle/#").await;
    assert!(!present, "fixture invariant: the session is new");
    drop_connection(&mut fix, "reborn", 1).await;
    let (mut reborn, m2, present) =
        attach_watched(&mut fix.hub, "reborn", false, 3600, 2, "settle/#").await;
    assert!(
        present,
        "fixture invariant: the second connection resumes it"
    );
    // Born after the publish, then gone offline.
    let (_gone, m3, present) =
        attach_watched(&mut fix.hub, "gone", false, 3600, 3, "settle/#").await;
    assert!(!present, "fixture invariant: the session is new");
    drop_connection(&mut fix, "gone", 3).await;
    fix.meters.extend([m1, m2, m3]);

    fix.scan_lands(&["returning"], false).await;

    assert_eq!(
        published_topics(&mut reborn),
        Vec::<String>::new(),
        "a persistent session born after the publish was handed it on its next \
         connection (#1014)"
    );
    for client in ["reborn", "gone"] {
        assert!(
            fix.queued(client).await.is_empty(),
            "{client}: a persistent session born after the publish was queued it (#1014)"
        );
    }
    assert_eq!(
        fix.queued("returning").await.len(),
        1,
        "the session that existed before the publish is still owed it"
    );
}

/// Issue #1014 — the same for a forward held during a takeover (#1031): a session born
/// here after the forward was held, and offline by the time the scan lands, is not
/// handed it. The session the takeover materialised still is.
#[tokio::test]
async fn a_persistent_session_born_after_a_held_forward_is_not_handed_it_when_the_scan_lands() {
    let (mut fix, mut peer_rx, _live) = takeover_fixture().await;
    fix.hub.takeover_reconcile_ticks = 3;
    fix.dispatch(tw_forward(1)).await;
    assert_eq!(fix.hub.held_forwards.len(), 1);

    let (_born, meter, present) =
        attach_watched(&mut fix.hub, "born", false, 3600, 9, "tw/#").await;
    assert!(!present, "fixture invariant: the session is new");
    fix.meters.push(meter);
    drop_connection(&mut fix, "born", 9).await;

    fix.hub.begin_scan();
    fix.scan_lands(&["moved"], true).await;
    assert!(fix.hub.held_forwards.is_empty());
    assert!(
        fix.queued("born").await.is_empty(),
        "a session born after the forward was held was queued it (#1014)"
    );
    assert_eq!(
        fix.queued("moved").await.len(),
        1,
        "the session the takeover materialised is still handed it"
    );
    assert_eq!(
        tw_verdicts(&mut peer_rx),
        vec![(1, mqtt_cluster::peer::ForwardVerdict::Reached)]
    );
}

// ---------------------------------------------------------------------------
// Stress seed 6 — a peer's snapshot it says is incomplete routes, but does not
// settle the mesh (ADR 0043 amendment of 2026-12-17).
// ---------------------------------------------------------------------------

/// A clustered hub whose one other member, `a`, is alive in its placement and
/// linked at `proto`, with every term of this hub's own routing view settled: the
/// only term of `routing_unsettled()` left to move is the mesh, which is what the
/// seed-6 tests are about. Returns the frames this hub sends `a`.
async fn seed6_fixture(proto: u32) -> (Fix, mpsc::UnboundedReceiver<PeerMessage>) {
    let store = Arc::new(MemorySessionStore::new());
    let mut placement = Placement::new(NodeId("origin".into()), DEFAULT_REPLICAS);
    placement.observe(
        &NodeId("a".into()),
        MemberState::Alive,
        "127.0.0.1:7100",
        None,
    );
    let (hub, _tx) = Hub::with_config_and_placement(
        NodeId("origin".into()),
        store.clone() as Arc<dyn SessionStore>,
        Some(Arc::new(RwLock::new(placement))),
    );
    let mut fix = Fix {
        hub,
        store,
        meters: Vec::new(),
    };
    let (peer_tx, peer_rx): (PeerOutbound, _) = mpsc::unbounded_channel();
    fix.dispatch(HubCommand::PeerConnected {
        node: NodeId("a".into()),
        conn_id: 1,
        ctl: peer_tx.clone(),
        tx: peer_tx,
        cert_serial: None,
        cert_ends: crate::hub::LinkCertEnds::default(),
        proto,
        depth: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    })
    .await;
    fix.scan_lands(&[], true).await;
    fix.hub.takeover_reconcile_ticks = 0;
    assert!(
        !fix.hub.own_routing_settling(),
        "fixture invariant: this hub's own view is settled"
    );
    (fix, peer_rx)
}

/// `a`'s interest snapshot, as its link delivers it.
async fn a_announces(fix: &mut Fix, filters: &[&str], complete: bool) {
    fix.dispatch(HubCommand::RemoteInterest {
        node: NodeId("a".into()),
        conn_id: Some(1),
        filters: filters.iter().map(|f| (*f).to_string()).collect(),
        complete,
    })
    .await;
}

/// The pending publish to `topic`.
fn pending_to(fix: &Fix, topic: &str) -> u64 {
    let ids: Vec<u64> = fix
        .hub
        .pending_publishes
        .iter()
        .filter(|(_, p)| &*p.topic == topic)
        .map(|(id, _)| *id)
        .collect();
    assert_eq!(ids.len(), 1, "one pending publish to {topic}");
    ids[0]
}

/// The acked forwards on `a`'s link now, as (seq, topic, replay).
fn acked_forwards(peer_rx: &mut mpsc::UnboundedReceiver<PeerMessage>) -> Vec<(u64, String, bool)> {
    let mut out = Vec::new();
    while let Ok(frame) = peer_rx.try_recv() {
        match frame {
            PeerMessage::PublishAcked { seq, topic, .. } => out.push((seq, topic, false)),
            PeerMessage::PublishAckedTagged {
                seq, topic, replay, ..
            } => out.push((seq, topic, replay)),
            _ => {}
        }
    }
    out
}

/// **The seed-6 shape.** Peer `a` is degraded: it can read the session that holds
/// `st/6/1` and not the one that holds `st/6/2`, and says so with an incomplete
/// snapshot. Its live interest is routed to; a publish that matches nobody is not
/// acked on the strength of that snapshot; and the complete snapshot that follows
/// re-routes the held publish to `a` in the same dispatch, before any settle pass,
/// so its ack waits for `a`'s verdict.
///
/// Fails if the mesh counts an incomplete snapshot as settled (the zero-match ack
/// is `Accepted` with no forward: the loss of `m-6-7`), if the dispatch drops the
/// flag, if an incomplete snapshot is taken as no snapshot (no forward for
/// `st/6/1`), or if the completion re-routes nothing (no forward before the sweep).
#[tokio::test]
async fn an_incomplete_snapshot_routes_live_interest_but_holds_a_zero_match_ack() {
    let (mut fix, mut peer_rx) = seed6_fixture(mqtt_cluster::peer::PROTO_MAX).await;
    a_announces(&mut fix, &["st/6/1"], false).await;
    assert!(!fix.hub.own_routing_settling());
    assert!(
        !fix.hub.mesh_settled(),
        "an incomplete snapshot settled the mesh (stress seed 6)"
    );
    assert!(fix.hub.routing_unsettled());
    let _ = acked_forwards(&mut peer_rx);

    let _live = fix.publish_gated("st/6/1").await;
    assert_eq!(
        acked_forwards(&mut peer_rx)
            .iter()
            .map(|(_, t, _)| t.as_str())
            .collect::<Vec<_>>(),
        vec!["st/6/1"],
        "a degraded peer's live interest must still be routed to"
    );

    let mut ack = fix.publish_gated("st/6/2").await;
    let id = pending_to(&fix, "st/6/2");
    for _ in 0..12 {
        sweep_once(&mut fix, true).await;
    }
    assert!(
        held(&mut ack),
        "a publish that matched nothing was answered while the only peer's snapshot \
         is incomplete: the seed-6 loss"
    );
    assert!(fix.hub.pending_publishes[&id].awaiting_settle);
    let _ = acked_forwards(&mut peer_rx);

    a_announces(&mut fix, &["st/6/1", "st/6/2"], true).await;
    assert!(fix.hub.mesh_settled());
    let rerouted = acked_forwards(&mut peer_rx);
    let seq = match &rerouted[..] {
        [(seq, topic, true)] if topic == "st/6/2" => *seq,
        other => panic!(
            "the complete snapshot must re-route the held publish to the peer in the \
             same dispatch, marked as a replay; on the link: {other:?}"
        ),
    };
    sweep_once(&mut fix, true).await;
    assert!(held(&mut ack), "the ack waits for the peer's verdict");
    fix.dispatch(HubCommand::RemotePublishVerdict {
        node: NodeId("a".into()),
        seq,
        verdict: mqtt_cluster::peer::ForwardVerdict::Reached,
    })
    .await;
    assert_eq!(ack.try_recv(), Ok(PublishOutcome::Accepted));
}

/// **The control: a legacy link.** Every snapshot from a build below proto 16 is
/// read as complete, so the mesh settles on it and a publish that matches nobody is
/// acked as before. Fails if the mesh predicate asks for anything a legacy frame
/// cannot give, which would hold such acks against every older peer forever.
#[tokio::test]
async fn a_legacy_snapshot_still_settles_the_mesh() {
    let (mut fix, _peer_rx) = seed6_fixture(mqtt_cluster::peer::PROTO_SHARED_LANE_FULL).await;
    a_announces(&mut fix, &["st/6/1"], true).await;
    assert!(fix.hub.mesh_settled());
    assert!(!fix.hub.routing_unsettled());
    let mut ack = fix.publish_gated("st/6/2").await;
    assert_eq!(ack.try_recv(), Ok(PublishOutcome::Accepted));
}
