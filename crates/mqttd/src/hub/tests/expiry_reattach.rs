//! A session's expiry clock against the connections that come and go around it
//! (ADR 0009): a session whose client is connected never expires, and only an
//! attach that succeeds cancels a clock.
//!
//! The defects pinned here were found while tracing issue #1218 (durable sessions
//! answered session present 0). None needs a cluster: each is one hub, one client
//! id and an unlucky order of two commands.
//!
//! Driven without the hub's actor, as `settle_gate.rs` is: commands go through
//! `Hub::dispatch`, the hub's own queue is pumped by `quiesce`, and the sweep is
//! called as the plain `async fn` it is. The order of an attach's recovery and
//! another connection's detach is therefore chosen by the test, not by a
//! scheduler, and the only clock is the one the test advances.

use super::settle_gate::{attach_watched, published_topics, quiesce, Watched};
use super::*;

/// The Session Expiry Interval every session here agrees at CONNECT, in seconds.
const EXPIRY: u32 = 30;
const CLIENT: &str = "c";

fn hub_with_clock() -> (Hub, Arc<MemorySessionStore>, TestClock) {
    let store = Arc::new(MemorySessionStore::new());
    let (mut hub, _tx) = Hub::with_config(
        NodeId("expiry-reattach".into()),
        store.clone() as Arc<dyn SessionStore>,
    );
    let clock = TestClock::new(1_000_000);
    hub.attach_clock(Arc::new(clock.clone()));
    (hub, store, clock)
}

fn client() -> ClientId {
    ClientId(CLIENT.into())
}

/// Hand the hub a resuming CONNECT for [`CLIENT`] from `subject` and return before
/// its recovery has reported back: the attach is in flight until the next
/// [`quiesce`]. The receiver is the connection's CONNACK decision.
async fn begin_attach(
    hub: &mut Hub,
    subject: &str,
    conn_id: u64,
) -> (
    Watched,
    crate::hub::OutboundMeter,
    oneshot::Receiver<AttachOutcome>,
) {
    let (otx, orx) = mpsc::unbounded_channel::<Box<crate::hub::Outgoing>>();
    let (outbound, meter) = Outbound::new(otx);
    let (reply, wait) = oneshot::channel();
    hub.dispatch(HubCommand::Attach {
        client: client(),
        admission: Box::new(admission(subject)),
        conn_id,
        clean_start: false,
        session_expiry: EXPIRY,
        receive_maximum: u16::MAX,
        will: None,
        outbound,
        reply,
    })
    .await;
    (orx, meter, wait)
}

async fn detach(hub: &mut Hub, conn_id: u64, graceful: bool, session_expiry_override: Option<u32>) {
    hub.dispatch(HubCommand::Detach {
        client: client(),
        conn_id,
        graceful,
        session_expiry_override,
    })
    .await;
    quiesce(hub).await;
}

async fn publish(hub: &mut Hub, topic: &str) {
    hub.dispatch(HubCommand::Publish {
        topic: topic.into(),
        payload: Bytes::from_static(b"expiry-reattach"),
        qos: QoS::AtLeastOnce,
        retain: false,
        message_expiry: None,
        app: AppProperties::default(),
        done: None,
        v5: true,
        publisher: None,
        credit: None,
    })
    .await;
    quiesce(hub).await;
}

/// The session is whole: its subscription is in the store and a publish reaches
/// the connection that holds it.
async fn assert_session_serves(
    hub: &mut Hub,
    store: &MemorySessionStore,
    conn: &mut Watched,
    topic: &str,
) {
    assert_eq!(
        store.subscriptions(&client()).await.unwrap().len(),
        1,
        "the session's durable record must still hold its subscription"
    );
    publish(hub, topic).await;
    assert_eq!(
        published_topics(conn),
        vec![topic.to_string()],
        "a publish must reach the connected session"
    );
}

/// The previous connection's detach lands while the next connection's attach is
/// still recovering the session. The detach arms the session's expiry clock, as it
/// should for a session nobody holds; the attach then succeeds, and from there the
/// session is connected and must not expire.
///
/// The production shape: a client whose connection dies reconnects at once to the
/// same node, and the broker reads the new CONNECT before it notices the old
/// socket is gone. Recovery takes a store round trip (a quorum read on a
/// cluster), which is the window.
///
/// Fails before the fix: the clock was cleared when the attach began and never
/// when it finished, so the one armed in between stayed. `EXPIRY` seconds later
/// the sweep discarded the session of a connected client, which then received
/// nothing, and its next connect was answered session present 0.
#[tokio::test]
async fn a_detach_that_lands_during_the_next_attach_does_not_expire_the_resumed_session() {
    let (mut hub, store, clock) = hub_with_clock();
    let (_first, _first_meter, present) =
        attach_watched(&mut hub, CLIENT, false, EXPIRY, 1, "t/#").await;
    assert!(!present, "the first connect creates the session");

    let (mut second, _second_meter, connack) = begin_attach(&mut hub, CLIENT, 2).await;
    detach(&mut hub, 1, false, None).await;
    assert!(
        matches!(connack.await, Ok(AttachOutcome::Present(true))),
        "the second connection resumes the session"
    );

    clock.advance(u64::from(EXPIRY) + 1);
    hub.sweep_expired_sessions().await;
    quiesce(&mut hub).await;
    assert_session_serves(&mut hub, &store, &mut second, "t/after-the-old-deadline").await;

    let (_third, _third_meter, present) =
        attach_watched(&mut hub, CLIENT, false, EXPIRY, 3, "t/#").await;
    assert!(present, "the next connect still finds the session");
}

/// The window the test above stands on, step by step, so that test cannot pass by
/// never reaching it: with the attach in flight, the old connection's detach does
/// arm the clock; the deadline passing under the attach discards nothing; and the
/// attach landing clears the clock, so none is left for the sweep to find.
#[tokio::test]
async fn a_detach_during_an_attach_in_flight_arms_the_clock_until_the_attach_lands() {
    let (mut hub, _store, clock) = hub_with_clock();
    let (_first, _first_meter, _) = attach_watched(&mut hub, CLIENT, false, EXPIRY, 1, "t/#").await;

    let (_second, _second_meter, connack) = begin_attach(&mut hub, CLIENT, 2).await;
    hub.dispatch(HubCommand::Detach {
        client: client(),
        conn_id: 1,
        graceful: false,
        session_expiry_override: None,
    })
    .await;
    assert_eq!(
        hub.expiring.get(&client()).copied(),
        Some(1_000_000 + u64::from(EXPIRY)),
        "nobody holds the session yet: its clock runs from the detach"
    );
    // The deadline passing while the attach is still in flight discards nothing:
    // the attach decides.
    clock.advance(u64::from(EXPIRY) + 1);
    hub.sweep_expired_sessions().await;
    assert!(
        hub.session_expiry.contains_key(&client()),
        "a session with an attach in flight is not expired under it"
    );

    quiesce(&mut hub).await;
    assert!(matches!(connack.await, Ok(AttachOutcome::Present(true))));
    assert!(
        !hub.expiring.contains_key(&client()),
        "no expiry clock may run against a connected session"
    );
}

/// A connect that is refused cancels nothing. Here another principal's CONNECT
/// for the same client id is turned away (ADR 0031); the session it was not
/// allowed to touch still expires on the deadline its owner's detach set.
///
/// Fails before the fix: the clock was cleared when the attach began, so any
/// refused connect, including one from a principal with no right to the session,
/// cancelled its expiry. A node that does not rescan its store (no durable
/// plane) never armed it again, and the session and its queue were kept until a
/// restart.
#[tokio::test]
async fn a_refused_connect_does_not_cancel_the_sessions_expiry() {
    let (mut hub, store, clock) = hub_with_clock();
    let (_first, _first_meter, _) = attach_watched(&mut hub, CLIENT, false, EXPIRY, 1, "t/#").await;
    detach(&mut hub, 1, true, None).await;

    let (_stranger, _stranger_meter, connack) = begin_attach(&mut hub, "mallory", 2).await;
    quiesce(&mut hub).await;
    assert!(
        matches!(connack.await, Ok(AttachOutcome::OwnerMismatch)),
        "another principal may not resume the session"
    );

    clock.advance(u64::from(EXPIRY) + 1);
    hub.sweep_expired_sessions().await;
    quiesce(&mut hub).await;
    assert!(
        store.subscriptions(&client()).await.unwrap().is_empty(),
        "the session expired on its owner's deadline"
    );
    let (_owner, _owner_meter, present) =
        attach_watched(&mut hub, CLIENT, false, EXPIRY, 3, "t/#").await;
    assert!(!present, "the expired session is gone");
}

/// A connection that was taken over cannot revise the session any more. Its
/// DISCONNECT, read late, carries a Session Expiry Interval (§3.14.2.2.2); the
/// session now runs on the newer connection, under the terms that connection
/// agreed, and neither ends (interval 0) nor starts expiring (a finite one).
///
/// Fails before the fix: the late detach applied its interval to whatever session
/// was there. Interval 0 discarded the session of the connected client at once; a
/// finite one put a clock on it, and the sweep discarded it when that ran out.
#[tokio::test]
async fn a_taken_over_connections_disconnect_cannot_revise_the_session() {
    for late_interval in [0, 5] {
        let (mut hub, store, clock) = hub_with_clock();
        let (_first, _first_meter, _) =
            attach_watched(&mut hub, CLIENT, false, EXPIRY, 1, "t/#").await;
        let (mut second, _second_meter, present) =
            attach_watched(&mut hub, CLIENT, false, EXPIRY, 2, "t/#").await;
        assert!(present, "the second connection takes the session over");

        detach(&mut hub, 1, true, Some(late_interval)).await;
        assert_eq!(
            hub.session_expiry.get(&client()).copied(),
            Some(EXPIRY),
            "interval {late_interval}: the newer connection's terms stay in force"
        );
        assert!(
            !hub.expiring.contains_key(&client()),
            "interval {late_interval}: no clock on a connected session"
        );

        clock.advance(u64::from(late_interval) + 1);
        hub.sweep_expired_sessions().await;
        quiesce(&mut hub).await;
        assert_session_serves(&mut hub, &store, &mut second, "t/after-the-late-disconnect").await;
    }
}

/// The sweep's own rule, whatever armed the clock: it does not expire a session
/// whose client is connected. The clock is planted here because, with the fixes
/// above, no command sequence known to this file leaves one behind; the sweep is
/// the last thing between such a leftover and a connected client's session.
#[tokio::test]
async fn the_sweep_never_expires_a_connected_session() {
    let (mut hub, store, _clock) = hub_with_clock();
    let (mut conn, _meter, _) = attach_watched(&mut hub, CLIENT, false, EXPIRY, 1, "t/#").await;
    hub.expiring.insert(client(), 1);

    hub.sweep_expired_sessions().await;
    quiesce(&mut hub).await;
    assert!(
        !hub.expiring.contains_key(&client()),
        "the leftover clock is dropped, not left to fire again"
    );
    assert_session_serves(&mut hub, &store, &mut conn, "t/still-here").await;
}
