//! Issue #1049: one durable session this node owns and cannot read must not hold
//! the PUBACK of every `QoS` 1 publish on the node.
//!
//! **The field shape.** After churn, one session's group could not be recovered:
//! every read of `m/{client}` and `q/{client}` returned `NoQuorum`, for over 90
//! minutes and across restarts. Each session scan therefore landed
//! `complete = false` (`ReplicatedSessionStore::all_sessions` counts any per-key
//! error but `NotOwner` as incomplete), `last_scan_complete` stayed false, and that
//! one term of `routing_unsettled()` held every gated publish that matched no
//! session the node knew — a node-wide `QoS` 1 outage that `/readyz` did not see.
//!
//! **The store is real, the fault is in the log.** The hub runs over a
//! [`ReplicatedSessionStore`] — the production session layer — on a log that
//! answers `NoQuorum` for the stuck client's two keys and nothing else, while
//! still LISTING them in `keys()`, exactly as a node that replicates a group it
//! cannot recover does. So the scan's `complete = false` and its `unread` list come
//! from the production code path, not from a hand-built `InheritedSessions`.
//!
//! **No clock.** As in `settle_gate.rs`, the hub is driven without its actor: the
//! sweep is called tick by tick and the self-queue pumped to quiescence, so a
//! "bound" is a count of sweep ticks (one tick is `SESSION_SWEEP_INTERVAL`, 1 s,
//! in production), never a sleep.

use super::settle_gate::quiesce;
use super::*;
use crate::hub::EXPIRY_RECONCILE_EVERY;
use mqtt_core::Subscription;
use mqtt_storage::logged::ReplicatedSessionStore;
use mqtt_storage::repl::{LogEntry, ReplError, ReplicatedLog};
use mqtt_storage::Offset;
use std::sync::atomic::AtomicBool;
use std::sync::Mutex;

/// The session whose group cannot be recovered.
const STUCK: &str = "stuck";

/// How many sweep ticks a node may take to stop one unreadable session from holding
/// its acks: ten reconcile cadences, so ten incomplete scans of the same key, about
/// five minutes in production.
///
/// Far longer than a real recovery: the reporter's transient `scan-incomplete`
/// after churn cleared in about 20 s, and a fix may want several failed scans of
/// the same key before it decides that key is stuck. Far shorter than the defect:
/// the field node held its acks for over 13 minutes before anyone looked, and the
/// key had failed for 90.
const BOUND_TICKS: u32 = 10 * EXPIRY_RECONCILE_EVERY;

/// An in-memory log on which one session's keys can never be read or written:
/// every call on them answers `NoQuorum`, the error recovery of the field key kept
/// returning. The keys stay in [`keys`](ReplicatedLog::keys), because the node still
/// holds a copy of the group it cannot recover.
#[derive(Debug)]
struct StuckLog {
    inner: Arc<InMemoryReplicatedLog>,
    stuck: Arc<Mutex<HashSet<String>>>,
    /// While set, the key listing itself fails: the whole enumeration errors,
    /// which the hub reports as the `<every session>` placeholder.
    keys_fail: Arc<AtomicBool>,
}

impl StuckLog {
    fn check(&self, key: &str) -> Result<(), ReplError> {
        if self
            .stuck
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(key)
        {
            Err(ReplError::NoQuorum)
        } else {
            Ok(())
        }
    }
}

#[async_trait::async_trait]
impl ReplicatedLog for StuckLog {
    type Key = String;

    async fn append(&self, key: &String, record: Vec<u8>) -> Result<Offset, ReplError> {
        self.check(key)?;
        self.inner.append(key, record).await
    }

    async fn read(
        &self,
        key: &String,
        after: Offset,
        limit: usize,
    ) -> Result<Vec<LogEntry>, ReplError> {
        self.check(key)?;
        self.inner.read(key, after, limit).await
    }

    async fn live_range(&self, key: &String) -> Result<Option<(Offset, Offset)>, ReplError> {
        self.check(key)?;
        self.inner.live_range(key).await
    }

    async fn truncate(&self, key: &String, up_to: Offset) -> Result<(), ReplError> {
        self.check(key)?;
        self.inner.truncate(key, up_to).await
    }

    async fn truncate_durable(&self, key: &String, up_to: Offset) -> Result<(), ReplError> {
        self.check(key)?;
        self.inner.truncate_durable(key, up_to).await
    }

    async fn remove(&self, key: &String) -> Result<(), ReplError> {
        self.check(key)?;
        self.inner.remove(key).await
    }

    async fn keys(&self) -> Result<Vec<String>, ReplError> {
        if self.keys_fail.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(ReplError::NoQuorum);
        }
        self.inner.keys().await
    }
}

/// The lines logged at WARN and above while the guard lives, without timestamps.
///
/// A thread-local default subscriber is enough: `#[tokio::test]` runs one thread,
/// so the scan task the hub spawns logs here too.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Warnings {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Warnings {
    fn capture(&self) -> tracing::subscriber::DefaultGuard {
        let writer = self.clone();
        tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(move || writer.clone())
                .with_max_level(tracing::Level::WARN)
                .with_ansi(false)
                .without_time()
                .finish(),
        )
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(
            &self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
        .into_owned()
    }
}

/// A CLUSTERED hub with no placement (so it owns every session, and the mesh terms
/// of `routing_unsettled()` are out of the picture — see `settle_gate.rs`'s
/// `clustered_fixture`), over the real replicated session store, holding one
/// persistent session [`STUCK`] subscribed to `stuck/#` whose keys then become
/// unreadable.
///
/// The session is written through a second store over the same log before the
/// fault is armed, so it is a well-formed stored session, not a dangling key.
/// Returns the hub and the set of keys the log refuses, so a test can let the key
/// recover.
async fn stuck_fixture() -> (Hub, Arc<Mutex<HashSet<String>>>) {
    let fix = fixture(&[STUCK], true).await;
    (fix.hub, fix.stuck)
}

/// What [`fixture`] builds: the hub, the fault switches, and the two operator
/// surfaces the quarantine is published on.
struct Fixture {
    hub: Hub,
    /// The keys the log refuses.
    stuck: Arc<Mutex<HashSet<String>>>,
    /// Fail the key listing itself.
    keys_fail: Arc<AtomicBool>,
    /// The `/statusz` mirror the hub writes.
    quarantine: Arc<crate::health::SessionQuarantine>,
    metrics: Arc<mqtt_observability::metrics::Metrics>,
}

/// The general form of [`stuck_fixture`]: one stored persistent session per name in
/// `clients`, each subscribed to `{name}/#`, whose keys are refused from the start
/// when `armed` (or once a test arms them).
async fn fixture(clients: &[&str], armed: bool) -> Fixture {
    let log = Arc::new(InMemoryReplicatedLog::new());
    let seed = ReplicatedSessionStore::new(log.clone());
    let mut keys = HashSet::new();
    for name in clients {
        let client = ClientId((*name).into());
        seed.ensure_session(&client).await.unwrap();
        seed.set_subscriptions(
            &client,
            &[Subscription {
                filter: format!("{name}/#"),
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                sub_id: None,
            }],
        )
        .await
        .unwrap();
        keys.insert(format!("m/{name}"));
        keys.insert(format!("q/{name}"));
    }
    let stored = log.keys().await.unwrap();
    assert!(
        clients.iter().all(|n| stored.contains(&format!("m/{n}"))),
        "fixture invariant: the stuck sessions are stored ({stored:?})"
    );
    let stuck_keys = Arc::new(Mutex::new(if armed { keys } else { HashSet::new() }));
    let keys_fail = Arc::new(AtomicBool::new(false));
    let store = ReplicatedSessionStore::new(StuckLog {
        inner: log,
        stuck: stuck_keys.clone(),
        keys_fail: keys_fail.clone(),
    });
    let (mut hub, _tx) = Hub::with_config(NodeId("stuck-node".into()), Arc::new(store));
    hub.set_cluster_configured();
    let quarantine = Arc::new(crate::health::SessionQuarantine::default());
    hub.attach_session_quarantine(quarantine.clone());
    let metrics = Arc::new(mqtt_observability::metrics::Metrics::new("stuck-node"));
    hub.attach_metrics(metrics.clone());
    Fixture {
        hub,
        stuck: stuck_keys,
        keys_fail,
        quarantine,
        metrics,
    }
}

/// Arm (`true`) or clear (`false`) the fault on `clients`' keys.
fn set_stuck(stuck: &Mutex<HashSet<String>>, clients: &[&str], on: bool) {
    let mut keys = stuck
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for name in clients {
        for key in [format!("m/{name}"), format!("q/{name}")] {
            if on {
                keys.insert(key);
            } else {
                keys.remove(&key);
            }
        }
    }
}

/// The `mqttd_sessions_quarantined` value the hub's next gauge refresh exports.
async fn quarantined_gauge(fix: &Fixture) -> String {
    fix.hub.refresh_gauges().await;
    fix.metrics
        .render()
        .lines()
        .find(|l| l.starts_with("mqttd_sessions_quarantined "))
        .map(str::to_string)
        .unwrap_or_default()
}

/// One sweep tick, and the scan it spawned (if any) landed — the real scan, read
/// through the store, not a stand-in.
async fn tick(hub: &mut Hub) {
    hub.sweep_expired_sessions().await;
    quiesce(hub).await;
    assert!(
        !hub.inherited_scan_inflight,
        "fixture invariant: the scan over an in-memory log lands within one quiesce"
    );
}

/// Sweep until the first session scan has landed, and check it is the field state:
/// incomplete, because of the stuck session alone.
async fn boot_until_the_first_scan_lands(hub: &mut Hub, warnings: &Warnings) {
    for _ in 0..EXPIRY_RECONCILE_EVERY {
        tick(hub).await;
        if hub.incomplete_scans > 0 || hub.last_scan_complete {
            break;
        }
    }
    assert!(
        !hub.last_scan_complete && hub.incomplete_scans > 0,
        "fixture invariant: a scan must have landed INCOMPLETE on the stuck session, \
         or this test reproduces nothing"
    );
    assert!(
        hub.routing_unsettled(),
        "fixture invariant: the incomplete scan leaves the view unsettled"
    );
    // The operator signal #1051 added: the scan names the session and the error.
    let text = warnings.text();
    assert!(
        text.contains("session scan incomplete") && text.contains("stuck: no replication quorum"),
        "the incomplete scan must name the unreadable session and its error at WARN \
         (#1051); logged:\n{text}"
    );
}

/// **The control.** A gated `QoS` 1 publish that reaches a live subscriber is
/// acknowledged at once on the stuck node, as on any node: the fan-out is the
/// evidence (#613 item 2.1), and the stuck session takes no part in it.
///
/// Passes on main. It is here so the defect test below cannot fail for a reason
/// the fixture introduced: on this same hub, with the same stuck key and the same
/// incomplete scan, an ack that is not gated on the scan is released.
#[tokio::test]
async fn a_stuck_session_does_not_hold_the_ack_of_a_publish_that_reached_a_live_subscriber() {
    let warnings = Warnings::default();
    let _log = warnings.capture();
    let (mut hub, _stuck) = stuck_fixture().await;
    boot_until_the_first_scan_lands(&mut hub, &warnings).await;

    let (mut live, _meter, _) =
        super::settle_gate::attach_watched(&mut hub, "live", true, 0, 1, "live/topic").await;
    let mut ack = publish_gated(&mut hub, "live/topic").await;

    assert_eq!(
        ack.try_recv(),
        Ok(PublishOutcome::Accepted),
        "a publish that reached a live subscriber is acked whatever the scan says"
    );
    assert_eq!(
        super::settle_gate::published_topics(&mut live),
        vec!["live/topic".to_string()]
    );
}

/// **The other control: the hold is the scan's, and recovery is one way out.**
/// The same unmatched publish, held while the key is unreadable, is released as
/// `Accepted` once the key reads again and the next scan lands complete — the
/// maintainer's first fix shape ("the stuck key recovers"), and the proof that
/// what holds the ack in the defect test below is `last_scan_complete` and
/// nothing else in the fixture.
///
/// Passes on main.
#[tokio::test]
async fn a_held_ack_is_released_once_the_stuck_session_reads_again() {
    let warnings = Warnings::default();
    let _log = warnings.capture();
    let (mut hub, stuck) = stuck_fixture().await;
    boot_until_the_first_scan_lands(&mut hub, &warnings).await;

    let mut ack = publish_gated(&mut hub, "nobody/listens").await;
    tick(&mut hub).await;
    assert!(
        held(&mut ack),
        "held while the stuck session cannot be read"
    );

    stuck
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();
    let (outcome, ticks) = answer_within_the_bound(&mut hub, &mut ack).await;
    assert_eq!(
        outcome,
        Ok(PublishOutcome::Accepted),
        "the key reads again, yet the held ack was not released within {ticks} ticks \
         (last_scan_complete = {})",
        hub.last_scan_complete
    );
    assert!(hub.last_scan_complete && !hub.routing_unsettled());
}

/// **The defect.** On a node that owns one durable session it cannot read, a gated
/// `QoS` 1 publish that matches no session the node knows must be acknowledged
/// within [`BOUND_TICKS`] sweep ticks — not held for as long as that one key stays
/// unreadable.
///
/// **What "correct" can be, given the maintainer's rule (#1049).** No blind
/// backstop that releases held acks on a timer: that is the path that loses
/// messages owed to a session that is merely slow to load. The direction stated
/// is that the stuck key either recovers or is identified and quarantined loudly,
/// and that one such key stops holding every `QoS` 1 ack on its node. This log
/// never lets the key recover, so the only correct ending left is the second: the
/// node decides, after repeated failed reads of the same key, that the key is
/// stuck; says so, naming it; and stops counting it against scan completeness
/// (complete-with-quarantine). Routing then settles and the held ack is released
/// as `Accepted` through the ordinary settle pass.
///
/// Why `Accepted` and not a refusal: a refusal of every unmatched publish for as
/// long as the key is stuck is the same node-wide outage, only louder. And
/// quarantine costs the stuck session nothing it is not already losing: its queue
/// takes no append (the same `NoQuorum`), so a publish it was owed could not be
/// stored for it anyway; and the hub already acks a publish that reached any live
/// subscriber without knowing what the unreadable session subscribes to (the
/// control above).
///
/// The test does not pin HOW the key is quarantined, the bound inside
/// [`BOUND_TICKS`], or a new surface's name; only that the ack comes, and that the
/// node has named the session (the #1051 warning, asserted on the way in). Whether
/// quarantine should also show on `/statusz` is the fix's call — `/readyz` is out
/// of scope by decision (an incomplete scan is not made not-ready).
///
/// Failed before the fix: every scan landed `complete = false` on the stuck key,
/// `last_scan_complete` never turned true, and the ack was still held after
/// [`BOUND_TICKS`] ticks. Since the fix (`hub/quarantine.rs`) the stuck session is
/// quarantined after two minutes of failed scans, named at WARN, and the scan
/// counts as complete.
#[tokio::test]
async fn a_stuck_session_does_not_hold_the_ack_of_a_publish_no_session_matches() {
    let warnings = Warnings::default();
    let _log = warnings.capture();
    let (mut hub, _stuck) = stuck_fixture().await;
    boot_until_the_first_scan_lands(&mut hub, &warnings).await;

    let mut ack = publish_gated(&mut hub, "nobody/listens").await;
    let (outcome, ticks) = answer_within_the_bound(&mut hub, &mut ack).await;
    assert_eq!(
        outcome,
        Ok(PublishOutcome::Accepted),
        "after {ticks} sweep ticks ({} incomplete scans in a row, last_scan_complete = {}, \
         interest_authoritative = {}, takeover ticks = {}, routing_unsettled = {}), a QoS 1 publish that matches no known session is still \
         not acked (Err(Empty) = held, Err(Closed) = withheld): one unreadable session \
         holds every unmatched QoS 1 ack on the node (#1049)",
        hub.incomplete_scans,
        hub.last_scan_complete,
        hub.interest_authoritative,
        hub.takeover_reconcile_ticks,
        hub.routing_unsettled(),
    );
    assert!(
        hub.quarantined_sessions
            .contains_key(&ClientId(STUCK.into())),
        "the ack came because the stuck session is quarantined, not by some other path"
    );
    let text = warnings.text();
    assert!(
        text.contains("durable session QUARANTINED") && text.contains("client=stuck"),
        "the quarantine names the session at WARN; logged:\n{text}"
    );
}

/// **Quarantine clears when the key reads again**, and the session is then served
/// as any other: the clearing scan materialises its subscriptions, a publish to
/// them is stored for it, and both operator surfaces drop it.
///
/// On the way, the stated residual (`hub/quarantine.rs`): while quarantined, a
/// publish whose only match is a subscription of the session this node never read
/// is acked `Accepted` and not stored for it — the cost the issue accepts, since
/// its queue refuses the append anyway.
#[tokio::test]
async fn a_quarantine_is_lifted_once_the_session_reads_again() {
    let warnings = Warnings::default();
    let _log = warnings.capture();
    let mut fix = fixture(&[STUCK], true).await;
    boot_until_the_first_scan_lands(&mut fix.hub, &warnings).await;
    let stuck = ClientId(STUCK.into());

    let mut ticks = 0;
    while !fix.hub.quarantined_sessions.contains_key(&stuck) && ticks < BOUND_TICKS {
        tick(&mut fix.hub).await;
        ticks += 1;
    }
    assert!(
        fix.hub.quarantined_sessions.contains_key(&stuck),
        "not quarantined within {BOUND_TICKS} ticks"
    );
    assert!(
        ticks >= super::super::quarantine::QUARANTINE_AFTER_TICKS - EXPIRY_RECONCILE_EVERY,
        "quarantined after {ticks} ticks: sooner than the two minutes a transient \
         recovery is given"
    );
    assert!(fix.hub.last_scan_complete && !fix.hub.routing_unsettled());
    let (count, listed) = fix.quarantine.read();
    assert_eq!(count, 1);
    assert_eq!(listed[0].0, STUCK);
    assert!(listed[0].1.contains("quorum"), "{listed:?}");
    assert_eq!(
        quarantined_gauge(&fix).await,
        "mqttd_sessions_quarantined 1"
    );

    // The residual: never read, so nobody here matches it, and the ack is released.
    let mut ack = publish_gated(&mut fix.hub, "stuck/lost").await;
    assert_eq!(ack.try_recv(), Ok(PublishOutcome::Accepted));

    set_stuck(&fix.stuck, &[STUCK], false);
    let mut ticks = 0;
    while fix.hub.quarantined_sessions.contains_key(&stuck) && ticks < BOUND_TICKS {
        tick(&mut fix.hub).await;
        ticks += 1;
    }
    assert!(
        !fix.hub.quarantined_sessions.contains_key(&stuck),
        "the key reads again, yet the quarantine stands after {BOUND_TICKS} ticks"
    );
    assert!(
        ticks <= EXPIRY_RECONCILE_EVERY,
        "lifted on the next periodic scan, not later ({ticks} ticks)"
    );
    assert!(
        warnings.text().contains("quarantine lifted"),
        "the lift is logged"
    );
    assert!(fix.hub.last_scan_complete && !fix.hub.routing_unsettled());
    assert!(
        fix.hub.has_materialized_subs(&stuck),
        "the clearing scan materialised the session's subscriptions"
    );
    assert_eq!(fix.quarantine.read().0, 0);
    assert_eq!(
        quarantined_gauge(&fix).await,
        "mqttd_sessions_quarantined 0"
    );

    let mut ack = publish_gated(&mut fix.hub, "stuck/kept").await;
    assert_eq!(ack.try_recv(), Ok(PublishOutcome::Accepted));
    let queue = fix.hub.store.pending(&stuck, 0, usize::MAX).await.unwrap();
    assert!(
        queue.iter().any(|q| &*q.message.topic == "stuck/kept"),
        "stored for the session once it reads again"
    );
    assert!(
        !queue.iter().any(|q| &*q.message.topic == "stuck/lost"),
        "nothing from the quarantine is re-delivered: it was never stored"
    );
}

/// **A publish to a subscription of a quarantined session this node DOES know is
/// not acked.** The session was read and materialised, then its keys went
/// unreadable and it was quarantined: the publish routes to it, the append fails,
/// and the ack is withheld — quarantine releases only acks the session is not
/// known to be owed.
#[tokio::test]
async fn a_publish_to_a_known_subscription_of_a_quarantined_session_is_not_acked() {
    let warnings = Warnings::default();
    let _log = warnings.capture();
    let mut fix = fixture(&[STUCK], false).await;
    let stuck = ClientId(STUCK.into());
    for _ in 0..EXPIRY_RECONCILE_EVERY {
        tick(&mut fix.hub).await;
        if fix.hub.last_scan_complete {
            break;
        }
    }
    assert!(
        fix.hub.last_scan_complete && fix.hub.has_materialized_subs(&stuck),
        "fixture invariant: the boot scan read and materialised the session"
    );

    set_stuck(&fix.stuck, &[STUCK], true);
    // What a membership change does: an eager window, so the next scans run.
    fix.hub.takeover_reconcile_ticks = 8;
    let mut ticks = 0;
    while !fix.hub.quarantined_sessions.contains_key(&stuck) && ticks < BOUND_TICKS {
        tick(&mut fix.hub).await;
        ticks += 1;
    }
    assert!(
        fix.hub.quarantined_sessions.contains_key(&stuck),
        "not quarantined within {BOUND_TICKS} ticks"
    );
    assert!(fix.hub.last_scan_complete && !fix.hub.routing_unsettled());

    let mut ack = publish_gated(&mut fix.hub, "stuck/owed").await;
    assert_eq!(
        ack.try_recv(),
        Err(oneshot::error::TryRecvError::Closed),
        "a publish owed to a session whose queue refuses it is withheld (the publisher \
         retries), never acked"
    );
}

/// **A failed enumeration is never quarantined.** When the store cannot even list
/// its keys, the hub reports the placeholder `<every session>`; it is not a client,
/// it names nothing that could be stuck, and quarantining it would declare every
/// session seen. However long it lasts, the scans stay incomplete and the
/// unmatched ack stays held.
#[tokio::test]
async fn a_failed_enumeration_is_never_quarantined() {
    let warnings = Warnings::default();
    let _log = warnings.capture();
    let mut fix = fixture(&[STUCK], false).await;
    fix.keys_fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let mut ack = publish_gated(&mut fix.hub, "nobody/listens").await;
    for _ in 0..BOUND_TICKS {
        tick(&mut fix.hub).await;
    }
    assert!(
        fix.hub.incomplete_scans > 0,
        "fixture invariant: scans landed"
    );
    assert!(
        fix.hub.quarantined_sessions.is_empty(),
        "quarantined: {:?}",
        fix.hub.quarantined_sessions
    );
    assert!(!fix.hub.last_scan_complete && fix.hub.routing_unsettled());
    assert!(held(&mut ack), "held while the store cannot enumerate");
    assert!(
        warnings.text().contains("<every session>"),
        "the failed enumeration is still reported"
    );
    assert_eq!(fix.quarantine.read().0, 0);
}

/// **A cut unread list never counts as complete.** More sessions are unreadable
/// than the store names ([`SessionScan::UNREAD_KEPT`]): the hub cannot know that
/// every one it was not told about is quarantined, so however many it quarantines
/// the scans stay incomplete and the unmatched ack stays held.
///
/// [`SessionScan::UNREAD_KEPT`]: mqtt_storage::SessionScan::UNREAD_KEPT
#[tokio::test]
async fn a_truncated_unread_list_never_counts_as_complete() {
    let warnings = Warnings::default();
    let _log = warnings.capture();
    let names: Vec<String> = (0..=mqtt_storage::SessionScan::UNREAD_KEPT)
        .map(|i| format!("stuck-{i:02}"))
        .collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut fix = fixture(&refs, true).await;
    let mut ack = publish_gated(&mut fix.hub, "nobody/listens").await;
    for _ in 0..BOUND_TICKS {
        tick(&mut fix.hub).await;
    }
    assert!(
        fix.hub.incomplete_scans > 0,
        "fixture invariant: scans landed"
    );
    assert!(
        !fix.hub.quarantined_sessions.is_empty(),
        "fixture invariant: the named sessions were quarantined"
    );
    assert!(
        fix.hub.quarantined_sessions.len() <= mqtt_storage::SessionScan::UNREAD_KEPT,
        "only named sessions are quarantined"
    );
    assert!(!fix.hub.last_scan_complete && fix.hub.routing_unsettled());
    assert!(held(&mut ack), "held while unnamed sessions are unread");
}

/// A GATED `QoS` 1 publish: `done` is `Some`, so the returned receiver is the
/// publisher's acknowledgement.
async fn publish_gated(hub: &mut Hub, topic: &str) -> oneshot::Receiver<PublishOutcome> {
    let (done, wait) = oneshot::channel();
    hub.dispatch(HubCommand::Publish {
        topic: topic.into(),
        payload: Bytes::from_static(b"stuck-node"),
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
    quiesce(hub).await;
    wait
}

/// Sweep until the publisher's acknowledgement is answered or [`BOUND_TICKS`] ticks
/// have passed: the answer (`Err(Empty)` = still held, `Err(Closed)` = withheld, the
/// sender dropped unsent) and the ticks it took. Each read consumes an answer, so
/// the loop keeps the one it saw rather than reading again.
async fn answer_within_the_bound(
    hub: &mut Hub,
    ack: &mut oneshot::Receiver<PublishOutcome>,
) -> (Result<PublishOutcome, oneshot::error::TryRecvError>, u32) {
    let mut ticks = 0;
    loop {
        let answer = ack.try_recv();
        if ticks >= BOUND_TICKS || answer != Err(oneshot::error::TryRecvError::Empty) {
            return (answer, ticks);
        }
        tick(hub).await;
        ticks += 1;
    }
}

/// The ack is still held: the sender is alive in the pending ledger. Consumes the
/// answer if there is one.
fn held(rx: &mut oneshot::Receiver<PublishOutcome>) -> bool {
    matches!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty))
}

// ---------------------------------------------------------------------------
// Stress seed 6: a node whose last counted scan is incomplete says so in its
// interest snapshot, on links that negotiated proto 16 (ADR 0043 amendment of
// 2026-12-17), until the scan, quarantine or the valve makes it complete.
// ---------------------------------------------------------------------------

/// A peer link to `node` at `proto` on connection `conn_id`: the frames this hub
/// sends it.
async fn link(
    hub: &mut Hub,
    node: &str,
    proto: u32,
    conn_id: u64,
) -> mpsc::UnboundedReceiver<PeerMessage> {
    let (peer_tx, peer_rx): (PeerOutbound, _) = mpsc::unbounded_channel();
    hub.dispatch(HubCommand::PeerConnected {
        node: NodeId(node.into()),
        conn_id,
        ctl: peer_tx.clone(),
        tx: peer_tx,
        cert_serial: None,
        cert_ends: crate::hub::LinkCertEnds::default(),
        proto,
        depth: Arc::default(),
    })
    .await;
    quiesce(hub).await;
    peer_rx
}

/// The interest snapshots on a link now, in order: whether each was sent as
/// complete, and its filters, sorted.
fn snapshots(rx: &mut mpsc::UnboundedReceiver<PeerMessage>) -> Vec<(bool, Vec<String>)> {
    let mut out = Vec::new();
    while let Ok(frame) = rx.try_recv() {
        match frame {
            PeerMessage::Interest { mut filters } => {
                filters.sort();
                out.push((true, filters));
            }
            PeerMessage::IncompleteInterest { mut filters } => {
                filters.sort();
                out.push((false, filters));
            }
            _ => {}
        }
    }
    out
}

/// **Both send sites, gated by the link's proto.** The ten-tick backstop opens the
/// stuck node's gossip with its live interest only; on a proto-16 link that goes as
/// `IncompleteInterest`, on a proto-15 link as `Interest`, which that build reads as
/// complete, and a peer that links afterwards is sent the incomplete frame too. Once
/// the key reads again and a scan lands complete, the snapshot that names the
/// recovered session goes as `Interest`.
///
/// Fails if the proto gate is dropped (index 35 on a link that cannot decode it), if
/// the frame keys on authority instead of completeness (the backstop would send
/// `Interest`: seed 6), or if either send site bypasses `interest_frame`.
#[tokio::test]
async fn the_backstop_snapshot_of_an_incomplete_scan_is_incomplete_only_on_a_proto_16_link() {
    let warnings = Warnings::default();
    let _log = warnings.capture();
    let (mut hub, stuck) = stuck_fixture().await;
    let (_live, _meter, _) =
        super::settle_gate::attach_watched(&mut hub, "live", true, 0, 1, "live/#").await;
    let mut new = link(&mut hub, "new", mqtt_cluster::peer::PROTO_MAX, 1).await;
    let mut old = link(
        &mut hub,
        "old",
        mqtt_cluster::peer::PROTO_SHARED_LANE_FULL,
        2,
    )
    .await;
    for _ in 0..crate::hub::INTEREST_AUTHORITATIVE_BACKSTOP_TICKS {
        tick(&mut hub).await;
    }
    assert!(
        hub.interest_authoritative && !hub.last_scan_complete,
        "fixture invariant: the backstop opened gossip over an incomplete scan"
    );
    let live_only = vec!["live/#".to_string()];
    let to_new = snapshots(&mut new);
    assert!(!to_new.is_empty(), "the backstop gossiped nothing");
    assert!(
        to_new.iter().all(|s| *s == (false, live_only.clone())),
        "the backstop's live-only snapshot must be marked incomplete on a proto-16 \
         link: {to_new:?}"
    );
    let to_old = snapshots(&mut old);
    assert!(
        !to_old.is_empty() && to_old.iter().all(|s| *s == (true, live_only.clone())),
        "a proto-15 link is sent the frame it decodes: {to_old:?}"
    );

    let mut third = link(&mut hub, "third", mqtt_cluster::peer::PROTO_MAX, 3).await;
    assert_eq!(
        snapshots(&mut third).first(),
        Some(&(false, live_only.clone())),
        "a peer that links after the backstop is sent the incomplete snapshot"
    );

    set_stuck(&stuck, &[STUCK], false);
    for _ in 0..2 * EXPIRY_RECONCILE_EVERY {
        tick(&mut hub).await;
        if hub.last_scan_complete {
            break;
        }
    }
    assert!(
        hub.last_scan_complete,
        "fixture invariant: the key reads again"
    );
    assert_eq!(
        snapshots(&mut new).last(),
        Some(&(true, vec!["live/#".to_string(), "stuck/#".to_string()])),
        "the complete scan's snapshot must go as Interest and name the recovered session"
    );
}

/// **Quarantine decides first.** The stuck node's snapshot stays incomplete until
/// #1049 quarantine counts the scan complete; the next snapshot then goes as
/// `Interest`, well before the valve would have run out.
///
/// Fails if completeness is taken from the store's raw `complete` rather than the
/// counted `last_scan_complete` (the snapshot would stay incomplete to the valve).
#[tokio::test]
async fn quarantine_turns_the_snapshot_complete_before_the_valve() {
    let warnings = Warnings::default();
    let _log = warnings.capture();
    let (mut hub, _stuck) = stuck_fixture().await;
    let mut new = link(&mut hub, "new", mqtt_cluster::peer::PROTO_MAX, 1).await;
    let mut complete_at = None;
    let mut incomplete = 0;
    for t in 1..=BOUND_TICKS {
        tick(&mut hub).await;
        for (complete, _) in snapshots(&mut new) {
            if complete {
                assert!(
                    hub.quarantined_sessions
                        .contains_key(&ClientId(STUCK.into())),
                    "a complete snapshot at tick {t} before the session was quarantined"
                );
                complete_at.get_or_insert(t);
            } else {
                incomplete += 1;
            }
        }
        if complete_at.is_some() {
            break;
        }
    }
    assert!(incomplete > 0, "the snapshot was never sent as incomplete");
    let at = complete_at.expect("the snapshot never turned complete within the bound");
    assert!(
        !warnings.text().contains("advertised COMPLETE"),
        "the snapshot turned complete at tick {at} because the valve ran out, not \
         because quarantine counted the scan complete"
    );
    assert!(
        hub.interest_incomplete_ticks < crate::hub::INTEREST_INCOMPLETE_ADVERTISE_TICKS
            && hub.last_scan_complete,
        "complete at tick {at} with the valve at {} and last_scan_complete = {}",
        hub.interest_incomplete_ticks,
        hub.last_scan_complete
    );
}

/// **The valve bounds the hold.** A store that cannot even enumerate is never
/// quarantined (`a_failed_enumeration_is_never_quarantined`), so only the valve
/// ends peers' hold: incomplete snapshots up to its last tick, then `Interest`
/// with a WARN. The node itself still holds its own unmatched acks.
///
/// Fails if the valve is removed (the hold on peers is unbounded); a valve at or
/// below quarantine's horizon is refused at build time.
#[tokio::test]
async fn the_valve_ends_an_incomplete_snapshot_quarantine_cannot_decide() {
    let warnings = Warnings::default();
    let _log = warnings.capture();
    let mut fix = fixture(&[STUCK], false).await;
    fix.keys_fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let mut new = link(&mut fix.hub, "new", mqtt_cluster::peer::PROTO_MAX, 1).await;
    let valve = crate::hub::INTEREST_INCOMPLETE_ADVERTISE_TICKS;
    let mut seen = Vec::new();
    for _ in 0..valve + crate::hub::INTEREST_AUTHORITATIVE_BACKSTOP_TICKS {
        tick(&mut fix.hub).await;
        seen.extend(snapshots(&mut new));
        if fix.hub.interest_incomplete_ticks == valve - 1 {
            break;
        }
    }
    assert_eq!(
        fix.hub.interest_incomplete_ticks,
        valve - 1,
        "fixture invariant: the valve is one tick from running out"
    );
    assert!(
        !seen.is_empty() && seen.iter().all(|(complete, _)| !complete),
        "every snapshot before the valve runs out is incomplete: {seen:?}"
    );
    assert!(!warnings.text().contains("advertised COMPLETE"));

    tick(&mut fix.hub).await;
    assert_eq!(
        snapshots(&mut new).last().map(|(complete, _)| *complete),
        Some(true),
        "the valve ran out and nothing was advertised complete"
    );
    assert!(
        warnings
            .text()
            .contains("interest snapshot advertised COMPLETE although the last session scan"),
        "the valve must say so at WARN; logged:\n{}",
        warnings.text()
    );
    assert!(
        !fix.hub.last_scan_complete && fix.hub.routing_unsettled(),
        "the valve changes what peers are told, not this node's own hold"
    );
}

/// **A later incomplete scan, as after a takeover.** A node whose boot scan was
/// complete, and whose snapshots went as `Interest`, sends `IncompleteInterest`
/// again once a later scan lands incomplete.
///
/// Fails if completeness is tied to "authority was forced by the backstop" rather
/// than to the last counted scan.
#[tokio::test]
async fn a_later_incomplete_scan_turns_the_snapshot_incomplete_again() {
    let warnings = Warnings::default();
    let _log = warnings.capture();
    let mut fix = fixture(&[STUCK], false).await;
    let mut new = link(&mut fix.hub, "new", mqtt_cluster::peer::PROTO_MAX, 1).await;
    for _ in 0..EXPIRY_RECONCILE_EVERY {
        tick(&mut fix.hub).await;
        if fix.hub.interest_authoritative {
            break;
        }
    }
    assert!(fix.hub.interest_authoritative && fix.hub.last_scan_complete);
    assert_eq!(
        snapshots(&mut new).last(),
        Some(&(true, vec!["stuck/#".to_string()])),
        "fixture invariant: the complete boot scan's snapshot went as Interest"
    );

    set_stuck(&fix.stuck, &[STUCK], true);
    fix.hub.takeover_reconcile_ticks = 2;
    tick(&mut fix.hub).await;
    assert!(
        !fix.hub.last_scan_complete,
        "fixture invariant: the scan landed incomplete"
    );
    assert_eq!(
        snapshots(&mut new).last().map(|(complete, _)| *complete),
        Some(false),
        "a later incomplete scan must mark the snapshot incomplete again"
    );
}
