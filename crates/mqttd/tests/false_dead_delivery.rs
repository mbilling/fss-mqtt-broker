//! What a `QoS` ≥ 1 publish does while one node holds a LIVE peer `Dead` (issue #973).
//!
//! Three brokers wired as production wires them — the placement-aware hub marked
//! cluster-configured, real SWIM, the real link manager, metrics — in two modes: plain
//! (in-memory sessions) and durable (the lease group and the replicated session store).
//! Node **A** is then told, on the membership event channel its own SWIM driver writes
//! to, that the live node **B** is `Dead`. B and the bystander **C** are told nothing:
//! B's clients stay connected, and the network between every pair works throughout.
//! That is the false verdict of #971/#973 in its smallest form — in a real cluster the
//! `Dead` claim is gossiped, so more than one node can hold it at once, and it ends when
//! B's refutation arrives first-hand or the tombstone is pruned (30 s).
//!
//! These tests began as characterisation of that defect — every row that lost a
//! publish asserted as [`Fate::AckedAndLost`] or [`Fate::HeldThenLost`], so that each
//! would fail when the behaviour changed in either direction. ADR 0087 holds the
//! decision (2026-10-13): a `QoS` ≥ 1 publish is acknowledged only when every node that
//! owns a subscriber has accepted it, and a `Dead` verdict no longer erases what the
//! publish is owed to. What has landed of it, and flipped those rows:
//!
//! - **T4 (D5), keep dialing.** The node that holds the verdict no longer stops its
//!   dialer, so the link is back about half a second after the verdict whichever of
//!   the pair dials it, and the two orientations of every episode assert the same
//!   rows ([`expect_the_link_returns_within_a_second`]).
//! - **T2 (D1, D4, D6), unreachable, not erased.** A peer under a verdict, or merely
//!   without a link, keeps its interest and its `$share` members; a publish that
//!   matches is owed to it and held, and goes out when the link is back. No row is
//!   `AckedAndLost` or `HeldThenLost` any more, `$share` rows included, and an
//!   episode with no verdict at all — the link alone is cut — joins the matrix
//!   ([`Fault::LinkCut`]).
//! - **T3 (D2), confirmed gone.** Three episodes hold B dead for real as A sees it —
//!   the link cut for good — and assert what ends the hold: in plain mode only
//!   membership's confirmation that B is gone, after which every publish owed to B is
//!   acknowledged within a sweep tick and counted by reason
//!   (`mqttd_publish_resolved_undeliverable_total`); in durable mode, until T5, the
//!   eight-tick countdown too — both the gap that leaves (a clean session behind a
//!   long partition, acknowledged undelivered, now counted) and the failover pause it
//!   keeps (a durable session's publish stored by the lease's new owner and
//!   acknowledged in seconds).
//!
//! What these episodes still show and the design has not reached: in durable mode
//! the first `QoS` 2 publish after the verdict can be answered by closing the
//! connection (ADR 0087 D4 records it as unchanged), and a false verdict at the lease
//! leader moves the session's lease (T5, D8).
//!
//! Two tests at the end assert what T5 must deliver and fail on main, `#[ignore]`d
//! as known defect #973 until it lands: in durable mode a publish held past the
//! eight-tick countdown for a member held dead is acknowledged and never delivered,
//! and one in flight at the verdict is taken by any new matching subscription
//! elsewhere and never reaches the member's subscriber. Nothing else is ignored.

mod common;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use common::{Client, Recv};
use mqtt_cluster::durable_node::build_durable_node_with;
use mqtt_cluster::placement::{Placement, DEFAULT_REPLICAS};
use mqtt_cluster::swim::{Config as SwimConfig, MemberState, Swim};
use mqtt_cluster::swim_auth::SwimAuth;
use mqtt_cluster::swim_driver::MembershipEvent;
use mqtt_cluster::{swim_driver, NodeId};
use mqtt_codec::{Packet, QoS};
use mqtt_storage::{MemorySessionStore, SessionStore};
use mqttd::hub::{Hub, HubCommand, HubTx};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::{mpsc, watch};

use futures_util::future::join_all;

// ---------------------------------------------------------------------------------
// The cluster
// ---------------------------------------------------------------------------------

/// Session storage, and with it which delivery guarantee is in force.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    /// `MQTTD_DURABLE=0`: sessions in memory on the node that hosts them.
    Plain,
    /// The default: the lease group and the quorum-replicated session store.
    Durable,
}

/// Which of the pair dials the peer link (the smaller node id does).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Link {
    /// The node holding the false verdict owns the link. Its dialer keeps dialing
    /// under the verdict (ADR 0087 D5); until that landed nothing redialed before
    /// `Alive`, and this was the orientation that lost everything.
    EvictorDials,
    /// The evicted node owns the link: its dialer redials on its own, and the node
    /// holding the verdict accepts — a link is admitted by its handshake.
    EvictedDials,
}

/// SWIM timings: quick to form (a short protocol period carries the gossip), and
/// **deaf to load**. Nothing in these tests needs real failure detection — the false
/// verdict is injected — and real detection firing would undo the experiment: a
/// `Suspect` A's own SWIM raised about B, refuted, comes back as an `Alive` event,
/// the link manager's `Alive` arm redials B, and every lossy row would flip as if a
/// fix had landed. So a probe waits ten seconds (direct, then indirect) before it
/// suspects anyone, and a suspicion would take two minutes to become a `Dead`. On top
/// of that every episode checks that A's SWIM raised nothing about B while the
/// verdict stood ([`Cluster::membership_moved_only_as_injected`]), so a run in which
/// it did fails saying so.
fn swim_cfg() -> SwimConfig {
    SwimConfig {
        protocol_period_ms: 150,
        ack_timeout_ms: 5000,
        suspicion_timeout_ms: 120_000,
        suspicion_min_timeout_ms: 120_000,
        dead_ttl_ms: 5000,
        indirect_probes: 2,
        gossip_fanout: 8,
        gossip_multiplier: 4,
        ..SwimConfig::default()
    }
}

/// A rule that republishes everything under `fd/in/` to `fd/out/<payload>` — the tests'
/// payload is the publish's own topic, so the derived topic ends as the original did —
/// at the publisher's `QoS` (ADR 0083: the derived message takes its own
/// acknowledgement gate).
const REPUBLISH: &str = r#"
[rules.fwd]
sql = '''
SELECT payload, qos
FROM "fd/in/#"
'''
actions = [{ function = "republish", args = { topic = "fd/out/${payload}", payload = "${payload}" } }]
"#;

struct Node {
    id: NodeId,
    client_addr: SocketAddr,
    swim_addr: String,
    peer_addr: String,
    placement: Arc<RwLock<Placement>>,
    /// The channel this node's link manager reads membership changes from. The SWIM
    /// driver's own events reach it through [`raised`](Self::raised)'s tap; the tests
    /// inject theirs here directly.
    events: mpsc::UnboundedSender<MembershipEvent>,
    /// Every membership change this node's own SWIM driver raised, in order — so a
    /// test can tell the verdict it injected from one real detection produced.
    raised: Arc<Mutex<Vec<(NodeId, MemberState)>>>,
    metrics: Arc<mqtt_observability::metrics::Metrics>,
    plane: Option<mqtt_cluster::durable_plane::DurablePlane>,
    /// The hub, to ask it whether it has caught up ([`HubCommand::Flush`]).
    hub: HubTx,
    /// How many `Dead` verdicts — and confirmations that a peer is gone — this
    /// node's link manager has handed its hub.
    verdicts_handed_to_the_hub: Arc<AtomicUsize>,
    /// Whether the relay in front of this node's peer listener carries links
    /// ([`relay_peer_links`]); `false` cuts the ones it has and refuses new ones.
    links_carried: watch::Sender<bool>,
    /// `true` makes the relay stop moving bytes on the links it has, keeping their
    /// sockets open: a link gone silent, whose writes still succeed on the sending
    /// side and arrive nowhere ([`relay_peer_links`]).
    links_stalled: watch::Sender<bool>,
}

/// A TCP relay in front of a node's peer listener, at the address the node gossips
/// as its own, so that a test can cut a peer link and nothing else: no membership
/// event, no hub command, the gossip untouched. While `carried` is false every
/// relayed connection is closed and every new one is closed as soon as it is
/// accepted, which is what a dialer sees of a peer it cannot reach.
///
/// One link per pair, dialed by the smaller node id — so the relay of the larger of
/// two ids carries exactly the links dialed by smaller ones.
///
/// The relay also makes one instant of a link's life wide enough to test. A node
/// registers a link when the handshake's `Hello` has crossed, and the first thing
/// its peer says on it — its interest, then its `$share` members — arrives a
/// fraction of a millisecond later. What a node does with a publish IN BETWEEN is
/// what the ordering episodes are about (ADR 0087: it must go out behind everything
/// held for the peer), and at that width they would meet the instant only by luck.
/// So the relay passes each side's `Hello` at once and holds what follows it for
/// [`ANNOUNCEMENT_DELAY`], once per connection, in both directions.
///
/// While `stalled` is true the links it has stop moving bytes in either direction
/// and stay open — what a sender sees of a link that has gone silent: its writes
/// succeed and arrive nowhere. Whatever was written meanwhile is lost when the link
/// is then cut. Off unless a test sets it.
async fn relay_peer_links(to: SocketAddr) -> (String, watch::Sender<bool>, watch::Sender<bool>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (carried_tx, carried) = watch::channel(true);
    let (stalled_tx, stalled) = watch::channel(false);
    tokio::spawn(async move {
        loop {
            let Ok((mut dialer, _)) = listener.accept().await else {
                return;
            };
            let mut carried = carried.clone();
            let mut stalled = stalled.clone();
            if !*carried.borrow_and_update() {
                continue;
            }
            tokio::spawn(async move {
                let Ok(mut listener_side) = TcpStream::connect(to).await else {
                    return;
                };
                let _ = dialer.set_nodelay(true);
                let _ = listener_side.set_nodelay(true);
                let (from_dialer, to_dialer) = dialer.split();
                let (from_listener, to_listener) = listener_side.split();
                // Either direction ending ends the link, as a closed socket does.
                let stall = tokio::select! {
                    () = relay_one_way(from_dialer, to_listener) => false,
                    () = relay_one_way(from_listener, to_dialer) => false,
                    _ = carried.wait_for(|carried| !*carried) => false,
                    _ = stalled.wait_for(|stalled| *stalled) => true,
                };
                if stall {
                    // Both sockets stay open and nobody reads them, until the cut.
                    let _ = carried.wait_for(|carried| !*carried).await;
                }
                drop((dialer, listener_side));
            });
        }
    });
    (addr, carried_tx, stalled_tx)
}

/// How long the relay holds what a node says after its `Hello`: ten of the numbered
/// streams' publishes, on every stream, between a link's return and the peer's
/// first announcement on it.
const ANNOUNCEMENT_DELAY: Duration = Duration::from_millis(100);

/// One direction of a relayed peer link: the first frame — the `Hello`, a four-byte
/// big-endian length and its body — at once, everything after it
/// [`ANNOUNCEMENT_DELAY`] late.
async fn relay_one_way(
    mut from: tokio::net::tcp::ReadHalf<'_>,
    mut to: tokio::net::tcp::WriteHalf<'_>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut len = [0u8; 4];
    if from.read_exact(&mut len).await.is_err() {
        return;
    }
    let mut hello = vec![0u8; u32::from_be_bytes(len) as usize];
    assert!(
        hello.len() < 64 * 1024,
        "the first frame of a link is a Hello"
    );
    if from.read_exact(&mut hello).await.is_err()
        || to.write_all(&len).await.is_err()
        || to.write_all(&hello).await.is_err()
    {
        return;
    }
    // SETTLE(peer-announcement-held-back): not a wait for a state — the delay IS the
    // stimulus. It widens the instant between a link forming and the peer's first
    // announcement on it, which is where a publish overtook what was held; nothing
    // observable marks that instant from outside the two hubs.
    tokio::time::sleep(ANNOUNCEMENT_DELAY).await;
    let _ = tokio::io::copy(&mut from, &mut to).await;
    let _ = to.shutdown().await;
}

// The node assembly mirrors production wiring end to end, as `durable_sessions.rs` does.
#[allow(clippy::too_many_lines)]
async fn start_node(id: &str, seeds: Vec<String>, mode: Mode) -> Node {
    let node_id = NodeId(id.to_string());
    let placement = Arc::new(RwLock::new(Placement::new(
        node_id.clone(),
        DEFAULT_REPLICAS,
    )));
    let metrics = Arc::new(mqtt_observability::metrics::Metrics::new("fd"));

    let (store, plane, durable_retained) = match mode {
        Mode::Plain => {
            let store: Arc<dyn SessionStore> = Arc::new(MemorySessionStore::new());
            (store, None, None)
        }
        Mode::Durable => {
            let (store, durable_retained, plane, _driver) = build_durable_node_with(
                node_id.clone(),
                placement.clone(),
                seeds.is_empty(),
                5,
                &BTreeMap::new(),
                None,
                None,
                false,
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
                None,
                common::replica_store(),
                Some(common::founding()),
                false,
            )
            .await;
            (store, Some(plane), Some(durable_retained))
        }
    };
    // The node's hub loops: one, or `MQTTD_HUB_SHARDS` (ADR 0093 Amendment 5).
    let (hub_tx, _loops) = common::spawn_hub_shards(
        || {
            Hub::with_config_and_placement(node_id.clone(), store.clone(), Some(placement.clone()))
                .0
        },
        |hub| {
            if let (Some(plane), Some(retained)) = (&plane, &durable_retained) {
                hub.attach_durable_plane(plane.clone());
                hub.attach_durable_retained(retained.clone());
            }
            // As `main` does for a node with peer networking: the cluster honesty gates
            // apply from the first moment (the settle window, the pending-publish gate).
            hub.set_cluster_configured();
            hub.set_write_elision_ms(common::write_elision_ms());
            hub.attach_metrics(metrics.clone());
        },
    );

    let engine = {
        let set = Arc::new(
            mqtt_rules::RuleSet::parse(REPUBLISH)
                .unwrap_or_else(|e| panic!("test rules must load: {e}"))
                .rules,
        );
        // The sender is leaked on purpose: these rules are never reloaded.
        let (tx, rx) = tokio::sync::watch::channel(set);
        std::mem::forget(tx);
        let engine = mqttd::rules::Rules::new(rx, Arc::from(id), Some(metrics.clone()));
        hub_tx
            .send(HubCommand::AttachRules(engine.clone()))
            .unwrap();
        engine
    };
    let policy = Arc::new(mqttd::conn::ConnPolicy {
        anonymous: None,
        auth: mqttd::conn::auth_handle(Arc::new(mqtt_auth::basic::BasicAuthenticator {
            allow_anonymous: true,
        })),
        authz: mqttd::conn::authz_handle(Arc::new(mqtt_auth::AllowAll)),
        identity_source: mqtt_auth::mtls::IdentitySource::default(),
        audit: Arc::new(mqtt_observability::AuditLog::new()),
        proxy: None,
        node: None,
        store: Some(store),
        connect_timeout: Duration::from_secs(10),
        enhanced: None,
        shutdown: None,
        metrics: Some(metrics.clone()),
        ingress: None,
        rules: Some(engine),
    });
    let client_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client_addr = client_listener.local_addr().unwrap();
    {
        let tx = hub_tx.clone();
        tokio::spawn(async move {
            loop {
                let (stream, peer) = client_listener.accept().await.unwrap();
                tokio::spawn(mqttd::conn::handle_stream(
                    stream,
                    Some(peer),
                    None,
                    policy.clone(),
                    tx.clone(),
                ));
            }
        });
    }

    let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    // What the node gossips as its routing address is the relay in front of it.
    let (peer_addr, links_carried, links_stalled) =
        relay_peer_links(peer_listener.local_addr().unwrap()).await;
    tokio::spawn(mqttd::peer::serve_listener(
        peer_listener,
        node_id.clone(),
        hub_tx.clone(),
        None,
        None,
        plane.clone(),
    ));

    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let swim_addr = socket.local_addr().unwrap().to_string();
    let swim = Swim::new(
        node_id.clone(),
        swim_addr.clone(),
        peer_addr.clone(),
        None,
        1,
        swim_cfg(),
        seeds,
    );
    let (event_tx, event_rx) = mpsc::unbounded_channel();
    let (driver_tx, mut driver_rx) = mpsc::unbounded_channel::<MembershipEvent>();
    let raised = Arc::new(Mutex::new(Vec::new()));
    {
        let (raised, to_link_manager) = (raised.clone(), event_tx.clone());
        tokio::spawn(async move {
            while let Some(event) = driver_rx.recv().await {
                raised.lock().unwrap().push((event.id.clone(), event.state));
                if to_link_manager.send(event).is_err() {
                    break;
                }
            }
        });
    }
    tokio::spawn(swim_driver::run(
        socket,
        swim,
        Duration::from_millis(20),
        driver_tx,
        // This test's own key (#754): a recycled port cannot merge two tests' clusters.
        Some(SwimAuth::new(&common::this_tests_cluster_key())),
        None,
        None,
        None,
        None,
        std::future::pending(),
    ));
    // The link manager reaches the hub through a tap that counts the verdicts it
    // has handed on, so a test can wait for the hub to have APPLIED one. (The
    // members gauge is no such observable: the link manager publishes it before it
    // tells the hub.)
    let verdicts_handed_to_the_hub = Arc::new(AtomicUsize::new(0));
    let (to_hub, mut from_link_manager) = mpsc::unbounded_channel::<HubCommand>();
    {
        let (hub, handed) = (hub_tx.clone(), verdicts_handed_to_the_hub.clone());
        tokio::spawn(async move {
            while let Some(command) = from_link_manager.recv().await {
                let verdict = matches!(
                    command,
                    HubCommand::PeerDead { .. } | HubCommand::PeerGone { .. }
                );
                if hub.send(command).is_err() {
                    break;
                }
                if verdict {
                    handed.fetch_add(1, Ordering::SeqCst);
                }
            }
        });
    }
    tokio::spawn(mqttd::cluster::maintain_peer_links(
        event_rx,
        node_id.clone(),
        mqttd::hub::HubTx::from(to_hub),
        None,
        Some(placement.clone()),
        Some(metrics.clone()),
        plane.clone(),
    ));

    Node {
        id: node_id,
        client_addr,
        swim_addr,
        peer_addr,
        placement,
        events: event_tx,
        raised,
        metrics,
        plane,
        hub: hub_tx,
        verdicts_handed_to_the_hub,
        links_carried,
        links_stalled,
    }
}

/// `a` holds the false verdict about `b`; `c` is a bystander that is told nothing.
struct Cluster {
    a: Node,
    b: Node,
    c: Node,
    mode: Mode,
    /// How many events A's own SWIM had raised when the verdict was injected, and
    /// when it was withdrawn (`usize::MAX` until then).
    raised_at_verdict: AtomicUsize,
    raised_at_heal: AtomicUsize,
    /// [`Fault::LinkCut`]: the instant after the relay stopped carrying the link,
    /// when both hubs had seen it go, and the instant before the relay was told to
    /// carry links again. A publish sent between the first and the last was made
    /// with no link, and no node across it can have answered before the last.
    cut_at: Mutex<Option<Instant>>,
    cut_seen: Mutex<Option<Instant>>,
    restored: Mutex<Option<Instant>>,
}

/// Which node founds the cluster — in durable mode, the lease group's first leader.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Founder {
    Evictor,
    Bystander,
}

impl Cluster {
    async fn start(mode: Mode, link: Link, founder: Founder) -> Self {
        let (a_id, b_id) = match link {
            Link::EvictorDials => ("fd-1", "fd-2"),
            Link::EvictedDials => ("fd-2", "fd-1"),
        };
        let c_id = "fd-3";
        let (a, b, c) = match founder {
            Founder::Evictor => {
                let a = start_node(a_id, vec![], mode).await;
                let b = start_node(b_id, vec![a.swim_addr.clone()], mode).await;
                let c = start_node(c_id, vec![a.swim_addr.clone()], mode).await;
                (a, b, c)
            }
            Founder::Bystander => {
                let c = start_node(c_id, vec![], mode).await;
                let a = start_node(a_id, vec![c.swim_addr.clone()], mode).await;
                let b = start_node(b_id, vec![c.swim_addr.clone()], mode).await;
                (a, b, c)
            }
        };
        let cluster = Cluster {
            a,
            b,
            c,
            mode,
            raised_at_verdict: AtomicUsize::new(0),
            raised_at_heal: AtomicUsize::new(usize::MAX),
            cut_at: Mutex::new(None),
            cut_seen: Mutex::new(None),
            restored: Mutex::new(None),
        };
        let nodes = cluster.nodes();
        wait_until(
            "every node counts three members",
            Duration::from_secs(30),
            || {
                nodes
                    .iter()
                    .all(|n| n.placement.read().unwrap().member_count() == 3)
            },
        )
        .await;
        if mode == Mode::Durable {
            wait_until(
                "the lease group has three voters",
                Duration::from_mins(1),
                || {
                    nodes
                        .iter()
                        .all(|n| n.plane.as_ref().is_some_and(|p| p.voter_count() == 3))
                },
            )
            .await;
        }
        cluster
    }

    fn nodes(&self) -> [&Node; 3] {
        [&self.a, &self.b, &self.c]
    }

    fn node(&self, on: On) -> &Node {
        match on {
            On::A => &self.a,
            On::B => &self.b,
            On::C => &self.c,
        }
    }

    /// A client id whose session `node` owns — in durable mode a persistent session is
    /// served only by its group's committed owner, so the subscriber "on B" must be one
    /// B owns. In plain mode any id is hosted wherever it connects.
    async fn client_id_on(&self, prefix: &str, node: &Node) -> String {
        if self.mode == Mode::Plain {
            return prefix.to_string();
        }
        let nodes = self.nodes();
        let mut found = None;
        wait_until(
            "a client id every node places on the wanted owner",
            Duration::from_mins(1),
            || {
                found = (0..2000).map(|i| format!("{prefix}-{i}")).find(|id| {
                    nodes.iter().all(|n| {
                        n.placement.read().unwrap().committed_session_owner(id)
                            == Some(node.id.clone())
                    })
                });
                found.is_some()
            },
        )
        .await;
        found.expect("checked by the wait")
    }

    fn event(&self, state: MemberState) -> MembershipEvent {
        MembershipEvent {
            id: self.b.id.clone(),
            addr: self.b.swim_addr.clone(),
            peer_addr: self.b.peer_addr.clone(),
            state,
            domain: None,
            gone: false,
        }
    }

    /// A — and only A — is told B is dead: the event A's SWIM driver emits for a `Dead`.
    /// Returns once A's HUB has applied the verdict — the link to B dropped, and
    /// whatever else the verdict does to routing done — so that the first publish of
    /// every flow is made under the verdict and has to cross the redial. Returning
    /// on the members gauge alone would not do: the link manager publishes it before
    /// it tells the hub, and a publish made in between travels the old link and
    /// reads as delivered without having tested anything.
    ///
    /// Nothing waits for the link to be seen DOWN, in either orientation: whichever
    /// node dials it, dials it again within half a second (ADR 0087 D5), and each
    /// hub publishes its link count once a second.
    async fn falsely_declare_b_dead_on_a(&self) {
        self.raised_at_verdict
            .store(self.a.raised.lock().unwrap().len(), Ordering::SeqCst);
        let handed = self.a.verdicts_handed_to_the_hub.clone();
        let before = handed.load(Ordering::SeqCst);
        self.a.events.send(self.event(MemberState::Dead)).unwrap();
        let metrics = self.a.metrics.clone();
        wait_until(
            "A's members gauge counts one dead",
            Duration::from_secs(10),
            || metrics.render().contains("mqttd_members{state=\"dead\"} 1"),
        )
        .await;
        wait_until(
            "A's link manager has handed the verdict to A's hub",
            Duration::from_secs(10),
            || handed.load(Ordering::SeqCst) > before,
        )
        .await;
        // The verdict is in the hub's queue; this barrier is behind it.
        let (reply, applied) = tokio::sync::oneshot::channel();
        self.a.hub.send(HubCommand::Flush { reply }).unwrap();
        tokio::time::timeout(Duration::from_secs(10), applied)
            .await
            .expect("A's hub applies the verdict")
            .expect("A's hub is running");
    }

    /// A — and only A — is told B is **confirmed gone** (ADR 0087 D2): the event A's
    /// SWIM driver raises when B's tombstone is pruned with the parting greeting
    /// unanswered, or when a new generation of B joins. Returns the instant it was
    /// sent, once A's hub has applied it.
    async fn confirm_b_gone_on_a(&self) -> Instant {
        let handed = self.a.verdicts_handed_to_the_hub.clone();
        let before = handed.load(Ordering::SeqCst);
        let sent = Instant::now();
        self.a
            .events
            .send(MembershipEvent {
                gone: true,
                ..self.event(MemberState::Dead)
            })
            .unwrap();
        wait_until(
            "A's link manager has handed the confirmation to A's hub",
            Duration::from_secs(10),
            || handed.load(Ordering::SeqCst) > before,
        )
        .await;
        let (reply, applied) = tokio::sync::oneshot::channel();
        self.a.hub.send(HubCommand::Flush { reply }).unwrap();
        tokio::time::timeout(Duration::from_secs(10), applied)
            .await
            .expect("A's hub applies the confirmation")
            .expect("A's hub is running");
        sent
    }

    /// The relay the A–B link runs through: the one in front of whichever of the two
    /// has the larger node id (the other dials it), which carries no other link —
    /// the bystander has the largest id of the three and dials nobody.
    fn link_between_a_and_b(&self) -> &watch::Sender<bool> {
        if self.a.id.0 < self.b.id.0 {
            &self.b.links_carried
        } else {
            &self.a.links_carried
        }
    }

    /// The relay's stall switch for the A–B link ([`relay_peer_links`]).
    fn stall_between_a_and_b(&self) -> &watch::Sender<bool> {
        if self.a.id.0 < self.b.id.0 {
            &self.b.links_stalled
        } else {
            &self.a.links_stalled
        }
    }

    /// The link between A and B is cut and stays cut: no verdict, no membership
    /// event, the gossip between the two untouched. Returns once BOTH hubs have seen
    /// it go (each publishes its link count on its sweep tick).
    async fn cut_the_link(&self) {
        self.raised_at_verdict
            .store(self.a.raised.lock().unwrap().len(), Ordering::SeqCst);
        self.link_between_a_and_b().send_replace(false);
        *self.cut_at.lock().unwrap() = Some(Instant::now());
        for node in [&self.a, &self.b] {
            wait_until(
                "the hub's link count drops to the one link that is left",
                Duration::from_secs(20),
                || series(node).get("mqttd_peer_links").copied() == Some(1.0),
            )
            .await;
        }
        *self.cut_seen.lock().unwrap() = Some(Instant::now());
    }

    /// The link is restored once an operator could have SEEN the hold, on both
    /// nodes: each reports publishes held for a peer it cannot reach. (A's are owed
    /// to B's subscribers, B's to A's.)
    async fn restore_the_link_once_the_hold_is_visible(&self) {
        for node in [&self.a, &self.b] {
            wait_until(
                "the node reports publishes held for an unreachable peer",
                Duration::from_secs(20),
                || {
                    series(node)
                        .get("mqttd_publish_held_for_unreachable")
                        .is_some_and(|held| *held >= 1.0)
                },
            )
            .await;
        }
        let _ = self.raised_at_heal.compare_exchange(
            usize::MAX,
            self.a.raised.lock().unwrap().len(),
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
        *self.restored.lock().unwrap() = Some(Instant::now());
        self.link_between_a_and_b().send_replace(true);
    }

    /// When the cut link was restored ([`Fault::LinkCut`] only).
    fn restored_at(&self) -> Instant {
        self.restored
            .lock()
            .unwrap()
            .expect("the link was restored")
    }

    /// A's membership heals: the `Alive` event a first-hand refutation raises. Only
    /// the first call marks the end of the verdict.
    fn heal(&self) {
        let _ = self.raised_at_heal.compare_exchange(
            usize::MAX,
            self.a.raised.lock().unwrap().len(),
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
        self.a.events.send(self.event(MemberState::Alive)).unwrap();
    }

    /// The precondition every row of an episode rests on: between the injected `Dead`
    /// and the injected `Alive`, A's own SWIM raised nothing about B. If it did — a
    /// starved runner made a probe of B time out, B refuted, and the resulting real
    /// `Alive` redialed the link — the episode measured something else, and it fails
    /// HERE, naming that, rather than further on looking like a change in the broker.
    #[track_caller]
    fn membership_moved_only_as_injected(&self) {
        let raised = self.a.raised.lock().unwrap();
        let from = self.raised_at_verdict.load(Ordering::SeqCst);
        let to = self.raised_at_heal.load(Ordering::SeqCst).min(raised.len());
        let about_b: Vec<_> = raised[from..to]
            .iter()
            .filter(|(id, _)| *id == self.b.id)
            .collect();
        assert!(
            about_b.is_empty(),
            "VOID EPISODE, not a behaviour change: while the injected verdict stood, A's \
             own SWIM raised {about_b:?} about B (real failure detection fired, most \
             likely on a starved runner), so the routing state did not stay as the test \
             set it. Re-run; if this recurs, the SWIM timings in `swim_cfg` are too tight."
        );
    }
}

async fn wait_until(what: &str, timeout: Duration, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// ---------------------------------------------------------------------------------
// Clients
// ---------------------------------------------------------------------------------

/// How a `QoS` ≥ 1 publish was answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    /// PUBACK (or PUBREC + PUBCOMP) with this v5 reason code, after this long.
    Acked { reason: u8, after: Duration },
    /// No acknowledgement within the bound; the connection stayed open.
    Withheld,
    /// The broker closed the connection instead of answering — how it withholds an
    /// acknowledgement it can neither give nor explain.
    Closed,
}

impl Answer {
    /// A success acknowledgement: the broker told the publisher the message is its own.
    fn acked_ok(self) -> bool {
        matches!(self, Answer::Acked { reason: 0, .. })
    }
    fn after(self) -> Option<Duration> {
        match self {
            Answer::Acked { after, .. } => Some(after),
            _ => None,
        }
    }
}

/// A v5 publisher (so a refusal's reason code would be visible) with its own packet ids.
struct Publisher {
    client: Client,
    addr: SocketAddr,
    id: String,
    next_pkid: u16,
    /// The packet id of the last publish, and the ids acknowledged (with success) only
    /// after the wait for them had ended — an acknowledgement the broker held.
    last_pkid: u16,
    late_acks: Vec<u16>,
    /// When the last publish's success acknowledgement arrived, if it did within
    /// the wait.
    last_acked_at: Option<Instant>,
}

impl Publisher {
    /// Connect a publisher to `on`, under a client id that node owns: a `QoS` 2
    /// publisher's dedup window is durable state of its own session's group.
    async fn connect(cluster: &Cluster, on: On, prefix: &str) -> Self {
        let node = cluster.node(on);
        let id = cluster.client_id_on(prefix, node).await;
        Self {
            client: Client::connect_v5_ok(node.client_addr, &id).await,
            addr: node.client_addr,
            id,
            next_pkid: 1,
            last_pkid: 0,
            late_acks: Vec::new(),
            last_acked_at: None,
        }
    }

    /// Publish `topic` (the payload is the topic) and wait for the answer, completing
    /// the `QoS` 2 handshake if that is what arrives. A publisher the broker closed on
    /// reconnects, as a real client would, so the next publish has a connection.
    async fn publish(&mut self, topic: &str, qos: QoS, retain: bool, within: Duration) -> Answer {
        let pkid = self.next_pkid;
        self.next_pkid = if pkid >= 60_000 { 1 } else { pkid + 1 };
        self.last_pkid = pkid;
        self.client
            .publish_full(topic, topic.as_bytes(), qos, retain, Some(pkid))
            .await;
        let sent = Instant::now();
        let answer = loop {
            let Some(left) = within.checked_sub(sent.elapsed()) else {
                break Answer::Withheld;
            };
            match self.client.recv_bounded(left).await {
                Recv::Packet(Packet::PubAck(a) | Packet::PubComp(a)) if a.pkid == pkid => {
                    break Answer::Acked {
                        reason: a.reason,
                        after: sent.elapsed(),
                    }
                }
                Recv::Packet(Packet::PubRec(a)) if a.pkid == pkid => {
                    if a.reason >= 0x80 {
                        break Answer::Acked {
                            reason: a.reason,
                            after: sent.elapsed(),
                        };
                    }
                    self.client.pubrel(pkid).await;
                }
                // The answer to an earlier publish, arriving after its wait ended.
                Recv::Packet(Packet::PubAck(a)) if a.reason == 0 => self.late_acks.push(a.pkid),
                Recv::Packet(_) => {}
                Recv::Quiet => break Answer::Withheld,
                Recv::Closed => break Answer::Closed,
            }
        };
        if answer == Answer::Closed {
            self.client = Client::connect_v5_ok(self.addr, &self.id).await;
        }
        self.last_acked_at = answer.acked_ok().then(Instant::now);
        answer
    }
}

/// The two publishes of an episode a delivery can be one of, and the one made while
/// the cluster was still healthy (for a session that then went offline).
const TAGS: [&str; 3] = ["healthy", "first", "second"];

fn tag(topic: &str) -> Option<&'static str> {
    TAGS.into_iter().find(|t| topic.ends_with(t))
}

/// Which node of the [`Cluster`] a client is on.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum On {
    A,
    B,
    C,
}

/// One subscriber and what it has received.
struct Sub {
    on: On,
    id: String,
    clean: bool,
    filter: String,
    qos: QoS,
    /// `None` while the client is disconnected (offline by design, or closed on).
    client: Option<Client>,
    /// The broker closed this subscriber's connection while the verdict stood.
    closed_during: bool,
    /// [`TAGS`] received while the verdict stood, and over the whole episode.
    during: Vec<&'static str>,
    ever: Vec<&'static str>,
}

impl Sub {
    async fn connect(
        cluster: &Cluster,
        on: On,
        prefix: &str,
        clean: bool,
        filter: &str,
        qos: QoS,
    ) -> Self {
        let node = cluster.node(on);
        let id = cluster.client_id_on(prefix, node).await;
        let mut last = String::new();
        // A durable attach may not be ready on the first try (ADR 0017).
        for _ in 0..60 {
            match Client::connect_v311_explained(
                node.client_addr,
                &id,
                clean,
                Duration::from_secs(8),
            )
            .await
            {
                Ok((mut client, _)) => {
                    client.subscribe(1, filter, qos).await;
                    return Sub {
                        on,
                        id,
                        clean,
                        filter: filter.to_string(),
                        qos,
                        client: Some(client),
                        closed_during: false,
                        during: Vec::new(),
                        ever: Vec::new(),
                    };
                }
                Err(e) => last = e,
            }
        }
        panic!("subscriber {id} never connected to {on:?}: {last}");
    }

    /// Read for `window`, acknowledging every delivery (`QoS` 1 and both `QoS` 2
    /// steps); returns the topics. `standing`: the false verdict is still in force.
    async fn drain(&mut self, window: Duration, standing: bool) -> Vec<String> {
        let Some(client) = self.client.as_mut() else {
            return Vec::new();
        };
        let until = Instant::now() + window;
        let mut topics = Vec::new();
        let mut closed = false;
        while let Some(left) = until.checked_duration_since(Instant::now()) {
            match client.recv_bounded(left).await {
                Recv::Packet(Packet::Publish(p)) => {
                    match (p.qos, p.pkid) {
                        (QoS::AtLeastOnce, Some(pkid)) => client.puback(pkid).await,
                        (QoS::ExactlyOnce, Some(pkid)) => client.pubrec(pkid).await,
                        _ => {}
                    }
                    topics.push(p.topic);
                }
                Recv::Packet(Packet::PubRel(a)) => client.pubcomp(a.pkid).await,
                Recv::Packet(_) => {}
                Recv::Quiet => break,
                Recv::Closed => {
                    closed = true;
                    break;
                }
            }
        }
        if closed {
            self.client = None;
            self.closed_during |= standing;
        }
        for t in topics.iter().filter_map(|t| tag(t)) {
            if standing {
                self.during.push(t);
            }
            self.ever.push(t);
        }
        topics
    }

    /// Come back after a disconnect: a persistent session resumes on whichever node
    /// serves it now (its home first); a clean one reconnects at home and subscribes
    /// again. Leaves the subscriber disconnected if no node takes it yet.
    async fn reconnect(&mut self, cluster: &Cluster) {
        let home = cluster.node(self.on);
        let candidates: Vec<&Node> = if self.clean {
            vec![home]
        } else {
            let mut all = vec![home];
            all.extend(cluster.nodes().into_iter().filter(|n| n.id != home.id));
            all
        };
        for node in candidates {
            if let Ok((mut client, present)) = Client::connect_v311_explained(
                node.client_addr,
                &self.id,
                self.clean,
                Duration::from_secs(4),
            )
            .await
            {
                if self.clean {
                    client.subscribe(1, &self.filter, self.qos).await;
                } else {
                    assert!(present, "persistent session {} must still exist", self.id);
                }
                self.client = Some(client);
                return;
            }
        }
    }
}

// ---------------------------------------------------------------------------------
// Flows: one publisher, the subscribers owed its publishes, and what happened
// ---------------------------------------------------------------------------------

/// What became of one acknowledged-or-not publish, as a client sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    /// Acknowledged, and delivered while the false verdict still stood.
    Delivered,
    /// Acknowledged, and delivered only once the verdict was withdrawn (to the
    /// connected subscriber, or to the session when it resumed).
    DeliveredOnHeal,
    /// **Acknowledged with a success code and never delivered to anyone.** The defect
    /// of issue #973. No episode allows it any more: one that meets it has found
    /// the defect again.
    AckedAndLost,
    /// Not acknowledged (withheld, the connection closed, or refused with a reason
    /// code) and not delivered: the publisher knows, and retries.
    NotAcked,
    /// The acknowledgement was HELD while the verdict stood; once it was withdrawn the
    /// message was delivered and then acknowledged. Nothing lost, nothing claimed
    /// early: the publisher waited.
    HeldUntilHeal,
    /// The acknowledgement was held while the verdict stood, then GIVEN once it was
    /// withdrawn — and the message was never delivered. The same defect as
    /// [`AckedAndLost`](Fate::AckedAndLost), later.
    HeldThenLost,
    /// Not acknowledged, yet delivered: the publisher's retry will be a duplicate,
    /// which `QoS` 1 permits.
    DeliveredUnacked,
}

/// One flow's outcome.
#[derive(Debug, Clone)]
struct Seen {
    /// Published the moment A holds B dead — inside A's routing-settle window.
    first: Answer,
    /// Published once the first was answered — the verdict still standing.
    second: Answer,
    /// Per subscriber (`"b"`, `"c"`, `"a"`): [`TAGS`] received while the verdict stood,
    /// and over the whole episode.
    during: BTreeMap<&'static str, Vec<&'static str>>,
    ever: BTreeMap<&'static str, Vec<&'static str>>,
    /// Whether each publish's acknowledgement arrived only after the wait for it ended.
    acked_late: [bool; 2],
    /// When the first publish's success acknowledgement arrived.
    first_acked_at: Option<Instant>,
    /// A subscriber of this flow had its connection closed while the verdict stood.
    subscriber_closed: bool,
    /// From the `Alive` event to the first publish that reached a subscriber again,
    /// and how many publishes in that interval went unacknowledged.
    healed_after: Option<Duration>,
    unanswered_after_heal: u32,
}

impl Seen {
    fn got(map: &BTreeMap<&'static str, Vec<&'static str>>, which: &str) -> bool {
        map.values().any(|tags| tags.contains(&which))
    }

    fn fate(&self, which: &str) -> Fate {
        let (answer, late) = if which == "first" {
            (self.first, self.acked_late[0])
        } else {
            (self.second, self.acked_late[1])
        };
        match (
            answer.acked_ok(),
            Self::got(&self.during, which),
            Self::got(&self.ever, which),
        ) {
            (true, true, _) => Fate::Delivered,
            (true, false, true) => Fate::DeliveredOnHeal,
            (true, false, false) => Fate::AckedAndLost,
            (false, _, false) if late => Fate::HeldThenLost,
            (false, _, false) => Fate::NotAcked,
            (false, _, true) if late => Fate::HeldUntilHeal,
            (false, _, true) => Fate::DeliveredUnacked,
        }
    }

    fn fates(&self) -> [Fate; 2] {
        [self.fate("first"), self.fate("second")]
    }
}

struct Flow {
    name: &'static str,
    /// Publishes go to `<publish_under>/<tag>`; a subscriber sees them under
    /// `arrives_under` (different only where a rule republishes).
    publish_under: &'static str,
    qos: QoS,
    publisher: Publisher,
    subs: Vec<Sub>,
    first: Answer,
    second: Answer,
    /// The packet ids of the two publishes, to recognise a late acknowledgement.
    pkids: [u16; 2],
    first_acked_at: Option<Instant>,
    healed_after: Option<Duration>,
    unanswered_after_heal: u32,
}

impl Flow {
    async fn new(
        cluster: &Cluster,
        name: &'static str,
        from: On,
        publish_under: &'static str,
        qos: QoS,
        subs: Vec<Sub>,
    ) -> Self {
        Flow {
            name,
            publish_under,
            qos,
            publisher: Publisher::connect(cluster, from, &format!("pub-{name}")).await,
            subs,
            first: Answer::Withheld,
            second: Answer::Withheld,
            pkids: [0; 2],
            first_acked_at: None,
            healed_after: None,
            unanswered_after_heal: 0,
        }
    }

    async fn publish(&mut self, suffix: &str, within: Duration) -> Answer {
        let topic = format!("{}/{suffix}", self.publish_under);
        self.publisher
            .publish(&topic, self.qos, false, within)
            .await
    }

    async fn drain(&mut self, window: Duration, standing: bool) -> Vec<String> {
        let mut all = Vec::new();
        for sub in &mut self.subs {
            all.extend(sub.drain(window, standing).await);
        }
        all
    }

    /// Healthy cluster: publish until a subscriber receives one, then let the rest
    /// arrive. Until then the publishing node has not learned the interest.
    async fn warm(&mut self) {
        for i in 0..200 {
            assert!(
                self.publish(&format!("warm-{i}"), ACK_BOUND)
                    .await
                    .acked_ok(),
                "{}: a healthy cluster acknowledges",
                self.name
            );
            if !self
                .drain(Duration::from_millis(150), false)
                .await
                .is_empty()
            {
                let _ = self.drain(Duration::from_millis(400), false).await;
                return;
            }
        }
        panic!(
            "{}: the healthy cluster never routed a publish to a subscriber",
            self.name
        );
    }

    /// After the heal: publish until a subscriber receives one again, bringing back
    /// subscribers whose connections are gone. Whatever the heal itself re-delivers
    /// arrives no later than that publish does.
    async fn heal(&mut self, cluster: &Cluster) {
        let healing = Instant::now();
        let mut i = 0;
        while healing.elapsed() < HEAL_BOUND {
            for sub in &mut self.subs {
                if sub.client.is_none() {
                    sub.reconnect(cluster).await;
                }
            }
            i += 1;
            if !self
                .publish(&format!("after-{i}"), ACK_BOUND)
                .await
                .acked_ok()
            {
                self.unanswered_after_heal += 1;
            }
            let got = self.drain(Duration::from_millis(250), false).await;
            if got.iter().any(|t| t.contains("/after-")) {
                self.healed_after = Some(healing.elapsed());
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    fn seen(&self) -> Seen {
        let label = |on: On| match on {
            On::A => "a",
            On::B => "b",
            On::C => "c",
        };
        Seen {
            first: self.first,
            second: self.second,
            acked_late: self.pkids.map(|p| self.publisher.late_acks.contains(&p)),
            first_acked_at: self.first_acked_at,
            during: self
                .subs
                .iter()
                .filter(|s| !s.during.is_empty())
                .map(|s| (label(s.on), s.during.clone()))
                .collect(),
            ever: self
                .subs
                .iter()
                .filter(|s| !s.ever.is_empty())
                .map(|s| (label(s.on), s.ever.clone()))
                .collect(),
            subscriber_closed: self.subs.iter().any(|s| s.closed_during),
            healed_after: self.healed_after,
            unanswered_after_heal: self.unanswered_after_heal,
        }
    }
}

/// The counters and gauges of one node, by exposition line (`name{labels}` → value),
/// without histogram series.
fn series(node: &Node) -> BTreeMap<String, f64> {
    node.metrics
        .render()
        .lines()
        .filter(|l| !l.starts_with('#'))
        .filter_map(|l| {
            let (name, value) = l.rsplit_once(' ')?;
            Some((name.to_string(), value.parse().ok()?))
        })
        .filter(|(name, _)| {
            !(name.contains("_bucket") || name.contains("_seconds") || name.ends_with("_sum"))
        })
        .collect()
}

/// The series whose value changed between two readings, as `after - before`.
fn moved(before: &BTreeMap<String, f64>, after: &BTreeMap<String, f64>) -> BTreeMap<String, f64> {
    after
        .iter()
        .filter_map(|(name, v)| {
            let delta = v - before.get(name).copied().unwrap_or(0.0);
            (delta.abs() > f64::EPSILON).then(|| (name.clone(), delta))
        })
        .collect()
}

/// The topics a fresh clean subscriber on `node` is handed as retained for `filter`.
async fn retained_on(node: &Node, id: &str, filter: &str) -> Vec<String> {
    let (mut probe, _) = Client::connect_v311(node.client_addr, id, true).await;
    probe.subscribe(1, filter, QoS::AtLeastOnce).await;
    let mut topics = Vec::new();
    let until = Instant::now() + Duration::from_secs(1);
    while let Some(left) = until.checked_duration_since(Instant::now()) {
        match probe.recv_bounded(left).await {
            Recv::Packet(Packet::Publish(p)) => {
                if let Some(pkid) = p.pkid {
                    probe.puback(pkid).await;
                }
                topics.push(p.topic);
            }
            Recv::Packet(_) => {}
            Recv::Quiet | Recv::Closed => break,
        }
    }
    topics
}

// ---------------------------------------------------------------------------------
// The episode
// ---------------------------------------------------------------------------------

/// How long a publisher waits for an acknowledgement before it is called withheld.
/// The longest one that does come is the first publish's, held for the routing-settle
/// window: seven to ten seconds on an idle machine. The bound is three times that, so
/// a loaded runner does not turn a slow acknowledgement into a withheld one.
const ACK_BOUND: Duration = Duration::from_secs(30);
/// How long after A's `Alive` event a path may take to work again.
const HEAL_BOUND: Duration = Duration::from_mins(2);
/// How long subscribers are read for deliveries that should not come.
const QUIET: Duration = Duration::from_secs(2);

/// Everything one false-`Dead` episode showed.
struct Episode {
    flows: BTreeMap<&'static str, Seen>,
    /// A's series that moved between the verdict and the heal: what an operator
    /// watching A could have seen.
    moved_on_a: BTreeMap<String, f64>,
    /// The answer to the retained publish made on A while the verdict stood.
    retained: Answer,
    /// Whether a fresh subscriber was handed that retained value on B, and on the
    /// bystander C, before the heal; and on B after it.
    reached_b_standing: bool,
    reached_bystander: bool,
    reached_b_healed: bool,
    /// The committed owner of B's persistent session as A, B and C saw it while the
    /// verdict stood (`None` in plain mode, where there are no leases).
    owner_during: [Option<NodeId>; 3],
    /// B's node id.
    b_id: NodeId,
    /// [`Fault::LinkCut`]: when both hubs had seen the link go, and the instant
    /// before it was restored.
    cut_seen: Option<Instant>,
    restored: Option<Instant>,
}

impl Episode {
    fn flow(&self, name: &str) -> &Seen {
        &self.flows[name]
    }

    /// The sum of every moved series of `metric` on A (any labels).
    fn moved(&self, metric: &str) -> f64 {
        self.moved_on_a
            .iter()
            .filter(|(name, _)| name.starts_with(metric))
            .map(|(_, v)| *v)
            .sum()
    }

    /// Assert the fate of `flow`'s two publishes.
    #[track_caller]
    fn expect(&self, flow: &str, fates: [Fate; 2]) {
        self.expect_one_of(flow, [&fates[..1], &fates[1..]]);
    }

    /// Assert that each of `flow`'s two publishes met one of the fates allowed for it
    /// — for the rows where two mechanisms race and either may win.
    #[track_caller]
    fn expect_one_of(&self, flow: &str, allowed: [&[Fate]; 2]) {
        let seen = self.flow(flow);
        let fates = seen.fates();
        assert!(
            allowed[0].contains(&fates[0]) && allowed[1].contains(&fates[1]),
            "flow `{flow}`: the [first, second] publish of the episode met {fates:?}; \
             this test allows {allowed:?}. AckedAndLost and HeldThenLost are the defect \
             of issue #973 — a publish acknowledged and delivered to nobody. \
             Observed: {seen:#?}"
        );
    }

    /// What an operator watching A could and could not have seen: the members gauge
    /// counted one dead, and no drop counter moved.
    #[track_caller]
    fn expect_no_drop_was_counted(&self) {
        assert!(
            (self.moved("mqttd_members{state=\"dead\"}") - 1.0).abs() < f64::EPSILON,
            "the members gauge shows the verdict: {:?}",
            self.moved_on_a
        );
        assert!(
            self.moved("mqttd_publish_dropped_total").abs() < f64::EPSILON,
            "nothing is dropped across a false verdict, so no `publish_dropped` reason \
             may move: {:?}",
            self.moved_on_a
        );
    }
}

/// What an episode does to the pair A–B.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Fault {
    /// A is told B is `Dead` — the false verdict — and told `Alive` again at the end
    /// of the episode, or after `withdrawn_after` if that is set.
    FalseDead { withdrawn_after: Option<Duration> },
    /// The link between A and B is cut and nothing else: no verdict anywhere. It is
    /// restored once both nodes report publishes held for the peer they cannot
    /// reach. (ADR 0087, finding 3: until `$share` membership survived a lost link,
    /// this alone lost `$share` deliveries.)
    LinkCut,
}

/// The subscriber kinds of ADR 0087's table, each with its own publisher and topic
/// tree so that one episode observes them all:
///
/// | flow | publisher | owed to |
/// |---|---|---|
/// | `clean` | A | (a) a clean-session subscriber on B |
/// | `clean-qos2` | A, `QoS` 2 | the same, subscribed at `QoS` 2 |
/// | `persistent` | A | (b)/(c) a persistent session on B, connected |
/// | `offline` | A | (b)/(c) a persistent session on B, offline until the heal |
/// | `share-b` | A | (d) a `$share` group whose only member is on B |
/// | `share-bc` | A | (e) a `$share` group with a member on B and one on C |
/// | `rule` | A | (g) what a rule on A republishes, wanted only on B |
/// | `from-c` | C | a clean-session subscriber on B (the bystander's view of B) |
/// | `reverse` | B | a clean-session subscriber on A (the evicted node's publishes) |
/// | `reverse-share` | B | a `$share` group whose only member is on A |
///
/// (f), retained, is probed separately: see [`Episode::retained`].
// One linear timeline: flows, warm-up, verdict, two publishes each, heal, read back.
#[allow(clippy::too_many_lines)]
async fn episode(
    mode: Mode,
    link: Link,
    founder: Founder,
    heal_after: Option<Duration>,
) -> Episode {
    let fault = Fault::FalseDead {
        withdrawn_after: heal_after,
    };
    episode_under(mode, link, founder, fault).await
}

/// [`episode`], under any [`Fault`].
#[allow(clippy::too_many_lines)]
async fn episode_under(mode: Mode, link: Link, founder: Founder, fault: Fault) -> Episode {
    let cluster = Cluster::start(mode, link, founder).await;
    let q1 = QoS::AtLeastOnce;
    let sub =
        |on, prefix, clean, filter, qos| Sub::connect(&cluster, on, prefix, clean, filter, qos);
    let mut flows = vec![
        Flow::new(
            &cluster,
            "clean",
            On::A,
            "fd/clean",
            q1,
            vec![sub(On::B, "sub-clean", true, "fd/clean/#", q1).await],
        )
        .await,
        Flow::new(
            &cluster,
            "clean-qos2",
            On::A,
            "fd/q2",
            QoS::ExactlyOnce,
            vec![sub(On::B, "sub-q2", true, "fd/q2/#", QoS::ExactlyOnce).await],
        )
        .await,
        Flow::new(
            &cluster,
            "persistent",
            On::A,
            "fd/pers",
            q1,
            vec![sub(On::B, "sub-pers", false, "fd/pers/#", q1).await],
        )
        .await,
        Flow::new(
            &cluster,
            "offline",
            On::A,
            "fd/off",
            q1,
            vec![sub(On::B, "sub-off", false, "fd/off/#", q1).await],
        )
        .await,
        Flow::new(
            &cluster,
            "share-b",
            On::A,
            "fd/shb",
            q1,
            vec![sub(On::B, "sub-shb", true, "$share/gb/fd/shb/#", q1).await],
        )
        .await,
        Flow::new(
            &cluster,
            "share-bc",
            On::A,
            "fd/shbc",
            q1,
            vec![
                sub(On::B, "sub-shbc-b", true, "$share/gbc/fd/shbc/#", q1).await,
                sub(On::C, "sub-shbc-c", true, "$share/gbc/fd/shbc/#", q1).await,
            ],
        )
        .await,
        Flow::new(
            &cluster,
            "rule",
            On::A,
            "fd/in",
            q1,
            vec![sub(On::B, "sub-rule", true, "fd/out/#", q1).await],
        )
        .await,
        Flow::new(
            &cluster,
            "from-c",
            On::C,
            "fd/fromc",
            q1,
            vec![sub(On::B, "sub-fromc", true, "fd/fromc/#", q1).await],
        )
        .await,
        Flow::new(
            &cluster,
            "reverse",
            On::B,
            "fd/rev",
            q1,
            vec![sub(On::A, "sub-rev", true, "fd/rev/#", q1).await],
        )
        .await,
        Flow::new(
            &cluster,
            "reverse-share",
            On::B,
            "fd/rsh",
            q1,
            vec![sub(On::A, "sub-rsh", true, "$share/gr/fd/rsh/#", q1).await],
        )
        .await,
    ];
    let flow_named = |flows: &[Flow], name: &str| {
        flows
            .iter()
            .position(|f| f.name == name)
            .expect("a flow of that name")
    };
    let pers_id = flows[flow_named(&flows, "persistent")].subs[0].id.clone();

    for flow in &mut flows {
        flow.warm().await;
    }
    {
        // The offline session's client goes away; the session, its subscription and
        // B's advertised interest stay. One more healthy publish must be queued for it.
        let at = flow_named(&flows, "offline");
        let offline = &mut flows[at];
        offline.subs[0].client.take().unwrap().disconnect().await;
        assert!(offline.publish("healthy", ACK_BOUND).await.acked_ok());
    }
    let mut retained_pub = Publisher::connect(&cluster, On::A, "pub-retained").await;

    let before = series(&cluster.a);
    match fault {
        Fault::FalseDead { .. } => cluster.falsely_declare_b_dead_on_a().await,
        Fault::LinkCut => cluster.cut_the_link().await,
    }
    let verdict = Instant::now();

    // Every flow publishes at once, each on its own connection: an acknowledgement
    // one flow has to wait for holds no other flow back.
    let withdraw_early = async {
        match fault {
            Fault::FalseDead {
                withdrawn_after: Some(after),
            } => {
                // SETTLE(false-dead-verdict-withdrawn-early): not a wait for a state —
                // the time IS the stimulus. The test asks what a verdict that stands
                // for this long, and no longer, costs; the first publishes are sent,
                // held and answered while it elapses.
                tokio::time::sleep(after.saturating_sub(verdict.elapsed())).await;
                cluster.heal();
            }
            Fault::FalseDead {
                withdrawn_after: None,
            } => {}
            Fault::LinkCut => cluster.restore_the_link_once_the_hold_is_visible().await,
        }
    };
    let (firsts, ()) = tokio::join!(
        join_all(flows.iter_mut().map(|f| f.publish("first", ACK_BOUND))),
        withdraw_early
    );
    for (flow, answer) in flows.iter_mut().zip(firsts) {
        flow.first = answer;
        flow.pkids[0] = flow.publisher.last_pkid;
        flow.first_acked_at = flow.publisher.last_acked_at;
    }
    let seconds = join_all(flows.iter_mut().map(|f| f.publish("second", ACK_BOUND))).await;
    for (flow, answer) in flows.iter_mut().zip(seconds) {
        flow.second = answer;
        flow.pkids[1] = flow.publisher.last_pkid;
    }
    let standing = fault
        == Fault::FalseDead {
            withdrawn_after: None,
        };
    join_all(flows.iter_mut().map(|f| f.drain(QUIET, standing))).await;

    // (f) Retained: published on A, then asked for on B and on C.
    let retained = retained_pub
        .publish("fd/ret/value", q1, true, ACK_BOUND)
        .await;
    let reached_b_standing = !retained_on(&cluster.b, "ret-b-during", "fd/ret/#")
        .await
        .is_empty();
    let reached_bystander = !retained_on(&cluster.c, "ret-c-during", "fd/ret/#")
        .await
        .is_empty();

    let moved_on_a = moved(&before, &series(&cluster.a));
    let owner_during = cluster.nodes().map(|n| {
        n.placement
            .read()
            .unwrap()
            .committed_session_owner(&pers_id)
    });

    if matches!(fault, Fault::FalseDead { .. }) {
        cluster.heal();
    }
    join_all(flows.iter_mut().map(|f| f.heal(&cluster))).await;
    join_all(flows.iter_mut().map(|f| f.drain(QUIET, false))).await;
    let mut reached_b_healed = false;
    let asked = Instant::now();
    while !reached_b_healed && asked.elapsed() < Duration::from_secs(30) {
        reached_b_healed = !retained_on(&cluster.b, "ret-b-after", "fd/ret/#")
            .await
            .is_empty();
    }

    let episode = Episode {
        flows: flows.iter().map(|f| (f.name, f.seen())).collect(),
        moved_on_a,
        retained,
        reached_b_standing,
        reached_bystander,
        reached_b_healed,
        owner_during,
        b_id: cluster.b.id.clone(),
        cut_seen: *cluster.cut_seen.lock().unwrap(),
        restored: *cluster.restored.lock().unwrap(),
    };
    cluster.membership_moved_only_as_injected();
    println!("--- {mode:?}, {link:?}, founder {founder:?}, {fault:?}");
    for (name, seen) in &episode.flows {
        println!(
            "  {name:<11} {:?}  first {:?}  second {:?}  during {:?}  ever {:?}  closed {}  \
             healed after {:?} ({} unanswered)",
            seen.fates(),
            seen.first,
            seen.second,
            seen.during,
            seen.ever,
            seen.subscriber_closed,
            seen.healed_after,
            seen.unanswered_after_heal,
        );
    }
    println!(
        "  retained    {:?}  on B during {}  on C during {}  on B after {}",
        episode.retained,
        episode.reached_b_standing,
        episode.reached_bystander,
        episode.reached_b_healed
    );
    println!(
        "  owner of B's persistent session as A, B, C saw it: {:?}",
        episode.owner_during
    );
    println!(
        "  moved on A: {:?}",
        episode
            .moved_on_a
            .iter()
            .filter(|(n, _)| n.contains("_total") || n.contains("mqttd_members"))
            .collect::<Vec<_>>()
    );
    for (name, seen) in &episode.flows {
        assert!(
            seen.healed_after.is_some(),
            "flow `{name}` must work again within {HEAL_BOUND:?} of the heal: {seen:#?}"
        );
    }
    episode
}

// ---------------------------------------------------------------------------------
// What every episode shows, whichever node dials the link (ADR 0087 D5)
// ---------------------------------------------------------------------------------

use Fate::{Delivered, DeliveredOnHeal, NotAcked};

/// The rows that do not depend on the mode, asserted identically for both link
/// orientations — 0087-T4's acceptance is that the "A dials" and "B dials" columns
/// are the same.
///
/// A's hub drops the link; whichever node owns it dials again within its 500 ms
/// retry, the accept path asks membership nothing, and both sides announce their
/// interest again — so the data path heals in about half a second while A's
/// membership still says `Dead`. Nothing was erased meanwhile (0087-T2): B's interest
/// and its `$share` members stayed in A's tables as unreachable, the first publish of
/// each flow was owed to B and held, and it went out the moment B had said what it
/// routes. The second finds the link there.
///
/// That includes the `$share` rows, which were the last to lose a publish: a group
/// whose only member is on B (`share-b`), and — B having merely lost a link — B's
/// publishes for a group whose only member is on A (`reverse-share`).
#[track_caller]
fn expect_the_link_returns_within_a_second(e: &Episode) {
    for flow in [
        "clean",
        "rule",
        "from-c",
        "reverse",
        "share-b",
        "share-bc",
        "reverse-share",
    ] {
        e.expect(flow, [Delivered, Delivered]);
    }
    e.expect("offline", [DeliveredOnHeal, DeliveredOnHeal]);
    // The offline session lost nothing it was owed BEFORE the verdict.
    assert!(e.flow("offline").ever["b"].contains(&"healthy"));

    // How long a publisher's connection is held (ADR 0087 D3: acknowledgements leave
    // a connection in publish order, so one held publish holds every later one on
    // it). Each flow's first publish is held until B answers it — the redial and a
    // handshake, about half a second on an idle machine. Asserted relative to a
    // yardstick from the same episode, so that load cannot decide it: the `rule`
    // flow's first publish (the original, which nobody subscribes to) is held for
    // the whole routing-settle window, seven to ten seconds.
    let whole_window = e.flow("rule").first.after().expect("acked");
    for flow in ["clean", "offline", "reverse", "share-b", "reverse-share"] {
        let held = e.flow(flow).first.after().expect("acked");
        println!("  held: `{flow}` waited {held:?} for its first acknowledgement");
        assert!(
            held < whole_window,
            "`{flow}`: the first publish waits for the redial ({held:?}), not for the \
             whole window ({whole_window:?})"
        );
    }

    // The operator's view: the verdict is on the members gauge, and nothing was
    // dropped.
    e.expect_no_drop_was_counted();
    // (f) Retained reaches B while the verdict stands: the link is there to carry it.
    assert!(e.retained.acked_ok() && e.reached_b_standing && e.reached_b_healed);
}

// ---------------------------------------------------------------------------------
// Plain mode (`MQTTD_DURABLE=0`): sessions in memory on the node that hosts them
// ---------------------------------------------------------------------------------

/// Plain mode, either orientation: nothing is lost.
#[track_caller]
fn expect_plain_sessions_are_served(e: &Episode) {
    expect_the_link_returns_within_a_second(e);
    for flow in ["clean-qos2", "persistent"] {
        e.expect(flow, [Delivered, Delivered]);
    }
    assert!(
        (e.moved("mqttd_rule_actions_total{rule=\"fwd\",result=\"ok\"}") - 2.0).abs()
            < f64::EPSILON,
        "both republishes were delivered and counted: {:?}",
        e.moved_on_a
    );
}

/// The orientation that used to lose everything (issue #973): the node holding the
/// false verdict dials the pair's link. Until ADR 0087 D5 its `Dead` arm stopped its
/// own dialer, nothing redialed before membership healed, and every `QoS` 1 and
/// `QoS` 2 publish that entered at A for a subscriber only B has — clean session,
/// persistent session (connected or offline), the target of a rule's republish — was
/// acknowledged with a success code and delivered to nobody, the first after the
/// eight-second settle window and the rest at once. Now A keeps dialing a peer it
/// holds `Dead`, and the episode reads as the other orientation does.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn plain_the_evictor_dials_the_link_returns_and_nothing_is_lost() {
    let e = episode(Mode::Plain, Link::EvictorDials, Founder::Evictor, None).await;
    expect_plain_sessions_are_served(&e);
}

/// The other orientation: the evicted node dials the link, and the node holding the
/// verdict accepts and serves it — a link is admitted by its handshake, not by
/// membership.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn plain_the_evicted_peer_dials_the_link_returns_and_nothing_is_lost() {
    let e = episode(Mode::Plain, Link::EvictedDials, Founder::Evictor, None).await;
    expect_plain_sessions_are_served(&e);
}

/// A verdict withdrawn after two seconds, in the orientation where the node that
/// holds it dials. The link was back a second and a half before the withdrawal, so
/// the `Alive` finds a dialer that is already linked and changes nothing: every flow
/// is delivered, and the first publish was acknowledged when the link returned, not
/// when membership healed. (Every delivery of this episode is read after the
/// withdrawal, so a delivered row reads [`Fate::DeliveredOnHeal`] here.)
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn plain_a_verdict_withdrawn_after_two_seconds_finds_the_link_already_back() {
    let e = episode(
        Mode::Plain,
        Link::EvictorDials,
        Founder::Evictor,
        Some(Duration::from_secs(2)),
    )
    .await;
    for flow in ALL_FLOWS {
        e.expect(flow, [DeliveredOnHeal, DeliveredOnHeal]);
    }
    // The first publish was acknowledged when the link returned — well inside the two
    // seconds the verdict stood — not when the verdict was withdrawn.
    let at_return = e.flow("clean").first.after().expect("acked");
    let at_window_end = e.flow("rule").first.after().expect("acked");
    assert!(
        at_return < at_window_end,
        "acknowledged when the link returned ({at_return:?}), not at the end of the \
         window ({at_window_end:?})"
    );
}

/// Every flow of an episode.
const ALL_FLOWS: [&str; 10] = [
    "clean",
    "clean-qos2",
    "persistent",
    "offline",
    "share-b",
    "share-bc",
    "rule",
    "from-c",
    "reverse",
    "reverse-share",
];

/// The flows whose subscriber is on the other side of the A–B link from their
/// publisher: every one but `from-c` (C to B) and `share-bc`, whose group has a
/// member on C.
const ACROSS_THE_CUT_LINK: [&str; 8] = [
    "clean",
    "clean-qos2",
    "persistent",
    "offline",
    "share-b",
    "rule",
    "reverse",
    "reverse-share",
];

/// The link-cut-only row of the matrix: no verdict anywhere. The link between A and
/// B is cut — nothing else — and stays cut until both nodes report publishes held for
/// the peer they cannot reach; then it is restored.
///
/// Every publish made while the link was down is HELD, not acknowledged, and is
/// delivered and acknowledged once the link is back — the ordinary flows as they
/// always were (a lost link has kept a peer's interest since ADR 0042 T9), and since
/// 0087-T2 the two `$share` flows with them. Until then a lost link dropped the
/// peer's `$share` membership (ADR 0087, finding 3): `share-b` and `reverse-share`
/// found no group, were held while the mesh was not whole, and were acknowledged
/// when the link returned, placed with nobody.
///
/// (Every delivery of this episode is read after the link is restored, so a
/// delivered row reads [`Fate::DeliveredOnHeal`]; `from-c` and `share-bc` never
/// depended on the cut link at all.)
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn plain_a_link_cut_with_no_verdict_holds_every_publish_and_delivers_it() {
    for link in [Link::EvictorDials, Link::EvictedDials] {
        let e = episode_under(Mode::Plain, link, Founder::Evictor, Fault::LinkCut).await;
        for flow in ALL_FLOWS {
            e.expect(flow, [DeliveredOnHeal, DeliveredOnHeal]);
        }
        assert!(e.flow("offline").ever["b"].contains(&"healthy"));
        // Held for as long as the link was down, and not for a routing-settle window
        // on top of it.
        for flow in ["clean", "share-b", "reverse", "reverse-share"] {
            let held = e.flow(flow).first.after().expect("acked");
            println!("  held: `{flow}` waited {held:?} with the link cut ({link:?})");
        }
        // HELD, and not merely delivered in the end: every flow whose subscriber is
        // across the cut link made its first publish after both hubs had seen the
        // link go, and none of them was acknowledged before the link was restored.
        // (An acknowledgement given while the link was down and a delivery made
        // after it came back reads `DeliveredOnHeal` just the same; that is the
        // acknowledged-before-anybody-had-it shape of issue #973.)
        let (cut_seen, restored) = (
            e.cut_seen.expect("the link was cut"),
            e.restored.expect("the link was restored"),
        );
        assert!(cut_seen < restored);
        for flow in ACROSS_THE_CUT_LINK {
            let acked_at = e
                .flow(flow)
                .first_acked_at
                .expect("acknowledged with success");
            assert!(
                acked_at >= restored,
                "{link:?}: `{flow}`'s first publish was made with the link cut and \
                 acknowledged {:?} BEFORE the link was restored — no node that owns \
                 its subscriber can have accepted it",
                restored.duration_since(acked_at)
            );
        }
        // No verdict was involved, and nothing was dropped.
        assert!(
            e.moved("mqttd_members{state=\"dead\"}").abs() < f64::EPSILON
                && e.moved("mqttd_publish_dropped_total").abs() < f64::EPSILON,
            "{link:?}: {:?}",
            e.moved_on_a
        );
        assert!(e.retained.acked_ok() && e.reached_b_healed);
    }
}

// ---------------------------------------------------------------------------------
// Durable mode (the default): the lease group and the replicated session store
// ---------------------------------------------------------------------------------

/// A `QoS` 2 publish also records its packet id durably, for the PUBLISHER's session;
/// with a replica of that group on the node A has just written off, the first such
/// write can fail, and the broker then closes the connection rather than acknowledge
/// (not delivered, and the publisher knows). ADR 0087 D4 records it as observed and
/// unchanged by the design; the second publish is delivered.
#[track_caller]
fn expect_durable_qos2(e: &Episode) {
    e.expect_one_of("clean-qos2", [&[Delivered, NotAcked], &[Delivered]]);
}

/// Durable mode, the false verdict held by a node that is NOT the lease group's
/// leader, which dials the link. Nothing moves the leases, and since ADR 0087 D5 the
/// link is back in a second: a persistent session that B's lease group owns — the
/// subscriber the README's durability claim is about — receives both publishes while
/// the verdict stands. (Until D5 this episode lost both, connected or offline, and
/// the durable plane never heard of them.)
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn durable_a_follower_evictor_dials_and_a_durable_session_is_served() {
    let e = episode(Mode::Durable, Link::EvictorDials, Founder::Bystander, None).await;

    expect_the_link_returns_within_a_second(&e);
    expect_durable_qos2(&e);
    e.expect("persistent", [Delivered, Delivered]);

    // The leases did not move: B and C still name B the session's owner. (A has no
    // committed owner for it at all — the owner is not a member in A's view.)
    let b = e.owner_during[1].clone().expect("B knows the owner");
    assert_eq!(e.owner_during, [None, Some(b.clone()), Some(b)]);
}

/// Durable mode, the false verdict held by the lease group's LEADER — either
/// orientation. Here the verdict does more than drop routing state: the leader
/// reassigns B's groups, so the durable session's committed owner becomes C while B
/// is alive and serving the session's connected client. The link is back within a
/// second and the data path with it, so nothing owed to a session is lost — B closes
/// the durable session's connection for its client to follow the lease, and the
/// publishes reach that client as it resumes (a duplicate is possible: the client is
/// moved).
///
/// That the lease moves at all on a false verdict is the availability cost ADR 0087
/// §4 names; what keeps a publish safe across it without relying on the redial is
/// T5 (D8).
#[track_caller]
fn expect_sessions_follow_the_lease(e: &Episode) {
    expect_the_link_returns_within_a_second(e);
    expect_durable_qos2(e);
    let reaches_the_session: &[Fate] = &[Delivered, DeliveredOnHeal];
    e.expect_one_of("persistent", [reaches_the_session, reaches_the_session]);

    // The false verdict moved the session's lease away from the node serving it.
    let [a_says, _, c_says] = e.owner_during.clone();
    assert_eq!(a_says, c_says, "the leader's reassignment is committed");
    assert_ne!(
        a_says.as_ref(),
        Some(&e.b_id),
        "and it is no longer B's: {:?}",
        e.owner_during
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn durable_a_leader_evictor_dials_the_lease_moves_and_sessions_follow_it() {
    let e = episode(Mode::Durable, Link::EvictorDials, Founder::Evictor, None).await;
    expect_sessions_follow_the_lease(&e);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn durable_the_evicted_peer_dials_the_link_returns_and_sessions_follow_the_lease() {
    let e = episode(Mode::Durable, Link::EvictedDials, Founder::Evictor, None).await;
    expect_sessions_follow_the_lease(&e);
}

// ---------------------------------------------------------------------------------
// Publish order across a heal (ADR 0087, 0087-T2b)
// ---------------------------------------------------------------------------------

/// How often a numbered stream publishes: fast enough that publishes are arriving
/// at the origin in the instant the link returns.
const PACE: Duration = Duration::from_millis(10);

/// The most publishes a numbered stream has unacknowledged at once. A v5 publisher
/// honours the broker's Receive Maximum (256 by default; exceeding it is `0x93` and a
/// closed connection), so one whose acknowledgements are held for an outage stops
/// here and goes on when they arrive — as a real client's flow control does.
const WINDOW: usize = 200;

/// One numbered stream: a publisher that sends `0, 1, 2, …` to ONE topic without
/// waiting for acknowledgements — as a telemetry source does — and the subscriber
/// on another node that is owed every one of them, in that order.
struct Stream {
    name: &'static str,
    qos: QoS,
    topic: String,
    publisher: Client,
    subscriber: Client,
    /// Per number: when it was sent, and when its PUBACK (`QoS` 1) or PUBREC
    /// (`QoS` 2: the answer the broker gates) arrived, with the reason code.
    sent: Vec<Instant>,
    acked: Vec<Option<(Instant, u8)>>,
    /// The numbers the subscriber received, in arrival order.
    received: Vec<u64>,
    publisher_closed: bool,
    subscriber_closed: bool,
    /// How many have been sent so far, and how many of them are unanswered, for
    /// the conductor to read.
    sent_so_far: Arc<AtomicUsize>,
    in_flight: Arc<AtomicUsize>,
}

impl Stream {
    /// `filter` is what the subscriber subscribes with — the topic's own tree, or a
    /// `$share` group over it with this subscriber as its only member.
    async fn start(
        cluster: &Cluster,
        name: &'static str,
        from: On,
        to: On,
        qos: QoS,
        clean: bool,
        shared: bool,
    ) -> Self {
        let topic = format!("ord/{name}/n");
        let filter = if shared {
            format!("$share/g-{name}/ord/{name}/#")
        } else {
            format!("ord/{name}/#")
        };
        let to_node = cluster.node(to);
        let sub_id = cluster
            .client_id_on(&format!("ord-sub-{name}"), to_node)
            .await;
        let (mut subscriber, _) = Client::connect_v311_explained(
            to_node.client_addr,
            &sub_id,
            clean,
            Duration::from_secs(8),
        )
        .await
        .unwrap_or_else(|e| panic!("stream `{name}`: the subscriber connects: {e}"));
        subscriber.subscribe(1, &filter, qos).await;
        let from_node = cluster.node(from);
        let pub_id = cluster
            .client_id_on(&format!("ord-pub-{name}"), from_node)
            .await;
        let mut publisher = Client::connect_v5_ok(from_node.client_addr, &pub_id).await;

        // Healthy cluster: publish beside the numbered topic until the subscriber
        // receives one — until then the publishing node has not learned the
        // interest — and let the rest arrive.
        let warm = format!("ord/{name}/warm");
        let mut routed = false;
        for i in 0..200u16 {
            publisher
                .publish_full(&warm, b"w", QoS::AtLeastOnce, false, Some(60_001 + i))
                .await;
            let until = Instant::now() + Duration::from_millis(150);
            while let Some(left) = until.checked_duration_since(Instant::now()) {
                match subscriber.recv_bounded(left).await {
                    Recv::Packet(Packet::Publish(p)) => {
                        acknowledge(&mut subscriber, &p).await;
                        routed = true;
                    }
                    Recv::Packet(Packet::PubRel(a)) => subscriber.pubcomp(a.pkid).await,
                    Recv::Packet(_) => {}
                    Recv::Quiet | Recv::Closed => break,
                }
            }
            if routed {
                break;
            }
        }
        assert!(routed, "stream `{name}`: the healthy cluster routes it");
        // Nothing of the warm-up is left on either connection.
        while let Recv::Packet(_) = publisher.recv_bounded(Duration::from_millis(300)).await {}
        loop {
            match subscriber.recv_bounded(Duration::from_millis(300)).await {
                Recv::Packet(Packet::Publish(p)) => acknowledge(&mut subscriber, &p).await,
                Recv::Packet(Packet::PubRel(a)) => subscriber.pubcomp(a.pkid).await,
                Recv::Packet(_) => {}
                Recv::Quiet | Recv::Closed => break,
            }
        }
        Stream {
            name,
            qos,
            topic,
            publisher,
            subscriber,
            sent: Vec::new(),
            acked: Vec::new(),
            received: Vec::new(),
            publisher_closed: false,
            subscriber_closed: false,
            sent_so_far: Arc::new(AtomicUsize::new(0)),
            in_flight: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Publish a number every [`PACE`] until `stop`, then wait for what is still
    /// unacknowledged; and read the subscriber until it has every number, or
    /// nothing more comes.
    // One publisher loop and one subscriber loop over the same stream, side by side.
    #[allow(clippy::too_many_lines)]
    async fn run(&mut self, stop: &std::sync::atomic::AtomicBool) {
        let Stream {
            qos,
            topic,
            publisher,
            subscriber,
            sent,
            acked,
            received,
            publisher_closed,
            subscriber_closed,
            sent_so_far,
            in_flight,
            ..
        } = self;
        let (sent_so_far, in_flight) = (&**sent_so_far, &**in_flight);
        let published = std::sync::atomic::AtomicBool::new(false);
        let publish = async {
            let mut next = Instant::now();
            let mut stopped: Option<Instant> = None;
            let mut answered = 0usize;
            loop {
                let stopping = stop.load(Ordering::SeqCst);
                if stopping && stopped.is_none() {
                    stopped = Some(Instant::now());
                }
                in_flight.store(sent.len() - answered, Ordering::SeqCst);
                if !stopping && Instant::now() >= next && sent.len() - answered < WINDOW {
                    let n = sent.len();
                    let pkid = u16::try_from(n + 1).expect("fewer than 60,000 numbers");
                    publisher
                        .publish_full(topic, n.to_string().as_bytes(), *qos, false, Some(pkid))
                        .await;
                    sent.push(Instant::now());
                    acked.push(None);
                    sent_so_far.store(sent.len(), Ordering::SeqCst);
                    next += PACE;
                }
                if let Some(at) = stopped {
                    if acked.iter().all(Option::is_some) || at.elapsed() > ACK_BOUND {
                        break;
                    }
                }
                let wait = next
                    .checked_duration_since(Instant::now())
                    .filter(|_| !stopping)
                    .unwrap_or(PACE);
                match publisher.recv_bounded(wait).await {
                    Recv::Packet(Packet::PubAck(a)) => {
                        answered += usize::from(record(acked, a.pkid, a.reason));
                    }
                    Recv::Packet(Packet::PubRec(a)) => {
                        answered += usize::from(record(acked, a.pkid, a.reason));
                        if a.reason < 0x80 {
                            publisher.pubrel(a.pkid).await;
                        }
                    }
                    Recv::Packet(_) | Recv::Quiet => {}
                    Recv::Closed => {
                        *publisher_closed = true;
                        break;
                    }
                }
            }
            published.store(true, Ordering::SeqCst);
        };
        let subscribe = async {
            let mut done: Option<Instant> = None;
            loop {
                match subscriber.recv_bounded(Duration::from_millis(100)).await {
                    Recv::Packet(Packet::Publish(p)) => {
                        acknowledge(subscriber, &p).await;
                        if p.topic == *topic {
                            let number = std::str::from_utf8(&p.payload)
                                .ok()
                                .and_then(|s| s.parse().ok())
                                .expect("a numbered payload");
                            received.push(number);
                        }
                    }
                    Recv::Packet(Packet::PubRel(a)) => subscriber.pubcomp(a.pkid).await,
                    Recv::Packet(_) => {}
                    Recv::Quiet => {
                        if !published.load(Ordering::SeqCst) {
                            continue;
                        }
                        let since = *done.get_or_insert_with(Instant::now);
                        let all = sent_so_far.load(Ordering::SeqCst);
                        if received.len() >= all || since.elapsed() > ACK_BOUND {
                            break;
                        }
                    }
                    Recv::Closed => {
                        *subscriber_closed = true;
                        break;
                    }
                }
            }
        };
        tokio::join!(publish, subscribe);
    }

    /// Every number was acknowledged with success and delivered, once, in the order
    /// it was published.
    #[track_caller]
    fn expect_everything_arrived_in_publish_order(&self, what: &str) {
        let name = self.name;
        assert!(
            !self.publisher_closed && !self.subscriber_closed,
            "{what}, stream `{name}`: no connection is closed on a client \
             (publisher {}, subscriber {})",
            self.publisher_closed,
            self.subscriber_closed
        );
        let unacked: Vec<usize> = (0..self.sent.len())
            .filter(|i| !matches!(self.acked[*i], Some((_, 0))))
            .collect();
        assert!(
            unacked.is_empty(),
            "{what}, stream `{name}`: every publish is acknowledged with success; \
             these were not: {unacked:?} (answers {:?})",
            unacked
                .iter()
                .map(|i| self.acked[*i].map(|(_, reason)| reason))
                .collect::<Vec<_>>()
        );
        let out_of_order: Vec<(u64, u64)> = self
            .received
            .windows(2)
            .filter(|w| w[1] <= w[0])
            .map(|w| (w[0], w[1]))
            .collect();
        assert!(
            out_of_order.is_empty(),
            "{what}, stream `{name}`: the subscriber must see one publisher's messages \
             on one topic in the order they were published [MQTT-4.6.0-6]; it saw these \
             pairs the wrong way round (or twice): {out_of_order:?}. Received: {:?}",
            self.received
        );
        // Exactly once, at `QoS` 1 too. That is stricter than MQTT, which allows a
        // `QoS` 1 duplicate, and it is deliberate: nothing in these episodes may
        // produce one. The publishers never retry; a forward the origin sends
        // again when the link is back carries the seq it was recorded with, and the
        // receiving node recognises it in its window of that origin's recent
        // forwards (16,384 of them — these streams hold a few hundred) and answers
        // it again instead of applying it again; and no `$share` delivery here has
        // a second member to move to. A duplicate would mean one of those failed.
        let expected: Vec<u64> = (0..self.sent.len() as u64).collect();
        assert_eq!(
            self.received, expected,
            "{what}, stream `{name}`: every acknowledged publish is delivered, once"
        );
    }

    /// The numbers sent in `[from, to)`, with when each was acknowledged.
    fn sent_between(&self, from: Instant, to: Instant) -> Vec<(usize, Instant)> {
        (0..self.sent.len())
            .filter(|i| self.sent[*i] >= from && self.sent[*i] < to)
            .filter_map(|i| Some((i, self.acked[i]?.0)))
            .collect()
    }
}

/// Acknowledge one delivery (the first step, at `QoS` 2).
async fn acknowledge(client: &mut Client, p: &mqtt_codec::packet::Publish) {
    match (p.qos, p.pkid) {
        (QoS::AtLeastOnce, Some(pkid)) => client.puback(pkid).await,
        (QoS::ExactlyOnce, Some(pkid)) => client.pubrec(pkid).await,
        _ => {}
    }
}

/// Record the first answer to the numbered publish with packet id `pkid`; whether
/// this was it.
fn record(acked: &mut [Option<(Instant, u8)>], pkid: u16, reason: u8) -> bool {
    match usize::from(pkid)
        .checked_sub(1)
        .and_then(|i| acked.get_mut(i))
    {
        Some(slot @ None) => {
            *slot = Some((Instant::now(), reason));
            true
        }
        _ => false,
    }
}

/// The numbered streams of one ordering episode, each with its own publisher,
/// topic and subscriber:
///
/// | stream | publisher | subscriber |
/// |---|---|---|
/// | `q1`, `q2` | A | a clean session on B, at `QoS` 1 and at `QoS` 2 |
/// | `pers` | A | a persistent session on B (its deliveries go through its queue) |
/// | `share-q1`, `share-q2` | A | a `$share` group whose only member is on B |
/// | `rev` | B | a clean session on A — the other direction over the same link |
/// | `rev-share` | B | a `$share` group whose only member is on A |
async fn numbered_streams(cluster: &Cluster) -> Vec<Stream> {
    let (q1, q2) = (QoS::AtLeastOnce, QoS::ExactlyOnce);
    vec![
        Stream::start(cluster, "q1", On::A, On::B, q1, true, false).await,
        Stream::start(cluster, "q2", On::A, On::B, q2, true, false).await,
        Stream::start(cluster, "pers", On::A, On::B, q1, false, false).await,
        Stream::start(cluster, "share-q1", On::A, On::B, q1, true, true).await,
        Stream::start(cluster, "share-q2", On::A, On::B, q2, true, true).await,
        Stream::start(cluster, "rev", On::B, On::A, q1, true, false).await,
        Stream::start(cluster, "rev-share", On::B, On::A, q1, true, true).await,
    ]
}

/// Run every stream across `fault`: publishing before it, all the way through it,
/// and after it has healed.
async fn publish_numbered_streams_across(link: Link, fault: Fault) -> (Cluster, Vec<Stream>) {
    let cluster = Cluster::start(Mode::Plain, link, Founder::Evictor).await;
    let mut streams = numbered_streams(&cluster).await;
    let counters: Vec<(Arc<AtomicUsize>, Arc<AtomicUsize>)> = streams
        .iter()
        .map(|s| (s.sent_so_far.clone(), s.in_flight.clone()))
        .collect();
    let every_stream_has_sent = |at_least: &[usize]| {
        counters
            .iter()
            .zip(at_least)
            .all(|((sent, _), least)| sent.load(Ordering::SeqCst) >= *least)
    };
    // ... or cannot send more until an acknowledgement arrives.
    let every_stream_has_sent_or_waits = |at_least: &[usize]| {
        counters
            .iter()
            .zip(at_least)
            .all(|((sent, in_flight), least)| {
                sent.load(Ordering::SeqCst) >= *least || in_flight.load(Ordering::SeqCst) >= WINDOW
            })
    };
    let so_far_plus = |more: usize| -> Vec<usize> {
        counters
            .iter()
            .map(|(sent, _)| sent.load(Ordering::SeqCst) + more)
            .collect()
    };
    let stop = std::sync::atomic::AtomicBool::new(false);
    let conduct = async {
        let healthy = so_far_plus(10);
        wait_until(
            "every stream has published on the healthy cluster",
            Duration::from_secs(30),
            || every_stream_has_sent(&healthy),
        )
        .await;
        match fault {
            Fault::LinkCut => {
                // The streams publish on while both hubs come to see the link gone.
                cluster.cut_the_link().await;
                let under_the_cut = so_far_plus(20);
                wait_until(
                    "every stream has published with the link cut",
                    Duration::from_secs(30),
                    || every_stream_has_sent_or_waits(&under_the_cut),
                )
                .await;
                cluster.restore_the_link_once_the_hold_is_visible().await;
            }
            Fault::FalseDead { .. } => {
                cluster.falsely_declare_b_dead_on_a().await;
                // The link is dialed again half a second after the verdict; the
                // streams publish through its loss, its return and the instant in
                // between, and for a while under the verdict with the link back.
                let under_the_verdict = so_far_plus(200);
                wait_until(
                    "every stream has published under the verdict",
                    Duration::from_mins(1),
                    || every_stream_has_sent(&under_the_verdict),
                )
                .await;
                cluster.heal();
            }
        }
        let healed = so_far_plus(50);
        wait_until(
            "every stream has published after the heal",
            Duration::from_mins(1),
            || every_stream_has_sent(&healed),
        )
        .await;
        stop.store(true, Ordering::SeqCst);
    };
    tokio::join!(join_all(streams.iter_mut().map(|s| s.run(&stop))), conduct);
    cluster.membership_moved_only_as_injected();
    for s in &streams {
        println!(
            "  stream {:<10} {:?}: {} published, {} delivered ({link:?}, {fault:?})",
            s.name,
            s.qos,
            s.sent.len(),
            s.received.len()
        );
    }
    (cluster, streams)
}

/// 0087-T2b, order across a heal — the link alone is cut. Seven numbered streams
/// publish every ten milliseconds before the cut, all through it, and after the
/// link is restored: ordinary and `$share` subscribers, clean and persistent
/// sessions, `QoS` 1 and `QoS` 2, in both directions over the link, for both
/// orientations of the dialer.
///
/// - **Order.** Each subscriber sees its publisher's numbers strictly increasing,
///   and all of them, once. What was held for the peer while the link was down
///   reaches it ahead of what was published after the link came back.
/// - **The acknowledgement was HELD** — for EVERY publish made with the link cut,
///   not only the first of a flow: none of them is acknowledged before the instant
///   the link was restored. (A publish is made with the link cut when it is sent
///   after the relay stopped carrying the link: from then on nothing crosses it,
///   whether or not the hubs have noticed.)
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn plain_a_link_cut_keeps_publish_order_and_holds_every_acknowledgement_until_the_heal() {
    for link in [Link::EvictorDials, Link::EvictedDials] {
        let what = format!("link cut, {link:?}");
        let (cluster, streams) = publish_numbered_streams_across(link, Fault::LinkCut).await;
        let cut_at = cluster.cut_at.lock().unwrap().expect("the link was cut");
        let restored = cluster.restored_at();
        for s in &streams {
            s.expect_everything_arrived_in_publish_order(&what);
            let under_the_cut = s.sent_between(cut_at, restored);
            assert!(
                under_the_cut.len() >= 20,
                "{what}, stream `{}`: publishes were made with the link cut ({})",
                s.name,
                under_the_cut.len()
            );
            let early: Vec<usize> = under_the_cut
                .iter()
                .filter(|(_, acked_at)| *acked_at < restored)
                .map(|(i, _)| *i)
                .collect();
            assert!(
                early.is_empty(),
                "{what}, stream `{}`: {} of the {} publishes made with the link cut were \
                 acknowledged BEFORE it was restored — no node that owns their subscriber \
                 can have accepted them: {early:?}",
                s.name,
                early.len(),
                under_the_cut.len()
            );
            println!(
                "  stream {:<10} {} publishes made with the link cut, none acknowledged \
                 before it was restored",
                s.name,
                under_the_cut.len()
            );
        }
    }
}

/// 0087-T2b, order across a heal — the false verdict. A is told the live B is
/// `Dead` while the same seven streams publish; the link is dropped and dialed
/// again half a second later, and the streams publish through all of it. Each
/// subscriber sees its publisher's numbers strictly increasing, and all of them,
/// once — for both orientations of the dialer.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn plain_a_false_verdict_keeps_publish_order_for_every_subscriber() {
    for link in [Link::EvictorDials, Link::EvictedDials] {
        let what = format!("false verdict, {link:?}");
        let fault = Fault::FalseDead {
            withdrawn_after: None,
        };
        let (_cluster, streams) = publish_numbered_streams_across(link, fault).await;
        for s in &streams {
            s.expect_everything_arrived_in_publish_order(&what);
        }
    }
}

// ---------------------------------------------------------------------------------
// B really dead (ADR 0087 D2, 0087-T3): confirmation, and what it resolves
// ---------------------------------------------------------------------------------

/// How long B stays out of reach and held `Dead` before it is confirmed gone: longer
/// than the eight-tick countdown that ends a hold in durable mode, so a plain-mode
/// hold that outlives it is held by nothing but the absence of a confirmation.
const UNCONFIRMED_FOR: Duration = Duration::from_secs(12);

/// How long after the confirmation a held publish may take to be answered: one sweep
/// tick (one second) and a margin for a loaded runner.
const ANSWERED_WITHIN: Duration = Duration::from_secs(4);

/// B is out of reach for real — the link between A and B is cut and stays cut, and A
/// holds B `Dead` — as A sees a node that has died. Its subscribers are owed what A's
/// publishers send, and held for (ADR 0087 D1); B never answers.
async fn b_dies_as_a_sees_it(cluster: &Cluster) {
    cluster.cut_the_link().await;
    cluster.falsely_declare_b_dead_on_a().await;
}

/// 0087-T3's acceptance in plain mode (`MQTTD_DURABLE=0`), the decisions O1 and O4
/// of 2026-10-14 as built. B dies as A sees it: the link is cut for good and A holds
/// B `Dead`. Each flow's publish is HELD — longer than any countdown — and answered
/// only when membership confirms B gone; then it is acknowledged and COUNTED, not
/// before and not silently:
///
/// | flow | owed to | at confirmation |
/// |---|---|---|
/// | `clean` | a clean session on B | acknowledged, `resolved_undeliverable{reason="peer-gone"}` |
/// | `persistent` | a persistent session on B (non-durable: it lived only there, O4) | the same |
/// | `share-b` | a `$share` group whose only member is on B | acknowledged, `{reason="no-shared-member"}` |
/// | `share-bc` | a `$share` group with a member on C too | delivered to C's member at once |
///
/// Nobody on B receives anything, and no drop counter moves: these were not dropped,
/// they were owed to a node that is gone.
// One linear timeline: four flows, the death, the hold, the confirmation, the counts.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn plain_a_peer_really_dead_is_answered_at_confirmation_and_counted() {
    let cluster = Cluster::start(Mode::Plain, Link::EvictorDials, Founder::Evictor).await;
    let q1 = QoS::AtLeastOnce;
    let sub =
        |on, prefix, clean, filter, qos| Sub::connect(&cluster, on, prefix, clean, filter, qos);
    let mut flows = vec![
        Flow::new(
            &cluster,
            "clean",
            On::A,
            "fd/clean",
            q1,
            vec![sub(On::B, "sub-clean", true, "fd/clean/#", q1).await],
        )
        .await,
        Flow::new(
            &cluster,
            "persistent",
            On::A,
            "fd/pers",
            q1,
            vec![sub(On::B, "sub-pers", false, "fd/pers/#", q1).await],
        )
        .await,
        Flow::new(
            &cluster,
            "share-b",
            On::A,
            "fd/shb",
            q1,
            vec![sub(On::B, "sub-shb", true, "$share/gb/fd/shb/#", q1).await],
        )
        .await,
        Flow::new(
            &cluster,
            "share-bc",
            On::A,
            "fd/shbc",
            q1,
            vec![
                sub(On::B, "sub-shbc-b", true, "$share/gbc/fd/shbc/#", q1).await,
                sub(On::C, "sub-shbc-c", true, "$share/gbc/fd/shbc/#", q1).await,
            ],
        )
        .await,
    ];
    for flow in &mut flows {
        flow.warm().await;
    }
    b_dies_as_a_sees_it(&cluster).await;
    let before = series(&cluster.a);

    let confirm = async {
        // SETTLE(really-dead-unconfirmed-hold): not a wait for a state — the time IS
        // the stimulus. The assertion is that nothing but the confirmation ends the
        // hold, so the hold must be allowed to outlast every clock that could.
        tokio::time::sleep(UNCONFIRMED_FOR).await;
        cluster.confirm_b_gone_on_a().await
    };
    let (answers, gone_at) = tokio::join!(
        join_all(flows.iter_mut().map(|f| f.publish("first", ACK_BOUND))),
        confirm
    );
    for (flow, answer) in flows.iter_mut().zip(&answers) {
        flow.first = *answer;
        flow.first_acked_at = flow.publisher.last_acked_at;
    }
    join_all(flows.iter_mut().map(|f| f.drain(QUIET, true))).await;
    let moved_on_a = moved(&before, &series(&cluster.a));
    cluster.membership_moved_only_as_injected();
    for flow in &flows {
        println!(
            "  {:<11} first {:?}  acked {:?} after the confirmation  received {:?}",
            flow.name,
            flow.first,
            flow.first_acked_at
                .map(|at| at.checked_duration_since(gone_at)),
            flow.seen().during
        );
    }
    println!("  moved on A: {moved_on_a:?}");

    for name in ["clean", "persistent", "share-b"] {
        let flow = flows.iter().find(|f| f.name == name).expect("flow");
        assert!(
            flow.first.acked_ok(),
            "`{name}`: acknowledged: {:?}",
            flow.first
        );
        let acked_at = flow.first_acked_at.expect("acknowledged");
        assert!(
            acked_at >= gone_at,
            "`{name}`: acknowledged {:?} BEFORE B was confirmed gone",
            gone_at.duration_since(acked_at)
        );
        assert!(
            acked_at.duration_since(gone_at) < ANSWERED_WITHIN,
            "`{name}`: answered within a sweep tick of the confirmation, not {:?} later",
            acked_at.duration_since(gone_at)
        );
        assert!(
            flow.seen().during.is_empty(),
            "`{name}`: nobody received it — B is gone: {:?}",
            flow.seen().during
        );
    }
    let bc = flows.iter().find(|f| f.name == "share-bc").expect("flow");
    assert!(
        bc.first_acked_at.is_some_and(|at| at < gone_at)
            && bc
                .seen()
                .during
                .get("c")
                .is_some_and(|t| t.contains(&"first")),
        "`share-bc`: delivered to C's member without waiting: {:?}",
        bc.seen()
    );

    let count = |name: &str| moved_on_a.get(name).copied().unwrap_or(0.0);
    assert!(
        (count("mqttd_publish_resolved_undeliverable_total{reason=\"peer-gone\"}") - 2.0).abs()
            < f64::EPSILON
            && (count("mqttd_publish_resolved_undeliverable_total{reason=\"no-shared-member\"}")
                - 1.0)
                .abs()
                < f64::EPSILON,
        "counted by reason (D9): {moved_on_a:?}"
    );
    assert!(
        moved_on_a
            .keys()
            .all(|n| !n.starts_with("mqttd_publish_dropped_total")),
        "nothing was dropped: {moved_on_a:?}"
    );
}

/// 0087-T3 in durable mode, until 0087-T5: the hold ends at the earlier of the
/// confirmation and the eight-tick countdown, so that a durable failover holds a
/// publisher no longer than it did (ADR 0087 §6 amendment of 2026-10-14). The known
/// gap this leaves, pinned here so that T5 flips it: B is out of reach from A — a
/// node that is NOT the lease leader, so no lease moves — and nobody confirms it
/// gone. A publish for B's clean-session subscriber is acknowledged when the
/// countdown runs out, eight sweep ticks after the verdict, and delivered to nobody;
/// what changed is that it is COUNTED (`reason="hold-expired"`) where it was silent.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn durable_a_peer_out_of_reach_is_answered_at_the_countdown_and_counted() {
    let cluster = Cluster::start(Mode::Durable, Link::EvictorDials, Founder::Bystander).await;
    let q1 = QoS::AtLeastOnce;
    let mut clean = Flow::new(
        &cluster,
        "clean",
        On::A,
        "fd/clean",
        q1,
        vec![Sub::connect(&cluster, On::B, "sub-clean", true, "fd/clean/#", q1).await],
    )
    .await;
    clean.warm().await;
    b_dies_as_a_sees_it(&cluster).await;
    let verdict = Instant::now();
    let before = series(&cluster.a);

    let answer = clean.publish("first", ACK_BOUND).await;
    let acked_at = clean.publisher.last_acked_at;
    clean.drain(QUIET, true).await;
    let moved_on_a = moved(&before, &series(&cluster.a));
    cluster.membership_moved_only_as_injected();
    println!(
        "  clean: {answer:?}, {:?} after the verdict; moved on A: {moved_on_a:?}",
        acked_at.map(|at| at.duration_since(verdict))
    );

    assert!(answer.acked_ok(), "acknowledged: {answer:?}");
    let held = acked_at.expect("acknowledged").duration_since(verdict);
    assert!(
        held >= Duration::from_secs(6) && held < Duration::from_secs(20),
        "held for the countdown — eight one-second sweep ticks from the verdict — and no \
         longer: {held:?}"
    );
    assert!(
        clean.seen().during.is_empty(),
        "delivered to nobody: the T5 gap"
    );
    assert!(
        (moved_on_a
            .get("mqttd_publish_resolved_undeliverable_total{reason=\"hold-expired\"}")
            .copied()
            .unwrap_or(0.0)
            - 1.0)
            .abs()
            < f64::EPSILON,
        "and counted, where it was silent: {moved_on_a:?}"
    );
}

/// 0087-T3's acceptance for a durable session, and the regression guard for the
/// failover pause. A, the lease group's leader, holds the session's owner B dead and
/// cannot reach it — as when B has really died — so A reassigns B's groups and the
/// session's new owner takes it over. A publish for the (offline) session made at
/// the verdict is owed to B and held; when the new owner announces the session's
/// filter it is re-routed there, stored, and that answer acknowledges the publisher
/// — within the failover pause, long before B could be confirmed gone. Nobody
/// confirms B gone in this test: had the hold been left to last until confirmation
/// in durable mode (`dead_ttl`, 30 s), the publisher would be waiting still.
///
/// The session's client then resumes on its new owner and receives the message.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn durable_an_owner_that_dies_holds_its_publishers_for_the_failover_not_for_confirmation() {
    let cluster = Cluster::start(Mode::Durable, Link::EvictorDials, Founder::Evictor).await;
    let q1 = QoS::AtLeastOnce;
    let mut offline = Flow::new(
        &cluster,
        "offline",
        On::A,
        "fd/off",
        q1,
        vec![Sub::connect(&cluster, On::B, "sub-off", false, "fd/off/#", q1).await],
    )
    .await;
    offline.warm().await;
    let session = offline.subs[0].id.clone();
    offline.subs[0]
        .client
        .take()
        .expect("connected")
        .disconnect()
        .await;
    b_dies_as_a_sees_it(&cluster).await;
    let verdict = Instant::now();
    let before = series(&cluster.a);

    let answer = offline.publish("first", ACK_BOUND).await;
    let acked_at = offline.publisher.last_acked_at;
    let held = acked_at.map(|at| at.duration_since(verdict));
    let moved_on_a = moved(&before, &series(&cluster.a));
    // The ack comes from the new owner, which can store the publish only while it holds
    // the session's lease; A learns the committed owner from its durable driver's push,
    // once a tick, so read it until it lands rather than once (issue #1064).
    let owner_on_a = || {
        cluster
            .a
            .placement
            .read()
            .unwrap()
            .committed_session_owner(&session)
    };
    let owner_deadline = Instant::now() + Duration::from_secs(10);
    let mut owner = owner_on_a();
    while owner.as_ref().is_none_or(|o| *o == cluster.b.id) && Instant::now() < owner_deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
        owner = owner_on_a();
    }
    println!("  offline: {answer:?}, {held:?} after the verdict; the session's owner now {owner:?}; moved on A: {moved_on_a:?}");

    assert!(answer.acked_ok(), "acknowledged: {answer:?}");
    let held = held.expect("acknowledged");
    assert!(
        held < Duration::from_secs(20),
        "a durable failover holds a publisher for the failover pause, not until the \
         owner is confirmed gone (`dead_ttl`, 30 s): held {held:?}"
    );
    let owner = owner.expect("the leader committed a new owner");
    assert_ne!(owner, cluster.b.id, "the lease moved off the dead owner");

    // The new owner stored it: the session resumes there and receives it.
    let node = cluster
        .nodes()
        .into_iter()
        .find(|n| n.id == owner)
        .expect("the owner is one of the three");
    let mut received = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    while received.is_empty() {
        assert!(
            Instant::now() < deadline,
            "the session never resumed on {owner:?}"
        );
        let Ok((mut client, present)) = Client::connect_v311_explained(
            node.client_addr,
            &session,
            false,
            Duration::from_secs(4),
        )
        .await
        else {
            continue;
        };
        assert!(present, "the session moved with its lease");
        let until = Instant::now() + QUIET;
        while let Some(left) = until.checked_duration_since(Instant::now()) {
            match client.recv_bounded(left).await {
                Recv::Packet(Packet::Publish(p)) => {
                    if let Some(pkid) = p.pkid {
                        client.puback(pkid).await;
                    }
                    received.push(p.topic);
                }
                Recv::Packet(_) => {}
                Recv::Quiet | Recv::Closed => break,
            }
        }
        if received.is_empty() {
            break;
        }
    }
    assert!(
        received.iter().any(|t| t == "fd/off/first"),
        "the new owner stored the publish for the session: received {received:?}"
    );
    assert!(
        !moved_on_a
            .contains_key("mqttd_publish_resolved_undeliverable_total{reason=\"hold-expired\"}"),
        "the publish was answered by the new owner, not resolved undeliverable: {moved_on_a:?}"
    );
}

// ---------------------------------------------------------------------------------
// Known defect #973, what 0087-T5 (D8) is to close: asserted as the behaviour the
// fix must have, so these FAIL on main and are `#[ignore]`d until it lands
// ---------------------------------------------------------------------------------
//
// ADR 0087's rule: an obligation toward a peer is discharged only by evidence from
// the node that owns the subscriber — its answer, the committed owner's for a
// session the lease plane owns, its own statement that the subscriber is gone, or
// confirmation that it is gone. In durable mode two things still discharge one with
// no such evidence, and each acknowledges a `QoS` 1 publish its subscriber never
// receives: the eight-tick countdown (`REROUTE_GRACE_TICKS`, `reason="hold-expired"`)
// and the re-route to any peer that newly announces a matching filter. Both are kept
// on purpose until interest says whether the lease plane owns it (D8; the amendment
// of 2026-10-14), and both are listed in the 1.2.0 release notes' known limits.
//
// The subscriber in both is a CLEAN session on B: it is owed to B and to nobody
// else, whatever the lease plane does, so the only correct ends of the hold are
// B's answer or B confirmed gone — and neither test confirms B gone. B is alive
// throughout and its subscriber connected to it; only A's link to it is cut and A
// holds it `Dead`. The invariant asserted: **acknowledged ⇒ delivered**, and the
// acknowledgement not given before the node that owns the subscriber could answer.

/// The link between A and B is carried again and A's membership withdraws the
/// verdict (the `Alive` a first-hand refutation raises). Returns the instant.
fn restore_the_link_and_withdraw_the_verdict(cluster: &Cluster) -> Instant {
    let at = Instant::now();
    *cluster.restored.lock().unwrap() = Some(at);
    cluster.link_between_a_and_b().send_replace(true);
    cluster.heal();
    at
}

/// Read `sub` until it has received `topic`, or `bound` has passed; every topic it
/// received meanwhile.
async fn read_until_received(sub: &mut Sub, topic: &str, bound: Duration) -> Vec<String> {
    let deadline = Instant::now() + bound;
    let mut got = Vec::new();
    while !got.iter().any(|t| t == topic) && Instant::now() < deadline {
        got.extend(sub.drain(Duration::from_millis(250), false).await);
    }
    got
}

/// How long the subscriber on B is read for the held publish once the link is back:
/// a redial (the dialer's delay is at most 5 s under a verdict), the handshake, B's
/// interest snapshot, the flush — with a wide margin for a loaded runner.
const DELIVERED_WITHIN: Duration = Duration::from_secs(20);

/// What the two tests below assert about one held publish.
#[track_caller]
fn expect_acked_only_once_delivered(
    answer: Answer,
    acked_at: Option<Instant>,
    verdict: Instant,
    restored: Instant,
    received_on_b: &[String],
) {
    let delivered = received_on_b.iter().any(|t| t == "fd/clean/first");
    let acked_after = acked_at.map(|at| at.duration_since(verdict));
    assert!(
        !answer.acked_ok() || delivered,
        "ACKNOWLEDGED AND LOST (#973): the publisher was acknowledged {acked_after:?} after \
         A's verdict and B's clean-session subscriber — connected to B throughout, B alive \
         — never received the publish, not even after the link returned {:?} after the \
         verdict; it received {received_on_b:?}",
        restored.duration_since(verdict)
    );
    assert!(
        delivered,
        "the publish is delivered to B's subscriber once the link is back: {answer:?}, \
         received {received_on_b:?}"
    );
    assert!(answer.acked_ok(), "and then acknowledged: {answer:?}");
    let acked_at = acked_at.expect("acknowledged");
    assert!(
        acked_at >= restored,
        "acknowledged {:?} BEFORE B's link returned: nothing B owns had answered",
        restored.duration_since(acked_at)
    );
}

/// KNOWN DEFECT #973 (the hold-expired limit): in durable mode a node that holds a
/// member dead and cannot reach it for eight sweep ticks acknowledges, without
/// delivering, the `QoS` 1 publishes it holds for that member's subscribers.
///
/// B is alive and out of A's reach for 12 s — longer than the countdown — and then
/// the link returns. Nobody confirms B gone, so per ADR 0087 D2 and D8 the publish
/// for B's clean-session subscriber stays owed to B, the publisher waits, and when
/// the link returns it is delivered and then acknowledged. On main the countdown
/// erases B's routing state at the eighth tick (`sweep_verdict_holds` →
/// `erase_peer(.., HoldExpired)`), the publisher is acknowledged ~8 s after the
/// verdict, and when B's link returns nothing is owed to it any more.
///
/// The counterpart that pins today's behaviour is
/// `durable_a_peer_out_of_reach_is_answered_at_the_countdown_and_counted`.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "known defect #973: in durable mode a publish held 8 s for a member held dead and out of reach is acked and never delivered (hold-expired)"]
async fn durable_a_publish_held_past_the_countdown_is_delivered_when_the_link_returns() {
    let cluster = Cluster::start(Mode::Durable, Link::EvictorDials, Founder::Bystander).await;
    let q1 = QoS::AtLeastOnce;
    let mut clean = Flow::new(
        &cluster,
        "clean",
        On::A,
        "fd/clean",
        q1,
        vec![Sub::connect(&cluster, On::B, "sub-clean", true, "fd/clean/#", q1).await],
    )
    .await;
    clean.warm().await;
    b_dies_as_a_sees_it(&cluster).await;
    let verdict = Instant::now();
    let before = series(&cluster.a);

    let restore = async {
        // SETTLE(partition-outlasts-the-countdown): not a wait for a state — the time
        // IS the stimulus. The defect is what the countdown does at its eighth tick,
        // so B must stay out of reach past it before the link may return.
        tokio::time::sleep(UNCONFIRMED_FOR).await;
        restore_the_link_and_withdraw_the_verdict(&cluster)
    };
    let (answer, restored) = tokio::join!(clean.publish("first", ACK_BOUND), restore);
    let acked_at = clean.publisher.last_acked_at;
    let received_on_b =
        read_until_received(&mut clean.subs[0], "fd/clean/first", DELIVERED_WITHIN).await;
    let moved_on_a = moved(&before, &series(&cluster.a));
    cluster.membership_moved_only_as_injected();
    println!(
        "  clean: {answer:?}, acked {:?} after the verdict, link back {:?} after it; B's \
         subscriber received {received_on_b:?}; moved on A: {moved_on_a:?}",
        acked_at.map(|at| at.duration_since(verdict)),
        restored.duration_since(verdict)
    );

    expect_acked_only_once_delivered(answer, acked_at, verdict, restored, &received_on_b);
}

/// What became of a publish in flight at the verdict, in [`in_flight_at_the_verdict`].
struct InFlight {
    answer: Answer,
    acked_at: Option<Instant>,
    verdict: Instant,
    restored: Instant,
    received_on_b: Vec<String>,
}

/// A publish IN FLIGHT at a false verdict — the likeliest shape of one: the A–B link
/// goes silent (the relay stops moving bytes and keeps the sockets open), a publish
/// for B's clean-session subscriber is forwarded on it and never arrives, then the
/// link is cut and A holds B `Dead`. B is alive throughout, its subscriber connected
/// to it. With `monitor`, a client then subscribes to `#` on C. The link returns
/// well inside the eight-tick countdown, so the countdown plays no part.
async fn in_flight_at_the_verdict(monitor: bool) -> InFlight {
    let cluster = Cluster::start(Mode::Durable, Link::EvictorDials, Founder::Bystander).await;
    let q1 = QoS::AtLeastOnce;
    let mut clean = Flow::new(
        &cluster,
        "clean",
        On::A,
        "fd/clean",
        q1,
        vec![Sub::connect(&cluster, On::B, "sub-clean", true, "fd/clean/#", q1).await],
    )
    .await;
    clean.warm().await;
    // The publish must be made on a SETTLED view — as one is in a cluster past its
    // formation — or the settle pass keeps it and re-routes it to B at B's
    // announcement whatever was discharged. A freshly formed cluster's view stays
    // unsettled for some seconds after its first routes work (#1011).
    let a = &cluster.a;
    wait_until(
        "A's routing view is settled and nothing is pending on it",
        Duration::from_mins(1),
        || {
            series(a).iter().all(|(name, value)| {
                !(name.starts_with("mqttd_routing_unsettled") || name == "mqttd_pending_publishes")
                    || *value == 0.0
            })
        },
    )
    .await;
    let before = series(a);
    cluster.stall_between_a_and_b().send_replace(true);

    let elsewhere = async {
        let pending_on_a = || {
            series(a)
                .get("mqttd_pending_publishes")
                .copied()
                .unwrap_or(0.0)
        };
        wait_until(
            "A has forwarded the publish to B on the silent link and waits for B's answer",
            Duration::from_secs(10),
            || pending_on_a() >= 1.0,
        )
        .await;
        b_dies_as_a_sees_it(&cluster).await;
        cluster.stall_between_a_and_b().send_replace(false);
        let verdict = Instant::now();
        let mut monitor_got = Vec::new();
        if monitor {
            let mut monitor = Sub::connect(&cluster, On::C, "monitor", true, "#", q1).await;
            monitor_got =
                read_until_received(&mut monitor, "fd/clean/first", Duration::from_secs(3)).await;
        }
        // Until A has nothing left pending — on main, C's new interest took the
        // publish and its answer retired the entry — or until a bound well inside
        // the countdown, so that the entry a fix keeps does not make the countdown
        // what ends the hold.
        let retire_by = verdict + Duration::from_secs(5);
        while Instant::now() < retire_by && pending_on_a() >= 1.0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        (
            verdict,
            monitor_got,
            restore_the_link_and_withdraw_the_verdict(&cluster),
        )
    };
    let (answer, (verdict, monitor_got, restored)) =
        tokio::join!(clean.publish("first", ACK_BOUND), elsewhere);
    let acked_at = clean.publisher.last_acked_at;
    let received_on_b =
        read_until_received(&mut clean.subs[0], "fd/clean/first", DELIVERED_WITHIN).await;
    let moved_on_a = moved(&before, &series(a));
    cluster.membership_moved_only_as_injected();
    println!(
        "  clean: {answer:?}, acked {:?} after the verdict, link back {:?} after it; C's \
         monitor received {monitor_got:?}; B's subscriber received {received_on_b:?}; \
         moved on A: {moved_on_a:?}",
        acked_at.map(|at| at.checked_duration_since(verdict)),
        restored.duration_since(verdict)
    );
    assert!(
        restored.duration_since(verdict) < Duration::from_secs(7),
        "VOID EPISODE: the link returned {:?} after the verdict, so the eight-tick \
         countdown may have ended the hold",
        restored.duration_since(verdict)
    );
    InFlight {
        answer,
        acked_at,
        verdict,
        restored,
        received_on_b,
    }
}

/// The control for the test below, and passing on main (0087-T2: obligations in
/// flight at a verdict are kept): with nobody else subscribing, the forward lost on
/// the silent link is sent to B again when the link returns, B's subscriber
/// receives it, and only then is the publisher acknowledged. So what the test below
/// adds — one subscription on C — is all that loses the publish there.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn durable_a_publish_in_flight_at_a_verdict_is_delivered_when_the_link_returns() {
    let e = in_flight_at_the_verdict(false).await;
    expect_acked_only_once_delivered(
        e.answer,
        e.acked_at,
        e.verdict,
        e.restored,
        &e.received_on_b,
    );
}

/// KNOWN DEFECT #973 (gap 4 of the 2026-10-13 read-through on the issue; the 1.2.0
/// release notes' "a subscriber on a member wrongly held dead loses a publish if
/// another subscription to its topic appears before the link returns"): in durable
/// mode the re-route that lets a successor stand in for what an unreachable peer is
/// owed matches on the TOPIC, so ANY newly matching subscription elsewhere
/// discharges it.
///
/// [`in_flight_at_the_verdict`] with a monitor subscribing to `#` on C. Correct
/// (ADR 0087 D8): C's monitor is not B's subscriber and its answer discharges
/// nothing B is owed, so when the link is back the forward is sent to B again
/// under its seq, B's subscriber receives it, and only then is the publisher
/// acknowledged — as in the control above. On main C's interest makes C a re-route
/// candidate (`reroute_candidates`), `reroute` → `discharge_unreachable` drops B's
/// obligation, C's `Reached` acknowledges the publisher and retires the entry (it
/// was made on a settled view, so nothing keeps it for the settle pass), and B's
/// subscriber never gets it.
///
/// (A publish made AFTER the verdict is lost the same way only once the countdown
/// is gone: today it is made inside the verdict's eight-tick takeover window, kept
/// for the settle pass, and re-routed to B at B's announcement if the link returns
/// within the window — and erased by the countdown if it does not, the test
/// above's defect.)
///
/// The hub-level counterpart that pins today's behaviour is
/// `a_successor_that_announces_the_interest_discharges_what_the_unreachable_peer_was_owed`
/// (hub/forwarding.rs).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "known defect #973: in durable mode a new matching subscription on another node takes a publish owed to a member wrongly held dead, which never gets it"]
async fn durable_a_new_subscription_elsewhere_does_not_take_what_a_peer_held_dead_is_owed() {
    let e = in_flight_at_the_verdict(true).await;
    expect_acked_only_once_delivered(
        e.answer,
        e.acked_at,
        e.verdict,
        e.restored,
        &e.received_on_b,
    );
}
