//! Durable-session cluster integration test (ADR 0006/0007, workstream E step 4f).
//!
//! Three broker nodes, each with the durable consensus-backed session store, form a
//! cluster purely via SWIM gossip (no static peer list). The lease group bootstraps
//! on the founder and grows to all three; leases are assigned to placement owners.
//!
//! The durability claim is then observable from the **owner alone**: a durable
//! `enqueue` returns `Ok` only once the message is *quorum-durable*, and on a
//! three-node group quorum = the owner plus at least one follower — so a committed
//! enqueue has, by definition, replicated to a peer and would survive the owner's
//! loss. (Serving the session *after* the owner dies is takeover, workstream F.)
//!
//! These also check that a durable node serves ordinary MQTT clients through its hub
//! (`a_durable_node_serves_a_client_pubsub`).
//!
//! **Client-observable durable failover** (`a_persistent_client_resumes_its_session_on_the_new_owner_after_takeover`)
//! — a *persistent* client whose owner is killed reconnects to the **new owner** and
//! resumes its session. This took two fixes, now both landed:
//!
//! 1. **Membership** ([ADR 0016](../../docs/adr/0016-swim-membership-stability.md)
//!    phase 1, tombstone `Dead`): the new owner's `placement.members()` no longer flaps
//!    to a wrong set (killed node resurrected, live survivor dropped), so
//!    `group_replica_set` has a live quorum and recovery does not read the dead node.
//! 2. **Attach path** ([ADR 0017](../../docs/adr/0017-durable-attach-readiness.md)):
//!    during the ~1s before the group's lease reassigns to the new owner the durable
//!    reads return a transient `Unavailable`; the attach now **waits** for an
//!    authoritative answer off the hub loop and resumes the session, or rejects with
//!    Server-unavailable so the client retries — it never silently downgrades a
//!    recoverable session to a fresh one.

mod common;

use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use mqtt_cluster::durable_node::build_durable_node_with;
use mqtt_cluster::placement::{Placement, DEFAULT_REPLICAS};
use mqtt_cluster::swim::{Config as SwimConfig, Swim};
use mqtt_cluster::swim_auth::SwimAuth;
use mqtt_cluster::{swim_driver, NodeId};
use mqtt_core::{ClientId, Message, QoS};
use mqtt_storage::SessionStore;
use mqttd::Hub;
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::mpsc;
use tokio::task::AbortHandle;

/// Tight SWIM timings so discovery converges quickly.
fn swim_cfg() -> SwimConfig {
    SwimConfig {
        protocol_period_ms: 150,
        ack_timeout_ms: 60,
        suspicion_timeout_ms: 500,
        suspicion_min_timeout_ms: 200,
        suspicion_confirmations: 3,
        dead_ttl_ms: 5000,
        indirect_probes: 2,
        gossip_fanout: 8,
        gossip_multiplier: 4,
        awareness_max: 8,
        isolation_rounds: 5,
        reprime_after: 3,
        reprime_on_rescued_probe: true,
        greet_pruned: true,
        suspicion_scales_with_log_n: false,
        confirm_before_dead: true,
        period_from_schedule: true,
        check_relayed_dead: true,
        whole_view_join_reply: true,
    }
}

struct DurableNode {
    node_id: NodeId,
    store: Arc<dyn SessionStore>,
    placement: Arc<RwLock<Placement>>,
    swim_addr: String,
    /// This node's MQTT client listener address, for the client-observable failover
    /// test (a reconnecting client served by the new owner).
    client_addr: SocketAddr,
    /// A clone of this node's durable plane, kept only to observe lease-group
    /// readiness (`voter_count`) from the test.
    plane: mqtt_cluster::durable_plane::DurablePlane,
    /// This node's metrics registry, so tests can read counters (e.g. the retained
    /// divergence meter, ADR 0037).
    metrics: Arc<mqtt_observability::metrics::Metrics>,
    /// Abort handles for every task this node spawned — aborting them all crashes
    /// the node (it stops gossiping, serving, and replicating), so peers detect it
    /// dead and re-elect. Used by the takeover test (workstream F).
    aborts: Vec<AbortHandle>,
}

impl DurableNode {
    /// Crash this node: abort all its tasks so peers see it die, and stop its member
    /// of the lease group, as the stress suite's nodes do.
    ///
    /// That member is not a task of ours to abort: the library runs it in tasks of
    /// its own. Left running it goes on believing it leads. It reaches nobody here,
    /// since the links a node dials end with its dialer, which is aborted, but a
    /// stopped node should not be half a node.
    ///
    /// What still is: a link another node dialled to this one is served by a task
    /// the listener spawned and gave no handle for, so it cannot be aborted from
    /// here, and through it this node's plane would still answer for its copies. The
    /// other nodes end such a link when gossip buries this one.
    async fn kill(&self) {
        for a in &self.aborts {
            a.abort();
        }
        let stopped = tokio::time::timeout(Duration::from_secs(30), self.plane.raft().shutdown());
        assert!(
            stopped.await.is_ok(),
            "{}: its member of the lease group did not stop",
            self.node_id.0
        );
    }

    /// What this node's member of the lease group says of itself, for a failure's
    /// message.
    fn lease_group_view(&self) -> String {
        let view = mqtt_cluster::lease_membership::raft_view(self.plane.raft());
        let ack_age =
            (self.plane.quorum_ack_age_ms()).map_or_else(|| "-".to_owned(), |ms| format!("{ms}ms"));
        format!(
            "{}: leads={} voters={} nodes={} changing={} unfinished={} quorum-ack-age={ack_age}",
            self.node_id.0,
            view.is_leader,
            view.voters.len(),
            view.nodes.len(),
            view.changing,
            view.unfinished.is_some()
        )
    }
}

/// Start one durable broker node: the durable store + lease-group endpoint (the
/// node assembly), the hub with the plane attached, a plaintext peer listener, and
/// SWIM membership driving the mesh. A node with no seeds is the founder.
async fn start_durable_node(id: &str, swim_seeds: Vec<String>) -> DurableNode {
    // Cap 5: every node in these small (≤5) clusters votes, preserving the original
    // all-voters behaviour these tests assert (ADR 0021).
    start_durable_node_capped(id, swim_seeds, 5, None, false).await
}

/// As [`start_durable_node`], but injects a per-commit latency into the lease store —
/// simulating a slow-fsync durable backend so the lease-group timing can be exercised
/// against it deterministically (ADR 0026).
async fn start_durable_node_cfg(
    id: &str,
    swim_seeds: Vec<String>,
    commit_delay: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
) -> DurableNode {
    start_durable_node_capped(id, swim_seeds, 5, commit_delay, false).await
}

/// As [`start_durable_node_cfg`], but with an explicit bounded voter cap `N` (ADR 0021)
/// so a larger cluster can be brought up with only `N` voters and the rest as learners.
// The one-stop node assembly deliberately mirrors production wiring end to end.
#[allow(clippy::too_many_lines)]
async fn start_durable_node_capped(
    id: &str,
    swim_seeds: Vec<String>,
    voter_cap: usize,
    commit_delay: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
    scale_out: bool,
) -> DurableNode {
    let node_id = NodeId(id.to_string());
    let can_bootstrap = swim_seeds.is_empty();
    let placement = Arc::new(RwLock::new(Placement::new(
        node_id.clone(),
        DEFAULT_REPLICAS,
    )));

    let (store, durable_retained, plane, driver) = build_durable_node_with(
        node_id.clone(),
        placement.clone(),
        can_bootstrap,
        voter_cap,
        &std::collections::BTreeMap::new(),
        None,
        commit_delay,
        false,
        // ADR 0073: the scale-out ownership flag, PRE-SET for the falsifier test
        // (the hub sweep that computes it in production has its own unit test).
        Arc::new(std::sync::atomic::AtomicBool::new(scale_out)),
        None,                     // in-memory store: no shard layout to choose (ADR 0076 T2)
        common::replica_store(),  // MQTTD_REPLICA_STORE (ADR 0078)
        Some(common::founding()), // MQTTD_REPLICAS (ADR 0080)
        false,                    // ADR 0094 D5: off until its gate
    )
    .await;
    let plane_observer = plane.clone();
    // Metrics, so tests can read the divergence counter (ADR 0037 P4 convergence
    // proof). One registry per node ("dur" is just the namespace).
    let metrics = Arc::new(mqtt_observability::metrics::Metrics::new("dur"));
    // The node's hub loops: one, or `MQTTD_HUB_SHARDS` (ADR 0093 Amendment 5).
    let (hub_tx, mut aborts) = common::spawn_hub_shards(
        || {
            Hub::with_config_and_placement(node_id.clone(), store.clone(), Some(placement.clone()))
                .0
        },
        |hub| {
            hub.attach_durable_plane(plane.clone());
            // Durable retained (ADR 0037 P3): retained mutations route to the group owner,
            // exactly as production wires it.
            hub.attach_durable_retained(durable_retained.clone());
            hub.attach_metrics(metrics.clone());
        },
    );
    // Killing a node aborts its hub, accept loop, and lease-group driver together.
    aborts.push(driver.abort_handle());

    // MQTT client listener (permissive, served by this node's hub). Clients connect
    // here directly; for the failover test a client reconnects to the new owner.
    let client_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client_addr = client_listener.local_addr().unwrap();
    {
        let tx = hub_tx.clone();
        aborts.push(
            tokio::spawn(async move {
                loop {
                    let (stream, _) = client_listener.accept().await.unwrap();
                    tokio::spawn(mqttd::conn::handle(stream, tx.clone()));
                }
            })
            .abort_handle(),
        );
    }

    // Peer-link listener (plaintext mesh for the test); SWIM gossips its address.
    let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_addr = peer_listener.local_addr().unwrap().to_string();
    aborts.push(
        tokio::spawn(mqttd::peer::serve_listener(
            peer_listener,
            node_id.clone(),
            hub_tx.clone(),
            None,
            None,
            Some(plane_observer.clone()),
        ))
        .abort_handle(),
    );

    // SWIM membership driving the peer mesh.
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let swim_addr = socket.local_addr().unwrap().to_string();
    let swim = Swim::new(
        node_id.clone(),
        swim_addr.clone(),
        peer_addr,
        None,
        1,
        swim_cfg(),
        swim_seeds,
    );
    let (event_tx, event_rx) = mpsc::unbounded_channel();
    // This test's own key (#754), so a killed node's recycled port cannot merge
    // another concurrently running test's cluster into this one.
    let auth = SwimAuth::new(&common::this_tests_cluster_key());
    aborts.push(
        tokio::spawn(swim_driver::run(
            socket,
            swim,
            Duration::from_millis(20),
            event_tx,
            Some(auth),
            None, // no anti-replay sequencing in this test
            None, // no reject sink in this test
            None, // no cluster identity in this harness
            None, // no isolation flag in this test
            std::future::pending(),
        ))
        .abort_handle(),
    );
    aborts.push(
        tokio::spawn(mqttd::cluster::maintain_peer_links(
            event_rx,
            node_id.clone(),
            hub_tx,
            None,
            Some(placement.clone()),
            None,
            Some(plane_observer.clone()),
        ))
        .abort_handle(),
    );

    DurableNode {
        node_id,
        store,
        placement,
        swim_addr,
        client_addr,
        plane: plane_observer,
        metrics,
        aborts,
    }
}

async fn wait_until(timeout: Duration, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !cond() {
        assert!(
            Instant::now() < deadline,
            "cluster did not converge in time"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// ADR 0026 persistent-path coverage: a durable lease group must **form and hold a stable
/// leader** even when the store is slow to commit. A 200ms per-commit latency (simulating a
/// slow-fsync disk — the condition that made the real demo churn) is injected from the start,
/// so the write-heavy bring-up (initialize + add each voter, every write an fsync) runs under
/// it. The relaxed timing (heartbeat 500ms / election 1500–3000ms) tolerates it: the group
/// converges to one leader and the term settles.
///
/// Scope honesty: this is *coverage of the slow-commit write path*, not a deterministic guard
/// for the churn itself. The demo churn is driven by heartbeat/lease maintenance over a real
/// network with latency; this harness's in-process router delivers every RPC instantly, and
/// `commit_delay` only delays the persist path (`save_vote`/`append_to_log`) — empty
/// steady-state heartbeats never persist, so the latency does not reach the lease-maintenance
/// path. A true regression guard needs network-latency injection into the raft RPCs (a
/// madsim/turmoil-style harness — ADR 0024 T7, deferred); the timing fix itself was validated
/// live in the demo (ADR 0026). This test does prove the persistent write path forms and
/// serves under injected fsync latency, which the in-memory tests never exercise.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn lease_group_forms_and_is_stable_under_slow_durable_commits() {
    use mqtt_cluster::node_registry::raft_id;
    use std::sync::atomic::AtomicU64;
    use std::sync::Arc;

    // Deliberately make the founder the *maximum* raft id — NOT the min. This doubles as the
    // ADR 0026 T7 regression guard: the founder must form the group regardless of its id rank
    // (the old min-id bootstrap tiebreak hung a non-min founder at term 0). `can_bootstrap` —
    // not id rank — decides who initializes.
    let mut names = ["lease-stab-1", "lease-stab-2", "lease-stab-3"];
    names.sort_by_key(|n| std::cmp::Reverse(raft_id(&NodeId((*n).to_string()))));

    // 200ms per-commit latency, on from the start so bring-up runs under slow commits.
    let knob = Arc::new(AtomicU64::new(200));
    let a = start_durable_node_cfg(names[0], vec![], Some(knob.clone())).await; // founder = max id
    let b = start_durable_node_cfg(names[1], vec![a.swim_addr.clone()], Some(knob.clone())).await;
    let c = start_durable_node_cfg(names[2], vec![a.swim_addr.clone()], Some(knob.clone())).await;
    let nodes = [&a, &b, &c];

    // Under slow commits, the group must converge to exactly one leader.
    wait_until(Duration::from_secs(40), || {
        nodes.iter().filter(|n| n.plane.lease_role().0).count() == 1
    })
    .await;

    // And the leader holds: the term does not keep climbing over the window.
    let term_before = nodes.iter().map(|n| n.plane.lease_role().1).max().unwrap();
    // SETTLE(lease-term-stability-window): the property is a NEGATIVE — the term does not keep
    // climbing — and a negative about the future needs a window to observe. There is no event
    // meaning "it has stopped re-electing"; only an interval with no term advance shows it. 5 s
    // is many raft election timeouts under the injected slow-commit knob. On a slow machine the
    // window covers MORE election opportunities, so the failure mode is one-sided: it can fail
    // a genuinely unstable group more readily, never pass one falsely.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let term_after = nodes.iter().map(|n| n.plane.lease_role().1).max().unwrap();
    let leaders = nodes.iter().filter(|n| n.plane.lease_role().0).count();

    assert_eq!(
        leaders, 1,
        "exactly one leader must remain under slow commits"
    );
    assert!(
        term_after <= term_before + 1,
        "lease term climbed under slow commits ({term_before} -> {term_after}): \
         the lease group is re-electing — its raft timing is too tight for the store latency"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn enqueue_is_durable_across_a_three_node_cluster() {
    let a = start_durable_node("dur-a", vec![]).await; // founder
    let b = start_durable_node("dur-b", vec![a.swim_addr.clone()]).await;
    let c = start_durable_node("dur-c", vec![a.swim_addr.clone()]).await;
    let nodes = [&a, &b, &c];

    // SWIM converges: every node sees all three members.
    wait_until(Duration::from_secs(20), || {
        nodes
            .iter()
            .all(|n| n.placement.read().unwrap().member_count() == 3)
    })
    .await;

    // A persistent client; its group owner is consistent across nodes (HRW).
    let client = ClientId::from("durable-session-1");
    let owner = a.placement.read().unwrap().owner(&client.0);
    let owner_node = nodes.iter().find(|n| n.node_id == owner).unwrap();

    let msg = Message::new(
        "t".to_string(),
        bytes::Bytes::from_static(b"survives"),
        QoS::AtLeastOnce,
        false,
    );

    // Enqueue on the owner, polling until it COMMITS. A committed enqueue on a
    // three-node group required quorum (owner + ≥1 follower), so the message has
    // replicated to a peer. This waits out the lease group forming, the client's
    // group lease being assigned to the owner, and the peer mesh coming up.
    let deadline = Instant::now() + Duration::from_secs(40);
    loop {
        if owner_node.store.enqueue(&client, &msg).await.is_ok() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "durable enqueue never committed across the cluster"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // The owner replays the committed (quorum-durable) message.
    let pending = owner_node.store.pending(&client, 0, 100).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(&pending[0].message.payload[..], b"survives");
}

/// A durable node must still serve ordinary MQTT clients through its hub: connect,
/// subscribe, publish, deliver — proving the durable store's session operations in
/// the attach/serve path complete (not just direct store reads).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_durable_node_serves_a_client_pubsub() {
    let a = start_durable_node("solo-a", vec![]).await; // founder, bootstraps alone

    // Clean-session client: a fresh subscribe + publish round-trip on the owner node.
    let mut sub = common::Client::connect(a.client_addr, "dur-sub").await;
    sub.subscribe(1, "t", QoS::AtMostOnce).await;
    let mut pubr = common::Client::connect(a.client_addr, "dur-pub").await;
    pubr.publish("t", b"served", QoS::AtMostOnce, None, vec![])
        .await;

    let p = sub.expect_publish().await;
    assert_eq!(&p.payload[..], b"served");

    // A persistent (clean_session=false) connect must also complete its CONNACK —
    // the attach path's durable ensure_session/subscriptions reads have to resolve.
    let (mut persistent, _present) =
        common::Client::connect_v311(a.client_addr, "dur-persistent", false).await;
    persistent.subscribe(2, "p", QoS::AtMostOnce).await;
}

/// A **clean-session** connect to the durable owner of a *cold* group must not stall
/// (ADR 0017): the clean-start discard does a durable `remove` that can trigger a
/// first-touch group recovery on the owner; doing it inline would freeze the hub and
/// delay the CONNACK. With the discard off the hub loop, a fresh clean client connects
/// and round-trips promptly on a three-node cluster.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_clean_session_client_connects_promptly_on_the_group_owner() {
    let a = start_durable_node("dur-a", vec![]).await; // founder
    let b = start_durable_node("dur-b", vec![a.swim_addr.clone()]).await;
    let c = start_durable_node("dur-c", vec![a.swim_addr.clone()]).await;
    let nodes = [&a, &b, &c];

    wait_until(Duration::from_secs(20), || {
        nodes
            .iter()
            .all(|n| n.placement.read().unwrap().member_count() == 3)
    })
    .await;
    wait_until(Duration::from_secs(30), || {
        nodes.iter().all(|n| n.plane.voter_count() == 3)
    })
    .await;

    // Connect a clean subscriber to the **owner** of its group, so its clean-start
    // discard hits the cold-group durable `remove` path that used to stall inline.
    let sub_id = "clean-sub";
    let sub_owner = a.placement.read().unwrap().owner(sub_id);
    let node = nodes.iter().find(|n| n.node_id == sub_owner).unwrap();

    let (mut sub, present) =
        common::Client::connect_v311_within(node.client_addr, sub_id, true, Duration::from_secs(8))
            .await
            .expect("a clean CONNACK must not stall on the cold group owner");
    assert!(!present, "a clean session reports no prior state");
    sub.subscribe(1, "ct", QoS::AtMostOnce).await;

    // A clean publisher on the same node; the QoS-0 message routes locally to the sub.
    let (mut pubr, _) = common::Client::connect_v311_within(
        node.client_addr,
        "clean-pub",
        true,
        Duration::from_secs(8),
    )
    .await
    .expect("a clean CONNACK must not stall");
    pubr.publish("ct", b"hello", QoS::AtMostOnce, None, vec![])
        .await;

    let p = sub.expect_publish().await;
    assert_eq!(&p.payload[..], b"hello");
}

/// The retained value a fresh clean subscriber replays for `topic` on the node at
/// `addr`, or `None` if that node's cache holds nothing. `client_id` must be unique
/// per call.
async fn retained_seen(addr: SocketAddr, client_id: &str, topic: &str) -> Option<Vec<u8>> {
    let mut c = common::Client::connect(addr, client_id).await;
    c.subscribe(1, topic, QoS::AtMostOnce).await;
    match c.try_recv().await {
        Some(mqtt_codec::Packet::Publish(p)) => Some(p.payload.to_vec()),
        _ => None,
    }
}

/// ADR 0037 P4 — the **everyday race**: two clients publish *different* retained
/// values to the SAME topic concurrently on two different nodes, with no partition.
/// Under ADR 0014's raw broadcast each node could apply the other's value last —
/// silent, permanent divergence. Under single-owner retained both mutations commit
/// through the topic's group owner (serialized, tokened) and the post-commit fan-out
/// warms every cache monotonically — so the cluster converges to ONE committed value
/// and the divergence meter stays at zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_retained_publishes_on_two_nodes_converge_cluster_wide() {
    let a = start_durable_node("race-a", vec![]).await; // founder
    let b = start_durable_node("race-b", vec![a.swim_addr.clone()]).await;
    let nodes = [&a, &b];

    wait_until(Duration::from_secs(20), || {
        nodes
            .iter()
            .all(|n| n.placement.read().unwrap().member_count() == 2)
    })
    .await;
    wait_until(Duration::from_secs(30), || {
        nodes.iter().all(|n| n.plane.voter_count() == 2)
    })
    .await;

    // A topic whose group node A owns (HRW — identical from every node's view).
    let topic = (0..10_000)
        .map(|i| format!("race/dev/{i}"))
        .find(|t| a.placement.read().unwrap().owner(t) == a.node_id)
        .unwrap();

    // Prime the pipeline from the NON-owner: B's publish must route to A (owner
    // commit) and fan back out before a fresh subscriber on A replays it. Polling
    // this gates the race on the whole P3+P4 path being up (lease assigned, peer
    // mesh linked, fan-out flowing) without racing the cluster bring-up.
    let mut prime = common::Client::connect(b.client_addr, "race-prime").await;
    let deadline = Instant::now() + Duration::from_secs(40);
    let mut tick = 0;
    loop {
        tick += 1;
        prime.publish_retained(&topic, b"prime").await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        if retained_seen(a.client_addr, &format!("race-up-{tick}"), &topic).await
            == Some(b"prime".to_vec())
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the retained owner-commit + fan-out pipeline never came up"
        );
    }

    // THE RACE: different values for the same topic, published concurrently on the
    // owner (A) and the non-owner (B).
    let mut pub_a = common::Client::connect(a.client_addr, "race-pub-a").await;
    let mut pub_b = common::Client::connect(b.client_addr, "race-pub-b").await;
    tokio::join!(
        pub_a.publish_retained(&topic, b"from-a"),
        pub_b.publish_retained(&topic, b"from-b"),
    );

    // Convergence: fresh subscribers on BOTH nodes replay the SAME committed value,
    // and it is one of the two racing writes (the prime value superseded everywhere).
    // Under ADR 0014 this loop would never exit with crossed broadcasts applied last.
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut round = 0;
    loop {
        round += 1;
        let on_a = retained_seen(a.client_addr, &format!("conv-a{round}"), &topic).await;
        let on_b = retained_seen(b.client_addr, &format!("conv-b{round}"), &topic).await;
        let racing_value = on_a == Some(b"from-a".to_vec()) || on_a == Some(b"from-b".to_vec());
        if on_a.is_some() && on_a == on_b && racing_value {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "caches never converged to one committed racing value: A={on_a:?} B={on_b:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // No divergence was detected anywhere along the way.
    for n in nodes {
        assert!(
            n.metrics.render().contains("retained_divergence_total 0"),
            "the divergence meter must stay at zero"
        );
    }
}

/// Client-observable durable failover (ADR 0016 phase 1 + ADR 0017): a **persistent**
/// client whose owner is killed reconnects to the **new owner** and resumes its session
/// (`session_present=true`). Phase 1 keeps the new owner's replica set correct (no
/// resurrected corpse); ADR 0017 makes the attach **wait** for the group's lease to
/// reassign rather than reporting the recoverable session as absent. The CONNACK is
/// either a resumed session or a Server-unavailable retry — never a silent fresh session.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_persistent_client_resumes_its_session_on_the_new_owner_after_takeover() {
    let a = start_durable_node("dur-a", vec![]).await; // founder
    let b = start_durable_node("dur-b", vec![a.swim_addr.clone()]).await;
    let c = start_durable_node("dur-c", vec![a.swim_addr.clone()]).await;
    let nodes = [&a, &b, &c];

    wait_until(Duration::from_secs(20), || {
        nodes
            .iter()
            .all(|n| n.placement.read().unwrap().member_count() == 3)
    })
    .await;
    wait_until(Duration::from_secs(30), || {
        nodes.iter().all(|n| n.plane.voter_count() == 3)
    })
    .await;

    // A persistent client establishes a session on its owner: clean_session=false + a
    // subscription writes the session meta + subscription durably (quorum-replicated).
    // The attach waits for the lease (ADR 0017), so the first cold connect may take a
    // moment — allow more than the harness's 2s default for the CONNACK.
    let client_id = "failover-resume-1";
    let owner = a.placement.read().unwrap().owner(client_id);
    let owner_node = nodes.iter().find(|n| n.node_id == owner).unwrap();
    {
        let (mut persistent, present) = loop {
            if let Some(ok) = common::Client::connect_v311_within(
                owner_node.client_addr,
                client_id,
                false,
                Duration::from_secs(8),
            )
            .await
            {
                break ok;
            }
        };
        assert!(
            !present,
            "a brand-new persistent session has no prior state"
        );
        persistent.subscribe(1, "t", QoS::AtLeastOnce).await;
        // Drop the connection (client goes offline); the durable session remains.
    }

    // Kill the owner; the survivors drop it and reassign the group to a survivor.
    owner_node.kill().await;
    let survivors: Vec<&&DurableNode> = nodes.iter().filter(|n| n.node_id != owner).collect();
    wait_until(Duration::from_secs(20), || {
        survivors
            .iter()
            .all(|n| n.placement.read().unwrap().member_count() == 2)
    })
    .await;
    let new_owner = survivors[0].placement.read().unwrap().owner(client_id);
    assert_ne!(new_owner, owner, "a survivor must take over the group");
    let new_owner_node = survivors.iter().find(|n| n.node_id == new_owner).unwrap();

    // Reconnect to the new owner. Its attach waits for the lease to reassign and then
    // recovers the session from a quorum of the surviving replicas — resuming it
    // (session_present=true), never silently resetting it. We retry the connect to ride
    // out the brief lease handoff (a refused attempt comes back as `None`).
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some((_client, true)) = common::Client::connect_v311_within(
            new_owner_node.client_addr,
            client_id,
            false,
            Duration::from_secs(8),
        )
        .await
        {
            break; // the new owner recovered and resumed the durable session.
        }
        assert!(
            Instant::now() < deadline,
            "the new owner never resumed the persistent session after takeover"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Client-observable relocation **with a message in flight**: a persistent client
/// subscribes then goes offline; a message published while it is away is durably
/// queued; the owner is killed; the client reconnects to the new owner and the queued
/// message is **replayed** to it. Proves a quorum-durable offline message survives a
/// cross-node takeover and reaches the client end to end (ADR 0001 §5, ADR 0017).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_queued_message_is_replayed_to_the_client_after_takeover() {
    let a = start_durable_node("dur-a", vec![]).await; // founder
    let b = start_durable_node("dur-b", vec![a.swim_addr.clone()]).await;
    let c = start_durable_node("dur-c", vec![a.swim_addr.clone()]).await;
    let nodes = [&a, &b, &c];

    wait_until(Duration::from_secs(20), || {
        nodes
            .iter()
            .all(|n| n.placement.read().unwrap().member_count() == 3)
    })
    .await;
    wait_until(Duration::from_secs(30), || {
        nodes.iter().all(|n| n.plane.voter_count() == 3)
    })
    .await;

    let client_id = "failover-queue-1";
    let owner = a.placement.read().unwrap().owner(client_id);
    let owner_node = nodes.iter().find(|n| n.node_id == owner).unwrap();

    // The persistent subscriber establishes its session (meta + subscription durable),
    // then goes offline.
    {
        let (mut sub, present) = loop {
            if let Some(ok) = common::Client::connect_v311_within(
                owner_node.client_addr,
                client_id,
                false,
                Duration::from_secs(8),
            )
            .await
            {
                break ok;
            }
        };
        assert!(
            !present,
            "a brand-new persistent session has no prior state"
        );
        sub.subscribe(1, "t", QoS::AtLeastOnce).await;
        // Drop the connection: the subscriber is now offline but its session persists.
    }

    // A message queued for the offline subscriber. The durability-critical enqueue
    // commits only across a quorum (owner + ≥1 follower), so once it returns Ok the
    // message is guaranteed to survive the owner's loss. (The hub's publish→offline-
    // queue path is covered by unit tests; here we drive the durable queue directly so
    // the failover assertion is deterministic.)
    let cid = ClientId::from(client_id.to_string());
    let msg = Message::new(
        "t".to_string(),
        bytes::Bytes::from_static(b"in-flight"),
        QoS::AtLeastOnce,
        false,
    );
    let deadline = Instant::now() + Duration::from_secs(40);
    loop {
        if owner_node.store.enqueue(&cid, &msg).await.is_ok() {
            break; // committed across a quorum.
        }
        assert!(
            Instant::now() < deadline,
            "the offline message never durably committed on the owner"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Kill the owner; the survivors reassign the group to a survivor.
    owner_node.kill().await;
    let survivors: Vec<&&DurableNode> = nodes.iter().filter(|n| n.node_id != owner).collect();
    wait_until(Duration::from_secs(20), || {
        survivors
            .iter()
            .all(|n| n.placement.read().unwrap().member_count() == 2)
    })
    .await;
    let new_owner = survivors[0].placement.read().unwrap().owner(client_id);
    assert_ne!(new_owner, owner, "a survivor must take over the group");
    let new_owner_node = survivors.iter().find(|n| n.node_id == new_owner).unwrap();

    // Reconnect to the new owner; on resume the queued message replays to the client.
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut sub = loop {
        if let Some((client, true)) = common::Client::connect_v311_within(
            new_owner_node.client_addr,
            client_id,
            false,
            Duration::from_secs(8),
        )
        .await
        {
            break client; // resumed the session; the replay follows the CONNACK.
        }
        assert!(
            Instant::now() < deadline,
            "the new owner never resumed the persistent session after takeover"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };

    let replayed = sub.expect_publish().await;
    assert_eq!(
        &replayed.payload[..],
        b"in-flight",
        "the queued message must replay to the client through the new owner"
    );
}

/// QoS-2 **inbound exactly-once across an owner failover** (ADR 0001 §5, ADR 0006 §4): the
/// received-packet-id dedup set is replicated session state, so a redelivered PUBLISH (same
/// packet id) after a takeover is de-duplicated by the **new** owner — it is not processed a
/// second time. This is the headline exactly-once guarantee, exercised over a *real* cluster
/// failover: the owner records the receipt (quorum-durable), is killed, and a survivor — which
/// must rebuild the dedup set from a quorum of replicas — still sees the id as a duplicate.
///
/// Like the queue-replay takeover test, this drives the durable store directly so the
/// failover assertion is deterministic (the hub's PUBLISH→`record_received` dedup path is
/// covered by `qos2.rs`); here we prove the *replicated state* survives the owner change.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn qos2_inbound_dedup_survives_owner_takeover() {
    let a = start_durable_node("dur-a", vec![]).await; // founder
    let b = start_durable_node("dur-b", vec![a.swim_addr.clone()]).await;
    let c = start_durable_node("dur-c", vec![a.swim_addr.clone()]).await;
    let nodes = [&a, &b, &c];

    wait_until(Duration::from_secs(20), || {
        nodes
            .iter()
            .all(|n| n.placement.read().unwrap().member_count() == 3)
    })
    .await;
    wait_until(Duration::from_secs(30), || {
        nodes.iter().all(|n| n.plane.voter_count() == 3)
    })
    .await;

    let client_id = "failover-qos2-1";
    let cid = ClientId::from(client_id.to_string());
    let owner = a.placement.read().unwrap().owner(client_id);
    let owner_node = nodes.iter().find(|n| n.node_id == owner).unwrap();

    // The owner records the inbound QoS-2 PUBLISH (packet id 5) and releases its PUBREC.
    // Both commit only across a quorum (owner + ≥1 follower), so once they return Ok they
    // are guaranteed to survive the owner's loss. First receipt → `Fresh`, and the release
    // is what makes the flow an ACKNOWLEDGED one — the only scope in which exactly-once
    // was ever promised (issue #238).
    let deadline = Instant::now() + Duration::from_secs(40);
    loop {
        if let Ok(sighting) = owner_node.store.record_received(&cid, 5).await {
            assert_eq!(
                sighting,
                mqtt_storage::InboundSighting::Fresh,
                "the first receipt of packet id 5 is new"
            );
            owner_node.store.ack_received(&cid, 5).await.unwrap();
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the QoS-2 receipt never durably committed on the owner"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Kill the owner; a survivor takes over the group.
    owner_node.kill().await;
    let survivors: Vec<&&DurableNode> = nodes.iter().filter(|n| n.node_id != owner).collect();
    wait_until(Duration::from_secs(20), || {
        survivors
            .iter()
            .all(|n| n.placement.read().unwrap().member_count() == 2)
    })
    .await;
    let new_owner = survivors[0].placement.read().unwrap().owner(client_id);
    assert_ne!(new_owner, owner, "a survivor must take over the group");
    let new_owner_node = survivors.iter().find(|n| n.node_id == new_owner).unwrap();

    // On the new owner, the redelivered PUBLISH (same packet id 5) must be seen as a
    // DUPLICATE OF AN ACKNOWLEDGED FLOW — the dedup set AND the released-PUBREC bit were
    // rebuilt from a quorum of replicas during takeover, so the message is not delivered a
    // second time. `HeldAcked` is the strong form: merely "held" would not license
    // answering the DUP from the window (issue #238).
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(sighting) = new_owner_node.store.record_received(&cid, 5).await {
            assert_eq!(
                sighting,
                mqtt_storage::InboundSighting::HeldAcked,
                "after takeover, the redelivered packet id 5 must be a duplicate of an \
                 ACKNOWLEDGED flow (the dedup set and its acked bit survived the owner \
                 change) — exactly-once preserved"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the new owner never recovered the QoS-2 dedup set after takeover"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // And the recovered dedup window still lists id 5 (authoritative resume state).
    assert_eq!(
        new_owner_node.store.received(&cid).await.unwrap(),
        vec![5],
        "the recovered session must report packet id 5 as still received-not-completed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_replica_serves_the_session_after_the_owner_dies() {
    let a = start_durable_node("dur-a", vec![]).await; // founder
    let b = start_durable_node("dur-b", vec![a.swim_addr.clone()]).await;
    let c = start_durable_node("dur-c", vec![a.swim_addr.clone()]).await;
    let nodes = [&a, &b, &c];

    // SWIM converges: every node sees all three members.
    wait_until(Duration::from_secs(20), || {
        nodes
            .iter()
            .all(|n| n.placement.read().unwrap().member_count() == 3)
    })
    .await;

    // A persistent client; durably enqueue a message on its owner. A committed
    // enqueue on a three-node group is quorum-durable (owner + ≥1 follower), so the
    // surviving replicas hold it even once the owner is gone.
    let client = ClientId::from("takeover-session-1");
    let owner = a.placement.read().unwrap().owner(&client.0);
    let owner_node = nodes.iter().find(|n| n.node_id == owner).unwrap();
    let msg = Message::new(
        "t".to_string(),
        bytes::Bytes::from_static(b"survives-takeover"),
        QoS::AtLeastOnce,
        false,
    );
    let deadline = Instant::now() + Duration::from_secs(40);
    loop {
        if owner_node.store.enqueue(&client, &msg).await.is_ok() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "durable enqueue never committed across the cluster"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Wait until the lease group has grown to all three voters. Session-log
    // replication (our quorum-append) is independent of raft membership, so an
    // enqueue can commit while b/c are still learners; killing a voter before the
    // group has a surviving quorum would wedge it. A real failover is only safe
    // once losing one node still leaves a raft quorum.
    wait_until(Duration::from_secs(30), || {
        nodes.iter().all(|n| n.plane.voter_count() == 3)
    })
    .await;

    // Kill the owner. The two survivors detect it dead (SWIM), drop it from
    // placement, re-elect the lease leader if needed, and reassign the client's
    // group to a surviving replica at a **new epoch** (fencing the dead owner).
    owner_node.kill().await;
    let survivors: Vec<&&DurableNode> = nodes.iter().filter(|n| n.node_id != owner).collect();
    wait_until(Duration::from_secs(20), || {
        survivors
            .iter()
            .all(|n| n.placement.read().unwrap().member_count() == 2)
    })
    .await;

    // The new owner is a survivor (HRW over the surviving members). It was a
    // replica, so on first touch it rebuilds the committed log from a quorum of the
    // surviving replicas (workstream F) and serves the session — the enqueued
    // message replays with no loss.
    let new_owner = survivors[0].placement.read().unwrap().owner(&client.0);
    assert_ne!(new_owner, owner, "a survivor must take over the group");
    let new_owner_node = survivors.iter().find(|n| n.node_id == new_owner).unwrap();

    // Generous: post-death takeover means a Raft reconfiguration (drop the dead voter)
    // plus a first-touch quorum log rebuild, which can run long on a contended CI runner.
    // A deterministic simulation harness (ADR 0024-T7) would remove the wall-clock margin.
    let deadline = Instant::now() + Duration::from_mins(2);
    let pending = loop {
        let got = new_owner_node.store.pending(&client, 0, 100).await;
        if let Ok(p) = &got {
            if !p.is_empty() {
                break got.unwrap();
            }
        }
        assert!(
            Instant::now() < deadline,
            "the surviving replica never recovered the session after takeover: {} answers \
             {:?}; the lease group: {}",
            new_owner.0,
            got.map(|p| p.len()),
            nodes.map(DurableNode::lease_group_view).join("; ")
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(pending.len(), 1);
    assert_eq!(&pending[0].message.payload[..], b"survives-takeover");
}

/// ADR 0049 (voter-eligible durable ownership) — integration; **amends ADR 0021 §2**. A
/// **five-node** durable cluster with a voter cap of `3` forms a bounded voter set (exactly
/// 3 voters, 2 learners), and **every** session id owns on a *voter* — never on a learner,
/// which the 2026-07-14 post-mortem proved can never serve a durable attach. Session-data
/// replication (R = 3) still spans learners (ADR 0021 §2's decoupling is preserved), and a
/// voter-owned session is durable through the loss of a replica plus another node — with the
/// surviving three promoted to voters live (sticky vacancy-fill).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[allow(clippy::too_many_lines)] // a multi-phase 5-node integration scenario
async fn a_bounded_voter_cluster_owns_every_session_on_a_voter_and_survives_failures() {
    use mqtt_cluster::lease_raft::RaftNodeId;
    use mqtt_cluster::node_registry::raft_id;
    use std::collections::BTreeSet;

    let a = start_durable_node_capped("bv-a", vec![], 3, None, false).await; // founder
    let b = start_durable_node_capped("bv-b", vec![a.swim_addr.clone()], 3, None, false).await;
    let c = start_durable_node_capped("bv-c", vec![a.swim_addr.clone()], 3, None, false).await;
    let nd = start_durable_node_capped("bv-d", vec![a.swim_addr.clone()], 3, None, false).await;
    let ne = start_durable_node_capped("bv-e", vec![a.swim_addr.clone()], 3, None, false).await;
    let nodes = [&a, &b, &c, &nd, &ne];

    // SWIM converges: every node sees all five members.
    wait_until(Duration::from_secs(30), || {
        nodes
            .iter()
            .all(|n| n.placement.read().unwrap().member_count() == 5)
    })
    .await;

    // The lease group BOUNDS its voter set: exactly 3 voters even with 5 members.
    wait_until(Duration::from_secs(45), || {
        nodes.iter().all(|n| n.plane.voter_count() == 3)
    })
    .await;

    // Voter identity from the settled membership. The driver pushes this voter set into
    // Placement each tick (ADR 0049), so ownership can restrict to it — wait until it has.
    let voter_rids: BTreeSet<RaftNodeId> =
        mqtt_cluster::lease_membership::raft_view(a.plane.raft()).voters;
    let is_voter = |n: &DurableNode| voter_rids.contains(&raft_id(&n.node_id));
    let voters: Vec<&&DurableNode> = nodes.iter().filter(|n| is_voter(n)).collect();
    let learners: Vec<&&DurableNode> = nodes.iter().filter(|n| !is_voter(n)).collect();
    assert_eq!(voters.len(), 3, "the lease group is bounded to 3 voters");
    assert_eq!(learners.len(), 2, "the other two members are learners");
    let learner_ids: BTreeSet<NodeId> = learners.iter().map(|n| n.node_id.clone()).collect();

    // ADR 0049 core invariant: wait for ownership to become voter-restricted, then assert
    // NO session id maps to a learner owner across a large sample. (Under the pre-0049 code
    // ~2/5 of these would own on a learner and be permanently unrecoverable.)
    let sample: Vec<ClientId> = (0..4000)
        .map(|i| ClientId::from(format!("bv-sess-{i}")))
        .collect();
    // Wait for genuine cross-node convergence: every node has the 3-voter set plumbed into
    // its ring and agrees ownership is voter-restricted (not just node a in fallback).
    wait_until(Duration::from_secs(45), || {
        nodes.iter().all(|n| {
            let p = n.placement.read().unwrap();
            p.voter_ids().len() == 3 && sample.iter().all(|c| !learner_ids.contains(&p.owner(&c.0)))
        })
    })
    .await;
    {
        let p = a.placement.read().unwrap();
        assert!(
            sample
                .iter()
                .all(|c| is_voter(nodes.iter().find(|n| n.node_id == p.owner(&c.0)).unwrap())),
            "every session must own on a voter (ADR 0049)"
        );
        // ADR 0021 §2 preserved: data replication still spans learners.
        assert!(
            sample
                .iter()
                .any(|c| p.replica_set(&c.0).iter().any(|n| learner_ids.contains(n))),
            "no session replicates to a learner — replication spread collapsed to voters"
        );
    }

    // Take a voter-owned session and durably enqueue on its owner.
    let client = sample[0].clone();
    let owner_id = a.placement.read().unwrap().owner(&client.0);
    let owner_node = *nodes.iter().find(|n| n.node_id == owner_id).unwrap();
    assert!(
        is_voter(owner_node),
        "the session owner is a voter (ADR 0049)"
    );
    let msg = Message::new(
        "t".to_string(),
        bytes::Bytes::from_static(b"voter-owned"),
        QoS::AtLeastOnce,
        false,
    );
    let deadline = Instant::now() + Duration::from_secs(40);
    loop {
        if owner_node.store.enqueue(&client, &msg).await.is_ok() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "durable enqueue on the voter owner never committed"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let pending = owner_node.store.pending(&client, 0, 100).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(&pending[0].message.payload[..], b"voter-owned");

    // Failure victims that keep the session's data quorum. R = 3 (owner-led); losing at most
    // one of R's three replicas keeps ≥2/3, and the owner is never killed. Kill one node
    // OUTSIDE R (0 replicas lost) and one non-owner node INSIDE R (1 replica lost) — total 1.
    let r: Vec<NodeId> = a.placement.read().unwrap().replica_set(&client.0);
    let victim_in_r = r
        .iter()
        .find(|id| **id != owner_id)
        .cloned()
        .expect("R has a non-owner replica");
    let victim_out = nodes
        .iter()
        .map(|n| n.node_id.clone())
        .find(|id| !r.contains(id))
        .expect("a node outside R exists");

    // --- kill the outside-R node (no replica lost) ---
    nodes
        .iter()
        .find(|n| n.node_id == victim_out)
        .unwrap()
        .kill()
        .await;
    wait_until(Duration::from_secs(25), || {
        nodes
            .iter()
            .filter(|n| n.node_id != victim_out)
            .all(|n| n.placement.read().unwrap().member_count() == 4)
    })
    .await;
    let pending = owner_node.store.pending(&client, 0, 100).await.unwrap();
    assert_eq!(pending.len(), 1, "session survives an outside-R failure");

    // --- kill a non-owner replica (1 of R lost; quorum 2/3 holds) ---
    nodes
        .iter()
        .find(|n| n.node_id == victim_in_r)
        .unwrap()
        .kill()
        .await;
    let survivors: Vec<&&DurableNode> = nodes
        .iter()
        .filter(|n| n.node_id != victim_out && n.node_id != victim_in_r)
        .collect();
    wait_until(Duration::from_secs(30), || {
        survivors
            .iter()
            .all(|n| n.placement.read().unwrap().member_count() == 3)
    })
    .await;
    // The three survivors (now ≤ cap) all become voters — vacancy-fill promotes any learner
    // among them live — so ownership stays voter-restricted throughout.
    wait_until(Duration::from_secs(45), || {
        survivors.iter().all(|n| n.plane.voter_count() == 3)
    })
    .await;
    // The session replays intact, still served from the surviving voter owner.
    let deadline = Instant::now() + Duration::from_mins(1);
    let pending = loop {
        if let Ok(p) = owner_node.store.pending(&client, 0, 100).await {
            if !p.is_empty() {
                break p;
            }
        }
        assert!(
            Instant::now() < deadline,
            "the session did not survive the replica failure"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(pending.len(), 1);
    assert_eq!(&pending[0].message.payload[..], b"voter-owned");
}

/// ADR 0073's falsifier: with the scale-out ownership capability held cluster-wide
/// (the flag pre-set on every node — production computes it from peer protos, unit-
/// tested in the hub), a **three-node cluster with a voter cap of 1** spreads durable
/// ownership across ALL members — and a LEARNER-owned session's durable enqueue
/// COMMITS end to end: the lease leader assigns the group lease to the learner, the
/// learner reads its epoch from its own replicated lease store, and the append
/// reaches replica quorum. This is exactly the serving path the 2026-07-14
/// post-mortem proved missing under ADR 0049; under 0073 it is load-bearing.
/// The learner also reports `lease_group_ready` (a leader exists; voter membership
/// is no longer a readiness requirement under the capability).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_scale_out_domain_owns_sessions_on_learners_that_serve() {
    use mqtt_cluster::lease_raft::RaftNodeId;
    use mqtt_cluster::node_registry::raft_id;
    use std::collections::BTreeSet;

    let a = start_durable_node_capped("so-a", vec![], 1, None, true).await; // founder
    let b = start_durable_node_capped("so-b", vec![a.swim_addr.clone()], 1, None, true).await;
    let c = start_durable_node_capped("so-c", vec![a.swim_addr.clone()], 1, None, true).await;
    let nodes = [&a, &b, &c];

    // SWIM converges: every node sees all three members.
    wait_until(Duration::from_secs(30), || {
        nodes
            .iter()
            .all(|n| n.placement.read().unwrap().member_count() == 3)
    })
    .await;
    // The lease group bounds its voter set to ONE — two members are learners.
    wait_until(Duration::from_secs(45), || {
        nodes.iter().all(|n| n.plane.voter_count() == 1)
    })
    .await;
    let voter_rids: BTreeSet<RaftNodeId> =
        mqtt_cluster::lease_membership::raft_view(a.plane.raft()).voters;
    let learner_ids: BTreeSet<NodeId> = nodes
        .iter()
        .filter(|n| !voter_rids.contains(&raft_id(&n.node_id)))
        .map(|n| n.node_id.clone())
        .collect();
    assert_eq!(learner_ids.len(), 2, "cap 1 of 3 leaves two learners");

    // Under the scale-out flag the driver pushes NO voter restriction, so HRW
    // spreads ownership over all three members — some session must own on a
    // learner (under ADR 0049 alone, zero of these could).
    let sample: Vec<ClientId> = (0..600)
        .map(|i| ClientId::from(format!("so-sess-{i}")))
        .collect();
    wait_until(Duration::from_secs(45), || {
        nodes.iter().all(|n| {
            let p = n.placement.read().unwrap();
            p.voter_ids().is_empty() // the restriction is genuinely lifted everywhere
                && sample.iter().any(|cl| learner_ids.contains(&p.owner(&cl.0)))
        })
    })
    .await;

    // A learner reports ready: a leader exists, and under the capability voter
    // membership stopped being a readiness requirement (ADR 0073).
    let learner = nodes
        .iter()
        .find(|n| learner_ids.contains(&n.node_id))
        .unwrap();
    wait_until(Duration::from_secs(30), || {
        learner.plane.lease_group_ready()
    })
    .await;

    // THE serving path: pick a session owned by that learner and durably enqueue
    // it THERE. The lease leader must assign the group's lease to the learner and
    // the learner must commit against replica quorum — end to end.
    let client = {
        let p = learner.placement.read().unwrap();
        sample
            .iter()
            .find(|cl| p.owner(&cl.0) == learner.node_id)
            .cloned()
            .expect("some sampled session owns on this learner")
    };
    let msg = Message::new(
        "t".to_string(),
        bytes::Bytes::from_static(b"learner-owned"),
        QoS::AtLeastOnce,
        false,
    );
    let deadline = Instant::now() + Duration::from_mins(1);
    loop {
        if learner.store.enqueue(&client, &msg).await.is_ok() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the learner-owned durable enqueue never committed — the 0049 dead end is back"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // And it is really recorded durable, readable back from the learner owner.
    let pending = learner.store.pending(&client, 0, 100).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(&pending[0].message.payload[..], b"learner-owned");
}

/// ADR 0073 T3 (the grow-spread half, in-process): under the scale-out ownership
/// domain, GROWING the cluster spreads durable ownership onto the new members —
/// including new LEARNERS — and a newcomer owner serves a fresh durable session.
///
/// The zero-acked-loss half (pre-grow history readable from the migrated-to
/// owner) is DELIBERATELY NOT asserted here: running it under full-suite load
/// found issue #390 — the lease reassignment can outrun the old owner's eager
/// data hand-off, stranding the history in a permanent (fail-closed, retryable)
/// `NoQuorum` on the data-less new owner. That test is #390's acceptance test and
/// returns here with its fix; the fleet-size soak rides the ADR 0073 T4 run.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[allow(clippy::too_many_lines)] // a multi-phase grow-and-verify integration scenario
async fn growing_the_scaled_out_cluster_migrates_ownership_with_zero_acked_loss() {
    use mqtt_cluster::lease_raft::RaftNodeId;
    use mqtt_cluster::node_registry::raft_id;
    use std::collections::BTreeSet;

    // 3 nodes at voter cap 3 (all voters), scale-out flag ON.
    let n1 = start_durable_node_capped("gs-a", vec![], 3, None, true).await;
    let n2 = start_durable_node_capped("gs-b", vec![n1.swim_addr.clone()], 3, None, true).await;
    let n3 = start_durable_node_capped("gs-c", vec![n1.swim_addr.clone()], 3, None, true).await;
    {
        let seed = [&n1, &n2, &n3];
        wait_until(Duration::from_secs(30), || {
            seed.iter()
                .all(|n| n.placement.read().unwrap().member_count() == 3)
        })
        .await;
        wait_until(Duration::from_secs(45), || {
            seed.iter().all(|n| n.plane.voter_count() == 3)
        })
        .await;
    }

    // Durably enqueue one message per session across a spread of sessions, each
    // committed via its CURRENT owner (retrying through convergence).
    let sessions: Vec<ClientId> = (0..120)
        .map(|i| ClientId::from(format!("gs-sess-{i}")))
        .collect();
    let seed_nodes = [&n1, &n2, &n3];
    for client in &sessions {
        let payload = format!("acked-{}", client.0).into_bytes();
        let msg = Message::new(
            "t".to_string(),
            bytes::Bytes::from(payload),
            QoS::AtLeastOnce,
            false,
        );
        let deadline = Instant::now() + Duration::from_mins(1);
        loop {
            let owner = n1.placement.read().unwrap().owner(&client.0);
            let node = seed_nodes.iter().find(|n| n.node_id == owner);
            if let Some(node) = node {
                if node.store.enqueue(client, &msg).await.is_ok() {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "pre-grow enqueue for {} never committed",
                client.0
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    // GROW: three more members join. Voter cap stays 3 — the newcomers are
    // learners, and under ADR 0073 they may own durable groups.
    let n4 = start_durable_node_capped("gs-d", vec![n1.swim_addr.clone()], 3, None, true).await;
    let n5 = start_durable_node_capped("gs-e", vec![n1.swim_addr.clone()], 3, None, true).await;
    let n6 = start_durable_node_capped("gs-f", vec![n1.swim_addr.clone()], 3, None, true).await;
    let all = [&n1, &n2, &n3, &n4, &n5, &n6];
    wait_until(Duration::from_secs(45), || {
        all.iter()
            .all(|n| n.placement.read().unwrap().member_count() == 6)
    })
    .await;

    // Ownership spreads onto the new members — learners included (the ADR 0073
    // domain; under ADR 0049 alone the newcomers could own nothing durable).
    let voter_rids: BTreeSet<RaftNodeId> =
        mqtt_cluster::lease_membership::raft_view(n1.plane.raft()).voters;
    let newcomer_ids: BTreeSet<NodeId> =
        [&n4, &n5, &n6].iter().map(|n| n.node_id.clone()).collect();
    wait_until(Duration::from_mins(1), || {
        let p = n1.placement.read().unwrap();
        sessions
            .iter()
            .any(|cl| newcomer_ids.contains(&p.owner(&cl.0)))
    })
    .await;
    // At least one newcomer owner is a LEARNER (with cap 3 of 6, all three
    // newcomers are — assert directly rather than assume).
    {
        let p = n1.placement.read().unwrap();
        let learner_owner = sessions.iter().any(|cl| {
            let o = p.owner(&cl.0);
            newcomer_ids.contains(&o) && !voter_rids.contains(&raft_id(&o))
        });
        assert!(
            learner_owner,
            "some migrated session must own on a learner newcomer (ADR 0073)"
        );
    }

    // A newcomer owner serves a FRESH durable session end to end (the serving
    // path at this size; #390 tracks migrated pre-grow history).
    let fresh = sessions
        .iter()
        .find(|cl| {
            let p = n1.placement.read().unwrap();
            newcomer_ids.contains(&p.owner(&format!("{}-post", cl.0)))
        })
        .map(|cl| ClientId::from(format!("{}-post", cl.0)))
        .expect("some post-grow session hashes to a newcomer");
    let owner = n1.placement.read().unwrap().owner(&fresh.0);
    let node = all.iter().find(|n| n.node_id == owner).unwrap();
    let msg = Message::new(
        "t".to_string(),
        bytes::Bytes::from_static(b"post-grow"),
        QoS::AtLeastOnce,
        false,
    );
    let deadline = Instant::now() + Duration::from_mins(1);
    loop {
        if node.store.enqueue(&fresh, &msg).await.is_ok() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "a fresh session on a newcomer owner never committed"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Issue #390's acceptance test — the untrimmed grow soak: every message durably
/// enqueued BEFORE the grow is read back intact from whatever node owns its
/// session afterwards, including data-less learner newcomers. Before the fix
/// this failed DETERMINISTICALLY under full-suite load (`NoQuorum` forever on
/// the stranded owner: the lease outran the old owner's hand-off and the
/// current-set-only recovery read had no complete anchor). The fix: when a
/// quorum of the current set is all-hollow, recovery falls back to a FULL
/// roster sweep — read-only, so epoch fencing holds — and serves the union only
/// if every member answered and the union is gap-free.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[allow(clippy::too_many_lines)] // a multi-phase grow-and-verify integration scenario
async fn pre_grow_history_survives_migration_onto_data_less_newcomers() {
    let n1 = start_durable_node_capped("hs-a", vec![], 3, None, true).await;
    let n2 = start_durable_node_capped("hs-b", vec![n1.swim_addr.clone()], 3, None, true).await;
    let n3 = start_durable_node_capped("hs-c", vec![n1.swim_addr.clone()], 3, None, true).await;
    {
        let seed = [&n1, &n2, &n3];
        wait_until(Duration::from_secs(30), || {
            seed.iter()
                .all(|n| n.placement.read().unwrap().member_count() == 3)
        })
        .await;
        wait_until(Duration::from_secs(45), || {
            seed.iter().all(|n| n.plane.voter_count() == 3)
        })
        .await;
    }

    let sessions: Vec<ClientId> = (0..120)
        .map(|i| ClientId::from(format!("hs-sess-{i}")))
        .collect();
    let seed_nodes = [&n1, &n2, &n3];
    for client in &sessions {
        let payload = format!("acked-{}", client.0).into_bytes();
        let msg = Message::new(
            "t".to_string(),
            bytes::Bytes::from(payload),
            QoS::AtLeastOnce,
            false,
        );
        let deadline = Instant::now() + Duration::from_mins(1);
        loop {
            let owner = n1.placement.read().unwrap().owner(&client.0);
            let node = seed_nodes.iter().find(|n| n.node_id == owner);
            if let Some(node) = node {
                if node.store.enqueue(client, &msg).await.is_ok() {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "pre-grow enqueue for {} never committed",
                client.0
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    let n4 = start_durable_node_capped("hs-d", vec![n1.swim_addr.clone()], 3, None, true).await;
    let n5 = start_durable_node_capped("hs-e", vec![n1.swim_addr.clone()], 3, None, true).await;
    let n6 = start_durable_node_capped("hs-f", vec![n1.swim_addr.clone()], 3, None, true).await;
    let all = [&n1, &n2, &n3, &n4, &n5, &n6];
    wait_until(Duration::from_secs(45), || {
        all.iter()
            .all(|n| n.placement.read().unwrap().member_count() == 6)
    })
    .await;
    let newcomer_ids: std::collections::BTreeSet<NodeId> =
        [&n4, &n5, &n6].iter().map(|n| n.node_id.clone()).collect();
    wait_until(Duration::from_mins(1), || {
        let p = n1.placement.read().unwrap();
        sessions
            .iter()
            .any(|cl| newcomer_ids.contains(&p.owner(&cl.0)))
    })
    .await;

    // ZERO ACKED LOSS: every pre-grow message reads back from the session's
    // CURRENT owner — the stranded-NoQuorum livelock is gone.
    for client in &sessions {
        let expect = format!("acked-{}", client.0).into_bytes();
        let deadline = Instant::now() + Duration::from_mins(2);
        let mut last: String = "never polled".into();
        loop {
            let owner = n1.placement.read().unwrap().owner(&client.0);
            let node = all.iter().find(|n| n.node_id == owner);
            if let Some(node) = node {
                match node.store.pending(client, 0, 10).await {
                    Ok(pending) => {
                        if pending.len() == 1
                            && pending[0].message.payload.as_ref() == expect.as_slice()
                        {
                            break;
                        }
                        last = format!("Ok, {} entries", pending.len());
                    }
                    Err(e) => last = format!("{e:?}"),
                }
            }
            assert!(
                Instant::now() < deadline,
                "{}: pre-grow history did not survive (owner {:?}; last poll: {last})",
                client.0,
                n1.placement.read().unwrap().owner(&client.0)
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}
