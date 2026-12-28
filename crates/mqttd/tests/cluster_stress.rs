//! Seeded whole-cluster **stress harness** over real durable nodes
//! ([ADR 0042](../../docs/adr/0042-durable-plane-stress-harness.md) T3).
//!
//! Where the T2 simulation drives the pure replication core deterministically,
//! this layer attacks the **whole durable plane as it actually runs** — openraft
//! lease consensus, SWIM membership, the peer mesh, quorum replication, the hub —
//! with everything wired exactly as production wires it (the node assembly
//! mirrors `durable_sessions.rs`, which mirrors `main.rs`).
//!
//! One seed composes a **fault schedule** interleaved with a **workload**
//! (`QoS` 1 publishes to persistent subscribers, retained mutations, resumes),
//! while an obligations ledger records only **acked facts**: a payload becomes
//! a delivery obligation only when its PUBACK arrived; a retained value becomes
//! the expected converged value only from its acked set onward. The fault
//! vocabulary (ADR 0042 §4):
//!
//! - an **owner kill** mid-workload — a real takeover of live sessions;
//! - a **restart** of the killed node over its SURVIVING data dir (half the
//!   seeds): the redb lease/replica/session stores reopen and feed recovery —
//!   the ADR 0018 crash path inside a live, still-faulted cluster;
//! - **asymmetric peer-bus link flaps** through a relay in front of each node's
//!   peer listener;
//! - **disk write-fault injection** at the hub's session-store seam (the shared
//!   [`common::FlakyStore`] fixture): while on, durable session writes fail
//!   terminally and the broker must WITHHOLD the corresponding acks;
//! - **brownout entry/exit** (ADR 0041 T5), driven exactly as the store-size
//!   watcher drives it — a `QoS` ≥ 1 publish whose durable enqueue brownout
//!   refuses is NOT acked (0041-T11, issue #238), so brownout acks are hard
//!   obligations like every other ack. The seeded schedule reaches that refusal
//!   through the CROSS-NODE path only: its publisher is a fresh clean-session
//!   client, a browned-out node refuses new-session CONNECTs, so the publisher
//!   dials a healthy node and the refusal travels back from the node routing the
//!   subscriber as a peer-bus verdict (0041-T12). Whether any given seed hits it
//!   is a property of that seed — the per-seed summary line reports the count, and
//!   `a_browned_out_session_owner_refuses_the_publisher_rather_than_owing_a_lost_message`
//!   below is the DETERMINISTIC guard, which is what actually bites under a
//!   mutation of the fix;
//! - **client churn** — disconnects and resumes riding lease handoffs.
//!
//! A separate test drives the **full-cluster stop/start**: every node crashes,
//! every node restarts over its surviving dir, and every acked fact must be
//! there afterwards — session present, payloads replayed, retained served.
//!
//! Under an active partition a gated ack HOLDS (the mesh-whole rule, found by
//! seed 4 of this vocabulary): an alive-but-unreachable peer may hold interest
//! this node cannot see, so "nobody is owed this" is only concluded on a whole
//! mesh — the same CP posture as the durable attach path. A publisher that
//! times out simply retries; an unacked publish is never an obligation.
//!
//! After the schedule: heal everything, **quiesce on observable state** (never
//! wall-clock guesses — membership counts and cross-node owner agreement), then
//! run the oracle:
//!
//! - **Acked durability**: every acked `QoS` 1 payload reaches its subscriber —
//!   live, or replayed on resume after the takeover (duplicates are legal;
//!   loss is the violation).
//! - **Recovery honesty** ([`check_recovery_honesty`]): every resume of a
//!   session the schedule created must report `session_present = true` — a
//!   fabricated clean session is the violation (ADR 0017).
//! - **Retained convergence** ([`check_retained_convergence`]): after the heal,
//!   every surviving node serves the **same** retained value, and that value is
//!   never behind the last acked set (later unacked sets may legitimately have
//!   committed — the candidate window runs from the last acked set onward).
//!
//! Every ack is a **hard obligation** — acked means durable, cluster-wide
//! (0042-T9). This harness's first schedules found six real defects, all faces
//! of that one claim, each first waived-and-counted here and then fixed. The seed
//! numbers in these notes name schedules of the seed mix before 2026-12-16, when
//! `Rng::new` changed; they no longer replay them.
//!
//! - **Exhibit ⑤** (seed 0): the cross-node `QoS` 1 forward was fire-and-forget
//!   — fixed by acked forwards (`PublishAcked`/`PublishAck`, proto 3): the
//!   publisher's ack waits for each interested peer's durability-gated answer,
//!   with sweep-tick retransmission and takeover re-routing.
//! - **Exhibit ⑥** (seed 0): the new owner acked publishes into the void before
//!   the inherited session's first re-attach — fixed by eager materialization
//!   (the takeover scan registers inherited sessions' durable subscriptions
//!   before their clients return, discovering keys **cluster-wide** via
//!   `ReplicaKeys`, since quorum appends mean no single replica holds them
//!   all), plus interest gossip on attach-recovery and the settle/re-route
//!   passes that re-deliver held publishes once state materializes.
//! - **Exhibit ⑦** (seed 2): the retained `PUBACK` preceded the authority
//!   commit — fixed: the ack gates on the commit (local commit completion or
//!   the commit-gated handoff ack), riding the mutation through re-queues.
//! - **Exhibit ⑧** (seed 2): retained state sat stably divergent after a
//!   takeover — a symptom of ⑥/⑦/⑩, gone with them.
//! - **Exhibit ⑨**: the SUBACK preceded (and ignored the failure of) the
//!   durable subscription write, so the durable session could claim **no
//!   subscriptions** while the client held a granted SUBACK — every downstream
//!   durability promise built on sand. Fixed: the SUBACK is durability-gated
//!   (failure codes + routing-state rollback; the client retries).
//! - **Exhibit ⑩** (the root cause underneath most observed losses): durable
//!   replication REPLIES routed through the hub command queue **deadlocked
//!   with on-loop appends** — the append awaited acks queued behind its own
//!   dispatch, so every hub-path durable write (offline enqueue, subscription
//!   persist, expiry write) failed with "no replication quorum" after the RPC
//!   timeout on a perfectly healthy cluster. The pre-T9 suites never saw it:
//!   their takeover tests drive the store directly. Fixed: reply frames bypass
//!   the hub queue, straight from the link pump to the durable plane.
//!
//! This layer is **stress, honestly labelled** (ADR 0042 §3): tokio's scheduler
//! and real I/O mean a seed reproduces the *scenario*, not a bit-identical
//! interleaving. Every failure prints the seed and the full schedule trace, and
//! the oracle asserts only post-quiesce facts — never mid-schedule timing, the
//! exact class that produced exhibit ①'s flake. `MQTTD_STRESS_SEEDS` widens the
//! sweep (the soak profile, ADR 0042 §5); `REPRO_SEED` pins one schedule.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use mqtt_cluster::durable_node::build_durable_node_with;
use mqtt_cluster::invariants::{
    check_recovery_honesty, check_retained_convergence, AttachReport, DurableTruth,
    RetainedSnapshot, Violation,
};
use mqtt_cluster::placement::{Placement, DEFAULT_REPLICAS};
use mqtt_cluster::swim::{Config as SwimConfig, Swim};
use mqtt_cluster::swim_auth::SwimAuth;
use mqtt_cluster::{swim_driver, NodeId};
use mqtt_codec::{Packet, QoS};
use mqttd::Hub;
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::{mpsc, watch};
use tokio::task::AbortHandle;

/// Set to `Some(seed)` to run a single seed (e.g. to reproduce a reported failure).
const REPRO_SEED: Option<u64> = None;

/// Seeds swept by default. Real nodes are expensive (SWIM bring-up, lease
/// election, real fault windows: ~1-2 min per seed), so the CI profile runs ONE
/// seed; `MQTTD_STRESS_SEEDS=N` widens the sweep for a soak run (ADR 0042 §5).
const DEFAULT_SEEDS: u64 = 1;

/// How often the oracle lets a broker close a subscriber's connection while it is
/// owed messages, before it takes that for a failure. A broker closes on a subscriber
/// whose group has moved to another node, so that it reconnects there; after a join a
/// group moves a few times at most.
const RECONNECTS_WHILE_OWED: u32 = 8;

fn seeds() -> Vec<u64> {
    if let Some(s) = REPRO_SEED {
        return vec![s];
    }
    let n = std::env::var("MQTTD_STRESS_SEEDS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(DEFAULT_SEEDS);
    (0..n).collect()
}

/// A seeded xorshift64 RNG — deterministic, matching the T2 sim (no `rand`).
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        // Never the zero state (xorshift's fixed point), hence `| 1`. Multiply first: with
        // `seed ^ C` alone, seeds 2k and 2k+1 differ only in bit 0, which `| 1` erases, so
        // each pair ran one schedule.
        Rng((seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD1B5_4A32_D192_ED03) | 1)
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        if hi <= lo {
            lo
        } else {
            lo + self.next() % (hi - lo)
        }
    }
    fn pick(&mut self, len: usize) -> usize {
        usize::try_from(self.range(0, len as u64)).unwrap()
    }
}

/// Every seed of a sweep composes its own schedule: the first draws of seeds 0..1024 are
/// pairwise distinct. The old mix, `(seed ^ C) | 1`, gave seeds 2k and 2k+1 one state,
/// so the nightly's `MQTTD_STRESS_SEEDS=8` ran four schedules, each twice.
#[test]
fn every_seed_of_a_sweep_draws_its_own_schedule() {
    let firsts: std::collections::BTreeSet<u64> = (0..1024).map(|s| Rng::new(s).next()).collect();
    assert_eq!(firsts.len(), 1024, "two seeds share a schedule");
}

/// Tight SWIM timings so discovery and death detection converge quickly.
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

// ---------------------------------------------------------------------------
// The link relay: an interceptable front for a node's peer listener.
// ---------------------------------------------------------------------------

/// Controls one node's **inbound** peer-bus links: peers dial the relay (SWIM
/// advertises its address), which forwards to the real listener. Severing drops
/// every relayed connection and refuses new ones — an *asymmetric* bus fault
/// (the node's own outbound dials stay up, SWIM keeps flowing): exactly the
/// half-open-link shape ADR 0037 T8 hardened the retained handoff against.
#[derive(Clone)]
struct RelayCtl {
    severed: watch::Sender<bool>,
}

impl RelayCtl {
    fn sever(&self) {
        let _ = self.severed.send(true);
    }
    fn heal(&self) {
        let _ = self.severed.send(false);
    }
}

/// Spawn a relay in front of `target`; returns its public address + control.
async fn spawn_relay(target: SocketAddr) -> (String, RelayCtl, AbortHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (severed_tx, severed_rx) = watch::channel(false);
    let ctl = RelayCtl {
        severed: severed_tx,
    };
    let accept = tokio::spawn(async move {
        loop {
            let Ok((mut inbound, _)) = listener.accept().await else {
                break;
            };
            if *severed_rx.borrow() {
                continue; // refuse while severed (the dial will retry)
            }
            let mut severed = severed_rx.clone();
            tokio::spawn(async move {
                let Ok(mut outbound) = TcpStream::connect(target).await else {
                    return;
                };
                tokio::select! {
                    _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
                    // A sever mid-connection drops the relayed link on the floor.
                    _ = severed.wait_for(|s| *s) => {}
                }
            });
        }
    });
    (addr, ctl, accept.abort_handle())
}

// ---------------------------------------------------------------------------
// The durable node assembly (mirrors durable_sessions.rs / production main.rs),
// plus the relay in front of the peer listener.
// ---------------------------------------------------------------------------

struct StressNode {
    node_id: NodeId,
    placement: Arc<RwLock<Placement>>,
    swim_addr: String,
    client_addr: SocketAddr,
    relay: RelayCtl,
    /// Kept to observe lease-group readiness (`voter_count`) at bring-up.
    /// `None` after a kill: the plane holds the node's redb handles, and a
    /// restart over the same data dir needs them RELEASED (ADR 0042 T4).
    plane: Option<mqtt_cluster::durable_plane::DurablePlane>,
    /// The node's on-disk state (redb lease/replica/session stores) — SURVIVES a
    /// kill, so a restart over the same dir exercises the ADR 0018 recovery path.
    data_dir: std::path::PathBuf,
    /// Toggles write-error injection on the hub's session-store seam
    /// (ADR 0042 T4): while `true`, durable session writes fail `Backend` and
    /// the broker must withhold the corresponding acks (fail closed).
    disk_faults: Arc<std::sync::atomic::AtomicBool>,
    /// Holds the node's inherited-session scans in flight while `true` (issue #1031):
    /// the takeover window of every group it takes stays open until released.
    scan_hold: Arc<std::sync::atomic::AtomicBool>,
    /// Parks one client's durable appends inside the store call (issue #1219). Only the
    /// gate map is kept, not the store, so a kill still releases every store handle.
    append_gates: common::AppendGates,
    /// The node's metrics registry, when [`StressTuning::metrics`] asked for one.
    metrics: Option<Arc<mqtt_observability::metrics::Metrics>>,
    /// The hub's command channel — the harness drives brownout entry/exit
    /// through it (ADR 0041 T5), exactly like the store-size watcher does.
    hub_tx: mqttd::hub::HubTx,
    aborts: Vec<AbortHandle>,
}

impl StressNode {
    /// Crash the node: abort every task it spawned, so peers detect it dead,
    /// and release every redb handle so the data dir can reopen on a restart
    /// (the on-disk state itself SURVIVES — that is the point). The raft core
    /// task is not ours to abort, so it gets an explicit shutdown — the
    /// in-process stand-in for the OS reclaiming a crashed process's file
    /// handles.
    async fn kill(&mut self) {
        for a in &self.aborts {
            a.abort();
        }
        if let Some(plane) = self.plane.take() {
            let _ = plane.raft().shutdown().await;
        }
    }
}

// One linear node assembly, mirroring durable_sessions/main.rs — splitting it
// would hide which pieces a real node wires.
async fn start_stress_node(
    id: &str,
    swim_seeds: Vec<String>,
    data_dir: &std::path::Path,
) -> StressNode {
    start_stress_node_in_zone(id, swim_seeds, data_dir, None).await
}

/// [`start_stress_node`] with a failure-domain label (ADR 0016 T5): the zone is
/// advertised over SWIM gossip exactly as `MQTTD_FAILURE_DOMAIN` does, so the
/// 3→5 zone-spread test (ADR 0043 P4) exercises the live label plumbing.
async fn start_stress_node_in_zone(
    id: &str,
    swim_seeds: Vec<String>,
    data_dir: &std::path::Path,
    zone: Option<&str>,
) -> StressNode {
    start_stress_node_full(
        id,
        swim_seeds,
        data_dir,
        zone,
        common::founding(),
        StressTuning::default(),
    )
    .await
}

/// Per-test hub settings beyond what every stress node gets. The default changes
/// nothing, so the tests that predate it run exactly as before.
#[derive(Clone, Copy, Default)]
struct StressTuning {
    /// Attach a metrics registry the test reads through `StressNode::metrics`.
    metrics: bool,
    /// Pin the durable write-elision window, in ms, instead of reading
    /// `MQTTD_DURABLE_WRITE_ELISION_MS` (the nightly job varies it).
    elision_ms: Option<u32>,
    /// Production's `$share` locality default (main.rs); a bare hub's is off.
    prefer_local: bool,
}

/// A stress node with [`StressTuning`] applied to every one of its hub shards.
async fn start_stress_node_tuned(
    id: &str,
    swim_seeds: Vec<String>,
    data_dir: &std::path::Path,
    tuning: StressTuning,
) -> StressNode {
    start_stress_node_full(id, swim_seeds, data_dir, None, common::founding(), tuning).await
}

/// A stress node founding a cluster at an explicit replication factor, whatever
/// `MQTTD_REPLICAS` says — for tests whose claim is about one factor.
async fn start_stress_node_at(
    id: &str,
    swim_seeds: Vec<String>,
    data_dir: &std::path::Path,
    replicas: u8,
) -> StressNode {
    let founding = mqtt_cluster::lease_assign::Founding::new(
        replicas,
        Arc::new(std::sync::atomic::AtomicBool::new(true)),
    );
    start_stress_node_full(
        id,
        swim_seeds,
        data_dir,
        None,
        founding,
        StressTuning::default(),
    )
    .await
}

#[allow(clippy::too_many_lines)]
async fn start_stress_node_full(
    id: &str,
    swim_seeds: Vec<String>,
    data_dir: &std::path::Path,
    zone: Option<&str>,
    founding: mqtt_cluster::lease_assign::Founding,
    tuning: StressTuning,
) -> StressNode {
    let node_id = NodeId(id.to_string());
    let can_bootstrap = swim_seeds.is_empty();
    let placement = Arc::new(RwLock::new(
        Placement::new(node_id.clone(), DEFAULT_REPLICAS)
            .with_local_domain(zone.map(str::to_string)),
    ));

    let (store, durable_retained, plane, driver) = build_durable_node_with(
        node_id.clone(),
        placement.clone(),
        can_bootstrap,
        5, // every node votes in this 3-node cluster (ADR 0021)
        &std::collections::BTreeMap::new(),
        Some(data_dir), // on-disk state: a kill leaves it for the restart (T4)
        None,
        false,
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        None,
        common::replica_store(), // MQTTD_REPLICA_STORE (ADR 0078)
        Some(founding),          // MQTTD_REPLICAS (ADR 0080) unless pinned
        false,                   // ADR 0094 D5: off until its gate
    )
    .await;
    // The hub's session-store seam, wrapped for write-error injection (T4):
    // while a disk fault is on, durable session writes fail `Backend` and the
    // broker withholds the corresponding acks — fail closed, never a lie.
    let store = common::FlakyStore::wrap(store);
    let disk_faults = store.fail_writes.clone();
    let scan_hold = store.hold_scans.clone();
    let append_gates = store.append_gates.clone();
    let metrics = tuning
        .metrics
        .then(|| Arc::new(mqtt_observability::metrics::Metrics::new("stress")));
    let plane_observer = plane.clone();
    // The disk-backed retained CACHE, exactly as production wires it with a
    // data dir (main.rs): after a full-cluster stop/start every in-memory
    // cache is gone, and this reopened copy is what serves retained state
    // until fan-out/back-fill warm it again (ADR 0018 phase 4). One for the
    // node's hub loops, as main.rs gives them.
    let retained: std::sync::Arc<dyn mqtt_storage::RetainedStore> = std::sync::Arc::new(
        mqtt_storage::persistent_retained::PersistentRetainedStore::open(
            data_dir.join("retained.redb"),
        )
        .expect("retained store opens"),
    );
    // The node's hub loops: one, or `MQTTD_HUB_SHARDS` (ADR 0093 Amendment 5).
    let (hub_tx, mut aborts) = common::spawn_hub_shards(
        || {
            Hub::with_config_and_placement(node_id.clone(), store.clone(), Some(placement.clone()))
                .0
        },
        |hub| {
            // Every stress node is cluster-configured (0043-P4 exhibit ②): the honesty
            // gates must hold from the first moment of a (re)start, before SWIM has
            // re-learned the membership, exactly as main.rs wires it.
            hub.set_cluster_configured();
            hub.set_write_elision_ms(tuning.elision_ms.unwrap_or_else(common::write_elision_ms));
            hub.attach_durable_plane(plane.clone());
            hub.attach_durable_retained(durable_retained.clone());
            hub.attach_retained_store(retained.clone());
            if tuning.prefer_local {
                hub.set_shared_prefer_local(true);
            }
            if let Some(metrics) = &metrics {
                hub.attach_metrics(metrics.clone());
            }
        },
    );
    aborts.push(driver.abort_handle());

    // MQTT client listener.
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

    // Peer listener, fronted by the relay; SWIM advertises the RELAY's address,
    // so inbound peer links are severable per node.
    let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_addr = peer_listener.local_addr().unwrap();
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
    let (relay_addr, relay, relay_abort) = spawn_relay(peer_addr).await;
    aborts.push(relay_abort);

    // SWIM membership driving the peer mesh.
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let swim_addr = socket.local_addr().unwrap().to_string();
    let swim = Swim::new(
        node_id.clone(),
        swim_addr.clone(),
        relay_addr,
        zone.map(str::to_string),
        1,
        swim_cfg(),
        swim_seeds,
    );
    let (event_tx, event_rx) = mpsc::unbounded_channel();
    // This test's own key (#754): every node's data dir sits under its test's disk
    // root, so the root names the cluster, restarts included.
    let auth = SwimAuth::new(&common::cluster_key(
        &data_dir.parent().unwrap_or(data_dir).to_string_lossy(),
    ));
    aborts.push(
        tokio::spawn(swim_driver::run(
            socket,
            swim,
            Duration::from_millis(20),
            event_tx,
            Some(auth),
            None,
            None,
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
            hub_tx.clone(),
            None,
            Some(placement.clone()),
            None,
            Some(plane_observer.clone()),
        ))
        .abort_handle(),
    );

    StressNode {
        node_id,
        placement,
        swim_addr,
        client_addr,
        relay,
        plane: Some(plane_observer),
        data_dir: data_dir.to_path_buf(),
        disk_faults,
        scan_hold,
        append_gates,
        metrics,
        hub_tx,
        aborts,
    }
}

// ---------------------------------------------------------------------------
// The seeded schedule: workload + faults, with an acked-facts obligations ledger.
// ---------------------------------------------------------------------------

/// One retained set the schedule issued: its payload, whether the PUBACK
/// arrived. An acked set is durably committed — the retained `PUBACK` gates on
/// the authority commit (0042-T9, exhibit ⑦) — whatever node it landed on.
#[derive(Clone)]
struct RetainedSet {
    payload: Vec<u8>,
    acked: bool,
}

/// One persistent `QoS` 1 subscriber the schedule churns through connect /
/// disconnect / resume, with its cumulative received-payload set.
struct Subscriber {
    id: String,
    topic: String,
    conn: Option<common::Client>,
    /// Which node index the live connection is on (dies with that node).
    on_node: usize,
    /// Whether any connect for this id has ever succeeded: from then on the
    /// durable session certainly exists and every resume must say so.
    established: bool,
    received: BTreeSet<Vec<u8>>,
}

struct Stress {
    seed: u64,
    rng: Rng,
    trace: Vec<String>,
    nodes: Vec<StressNode>,
    alive: Vec<bool>,
    subs: Vec<Subscriber>,
    /// Per topic: every payload whose PUBACK arrived — ALL of them HARD delivery
    /// obligations (0042-T9: acked means durable, cluster-wide — whichever node
    /// the publish landed on, whatever the takeover state).
    acked: BTreeMap<String, Vec<Vec<u8>>>,
    /// Per retained topic: the set history, newest last. The expected converged
    /// value is any entry from the last acked one onward (the retained PUBACK
    /// gates on the authority commit — 0042-T9, exhibit ⑦).
    retained: BTreeMap<String, Vec<RetainedSet>>,
    /// Nodes whose inbound bus is currently severed.
    severed: Vec<usize>,
    /// Per node: whether the harness has driven it into brownout (ADR 0041 T5).
    brownout: Vec<bool>,
    payload_counter: u64,
    /// Root of the per-node data dirs — a JOIN step (ADR 0043 P4) creates a
    /// fresh dir for the node it starts.
    disk_root: std::path::PathBuf,
    /// Nodes started by join steps this schedule (bounds the growth).
    joins: usize,
}

impl Stress {
    fn note(&mut self, event: String) {
        self.trace.push(event);
    }

    fn fail(&self, what: &str) -> ! {
        panic!(
            "seed {}: {what} (re-run with REPRO_SEED = Some({}))\nschedule trace:\n  {}\n\
             each subscriber's queue, as every node holds it:\n{}",
            self.seed,
            self.seed,
            self.trace.join("\n  "),
            self.queues_as_held()
        );
    }

    /// Each subscriber's durable queue as every live node holds and places it: the
    /// group's owner, lease epoch and replica set by that node's own view, and its
    /// copy's entries with their tags. A failed oracle says a message is gone; this
    /// says where the copies stood, which no rerun with logs is sure to show.
    fn queues_as_held(&self) -> String {
        use std::fmt::Write as _;
        let mut out = String::new();
        for sub in &self.subs {
            let key = format!("q/{}", sub.id);
            let group = mqtt_cluster::placement::group_of_key(&key);
            let _ = writeln!(out, "  {key} (group {group}, topic {}):", sub.topic);
            for (i, node) in self.nodes.iter().enumerate() {
                let Some(plane) = node.plane.as_ref().filter(|_| self.alive[i]) else {
                    let _ = writeln!(out, "    {}: down", node.node_id.0);
                    continue;
                };
                let (owner, epoch, set) = {
                    let p = node.placement.read().unwrap();
                    (
                        p.group_owner(group).0,
                        p.session_lease_epoch(&sub.id),
                        p.group_replica_set(group),
                    )
                };
                let set: Vec<&str> = set.iter().map(|n| n.0.as_str()).collect();
                let copy = plane.with_copies(|copies| {
                    let entries: Vec<String> = copies
                        .epoch_entries(&key)
                        .iter()
                        .map(|e| {
                            let text = String::from_utf8_lossy(&e.record);
                            let name = text
                                .find("m-")
                                .map(|at| text[at..].chars().take_while(char::is_ascii_graphic))
                                .map(Iterator::collect::<String>)
                                .unwrap_or_default();
                            format!("{}@{}.{} {name}", e.offset, e.epoch, e.seq)
                        })
                        .collect();
                    format!(
                        "low-water {}, fence {}, gap-free {}, stamped for {:?}, entries [{}]",
                        copies.watermark(&key),
                        copies.fence_for_key(&key),
                        copies.complete(&key),
                        copies
                            .caught_up_set(group)
                            .map(|s| s.iter().map(|n| n.0.clone()).collect::<Vec<_>>()),
                        entries.join(", ")
                    )
                });
                let _ = writeln!(
                    out,
                    "    {}: sees owner {owner} at epoch {epoch:?}, set {set:?}; holds {copy}",
                    node.node_id.0
                );
            }
        }
        out
    }

    fn fail_violations(&self, what: &str, violations: &[Violation]) {
        if !violations.is_empty() {
            let detail = violations
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("\n");
            self.fail(&format!("{what}:\n{detail}"));
        }
    }

    fn alive_nodes(&self) -> Vec<usize> {
        (0..self.nodes.len()).filter(|i| self.alive[*i]).collect()
    }

    fn pick_alive(&mut self) -> usize {
        let alive = self.alive_nodes();
        alive[self.rng.pick(alive.len())]
    }

    /// An alive node that is not browned out, falling back to any alive node when every
    /// one of them is. See `publish_step` for why a publisher needs one.
    fn pick_alive_healthy(&mut self) -> usize {
        let healthy: Vec<usize> = self
            .alive_nodes()
            .into_iter()
            .filter(|i| !self.brownout[*i])
            .collect();
        if healthy.is_empty() {
            return self.pick_alive();
        }
        healthy[self.rng.pick(healthy.len())]
    }

    /// The node currently owning `client_id`'s placement group, per the first
    /// alive node's ring (post-quiesce the oracle checks they all agree).
    fn owner_of(&self, client_id: &str) -> Option<usize> {
        let ring = self.alive_nodes().first().copied()?;
        let owner = self.nodes[ring].placement.read().unwrap().owner(client_id);
        self.nodes.iter().position(|n| n.node_id == owner)
    }

    /// Connect (or resume) subscriber `i` on its current owner, retrying through
    /// lease handoffs. The recovery-honesty truth is derived from what the
    /// scenario actually knows: `Present` once any connect for this id has ever
    /// succeeded; `Absent` on the very first attempt; **`Unknown` after a failed
    /// attempt** — a timed-out attach may still have claimed the session durably
    /// before the deadline, so the retry may legitimately resume it (the exact
    /// epistemic state `DurableTruth::Unknown` exists for).
    /// `must` distinguishes the two callers: the post-heal ORACLE requires the
    /// resume to succeed (`true` — everything is healed, unavailability would be
    /// a liveness violation); a MID-SCHEDULE churn resume may legitimately fail
    /// (`false`) — a kill combined with an active severed bus can partition the
    /// two survivors, and refusing session recovery without a reachable quorum
    /// is exactly the CP behavior the plane promises (observed live in seed 5:
    /// both survivors candidate, neither electable). The subscriber then simply
    /// stays offline until a later resume.
    async fn bring_subscriber_online(&mut self, i: usize, must: bool) {
        let mut truth = if self.subs[i].established {
            DurableTruth::Present
        } else {
            DurableTruth::Absent
        };
        // Generous: a resume that lands inside a takeover window legitimately
        // waits out SWIM confirmation, raft re-election, lease reassignment and
        // the group's first-touch recovery, on a machine also running the soak.
        let deadline = Instant::now() + Duration::from_mins(1);
        loop {
            let Some(owner) = self.owner_of(&self.subs[i].id) else {
                self.fail("no alive node resolves a placement owner");
            };
            if !self.alive[owner] {
                // The ring still names the dead node mid-handoff; wait it out.
                if !must && Instant::now() >= deadline {
                    let id = self.subs[i].id.clone();
                    self.note(format!(
                        "resume of {id} did not complete (owner never reassigned — \
                         legitimate under an active partition); staying offline"
                    ));
                    return;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
                assert!(Instant::now() < deadline, "owner never reassigned");
                continue;
            }
            let addr = self.nodes[owner].client_addr;
            if let Some((client, present)) = common::Client::connect_v311_within(
                addr,
                &self.subs[i].id,
                false,
                Duration::from_secs(8),
            )
            .await
            {
                // Recovery honesty (ADR 0017): the broker must never disagree
                // with what the scenario knows about this session.
                let violations = check_recovery_honesty(
                    &self.subs[i].id,
                    truth,
                    AttachReport::SessionPresent(present),
                );
                self.fail_violations("recovery honesty on resume", &violations);
                self.subs[i].conn = Some(client);
                self.subs[i].on_node = owner;
                self.subs[i].established = true;
                self.note(format!(
                    "subscriber {} online on {} (present={present})",
                    self.subs[i].id, self.nodes[owner].node_id.0
                ));
                return;
            }
            // The attempt failed — but it may have gotten far enough to claim
            // the session durably. From here the truth is Unknown, not Absent.
            if matches!(truth, DurableTruth::Absent) {
                truth = DurableTruth::Unknown;
            }
            if Instant::now() >= deadline {
                assert!(
                    !must,
                    "subscriber could not (re)connect within the deadline"
                );
                let id = self.subs[i].id.clone();
                self.note(format!(
                    "resume of {id} did not complete (no reachable quorum — \
                     legitimate under an active partition); staying offline"
                ));
                return;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Drain everything currently queued on subscriber `i`'s live connection
    /// (`PUBACK`ing each `QoS` 1 publish, as a well-behaved client would), until a
    /// short quiet window passes.
    ///
    /// A `QoS` 1 payload counts as **received** only once its PUBACK has been written.
    /// Recording it on arrival made this oracle unable to fail on issue #124: the
    /// subscriber does see the live PUBLISH, and a broker that dies before the
    /// acknowledgement still owes a redelivery — but the payload was already counted.
    /// `QoS` 0 has no ack, so arrival is all there is.
    async fn drain_subscriber(&mut self, i: usize) {
        loop {
            let Some(conn) = self.subs[i].conn.as_mut() else {
                return;
            };
            match conn.recv_bounded(Duration::from_millis(700)).await {
                common::Recv::Packet(Packet::Publish(p)) => match p.pkid {
                    Some(pkid) => {
                        if let Some(c) = self.subs[i].conn.as_mut() {
                            c.puback(pkid).await;
                            self.subs[i].received.insert(p.payload.to_vec());
                        }
                    }
                    None => {
                        self.subs[i].received.insert(p.payload.to_vec());
                    }
                },
                common::Recv::Packet(_) => {}
                common::Recv::Closed => {
                    // Connection died (e.g. its node was killed): back offline.
                    self.subs[i].conn = None;
                    return;
                }
                common::Recv::Quiet => return, // drained
            }
        }
    }

    /// One `QoS` 1 publish to a seeded subscriber's topic from a fresh publisher on
    /// a seeded alive node. The payload becomes an obligation ONLY if the PUBACK
    /// arrives (an unacked publish may be delivered — duplicates are legal — but
    /// is never owed).
    async fn publish_step(&mut self) {
        let s = self.rng.pick(self.subs.len());
        // The publisher lands on a node that is NOT browned out. This is not cosmetic:
        // a browned-out node refuses NEW-session CONNECTs (T5 growth), so a fresh
        // clean-session publisher dialing one never gets far enough to have a PUBLISH
        // refused — which is why the brownout arm was structurally unreachable from this
        // step before 0041-T12. From a healthy node the publish is FORWARDED to whichever
        // node routes the subscriber's session, and when THAT node is browned out its
        // refusal now travels back over the peer bus as a verdict and the publisher
        // observes it. (With every node browned out there is nowhere healthy to dial; the
        // step then behaves as before and the CONNECT refusal is an honest observation.)
        let node = self.pick_alive_healthy();
        self.payload_counter += 1;
        let payload = format!("m-{}-{}", self.seed, self.payload_counter).into_bytes();
        let topic = self.subs[s].topic.clone();
        let addr = self.nodes[node].client_addr;
        let pub_id = format!("pub-{}-{}", self.seed, self.payload_counter);

        let acked = async {
            let (mut publisher, _) =
                common::Client::connect_v311_within(addr, &pub_id, true, Duration::from_secs(5))
                    .await?;
            publisher
                .publish(&topic, &payload, QoS::AtLeastOnce, Some(7), vec![])
                .await;
            // Generous: under 0042-T9 an ack legitimately waits out a takeover
            // window (SWIM confirmation + the successor's inherited-session scan +
            // the re-route grace) before releasing. A publish still unacked after
            // this is simply no obligation — safe, the publisher would retry.
            let deadline = Instant::now() + Duration::from_secs(12);
            loop {
                let left = deadline.saturating_duration_since(Instant::now());
                match publisher.recv_bounded(left).await {
                    common::Recv::Packet(Packet::PubAck(a)) if a.pkid == 7 => return Some(()),
                    common::Recv::Packet(_) => {}
                    common::Recv::Quiet | common::Recv::Closed => return None,
                }
            }
        }
        .await
        .is_some();

        if acked {
            // Every ack is a HARD obligation (0042-T9): acked means durable,
            // cluster-wide — whichever node the publish landed on, whatever the
            // takeover state, brownout included. Brownout used to be waived here
            // (refused-but-acked, ADR 0041's old trade); since 0041-T11 / issue
            // #238 a refused durable enqueue refuses the ACK, so this harness's
            // v3.1.1 publisher observes the refusal as a close with no PUBACK and
            // the branch below records it as a non-obligation BY OBSERVATION.
            self.acked.entry(topic.clone()).or_default().push(payload);
            self.note(format!(
                "publish #{} to {topic} via {}: ACKED (obligation)",
                self.payload_counter, self.nodes[node].node_id.0,
            ));
        } else if self.brownout.iter().any(|b| *b) {
            // An unacked publish inside a brownout window is very likely the 0041-T11
            // refusal — the observation the un-waived oracle depends on existing. Noted
            // distinctly so the per-seed summary reports REFUSALS rather than mere
            // toggles (the two are not the same claim, and conflating them was the
            // defect in this harness's evidence sentence).
            self.note(format!(
                "publish #{} to {topic} via {}: REFUSED in a brownout window                  (no obligation)",
                self.payload_counter, self.nodes[node].node_id.0
            ));
        } else {
            self.note(format!(
                "publish #{} to {topic} via {}: unacked (no obligation)",
                self.payload_counter, self.nodes[node].node_id.0
            ));
        }
        // Opportunistically drain online subscribers so live deliveries land.
        self.drain_subscriber(s).await;
    }

    /// One retained set on a seeded retained topic, from a seeded alive node.
    async fn retained_step(&mut self) {
        let t = self.rng.range(0, 2);
        let topic = format!("rt/{}/{t}", self.seed);
        let node = self.pick_alive();
        self.payload_counter += 1;
        let payload = format!("r-{}-{}", self.seed, self.payload_counter).into_bytes();
        let addr = self.nodes[node].client_addr;
        let pub_id = format!("rpub-{}-{}", self.seed, self.payload_counter);

        let acked = async {
            let (mut publisher, _) =
                common::Client::connect_v311_within(addr, &pub_id, true, Duration::from_secs(5))
                    .await?;
            publisher
                .publish_full(&topic, &payload, QoS::AtLeastOnce, true, Some(9))
                .await;
            // Generous: the retained PUBACK gates on the authority commit
            // (0042-T9, exhibit ⑦), which may wait out a takeover window.
            let deadline = Instant::now() + Duration::from_secs(12);
            loop {
                let left = deadline.saturating_duration_since(Instant::now());
                match publisher.recv_bounded(left).await {
                    common::Recv::Packet(Packet::PubAck(a)) if a.pkid == 9 => return Some(()),
                    common::Recv::Packet(_) => {}
                    common::Recv::Quiet | common::Recv::Closed => return None,
                }
            }
        }
        .await
        .is_some();

        self.retained
            .entry(topic.clone())
            .or_default()
            .push(RetainedSet { payload, acked });
        self.note(format!(
            "retained set #{} on {topic} via {}: {}",
            self.payload_counter,
            self.nodes[node].node_id.0,
            if acked { "ACKED" } else { "unacked" }
        ));
    }

    /// Churn a seeded subscriber: disconnect if online, resume if offline.
    async fn churn_step(&mut self) {
        let s = self.rng.pick(self.subs.len());
        if self.subs[s].conn.is_some() {
            self.drain_subscriber(s).await;
            if let Some(mut conn) = self.subs[s].conn.take() {
                conn.disconnect().await;
            }
            self.note(format!("subscriber {} disconnected", self.subs[s].id));
        } else {
            self.bring_subscriber_online(s, false).await;
            self.drain_subscriber(s).await;
        }
    }

    /// THE takeover: kill the node owning a seeded subscriber's session.
    async fn kill_step(&mut self) {
        let s = self.rng.pick(self.subs.len());
        let Some(owner) = self.owner_of(&self.subs[s].id) else {
            self.fail("no owner resolvable for the kill step");
        };
        if !self.alive[owner] || self.alive_nodes().len() < 3 {
            return; // already killed one — the schedule kills at most one node
        }
        self.nodes[owner].kill().await;
        self.alive[owner] = false;
        self.note(format!(
            "KILLED {} (owner of {})",
            self.nodes[owner].node_id.0, self.subs[s].id
        ));
        // Connections to the dead node are gone; mark those subscribers offline.
        for sub in &mut self.subs {
            if sub.conn.is_some() && sub.on_node == owner {
                sub.conn = None;
            }
        }
    }

    /// Restart the killed node over its SURVIVING data dir (ADR 0042 T4): the
    /// redb lease/replica/session stores reopen and feed recovery — the
    /// ADR 0018 crash/restart path, inside a live cluster. New ports are fine;
    /// SWIM re-keys the node by its stable id. A no-op when nothing is dead.
    async fn restart_step(&mut self) {
        let Some(dead) = (0..self.nodes.len()).find(|i| !self.alive[*i]) else {
            self.publish_step().await; // nothing to restart: schedule density
            return;
        };
        // No wait for the old redb handles to drop: `mqtt_storage::open::create_with_lock_retry`
        // already retries every production store open for ~3 s (30 x 100 ms), which is the same
        // window a real rolling restart depends on. A 200 ms sleep here was both redundant with
        // that and six times shorter than it — it could only make a genuine lock-release lag look
        // like a broken store, and it charged 200 ms to every green run of the schedule.
        let id = self.nodes[dead].node_id.0.clone();
        let dir = self.nodes[dead].data_dir.clone();
        let seeds: Vec<String> = self
            .alive_nodes()
            .into_iter()
            .map(|i| self.nodes[i].swim_addr.clone())
            .collect();
        self.nodes[dead] = start_stress_node(&id, seeds, &dir).await;
        self.alive[dead] = true;
        self.severed.retain(|n| *n != dead); // the old relay died with the node
        self.note(format!("RESTARTED {id} over its surviving data dir"));
    }

    /// Toggle write-error injection on one alive node's session-store seam
    /// (ADR 0042 T4): while on, that node's durable session writes fail
    /// terminally and the broker must withhold the corresponding acks. The
    /// obligations ledger needs no special case — an unacked publish is no
    /// obligation, and an acked one proves the write path did not lie.
    fn disk_fault_step(&mut self) {
        let node = self.pick_alive();
        let flag = &self.nodes[node].disk_faults;
        let on = !flag.load(std::sync::atomic::Ordering::SeqCst);
        flag.store(on, std::sync::atomic::Ordering::SeqCst);
        self.note(format!(
            "DISK FAULTS {} on {}",
            if on { "injected" } else { "cleared" },
            self.nodes[node].node_id.0
        ));
    }

    /// Toggle brownout on one alive node (ADR 0041 T5), as the store-size
    /// watcher would on a watermark transition. Under brownout a `QoS` ≥ 1
    /// publish needing a durable append is REFUSED — the publisher is not acked
    /// (0041-T11, issue #238) — so no ack observed during a brownout window
    /// needs waiving: the ledger records exactly what the wire said.
    ///
    /// A toggle is NOT a refusal: whether a schedule actually reaches one depends on
    /// the browned-out node routing a subscriber the schedule then publishes to. See
    /// the module header for what this step does and does not establish.
    fn brownout_step(&mut self) {
        let node = self.pick_alive();
        let on = !self.brownout[node];
        self.brownout[node] = on;
        let _ = self.nodes[node]
            .hub_tx
            .send(mqttd::hub::HubCommand::SetBrownout {
                axis: mqttd::hub::BrownoutAxis::Disk,
                on,
            });
        self.note(format!(
            "BROWNOUT {} on {}",
            if on { "entered" } else { "lifted" },
            self.nodes[node].node_id.0
        ));
    }

    /// A seeded JOIN (ADR 0043 P4): grow the cluster by one fresh node
    /// mid-schedule. The joiner's catch-up sweep (0043 P1) back-fills the
    /// replica sets it enters and the eager-migration window (0043 P2) holds
    /// acks honest while ownership moves — under whatever other faults the
    /// schedule is running. Bounded to two joins per schedule.
    async fn join_step(&mut self) {
        if self.joins >= 2 {
            self.publish_step().await; // growth exhausted: schedule density
            return;
        }
        self.joins += 1;
        let id = format!("st{}-j{}", self.seed, self.joins);
        let dir = self.disk_root.join(&id);
        std::fs::create_dir_all(&dir).expect("join node dir");
        let seeds: Vec<String> = self
            .alive_nodes()
            .into_iter()
            .map(|i| self.nodes[i].swim_addr.clone())
            .collect();
        self.nodes.push(start_stress_node(&id, seeds, &dir).await);
        self.alive.push(true);
        self.brownout.push(false);
        self.note(format!("JOINED {id} (cluster grows to {})", {
            self.alive_nodes().len()
        }));
    }

    /// A seeded DECOMMISSION (ADR 0043 P3/P4): drain one alive node's data to
    /// its post-departure replica sets, and only if the drain CONVERGES kill
    /// it (the graceful leave). A drain that cannot converge inside its bound
    /// — successors severed, disk faults — is ABORTED and the node stays: the
    /// operator semantics (a decommission is interruptible and never lies).
    /// Requires ≥4 alive so the schedule's one kill can still land afterwards
    /// without dropping below a serviceable cluster.
    async fn decommission_step(&mut self) {
        if self.alive_nodes().len() < 4 {
            self.publish_step().await; // too small to shrink: schedule density
            return;
        }
        let node = self.pick_alive();
        let id = self.nodes[node].node_id.0.clone();
        let drain = self.nodes[node]
            .plane
            .as_ref()
            .expect("plane alive")
            .decommission_drain(self.nodes[node].node_id.clone());
        let converged = tokio::time::timeout(Duration::from_secs(45), drain.run())
            .await
            .is_ok();
        if !converged {
            self.note(format!(
                "DECOMMISSION of {id} aborted (drain did not converge under faults); node stays"
            ));
            return;
        }
        self.nodes[node].kill().await;
        self.alive[node] = false;
        for sub in &mut self.subs {
            if sub.conn.is_some() && sub.on_node == node {
                sub.conn = None;
            }
        }
        self.note(format!("DECOMMISSIONED {id} (drained, then left)"));
    }

    /// A seeded asymmetric link flap: sever one alive node's inbound peer bus
    /// (healed at quiesce, or by a later flap step on the same node).
    fn flap_step(&mut self) {
        let node = self.pick_alive();
        if self.severed.contains(&node) {
            self.nodes[node].relay.heal();
            self.severed.retain(|n| *n != node);
            self.note(format!(
                "HEALED inbound bus of {}",
                self.nodes[node].node_id.0
            ));
        } else {
            self.nodes[node].relay.sever();
            self.severed.push(node);
            self.note(format!(
                "SEVERED inbound bus of {}",
                self.nodes[node].node_id.0
            ));
        }
    }
}

/// Poll `cond` until it holds or `timeout` elapses (returns whether it held).
async fn wait_until(timeout: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while !cond() {
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    true
}

/// Read the retained value a fresh clean-session subscriber sees on `addr`, or
/// `None` after a quiet window.
async fn retained_seen(addr: SocketAddr, client_id: &str, topic: &str) -> Option<Vec<u8>> {
    let (mut client, _) =
        common::Client::connect_v311_within(addr, client_id, true, Duration::from_secs(8)).await?;
    client.subscribe(1, topic, QoS::AtMostOnce).await;
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match client.recv_bounded(left).await {
            common::Recv::Packet(Packet::Publish(p)) if p.topic == topic => {
                return Some(p.payload.to_vec())
            }
            common::Recv::Packet(_) => {}
            common::Recv::Quiet | common::Recv::Closed => return None,
        }
    }
}

/// One full seeded schedule: bring up a 3-node durable cluster, run the seeded
/// workload + faults, heal, quiesce, and run the oracle.
// One deliberately linear narrative — schedule, heal, oracle — like the hub
// dispatch: splitting it would scatter the seed's story across helpers.
#[allow(clippy::too_many_lines)]
async fn run_schedule(seed: u64) {
    // Per-node on-disk state (ADR 0042 T4): a kill leaves the redb stores on
    // disk, and a restart over the same dir must recover them (ADR 0018).
    let disk = tempfile::tempdir().expect("tempdir");
    let dir = |n: &str| {
        let d = disk.path().join(n);
        std::fs::create_dir_all(&d).expect("node dir");
        d
    };
    let a = start_stress_node(&format!("st{seed}-a"), vec![], &dir("a")).await;
    let b = start_stress_node(&format!("st{seed}-b"), vec![a.swim_addr.clone()], &dir("b")).await;
    let c = start_stress_node(&format!("st{seed}-c"), vec![a.swim_addr.clone()], &dir("c")).await;
    let nodes = vec![a, b, c];

    // Bring-up: full membership everywhere (the lease group follows; attaches
    // already wait for leases per ADR 0017).
    assert!(
        wait_until(Duration::from_secs(30), || {
            nodes
                .iter()
                .all(|n| n.placement.read().unwrap().member_count() == 3)
        })
        .await,
        "seed {seed}: cluster never formed"
    );
    assert!(
        wait_until(Duration::from_secs(30), || {
            nodes
                .iter()
                .all(|n| n.plane.as_ref().is_some_and(|p| p.voter_count() == 3))
        })
        .await,
        "seed {seed}: lease group never reached full membership"
    );

    let mut stress = Stress {
        seed,
        rng: Rng::new(seed),
        trace: Vec::new(),
        alive: vec![true; nodes.len()],
        nodes,
        subs: Vec::new(),
        acked: BTreeMap::new(),
        retained: BTreeMap::new(),
        severed: Vec::new(),
        brownout: vec![false; 3],
        payload_counter: 0,
        disk_root: disk.path().to_path_buf(),
        joins: 0,
    };

    // Three persistent subscribers, each on its own topic, established online
    // (their durable sessions + subscriptions exist from here on).
    for i in 0..3 {
        stress.subs.push(Subscriber {
            id: format!("sub-{seed}-{i}"),
            topic: format!("st/{seed}/{i}"),
            conn: None,
            on_node: 0,
            established: false,
            received: BTreeSet::new(),
        });
        stress.bring_subscriber_online(i, true).await;
        let topic = stress.subs[i].topic.clone();
        // The SUBACK is durability-gated (0042 T9): a failure code means the
        // durable subscription write could not reach quorum yet — retry until
        // granted, as a real client would.
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let sub = stress.subs[i].conn.as_mut().unwrap();
            let ack = sub.subscribe(1, &topic, QoS::AtLeastOnce).await;
            if ack.return_codes.iter().all(|c| *c != 0x80) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "seed {seed}: durable SUBSCRIBE for sub {i} never granted"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
    // Interest-propagation warm-up (observable state, not a sleep): a QoS 1
    // publish from EVERY node to EVERY subscriber must deliver before the
    // schedule starts. A SUBACK alone proves only the subscribed node's routing
    // state — cross-node interest gossip is eventually consistent, and a publish
    // racing it is silently unroutable (a noted semantic gap, not what this
    // harness stresses). Warm payloads are delivered but never become
    // obligations.
    for n in 0..stress.nodes.len() {
        for i in 0..3 {
            let topic = stress.subs[i].topic.clone();
            let warm = format!("warm-{seed}-{n}-{i}").into_bytes();
            let addr = stress.nodes[n].client_addr;
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                // Generous CONNECT deadline: a fresh clean-start id's CONNACK
                // gates on a durable discard, whose group may need a first-ever
                // lease grant (reconcile-driven, multi-second) — a real cold-path
                // latency this warm-up absorbs so the schedule never pays it.
                if let Some((mut publisher, _)) = common::Client::connect_v311_within(
                    addr,
                    &format!("warm-pub-{seed}-{n}-{i}"),
                    true,
                    Duration::from_secs(20),
                )
                .await
                {
                    publisher
                        .publish(&topic, &warm, QoS::AtLeastOnce, Some(7), vec![])
                        .await;
                    let _ = publisher.recv_bounded(Duration::from_secs(2)).await;
                }
                stress.drain_subscriber(i).await;
                if stress.subs[i].received.contains(&warm) {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "seed {seed}: interest warm-up from node {n} to sub {i} did not converge"
                );
            }
        }
    }
    stress.note("setup complete: 3 subscribers online + subscribed + warmed".into());

    // The seeded schedule: ~14 steps, one kill at a seeded position, flaps and
    // churn throughout.
    let steps = stress.rng.range(12, 17);
    let kill_at = stress.rng.range(3, steps - 2);
    // Half the seeds RESTART the killed node a few steps later (ADR 0042 T4):
    // its data dir survived the kill, so the restart drives the ADR 0018
    // crash/restart recovery inside a live, still-faulted cluster.
    let restart_at = if stress.rng.range(0, 2) == 0 {
        Some(kill_at + stress.rng.range(2, 4))
    } else {
        None
    };
    for step in 0..steps {
        if step == kill_at {
            stress.kill_step().await;
            continue;
        }
        if Some(step) == restart_at {
            stress.restart_step().await;
            continue;
        }
        match stress.rng.range(0, 100) {
            0..=37 => stress.publish_step().await,
            38..=53 => stress.retained_step().await,
            54..=69 => stress.churn_step().await,
            70..=79 => stress.flap_step(),
            80..=85 => stress.restart_step().await,
            86..=89 => stress.disk_fault_step(),
            90..=92 => stress.brownout_step(),
            // Resize vocabulary (ADR 0043 P4): grow mid-schedule; shrink via a
            // drained decommission (only lands on a big-enough cluster — the
            // steps degrade to publish density otherwise).
            93..=96 => stress.join_step().await,
            _ => stress.decommission_step().await,
        }
    }
    // A compact composition line per seed, so a green sweep still shows what
    // the schedules exercised (kills, restarts, disk faults, brownouts...).
    let count = |needle: &str| stress.trace.iter().filter(|l| l.contains(needle)).count();
    eprintln!(
        "cluster_stress: seed {seed} schedule: {} publishes ({} owed), {} retained, \
         {} kills, {} restarts, {} flaps, {} disk-fault toggles, {} brownout toggles \
         ({} publishes refused in one), {} joins, {} decommissions",
        count("publish #"),
        count("ACKED (obligation)"),
        count("retained set #"),
        count("KILLED"),
        count("RESTARTED"),
        count("SEVERED"),
        count("DISK FAULTS"),
        count("BROWNOUT"),
        count("REFUSED in a brownout window"),
        count("JOINED"),
        count("DECOMMISSIONED "),
    );
    // Clear injected faults before quiesce: the oracle judges the HEALED
    // cluster (disk faults and brownout are conditions, not obligations).
    for i in 0..stress.nodes.len() {
        stress.nodes[i]
            .disk_faults
            .store(false, std::sync::atomic::Ordering::SeqCst);
        if stress.brownout[i] {
            let _ = stress.nodes[i]
                .hub_tx
                .send(mqttd::hub::HubCommand::SetBrownout {
                    axis: mqttd::hub::BrownoutAxis::Disk,
                    on: false,
                });
            stress.brownout[i] = false;
        }
    }

    // Heal every flap and quiesce on observable state: survivors agree the dead
    // node is gone and agree on every subscriber's owner.
    for i in stress.alive_nodes() {
        stress.nodes[i].relay.heal();
    }
    stress.note("heal + quiesce".into());
    let survivors = stress.alive_nodes();
    let expect_members = survivors.len();
    {
        let nodes = &stress.nodes;
        assert!(
            wait_until(Duration::from_secs(30), || {
                survivors
                    .iter()
                    .all(|i| nodes[*i].placement.read().unwrap().member_count() == expect_members)
            })
            .await,
            "seed {seed}: survivors never agreed on membership after the kill"
        );
        let sub_ids: Vec<String> = stress.subs.iter().map(|s| s.id.clone()).collect();
        assert!(
            wait_until(Duration::from_secs(20), || {
                sub_ids.iter().all(|id| {
                    let owners: BTreeSet<String> = survivors
                        .iter()
                        .map(|i| nodes[*i].placement.read().unwrap().owner(id).0)
                        .collect();
                    owners.len() == 1
                })
            })
            .await,
            "seed {seed}: survivors never converged on session owners"
        );
    }

    // ---- The oracle (post-quiesce facts only) ----

    // 1. Acked durability + recovery honesty: resume every subscriber (offline
    //    first, so the resume replays its queue) and drain; every acked payload
    //    for its topic must have been received at some point (dups legal).
    for i in 0..stress.subs.len() {
        if stress.subs[i].conn.is_some() {
            stress.drain_subscriber(i).await;
            if let Some(mut conn) = stress.subs[i].conn.take() {
                conn.disconnect().await;
            }
        }
        stress.bring_subscriber_online(i, true).await;
        stress.drain_subscriber(i).await;
        // A replay that raced the drain window settles with one more pass.
        stress.drain_subscriber(i).await;

        let topic = stress.subs[i].topic.clone();
        let owed = stress.acked.get(&topic).cloned().unwrap_or_default();
        // The quiesce does not wait for the lease moves a join sets off. A broker that
        // finds at the replay that the session's group has moved to another node closes
        // the connection, so that the client reconnects and is sent its queue there.
        // The subscriber does what a client does, for as long as it is closed on.
        let settled = Instant::now() + Duration::from_secs(30);
        let mut closed_on = 0;
        while stress.subs[i].conn.is_none()
            && !owed.iter().all(|p| stress.subs[i].received.contains(p))
        {
            if Instant::now() >= settled {
                break;
            }
            // In the trace, so that a failure shows how often it was closed on. And
            // bounded: a group moves a few times after a join, and a replay that keeps
            // failing must not pass for one.
            let id = stress.subs[i].id.clone();
            closed_on += 1;
            if closed_on > RECONNECTS_WHILE_OWED {
                stress.fail(&format!(
                    "subscriber {id} was closed on {closed_on} times while owed messages"
                ));
            }
            stress.note(format!(
                "subscriber {id} was closed on while owed messages; reconnecting"
            ));
            stress.bring_subscriber_online(i, true).await;
            stress.drain_subscriber(i).await;
            stress.drain_subscriber(i).await;
        }
        let missing: Vec<String> = owed
            .iter()
            .filter(|p| !stress.subs[i].received.contains(*p))
            .map(|p| String::from_utf8_lossy(p).into_owned())
            .collect();
        if !missing.is_empty() {
            stress.fail(&format!(
                "acked durability violated for {topic}: {} acked payload(s) never \
                 delivered: {missing:?}",
                missing.len()
            ));
        }
    }

    // 2. Retained convergence: every survivor serves the same value, and it is
    //    never behind the last acked set — a retained PUBACK now gates on the
    //    authority commit (0042-T9, exhibit ⑦ fixed), so an acked set is durable
    //    whatever happened to its landing node; later unacked sets may
    //    legitimately have committed too. Fan-out and back-fill are eventually
    //    consistent, so the oracle POLLS to a deadline instead of reading once.
    let mut probe = 0u64;
    for (topic, history) in stress.retained.clone() {
        let Some(last_acked) = history.iter().rposition(|r| r.acked) else {
            continue; // nothing was ever promised for this topic
        };
        let candidates: Vec<&Vec<u8>> = history[last_acked..].iter().map(|r| &r.payload).collect();

        let deadline = Instant::now() + Duration::from_secs(12);
        let (converged, last_seen) = loop {
            let mut values: Vec<(String, Option<Vec<u8>>)> = Vec::new();
            for i in stress.alive_nodes() {
                probe += 1;
                let observed = retained_seen(
                    stress.nodes[i].client_addr,
                    &format!("probe-{seed}-{probe}"),
                    &topic,
                )
                .await;
                values.push((stress.nodes[i].node_id.0.clone(), observed));
            }
            let all_good = values
                .iter()
                .all(|(_, v)| v.as_ref().is_some_and(|value| candidates.contains(&value)))
                && values.windows(2).all(|w| w[0].1 == w[1].1);
            if all_good {
                break (true, values);
            }
            if Instant::now() >= deadline {
                break (false, values);
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        };
        if !converged {
            let detail: Vec<String> = last_seen
                .iter()
                .map(|(node, v)| {
                    format!(
                        "{node}: {:?}",
                        v.as_ref().map(|p| String::from_utf8_lossy(p).into_owned())
                    )
                })
                .collect();
            stress.fail(&format!(
                "retained convergence violated for {topic}: survivors never \
                 converged on a value at or beyond the last acked set: {detail:?}"
            ));
        }
        // The catalog checker states the cross-node agreement claim once.
        let named: Vec<(String, RetainedSnapshot)> = last_seen
            .iter()
            .map(|(node, v)| {
                let mut snap = RetainedSnapshot::new();
                snap.insert(topic.clone(), ((0, 0), v.clone().unwrap_or_default()));
                (node.clone(), snap)
            })
            .collect();
        let named_refs: Vec<(&str, RetainedSnapshot)> =
            named.iter().map(|(n, s)| (n.as_str(), s.clone())).collect();
        let violations = check_retained_convergence(&named_refs);
        stress.fail_violations("retained convergence", &violations);
    }
    // Tear the cluster down so the next seed starts clean.
    for node in &mut stress.nodes {
        node.kill().await;
    }
}

/// Full-cluster stop/start (ADR 0042 T4, the ADR 0018 recovery path at cluster
/// scale): every node crashes, every node restarts over its surviving data dir,
/// and everything ACKED before the outage must be there after it — the durable
/// session resumes `present = true`, its acked payloads replay, and the acked
/// retained value is served. This is the "datacenter power cycle": no survivor
/// carries state across in memory; disk is all there is.
// One linear story — establish, ack, outage, restart, verify — like the
// seeded schedule; splitting it would scatter the acked facts from the checks.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_full_cluster_stop_start_recovers_every_acked_fact() {
    stress_tracing();
    let disk = tempfile::tempdir().expect("tempdir");
    let dir = |n: &str| {
        let d = disk.path().join(n);
        std::fs::create_dir_all(&d).expect("node dir");
        d
    };
    let mut a = start_stress_node("fc-a", vec![], &dir("a")).await;
    let mut b = start_stress_node("fc-b", vec![a.swim_addr.clone()], &dir("b")).await;
    let mut c = start_stress_node("fc-c", vec![a.swim_addr.clone()], &dir("c")).await;
    wait_cluster_ready(&[&a, &b, &c]).await;

    // A persistent subscriber establishes its durable session + subscription,
    // then goes OFFLINE — everything it is owed must ride the disk.
    let sub_id = "fc-sub";
    // A persistent session attaches ON its placement owner (the pre-proxy
    // contract, ADR 0005 step 2 pending) — resolve it like every client
    // helper in this harness does.
    let owner_addr = |nodes: &[&StressNode]| {
        let owner = nodes[0].placement.read().unwrap().owner(sub_id);
        nodes
            .iter()
            .find(|n| n.node_id == owner)
            .expect("owner is a live node")
            .client_addr
    };
    {
        // Retried: the first CONNECT for a fresh id can be refused while its
        // session group's first-ever lease grants (reconcile-driven).
        let addr = owner_addr(&[&a, &b, &c]);
        let deadline = Instant::now() + Duration::from_mins(1);
        let (mut sub, present) = loop {
            if let Some(ok) =
                common::Client::connect_v311_within(addr, sub_id, false, Duration::from_secs(10))
                    .await
            {
                break ok;
            }
            assert!(Instant::now() < deadline, "subscriber never connected");
            tokio::time::sleep(Duration::from_millis(500)).await;
        };
        assert!(!present, "brand-new session");
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let ack = sub.subscribe(1, "fc/t", QoS::AtLeastOnce).await;
            if ack.return_codes.iter().all(|c| *c != 0x80) {
                break;
            }
            assert!(Instant::now() < deadline, "durable SUBSCRIBE never granted");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        sub.disconnect().await;
    }

    // Acked facts: three QoS 1 payloads for the offline subscriber (each retried
    // until its PUBACK arrives — acked means durably owed) and one retained set.
    let nodes = [&a, &b, &c];
    for (i, payload) in [b"fc-m1".as_slice(), b"fc-m2", b"fc-m3"].iter().enumerate() {
        let deadline = Instant::now() + Duration::from_mins(1);
        'acked: loop {
            if let Some((mut publisher, _)) = common::Client::connect_v311_within(
                nodes[i % 3].client_addr,
                &format!("fc-pub-{i}"),
                true,
                Duration::from_secs(20),
            )
            .await
            {
                publisher
                    .publish("fc/t", payload, QoS::AtLeastOnce, Some(7), vec![])
                    .await;
                let wait = Instant::now() + Duration::from_secs(12);
                loop {
                    let left = wait.saturating_duration_since(Instant::now());
                    match publisher.recv_bounded(left).await {
                        common::Recv::Packet(Packet::PubAck(k)) if k.pkid == 7 => break 'acked,
                        common::Recv::Packet(_) => {}
                        common::Recv::Quiet | common::Recv::Closed => break,
                    }
                }
            }
            assert!(Instant::now() < deadline, "publish {i} never acked");
        }
    }
    {
        let deadline = Instant::now() + Duration::from_mins(1);
        'acked: loop {
            if let Some((mut publisher, _)) = common::Client::connect_v311_within(
                b.client_addr,
                "fc-rpub",
                true,
                Duration::from_secs(20),
            )
            .await
            {
                publisher
                    .publish_full("fc/r", b"fc-retained", QoS::AtLeastOnce, true, Some(9))
                    .await;
                let wait = Instant::now() + Duration::from_secs(12);
                loop {
                    let left = wait.saturating_duration_since(Instant::now());
                    match publisher.recv_bounded(left).await {
                        common::Recv::Packet(Packet::PubAck(k)) if k.pkid == 9 => break 'acked,
                        common::Recv::Packet(_) => {}
                        common::Recv::Quiet | common::Recv::Closed => break,
                    }
                }
            }
            assert!(Instant::now() < deadline, "retained set never acked");
        }
    }

    // The outage: EVERY node crashes. No memory survives; the dirs do.
    a.kill().await;
    b.kill().await;
    c.kill().await;
    // No wait before reopening the dirs: every production store open retries lock contention
    // for ~3 s (`mqtt_storage::open::create_with_lock_retry`), which is exactly the window a
    // real fast restart over a just-released data dir relies on. Sleeping here tested nothing
    // that retry does not already cover, and hid whether it covers it.

    // The restart, over the same dirs.
    let a = start_stress_node("fc-a", vec![], &dir("a")).await;
    let b = start_stress_node("fc-b", vec![a.swim_addr.clone()], &dir("b")).await;
    let c = start_stress_node("fc-c", vec![a.swim_addr.clone()], &dir("c")).await;
    wait_cluster_ready(&[&a, &b, &c]).await;

    // Recovery honesty + acked durability: the session is PRESENT and replays
    // every acked payload; the acked retained value is served cluster-wide.
    let deadline = Instant::now() + Duration::from_mins(1);
    let resume_addr = owner_addr(&[&a, &b, &c]);
    let (mut sub, present) = loop {
        if let Some(ok) =
            common::Client::connect_v311_within(resume_addr, sub_id, false, Duration::from_secs(10))
                .await
        {
            break ok;
        }
        assert!(
            Instant::now() < deadline,
            "subscriber could not resume after the full-cluster restart"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    assert!(
        present,
        "recovery honesty: the durable session must survive a full-cluster stop/start"
    );
    let mut got: BTreeSet<Vec<u8>> = BTreeSet::new();
    let drain_deadline = Instant::now() + Duration::from_secs(20);
    while got.len() < 3 && Instant::now() < drain_deadline {
        match sub.recv_bounded(Duration::from_secs(2)).await {
            common::Recv::Packet(Packet::Publish(p)) => {
                if let Some(pkid) = p.pkid {
                    sub.send(&Packet::PubAck(pkid.into())).await;
                }
                got.insert(p.payload.to_vec());
            }
            common::Recv::Packet(_) | common::Recv::Quiet => {}
            common::Recv::Closed => break,
        }
    }
    for payload in [b"fc-m1".as_slice(), b"fc-m2", b"fc-m3"] {
        assert!(
            got.contains(payload),
            "acked payload {:?} lost across the full-cluster stop/start",
            String::from_utf8_lossy(payload)
        );
    }
    let probe_deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let seen = retained_seen(a.client_addr, "fc-probe", "fc/r").await;
        if seen.as_deref() == Some(b"fc-retained".as_slice()) {
            break;
        }
        assert!(
            Instant::now() < probe_deadline,
            "acked retained value not served after the full-cluster stop/start (got {seen:?})"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// ADR 0043 P1 — the laptop→server upgrade, end to end: a SINGLE durable node
/// accumulates acked facts (an offline durable session owed three acked `QoS 1`
/// payloads, plus an acked retained value), the cluster grows 1→3 under it, the
/// catch-up sweep back-fills both joiners' replica copies behind the durable
/// caught-up watermark — and then the FOUNDER dies, taking the only pre-grow
/// copy of that history with it. Every acked fact must survive on the pair.
// One linear story — laptop, ack, grow, catch up, founder dies, verify — like
// the stop/start test above; splitting it would scatter the acked facts.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn growing_one_node_to_three_back_fills_and_survives_the_founder() {
    stress_tracing();
    let disk = tempfile::tempdir().expect("tempdir");
    let dir = |n: &str| {
        let d = disk.path().join(n);
        std::fs::create_dir_all(&d).expect("node dir");
        d
    };

    // --- the laptop: one durable node, serving alone ---
    let mut a = start_stress_node("gw-a", vec![], &dir("a")).await;

    // A persistent subscriber establishes its durable session + subscription,
    // then goes OFFLINE. On a single node, that node owns everything.
    let sub_id = "gw-sub";
    {
        let deadline = Instant::now() + Duration::from_mins(1);
        let (mut sub, present) = loop {
            // Retried: a fresh single node grants its first lease (and stamps its
            // boot catch-up watermark) within its first driver ticks.
            if let Some(ok) = common::Client::connect_v311_within(
                a.client_addr,
                sub_id,
                false,
                Duration::from_secs(10),
            )
            .await
            {
                break ok;
            }
            assert!(Instant::now() < deadline, "subscriber never connected");
            tokio::time::sleep(Duration::from_millis(500)).await;
        };
        assert!(!present, "brand-new session");
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let ack = sub.subscribe(1, "gw/t", QoS::AtLeastOnce).await;
            if ack.return_codes.iter().all(|c| *c != 0x80) {
                break;
            }
            assert!(Instant::now() < deadline, "durable SUBSCRIBE never granted");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        sub.disconnect().await;
    }

    // Acked facts, all committed at replica-set {a} / quorum 1 — history that
    // exists NOWHERE else until the catch-up back-fills it.
    for (i, payload) in [b"gw-m1".as_slice(), b"gw-m2", b"gw-m3"].iter().enumerate() {
        let deadline = Instant::now() + Duration::from_mins(1);
        'acked: loop {
            if let Some((mut publisher, _)) = common::Client::connect_v311_within(
                a.client_addr,
                &format!("gw-pub-{i}"),
                true,
                Duration::from_secs(20),
            )
            .await
            {
                publisher
                    .publish("gw/t", payload, QoS::AtLeastOnce, Some(7), vec![])
                    .await;
                let wait = Instant::now() + Duration::from_secs(12);
                loop {
                    let left = wait.saturating_duration_since(Instant::now());
                    match publisher.recv_bounded(left).await {
                        common::Recv::Packet(Packet::PubAck(k)) if k.pkid == 7 => break 'acked,
                        common::Recv::Packet(_) => {}
                        common::Recv::Quiet | common::Recv::Closed => break,
                    }
                }
            }
            assert!(Instant::now() < deadline, "publish {i} never acked");
        }
    }
    {
        let deadline = Instant::now() + Duration::from_mins(1);
        'acked: loop {
            if let Some((mut publisher, _)) = common::Client::connect_v311_within(
                a.client_addr,
                "gw-rpub",
                true,
                Duration::from_secs(20),
            )
            .await
            {
                publisher
                    .publish_full("gw/r", b"gw-retained", QoS::AtLeastOnce, true, Some(9))
                    .await;
                let wait = Instant::now() + Duration::from_secs(12);
                loop {
                    let left = wait.saturating_duration_since(Instant::now());
                    match publisher.recv_bounded(left).await {
                        common::Recv::Packet(Packet::PubAck(k)) if k.pkid == 9 => break 'acked,
                        common::Recv::Packet(_) => {}
                        common::Recv::Quiet | common::Recv::Closed => break,
                    }
                }
            }
            assert!(Instant::now() < deadline, "retained set never acked");
        }
    }

    // --- the upgrade: grow 1 → 3 while serving ---
    let b = start_stress_node("gw-b", vec![a.swim_addr.clone()], &dir("b")).await;
    let c = start_stress_node("gw-c", vec![a.swim_addr.clone()], &dir("c")).await;
    wait_cluster_ready(&[&a, &b, &c]).await;

    // The P1 catch-up: every joiner in a key's replica set must hold the
    // laptop-era history — the session's queue and metadata and the retained key
    // — gap-free and stamped current behind the durable caught-up watermark. Only
    // then is losing the founder survivable. At R=3 on three nodes that is BOTH
    // joiners for every key; at R=2 (ADR 0080) each key has one joiner beside the
    // founder, or two without it — never none, since the founder alone is not a
    // set of 2.
    {
        let keys = [
            format!("q/{sub_id}"),
            format!("m/{sub_id}"),
            "r/gw/r".to_string(),
        ];
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            let caught_up = keys.iter().all(|k| {
                let set = a
                    .placement
                    .read()
                    .unwrap()
                    .group_replica_set(mqtt_cluster::placement::group_of_key(k));
                let holders: Vec<_> = [&b, &c]
                    .into_iter()
                    .filter(|n| set.contains(&n.node_id))
                    .collect();
                !holders.is_empty()
                    && holders
                        .iter()
                        .all(|n| n.plane.as_ref().expect("plane alive").replica_caught_up(k))
            });
            if caught_up {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "joiners never caught up on the laptop-era history (ADR 0043 P1)"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    // --- the founder dies. Its disk — the only pre-grow copy — is gone. ---
    a.kill().await;

    // Recovery honesty + acked durability on the survivors: the session resumes
    // PRESENT on its new owner and replays every acked payload.
    let deadline = Instant::now() + Duration::from_secs(90);
    let (mut sub, present) = loop {
        // The session attaches on its (post-death) placement owner, once SWIM
        // has evicted the founder and ownership settled on a survivor.
        let owner = b.placement.read().unwrap().owner(sub_id);
        let addr = [&b, &c]
            .iter()
            .find(|n| n.node_id == owner)
            .map(|n| n.client_addr);
        if let Some(addr) = addr {
            if let Some(ok) =
                common::Client::connect_v311_within(addr, sub_id, false, Duration::from_secs(10))
                    .await
            {
                break ok;
            }
        }
        assert!(
            Instant::now() < deadline,
            "subscriber could not resume on the survivors after the founder died"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    assert!(
        present,
        "recovery honesty: the durable session must survive the founder via the back-filled replicas"
    );
    let mut got: BTreeSet<Vec<u8>> = BTreeSet::new();
    let drain_deadline = Instant::now() + Duration::from_secs(20);
    while got.len() < 3 && Instant::now() < drain_deadline {
        match sub.recv_bounded(Duration::from_secs(2)).await {
            common::Recv::Packet(Packet::Publish(p)) => {
                if let Some(pkid) = p.pkid {
                    sub.send(&Packet::PubAck(pkid.into())).await;
                }
                got.insert(p.payload.to_vec());
            }
            common::Recv::Packet(_) | common::Recv::Quiet => {}
            common::Recv::Closed => break,
        }
    }
    for payload in [b"gw-m1".as_slice(), b"gw-m2", b"gw-m3"] {
        assert!(
            got.contains(payload),
            "acked payload {:?} (committed on the 1-node cluster) lost after the founder died",
            String::from_utf8_lossy(payload)
        );
    }
    // The acked retained value serves from the survivors too.
    let probe_deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let seen = retained_seen(b.client_addr, "gw-probe", "gw/r").await;
        if seen.as_deref() == Some(b"gw-retained".as_slice()) {
            break;
        }
        assert!(
            Instant::now() < probe_deadline,
            "acked retained value not served by the survivors (got {seen:?})"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// ADR 0043 P2 — eager migration on ring change, no deaths involved: an offline
/// durable session's group MOVES to a joiner when the cluster grows 1→3, and
/// publishes acked **after** the grow (never touched by any client) must land in
/// the moved session's durable queue via the new owner's eager materialization —
/// an ack released while the moved session was materialized nowhere would be an
/// ack into the void (exhibit ⑥'s shape, reopened by resize). The subscriber then
/// resumes on the NEW owner and must replay both the pre-grow and post-grow
/// acked payloads.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn growth_migrates_moved_sessions_eagerly_and_acks_stay_honest() {
    stress_tracing();
    let disk = tempfile::tempdir().expect("tempdir");
    let dir = |n: &str| {
        let d = disk.path().join(n);
        std::fs::create_dir_all(&d).expect("node dir");
        d
    };

    // A subscriber whose session the founder owns alone but a JOINER owns in the
    // grown ring — the moved-ownership case P2 exists for.
    let sub_id = {
        let a = NodeId("em-a".to_string());
        let mut grown = Placement::new(a.clone(), DEFAULT_REPLICAS);
        for j in ["em-b", "em-c"] {
            grown.observe(
                &NodeId(j.to_string()),
                mqtt_cluster::swim::MemberState::Alive,
                "x:7000",
                None,
            );
        }
        (0..100_000)
            .map(|i| format!("em-sub-{i}"))
            .find(|c| grown.owner(c) != a)
            .expect("some session moves to a joiner")
    };

    // --- the laptop: establish the durable session, ack two payloads ---
    let a = start_stress_node("em-a", vec![], &dir("a")).await;
    {
        let deadline = Instant::now() + Duration::from_mins(1);
        let (mut sub, _present) = loop {
            if let Some(ok) = common::Client::connect_v311_within(
                a.client_addr,
                &sub_id,
                false,
                Duration::from_secs(10),
            )
            .await
            {
                break ok;
            }
            assert!(Instant::now() < deadline, "subscriber never connected");
            tokio::time::sleep(Duration::from_millis(500)).await;
        };
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let ack = sub.subscribe(1, "em/t", QoS::AtLeastOnce).await;
            if ack.return_codes.iter().all(|c| *c != 0x80) {
                break;
            }
            assert!(Instant::now() < deadline, "durable SUBSCRIBE never granted");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        sub.disconnect().await;
    }
    let publish_acked = |addr: SocketAddr, pub_id: String, payload: &'static [u8]| async move {
        let deadline = Instant::now() + Duration::from_mins(1);
        'acked: loop {
            if let Some((mut publisher, _)) =
                common::Client::connect_v311_within(addr, &pub_id, true, Duration::from_secs(20))
                    .await
            {
                publisher
                    .publish("em/t", payload, QoS::AtLeastOnce, Some(7), vec![])
                    .await;
                let wait = Instant::now() + Duration::from_secs(15);
                loop {
                    let left = wait.saturating_duration_since(Instant::now());
                    match publisher.recv_bounded(left).await {
                        common::Recv::Packet(Packet::PubAck(k)) if k.pkid == 7 => break 'acked,
                        common::Recv::Packet(_) => {}
                        common::Recv::Quiet | common::Recv::Closed => break,
                    }
                }
            }
            assert!(Instant::now() < deadline, "publish {payload:?} never acked");
        }
    };
    publish_acked(a.client_addr, "em-pub-0".into(), b"em-m1").await;
    publish_acked(a.client_addr, "em-pub-1".into(), b"em-m2").await;

    // --- the grow: 1 → 3, everyone stays alive ---
    let b = start_stress_node("em-b", vec![a.swim_addr.clone()], &dir("b")).await;
    let c = start_stress_node("em-c", vec![a.swim_addr.clone()], &dir("c")).await;
    wait_cluster_ready(&[&a, &b, &c]).await;

    // Post-grow publishes, landing on the OLD owner, for a session that now
    // belongs to a joiner nobody has touched: each ack may be held through the
    // migration window, but once released it is a durable cluster-wide promise.
    publish_acked(a.client_addr, "em-pub-2".into(), b"em-m3").await;
    publish_acked(a.client_addr, "em-pub-3".into(), b"em-m4").await;
    publish_acked(a.client_addr, "em-pub-4".into(), b"em-m5").await;

    // The subscriber resumes on the session's NEW owner (a joiner): the session
    // is present and EVERY acked payload — before and after the grow — replays.
    // The move is EVENTUAL: the group keeps its old lease until the lease leader
    // reassigns it, Raft commits that, and the durable tick pushes it into A's
    // placement (`owner` is the committed holder, HRW only without one). Wait for
    // it rather than read one instant after the grow (issue #707).
    let deadline = Instant::now() + Duration::from_secs(30);
    let owner = loop {
        let owner = a.placement.read().unwrap().owner(&sub_id);
        if owner != a.node_id {
            break owner;
        }
        assert!(
            Instant::now() < deadline,
            "the picked session never moved off the founder after the grow"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let owner_addr = [&a, &b, &c]
        .iter()
        .find(|n| n.node_id == owner)
        .expect("owner is a live node")
        .client_addr;
    let deadline = Instant::now() + Duration::from_mins(1);
    let (mut sub, present) = loop {
        if let Some(ok) =
            common::Client::connect_v311_within(owner_addr, &sub_id, false, Duration::from_secs(10))
                .await
        {
            break ok;
        }
        assert!(
            Instant::now() < deadline,
            "subscriber could not resume on the new owner after the grow"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    assert!(
        present,
        "recovery honesty: the moved durable session must be present on its new owner"
    );
    let mut got: BTreeSet<Vec<u8>> = BTreeSet::new();
    let drain_deadline = Instant::now() + Duration::from_secs(20);
    while got.len() < 5 && Instant::now() < drain_deadline {
        match sub.recv_bounded(Duration::from_secs(2)).await {
            common::Recv::Packet(Packet::Publish(p)) => {
                if let Some(pkid) = p.pkid {
                    sub.send(&Packet::PubAck(pkid.into())).await;
                }
                got.insert(p.payload.to_vec());
            }
            common::Recv::Packet(_) | common::Recv::Quiet => {}
            common::Recv::Closed => break,
        }
    }
    for payload in [b"em-m1".as_slice(), b"em-m2", b"em-m3", b"em-m4", b"em-m5"] {
        assert!(
            got.contains(payload),
            "acked payload {:?} lost across the ownership move (ADR 0043 P2)",
            String::from_utf8_lossy(payload)
        );
    }
}

/// Issue #1031 — a node part-way through a takeover answers a forward for its OTHER
/// subscribers, and the moved session never gets the publish. The exhibit above
/// covers the joiner that matches NOBODY during its takeover (the forward is held
/// as `Failed`); this is the joiner that matches SOMEBODY: a live subscriber on the
/// same topic connects to the new owner before its scan lands, so the forward
/// matches that subscriber (`matched > 0`), is answered `Reached`, and the
/// publisher would be acknowledged — while the offline session the joiner now owns
/// is still materialised nowhere. Since the fix the joiner holds its answer until
/// its scan lands, then hands the publish to the sessions the scan brought. The
/// scan is held open by the store seam for as long as the test needs; nothing is
/// killed. The ack must be held while the scan is, released once it lands, and both
/// the live subscriber and, on resume, the moved session must have the payload.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_takeover_with_a_live_subscriber_still_delivers_to_the_moved_session() {
    stress_tracing();
    let disk = tempfile::tempdir().expect("tempdir");
    let dir = |n: &str| {
        let d = disk.path().join(n);
        std::fs::create_dir_all(&d).expect("node dir");
        d
    };
    let topic = "tw/t";
    // An offline durable session the founder owns alone, which a joiner owns in
    // the grown ring.
    let sub_id = {
        let a = NodeId("tw-a".to_string());
        let mut grown = Placement::new(a.clone(), DEFAULT_REPLICAS);
        for j in ["tw-b", "tw-c"] {
            grown.observe(
                &NodeId(j.to_string()),
                mqtt_cluster::swim::MemberState::Alive,
                "x:7000",
                None,
            );
        }
        (0..100_000)
            .map(|i| format!("tw-sub-{i}"))
            .find(|c| grown.owner(c) != a)
            .expect("some session moves to a joiner")
    };

    let a = start_stress_node("tw-a", vec![], &dir("a")).await;
    establish_offline_subscriber(&[&a], &sub_id, topic).await;

    // The grow, 1 → 3, with BOTH joiners' scans held: whichever one takes the
    // session's group holds its takeover open until the test releases it.
    let b = start_stress_node("tw-b", vec![a.swim_addr.clone()], &dir("b")).await;
    let c = start_stress_node("tw-c", vec![a.swim_addr.clone()], &dir("c")).await;
    for n in [&b, &c] {
        n.scan_hold.store(true, std::sync::atomic::Ordering::SeqCst);
    }
    wait_cluster_ready(&[&a, &b, &c]).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    let owner = loop {
        let owner = a.placement.read().unwrap().owner(&sub_id);
        if owner != a.node_id {
            break owner;
        }
        assert!(
            Instant::now() < deadline,
            "the picked session never moved off the founder after the grow"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let new_owner = [&b, &c]
        .into_iter()
        .find(|n| n.node_id == owner)
        .expect("a joiner owns the moved session");
    // The founder's own scan is NOT held: it releases the moved session from its
    // routing, so the publish below reaches the new owner only by forward. Wait
    // for that release rather than race it: a clean-session probe on the founder
    // sees the founder's view of the interest in `topic`.
    assert!(
        wait_until(Duration::from_secs(30), || {
            !a.placement.read().unwrap().owner(&sub_id).eq(&a.node_id)
        })
        .await
    );

    // A LIVE subscriber on the same topic attaches to the new owner while its
    // takeover scan is still in flight: the forward will match it.
    let (mut live, _) = common::Client::connect_v311_within(
        new_owner.client_addr,
        "tw-live",
        true,
        Duration::from_secs(10),
    )
    .await
    .expect("the live subscriber connects to the new owner");
    let ack = live.subscribe(1, topic, QoS::AtLeastOnce).await;
    assert!(ack.return_codes.iter().all(|c| *c != 0x80));
    // Let the new owner's interest reach the founder: a QoS 0 probe through the
    // founder arrives at the live subscriber only once the founder forwards there.
    {
        let (mut probe, _) = common::Client::connect_v311_within(
            a.client_addr,
            "tw-probe",
            true,
            Duration::from_secs(10),
        )
        .await
        .expect("probe connects");
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            probe
                .publish(topic, b"tw-warm", QoS::AtMostOnce, None, vec![])
                .await;
            match live.recv_bounded(Duration::from_millis(500)).await {
                common::Recv::Packet(Packet::Publish(p)) if p.payload.as_ref() == b"tw-warm" => {
                    break
                }
                common::Recv::Packet(_) | common::Recv::Quiet => {}
                common::Recv::Closed => panic!("live subscriber lost its connection"),
            }
            assert!(
                Instant::now() < deadline,
                "the founder never forwarded to the new owner's live subscriber"
            );
        }
        probe.disconnect().await;
    }

    // The publish under test, through the founder. While the founder still routes the
    // moved session itself, its local enqueue fails ("not the owning node") and
    // v3.1.1 can only refuse by closing: such an attempt is retried on a fresh
    // connection. Once the founder forwards instead, the new owner's takeover is
    // open and the forward matches the live subscriber: the ack must now be HELD
    // (issue #1031), not released, until the new owner's scan lands.
    let refusals_end = Instant::now() + Duration::from_mins(1);
    let mut publisher = loop {
        assert!(
            Instant::now() < refusals_end,
            "the founder kept refusing the publish: it never released the moved session"
        );
        let (mut publisher, _) = common::Client::connect_v311_within(
            a.client_addr,
            "tw-pub",
            true,
            Duration::from_secs(10),
        )
        .await
        .expect("publisher connects to the founder");
        publisher
            .publish(topic, b"tw-m1", QoS::AtLeastOnce, Some(7), vec![])
            .await;
        match publisher.recv_bounded(Duration::from_secs(4)).await {
            common::Recv::Packet(Packet::PubAck(k)) if k.pkid == 7 => {
                panic!("acked while the new owner's takeover scan was still held (#1031)")
            }
            common::Recv::Packet(p) => panic!("unexpected packet to the publisher: {p:?}"),
            common::Recv::Quiet => break publisher,
            common::Recv::Closed => {
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        }
    };
    assert!(
        new_owner
            .scan_hold
            .load(std::sync::atomic::Ordering::SeqCst),
        "the scan hold was released early"
    );
    // The takeover completes: the held ack is released.
    let released = Instant::now();
    for n in [&b, &c] {
        n.scan_hold
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }
    let ack_deadline = released + Duration::from_mins(1);
    loop {
        let left = ack_deadline.saturating_duration_since(Instant::now());
        match publisher.recv_bounded(left).await {
            common::Recv::Packet(Packet::PubAck(k)) if k.pkid == 7 => break,
            common::Recv::Packet(_) => {}
            common::Recv::Quiet => {
                panic!("the held publish was not acked within a minute of the scan landing")
            }
            common::Recv::Closed => panic!("the publisher was closed on instead of acked"),
        }
    }
    let ack_after = released.elapsed();
    publisher.disconnect().await;
    // The live subscriber got it (it is what the forward matched); every copy it is
    // sent is acknowledged and counted, so a duplicate is on record too.
    let mut copies: Vec<Option<u16>> = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match live.recv_bounded(Duration::from_secs(3)).await {
            common::Recv::Packet(Packet::Publish(p)) if p.payload.as_ref() == b"tw-m1" => {
                if let Some(pkid) = p.pkid {
                    live.send(&Packet::PubAck(pkid.into())).await;
                }
                copies.push(p.pkid);
            }
            common::Recv::Quiet if !copies.is_empty() => break,
            common::Recv::Packet(_) | common::Recv::Quiet => {}
            common::Recv::Closed => panic!("live subscriber lost its connection"),
        }
        assert!(
            Instant::now() < deadline,
            "the live subscriber on the new owner never received the acked publish"
        );
    }
    eprintln!(
        "#1031 record: acked {ack_after:?} after the scan was released; the live \
         subscriber received {} cop{} (pkids {copies:?})",
        copies.len(),
        if copies.len() == 1 { "y" } else { "ies" }
    );
    live.disconnect().await;

    // The moved session resumes on its new owner: the acked payload must be there.
    resume_and_verify(&[&a, &b, &c], &sub_id, &[b"tw-m1"]).await;
}

/// Issue #1219 — a join while one `$share` member's appends are stalled sheds no
/// delivery. On the rig, the fourth joiner of an 8 → 12 step stalled durable appends
/// while groups moved, and `publish_dropped{reason="append-backlog-full"}` counted a
/// burst: the deal kept handing turns to members whose lanes were full. Here the stall
/// is INJECTED: the test store parks every append for one member, `stuck`, so its lane
/// fills to its cap (256 queued, one parked in the store call), while the other member,
/// `free`, takes turns over the real replicated store. Then a real node joins and takes
/// `stuck`'s group, so the node closes `stuck` to re-home it with its lane still full
/// and parked. Then the stall lifts.
///
/// It shows, on the real cluster store and a real 3 → 4 join: once `stuck`'s lane is
/// full every later turn goes to `free`, and `append-backlog-full` stays 0 on every
/// node through the fill, the join and the lift; the re-homing close of a session whose
/// lane is full and parked completes, and the session is present on the joiner; every
/// acknowledged publish reached the group; and every publish is acknowledged once its
/// publisher sends it again.
///
/// It does not show why a join stalls appends, anything at 8 → 12 or under the rig's
/// load, or a delivery a peer dealt: every publisher is on the members' node. Delivery
/// is checked at least once to the group, not exactly once: the publishes parked behind
/// the stall fail when it lifts (their group has moved), their publishers are closed,
/// and the test sends them again under a new attempt number.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_join_while_a_share_members_appends_are_stalled_sheds_no_delivery() {
    stress_tracing();
    let disk = tempfile::tempdir().expect("tempdir");
    let dir = |n: &str| {
        let path = disk.path().join(n);
        std::fs::create_dir_all(&path).expect("node dir");
        path
    };
    let ids = StallIds::pick();
    // Elision off: every delivery goes through its lane before it is sent, so a parked
    // append holds its delivery. With elision a live member that acks in time skips the
    // write and the lane never fills. Locality on, as production runs (main.rs).
    let tuning = StressTuning {
        metrics: true,
        elision_ms: Some(0),
        prefer_local: true,
    };
    let a = start_stress_node_tuned("sj-a", vec![], &dir("a"), tuning).await;
    let b = start_stress_node_tuned("sj-b", vec![a.swim_addr.clone()], &dir("b"), tuning).await;
    let c = start_stress_node_tuned("sj-c", vec![a.swim_addr.clone()], &dir("c"), tuning).await;
    wait_cluster_ready(&[&a, &b, &c]).await;
    // `owner` is the committed lease holder. Both groups must be a's before traffic, or
    // `free`'s appends would fail as not-owner and the fill would prove nothing.
    assert!(
        wait_until(Duration::from_secs(30), || {
            let p = a.placement.read().unwrap();
            p.owner(&ids.stuck) == a.node_id && p.owner(&ids.free) == a.node_id
        })
        .await,
        "node a never held the leases of both members' groups in the three-node ring"
    );

    // --- phase 1: stall `stuck`'s appends and fill its lane ---
    let mut stuck = share_member(a.client_addr, &ids.stuck).await;
    let free = share_member(a.client_addr, &ids.free).await;
    let release = a.append_gates.park(&ids.stuck);
    let (free_seen, free_task) = ack_and_record(free);
    let mut publishers = Vec::new();
    for id in &ids.publishers {
        publishers.push(connect_retrying(a.client_addr, id, true).await.0);
    }
    let mut sent = 0;
    for round in 0..STALL_ROUNDS {
        for (slot, publisher) in publishers.iter_mut().enumerate() {
            let payload = stall_payload(round * STALL_PUBLISHERS + slot, 0);
            let pkid = u16::try_from(round + 1).expect("a round fits a packet id");
            publisher
                .publish_full(STALL_TOPIC, &payload, QoS::AtLeastOnce, false, Some(pkid))
                .await;
        }
        sent += STALL_PUBLISHERS;
        // Turns alternate strictly between the two members (one cursor: both members
        // and every publisher are on one hub shard), so `stuck` has been dealt half of
        // what was sent until its lane is full, and nothing after. The rest is `free`'s:
        // wait for all of it before the next round, so `free`'s own lane never holds
        // more than a round's worth.
        let due = sent - (sent / 2).min(STALLED_LANE_HOLDS);
        let mut seen = free_seen.subscribe();
        let caught_up = matches!(
            tokio::time::timeout(Duration::from_secs(30), seen.wait_for(|s| s.len() >= due)).await,
            Ok(Ok(_))
        );
        let shed = backlog_full(&a);
        assert!(
            caught_up,
            "round {round}: `free` received {} of the {due} deliveries due to it \
             (append-backlog-full on a: {shed})",
            free_seen.borrow().len()
        );
        assert_eq!(
            shed, 0,
            "round {round}: a $share delivery was shed at a full lane while `free` could take it"
        );
    }
    // The lane really filled. The hub's count of jobs in its append lanes (refreshed by
    // the once-a-second sweep) reads `stuck`'s full lane and nothing of `free`'s, whose
    // deliveries were each sent only after their append landed.
    let full = u64::try_from(STALLED_LANE_HOLDS).expect("a lane's cap fits u64");
    assert!(
        wait_until(Duration::from_secs(10), || lane_jobs(&a) == full).await,
        "`stuck`'s lane never filled: append_lane_jobs on a reads {}, expected {full} (256 \
         queued, one parked in the store)",
        lane_jobs(&a)
    );

    // --- phase 2: a node joins and takes `stuck`'s group ---
    let joiner =
        start_stress_node_tuned("sj-d", vec![a.swim_addr.clone()], &dir("d"), tuning).await;
    let all = [&a, &b, &c, &joiner];
    wait_cluster_ready(&all).await;
    assert!(
        wait_until(Duration::from_secs(30), || a
            .placement
            .read()
            .unwrap()
            .owner(&ids.stuck)
            == joiner.node_id)
        .await,
        "`stuck`'s group never moved to the joiner (owner seen from a: {:?})",
        a.placement.read().unwrap().owner(&ids.stuck)
    );
    assert_eq!(
        a.placement.read().unwrap().owner(&ids.free),
        a.node_id,
        "`free`'s group left a: the ring prediction in StallIds::pick no longer holds"
    );
    // a now hosts `stuck` off its group's owner, so its sweep closes the session to
    // re-home it while the lane is full and an append is parked. The close must
    // complete, and `stuck` must have been sent nothing: no append of its landed, and
    // with elision off nothing is sent before its append lands.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match stuck.recv_bounded(Duration::from_secs(1)).await {
            common::Recv::Closed => break,
            common::Recv::Packet(Packet::Publish(p)) => panic!(
                "`stuck` was sent {:?} while its appends were parked",
                String::from_utf8_lossy(&p.payload)
            ),
            common::Recv::Packet(_) | common::Recv::Quiet => {}
        }
        assert!(
            Instant::now() < deadline,
            "node a never closed `stuck` to re-home it after its group moved (lane full, \
             an append parked)"
        );
    }
    // A publisher on a is still served while the stall holds; these go to `free`.
    for k in 0..STALL_TRICKLE {
        publish_qos1_until_acked(
            &all,
            a.client_addr,
            &ids.trickle,
            STALL_TOPIC,
            &stall_payload(STALL_TRICKLE_FIRST + k, 0),
            false,
            1,
            "a publish during the join",
        )
        .await;
    }
    for n in all {
        assert_eq!(
            backlog_full(n),
            0,
            "{}: a delivery was shed during the join",
            n.node_id.0
        );
    }

    // --- phase 3: lift the stall ---
    release.send_replace(true);
    // The parked appends now reach a store that no longer owns `stuck`'s group: they
    // fail, their publishes are withheld and their publishers closed. Read what each
    // publisher was told first.
    let mut acked: BTreeSet<usize> =
        (STALL_TRICKLE_FIRST..STALL_TRICKLE_FIRST + STALL_TRICKLE).collect();
    let mut owed: Vec<Vec<usize>> = Vec::new();
    for (slot, publisher) in publishers.iter_mut().enumerate() {
        let mut answered = BTreeSet::new();
        let deadline = Instant::now() + Duration::from_secs(30);
        while answered.len() < STALL_ROUNDS {
            match publisher.recv_bounded(Duration::from_secs(1)).await {
                common::Recv::Packet(Packet::PubAck(ack)) => {
                    answered.insert(usize::from(ack.pkid) - 1);
                }
                common::Recv::Closed => break,
                common::Recv::Packet(_) | common::Recv::Quiet => {}
            }
            assert!(
                Instant::now() < deadline,
                "publisher {slot} was neither answered nor closed after the stall lifted"
            );
        }
        acked.extend(answered.iter().map(|round| round * STALL_PUBLISHERS + slot));
        owed.push(
            (0..STALL_ROUNDS)
                .filter(|round| !answered.contains(round))
                .map(|round| round * STALL_PUBLISHERS + slot)
                .collect(),
        );
    }
    for (slot, owed) in owed.into_iter().enumerate() {
        send_until_acked(a.client_addr, &ids.publishers[slot], owed).await;
    }
    // Everything sent again was acknowledged, so it is `free`'s (the only member online)
    // to receive.
    let everything = STALL_TRICKLE_FIRST + STALL_TRICKLE;
    let mut seen = free_seen.subscribe();
    let _ = tokio::time::timeout(
        Duration::from_secs(30),
        seen.wait_for(|s| covered(s).len() == everything),
    )
    .await;
    drop(seen);
    let (mut stuck, present) = connect_retrying(joiner.client_addr, &ids.stuck, false).await;
    assert!(
        present,
        "`stuck`'s session is not present on the joiner that took its group"
    );
    let mut group_seen = free_seen.borrow().clone();
    group_seen.extend(drain_publishes(&mut stuck).await);
    free_task.abort();

    for i in &acked {
        assert!(
            group_seen.contains(&stall_payload(*i, 0)),
            "publish {i} was acknowledged but never reached the group"
        );
    }
    let covered = covered(&group_seen);
    let missing: Vec<usize> = (0..everything).filter(|i| !covered.contains(i)).collect();
    assert!(
        missing.is_empty(),
        "{} publishes never reached the group under any attempt: {missing:?}",
        missing.len()
    );
    for n in all {
        assert_eq!(
            backlog_full(n),
            0,
            "{}: a delivery was shed after the stall lifted",
            n.node_id.0
        );
    }
}

/// Publisher connections in the stall test, and `QoS` 1 publishes each sends while the
/// stall holds: 768 in all, so `stuck`'s lane fills about two thirds of the way through
/// and the last third is dealt with it full.
const STALL_PUBLISHERS: usize = 16;
const STALL_ROUNDS: usize = 48;
/// Publishes sent during the join, numbered after the stalled ones.
const STALL_TRICKLE: usize = 4;
const STALL_TRICKLE_FIRST: usize = STALL_PUBLISHERS * STALL_ROUNDS;
/// A full append lane: `LANE_QUEUE_CAP` (256, private to the hub's `lanes.rs`) queued,
/// plus the job parked in the store call. A change to the cap must change this too.
const STALLED_LANE_HOLDS: usize = 257;
const STALL_TOPIC: &str = "sj/t";
const STALL_FILTER: &str = "$share/sj/sj/t";

/// The client ids the stall test uses, chosen against the HRW ring rather than
/// hard-coded: `stuck` is a's in the three-node ring and the joiner's in four, `free`
/// is a's in both, and every id is on `stuck`'s hub shard, so the deal is one rotation
/// whatever `MQTTD_HUB_SHARDS` says.
struct StallIds {
    stuck: String,
    free: String,
    publishers: Vec<String>,
    trickle: String,
}

impl StallIds {
    fn pick() -> Self {
        let node = |n: &str| NodeId(n.to_string());
        let ring = |joined: &[&str]| {
            let mut ring = Placement::new(node("sj-a"), DEFAULT_REPLICAS);
            for j in joined {
                ring.observe(
                    &node(j),
                    mqtt_cluster::swim::MemberState::Alive,
                    "x:7000",
                    None,
                );
            }
            ring
        };
        let (three, four) = (ring(&["sj-b", "sj-c"]), ring(&["sj-b", "sj-c", "sj-d"]));
        let (a, d) = (node("sj-a"), node("sj-d"));
        let shards = common::hub_shards();
        let stuck = (0..100_000)
            .map(|i| format!("sj-stuck-{i}"))
            .find(|c| three.owner(c) == a && four.owner(c) == d)
            .expect("some session is a's in three nodes and the joiner's in four");
        let shard = mqttd::hub::shard_of(&stuck, shards);
        let on_shard = |c: &String| mqttd::hub::shard_of(c, shards) == shard;
        let free = (0..100_000)
            .map(|i| format!("sj-free-{i}"))
            .find(|c| on_shard(c) && three.owner(c) == a && four.owner(c) == a)
            .expect("some session on that shard stays a's when the joiner arrives");
        let mut publishers: Vec<String> = (0..100_000)
            .map(|i| format!("sj-pub-{i}"))
            .filter(&on_shard)
            .take(STALL_PUBLISHERS + 1)
            .collect();
        let trickle = publishers.pop().expect("one publisher id more");
        Self {
            stuck,
            free,
            publishers,
            trickle,
        }
    }
}

/// A stall-test payload: the publish's number and the attempt that carried it.
fn stall_payload(i: usize, attempt: u32) -> Vec<u8> {
    format!("sj-{i:04}-{attempt}").into_bytes()
}

/// The publish numbers a set of stall-test payloads covers, under any attempt.
fn covered(payloads: &BTreeSet<Vec<u8>>) -> BTreeSet<usize> {
    payloads
        .iter()
        .filter_map(|p| std::str::from_utf8(p).ok()?.get(3..7)?.parse().ok())
        .collect()
}

/// Connect as v3.1.1, retrying for up to a minute while the broker refuses (a lease
/// still moving answers Server-unavailable). Returns the client and session-present.
async fn connect_retrying(addr: SocketAddr, id: &str, clean: bool) -> (common::Client, bool) {
    let deadline = Instant::now() + Duration::from_mins(1);
    loop {
        if let Some(ok) =
            common::Client::connect_v311_within(addr, id, clean, Duration::from_secs(10)).await
        {
            return ok;
        }
        assert!(Instant::now() < deadline, "{id} never connected to {addr}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// A durable (clean-session 0) member of the stall test's `$share` group on `addr`.
async fn share_member(addr: SocketAddr, id: &str) -> common::Client {
    let (mut member, _) = connect_retrying(addr, id, false).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let ack = member.subscribe(1, STALL_FILTER, QoS::AtLeastOnce).await;
        if ack.return_codes.iter().all(|c| *c != 0x80) {
            return member;
        }
        assert!(
            Instant::now() < deadline,
            "{id}'s durable $share SUBSCRIBE was never granted"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// The payloads a member has been sent, shared with the task that reads its socket.
type Seen = Arc<watch::Sender<BTreeSet<Vec<u8>>>>;

/// Hand `member` to a task that acknowledges every publish at once (so the member
/// always has room) and records each payload in the returned set.
fn ack_and_record(mut member: common::Client) -> (Seen, tokio::task::JoinHandle<()>) {
    let seen = Arc::new(watch::channel(BTreeSet::new()).0);
    let record = seen.clone();
    let task = tokio::spawn(async move {
        loop {
            match member.recv_bounded(Duration::from_secs(1)).await {
                common::Recv::Packet(Packet::Publish(p)) => {
                    if let Some(pkid) = p.pkid {
                        member.send(&Packet::PubAck(pkid.into())).await;
                    }
                    record.send_modify(|s| {
                        s.insert(p.payload.to_vec());
                    });
                }
                common::Recv::Packet(_) | common::Recv::Quiet => {}
                common::Recv::Closed => return,
            }
        }
    });
    (seen, task)
}

/// Every payload `member` is sent until it has been quiet for two seconds, each
/// acknowledged; at most twenty seconds.
async fn drain_publishes(member: &mut common::Client) -> BTreeSet<Vec<u8>> {
    let mut got = BTreeSet::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        match member.recv_bounded(Duration::from_secs(2)).await {
            common::Recv::Packet(Packet::Publish(p)) => {
                if let Some(pkid) = p.pkid {
                    member.send(&Packet::PubAck(pkid.into())).await;
                }
                got.insert(p.payload.to_vec());
            }
            common::Recv::Packet(_) => {}
            common::Recv::Quiet | common::Recv::Closed => break,
        }
    }
    got
}

/// Send each owed publish again from `pub_id` and wait for its PUBACK. A connection
/// that closes or goes quiet is replaced, and what it left unanswered is sent again
/// under the next attempt number.
async fn send_until_acked(addr: SocketAddr, pub_id: &str, mut owed: Vec<usize>) {
    let deadline = Instant::now() + Duration::from_mins(1);
    let mut attempt = 1;
    while !owed.is_empty() {
        assert!(
            Instant::now() < deadline,
            "{} publishes from {pub_id} still unacknowledged after the stall lifted: {owed:?}",
            owed.len()
        );
        let (mut publisher, _) = connect_retrying(addr, pub_id, true).await;
        for (k, i) in owed.iter().enumerate() {
            let pkid = u16::try_from(k + 1).expect("owed publishes fit packet ids");
            publisher
                .publish_full(
                    STALL_TOPIC,
                    &stall_payload(*i, attempt),
                    QoS::AtLeastOnce,
                    false,
                    Some(pkid),
                )
                .await;
        }
        let mut answered = BTreeSet::new();
        while answered.len() < owed.len() {
            match publisher.recv_bounded(Duration::from_secs(10)).await {
                common::Recv::Packet(Packet::PubAck(ack)) => {
                    answered.insert(usize::from(ack.pkid) - 1);
                }
                common::Recv::Packet(_) => {}
                common::Recv::Quiet | common::Recv::Closed => break,
            }
        }
        owed = owed
            .into_iter()
            .enumerate()
            .filter(|(k, _)| !answered.contains(k))
            .map(|(_, i)| i)
            .collect();
        attempt += 1;
    }
}

/// The sum of the node's exposition lines `pick` selects. An absent series reads 0, as
/// a scrape reads it; a line that does not end in an integer fails the test rather than
/// reading 0.
fn metric(node: &StressNode, pick: impl Fn(&str) -> bool) -> u64 {
    node.metrics
        .as_ref()
        .expect("the node was started with StressTuning::metrics")
        .render()
        .lines()
        .filter(|l| !l.starts_with('#') && pick(l))
        .map(|l| {
            l.rsplit_once(' ')
                .and_then(|(_, v)| v.parse::<u64>().ok())
                .unwrap_or_else(|| panic!("unparsable metric line {l:?}"))
        })
        .sum()
}

/// `publish_dropped{reason="append-backlog-full"}` on a node.
fn backlog_full(node: &StressNode) -> u64 {
    metric(node, |l| {
        l.starts_with("mqttd_publish_dropped_total{")
            && l.contains("reason=\"append-backlog-full\"")
    })
}

/// `append_lane_jobs` on a node: jobs in its sessions' append lanes, as of its last sweep.
fn lane_jobs(node: &StressNode) -> u64 {
    metric(node, |l| l.starts_with("mqttd_append_lane_jobs "))
}

/// ADR 0043 P3 — decommission, end to end on a FOUR-node cluster: acked facts
/// (an offline durable session owed three acked payloads, plus an acked
/// retained value) live on replica sets that include the node being removed;
/// the decommission drain hands every key it holds to each group's
/// post-departure replica set — whose third member is a NEWCOMER the group's
/// fan-out never reached (4 members, R=3: removing one adds exactly one new
/// member to every set it was in) — verifies the hand-off, and reports
/// complete. THEN the node dies. Every acked fact must survive: the session
/// resumes present on its (possibly new) owner, every acked payload replays,
/// the retained value serves.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_decommissioned_nodes_departure_loses_nothing() {
    stress_tracing();
    let disk = tempfile::tempdir().expect("tempdir");
    let dir = |n: &str| {
        let d = disk.path().join(n);
        std::fs::create_dir_all(&d).expect("node dir");
        d
    };
    let a = start_stress_node("dc-a", vec![], &dir("a")).await;
    let b = start_stress_node("dc-b", vec![a.swim_addr.clone()], &dir("b")).await;
    let c = start_stress_node("dc-c", vec![a.swim_addr.clone()], &dir("c")).await;
    let mut leaver = start_stress_node("dc-d", vec![a.swim_addr.clone()], &dir("d")).await;
    wait_cluster_ready(&[&a, &b, &c, &leaver]).await;

    // A durable subscriber owned by the node we will remove — the sharpest
    // case: its session's data AND its attach point both walk out the door.
    // Readiness counts members and voters, not lease rebalancing: the leaver may
    // own no group yet when it returns, so wait until the assigner has moved one
    // onto it. Poll the 256 group owners, not client ids: a client-id scan per
    // poll burns a core and starves the other cluster tests in this binary.
    {
        let deadline = Instant::now() + Duration::from_mins(1);
        loop {
            let owns = {
                let p = leaver.placement.read().unwrap();
                (0..mqtt_cluster::placement::NUM_GROUPS).any(|g| p.group_owner(g) == leaver.node_id)
            };
            if owns {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the leaver never came to own a group"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
    let sub_id = {
        let p = leaver.placement.read().unwrap();
        (0..100_000)
            .map(|i| format!("dc-sub-{i}"))
            .find(|c| p.owner(c) == leaver.node_id)
            .expect("some session is owned by the leaver")
    };
    {
        let deadline = Instant::now() + Duration::from_mins(1);
        let (mut sub, _present) = loop {
            if let Some(ok) = common::Client::connect_v311_within(
                leaver.client_addr,
                &sub_id,
                false,
                Duration::from_secs(10),
            )
            .await
            {
                break ok;
            }
            assert!(Instant::now() < deadline, "subscriber never connected");
            tokio::time::sleep(Duration::from_millis(500)).await;
        };
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let ack = sub.subscribe(1, "dc/t", QoS::AtLeastOnce).await;
            if ack.return_codes.iter().all(|c| *c != 0x80) {
                break;
            }
            assert!(Instant::now() < deadline, "durable SUBSCRIBE never granted");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        sub.disconnect().await;
    }

    // Acked facts: three QoS 1 payloads (published across the cluster) and one
    // acked retained value.
    let nodes = [&a, &b, &c, &leaver];
    for (i, payload) in [b"dc-m1".as_slice(), b"dc-m2", b"dc-m3"].iter().enumerate() {
        let deadline = Instant::now() + Duration::from_mins(1);
        'acked: loop {
            if let Some((mut publisher, _)) = common::Client::connect_v311_within(
                nodes[i % 4].client_addr,
                &format!("dc-pub-{i}"),
                true,
                Duration::from_secs(20),
            )
            .await
            {
                publisher
                    .publish("dc/t", payload, QoS::AtLeastOnce, Some(7), vec![])
                    .await;
                let wait = Instant::now() + Duration::from_secs(12);
                loop {
                    let left = wait.saturating_duration_since(Instant::now());
                    match publisher.recv_bounded(left).await {
                        common::Recv::Packet(Packet::PubAck(k)) if k.pkid == 7 => break 'acked,
                        common::Recv::Packet(_) => {}
                        common::Recv::Quiet | common::Recv::Closed => break,
                    }
                }
            }
            assert!(Instant::now() < deadline, "publish {i} never acked");
        }
    }
    {
        let deadline = Instant::now() + Duration::from_mins(1);
        'acked: loop {
            if let Some((mut publisher, _)) = common::Client::connect_v311_within(
                b.client_addr,
                "dc-rpub",
                true,
                Duration::from_secs(20),
            )
            .await
            {
                publisher
                    .publish_full("dc/r", b"dc-retained", QoS::AtLeastOnce, true, Some(9))
                    .await;
                let wait = Instant::now() + Duration::from_secs(12);
                loop {
                    let left = wait.saturating_duration_since(Instant::now());
                    match publisher.recv_bounded(left).await {
                        common::Recv::Packet(Packet::PubAck(k)) if k.pkid == 9 => break 'acked,
                        common::Recv::Packet(_) => {}
                        common::Recv::Quiet | common::Recv::Closed => break,
                    }
                }
            }
            assert!(Instant::now() < deadline, "retained set never acked");
        }
    }

    // --- the decommission: drain the leaver, exactly as SIGUSR1 drives it ---
    let drain = leaver
        .plane
        .as_ref()
        .expect("plane alive")
        .decommission_drain(leaver.node_id.clone());
    let status = drain.status();
    tokio::time::timeout(Duration::from_mins(2), drain.run())
        .await
        .expect("the drain must converge on a healthy cluster");
    assert!(
        status.complete.load(std::sync::atomic::Ordering::Acquire),
        "the drain reports complete"
    );
    assert_eq!(status.pending.load(std::sync::atomic::Ordering::Acquire), 0);

    // The node leaves. (The harness kill stands in for the graceful leave —
    // HARSHER than production, which announces departure; if even a post-drain
    // crash loses nothing, the graceful path cannot.)
    leaver.kill().await;

    // Every acked fact survives on the remaining three.
    let deadline = Instant::now() + Duration::from_secs(90);
    let (mut sub, present) = loop {
        let owner = a.placement.read().unwrap().owner(&sub_id);
        let addr = [&a, &b, &c]
            .iter()
            .find(|n| n.node_id == owner)
            .map(|n| n.client_addr);
        if let Some(addr) = addr {
            if let Some(ok) =
                common::Client::connect_v311_within(addr, &sub_id, false, Duration::from_secs(10))
                    .await
            {
                break ok;
            }
        }
        assert!(
            Instant::now() < deadline,
            "subscriber could not resume after the decommission"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    assert!(
        present,
        "recovery honesty: the durable session must survive its owner's decommission"
    );
    let mut got: BTreeSet<Vec<u8>> = BTreeSet::new();
    let drain_deadline = Instant::now() + Duration::from_secs(20);
    while got.len() < 3 && Instant::now() < drain_deadline {
        match sub.recv_bounded(Duration::from_secs(2)).await {
            common::Recv::Packet(Packet::Publish(p)) => {
                if let Some(pkid) = p.pkid {
                    sub.send(&Packet::PubAck(pkid.into())).await;
                }
                got.insert(p.payload.to_vec());
            }
            common::Recv::Packet(_) | common::Recv::Quiet => {}
            common::Recv::Closed => break,
        }
    }
    for payload in [b"dc-m1".as_slice(), b"dc-m2", b"dc-m3"] {
        assert!(
            got.contains(payload),
            "acked payload {:?} lost across the decommission (ADR 0043 P3)",
            String::from_utf8_lossy(payload)
        );
    }
    let probe_deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let seen = retained_seen(a.client_addr, "dc-probe", "dc/r").await;
        if seen.as_deref() == Some(b"dc-retained".as_slice()) {
            break;
        }
        assert!(
            Instant::now() < probe_deadline,
            "acked retained value not served after the decommission (got {seen:?})"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

// ---------------------------------------------------------------------------
// ADR 0043 P4 — the dedicated upgrade-path tests (3→5 zone-spread, 5→3 cost
// reduction, rolling host replacement), sharing one acked-facts vocabulary.
// ---------------------------------------------------------------------------

/// Establish `sub_id` as an OFFLINE durable subscriber of `topic`: connect on
/// its placement OWNER (the pre-proxy attach contract, ADR 0005 — resolved per
/// retry, since first-lease grants take a few reconcile ticks), durable-
/// SUBSCRIBE (retried through 0x80), disconnect.
async fn establish_offline_subscriber(nodes: &[&StressNode], sub_id: &str, topic: &str) {
    let deadline = Instant::now() + Duration::from_mins(1);
    let (mut sub, _present) = loop {
        let owner = nodes[0].placement.read().unwrap().owner(sub_id);
        let addr = nodes
            .iter()
            .find(|n| n.node_id == owner)
            .map(|n| n.client_addr);
        if let Some(addr) = addr {
            if let Some(ok) =
                common::Client::connect_v311_within(addr, sub_id, false, Duration::from_secs(10))
                    .await
            {
                break ok;
            }
        }
        assert!(Instant::now() < deadline, "subscriber never connected");
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let ack = sub.subscribe(1, topic, QoS::AtLeastOnce).await;
        if ack.return_codes.iter().all(|c| *c != 0x80) {
            break;
        }
        assert!(Instant::now() < deadline, "durable SUBSCRIBE never granted");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    sub.disconnect().await;
}

/// Publish `payload` to `topic` on `addr` at `QoS` 1, retried (fresh connection
/// each attempt) until its PUBACK arrives — an acked fact.
///
/// On failure this panics with the FULL attempt history and the cluster's own view of
/// itself, because the bare "publish never acked" already cost one investigation (#106):
/// a nightly-only, once-so-far failure gives exactly one shot at distinguishing "the 60s
/// deadline is too tight for a loaded amd64 runner" from "an ack was genuinely lost", and
/// the next occurrence must settle it without a reproduction.
async fn publish_until_acked(
    nodes: &[&StressNode],
    addr: SocketAddr,
    pub_id: &str,
    topic: &str,
    payload: &[u8],
) {
    publish_qos1_until_acked(nodes, addr, pub_id, topic, payload, false, 7, "publish").await;
}

#[allow(clippy::too_many_arguments)]
async fn publish_qos1_until_acked(
    nodes: &[&StressNode],
    addr: SocketAddr,
    pub_id: &str,
    topic: &str,
    payload: &[u8],
    retain: bool,
    pkid: u16,
    what: &str,
) {
    let started = Instant::now();
    let deadline = started + Duration::from_mins(1);
    let mut attempts: u32 = 0;
    let mut history: Vec<String> = Vec::new();
    'acked: loop {
        attempts += 1;
        let t0 = Instant::now();
        let stamp = |t: Instant| format!("+{:>5.1}s", t.duration_since(started).as_secs_f32());
        match common::Client::connect_v311_within(addr, pub_id, true, Duration::from_secs(20)).await
        {
            None => history.push(format!(
                "{} attempt {attempts}: no CONNACK from {addr} (gave up after {:.1}s — \
                 instant means REFUSED, ~20s means the connect timed out)",
                stamp(t0),
                t0.elapsed().as_secs_f32()
            )),
            Some((mut publisher, session_present)) => {
                publisher
                    .publish_full(topic, payload, QoS::AtLeastOnce, retain, Some(pkid))
                    .await;
                let wait = Instant::now() + Duration::from_secs(15);
                let mut others: Vec<String> = Vec::new();
                loop {
                    let left = wait.saturating_duration_since(Instant::now());
                    match publisher.recv_bounded(left).await {
                        common::Recv::Packet(Packet::PubAck(k)) if k.pkid == pkid => break 'acked,
                        common::Recv::Packet(pkt) => others.push(format!("{pkt:?}")),
                        common::Recv::Quiet => {
                            history.push(format!(
                                "{} attempt {attempts}: connected (session_present={session_present}), \
                                 published pkid {pkid}, then SILENCE for 15s — no PubAck{}",
                                stamp(t0),
                                if others.is_empty() {
                                    String::new()
                                } else {
                                    format!(" (other packets: {})", others.join(", "))
                                }
                            ));
                            break;
                        }
                        common::Recv::Closed => {
                            history.push(format!(
                                "{} attempt {attempts}: connected, published pkid {pkid}, broker \
                                 CLOSED the connection {:.1}s after publish{}",
                                stamp(t0),
                                t0.elapsed().as_secs_f32(),
                                if others.is_empty() {
                                    String::new()
                                } else {
                                    format!(" (other packets: {})", others.join(", "))
                                }
                            ));
                            break;
                        }
                    }
                }
            }
        }
        // Cap what a pathological run can accumulate: an instantly-REFUSED port fails
        // attempts in microseconds (a timeout at least paces itself), and an unbounded
        // history would turn the panic below into megabytes. Found by pointing the
        // throwaway verification run at a closed port — the diagnostic itself has to
        // behave under the failure modes it reports.
        if history.len() > 200 {
            let dropped = history.len() - 200;
            history.truncate(200);
            history.push(format!("  … {dropped} further attempts elided"));
        }
        assert!(
            Instant::now() < deadline,
            "{what} never acked (#106): {attempts} attempts over {:.1}s to {addr}\n\
             what each attempt saw:\n{}\n\
             the cluster's own view at failure:\n{}\n\
             Read this before rerunning: connect timeouts / a degraded voter set point at a \
             loaded runner or an unready lease group (deadline problem); a connected+published+\
             silent attempt against a healthy voter set is the ack path itself (correctness).",
            started.elapsed().as_secs_f32(),
            history.join("\n"),
            cluster_view(nodes)
        );
        // Pace the retry. A refused connect returns instantly, and hammering a broker
        // mid-decommission with a reconnect storm would distort the very system whose
        // behaviour is being measured.
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Each node's own answer to "are you ready to ack?": SWIM membership size, the lease
/// group's voter count, and the placement's voter set — the facts that decide whether a
/// durable append can reach quorum.
fn cluster_view(nodes: &[&StressNode]) -> String {
    nodes
        .iter()
        .map(|n| {
            let p = n.placement.read().unwrap();
            format!(
                "  {}: members={} plane_voters={} placement_voters={:?}",
                n.node_id.0,
                p.member_count(),
                n.plane
                    .as_ref()
                    .map_or_else(|| "gone".to_string(), |pl| pl.voter_count().to_string()),
                p.voter_ids()
                    .iter()
                    .map(|v| v.0.clone())
                    .collect::<Vec<_>>()
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Publish an acked RETAINED value to `topic` on `addr`.
async fn publish_retained_until_acked(
    nodes: &[&StressNode],
    addr: SocketAddr,
    pub_id: &str,
    topic: &str,
    payload: &[u8],
) {
    publish_qos1_until_acked(nodes, addr, pub_id, topic, payload, true, 9, "retained set").await;
}

/// Resume `sub_id` on its placement owner among `survivors` (present = true)
/// and assert every payload in `owed` replays.
async fn resume_and_verify(survivors: &[&StressNode], sub_id: &str, owed: &[&[u8]]) {
    let deadline = Instant::now() + Duration::from_secs(90);
    let (mut sub, present) = loop {
        let owner = survivors[0].placement.read().unwrap().owner(sub_id);
        let addr = survivors
            .iter()
            .find(|n| n.node_id == owner)
            .map(|n| n.client_addr);
        if let Some(addr) = addr {
            if let Some(ok) =
                common::Client::connect_v311_within(addr, sub_id, false, Duration::from_secs(10))
                    .await
            {
                break ok;
            }
        }
        assert!(
            Instant::now() < deadline,
            "subscriber could not resume on the survivors"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    assert!(
        present,
        "recovery honesty: the durable session must survive"
    );
    let mut got: BTreeSet<Vec<u8>> = BTreeSet::new();
    let drain_deadline = Instant::now() + Duration::from_secs(20);
    while got.len() < owed.len() && Instant::now() < drain_deadline {
        match sub.recv_bounded(Duration::from_secs(2)).await {
            common::Recv::Packet(Packet::Publish(p)) => {
                if let Some(pkid) = p.pkid {
                    sub.send(&Packet::PubAck(pkid.into())).await;
                }
                got.insert(p.payload.to_vec());
            }
            common::Recv::Packet(_) | common::Recv::Quiet => {}
            common::Recv::Closed => break,
        }
    }
    for payload in owed {
        assert!(
            got.contains(*payload),
            "acked payload {:?} lost across the resize (ADR 0043 P4)",
            String::from_utf8_lossy(payload)
        );
    }
}

/// Poll until the retained `topic` on `addr` serves `expected`.
async fn verify_retained(addr: SocketAddr, probe_id: &str, topic: &str, expected: &[u8]) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let seen = retained_seen(addr, probe_id, topic).await;
        if seen.as_deref() == Some(expected) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "acked retained value not served after the resize (got {seen:?})"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Drain-then-kill one node (the decommission motion, as SIGUSR1 drives it):
/// the drain must converge and report complete before the node dies.
async fn decommission_node(node: &mut StressNode) {
    let drain = node
        .plane
        .as_ref()
        .expect("plane alive")
        .decommission_drain(node.node_id.clone());
    let status = drain.status();
    tokio::time::timeout(Duration::from_mins(2), drain.run())
        .await
        .expect("the drain must converge on a healthy cluster");
    assert!(status.complete.load(std::sync::atomic::Ordering::Acquire));
    node.kill().await;
}

/// Wait until every node in `nodes` agrees the membership is exactly `n`.
async fn wait_members(nodes: &[&StressNode], n: usize) {
    assert!(
        wait_until(Duration::from_mins(1), || {
            nodes
                .iter()
                .all(|node| node.placement.read().unwrap().member_count() == n)
        })
        .await,
        "membership never converged to {n}"
    );
}

/// ADR 0043 P4 — the 3→5 zone-spread grow, then losing BOTH added-to zones'
/// originals at once: a 3-node cluster (one node per zone) accumulates acked
/// facts, grows to five (the joiners land in existing zones, advertised over
/// the live gossip-label plumbing of ADR 0016 T5), the P1 catch-up brings every
/// member of every key's new replica set to the caught-up watermark — and then
/// TWO of the three originals die simultaneously. Every acked fact must
/// survive on {original, joiner, joiner}.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn growing_three_to_five_zone_spread_survives_losing_two_originals() {
    stress_tracing();
    let disk = tempfile::tempdir().expect("tempdir");
    let dir = |n: &str| {
        let d = disk.path().join(n);
        std::fs::create_dir_all(&d).expect("node dir");
        d
    };
    let mut a = start_stress_node_in_zone("z5-a", vec![], &dir("a"), Some("zone-1")).await;
    let mut b =
        start_stress_node_in_zone("z5-b", vec![a.swim_addr.clone()], &dir("b"), Some("zone-2"))
            .await;
    let c = start_stress_node_in_zone("z5-c", vec![a.swim_addr.clone()], &dir("c"), Some("zone-3"))
        .await;
    wait_cluster_ready(&[&a, &b, &c]).await;

    let sub_id = "z5-sub";
    establish_offline_subscriber(&[&a, &b, &c], sub_id, "z5/t").await;
    for (i, payload) in [b"z5-m1".as_slice(), b"z5-m2", b"z5-m3"].iter().enumerate() {
        publish_until_acked(
            &[&a, &b, &c],
            [&a, &b, &c][i % 3].client_addr,
            &format!("z5-pub-{i}"),
            "z5/t",
            payload,
        )
        .await;
    }
    publish_retained_until_acked(
        &[&a, &b, &c],
        b.client_addr,
        "z5-rpub",
        "z5/r",
        b"z5-retained",
    )
    .await;

    // Grow 3→5 into the existing zones.
    let d4 =
        start_stress_node_in_zone("z5-d", vec![a.swim_addr.clone()], &dir("d"), Some("zone-1"))
            .await;
    let e5 =
        start_stress_node_in_zone("z5-e", vec![a.swim_addr.clone()], &dir("e"), Some("zone-2"))
            .await;
    wait_cluster_ready(&[&a, &b, &c, &d4, &e5]).await;

    // The P1 promise, at 5 nodes: every member of each fact key's (new) replica
    // set holds a caught-up copy before we take losses.
    {
        let all = [&a, &b, &c, &d4, &e5];
        let keys = [
            format!("q/{sub_id}"),
            format!("m/{sub_id}"),
            "r/z5/r".to_string(),
        ];
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            let caught_up = keys.iter().all(|key| {
                let set = a
                    .placement
                    .read()
                    .unwrap()
                    .group_replica_set(mqtt_cluster::placement::group_of_key(key));
                set.iter().all(|member| {
                    all.iter()
                        .find(|n| n.node_id == *member)
                        .is_some_and(|n| n.plane.as_ref().is_some_and(|p| p.replica_caught_up(key)))
                })
            });
            if caught_up {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the grown replica sets never caught up (ADR 0043 P1 at 3→5)"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    // Two originals die AT ONCE (5 voters → 3 alive: still a quorum).
    a.kill().await;
    b.kill().await;

    resume_and_verify(
        &[&c, &d4, &e5],
        sub_id,
        &[b"z5-m1".as_slice(), b"z5-m2", b"z5-m3"],
    )
    .await;
    verify_retained(c.client_addr, "z5-probe", "z5/r", b"z5-retained").await;
}

/// ADR 0043 P4 — the 5→3 cost-reduction exercise: two sequential
/// decommissions (drain → leave, waiting out each membership step), with the
/// acked facts established while all five served. Everything survives on the
/// remaining three.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn cost_reduction_five_to_three_via_two_decommissions() {
    stress_tracing();
    let disk = tempfile::tempdir().expect("tempdir");
    let dir = |n: &str| {
        let d = disk.path().join(n);
        std::fs::create_dir_all(&d).expect("node dir");
        d
    };
    let a = start_stress_node("c53-a", vec![], &dir("a")).await;
    let b = start_stress_node("c53-b", vec![a.swim_addr.clone()], &dir("b")).await;
    let c = start_stress_node("c53-c", vec![a.swim_addr.clone()], &dir("c")).await;
    let mut d4 = start_stress_node("c53-d", vec![a.swim_addr.clone()], &dir("d")).await;
    let mut e5 = start_stress_node("c53-e", vec![a.swim_addr.clone()], &dir("e")).await;
    wait_cluster_ready(&[&a, &b, &c, &d4, &e5]).await;

    let sub_id = "c53-sub";
    establish_offline_subscriber(&[&a, &b, &c, &d4, &e5], sub_id, "c53/t").await;
    for (i, payload) in [b"c53-m1".as_slice(), b"c53-m2", b"c53-m3"]
        .iter()
        .enumerate()
    {
        publish_until_acked(
            &[&a, &b, &c, &d4, &e5],
            [&a, &b, &c, &d4, &e5][i % 5].client_addr,
            &format!("c53-pub-{i}"),
            "c53/t",
            payload,
        )
        .await;
    }
    publish_retained_until_acked(
        &[&a, &b, &c, &d4, &e5],
        e5.client_addr,
        "c53-rpub",
        "c53/r",
        b"c53-retained",
    )
    .await;

    // Decommission e5, wait for its eviction to settle, then decommission d4.
    decommission_node(&mut e5).await;
    wait_members(&[&a, &b, &c, &d4], 4).await;
    decommission_node(&mut d4).await;
    wait_members(&[&a, &b, &c], 3).await;

    resume_and_verify(
        &[&a, &b, &c],
        sub_id,
        &[b"c53-m1".as_slice(), b"c53-m2", b"c53-m3"],
    )
    .await;
    verify_retained(a.client_addr, "c53-probe", "c53/r", b"c53-retained").await;
}

/// ADR 0043 P4 — rolling host replacement: add one node, decommission another
/// (the one owning the durable subscriber), same cluster size before and
/// after. The rolling binary upgrade (ADR 0039) rides exactly this motion —
/// one node at a time, drain before leave.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rolling_replacement_swaps_a_node_without_loss() {
    stress_tracing();
    let disk = tempfile::tempdir().expect("tempdir");
    let dir = |n: &str| {
        let d = disk.path().join(n);
        std::fs::create_dir_all(&d).expect("node dir");
        d
    };
    let mut a = start_stress_node("rr-a", vec![], &dir("a")).await;
    let b = start_stress_node("rr-b", vec![a.swim_addr.clone()], &dir("b")).await;
    let c = start_stress_node("rr-c", vec![a.swim_addr.clone()], &dir("c")).await;
    wait_cluster_ready(&[&a, &b, &c]).await;

    // The subscriber lives on the node being replaced.
    let sub_id = {
        let p = a.placement.read().unwrap();
        (0..100_000)
            .map(|i| format!("rr-sub-{i}"))
            .find(|s| p.owner(s) == a.node_id)
            .expect("some session is owned by the replaced node")
    };
    establish_offline_subscriber(&[&a, &b, &c], &sub_id, "rr/t").await;
    for (i, payload) in [b"rr-m1".as_slice(), b"rr-m2", b"rr-m3"].iter().enumerate() {
        publish_until_acked(
            &[&a, &b, &c],
            [&a, &b, &c][i % 3].client_addr,
            &format!("rr-pub-{i}"),
            "rr/t",
            payload,
        )
        .await;
    }
    publish_retained_until_acked(
        &[&a, &b, &c],
        b.client_addr,
        "rr-rpub",
        "rr/r",
        b"rr-retained",
    )
    .await;

    // The replacement arrives first (grow to 4), then the old host drains out.
    let d = start_stress_node("rr-d", vec![b.swim_addr.clone()], &dir("d")).await;
    wait_cluster_ready(&[&a, &b, &c, &d]).await;
    decommission_node(&mut a).await;
    wait_members(&[&b, &c, &d], 3).await;

    resume_and_verify(
        &[&b, &c, &d],
        &sub_id,
        &[b"rr-m1".as_slice(), b"rr-m2", b"rr-m3"],
    )
    .await;
    verify_retained(b.client_addr, "rr-probe", "rr/r", b"rr-retained").await;
}

/// Issue #238 / 0041-T12, and the DETERMINISTIC guard the seeded sweep cannot be: a
/// publish whose only recipient's session lives on a BROWNED-OUT peer must not be acked.
///
/// This is the geometry the seeded schedule can only reach by luck, and the one the
/// default deployment actually has: durable sessions are quorum-replicated, so for an
/// offline persistent subscriber the session (and the interest that routes to it) usually
/// lives on a node other than the publisher's. Before 0041-T12 the refusal collapsed to
/// `PublishAck { ok: false }` at the origin; before 0041-T11 it was not a refusal at all
/// but an ACK for a message stored nowhere — and THAT is what this test bites on. The
/// refusal has TWO independent layers (`plan_refusal`'s decide-before-commit pass, and
/// `durable_append`'s brownout arm behind it), so the pre-#238 state is the reversion of
/// BOTH: `plan_refusal → None` plus `Appended::Refused → Appended::Dropped`. Under that
/// combined mutation the owner takes the forward without refusing it and this test fails
/// at the no-ack assertion (verified 2026-08-14; the arm-only mutation is absorbed by the
/// plan pass, which is the layering working as intended, not the oracle going soft).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)] // one straight-line two-node scenario; splitting it hides the shape
async fn a_browned_out_session_owner_refuses_the_publisher_rather_than_owing_a_lost_message() {
    stress_tracing();
    let disk = tempfile::tempdir().expect("tempdir");
    let dir = |n: &str| {
        let d = disk.path().join(n);
        std::fs::create_dir_all(&d).expect("node dir");
        d
    };
    let a = start_stress_node("bo-a", vec![], &dir("a")).await;
    let b = start_stress_node("bo-b", vec![a.swim_addr.clone()], &dir("b")).await;
    let c = start_stress_node("bo-c", vec![a.swim_addr.clone()], &dir("c")).await;
    wait_cluster_ready(&[&a, &b, &c]).await;
    let nodes = [&a, &b, &c];

    // A persistent QoS 1 subscriber on its placement owner, then OFFLINE: everything it
    // is owed must ride the disk on that owner.
    let sub_id = "bo-sub";
    let owner_idx = {
        let owner = a.placement.read().unwrap().owner(sub_id);
        nodes
            .iter()
            .position(|n| n.node_id == owner)
            .expect("the owner is one of the three")
    };
    {
        let deadline = Instant::now() + Duration::from_mins(1);
        let (mut sub, present) = loop {
            if let Some(ok) = common::Client::connect_v311_within(
                nodes[owner_idx].client_addr,
                sub_id,
                false,
                Duration::from_secs(10),
            )
            .await
            {
                break ok;
            }
            assert!(Instant::now() < deadline, "subscriber never connected");
            tokio::time::sleep(Duration::from_millis(500)).await;
        };
        assert!(!present, "brand-new session");
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let ack = sub.subscribe(1, "bo/t", QoS::AtLeastOnce).await;
            if ack.return_codes.iter().all(|r| *r != 0x80) {
                break;
            }
            assert!(Instant::now() < deadline, "durable SUBSCRIBE never granted");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        sub.disconnect().await;
    }

    // A publisher on a DIFFERENT, healthy node — so the refusal has to cross the peer bus
    // to be observable at all.
    let publisher_idx = (owner_idx + 1) % 3;
    assert_ne!(publisher_idx, owner_idx);

    // Wait until the publisher's node actually routes to the owner: the offline session's
    // interest is materialized by the owner's inherited-session scan and gossiped from
    // there, and a publish issued before that arrives has nothing to forward.
    let deadline = Instant::now() + Duration::from_mins(1);
    let acked_once = loop {
        assert!(
            Instant::now() < deadline,
            "the offline subscriber's interest never reached the publisher's node"
        );
        if let Some((mut p, _)) = common::Client::connect_v311_within(
            nodes[publisher_idx].client_addr,
            "bo-warm",
            true,
            Duration::from_secs(10),
        )
        .await
        {
            p.publish("bo/t", b"bo-warm", QoS::AtLeastOnce, Some(1), vec![])
                .await;
            if let common::Recv::Packet(Packet::PubAck(k)) =
                p.recv_bounded(Duration::from_secs(12)).await
            {
                if k.pkid == 1 {
                    break true;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    assert!(acked_once, "the healthy-cluster control must be acked");

    // Brown out the OWNER, then publish from the healthy node. The append the offline
    // subscriber is owed is refused there, the verdict travels back, and the v3.1.1
    // publisher must see NO PUBACK and a close.
    nodes[owner_idx]
        .hub_tx
        .send(mqttd::hub::HubCommand::SetBrownout {
            axis: mqttd::hub::BrownoutAxis::Disk,
            on: true,
        })
        .expect("the owner's hub is alive");

    let (mut pubr, _) = common::Client::connect_v311_within(
        nodes[publisher_idx].client_addr,
        "bo-pub",
        true,
        Duration::from_secs(10),
    )
    .await
    .expect("a healthy node accepts a new session");
    pubr.publish("bo/t", b"bo-refused", QoS::AtLeastOnce, Some(1), vec![])
        .await;
    match pubr.recv_bounded(Duration::from_secs(20)).await {
        common::Recv::Closed => {}
        other => panic!(
            "a publish the session owner cannot durably take must NOT be acked \
             (0041-T11/T12): got {other:?}"
        ),
    }

    // Recovery: the same publish is acked again, and the subscriber's resume replays the
    // acked payloads and NOT the refused one.
    nodes[owner_idx]
        .hub_tx
        .send(mqttd::hub::HubCommand::SetBrownout {
            axis: mqttd::hub::BrownoutAxis::Disk,
            on: false,
        })
        .expect("the owner's hub is alive");
    let deadline = Instant::now() + Duration::from_mins(1);
    loop {
        assert!(Instant::now() < deadline, "recovery never restored the ack");
        if let Some((mut p, _)) = common::Client::connect_v311_within(
            nodes[publisher_idx].client_addr,
            "bo-pub2",
            true,
            Duration::from_secs(10),
        )
        .await
        {
            p.publish("bo/t", b"bo-kept", QoS::AtLeastOnce, Some(1), vec![])
                .await;
            if let common::Recv::Packet(Packet::PubAck(k)) =
                p.recv_bounded(Duration::from_secs(12)).await
            {
                if k.pkid == 1 {
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    let deadline = Instant::now() + Duration::from_mins(1);
    let (mut sub, present) = loop {
        if let Some(ok) = common::Client::connect_v311_within(
            nodes[owner_idx].client_addr,
            sub_id,
            false,
            Duration::from_secs(10),
        )
        .await
        {
            break ok;
        }
        assert!(Instant::now() < deadline, "subscriber never resumed");
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    assert!(present, "the durable session must resume");
    let mut got: BTreeSet<Vec<u8>> = BTreeSet::new();
    let drain = Instant::now() + Duration::from_secs(20);
    while got.len() < 2 && Instant::now() < drain {
        match sub.recv_bounded(Duration::from_secs(2)).await {
            common::Recv::Packet(Packet::Publish(p)) => {
                if let Some(pkid) = p.pkid {
                    sub.send(&Packet::PubAck(pkid.into())).await;
                }
                got.insert(p.payload.to_vec());
            }
            common::Recv::Packet(_) | common::Recv::Quiet => {}
            common::Recv::Closed => break,
        }
    }
    for payload in [b"bo-warm".as_slice(), b"bo-kept"] {
        assert!(
            got.contains(payload),
            "every ACKED payload is owed: {:?} was lost",
            String::from_utf8_lossy(payload)
        );
    }
    assert!(
        !got.contains(b"bo-refused".as_slice()),
        "a REFUSED publish was never stored, so it must not replay — an ack was \
         correctly not given for it"
    );
}

/// Issue #238 (C1) / 0041-T12 — THE HEADLINE CROSS-NODE CLAIM, end to end on a real mesh:
/// a **v5** publisher on a healthy node is told `0x97` when the node owning the session
/// refuses the append, and its connection SURVIVES.
///
/// This is the default deployment, not an edge case: durable sessions are quorum-replicated,
/// so for an offline persistent subscriber the session — and the interest routing to it —
/// usually lives on a node other than the publisher's. Before 0041-T12 the peer's refusal
/// collapsed to `PublishAck { ok: false }`, `drop_pending` withheld the ack, and the v5
/// publisher got the *v3.1.1* answer: a close with no PUBACK. So the reason code AND the
/// still-open connection are both load-bearing here — the sibling deterministic test above
/// covers the v3.1.1 close, and this one covers the claim the docs actually make for v5.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)] // one straight-line three-node scenario; splitting it hides the shape
async fn a_v5_publisher_on_a_healthy_node_is_told_0x97_when_the_session_owning_peer_refuses() {
    let disk = tempfile::tempdir().expect("tempdir");
    let dir = |n: &str| {
        let d = disk.path().join(n);
        std::fs::create_dir_all(&d).expect("node dir");
        d
    };
    let a = start_stress_node("v5bo-a", vec![], &dir("a")).await;
    let b = start_stress_node("v5bo-b", vec![a.swim_addr.clone()], &dir("b")).await;
    let c = start_stress_node("v5bo-c", vec![a.swim_addr.clone()], &dir("c")).await;
    wait_cluster_ready(&[&a, &b, &c]).await;
    let nodes = [&a, &b, &c];

    // An OFFLINE persistent QoS 1 subscriber: the only thing owed the message, and it is
    // owed durably on its owner — the node whose refusal has to cross the bus.
    let sub_id = "v5bo-sub";
    let owner_idx = {
        let owner = a.placement.read().unwrap().owner(sub_id);
        nodes
            .iter()
            .position(|n| n.node_id == owner)
            .expect("the owner is one of the three")
    };
    {
        let deadline = Instant::now() + Duration::from_mins(1);
        let (mut sub, _) = loop {
            if let Some(ok) = common::Client::connect_v311_within(
                nodes[owner_idx].client_addr,
                sub_id,
                false,
                Duration::from_secs(10),
            )
            .await
            {
                break ok;
            }
            assert!(Instant::now() < deadline, "subscriber never connected");
            tokio::time::sleep(Duration::from_millis(500)).await;
        };
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let ack = sub.subscribe(1, "v5bo/t", QoS::AtLeastOnce).await;
            if ack.return_codes.iter().all(|r| *r != 0x80) {
                break;
            }
            assert!(Instant::now() < deadline, "durable SUBSCRIBE never granted");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        sub.disconnect().await;
    }

    let publisher_idx = (owner_idx + 1) % 3;
    assert_ne!(publisher_idx, owner_idx);

    // THE ANTI-OVER-REFUSAL CONTROL, and the routing warm-up in one: while the owner is
    // healthy the very same v5 publish must be acked with reason 0. It also proves the
    // publisher's node has learned the offline session's interest — a publish issued
    // before that has nothing to forward and would pass for the wrong reason.
    let deadline = Instant::now() + Duration::from_mins(1);
    loop {
        assert!(
            Instant::now() < deadline,
            "the offline subscriber's interest never reached the publisher's node"
        );
        let (mut p, ack) =
            common::Client::connect_v5(nodes[publisher_idx].client_addr, "v5bo-warm", true, vec![])
                .await;
        if ack.code == 0 {
            p.publish("v5bo/t", b"v5bo-warm", QoS::AtLeastOnce, Some(1), vec![])
                .await;
            if let common::Recv::Packet(Packet::PubAck(k)) =
                p.recv_bounded(Duration::from_secs(12)).await
            {
                assert_eq!(
                    k.reason, 0,
                    "a healthy cluster must ACK, or the refusal below proves nothing"
                );
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    // Brown out the OWNER only. The publisher's own node stays healthy, so its CONNECT
    // and its session are unaffected — the refusal can only come from the peer.
    nodes[owner_idx]
        .hub_tx
        .send(mqttd::hub::HubCommand::SetBrownout {
            axis: mqttd::hub::BrownoutAxis::Disk,
            on: true,
        })
        .expect("the owner's hub is alive");

    let (mut pubr, ack) =
        common::Client::connect_v5(nodes[publisher_idx].client_addr, "v5bo-pub", true, vec![])
            .await;
    assert_eq!(ack.code, 0, "a healthy node accepts the v5 publisher");
    pubr.publish("v5bo/t", b"v5bo-refused", QoS::AtLeastOnce, Some(1), vec![])
        .await;
    match pubr.recv_bounded(Duration::from_secs(20)).await {
        common::Recv::Packet(Packet::PubAck(k)) => {
            assert_eq!(k.pkid, 1);
            assert_eq!(
                k.reason, 0x97,
                "the peer's refusal must reach a v5 publisher AS a refusal (0x97), not as \
                 the withheld-ack close that predated 0041-T12"
            );
        }
        other => panic!("expected PUBACK 0x97 from across the peer bus, got {other:?}"),
    }
    // The session survives: a refusal is a per-publish delivery error, and the v5 publisher
    // can act on it — which is the whole reason for carrying the code instead of hanging up.
    pubr.publish("v5bo/t", b"v5bo-again", QoS::AtLeastOnce, Some(2), vec![])
        .await;
    match pubr.recv_bounded(Duration::from_secs(20)).await {
        common::Recv::Packet(Packet::PubAck(k)) => assert_eq!(
            k.reason, 0x97,
            "still refused, and still on the same open connection"
        ),
        other => panic!("the v5 publisher's connection must stay OPEN, got {other:?}"),
    }

    // Nothing refused was stored: the subscriber's resume replays the acked payload only.
    nodes[owner_idx]
        .hub_tx
        .send(mqttd::hub::HubCommand::SetBrownout {
            axis: mqttd::hub::BrownoutAxis::Disk,
            on: false,
        })
        .expect("the owner's hub is alive");
    let deadline = Instant::now() + Duration::from_mins(1);
    let (mut sub, present) = loop {
        if let Some(ok) = common::Client::connect_v311_within(
            nodes[owner_idx].client_addr,
            sub_id,
            false,
            Duration::from_secs(10),
        )
        .await
        {
            break ok;
        }
        assert!(Instant::now() < deadline, "subscriber never resumed");
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    assert!(present, "the durable session must resume");
    let mut got: BTreeSet<Vec<u8>> = BTreeSet::new();
    let drain = Instant::now() + Duration::from_secs(15);
    while Instant::now() < drain {
        match sub.recv_bounded(Duration::from_secs(2)).await {
            common::Recv::Packet(Packet::Publish(p)) => {
                if let Some(pkid) = p.pkid {
                    sub.send(&Packet::PubAck(pkid.into())).await;
                }
                got.insert(p.payload.to_vec());
            }
            common::Recv::Packet(_) | common::Recv::Quiet => {}
            common::Recv::Closed => break,
        }
    }
    assert!(
        got.contains(b"v5bo-warm".as_slice()),
        "the ACKED payload is owed and must replay"
    );
    for refused in [b"v5bo-refused".as_slice(), b"v5bo-again"] {
        assert!(
            !got.contains(refused),
            "a payload answered 0x97 was stored NOWHERE, so it must not replay: {:?}",
            String::from_utf8_lossy(refused)
        );
    }
}

/// Issue #238 (R2) / 0041-T12 — a cross-node SHARED subscriber must never be bypassed by
/// an ack: the message must not be simultaneously acknowledged and delivered to nobody.
///
/// This is the regression the change itself introduced and the one the old code did not
/// have. `deliver_to_client` now returns `Refused` BEFORE `send_to_client`, so a
/// browned-out member's node stores nothing AND sends nothing; while `SharedDeliver` was
/// one-way and unacked, the origin acked regardless and nothing ever retried. Two
/// scenarios, because the fix has two halves: the group is answerable (so a lone refusing
/// member refuses the publisher) and it RE-SELECTS (so a healthy member takes the message
/// instead of the publish failing cluster-wide).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)] // one straight-line two-scenario scenario; splitting it hides the shape
async fn a_cross_node_shared_subscriber_is_never_bypassed_by_an_ack() {
    let disk = tempfile::tempdir().expect("tempdir");
    let dir = |n: &str| {
        let d = disk.path().join(n);
        std::fs::create_dir_all(&d).expect("node dir");
        d
    };
    let a = start_stress_node("sh-a", vec![], &dir("a")).await;
    let b = start_stress_node("sh-b", vec![a.swim_addr.clone()], &dir("b")).await;
    let c = start_stress_node("sh-c", vec![a.swim_addr.clone()], &dir("c")).await;
    wait_cluster_ready(&[&a, &b, &c]).await;
    let nodes = [&a, &b, &c];

    // A persistent session is served on its PLACEMENT OWNER (ADR 0005), so the member ids
    // are chosen to land on the nodes this test needs them on rather than assumed: one
    // member whose owner will be browned out, and one on a different, healthy node.
    let owner_of = |id: &str| -> usize {
        let owner = a.placement.read().unwrap().owner(id);
        nodes
            .iter()
            .position(|n| n.node_id == owner)
            .expect("the owner is one of the three")
    };
    let (refusing_id, refusing_idx, healthy_id, healthy_idx) = {
        let mut found = None;
        for i in 0..64 {
            let first = format!("sh-mem-{i}");
            let fi = owner_of(&first);
            for j in 0..64 {
                let second = format!("sh-mem-{}", 64 + j);
                let si = owner_of(&second);
                if si != fi {
                    found = Some((first.clone(), fi, second, si));
                    break;
                }
            }
            if found.is_some() {
                break;
            }
        }
        found.expect("two client ids owned by different nodes")
    };
    assert_ne!(refusing_idx, healthy_idx);

    // The group's first member: ONLINE and PERSISTENT (a shared subscriber is a persistent
    // subscriber, #164) on the node about to be browned out.
    let deadline = Instant::now() + Duration::from_mins(1);
    let started = Instant::now();
    let mut attempts = Vec::new();
    let (mut member_b, _) = loop {
        match common::Client::connect_v311_explained(
            nodes[refusing_idx].client_addr,
            &refusing_id,
            false,
            Duration::from_secs(10),
        )
        .await
        {
            Ok(ok) => break ok,
            Err(why) => attempts.push(format!("{:.1}s: {why}", started.elapsed().as_secs_f64())),
        }
        assert!(
            Instant::now() < deadline,
            "member {refusing_id} never connected to its owner {}; attempts: {attempts:#?}",
            nodes[refusing_idx].node_id.0
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let ack = member_b
            .subscribe(1, "$share/g/sh/t", QoS::AtLeastOnce)
            .await;
        if ack.return_codes.iter().all(|r| *r != 0x80) {
            break;
        }
        assert!(Instant::now() < deadline, "shared SUBSCRIBE never granted");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    // The publisher always lands on a HEALTHY node, so every refusal below has to cross the
    // peer bus from the member's own node to be observable at all.
    let publisher_idx = healthy_idx;

    // Warm-up + control: the group member on the to-be-browned-out node receives, and the
    // publisher is acked. This establishes that the origin routes the shared group there.
    let deadline = Instant::now() + Duration::from_mins(1);
    loop {
        assert!(
            Instant::now() < deadline,
            "the shared group's interest never reached the publisher's node"
        );
        let (mut p, ack) =
            common::Client::connect_v5(nodes[publisher_idx].client_addr, "sh-warm", true, vec![])
                .await;
        if ack.code == 0 {
            p.publish("sh/t", b"sh-warm", QoS::AtLeastOnce, Some(1), vec![])
                .await;
            if let common::Recv::Packet(Packet::PubAck(k)) =
                p.recv_bounded(Duration::from_secs(12)).await
            {
                assert_eq!(k.reason, 0, "the healthy control must be acked");
                // And the member on the other node actually got it.
                let mut delivered = false;
                let drain = Instant::now() + Duration::from_secs(10);
                while Instant::now() < drain {
                    match member_b.recv_bounded(Duration::from_secs(2)).await {
                        common::Recv::Packet(Packet::Publish(pb)) => {
                            if let Some(pkid) = pb.pkid {
                                member_b.send(&Packet::PubAck(pkid.into())).await;
                            }
                            if pb.payload.as_ref() == b"sh-warm" {
                                delivered = true;
                                break;
                            }
                        }
                        common::Recv::Packet(_) | common::Recv::Quiet => {}
                        common::Recv::Closed => panic!("the member's connection died"),
                    }
                }
                if delivered {
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    // SCENARIO 1 — the group's ONLY member is on a browned-out node. The message must not
    // be both acked and delivered nowhere.
    nodes[refusing_idx]
        .hub_tx
        .send(mqttd::hub::HubCommand::SetBrownout {
            axis: mqttd::hub::BrownoutAxis::Disk,
            on: true,
        })
        .expect("the member's hub is alive");

    let (mut pubr, ack) =
        common::Client::connect_v5(nodes[publisher_idx].client_addr, "sh-pub", true, vec![]).await;
    assert_eq!(
        ack.code, 0,
        "the publisher's node is healthy and accepts it"
    );
    pubr.publish("sh/t", b"sh-refused", QoS::AtLeastOnce, Some(1), vec![])
        .await;
    let answer = pubr.recv_bounded(Duration::from_secs(20)).await;
    let acked = match answer {
        common::Recv::Packet(Packet::PubAck(ref k)) if k.reason == 0 => true,
        common::Recv::Packet(Packet::PubAck(ref k)) => {
            assert_eq!(
                k.reason, 0x97,
                "a shared group that could not take the message must refuse the publisher"
            );
            false
        }
        ref other => panic!("expected a PUBACK from the healthy origin, got {other:?}"),
    };
    // The member is ONLINE, so if the broker took responsibility it had to deliver.
    let mut member_saw_it = false;
    let drain = Instant::now() + Duration::from_secs(6);
    while Instant::now() < drain {
        match member_b.recv_bounded(Duration::from_secs(2)).await {
            common::Recv::Packet(Packet::Publish(pb)) => {
                if let Some(pkid) = pb.pkid {
                    member_b.send(&Packet::PubAck(pkid.into())).await;
                }
                if pb.payload.as_ref() == b"sh-refused" {
                    member_saw_it = true;
                    break;
                }
            }
            common::Recv::Packet(_) | common::Recv::Quiet => {}
            common::Recv::Closed => break,
        }
    }
    // THE INVARIANT — `acked` IMPLIES `member_saw_it`. Acked-and-delivered-to-nobody is
    // the #238 defect itself: either the broker refused (and owes nothing), or it acked
    // and the online member has the message. There is no third honest outcome.
    assert!(
        !acked || member_saw_it,
        "the publisher was ACKED for a shared message that reached NOBODY and that \
         nothing will retry — issue #238's exact defect, on the shared path"
    );
    assert!(
        !acked && !member_saw_it,
        "with its only member on a browned-out node the group cannot take the message: \
         expected a 0x97 refusal and no delivery"
    );

    // SCENARIO 2 — a second member on a HEALTHY node. Now the browned-out member's refusal
    // must cause RE-SELECTION inside the group, not a cluster-wide publish failure: that is
    // what a shared group is for.
    let mut member_a = common::Client::connect_v311_within(
        nodes[healthy_idx].client_addr,
        &healthy_id,
        false,
        Duration::from_secs(10),
    )
    .await
    .expect("the healthy node accepts the second member")
    .0;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let ack = member_a
            .subscribe(1, "$share/g/sh/t", QoS::AtLeastOnce)
            .await;
        if ack.return_codes.iter().all(|r| *r != 0x80) {
            break;
        }
        assert!(Instant::now() < deadline, "shared SUBSCRIBE never granted");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    // Publish repeatedly: round-robin may pick the healthy member first, and either way the
    // outcome must be "acked AND some member has it" — never acked with nobody holding it.
    for n in 0..4u16 {
        let payload = format!("sh-resel-{n}").into_bytes();
        pubr.publish("sh/t", &payload, QoS::AtLeastOnce, Some(10 + n), vec![])
            .await;
        let reason = match pubr.recv_bounded(Duration::from_secs(20)).await {
            common::Recv::Packet(Packet::PubAck(k)) => k.reason,
            other => panic!("expected a PUBACK, got {other:?}"),
        };
        assert_eq!(
            reason, 0,
            "with a healthy member available the group must RE-SELECT onto it and ack, \
             not refuse the publisher because one member's node is browned out"
        );
        // The ack means somebody durably took it; the healthy member is the only one that
        // can have, so it must arrive there.
        let mut seen = false;
        let drain = Instant::now() + Duration::from_secs(10);
        while Instant::now() < drain {
            match member_a.recv_bounded(Duration::from_secs(2)).await {
                common::Recv::Packet(Packet::Publish(pb)) => {
                    if let Some(pkid) = pb.pkid {
                        member_a.send(&Packet::PubAck(pkid.into())).await;
                    }
                    if pb.payload.as_ref() == payload.as_slice() {
                        seen = true;
                        break;
                    }
                }
                common::Recv::Packet(_) | common::Recv::Quiet => {}
                common::Recv::Closed => panic!("the healthy member's connection died"),
            }
        }
        assert!(
            seen,
            "the publisher was acked for {:?}, so a member must hold it — the re-selected \
             healthy member is the only candidate that could have",
            String::from_utf8_lossy(&payload)
        );
    }
}

/// Every node's committed replication record reads `replicas` with no change
/// open, and every placement has adopted it (ADR 0080 §4).
async fn wait_factor(nodes: &[&StressNode], replicas: u8, within: Duration) -> bool {
    let deadline = Instant::now() + within;
    loop {
        let settled = nodes.iter().all(|n| {
            let record = n
                .plane
                .as_ref()
                .map(|p| p.replica_change().record())
                .unwrap_or_default();
            record.replicas == Some(replicas)
                && record.change.is_none()
                && n.placement.read().unwrap().desired_replicas() == usize::from(replicas)
        });
        if settled {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// ADR 0080 §4, end to end on three nodes: the replication factor moves 2 → 3
/// and back 3 → 2 on the running cluster, proposed as a reload proposes it, with
/// `QoS` 1 publishes acked before, during and after each change. No acked message
/// is lost, and after the shrink commits each node drops the copies it no longer
/// holds for.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[allow(clippy::too_many_lines)] // one scenario, start to verify; its phases share the ledger
async fn the_replication_factor_changes_live_both_ways_without_losing_an_acked_message() {
    stress_tracing();
    let disk = tempfile::tempdir().expect("tempdir");
    let dir = |n: &str| {
        let d = disk.path().join(n);
        std::fs::create_dir_all(&d).expect("node dir");
        d
    };
    let a = start_stress_node_at("rf-a", vec![], &dir("a"), 2).await;
    let b = start_stress_node_at("rf-b", vec![a.swim_addr.clone()], &dir("b"), 2).await;
    let c = start_stress_node_at("rf-c", vec![a.swim_addr.clone()], &dir("c"), 2).await;
    let nodes = [&a, &b, &c];
    // 120 s: CI runs every cluster test of this binary at once on a few vCPUs.
    assert!(
        wait_factor(&nodes, 2, Duration::from_mins(2)).await,
        "the cluster never founded at 2"
    );
    wait_members(&nodes, 3).await;

    // Offline durable subscribers spread over many groups, so both changes
    // have queues to verify, re-commit and collect.
    let subs: Vec<String> = (0..8).map(|i| format!("rf-sub-{i}")).collect();
    for sub in &subs {
        establish_offline_subscriber(&nodes, sub, "rf/t").await;
    }
    let mut owed: Vec<Vec<u8>> = Vec::new();
    let mut publish = |n: usize| {
        let payload = format!("rf-m{n}").into_bytes();
        owed.push(payload.clone());
        (nodes[n % 3].client_addr, payload)
    };
    let mut published = 0;

    for (from, to) in [(2u8, 3u8), (3, 2)] {
        for _ in 0..3 {
            let (addr, payload) = publish(published);
            publish_until_acked(
                &nodes,
                addr,
                &format!("rf-pub-{published}"),
                "rf/t",
                &payload,
            )
            .await;
            published += 1;
        }
        // A reload of durable.replicas on every node, as a config-map roll does.
        for n in &nodes {
            n.plane.as_ref().unwrap().replica_change().propose(to);
        }
        // Keep publishing while the change runs.
        let deadline = Instant::now() + Duration::from_mins(2);
        loop {
            let (addr, payload) = publish(published);
            publish_until_acked(
                &nodes,
                addr,
                &format!("rf-pub-{published}"),
                "rf/t",
                &payload,
            )
            .await;
            published += 1;
            if wait_factor(&nodes, to, Duration::from_millis(500)).await {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the change {from} -> {to} never committed: {}",
                a.plane
                    .as_ref()
                    .unwrap()
                    .replica_change()
                    .statusz_fragment()
            );
        }
        let (addr, payload) = publish(published);
        publish_until_acked(
            &nodes,
            addr,
            &format!("rf-pub-{published}"),
            "rf/t",
            &payload,
        )
        .await;
        published += 1;
    }

    // Collection: every node lets go of the groups the shrink took it out of.
    let deadline = Instant::now() + Duration::from_mins(1);
    loop {
        let left: usize = nodes
            .iter()
            .map(|n| n.plane.as_ref().unwrap().copies_outside_custody().len())
            .sum();
        if left == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{left} copies outside custody were never collected"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    let owed: Vec<&[u8]> = owed.iter().map(Vec::as_slice).collect();
    for sub in &subs {
        resume_and_verify(&nodes, sub, &owed).await;
    }
}

/// Broker tracing for a stress test. `MQTTD_STRESS_LOG=1` wires `RUST_LOG` through as a
/// debug aid. Without it only the lease-Raft contradiction report (#754) prints, so a
/// CI failure that hits it carries the evidence instead of a bare openraft panic.
fn stress_tracing() {
    let filter = if std::env::var("MQTTD_STRESS_LOG").is_ok() {
        tracing_subscriber::EnvFilter::from_default_env()
    } else {
        tracing_subscriber::EnvFilter::new("mqtt_cluster::raft_mesh=error")
    };
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_test_writer()
        .try_init();
}

/// Bring-up gate shared by the resize/restart tests: full membership + full
/// voters across every given node.
async fn wait_cluster_ready(nodes: &[&StressNode]) {
    let expected = nodes.len();
    // ADR 0080: every node follows the factor the harness founded, so a run with
    // MQTTD_REPLICAS=2 proves it ran at 2 instead of assuming it.
    let replicas = usize::from(common::expected_replicas());
    let deadline = Instant::now() + Duration::from_mins(1);
    loop {
        let members = nodes.iter().all(|n| {
            let p = n.placement.read().unwrap();
            p.member_count() == expected && p.desired_replicas() == replicas
        });
        let voters = nodes.iter().all(|n| {
            n.plane
                .as_ref()
                .is_some_and(|p| p.voter_count() == expected)
        });
        if members && voters {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "cluster never became ready ({expected} members, {replicas} replicas, all voting)"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// The T3 stress sweep: every seed composes its own fault schedule + workload;
/// the T1 catalog (as MQTT-observable facts) is the post-quiesce oracle.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn seeded_fault_schedules_hold_the_catalog_post_quiesce() {
    stress_tracing();
    for seed in seeds() {
        run_schedule(seed).await;
        eprintln!("cluster_stress: seed {seed} held the catalog");
    }
}

/// Readiness for a cluster ABOVE the voter cap (ADR 0021).
///
/// [`wait_cluster_ready`] waits for `voter_count() == nodes.len()`, which can
/// never hold past the cap — 5 here — so it hangs on any fleet larger than that.
/// Membership must still reach every node; the voter set is expected to stop
/// growing, which is the whole point of ADR 0021 and of ADR 0073's claim that
/// ownership spreads wider than the quorum.
async fn wait_fleet_ready(nodes: &[&StressNode], voter_cap: usize) {
    let expected = nodes.len();
    let want_voters = expected.min(voter_cap);
    let deadline = Instant::now() + Duration::from_mins(2);
    loop {
        let members = nodes
            .iter()
            .all(|n| n.placement.read().unwrap().member_count() == expected);
        let voters = nodes.iter().all(|n| {
            n.plane
                .as_ref()
                .is_some_and(|p| p.voter_count() == want_voters)
        });
        if members && voters {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "fleet of {expected} never converged: {}",
            cluster_view(nodes)
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// ADR 0073 T4.1 (issue #565) — the fleet-size migration soak, in-tree.
///
/// Grow 3 → 6 → 9 and shrink back to 6, publishing acked facts at every size,
/// then require every one of them to survive. This is the CHEAP place to find
/// the #390 class of grow/shrink defect: that one was caught by a soak like this
/// (deterministically red under full-suite load) rather than by a paid run, and
/// the T4 staging exists so the next one costs CI minutes instead of cluster
/// money.
///
/// What it covers that the 1→3 tests do not:
///
/// - **Ownership beyond the voter cap.** At 6 and 9 nodes the voter set stays at
///   5 (ADR 0021) while ownership spreads over every member (ADR 0073). Sessions
///   therefore land on owners that are NOT voters, and their acked history has to
///   migrate to them.
/// - **Repeated migration.** Each session's owner is recomputed at 3, 6, 9 and 6
///   again, so a payload acked at size 3 may move three times before it is read.
///   A single grow cannot show a hand-off that only fails the second time.
/// - **A graceful shrink under load**, with the drain required to converge.
///
/// The invariant is the one every paid run will be judged on: ZERO ACKED LOSS.
/// An ack is a cluster-wide promise, and resizing does not get to break it.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_fleet_scale_grow_and_shrink_soak_loses_no_acked_fact() {
    const VOTER_CAP: usize = 5;
    const SUBS: usize = 8;

    stress_tracing();

    let disk = tempfile::tempdir().expect("tempdir");
    let dir = |n: &str| {
        let d = disk.path().join(n);
        std::fs::create_dir_all(&d).expect("node dir");
        d
    };

    // --- size 3 ---
    let mut nodes = vec![start_stress_node("fs-0", vec![], &dir("fs-0")).await];
    let seed_addr = nodes[0].swim_addr.clone();
    for i in 1..3 {
        let id = format!("fs-{i}");
        nodes.push(start_stress_node(&id, vec![seed_addr.clone()], &dir(&id)).await);
    }
    let refs: Vec<&StressNode> = nodes.iter().collect();
    wait_fleet_ready(&refs, VOTER_CAP).await;

    // Durable subscribers, offline: their sessions are the things that must
    // migrate as the ring is recomputed under them.
    let subs: Vec<(String, String)> = (0..SUBS)
        .map(|i| (format!("fs-sub-{i}"), format!("fs/topic/{i}")))
        .collect();
    for (id, topic) in &subs {
        establish_offline_subscriber(&refs, id, topic).await;
    }

    // Every acked payload, per subscriber — the ledger the final assertion reads.
    let mut owed: Vec<Vec<Vec<u8>>> = vec![Vec::new(); SUBS];
    // Each session's owner at each size, so the test can prove it actually
    // exercised migration rather than passing because nothing moved.
    let mut owner_history: Vec<Vec<NodeId>> = vec![Vec::new(); SUBS];

    // --- publish at 3, grow to 6, publish, grow to 9, publish, shrink, publish ---
    for stage in ["at3", "at6", "at9", "at6b"] {
        // Grow or shrink INTO this stage.
        match stage {
            "at6" | "at9" => {
                let from = nodes.len();
                for i in from..from + 3 {
                    let id = format!("fs-{i}");
                    nodes.push(start_stress_node(&id, vec![seed_addr.clone()], &dir(&id)).await);
                }
                let refs: Vec<&StressNode> = nodes.iter().collect();
                wait_fleet_ready(&refs, VOTER_CAP).await;
            }
            "at6b" => {
                // Graceful shrink 9 -> 6: drain each departing node to its
                // post-departure replica sets, and only then let it die. A drain
                // that will not converge is a failure here, not a shrug: this is
                // the operator-visible contract (ADR 0043 P3).
                for _ in 0..3 {
                    let victim = nodes.len() - 1;
                    let id = nodes[victim].node_id.clone();
                    let drain = nodes[victim]
                        .plane
                        .as_ref()
                        .expect("plane alive")
                        .decommission_drain(id.clone());
                    assert!(
                        tokio::time::timeout(Duration::from_secs(90), drain.run())
                            .await
                            .is_ok(),
                        "decommission drain of {} never converged",
                        id.0
                    );
                    nodes[victim].kill().await;
                    nodes.pop();
                }
                let refs: Vec<&StressNode> = nodes.iter().collect();
                wait_fleet_ready(&refs, VOTER_CAP).await;
            }
            _ => {}
        }

        let refs: Vec<&StressNode> = nodes.iter().collect();
        for (i, (sub_id, _)) in subs.iter().enumerate() {
            owner_history[i].push(nodes[0].placement.read().unwrap().owner(sub_id));
        }
        for (i, (_, topic)) in subs.iter().enumerate() {
            let payload = format!("{stage}-{i}").into_bytes();
            // Publish through the FIRST node every time: the publisher does not
            // know or care where the session now lives, which is the routing the
            // resize has to keep honest.
            publish_until_acked(
                &refs,
                nodes[0].client_addr,
                &format!("fs-pub-{stage}-{i}"),
                topic,
                &payload,
            )
            .await;
            owed[i].push(payload);
        }
    }

    // ANTI-VACUITY. If no session ever changed owner, the resizes moved nothing
    // and the loss invariant below was never put under any pressure — the test
    // would pass while proving nothing. HRW placement makes some movement
    // overwhelmingly likely at these sizes, but "likely" is not "asserted".
    let moved: usize = owner_history
        .iter()
        .filter(|h| h.iter().collect::<BTreeSet<_>>().len() > 1)
        .count();
    assert!(
        moved > 0,
        "no session changed owner across 3->6->9->6, so nothing migrated and this \
         test exercised no hand-off at all. Owner history: {owner_history:?}"
    );
    assert_eq!(nodes.len(), 6, "the shrink must have left six nodes alive");
    let on_joiner = owner_history
        .iter()
        .filter(|h| {
            h.last()
                .is_some_and(|o| !["fs-0", "fs-1", "fs-2"].contains(&o.0.as_str()))
        })
        .count();
    // ADR 0073's actual claim, and the reason this test grows past the voter cap:
    // ownership spreads over every ADMITTED MEMBER, not just the voters. At nine
    // nodes the voter set is five, so a session owned by a joiner is being served
    // by a node that never votes — and its acked history had to migrate there.
    // HRW is deterministic over fixed node and session ids, so this is a stable
    // property of this fixture, not a coin flip.
    assert!(
        on_joiner > 0,
        "no session ended up owned by a node that joined after size 3, so ownership \
         never spread beyond the founding members and ADR 0073's claim went \
         untested here. Owner history: {owner_history:?}"
    );
    eprintln!(
        "cluster_stress: fleet soak 3->6->9->6 — {moved}/{SUBS} sessions changed owner, \
         {on_joiner}/{SUBS} finally owned by a JOINER, {} acked facts owed",
        owed.iter().map(Vec::len).sum::<usize>()
    );

    // --- the oracle: every acked fact, on whatever node now owns its session ---
    let refs: Vec<&StressNode> = nodes.iter().collect();
    for (i, (sub_id, _)) in subs.iter().enumerate() {
        let owner = nodes[0].placement.read().unwrap().owner(sub_id);
        let owner_addr = refs
            .iter()
            .find(|n| n.node_id == owner)
            .unwrap_or_else(|| {
                panic!(
                    "session {sub_id} is owned by {} which is not alive: {}",
                    owner.0,
                    cluster_view(&refs)
                )
            })
            .client_addr;

        let deadline = Instant::now() + Duration::from_secs(90);
        let (mut sub, present) = loop {
            if let Some(ok) = common::Client::connect_v311_within(
                owner_addr,
                sub_id,
                false,
                Duration::from_secs(10),
            )
            .await
            {
                break ok;
            }
            assert!(
                Instant::now() < deadline,
                "{sub_id} could not resume on its owner after the resizes: {}",
                cluster_view(&refs)
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        };
        assert!(
            present,
            "recovery honesty: {sub_id} must be present on its post-resize owner"
        );

        let mut got: BTreeSet<Vec<u8>> = BTreeSet::new();
        let drain_deadline = Instant::now() + Duration::from_secs(30);
        while got.len() < owed[i].len() && Instant::now() < drain_deadline {
            match sub.recv_bounded(Duration::from_secs(2)).await {
                common::Recv::Packet(Packet::Publish(p)) => {
                    if let Some(pkid) = p.pkid {
                        sub.send(&Packet::PubAck(pkid.into())).await;
                    }
                    got.insert(p.payload.to_vec());
                }
                common::Recv::Packet(_) | common::Recv::Quiet => {}
                common::Recv::Closed => break,
            }
        }
        for payload in &owed[i] {
            assert!(
                got.contains(payload),
                "ACKED FACT LOST across 3->6->9->6 (#565): {sub_id} was owed {:?} and \
                 never got it back. Acked at one size, read at another — an ack is a \
                 cluster-wide promise that resizing does not get to break. Got: {:?}",
                String::from_utf8_lossy(payload),
                got.iter()
                    .map(|p| String::from_utf8_lossy(p).into_owned())
                    .collect::<Vec<_>>()
            );
        }
    }
}

/// #727 (found validating ADR 0080 at R=2): a node's caught-up stamp must not
/// outlive its membership of the group's replica set. A cluster founded at R=2
/// on three nodes stamps every group while placement still runs at 3 — every
/// node in every set — and then drops each node from a third of the sets. Once
/// the catch-up sweep has run on the adopted factor, no node may hold a stamp for
/// a group it is not a replica of: such a stamp let a node answer a recovery read
/// "complete" for history it never received, and acked messages were lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn no_node_keeps_a_stamp_for_a_group_it_left() {
    let disk = tempfile::tempdir().expect("tempdir");
    let dir = |n: &str| {
        let d = disk.path().join(n);
        std::fs::create_dir_all(&d).expect("node dir");
        d
    };
    let a = start_stress_node_at("st-a", vec![], &dir("a"), 2).await;
    let b = start_stress_node_at("st-b", vec![a.swim_addr.clone()], &dir("b"), 2).await;
    let c = start_stress_node_at("st-c", vec![a.swim_addr.clone()], &dir("c"), 2).await;
    let nodes = [&a, &b, &c];
    let deadline = Instant::now() + Duration::from_mins(1);
    loop {
        let adopted = nodes
            .iter()
            .all(|n| n.placement.read().unwrap().desired_replicas() == 2);
        let stale: Vec<(String, usize)> = nodes
            .iter()
            .map(|n| {
                let plane = n.plane.as_ref().expect("plane alive");
                (n.node_id.0.clone(), plane.stamps_outside_custody().len())
            })
            .filter(|(_, stale)| *stale > 0)
            .collect();
        if adopted && stale.is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "stamps outlive custody (node, groups stamped though outside the set): {stale:?}"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// #754: tests in this binary run concurrently in one process on ephemeral loopback
/// ports, and SWIM re-greets a dead seed's address every protocol period. With one gossip
/// key shared by every test, a killed node's recycled port let ANOTHER test's cluster
/// answer that greeting and the two memberships merged — two lease Rafts then replicated
/// into each other, and openraft's `has_log_id` assertion fired on the receiving nodes
/// (a later term at an index they had already committed). Production contains this with
/// the cluster identity (ADR 0054); this harness runs without one, so each test's cluster
/// gets its own key. Here a node of a "second test" (its own disk root) greets the first
/// cluster's address exactly as a recycled seed port would; a node of the SAME cluster,
/// greeting the same address meanwhile, is the positive control that gossip was flowing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_tests_cluster_greeting_a_recycled_seed_address_is_not_admitted() {
    stress_tracing();
    let (disk_one, disk_two) = (
        tempfile::tempdir().expect("tempdir"),
        tempfile::tempdir().expect("tempdir"),
    );
    let dir = |root: &tempfile::TempDir, n: &str| {
        let d = root.path().join(n);
        std::fs::create_dir_all(&d).expect("node dir");
        d
    };
    let a1 = start_stress_node("x754-a1", vec![], &dir(&disk_one, "a1")).await;
    // The other test's node, greeting a1's address from its first protocol period on.
    let b1 = start_stress_node("x754-b1", vec![a1.swim_addr.clone()], &dir(&disk_two, "b1")).await;
    // Positive control: a node of a1's own cluster joins through the same greeting.
    let a2 = start_stress_node("x754-a2", vec![a1.swim_addr.clone()], &dir(&disk_one, "a2")).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    let members = |n: &StressNode| {
        n.placement
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .members()
    };
    while !members(&a1).contains(&a2.node_id) {
        assert!(
            Instant::now() < deadline,
            "positive control: x754-a2 never joined x754-a1 (gossip not flowing)"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // b1 had been greeting a1 since before a2 started; a2 is in, b1 must not be.
    assert!(
        !members(&a1).contains(&b1.node_id),
        "a second test's cluster merged into the first through a greeted address: {:?}",
        members(&a1)
    );
    assert!(
        !members(&b1).contains(&a1.node_id),
        "the first cluster merged into the second test's node: {:?}",
        members(&b1)
    );
}
